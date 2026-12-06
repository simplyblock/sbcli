import contextlib
import datetime
import logging
import socket
import threading
import time
import uuid
from collections.abc import Callable
from typing import NamedTuple

from simplyblock_core import (
    constants,
    db_controller,
    multi_attach,
    storage_node_ops,
    utils,
)
from simplyblock_core.controllers import (
    activation_gate,
    device_controller,
    tasks_events,
)
from simplyblock_core.exceptions import PreconditionError
from simplyblock_core.models.cluster import Cluster
from simplyblock_core.models.job_schedule import JobSchedule
from simplyblock_core.models.lock import DbLock, DbLockBusyError
from simplyblock_core.models.lvol_model import LVolReplication
from simplyblock_core.models.storage_node import StorageNode

logger = logging.getLogger()
db = db_controller.DBController()


async def watch_tasks(cluster_id):
    """Stream task changes for one cluster (excludes device-migration tasks,
    matching the task list endpoint)."""
    async for batch in db.watch(
            JobSchedule, scope=(cluster_id,),
            select=lambda models: [
                task for task in db.get_job_tasks(cluster_id, source=models)
                if task.function_name != JobSchedule.FN_DEV_MIG
            ],
            ancestors=[(Cluster, (), cluster_id)]):
        yield batch


async def watch_task(cluster_id, task_id):
    """Stream changes for a single task.

    JobSchedule's compound object key has no uuid-only version key to watch, so
    this watches the cluster rollup and filters to the task uuid.
    """
    async for batch in db.watch(
            JobSchedule, scope=(cluster_id,),
            select=lambda models: [task for task in models if task.uuid == task_id],
            ancestors=[(Cluster, (), cluster_id)]):
        yield batch

# Identity used for task leases. Hostname (not pid) so a runner that crashes
# and restarts on the same host re-claims its own in-flight tasks immediately.
_RUNNER_HOST = socket.gethostname()


def _task_lease_is_stale(task):
    """True if the task's lease (its last write) is older than the TTL, i.e.
    the owning runner host is presumed dead and another host may take over."""
    if not task.updated_at:
        return True
    try:
        last = datetime.datetime.fromisoformat(task.updated_at)
    except (ValueError, TypeError):
        return True
    if last.tzinfo is None:
        last = last.replace(tzinfo=datetime.UTC)
    age = (datetime.datetime.now(datetime.UTC) - last).total_seconds()
    return age > constants.TASK_LEASE_TTL_SEC


def claim_task(task, owner=None):
    """Atomically claim a task for this runner host before executing it.

    Returns True if this host now holds the lease and may run the task, or
    False if another still-alive host owns it (caller must skip it this cycle).

    The lease is keyed by hostname and refreshed (via updated_at) on every
    claim and on every task write. A second runner replica on a *different*
    host is locked out until the lease goes stale (constants.TASK_LEASE_TTL_SEC),
    which is what prevents two replicas from both executing the same
    side-effecting task during a rolling deploy or a transient dual-manager
    window. A runner on the *same* host always wins immediately, so the common
    single-replica deployment is unaffected (this gate returns True).

    Done/canceled tasks are never claimed.
    """
    owner = owner or _RUNNER_HOST
    decision = {"won": False}
    now = str(datetime.datetime.now(datetime.UTC))

    def _mutate(t):
        if t.status == JobSchedule.STATUS_DONE:
            return False  # not claimable; decision stays False
        if t.owner and t.owner != owner and not _task_lease_is_stale(t):
            return False  # owned by another live host
        t.owner = owner
        t.updated_at = now  # refresh the lease (atomic_update bypasses write_to_db)
        decision["won"] = True
        return True

    if db.atomic_update(task, _mutate) is None:
        return False
    return decision["won"]


def refresh_task_lease(task, owner=None):
    """Heartbeat: refresh this host's lease on a task it already owns, so a
    live owner is never preempted while blocking on long RPCs. Returns False
    (without touching the task) if the task is done or owned by another host —
    the caller lost the lease and should treat the takeover as authoritative."""
    owner = owner or _RUNNER_HOST
    now = str(datetime.datetime.now(datetime.UTC))
    refreshed = {"ok": False}

    def _mutate(t):
        if t.status == JobSchedule.STATUS_DONE:
            return False
        if t.owner != owner:
            return False
        t.updated_at = now
        refreshed["ok"] = True
        return True

    if db.atomic_update(task, _mutate) is None:
        return False
    return refreshed["ok"]


def _cancel_atomically(
        task: JobSchedule,
        mutate: Callable[[JobSchedule], bool],
) -> JobSchedule | None:
    """Apply a cancellation to the task row as it currently stands.

    NOT ``task.write_to_db()``: the copy a canceller holds was read before it
    decided to cancel — off a bulk ``get_job_tasks`` scan, in the case below —
    and the runner driving that task writes the same row meanwhile, claiming
    its lease, moving it to running, advancing retry and recording handler
    progress in function_params. A full-object write puts all of that back. The
    damaging one is the owner lease: clearing it hands the task to the next
    runner host that polls, which executes it a second time. That is the lost
    update behind the 2026-07-29 double restart, arriving from the other side.

    ``mutate`` receives the fresh row and returns False to decline (a guard
    that no longer holds). It may be replayed on transaction conflict, so it
    must do nothing but mutate the object it is given.

    Returns the committed task if this call performed the cancellation, or None
    if the row is gone or another actor got there first.
    """
    now = str(datetime.datetime.now(datetime.UTC))
    performed = {"ok": False}

    def _mutate(fresh):
        if mutate(fresh) is False:
            return False
        fresh.updated_at = now
        performed["ok"] = True
        return True

    committed = db.atomic_update(task, _mutate)
    return committed if performed["ok"] else None


def _flag_canceled(fresh: JobSchedule) -> bool:
    """Set only the canceled flag. Where the task has got to — status, retry,
    owner, progress — stays as the runner left it; the runner reads the flag on
    its next pass and finishes the task itself."""
    if fresh.canceled:
        return False
    fresh.canceled = True
    return True


def _flag_canceled_if_pending(fresh: JobSchedule) -> bool:
    """As _flag_canceled, but declines a task that has already finished. An
    opportunistic bulk cancellation has nothing left to cancel there, and
    flagging it would misreport a completed task as canceled. (An operator's
    explicit cancel_task is deliberately not this strict.)"""
    if fresh.status == JobSchedule.STATUS_DONE:
        return False
    return _flag_canceled(fresh)


@contextlib.contextmanager
def task_lease_heartbeat(task, owner=None):
    """Refresh this host's lease on `task` every TASK_LEASE_HEARTBEAT_SEC for
    the duration of the with-block.

    Every runner that executes long-blocking work under a claimed lease MUST
    wrap that work in this: since TASK_LEASE_TTL_SEC (180s) is far shorter
    than a node add / restart / migration, a lease that is only refreshed on
    task writes goes stale mid-execution, and a second runner host (e.g. the
    new pod during a rolling update) would claim the task and double-drive
    it — for node-add that means killing the in-flight add's SPDK and
    deleting its half-created node record.

    The heartbeat stops on its own if the lease is lost to another host
    (refresh_task_lease returns False) — the takeover is authoritative.
    """
    stop = threading.Event()

    def _beat():
        while not stop.wait(constants.TASK_LEASE_HEARTBEAT_SEC):
            try:
                # A control plane that stopped leading the stretched cluster
                # (docs/stretched-control-plane.md) lets its task leases go
                # stale instead of refreshing them: the new leader's runner
                # then resumes the task, which is the hand-over the lease
                # was designed for. Imported lazily: the controller imports
                # the DB layer, which this module's importers already pull in.
                from simplyblock_core.controllers import control_plane_controller
                enabled, reason = control_plane_controller.services_enabled()
                if not enabled:
                    logger.warning(f"Lease heartbeat of task {task.uuid} stopped: "
                                   f"this control plane does not lead ({reason})")
                    return
                if not refresh_task_lease(task, owner):
                    return
            except Exception as e:
                logger.debug(f"Lease heartbeat failed for task {task.uuid}: {e}")

    thread = threading.Thread(target=_beat, daemon=True)
    thread.start()
    try:
        yield
    finally:
        stop.set()


def ensure_node_restart_task(node):
    """Return the id of an unfinished FN_NODE_RESTART task for this node,
    creating one if none exists. Used by explicit restarts
    (restart_storage_node wrapper) to make their ownership transferable: the
    driver claims and heartbeats the task's lease, and if the driving process
    dies mid-restart, a live tasks-runner claims the stale lease and resumes.

    Deliberately bypasses the auto_restart_disabled guard of
    add_node_to_auto_restart: that flag means "no UNATTENDED restart after a
    deliberate shutdown" — an explicit restart is precisely the operator
    intervention the flag waits for, and this task only continues that
    expressed intent. On success the ONLINE transition cancels the task
    (cancel_pending_node_restart_tasks via set_node_status)."""
    existing = _validate_new_task_node_restart(node.cluster_id, node.get_id())
    if existing:
        return existing
    return _add_task(JobSchedule.FN_NODE_RESTART, node.cluster_id, node.get_id(), "", max_retry=11)


def _validate_new_task_dev_restart(cluster_id, node_id, device_id):
    tasks = db.get_job_tasks(cluster_id)
    for task in tasks:
        if task.function_name == JobSchedule.FN_DEV_RESTART and task.device_id == device_id and task.canceled is False:
            if task.status != JobSchedule.STATUS_DONE:
                logger.info(f"Task found, skip adding new task: {task.get_id()}")
                return False
        elif task.function_name == JobSchedule.FN_NODE_RESTART and task.node_id == node_id and task.canceled is False:
            if task.status != JobSchedule.STATUS_DONE:
                logger.info(f"Task found, skip adding new task: {task.get_id()}")
                return False
    return True


def _validate_new_task_node_restart(cluster_id, node_id):
    tasks = db.get_job_tasks(cluster_id)
    for task in tasks:
        if task.function_name == JobSchedule.FN_NODE_RESTART and task.node_id == node_id:
            if task.status != JobSchedule.STATUS_DONE and task.canceled is False:
                # Return the bare uuid, NOT get_id(): JobSchedule.get_id() is the
                # composite FDB key "cluster/date/uuid", which db.get_task_by_id
                # (uuid lookup) cannot resolve. ensure_node_restart_task feeds
                # this straight into get_task_by_id — with the composite it
                # raised KeyError and the restart-lease heartbeat never engaged
                # (observed 2026-07-17: "Could not set up transferable restart
                # ownership ... 'Task <cluster>/<date>/<uuid> not found'").
                return task.uuid
    return False


def get_active_node_add_task(cluster_id, node_addr):
    """Return the UUID of an in-flight add-node task for node_addr, or False.

    What _validate_new_task_node_add's dedup guard finds when it declines to
    create a second task for the same host — exposed so a caller that got
    False back from add_node_add_task can still hand its own caller a task to
    track, rather than reporting failure for a duplicate the guard caught on
    purpose."""
    return _validate_new_task_node_add(cluster_id, node_addr)


def _validate_new_task_node_add(cluster_id, node_addr):
    # FN_NODE_ADD has no node_id (the node doesn't exist yet) — the only
    # identity a caller (the operator posting "add this host") has is the
    # target node_addr inside function_params. Without this dedup, a retried
    # HTTP request from the caller (or any other double-post) creates a
    # SECOND independent task for the same host; tasks_runner_node_add's
    # concurrency guard only dedups by task uuid, not target host (its
    # concurrency model assumes different tasks target different nodes with
    # no shared state), so both tasks get dispatched to run add_node()
    # concurrently — two threads racing the same host's config-slot
    # classify-then-create logic milliseconds apart (2026-07-23, 6 nodes
    # created for a 4-slot host). Block the duplicate at creation time.
    if not node_addr:
        return False
    tasks = db.get_job_tasks(cluster_id)
    for task in tasks:
        if task.function_name != JobSchedule.FN_NODE_ADD:
            continue
        if task.status == JobSchedule.STATUS_DONE or task.canceled:
            continue
        if (task.function_params or {}).get("node_addr") == node_addr:
            return task.uuid
    return False


def _new_job_schedule(function_name, cluster_id, node_id, device_id,
                      max_retry, function_params) -> JobSchedule:
    """Build a NEW, not-yet-written ``JobSchedule`` -- the construction
    ``_add_task`` and ``add_backup_delete_task``/``add_backup_delete_chain_task``
    share, the latter two writing it through their own atomic admission gate
    (``DBController.ensure_backup_delete_task``) rather than ``_add_task``'s
    generic path."""
    task_obj = JobSchedule()
    task_obj.uuid = str(uuid.uuid4())
    task_obj.cluster_id = cluster_id
    task_obj.node_id = node_id
    task_obj.device_id = device_id
    task_obj.date = int(time.time())
    task_obj.function_name = function_name
    if function_params and type(function_params) is dict:
        task_obj.function_params = function_params
    task_obj.max_retry = max_retry
    task_obj.status = JobSchedule.STATUS_NEW
    return task_obj


def _add_task(function_name, cluster_id, node_id, device_id,
              max_retry=constants.TASK_EXEC_RETRY_COUNT, function_params=None, send_to_cluster_log=True):

    # NOTE on expansion: migration-family tasks (device / new-device /
    # failed-device / lvol migration) may be QUEUED while the cluster is in
    # expansion — e.g. an unexpected node outage during the rebalance queues
    # its recovery migrations — but they do not RUN: every migration runner
    # defers while the cluster is not ACTIVE/DEGRADED/READONLY AND while a
    # cluster-expand task is open. Refusing creation here (an earlier
    # revision did) silently lost the outage's recovery work. Ordering after
    # an expansion: expansion completes -> outage device migration drains ->
    # expansion (new-device) migration runs (see tasks_runner_new_dev_migration).

    if function_name in [JobSchedule.FN_DEV_RESTART, JobSchedule.FN_FAILED_DEV_MIG]:
        if not _validate_new_task_dev_restart(cluster_id, node_id, device_id):
            return False

    if function_name == JobSchedule.FN_FAILED_DEV_MIG and mig_scope_node(node_id, function_params) is None:
        task_id = get_failed_device_mig_task(cluster_id, device_id, function_params['distr_name'])
        if task_id:
            logger.info(f"Task found, skip adding new task: {task_id}")
            return False

    if function_name == JobSchedule.FN_NODE_RESTART:
        task_id = _validate_new_task_node_restart(cluster_id, node_id)
        if task_id:
            logger.info(f"Task found, skip adding new task: {task_id}")
            return False
    elif function_name == JobSchedule.FN_NEW_DEV_MIG:
        task_id = get_new_device_mig_task(cluster_id, mig_scope_node(node_id, function_params),
                                          function_params['distr_name'])
        if task_id:
            logger.info(f"Task found, skip adding new task: {task_id}")
            return False
    elif function_name == JobSchedule.FN_DEV_MIG:
        task_id = get_device_mig_task(cluster_id, mig_scope_node(node_id, function_params), device_id,
                                      function_params['distr_name'])
        if task_id:
            logger.info(f"Task found, skip adding new task: {task_id}")
            return False
    elif function_name == JobSchedule.FN_JC_COMP_RESUME:
        task_id = get_jc_comp_task(cluster_id, node_id, function_params['jm_vuid'])
        if task_id:
            logger.info(f"Task found, skip adding new task: {task_id}")
            return False
    elif function_name == JobSchedule.FN_PORT_ALLOW:
        task_id = get_port_allow_tasks(cluster_id, node_id, function_params['port_number'])
        if task_id:
            logger.info(f"Task found, skip adding new task: {task_id}")
            return False
    elif function_name == JobSchedule.FN_LVOL_SYNC_DEL:
        task_id = get_lvol_sync_del_task(cluster_id, node_id, function_params['lvol_bdev_name'])
        if task_id:
            logger.info(f"Task found, skip adding new task: {task_id}")
            return False
    elif function_name == JobSchedule.FN_LVOL_SYNC_OP:
        task_id = get_lvol_sync_op_task(cluster_id, node_id,
                                        function_params['lvol_id'], function_params['op'])
        if task_id:
            logger.info(f"Task found, skip adding new task: {task_id}")
            return False
    elif function_name == JobSchedule.FN_LVOL_MIG:
        task_id = get_active_lvol_mig_task(cluster_id, function_params.get("lvol_id"))
        if task_id:
            logger.info(f"Task found, skip adding new task: {task_id}")
            return False
    elif function_name == JobSchedule.FN_NODE_ADD:
        task_id = _validate_new_task_node_add(cluster_id, (function_params or {}).get("node_addr"))
        if task_id:
            logger.info(f"Task found, skip adding new task: {task_id}")
            return False

    elif function_name == JobSchedule.FN_SNAPSHOT_REPLICATION:
        # One task per snapshot, whatever its direction flag: a forward task
        # and a replicate_to_source task of the same snapshot resolve to the
        # same destination once the volume's replication_node_id points at
        # the fail-back site, and the second one transferred into the
        # landing volume the first had already converted -- a write into a
        # snapshot, which dropped the target LVS's leadership (2026-10-02,
        # LVS_1 on site A, snapshot 06f40e39).
        task_id = get_snapshot_replication_task(
            cluster_id, function_params['snapshot_id'], None)
        if task_id:
            logger.info(f"Task found, skip adding new task: {task_id}")
            return False

    elif function_name == JobSchedule.FN_REPLICATION_FINAL:
        # One replication cutover per volume at a time.
        task_id = get_active_replication_final_task(cluster_id, function_params.get("lvol_id"))
        if task_id:
            logger.info(f"Task found, skip adding new task: {task_id}")
            return False

    elif function_name == JobSchedule.FN_CLUSTER_EXPAND:
        # One expansion per cluster at a time: the orchestrator freezes the
        # role rotation while it runs, so a second concurrent expansion would
        # plan against a moving target.
        task_id = get_active_cluster_expand_task(cluster_id)
        if task_id:
            logger.info(f"Task found, skip adding new task: {task_id}")
            return False

    elif function_name == JobSchedule.FN_NODE_REMOVAL:
        task_id = get_active_node_removal_task(cluster_id, node_id)
        if task_id:
            logger.info(f"Task found, skip adding new task: {task_id}")
            return False

    elif function_name == JobSchedule.FN_JM_RAID_RESHAPE:
        # The task rebuilds over whatever the node's devices call for when it
        # runs, so one open task covers every change queued behind it.
        open_tasks = [t for t in get_active_jm_raid_reshape_tasks(cluster_id) if t.node_id == node_id]
        if open_tasks:
            logger.info(f"Task found, skip adding new task: {open_tasks[0].uuid}")
            return False

    task_obj = _new_job_schedule(function_name, cluster_id, node_id, device_id,
                                 max_retry, function_params)
    if function_name == JobSchedule.FN_SNAPSHOT_REPLICATION:
        # The scan above is a check-then-write: two replication workers
        # enqueueing the same chain ancestor 100 ms apart both passed it and
        # wrote two tasks for one snapshot (bed bf32 2026-11-21). The write
        # itself is the atomic claim.
        active_id, created = db.ensure_snapshot_replication_task(task_obj)
        if not created:
            logger.info(f"Task found, skip adding new task: {active_id}")
            return False
        return task_obj.uuid
    task_obj.write_to_db(db.kv_store)
    if send_to_cluster_log:
        tasks_events.task_create(task_obj)
    return task_obj.uuid


#: Why migration_role_node returned no node to run the migrations.
PLACEMENT_MOVING = "moving"
PLACEMENT_DEPARTING = "departing"


class MigrationPlacement(NamedTuple):
    """The node that runs the migrations of an LVS (migration_role_node)."""
    node: StorageNode | None
    #: Why ``node`` is None: PLACEMENT_MOVING or PLACEMENT_DEPARTING; "" with a node.
    reason: str = ""


def migration_role_node(owner: StorageNode, function_name: str) -> MigrationPlacement:
    """Return the node that runs ``function_name`` for the distribs of
    ``owner``'s LVS on a sync-replication cluster. ``function_name`` is one of
    the device-migration tasks.

    On a cluster without sync replication, a migration of a distrib runs on
    the owner, which is the primary of the LVS's triplet. It never runs on a
    secondary or tertiary. On a sync-replication cluster, the primary of the
    active triplet (storage_node_ops.lvs_active_triplet) takes the owner's
    place. This holds on either site. The passive triplet runs no migrations.
    The active triplet comes from ``owner.lvs_active_site``, and only a
    promote changes that field.

    - While the leadership is being moved (``moving:<site>``), no triplet is
      active. The result has no node and the reason PLACEMENT_MOVING.
    - A departing primary runs no migrations. A cluster without sync
      replication treats a departing owner the same way. The result has no
      node and the reason PLACEMENT_DEPARTING.
    - Failed-device migrations are the exception. While the primary is in
      ``pending_removal``, they stay on it and wait, because a migration runs
      only on an ONLINE node. When the removal sets a status in
      REMOVAL_SHUT_DOWN_STATUSES, they go to the secondary of the active
      triplet, or to the tertiary if the secondary is also departing
      (migration_task_common.place_on_role_node moves existing tasks).

    Callers use this only on a sync-replication cluster. The secondary and
    the tertiary are read only for the failed-device exception.

    Raises:
        KeyError: the active triplet has no primary, or a node that this
            function reads does not exist.
    """
    if owner.lvs_active_site.startswith(storage_node_ops.LVS_MOVING_PREFIX):
        return MigrationPlacement(None, PLACEMENT_MOVING)
    primary_id, *member_ids = storage_node_ops.active_triplet_ids(owner)
    if not primary_id:
        raise KeyError(f"LVS {owner.lvstore} ({owner.get_id()}) has no primary in its active triplet")
    primary = db.get_storage_node_by_id(primary_id)
    if primary.status not in StorageNode.DEPARTING_STATUSES:
        return MigrationPlacement(primary)
    if function_name != JobSchedule.FN_FAILED_DEV_MIG:
        return MigrationPlacement(None, PLACEMENT_DEPARTING)
    if primary.status not in StorageNode.REMOVAL_SHUT_DOWN_STATUSES:
        return MigrationPlacement(primary)
    for member_id in member_ids:
        if not member_id:
            continue
        member = db.get_storage_node_by_id(member_id)
        if member.status not in StorageNode.DEPARTING_STATUSES:
            return MigrationPlacement(member)
    return MigrationPlacement(None, PLACEMENT_DEPARTING)


def _sync_mig_node(owner: StorageNode, function_name: str) -> str | None:
    """Return the id of the node that gets the ``function_name`` tasks of
    ``owner``'s distribs on a sync-replication cluster.

    This is the node that migration_role_node returns. While the LVS is being
    moved, it is the owner, and the runner moves the tasks after the move
    ends. The result is None when no node may run the tasks, or when the
    active triplet cannot be resolved. The callers queue tasks for every
    owner in one loop, so a broken triplet skips only its own owner."""
    try:
        placement = migration_role_node(owner, function_name)
    except KeyError as e:
        logger.warning(f"Not queueing {function_name} for {owner.lvstore} (owner {owner.get_id()}): "
                       f"its active triplet cannot be resolved: {e}")
        return None
    if placement.node is not None:
        return placement.node.get_id()
    if placement.reason == PLACEMENT_MOVING:
        return owner.get_id()
    logger.info(f"Not queueing {function_name} for {owner.lvstore}: the primary of its active triplet "
                f"(owner {owner.get_id()}) is departing")
    return None


def _sync_mig_params(owner: StorageNode, distr_name: str) -> dict:
    """Return the parameters of a migration task for ``owner``'s distrib on a
    sync-replication cluster. They hold the LVS name and the owner id, so
    the task keeps them when it moves to another node."""
    return {'distr_name': distr_name, 'lvs_name': owner.lvstore, 'lvs_owner': owner.get_id()}


def _sync_distribs(owner: StorageNode) -> list[str]:
    return [bdev['name'] for bdev in owner.lvstore_stack if bdev['type'] == "bdev_distr"]


def mig_scope_node(node_id, function_params):
    """Return the node that limits the duplicate check and the "one
    migration at a time" check of a device-migration task.

    For most tasks this is the task's own node. For a sync-replication task
    (it has ``lvs_owner``), the result is None, which means all nodes. After
    a promote, the tasks of one distrib can be on two nodes: a started task
    stays on its node, and the other tasks move to the new primary. Checking
    all nodes keeps one open task per distrib, and lets only one of them run
    at a time."""
    return None if "lvs_owner" in (function_params or {}) else node_id


def add_device_mig_task_for_node(node_id):
    sub_tasks = []
    node = db.get_storage_node_by_id(node_id)
    cluster_id = node.cluster_id

    # A rebalance spreads data across the CURRENT placement, and a removal is in
    # the middle of changing it: the departing node's slots are already dead
    # (storage_ID=-1) in every peer's cluster map, so these migrations run
    # against them and fail -- "mig error: 576" -- with max_retry=-1, i.e. for
    # ever.
    #
    # That is not merely wasted work, because it deadlocks the removal that
    # made it pointless. An unfinished balancing master keeps the cluster in
    # REBALANCING, and migration_controller.create_migration refuses to run
    # there ("Cluster ... is rebalancing; wait for it to finish before
    # migrating") -- so the removal's own volume drain can never start, the
    # node can never finish leaving, and the placement the rebalance is
    # waiting on can never settle. Observed live on cluster a6e7569d
    # (2026-09-15): two subtasks, 182 retries in ~20 minutes, progress
    # restarting from zero each lap.
    #
    # Cluster-wide, not per-node: skipping only the departing node still queues
    # tasks for its healthy peers, which is the same rebalance against the same
    # moving placement.
    #
    # Skipping is safe: the node whose recovery triggered this is ONLINE and
    # serving either way, and the removal re-balances what it moves as it goes.
    # The next legitimate trigger after the removal settles rebalances against
    # a topology that has stopped moving.
    departing = [n.get_id() for n in db.get_storage_nodes_by_cluster_id(cluster_id)
                 if n.status in StorageNode.DEPARTING_STATUSES]
    if departing:
        logger.info(
            f"Skipping cluster rebalance for {node_id}: node removal in "
            f"progress ({', '.join(departing)}); the placement it would "
            f"balance against is still changing")
        return False

    master_task = None
    for task in  db.get_job_tasks(cluster_id):
        if task.function_name == JobSchedule.FN_BALANCING_AFTER_NODE_RESTART :
            if task.status != JobSchedule.STATUS_DONE and task.canceled is False:
                logger.info("Master task found, skip adding new master task")
                master_task = task
                break

    for node in db.get_storage_nodes_by_cluster_id(cluster_id):
        # Every departing status, not just REMOVED. A device-migration task runs
        # ON the node it is queued for, and the runner will not run one whose
        # node is not ONLINE -- so a task queued against a node that is on its
        # way out waits for a recovery that is never coming. Testing only
        # REMOVED left the whole of a removal's drain, where the node is still
        # present but no longer returning, inside the gap. The sibling queuing
        # functions above read the same set for the same reason.
        if node.status in StorageNode.DEPARTING_STATUSES:
            continue

        if storage_node_ops._sync_site(node):
            distribs = _sync_distribs(node)
            target_id = _sync_mig_node(node, JobSchedule.FN_DEV_MIG) if distribs else None
            if target_id:
                for distr_name in distribs:
                    task_id = _add_task(JobSchedule.FN_DEV_MIG, cluster_id, target_id, distr_name, max_retry=-1,
                                        function_params=_sync_mig_params(node, distr_name),
                                        send_to_cluster_log=False)
                    if task_id:
                        sub_tasks.append(task_id)
            continue

        for bdev in node.lvstore_stack:
            if bdev['type'] == "bdev_distr":
                task_id = _add_task(JobSchedule.FN_DEV_MIG, cluster_id, node.get_id(), bdev['name'],
                          max_retry=-1, function_params={'distr_name': bdev['name']}, send_to_cluster_log=False)
                if task_id:
                    sub_tasks.append(task_id)
    if sub_tasks:
        if master_task:
            master_task.sub_tasks.extend(sub_tasks)
            master_task.write_to_db()
        else:
            task_obj = JobSchedule()
            task_obj.uuid = str(uuid.uuid4())
            task_obj.cluster_id = cluster_id
            task_obj.date = int(time.time())
            task_obj.function_name = JobSchedule.FN_BALANCING_AFTER_NODE_RESTART
            task_obj.sub_tasks = sub_tasks
            task_obj.status = JobSchedule.STATUS_NEW
            task_obj.write_to_db(db.kv_store)
            tasks_events.task_create(task_obj)
        return True
    return False


def add_device_to_auto_restart(device):
    return _add_task(JobSchedule.FN_DEV_RESTART, device.cluster_id, device.node_id, device.get_id())


def is_suspension_operator_caused(cluster):
    """True when the cluster's SUSPENDED state is explained by deliberate
    operator node shutdowns (``auto_restart_disabled`` markers, set by
    ``sn shutdown``): without those nodes, the remaining not-online nodes
    alone would still be within the cluster's fault tolerance.

    In that case the automated suspend recovery (drain force-shutdown of the
    surviving nodes + full parallel restart + reactivation) must NOT run — it
    would fight an intentional shutdown by killing and restarting the healthy
    nodes. Recovery is the operator's call: restart the stopped nodes, or run
    ``cluster restart`` (which clears the markers and re-arms recovery).

    A suspension where the non-deliberate outages already exceed FTT is a
    genuine failure regardless of any deliberate shutdowns, and auto recovery
    proceeds."""
    if cluster.status != Cluster.STATUS_SUSPENDED:
        return False
    deliberate_down = 0
    other_not_online = 0
    for node in db.get_storage_nodes_by_cluster_id(cluster.get_id()):
        if node.status in (StorageNode.STATUS_ONLINE, StorageNode.STATUS_REMOVED):
            continue
        if node.auto_restart_disabled:
            deliberate_down += 1
        else:
            other_not_online += 1
    ftt = cluster.max_fault_tolerance if isinstance(cluster.max_fault_tolerance, int) \
        and cluster.max_fault_tolerance >= 1 else 1
    return deliberate_down > 0 and other_not_online <= ftt


def is_auto_restart_paused(cluster, node=None):
    """Auto-restart is paused while a SUSPENDED cluster is still being drained
    to a clean all-offline slate by the suspend-recovery auto-shutdown
    (storage_node_monitor). Recovering a suspended cluster by restarting nodes
    piecemeal — while others are still up or half-initialized — is what strands
    it (e.g. a node left lvstore_status "in_creation" that then never gets
    health-checked). So we hold every restart until the drain is complete
    (cluster.suspend_drain_complete), then let the existing auto-restart bring
    the nodes back from offline. Used by both the queue chokepoint
    (add_node_to_auto_restart) and the restart task runner.

    Exception: an operator-caused suspension (see
    ``is_suspension_operator_caused``) never drains, so the drain marker would
    pause restarts forever. The surviving nodes are still up in that state —
    restarting a genuinely-failed node one-by-one onto up peers is the normal
    restart path, not the strand-prone post-drain path — so don't pause.

    Sync replication, with ``node`` given: the same pause for one site - the
    node's site is recorded ``draining`` (cluster.lost_site_state), i.e. the
    storage-node monitor is shutting down what is left of it
    (storage_node_monitor._drive_site_drain); restarts of the site resume once
    it is ``down``. And for every node, while a site activation runs
    (activation_gate.site_activation_blocks), as main holds every restart
    while the cluster is IN_ACTIVATION."""
    if (cluster.status == Cluster.STATUS_SUSPENDED
            and not cluster.suspend_drain_complete
            and not is_suspension_operator_caused(cluster)):
        return True
    if activation_gate.site_activation_blocks(cluster):
        return True
    return (cluster.sync_replication is True and node is not None
            and bool(cluster.lost_site) and node.site == cluster.lost_site
            and cluster.lost_site_state == Cluster.LOST_SITE_DRAINING)


def site_activation_holds(cluster, owner_id) -> str:
    """activation_gate.site_activation_blocks for the LVS owned by the node
    ``owner_id``: "" or why a task on it waits for the running site activation.
    The owner is read only while one runs; an owner that is not found is held
    like a node-level operation."""
    if not activation_gate.site_activation_blocks(cluster):
        return ""
    try:
        owner = db.get_storage_node_by_id(owner_id)
    except KeyError:
        return activation_gate.site_activation_blocks(cluster)
    return activation_gate.site_activation_blocks(cluster, owner)


def site_activation_holds_lvs(cluster, lvs_name) -> str:
    """activation_gate.site_activation_blocks for the LVS named ``lvs_name``,
    owned by the node of the cluster that carries that lvstore. The nodes are
    read only while a site activation runs; an LVS whose owner is not found is
    held like a node-level operation."""
    if not activation_gate.site_activation_blocks(cluster):
        return ""
    for node in db.get_storage_nodes_by_cluster_id(cluster.get_id()):
        if node.lvstore and node.lvstore == lvs_name:
            return activation_gate.site_activation_blocks(cluster, node)
    return activation_gate.site_activation_blocks(cluster)


def add_node_to_auto_restart(node):
    # Auto-restart kills SPDK and runs the full recreate path. Only states
    # where SPDK itself is the problem warrant that:
    #   - OFFLINE: SnodeAPI confirmed SPDK is gone.
    #   - SCHEDULABLE: SPDK RPC double-timed-out — SPDK is sick.
    #
    # UNREACHABLE does NOT trigger auto-restart: while UNREACHABLE we cannot
    # reach SnodeAPI to perform the restart anyway. Once the node is
    # reachable again, check_node naturally drops it to OFFLINE (if SPDK
    # died) — which then triggers auto-restart — or flips it back to
    # ONLINE (if SPDK was alive throughout).
    #
    # DOWN does NOT trigger auto-restart: SPDK is still up and
    # cluster-internal traffic works; only the client-facing port is
    # blocked. Recovery is port-unblock, not a destructive kill-and-replay.
    _AUTO_RESTART_OK = (
        StorageNode.STATUS_OFFLINE,
        StorageNode.STATUS_SCHEDULABLE,
    )
    # Re-fetch from DB: callers commonly do `set_node_status(...,
    # OFFLINE/SCHEDULABLE)` immediately before this and pass their stale
    # local node object whose .status is still ONLINE — which would trip
    # the guard below and silently drop the restart.
    node = db.get_storage_node_by_id(node.get_id())
    if node.status not in _AUTO_RESTART_OK:
        logger.warning(
            "Refusing to queue auto-restart for node %s in status %s "
            "(only OFFLINE / SCHEDULABLE are valid triggers)",
            node.get_id(), node.status,
        )
        return False

    # A node stopped deliberately via `sn shutdown` (CLI/API, ±--force) must
    # never be auto-restarted — it stays stopped until an operator brings it
    # back. This is the single chokepoint for every auto-restart queue path
    # (set_node_offline, set_node_schedulable, the monitor's re-queue scan,
    # device_monitor, the restart runner's give-up re-queue), so guarding it
    # here closes all of them. The flag is cleared in set_node_status() once
    # the node deliberately returns ONLINE.
    if node.auto_restart_disabled:
        logger.info(
            "Refusing auto-restart for node %s: it was deliberately shut down "
            "(auto_restart_disabled); only an explicit restart can bring it back",
            node.get_id(),
        )
        return False

    cluster = db.get_cluster_by_id(node.cluster_id)
    # A k8s-managed node that hasn't been CR-linked yet (cr_namespace unset)
    # is mid-adoption: its DB record exists but the operator hasn't finished
    # wiring it up. Queuing an auto-restart here builds the data-nic health
    # check's k8s-service hostname from an empty cr_namespace (".."), which
    # fails DNS resolution every time and leaves the node in a
    # permanently-unreachable retry loop that also blocks any manual
    # `sn restart`/`sn shutdown` on the node (2026-08-10 helm-to-operator
    # upgrade test). Docker deployments are unaffected: cr_namespace is
    # legitimately always empty there, so gate on cluster.mode as well.
    if cluster.mode == "kubernetes" and not node.cr_namespace:
        logger.info(
            "Node %s is k8s-managed but not yet CR-linked (cr_namespace unset); "
            "skipping auto-restart until adoption completes",
            node.get_id(),
        )
        return False
    # Suspended cluster: hold every auto-restart until the suspend-recovery
    # auto-shutdown has drained the whole cluster offline. Restarting nodes
    # one-by-one before the drain completes is exactly what wedged the cluster
    # (stale ONLINE peers / stuck lvstore "in_creation"). Once
    # suspend_drain_complete flips true, the normal path below runs. The same
    # for a sync-replication site being drained (record ``draining``), and for
    # every node while a site activation runs.
    if is_auto_restart_paused(cluster, node):
        logger.info(
            "Cluster %s: auto-restart paused while a drain or a site activation "
            "runs (cluster suspended, the node's site draining, or a site being "
            "activated); not queuing node %s",
            node.cluster_id, node.get_id())
        return False
    # IN_SHRINK: a PEER failing mid-removal must still get an auto-restart —
    # the removal itself requires every other node online to make progress.
    if cluster.status not in [Cluster.STATUS_ACTIVE, Cluster.STATUS_DEGRADED,
                              Cluster.STATUS_READONLY, Cluster.STATUS_UNREADY,
                              Cluster.STATUS_SUSPENDED, Cluster.STATUS_IN_SHRINK]:
        logger.warning(f"Cluster is not active, skip node auto restart, status: {cluster.status}")
        return False
    # Past-fault-tolerance guard: don't auto-restart nodes one-by-one when
    # more than the cluster can tolerate is already offline — that churn is
    # what wedged the cluster before (stale ONLINE peers / stuck lvstore
    # in_creation), and the SUSPENDED-drain path (above) owns that case.
    #
    # BUT this raw ``offline_nodes > distr_npcs`` count is failure-domain
    # blind. On a failure-domain cluster a WHOLE domain going offline (e.g.
    # a 1+1 cluster losing all 16 nodes of one domain) is the *tolerated*
    # case: the FD-aware status logic keeps the cluster DEGRADED (never
    # SUSPENDED), so `offline_nodes(15) > npcs(1)` trips and, because it is
    # not SUSPENDED, blocks auto-restart for every node in the domain —
    # permanently, since nothing will ever move it to SUSPENDED. Result:
    # the whole rebooted domain never restarts (incident 2026-07-08,
    # 32-node/2-domain/1+1 whole-domain reboot soak).
    #
    # For a failure-domain cluster the cluster STATUS already encodes
    # tolerance (the FD-aware get_next_cluster_status returns DEGRADED when
    # the loss is within the domain budget, SUSPENDED when it exceeds it).
    # So when enable_failure_domain is set, trust the status: ACTIVE/DEGRADED
    # means "tolerated, go ahead and restart"; the SUSPENDED-not-drained case
    # is already held by is_auto_restart_paused above. Only apply the flat
    # node-count guard to non-FD clusters.
    #
    # The same holds on a sync-replication cluster: its verdict is taken per
    # site, a site beyond its FTT is drained and recorded (restarts paused
    # until it is ``down``), and SUSPENDED is written only when no site is
    # healthy - so a whole site offline while the other one serves is the
    # tolerated case, and its nodes must restart.
    if not cluster.enable_failure_domain and cluster.sync_replication is not True:
        offline_nodes = 0
        for sn in db.get_storage_nodes_by_cluster_id(node.cluster_id):
            if node.get_id() != sn.get_id() and sn.status != StorageNode.STATUS_ONLINE and node.mgmt_ip != sn.mgmt_ip:
                offline_nodes += 1
        # A multi-attach cluster runs 1+0 (npcs 0) and tolerates FTT node
        # losses through LUN takeovers: with npcs, two nodes down at FTT 2
        # blocked each other's restart for good while the cluster stayed
        # DEGRADED (2026-11-20 FTT2 bed, network cut + SPDK kill).
        tolerated = (cluster.max_fault_tolerance if multi_attach.is_multi_attach(cluster)
                     else cluster.distr_npcs)
        if offline_nodes > tolerated and cluster.status != Cluster.STATUS_SUSPENDED:
            logger.info("Node found that is not online, skip node auto restart")
            return False
    return _add_task(JobSchedule.FN_NODE_RESTART, node.cluster_id, node.get_id(), "", max_retry=11)


def cancel_pending_node_restart_tasks(cluster_id, node_id, exclude_task_id=None,
                                      reason="node back online"):
    # Called from set_node_status the moment a node transitions to ONLINE.
    # Without this, an obsolete FN_NODE_RESTART row left over from the
    # outage stays in `new`/`running` and blocks every subsequent restart
    # via the dedup guard in `_validate_new_task_node_restart` until the
    # task runner happens to pick it up — observed as a 5-minute window
    # of failing manual restarts after the node was already back online.
    #
    # Also called from shutdown_storage_node on the opposite transition, so a
    # row queued before the deliberate stop cannot fire afterwards and undo it.
    #
    # exclude_task_id: the caller's OWN task, left alone. The restart runner
    # drives shutdown_storage_node as its kill step
    # (tasks_runner_restart.py:542, passing current_restart_task_id), so a
    # blanket cancel there would abort the very restart doing the shutting
    # down. Compared against the bare task uuid, matching the convention in
    # check_node_shutdown_preconditions.
    def _cancel_if_still_pending(fresh: JobSchedule) -> bool:
        # Re-checked on the fresh row: a task that reached its own outcome
        # between the scan and this write has nothing left to cancel, and its
        # result must not be overwritten with ours.
        if fresh.canceled or fresh.status == JobSchedule.STATUS_DONE:
            return False
        fresh.canceled = True
        fresh.status = JobSchedule.STATUS_DONE
        fresh.function_result = f"canceled: {reason}"
        return True

    canceled = 0
    for task in db.get_job_tasks(cluster_id):
        if (task.function_name == JobSchedule.FN_NODE_RESTART
                and task.node_id == node_id
                and task.status != JobSchedule.STATUS_DONE
                and not task.canceled
                and (exclude_task_id is None or task.uuid != exclude_task_id)):
            if _cancel_atomically(task, _cancel_if_still_pending) is None:
                continue
            canceled += 1
            logger.info(
                f"Canceled obsolete node_restart task {task.get_id()} (node {node_id}: {reason})")
    return canceled


def cancel_node_tasks(cluster_id, node_id, function_names):
    """Flag the node's unfinished tasks of the given kinds canceled.

    Used when a node is going away and the work queued against it is moot
    (shutdown cancelling its migration tasks). Like every canceller this reads
    in bulk and writes one row at a time, so each write goes through the CAS in
    _cancel_atomically rather than putting the scan's copy back.

    Returns how many tasks this call canceled.
    """
    def _flag_if_still_on_node(fresh: JobSchedule) -> bool:
        # A sync-replication migration task can move to another node after the
        # scan. Cancel it only if the stored task is still on this node.
        return fresh.node_id == node_id and _flag_canceled_if_pending(fresh)

    canceled = 0
    for task in db.get_job_tasks(cluster_id):
        if task.node_id != node_id or task.function_name not in function_names:
            continue
        if task.status == JobSchedule.STATUS_DONE or task.canceled:
            continue
        if _cancel_atomically(task, _flag_if_still_on_node) is None:
            continue
        canceled += 1
        logger.info(f"Canceled task {task.get_id()} ({task.function_name}) on node {node_id}")
    return canceled


def list_tasks(cluster_id, is_json=False, limit=50, **kwargs):
    try:
        db.get_cluster_by_id(cluster_id)
    except KeyError:
        logger.error("Cluster not found: %s", cluster_id)
        return False

    data = []
    tasks = db.get_job_tasks(cluster_id, reverse=True)
    tasks.reverse()
    if is_json is True:
        for t in tasks:
            if t.function_name == JobSchedule.FN_DEV_MIG:
                continue
            data.append(t.get_clean_dict())
            if len(data)+1 > limit > 0:
                return utils.dump_json(data, indent=2, unwrap_secrets=True)
        return utils.dump_json(data, indent=2, unwrap_secrets=True)

    for task in tasks:
        if task.function_name == JobSchedule.FN_DEV_MIG:
            continue
        if task.max_retry > 0:
            retry = f"{task.retry}/{task.max_retry}"
        else:
            retry = f"{task.retry}"
        upd = task.updated_at
        if upd:
            try:
                parsed = datetime.datetime.fromisoformat(upd)
                upd = parsed.strftime("%H:%M:%S, %d/%m/%Y")
            except Exception as e:
                logger.error(e)

        if task.sub_tasks:
            target_id = f"Master task for {len(task.sub_tasks)} subtasks"

        else:
            target_id = f"NodeID:{task.node_id}"
            if task.device_id:
                target_id += f"\nDeviceID:{task.device_id}"

        data.append({
            "Task ID": task.uuid,
            "Target ID": target_id,
            "Function": task.function_name,
            "Retry": retry,
            "Status": task.status,
            "Result": task.function_result,
            "Updated At": upd or "",
        })
        if len(data)+1 > limit > 0:
            return utils.print_table(data, unwrap_secrets=True)
    return utils.print_table(data, unwrap_secrets=True)


def cancel_task(task_id):
    try:
        task = db.get_task_by_id(task_id)
    except KeyError as e:
        logger.error(e)
        return False

    if task.sub_tasks:
        logger.error("Can not cancel master task")
        return False

    if task.device_id:
        device_controller.device_set_retries_exhausted(task.device_id, True)

    committed = _cancel_atomically(task, _flag_canceled)
    if committed is not None:
        tasks_events.task_canceled(committed)
    return True


def get_subtasks(master_task_id):
    master_task = db.get_task_by_id(master_task_id)
    data = []
    tasks = {t.uuid: t for t in db.get_job_tasks(master_task.cluster_id)}
    for sub_task_id in master_task.sub_tasks:
        sub_task = tasks[sub_task_id]
        if sub_task.max_retry > 0:
            retry = f"{sub_task.retry}/{sub_task.max_retry}"
        else:
            retry = f"{sub_task.retry}"

        upd = sub_task.updated_at
        if upd:
            try:
                parsed = datetime.datetime.fromisoformat(upd)
                upd = parsed.strftime("%H:%M:%S, %d/%m/%Y")
            except Exception as e:
                logger.error(e)

        logger.debug(sub_task)
        data.append({
            "Task ID": sub_task.uuid,
            "Node ID": sub_task.node_id,
            "Distrib": sub_task.device_id,
            "Function": sub_task.function_name,
            "Retry": retry,
            "Status": sub_task.status,
            "Result": sub_task.function_result,
            "Updated At": upd or "",
        })
    return utils.print_table(data)


def get_active_node_restart_task(cluster_id, node_id):
    tasks = db.get_job_tasks(cluster_id)
    for task in tasks:
        if task.function_name == JobSchedule.FN_NODE_RESTART and task.node_id == node_id:
            if task.status != JobSchedule.STATUS_DONE and task.canceled is False:
                return task.uuid
    return False


def get_active_dev_restart_task(cluster_id, device_id):
    tasks = db.get_job_tasks(cluster_id)
    for task in tasks:
        if task.function_name == JobSchedule.FN_DEV_RESTART and task.device_id == device_id:
            if task.status == JobSchedule.STATUS_RUNNING and task.canceled is False:
                return task.uuid
    return False


def get_active_node_mig_task(cluster_id, node_id, distr_name=None):
    """A running device-migration family task on ``node_id`` (any node when
    None), of ``distr_name`` when given."""
    tasks = db.get_job_tasks(cluster_id)
    for task in tasks:
        if task.function_name in [JobSchedule.FN_FAILED_DEV_MIG, JobSchedule.FN_DEV_MIG,
                                  JobSchedule.FN_NEW_DEV_MIG] and (node_id is None or task.node_id == node_id):
            if task.status == JobSchedule.STATUS_RUNNING and task.canceled is False:
                if distr_name:
                    if "distr_name" in task.function_params and task.function_params["distr_name"] == distr_name:
                        return task.uuid
                else:
                    return task.uuid
    return False




def add_device_failed_mig_task(device_id):
    device = db.get_storage_device_by_id(device_id)
    for node in db.get_storage_nodes_by_cluster_id(device.cluster_id):
        # A departing node cannot run a migration task: its SPDK is stopped, or
        # about to be, and the runner refuses any task whose node is not ONLINE.
        # Queued anyway, such a task retries forever and the removal's own
        # completion check waits on it -- the device never reaches
        # failed_and_migrated, so the drain sits in its device phase for good.
        #
        # This used to name only STATUS_REMOVED while the comment claimed it
        # covered IN_REMOVAL too, which held while removal failed devices last:
        # by then the node's lvstore was already torn down, so it had no distrib
        # left to queue against. A drain that fails devices FIRST still has one,
        # and deadlocked on exactly this (7-node cluster, 2026-09-25: six tasks
        # stuck on the suspended node, "node is not online, retrying").
        #
        # The departing node's distribs still have to be migrated; the block
        # below queues them onto its secondary or tertiary, which can run them.
        #
        # On a sync-replication cluster, migration_role_node picks the node for
        # each owner. It is the primary of the LVS's active triplet. When the
        # removal has shut that primary down, it is the secondary, or the
        # tertiary if the secondary is also departing. A primary in
        # pending_removal keeps its tasks. They wait until the removal sets a
        # shut-down status, and then the runner moves them.
        if storage_node_ops._sync_site(node):
            _add_sync_mig_tasks(JobSchedule.FN_FAILED_DEV_MIG, node, device)
            continue
        if node.status in StorageNode.DEPARTING_STATUSES:
            continue
        for bdev in node.lvstore_stack:
            if bdev['type'] == "bdev_distr":
                _add_task(JobSchedule.FN_FAILED_DEV_MIG, device.cluster_id, node.get_id(), device.get_id(),
                          max_retry=-1, function_params={'distr_name': bdev['name']})

    # add device migration tasks for device host distribs on other nodes (secondary) in case the host is in removal process
    device_node = db.get_storage_node_by_id(device.node_id)
    if storage_node_ops._sync_site(device_node):
        return True
    if device_node.status in StorageNode.DEPARTING_STATUSES and device_node.status != StorageNode.STATUS_REMOVED:
        stand_in = departing_node_stand_in(device_node)
        if stand_in is not None:
            for bdev in device_node.lvstore_stack:
                if bdev['type'] == "bdev_distr":
                    _add_task(JobSchedule.FN_FAILED_DEV_MIG, device.cluster_id, stand_in.get_id(), device.get_id(),
                              max_retry=-1, function_params={'distr_name': bdev['name']})
    return True


def departing_node_stand_in(node):
    """The replica peer that runs the failed-device migrations of a departing
    node's distribs: its secondary, or its tertiary when the secondary is
    departing too. None when neither can.

    The departing node cannot run them itself -- its SPDK is stopped, or about
    to be -- but its distribs still reference the failed device until the
    removal tears its lvstore down, and the peers hosting its replicas run the
    same distribs."""
    for peer_id in (node.secondary_node_id, node.tertiary_node_id):
        if not peer_id:
            continue
        try:
            peer = db.get_storage_node_by_id(peer_id)
        except KeyError:
            continue
        if peer.status not in StorageNode.DEPARTING_STATUSES:
            return peer
    return None


# The migration work a removal takes over from the node it removes, so that
# work does not hold the removal up (get_node_tasks_blocking_removal). A
# failed-device migration is moved to the node's stand-in, where it can run;
# a re-balance or new-device migration of a node that is leaving has nothing
# left to balance and is dropped -- the same split place_on_role_node makes for
# a sync-replication cluster.
_REMOVAL_TAKES_OVER = (
    JobSchedule.FN_FAILED_DEV_MIG, JobSchedule.FN_DEV_MIG, JobSchedule.FN_NEW_DEV_MIG,
)


def take_over_departing_node_migrations(node):
    """Move the migration tasks queued on a departing ``node`` off it.

    add_device_failed_mig_task already sends a departing node's work to its
    stand-in, but only work queued once the node was departing. A task queued
    while the node was still up stays tied to it, and the runners run a task
    only on an online node, so it waited for a node that was never coming back
    -- and the removal waited for the task: "Can not remove node ...: 2 active
    task(s) on the node (failed_device_migration)" for as long as anyone let
    it (Talos lab 2026-12-06: a device set failed, its node shut down before
    the migration ran, then removed through the CRD).

    Each open failed-device migration is queued again on the stand-in, then
    canceled here; in that order, so the device always has an open migration
    and the canceled task's on_finish does not tag it migrated. Re-balance and
    new-device migrations are canceled. A sync-replication node is left alone:
    place_on_role_node moves its tasks at run time.

    Idempotent; returns the number of tasks moved or dropped."""
    if node.status not in StorageNode.DEPARTING_STATUSES or storage_node_ops._sync_site(node):
        return 0
    tasks = [task for task in get_active_node_tasks(node.cluster_id, node.get_id())
             if task.function_name in _REMOVAL_TAKES_OVER]
    if not tasks:
        return 0
    stand_in = departing_node_stand_in(node)
    taken = 0
    for task in tasks:
        if task.function_name == JobSchedule.FN_FAILED_DEV_MIG:
            if stand_in is None:
                logger.warning(
                    f"[REMOVAL] {node.get_id()}: no secondary or tertiary to run {task.uuid} "
                    f"({task.function_params.get('distr_name')}); it stays on the node")
                continue
            _add_task(JobSchedule.FN_FAILED_DEV_MIG, task.cluster_id, stand_in.get_id(), task.device_id,
                      max_retry=-1, function_params={'distr_name': task.function_params['distr_name']})
        committed = _cancel_atomically(task, _flag_canceled_if_pending)
        if committed is not None:
            tasks_events.task_canceled(committed)
        taken += 1
        logger.info(
            f"[REMOVAL] {node.get_id()}: {task.function_name} {task.uuid} "
            f"({task.function_params.get('distr_name')}) taken off the node"
            + (f", now on {stand_in.get_id()}" if task.function_name == JobSchedule.FN_FAILED_DEV_MIG else ""))
    return taken


def add_new_device_mig_task(device_id):
    device = db.get_storage_device_by_id(device_id)
    for node in db.get_storage_nodes_by_cluster_id(device.cluster_id):
        # Same reason as add_device_failed_mig_task: a departing node cannot
        # run the task, so queueing it strands work nothing will ever do.
        # On a sync-replication cluster, migration_role_node checks whether
        # the primary of the LVS's active triplet is departing.
        if storage_node_ops._sync_site(node):
            _add_sync_mig_tasks(JobSchedule.FN_NEW_DEV_MIG, node, device)
            continue
        if node.status in StorageNode.DEPARTING_STATUSES:
            continue
        for bdev in node.lvstore_stack:
            if bdev['type'] == "bdev_distr":
                _add_task(JobSchedule.FN_NEW_DEV_MIG, device.cluster_id, node.get_id(), device.get_id(),
                          max_retry=-1, function_params={'distr_name': bdev['name']})
    return True


def _add_sync_mig_tasks(function_name, owner, device):
    """Queue the ``function_name`` task of ``device`` for each distrib of
    ``owner``'s LVS on a sync-replication cluster (_sync_mig_node)."""
    distribs = _sync_distribs(owner)
    target_id = _sync_mig_node(owner, function_name) if distribs else None
    if not target_id:
        return
    for distr_name in distribs:
        _add_task(function_name, device.cluster_id, target_id, device.get_id(),
                  max_retry=-1, function_params=_sync_mig_params(owner, distr_name))


def add_node_add_task(cluster_id, function_params):
    """Queue an add for a host, or answer with the one already queued for it.

    The dedup in `_validate_new_task_node_add` is load-bearing and stays: a
    retried post that created a second FN_NODE_ADD for one host put two threads
    on the same host's config-slot logic (2026-07-23, six nodes for a four-slot
    host). What it reported was the problem. `_add_task` answers a duplicate
    with False, and the v2 endpoint raises ValueError on falsy, so the guard
    working as designed reached the caller as a 500 -- on a host whose add was
    already queued and running.

    A task that already exists is the answer to "add this host", so it is
    returned, which is what `ensure_node_restart_task` does with its own repeat.

    But the dedup check is itself a plain read-then-write, so two concurrent
    posts for the same host can both pass it before either commits, and both
    go on to create a task (the create-time twin of the cluster_add mesh race
    -- see constants.py). Serialize check-then-create per (cluster, node_addr)
    behind a DbLock so only one of them writes.
    """
    node_addr = (function_params or {}).get("node_addr")
    if not node_addr:
        # No host identity to dedup or serialize on; unchanged from before.
        return _add_task(JobSchedule.FN_NODE_ADD, cluster_id, "", "",
                         function_params=function_params, max_retry=11)

    lock = DbLock(f"node_add_task/{cluster_id}/{node_addr}",
                  timeout=constants.NODE_ADD_TASK_LOCK_WAIT_TIMEOUT_SEC)
    try:
        with lock:
            existing = _validate_new_task_node_add(cluster_id, node_addr)
            if existing:
                return existing
            return _add_task(JobSchedule.FN_NODE_ADD, cluster_id, "", "",
                             function_params=function_params, max_retry=11)
    except DbLockBusyError as busy:
        # The holder is inside this same read-then-write, not the add_node
        # mesh section -- a couple of FDB round trips, done well within the
        # wait above. If it is somehow still not done, its write has already
        # landed or is about to: look for what it left rather than failing an
        # otherwise-valid request. DbLockBusyError only ever comes from
        # entering the lock (the block above can't raise it), so this except
        # can't accidentally swallow one from `_add_task`.
        existing = _validate_new_task_node_add(cluster_id, node_addr)
        if existing:
            return existing
        raise ValueError(
            f"An add-node task for '{node_addr}' is already being created "
            f"(held by {busy.owner or 'unknown'})") from busy


def add_node_removal_task(cluster_id, node_id, function_params=None):
    # Bounded, at the ceiling the runner enforces (NODE_REMOVAL_MAX_RETRY, one
    # retry per TASK_EXEC_INTERVAL_SEC across NODE_REMOVAL_MAX_WAIT_SEC). The
    # orchestration is multi-step and its migration waits legitimately
    # suspend-and-retry many times, which is why the ceiling is hours, not
    # minutes -- but it has to exist: this was queued with max_retry=-1 while
    # the runner's check reads `0 < max_retry <= retry`, so the ceiling the
    # runner and its test both described could never fire, and a removal that
    # could not finish retried every 10s for ever (2026-09-28 review).
    return _add_task(JobSchedule.FN_NODE_REMOVAL, cluster_id, node_id, "",
                     function_params=function_params or {},
                     max_retry=constants.NODE_REMOVAL_MAX_RETRY)


def get_active_node_removal_task(cluster_id, node_id):
    tasks = db.get_job_tasks(cluster_id)
    for task in tasks:
        if task.function_name == JobSchedule.FN_NODE_REMOVAL and task.node_id == node_id:
            if task.status != JobSchedule.STATUS_DONE and task.canceled is False:
                return task.uuid
    return False


def get_active_node_removal_task_for_cluster(cluster_id):
    """Return the UUID of any active node-removal task in the cluster, or False.

    Cluster-scoped counterpart to ``get_active_node_removal_task``: the
    ``IN_SHRINK`` watchdog needs "is a removal in flight anywhere" rather than
    "for this node", because the node whose removal set the status may already
    be REMOVED (or gone) by the time the status is found held."""
    for task in db.get_job_tasks(cluster_id):
        if task.function_name == JobSchedule.FN_NODE_REMOVAL \
                and task.canceled is False \
                and task.status != JobSchedule.STATUS_DONE:
            return task.uuid
    return False


def add_cluster_expand_task(cluster_id, new_node_id):
    """Queue a single-node cluster-expansion task. The runner drives the
    planner/orchestrator/executor to integrate ``new_node_id`` into the
    role rotation, resuming from a persisted cursor across retries.

    max_retry=-1 (never give up): an unexpected node outage mid-expansion
    can hold the plan suspended for many backoff cycles, but a half-moved
    topology MUST complete — abandoning it strands stale sec/tert
    pointers. The task is cancellable by the operator if truly stuck."""
    return _add_task(
        JobSchedule.FN_CLUSTER_EXPAND, cluster_id, new_node_id, "",
        function_params={"new_node_id": new_node_id}, max_retry=-1)


def get_active_cluster_expand_task(cluster_id):
    """Return the UUID of an active (non-done, non-cancelled) cluster
    expansion task for the cluster, or False if none."""
    for task in db.get_job_tasks(cluster_id):
        if task.function_name == JobSchedule.FN_CLUSTER_EXPAND \
                and task.canceled is False \
                and task.status != JobSchedule.STATUS_DONE:
            return task.uuid
    return False


def get_active_node_tasks(cluster_id, node_id):
    tasks = db.get_job_tasks(cluster_id)
    out = []
    for task in tasks:
        if task.function_name in [JobSchedule.FN_PORT_ALLOW, JobSchedule.FN_JC_COMP_RESUME, JobSchedule.FN_NODE_REMOVAL]:
            continue
        if task.node_id == node_id:
            if task.status != JobSchedule.STATUS_DONE and task.canceled is False:
                out.append(task)
    return out


def get_node_tasks_blocking_removal(cluster_id, node_id):
    """The open tasks of a node that its removal has to wait for.

    Every active task of the node, except a JM raid rebuild that has not taken
    the journal down. The removal queues that rebuild itself: it migrates the
    node's devices out, and every device that reaches failed_and_migrated
    asks for the node's JM raid to be rebuilt without it
    (device_controller.device_set_failed_and_migrated). The rebuild runs only
    on an online node, so on a node being removed it waits, and counted here
    it kept the removal waiting for it in turn: the node DELETE was refused
    with "1 active task(s) on the node" once the drain was complete
    (dev-ocp 2026-12-05). The task ends by itself when the node is removed
    (tasks_runner_restart: "node is removed").

    A rebuild that has taken the journal down still counts: the node has no
    journal of its own until it finishes (jm_raid_reshape_task_owes).

    Nor does the node's device-migration work count: the removal takes it
    over (take_over_departing_node_migrations), and on a node that is down it
    could only ever finish after the removal had given up on the node."""
    return [task for task in get_active_node_tasks(cluster_id, node_id)
            if task.function_name not in _REMOVAL_TAKES_OVER
            and (task.function_name != JobSchedule.FN_JM_RAID_RESHAPE
                 or jm_raid_reshape_task_owes(task))]


# Data movement on a node that JC compression waits for: migration and
# restart work, after which the journal stops growing and one compression
# pass is effective. Not every active task: replication, backup and sync
# tasks are always open on a node that replicates, and counting them kept
# the resume from ever firing (bf7 2026-10-30: the 16:39 rebalancing
# finished, no node's own journal was resumed, the JMs filled by 19:20).
_JC_COMP_WAITS_FOR = (
    JobSchedule.FN_DEV_MIG, JobSchedule.FN_FAILED_DEV_MIG, JobSchedule.FN_NEW_DEV_MIG,
    JobSchedule.FN_NODE_RESTART, JobSchedule.FN_DEV_RESTART, JobSchedule.FN_NODE_ADD,
    JobSchedule.FN_LVOL_MIG, JobSchedule.FN_LVOL_BATCH_MIG, JobSchedule.FN_CLUSTER_EXPAND,
)


def get_jc_comp_blocking_node_tasks(cluster_id, node_id):
    return [t for t in get_active_node_tasks(cluster_id, node_id)
            if t.function_name in _JC_COMP_WAITS_FOR]


def get_new_device_mig_task(cluster_id, node_id, distr_name, dev_id=None):
    """The open new-device migration of ``distr_name`` on ``node_id``; on any
    node when ``node_id`` is None."""
    tasks = db.get_job_tasks(cluster_id)
    for task in tasks:
        if task.function_name == JobSchedule.FN_NEW_DEV_MIG and node_id in (None, task.node_id):
            if dev_id:
                if task.device_id != dev_id:
                    continue
            if task.status != JobSchedule.STATUS_DONE and task.canceled is False \
                    and "distr_name" in task.function_params and task.function_params["distr_name"] == distr_name:
                return task.uuid
    return False


def get_device_mig_task(cluster_id, node_id, device_id, distr_name):
    """The open device migration of ``distr_name`` on ``node_id``; on any
    node when ``node_id`` is None."""
    tasks = db.get_job_tasks(cluster_id)
    for task in tasks:
        if task.function_name == JobSchedule.FN_DEV_MIG and node_id in (None, task.node_id):
            if task.status != JobSchedule.STATUS_DONE and task.canceled is False \
                    and "distr_name" in task.function_params and task.function_params["distr_name"] == distr_name:
                return task.uuid
    return False


def get_new_device_mig_task_for_device(cluster_id):
    tasks = db.get_job_tasks(cluster_id)
    for task in tasks:
        if task.function_name == JobSchedule.FN_NEW_DEV_MIG:
            if task.status != JobSchedule.STATUS_DONE and task.canceled is False:
                return task.uuid
    return False


def get_failed_device_mig_task(cluster_id, device_id, distr_name=None):
    """An open failed-device migration of ``device_id`` on any node; of the
    distrib ``distr_name`` only, when given."""
    tasks = db.get_job_tasks(cluster_id)
    for task in tasks:
        if task.function_name == JobSchedule.FN_FAILED_DEV_MIG and task.device_id == device_id:
            if distr_name and task.function_params.get("distr_name") != distr_name:
                continue
            if task.status != JobSchedule.STATUS_DONE and task.canceled is False:
                return task.uuid
    return False


def add_port_allow_task(cluster_id, node_id, port_number):
    return _add_task(JobSchedule.FN_PORT_ALLOW, cluster_id, node_id, "", function_params={"port_number": port_number})


def get_port_allow_tasks(cluster_id, node_id, port_number):
    tasks = db.get_job_tasks(cluster_id)
    for task in tasks:
        if task.function_name == JobSchedule.FN_PORT_ALLOW and task.node_id == node_id :
            if task.status != JobSchedule.STATUS_DONE and task.canceled is False:
                if "port_number" in task.function_params and task.function_params["port_number"] == port_number:
                    return task.uuid
    return False


def add_jm_raid_reshape_task(cluster_id, node_id):
    """Queue the JM raid rebuild of a node."""
    return _add_task(JobSchedule.FN_JM_RAID_RESHAPE, cluster_id, node_id, "")


def get_active_jm_raid_reshape_tasks(cluster_id):
    """The open JM raid rebuilds of the cluster.

    A canceled task that took the JM of its node down counts: it is not ended
    by the cancellation but kept until the rebuild is finished
    (tasks_runner_restart._finish_task), and until its runner gets to it the
    row is canceled, not DONE, and the JM is down or empty. A canceled task
    that took nothing down does not: it ends, and a request folded into it
    would end with it."""
    return [task for task in db.get_job_tasks(cluster_id)
            if task.function_name == JobSchedule.FN_JM_RAID_RESHAPE
            and task.status != JobSchedule.STATUS_DONE
            and (task.canceled is False or jm_raid_reshape_task_owes(task))]


def jm_raid_reshape_task_owes(task) -> str:
    """The stage a JM raid rebuild task has begun and not finished, or "".

    "rebuild": the task took the JM stack of its node down
    (function_params["taken_down"], recorded right before the first delete)
    and has not recorded the new JM; the node has no JM, or an empty one.
    "resync": the new JM is up and its journals were not all synchronised.
    A task in the "rebuild" stage that took nothing down owes nothing."""
    phase = task.function_params.get("phase")
    if phase == "resync":
        return phase
    if phase == "rebuild" and task.function_params.get("taken_down"):
        return phase
    return ""


#: Work that moves data or takes a node's journal away. A JM raid rebuild
#: leaves a node without a journal copy of its own until the resync is done,
#: so it waits for all of it, cluster-wide.
_JM_RAID_RESHAPE_WAITS_FOR = (
    JobSchedule.FN_DEV_MIG, JobSchedule.FN_FAILED_DEV_MIG, JobSchedule.FN_NEW_DEV_MIG,
    JobSchedule.FN_NODE_RESTART, JobSchedule.FN_DEV_RESTART, JobSchedule.FN_NODE_ADD,
    JobSchedule.FN_NODE_REMOVAL, JobSchedule.FN_CLUSTER_EXPAND,
    JobSchedule.FN_LVOL_MIG, JobSchedule.FN_LVOL_BATCH_MIG,
)


def get_jm_raid_reshape_blocking_tasks(cluster_id):
    """The open tasks of the cluster a JM raid rebuild waits for."""
    return [task for task in db.get_job_tasks(cluster_id)
            if task.function_name in _JM_RAID_RESHAPE_WAITS_FOR
            and task.status != JobSchedule.STATUS_DONE and task.canceled is False]


def add_jc_comp_resume_task(cluster_id, node_id, jm_vuid):
    return _add_task(JobSchedule.FN_JC_COMP_RESUME, cluster_id, node_id, "",
                     function_params={"jm_vuid": jm_vuid}, max_retry=10)


def get_jc_comp_task(cluster_id, node_id, jm_vuid=0):
    tasks = db.get_job_tasks(cluster_id)
    for task in tasks:
        if task.function_name == JobSchedule.FN_JC_COMP_RESUME and task.node_id == node_id :
            if task.status != JobSchedule.STATUS_DONE and task.canceled is False:
                if jm_vuid and "jm_vuid" in task.function_params and task.function_params["jm_vuid"] == jm_vuid:
                    return task.uuid
    return False


def get_active_lvol_mig_task(cluster_id, lvol_id):
    """Return the UUID of an active (non-done, non-cancelled) lvol migration task."""
    tasks = db.get_job_tasks(cluster_id)
    for task in tasks:
        if task.function_name == JobSchedule.FN_LVOL_MIG and task.canceled is False:
            if task.status != JobSchedule.STATUS_DONE:
                if task.function_params.get("lvol_id") == lvol_id:
                    return task.uuid
    return False


def get_active_lvol_mig_task_on_node(cluster_id, node_id):
    """Return the UUID of an active lvol migration task on a given source node."""
    tasks = db.get_job_tasks(cluster_id)
    for task in tasks:
        if task.function_name == JobSchedule.FN_LVOL_MIG and task.node_id == node_id:
            if task.status != JobSchedule.STATUS_DONE and task.canceled is False:
                return task.uuid
    return False


def add_lvol_mig_task(migration):
    """Create the JobSchedule task that drives a live volume migration.

    max_retry=-1 disables the backup runner's retry-count kill switch.
    The migration runner has its own internal ceiling via migration.retry_count;
    the backup runner's time-based timeout is the only external backstop.
    """
    return _add_task(
        JobSchedule.FN_LVOL_MIG,
        migration.cluster_id,
        migration.source_node_id,
        "",
        max_retry=-1,
        function_params={
            "migration_id": migration.uuid,
            "lvol_id": migration.lvol_id,
            "target_node_id": migration.target_node_id,
        },
    )


def add_batch_mig_task(group):
    """Create the JobSchedule task that drives a batch (shared-namespace) migration.

    max_retry=-1 disables the backup runner's retry-count kill switch.
    The batch orchestrator uses its own internal ceiling via task.retry vs
    constants.LVOL_MIG_MAX_RETRIES; the backup runner's time-based timeout
    is the only external backstop.
    """
    return _add_task(
        JobSchedule.FN_LVOL_BATCH_MIG,
        group.cluster_id,
        group.source_node_id,
        "",
        max_retry=-1,
        function_params={
            "group_id": group.uuid,
            "target_node_id": group.target_node_id,
        },
    )


def add_lvol_sync_del_task(cluster_id, node_id, lvol_bdev_name, primary_node):
    """Deferred per-node sync delete. Retried until it succeeds.

    max_retry=-1 is deliberate, and matches add_lvol_sync_op_task: by the
    time this task exists the leader's async delete has already succeeded,
    so the data is gone and the volume is pinned in_deletion until every
    peer drops its replica bdev. Giving up would leak the volume in
    in_deletion permanently, which is strictly worse than retrying.

    It previously declared max_retry=10 while the runner never incremented
    task.retry nor compared it -- the bound was documented in the record and
    absent from the code. The behaviour here is unchanged; it is now
    honest about being unbounded. Failures are surfaced through the
    SYNC_DELETE_FAILED cluster event (emitted when the error CHANGES, not
    every 3s), and the task completes on obsolescence: -19 from the node,
    or the node record disappearing.
    """
    return _add_task(JobSchedule.FN_LVOL_SYNC_DEL, cluster_id, node_id, "",
                     function_params={"lvol_bdev_name": lvol_bdev_name, "primary_node": primary_node},
                     max_retry=-1)


def get_lvol_sync_op_task(cluster_id, node_id, lvol_id, op):
    for task in db.get_job_tasks(cluster_id):
        if task.function_name == JobSchedule.FN_LVOL_SYNC_OP and task.node_id == node_id:
            if task.status != JobSchedule.STATUS_DONE and task.canceled is False:
                if (task.function_params.get("lvol_id") == lvol_id
                        and task.function_params.get("op") == op):
                    return task.uuid
    return False


def add_lvol_sync_op_task(cluster_id, node_id, lvol_id, op, secondary_index=0):
    """DB-backed deferred per-node lvol operation (``op`` is ``"register"``
    or ``"resize"``).

    Replaces the in-memory ``_restart_op_queues`` deferral for lvol
    create/resize registrations on non-leaders: that queue is a
    module-level dict — per process (webappapi queues, the restart runner
    drains only its OWN copy on phase transitions) and gone on process
    restart. Incident 2026-07-10 lost a tertiary create-registration that
    way and a dual outage within FTT killed all IO paths. A JobSchedule
    task survives process boundaries and restarts; the sync-op runner
    (tasks_runner_sync_lvol_del service) applies it once the node is
    ONLINE, the lvol settled, and no restart owns the LVS. The op is
    idempotent, and obsolescence (lvol deleted) completes the task."""
    return _add_task(JobSchedule.FN_LVOL_SYNC_OP, cluster_id, node_id, "",
                     function_params={"lvol_id": lvol_id, "op": op,
                                      "secondary_index": secondary_index},
                     max_retry=-1)


def get_lvol_sync_del_task(cluster_id, node_id, lvol_bdev_name=None):
    tasks = db.get_job_tasks(cluster_id)
    for task in tasks:
        if task.function_name == JobSchedule.FN_LVOL_SYNC_DEL and task.node_id == node_id :
            if task.status != JobSchedule.STATUS_DONE and task.canceled is False:
                if lvol_bdev_name:
                    if "lvol_bdev_name" in task.function_params and task.function_params["lvol_bdev_name"] == lvol_bdev_name:
                        return task.uuid
                else:
                    return task.uuid
    return False

def get_snapshot_replication_task(cluster_id, snapshot_id, replicate_to_source):
    """The unfinished replication task of *snapshot_id*, or False.
    ``replicate_to_source`` None matches either direction."""
    tasks = db.get_job_tasks(cluster_id)
    for task in tasks:
        if task.function_name == JobSchedule.FN_SNAPSHOT_REPLICATION and task.function_params["snapshot_id"] == snapshot_id:
            if task.status != JobSchedule.STATUS_DONE and task.canceled is False:
                if replicate_to_source is None or task.function_params.get("replicate_to_source") == replicate_to_source:
                    return task.uuid
    return False


def add_backup_task(backup):
    """Create the task that performs an S3 backup."""
    return _add_task(
        JobSchedule.FN_BACKUP,
        backup.cluster_id,
        backup.node_id,
        "",
        max_retry=constants.BACKUP_TASK_MAX_RETRIES,
        function_params={
            "backup_id": backup.uuid,
        },
    )


def add_group_backup_delete_task(group_backup):
    """Create the task that retires a deleting group backup's members, unless
    one is already open for it.

    Like the commit task it does no data-plane RPC of its own (a member's merge
    is its own FN_BACKUP_DELETE task), so it carries no node. Returns the task
    id, or False when one is already open.
    """
    for task in db.get_job_tasks_by_function(group_backup.cluster_id,
                                            JobSchedule.FN_GROUP_BACKUP_DELETE):
        if ((task.function_params or {}).get("group_backup_id") == group_backup.uuid
                and not task.canceled and task.status != JobSchedule.STATUS_DONE):
            logger.info(f"Task found, skip adding new task: {task.uuid}")
            return False
    return _add_task(
        JobSchedule.FN_GROUP_BACKUP_DELETE,
        group_backup.cluster_id,
        "",
        "",
        max_retry=constants.BACKUP_TASK_MAX_RETRIES,
        function_params={
            "group_backup_id": group_backup.uuid,
        },
    )


def add_group_backup_commit_task(group_backup):
    """Create the task that commits a consistency-group backup.

    The task does no data-plane RPC: it watches the member backups (which the
    FN_BACKUP runner drives) and publishes the group manifest once every member
    has completed, so it carries no node and only the group backup id.
    """
    return _add_task(
        JobSchedule.FN_GROUP_BACKUP_COMMIT,
        group_backup.cluster_id,
        "",
        "",
        max_retry=constants.BACKUP_TASK_MAX_RETRIES,
        function_params={
            "group_backup_id": group_backup.uuid,
        },
    )


def add_backup_restore_task(source_lvol_id, cluster_id, node_id, backup_id, lvol_name,
                            chain_ids, lvol_id="", s3_config=None):
    """Create the task that restores an S3 backup chain into a new lvol.

    Unlike every other task type, this does not go through ``_add_task``: its
    creation has to be atomic with checking that no backup of the SOURCE
    chain (``source_lvol_id`` -- the volume the backup was taken from, not
    ``lvol_id``, the new volume being restored into) is already
    ``MERGING``/``DELETING``, so a delete or merge cannot slip into the gap
    between that check and the task actually existing. See
    ``DBController.create_backup_restore_task_if_chain_clear``.

    Args:
        s3_config: set when the backup lives in a bucket that is not the
            cluster's own, so the runner has to attach a device of its own to
            read it. The runner names that device after the backup, owns it,
            and deletes it -- scrubbing this field -- once the restore reaches
            a terminal state. Unset, the restore reads through the device the
            node already has for the cluster's own bucket.

    Raises:
        PreconditionError: the source chain is being merged or deleted.
    """
    task, reason = db.create_backup_restore_task_if_chain_clear(
        source_lvol_id, cluster_id, node_id,
        function_params={
            "backup_id": backup_id,
            "lvol_name": lvol_name,
            "lvol_id": lvol_id,
            "chain_ids": chain_ids,
            "s3_config": s3_config,
        },
        max_retry=constants.BACKUP_MAX_RETRIES,
    )
    if task is None:
        raise PreconditionError(reason)
    tasks_events.task_create(task)
    return task.uuid


def _queue_backup_delete_task(task: JobSchedule, lvol_id: str) -> tuple[bool, str | None]:
    """Queue ``task`` (an FN_BACKUP_DELETE or FN_BACKUP_DELETE_CHAIN task)
    through the one atomic admission gate both share, keyed by ``lvol_id``
    (``DBController.ensure_backup_delete_task``): at most one open task of
    either type per chain, admitted exclusively rather than deduped
    scan-then-write (F2/F3 of docs/reviews/backup-deletion-review-round3.md).

    Returns ``(True, None)`` once queued, or ``(False, reason)`` if the chain
    already has one open -- "busy, try again", the same shape
    ``backup_controller.delete_backups`` already gave a MERGING sibling before
    this gate existed.
    """
    active_id, created = db.ensure_backup_delete_task(task, lvol_id)
    if not created:
        return False, (f"volume {lvol_id}'s backup chain is busy with another "
                       f"delete/merge task ({active_id}); try again once it finishes")
    tasks_events.task_create(task)
    return True, None


def add_backup_delete_task(cluster_id, node_id, lvol_id, backup_id) -> tuple[bool, str | None]:
    """Queue the task that deletes (or folds into its successor) one backup.

    The target is not claimed (MERGING/DELETING) yet by the time this is
    called: that now happens as the first thing the task's own execution does
    (``tasks_runner_backup._run_backup_delete``), re-validating every
    precondition fresh, rather than here (F2/F3 of
    docs/reviews/backup-deletion-review-round3.md) -- closing the crash
    window between a claim committing and its task existing, since neither
    can happen without the other any more. One task per ``backup_id`` covers
    both the direct-delete and fold-into-successor cases: the runner decides
    which, at execution time, from the backup's current status and chain.

    max_retry is ``BACKUP_MAX_RETRIES``, the longer ceiling restore and the
    former standalone merge task used -- not ``BACKUP_TASK_MAX_RETRIES`` (the
    chain-delete task's own, shorter one): a fold-into-successor that gives up
    mid-merge cannot be cleanly retried from scratch, the same reasoning
    ``BACKUP_TASK_MAX_RETRIES``'s docstring gives for merge. Since this task
    covers that case too now (D5/D8), it keeps that ceiling for both branches.

    Returns ``(True, None)`` once the task is queued, or ``(False, reason)``
    if ``lvol_id``'s chain already has one open -- see
    ``_queue_backup_delete_task``.
    """
    task = _new_job_schedule(
        JobSchedule.FN_BACKUP_DELETE, cluster_id, node_id, "",
        constants.BACKUP_MAX_RETRIES,
        {"lvol_id": lvol_id, "backup_id": backup_id})
    return _queue_backup_delete_task(task, lvol_id)


def add_backup_delete_chain_task(cluster_id, node_id, lvol_id) -> tuple[bool, str | None]:
    """Queue the task that deletes every backup of one volume -- a direct S3
    delete, never a merge: nothing outside the volume's own chain survives to
    chain against any of its members.

    Shares ``add_backup_delete_task``'s admission gate, keyed by the same
    ``lvol_id``: a single-backup delete and a whole-chain delete requested for
    the same volume mutually exclude each other, whichever is admitted first,
    instead of one superseding the other. This REPLACES the cancel-and-
    supersede dance this function used to run on an open single-backup
    ``FN_BACKUP_DELETE`` task of one of the volume's members -- the mechanism
    that produced F2's two-tasks-on-one-backup window in the first place --
    rather than hardening it (F2/F3 of
    docs/reviews/backup-deletion-review-round3.md). The trade-off: an
    operator who escalates from "delete one backup" to "delete the whole
    volume" while the narrower delete is still open now gets "busy, retry"
    instead of immediate takeover.

    Returns ``(True, None)`` once the task is queued, or ``(False, reason)``
    if ``lvol_id``'s chain already has one open -- see
    ``_queue_backup_delete_task``.
    """
    task = _new_job_schedule(
        JobSchedule.FN_BACKUP_DELETE_CHAIN, cluster_id, node_id, "",
        constants.BACKUP_TASK_MAX_RETRIES,
        {"lvol_id": lvol_id})
    return _queue_backup_delete_task(task, lvol_id)


def _check_snap_instance_on_node(snapshot_id: str , node_id: str):
    snapshot = db.get_snapshot_by_id(snapshot_id)
    # Nothing to queue when the base already has its copy on the target, or a
    # replication of it is already queued. Without these checks every
    # replication task of a clone (every migrated volume is one) queued its
    # base again: bf8 2026-11-02, 66 tasks for one repl_commit base, each
    # answering "already replicated" after ~3.6 s, ~16 % of the serial
    # replication runner -- enough to keep migrations above the cutover gate.
    if snapshot.target_replicated_snap_uuid:
        return
    if _active_snapshot_replication_task(snapshot.cluster_id, snapshot.get_id()):
        return
    for sn_inst in snapshot.instances:
        if sn_inst["lvol"]["node_id"] == node_id:
            logger.info("Snapshot instance found on node, skip adding replication task")
            return

    if snapshot.snap_ref_id:
        prev_snap = db.get_snapshot_by_id(snapshot.snap_ref_id)
        _check_snap_instance_on_node(prev_snap.get_id(), node_id)

    _add_task(JobSchedule.FN_SNAPSHOT_REPLICATION, snapshot.cluster_id, node_id, "",
              function_params={"snapshot_id": snapshot.get_id(), "replicate_to_source": False,
                               "replicate_as_snap_instance": True},
              send_to_cluster_log=False)


def _active_snapshot_replication_task(cluster_id, snapshot_id):
    """An open (not done, not canceled) replication task of *snapshot_id*."""
    for task in db.get_job_tasks(cluster_id):
        if (task.function_name == JobSchedule.FN_SNAPSHOT_REPLICATION
                and task.status != JobSchedule.STATUS_DONE and not task.canceled
                and (task.function_params or {}).get("snapshot_id") == snapshot_id):
            return task.uuid
    return False


def add_snapshot_replication_task(cluster_id, node_id, snapshot_id, replicate_to_source=False,
                                  dest_lvol_id=None):
    """``dest_lvol_id`` carries the replication destination for a snapshot
    whose own lvol has none: a chain-ancestor transfer (a fail-over base, a
    user snapshot from before the policy) resolves its target node and pool
    from the policy-managed DESCENDANT volume it is being replicated for.
    The param is propagated when that task enqueues ITS ancestor, so a whole
    base chain replicates bottom-up against one destination."""
    if not replicate_to_source:
        snapshot = db.get_snapshot_by_id(snapshot_id)
        if snapshot.snap_ref_id:
            prev_snap = db.get_snapshot_by_id(snapshot.snap_ref_id)
            _check_snap_instance_on_node(prev_snap.get_id(), node_id)

    function_params = {"snapshot_id": snapshot_id, "replicate_to_source": replicate_to_source}
    if dest_lvol_id:
        function_params["dest_lvol_id"] = dest_lvol_id
    return _add_task(JobSchedule.FN_SNAPSHOT_REPLICATION, cluster_id, node_id, "",
                     function_params=function_params,
                     send_to_cluster_log=False)


def get_active_replication_final_task(cluster_id, lvol_id):
    """Return the UUID of an active (non-done, non-cancelled) replication
    cutover task for *lvol_id*, or False."""
    for task in db.get_job_tasks(cluster_id):
        if task.function_name == JobSchedule.FN_REPLICATION_FINAL and task.canceled is False:
            if task.status != JobSchedule.STATUS_DONE and task.function_params.get("lvol_id") == lvol_id:
                return task.uuid
    return False


def cutover_is_freezing(task, now=None):
    """True while a replication cutover task may be inside its IO freeze, or
    has already moved the volume -- either way it must not be canceled.

    The runner stamps ``freeze_started_at`` right before it fences the source
    and drops it when a final step fails. A freeze is bounded by SPDK's final
    step limit, so a stamp older than REPL_CUTOVER_FREEZE_GUARD_SEC is a pass
    that died mid-freeze, not one still freezing.
    """
    params = task.function_params or {}
    if params.get("end_time"):
        return True
    started = params.get("freeze_started_at")
    if not started:
        return False
    now = time.time() if now is None else now
    return now - float(started) < constants.REPL_CUTOVER_FREEZE_GUARD_SEC


def replication_final_task_freezing(tasks, lvol_id):
    """True when an active cutover task of *lvol_id* among *tasks* is freezing."""
    return any(
        t.function_name == JobSchedule.FN_REPLICATION_FINAL
        and not t.canceled and t.status != JobSchedule.STATUS_DONE
        and (t.function_params or {}).get("lvol_id") == lvol_id
        and cutover_is_freezing(t)
        for t in tasks)


def cancel_cutover_unless_freezing(task):
    """Cancel a replication cutover task unless it is freezing; atomically, so
    a freeze that starts between the caller's read and this write wins.

    Returns True if this call canceled it. The runner then ends the task and
    its on_finish reverts the relationship and deletes the clone.
    """
    def _guard(fresh):
        if fresh.status == JobSchedule.STATUS_DONE or cutover_is_freezing(fresh):
            return False
        return _flag_canceled(fresh)

    return _cancel_atomically(task, _guard) is not None


def get_replication_final_task(cluster_id, lvol_id):
    """Return the UUID of the replication cutover task a new commit of *lvol_id*
    would repeat, or False: one queued or running, or one that finished the
    cutover while the relationship it cut over still stands. A finished
    cutover leaves the source in place until delete_source retires it, and a
    commit then would build a second clone. A fail-back back to the source
    removes that relationship, and a later commit of the same volume is a new
    cutover. A task that ended without the cutover is not returned either.

    One indexed read of the cluster's cutover tasks serves both checks."""
    finished = []
    for task in db.get_job_tasks_by_function(cluster_id, JobSchedule.FN_REPLICATION_FINAL):
        if task.canceled is not False or task.function_params.get("lvol_id") != lvol_id:
            continue
        if task.status != JobSchedule.STATUS_DONE:
            return task.uuid
        if task.function_result == "cutover done":
            finished.append(task)
    for task in finished:
        if _cutover_stands(task.function_params.get("replication_id")):
            return task.uuid
    return False


def _cutover_stands(replication_id):
    """Whether the relationship a cutover cut over is still recorded as cut
    over. A fail-back removes the prior relationship when it completes."""
    if not replication_id:
        return False
    try:
        rep = db.get_lvol_replication_by_id(replication_id)
    except KeyError:
        return False
    return rep.state == LVolReplication.STATE_CUTOVER_DONE


def add_replication_final_task(cluster_id, src_node_id, function_params):
    """Create the JobSchedule task that drives a cross-cluster replication
    cutover (freeze + final delta + ANA flip).

    function_params must carry: lvol_id, src_node_id, tgt_node_id,
    tgt_lvol_composite, tgt_map_id, tgt_snap_composite, operation, replication_id,
    final_state.
    """
    return _add_task(JobSchedule.FN_REPLICATION_FINAL, cluster_id, src_node_id, "",
                     function_params=function_params, send_to_cluster_log=False)


def add_sync_resync_task(cluster_id, owner_node_id, lvs_name):
    """Queue the catch-up of ``lvs_name`` (owned by ``owner_node_id``) after a
    zone desync, unless the LVS has an active one - every instance of a volume
    pushes its own zone-unavailable event, and they all ask for the same
    resync. Returns the new task's UUID, or False when one exists.

    Check and create are one transaction over the LVS's sync state
    (DBController.ensure_sync_resync_task), which the resync runner's DONE
    decision also takes (DBController.finish_sync_resync): concurrent callers
    never create two, and an event recorded before this call is either seen
    by that decision or finds the task DONE here.
    """
    task_obj = JobSchedule()
    task_obj.uuid = str(uuid.uuid4())
    task_obj.cluster_id = cluster_id
    task_obj.node_id = owner_node_id
    task_obj.date = int(time.time())
    task_obj.function_name = JobSchedule.FN_SYNC_RESYNC
    task_obj.function_params = {"lvs_name": lvs_name}
    task_obj.max_retry = -1
    task_obj.status = JobSchedule.STATUS_NEW
    task_id, created = db.ensure_sync_resync_task(task_obj, lvs_name)
    if not created:
        logger.info(f"Task found, skip adding new task: {task_id}")
        return False
    tasks_events.task_create(task_obj)
    return task_id


def add_sync_promote_task(cluster_id, owner_node_id, *, site, lvol_ids, owners, lost_site="",
                          fence=False):
    """Queue the promote of ``lvol_ids`` to ``site`` (sync replication,
    FN_SYNC_PROMOTE); ``owners`` maps each LVS the promote may move to its
    owner id; ``lost_site`` names the site whose disaster gate judges the
    promote ("" for a planned promote); ``fence``: the request is a disaster
    fail-over of ``lost_site``, which the runner fences first - without it a
    promote queued while a site is recorded never fences it. Returns
    ``(task_id, created)``: when one of those LVS already has an active (not
    done, not canceled) promote task, that task's id and False - checked and
    created in one transaction (DBController.ensure_sync_promote_task)."""
    task_obj = JobSchedule()
    task_obj.uuid = str(uuid.uuid4())
    task_obj.cluster_id = cluster_id
    task_obj.node_id = owner_node_id
    task_obj.date = int(time.time())
    task_obj.function_name = JobSchedule.FN_SYNC_PROMOTE
    task_obj.function_params = {"site": site, "lvol_ids": list(lvol_ids),
                                "lvs_names": sorted(owners), "owners": dict(owners),
                                "moves": {}, "transferring": [], "lost_site": lost_site,
                                "fence": fence}
    # A pass ends the task itself; max_retry, enforced by the shared task
    # driver, bounds only the passes an unexpected error interrupts
    # (tasks_runner_sync_promote).
    task_obj.max_retry = constants.SYNC_PROMOTE_MAX_UNEXPECTED_ERRORS
    task_obj.status = JobSchedule.STATUS_NEW
    task_id, created = db.ensure_sync_promote_task(task_obj, sorted(owners))
    if created:
        tasks_events.task_create(task_obj)
    else:
        logger.info(f"Sync promote task found, skip adding new task: {task_id}")
    return task_id, created


def add_sync_site_fence_task(cluster_id, site):
    """Queue the site-level fence of ``site`` (sync replication,
    FN_SYNC_SITE_FENCE): the disaster site steps, run once for the whole
    site by the promote runner. Returns ``(task_id, created)``: when the site
    already has a fence task in progress, that task's id and False - checked
    and created in one transaction (DBController.ensure_sync_site_fence_task)."""
    task_obj = JobSchedule()
    task_obj.uuid = str(uuid.uuid4())
    task_obj.cluster_id = cluster_id
    task_obj.date = int(time.time())
    task_obj.function_name = JobSchedule.FN_SYNC_SITE_FENCE
    # ``lvol_ids`` empty: the site steps fence every volume led from the site,
    # none excepted (a promote excepts the volumes it moves).
    task_obj.function_params = {"site": site, "lvol_ids": []}
    # As a promote: a pass ends the task itself, max_retry bounds only the
    # passes an unexpected error interrupts.
    task_obj.max_retry = constants.SYNC_PROMOTE_MAX_UNEXPECTED_ERRORS
    task_obj.status = JobSchedule.STATUS_NEW
    task_id, created = db.ensure_sync_site_fence_task(task_obj, site)
    if created:
        tasks_events.task_create(task_obj)
    else:
        logger.info(f"Sync site fence task found, skip adding new task: {task_id}")
    return task_id, created


def get_active_lvol_migration(node_id):
    """Return active LVolMigration records with ``node_id`` as source or target."""
    return [
        m for m in db.get_migrations()
        if m.is_active() and node_id in (m.source_node_id, m.target_node_id)
    ]
