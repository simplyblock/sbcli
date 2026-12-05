import datetime
import time

from simplyblock_core import constants, db_controller, storage_node_ops, utils
from simplyblock_core.controllers import (
    device_controller,
    health_controller,
    storage_events,
    tasks_controller,
)
from simplyblock_core.models.cluster import Cluster
from simplyblock_core.models.job_schedule import JobSchedule
from simplyblock_core.models.lock import (
    DbLock,
    DbLockBusyError,
    DbLockLostError,
    DbLockUnavailableError,
)
from simplyblock_core.models.nvme_device import NVMeDevice
from simplyblock_core.models.storage_node import StorageNode
from simplyblock_core.rpc_client import RPCException
from simplyblock_core.services.task_runner_base import (
    Ending,
    RunnerSpec,
    TaskAbort,
    TaskDefer,
    TaskProgress,
    TaskRetry,
    checkpoint,
    drop_params,
    finish_done,
    rearm,
    serve,
    set_result,
)
from simplyblock_core.snode_client import SNodeClientException

logger = utils.get_logger(__name__)

# get DB controller
db = db_controller.DBController()

utils.init_sentry_sdk()


def _parallel_restart_allowed(node):
    """The two sanctioned cases for restarting nodes in parallel: a drained
    suspension (full-cluster recovery — every node offline, no client IO), and
    a fully-dead failure domain (no domain member ONLINE, so parallel recovery
    cannot touch served IO).

    Decides both the dispatch mode and whether the peer-exclusion pre-check in
    task_runner_node applies. The two must agree: a task fanned out in parallel
    would otherwise immediately defer on the very peers it was dispatched
    alongside.
    """
    cluster = db.get_cluster_by_id(node.cluster_id)
    if cluster.status == Cluster.STATUS_SUSPENDED and cluster.suspend_drain_complete:
        return True
    return storage_node_ops.fd_dead_recovery_allowed(db, node)


def _deferred_by_drain(cluster, task) -> bool:
    """Whether a queued node restart waits for a drain: a SUSPENDED cluster
    still being drained to all-offline, or - sync replication - the node's site
    being drained or any site being activated
    (tasks_controller.is_auto_restart_paused). A node no longer in the
    database is judged by the cluster-wide pause alone."""
    try:
        node = db.get_storage_node_by_id(task.node_id)
    except KeyError:
        node = None
    if not tasks_controller.is_auto_restart_paused(cluster, node):
        return False
    logger.info("Cluster %s: a drain or a site activation is running (cluster suspended, "
                "the node's site draining, or a site being activated); deferring "
                "node-restart task %s", cluster.get_id(), task.uuid)
    return True


def _is_eligible(task, cluster):
    """Suspend recovery: while a SUSPENDED cluster is still being drained to
    all-offline, pause node restarts. Executing one now would fight the
    auto-shutdown and re-create the wedged half-restarted state we are fixing.
    The task re-polls without consuming a retry and runs once the drain
    completes. The same for a node of a sync-replication site being drained,
    and for every node while a site activation runs (_deferred_by_drain)."""
    if task.function_name != JobSchedule.FN_NODE_RESTART:
        return True
    return not _deferred_by_drain(db.get_cluster_by_id(cluster.get_id()), task)


def _serialize(task, cluster):
    if task.function_name != JobSchedule.FN_NODE_RESTART or not task.node_id:
        return True
    try:
        return not _parallel_restart_allowed(db.get_storage_node_by_id(task.node_id))
    except KeyError:
        return True


def _get_node_unavailable_devices_count(node_id):
    node = db.get_storage_node_by_id(node_id)
    devices = []
    for dev in node.nvme_devices:
        if dev.status == NVMeDevice.STATUS_UNAVAILABLE:
            devices.append(dev)
    return len(devices)


def _get_device(task):
    node = db.get_storage_node_by_id(task.node_id)
    for dev in node.nvme_devices:
        if dev.get_id() == task.device_id:
            return dev


def _validate_no_task_node_restart(cluster_id, node_id):
    tasks = db.get_job_tasks(cluster_id)
    for task in tasks:
        if task.function_name == JobSchedule.FN_NODE_RESTART and task.node_id == node_id:
            if task.status != JobSchedule.STATUS_DONE:
                logger.info(f"Task found, skip adding new task: {task.get_id()}")
                return False
    return True


def _ensure_spdk_killed(node):
    """Best-effort kill of the SPDK process on the node before we mark it
    OFFLINE. Without this, flipping the status to OFFLINE while SPDK is still
    running produces a DB-vs-data-plane split: the DB says the node is not
    serving, but SPDK is actually still serving IO — and a subsequent
    restart_storage_node would spin up a second SPDK on top.

    Returns True if we are confident the data plane is not serving (SPDK
    killed successfully, or the node API is unreachable which implies the
    process is also unreachable). Returns False only when the node API is
    reachable but spdk_process_kill raised — in that narrow case we don't
    know for sure whether SPDK is gone, so the caller should leave the DB
    state as-is and let a later attempt retry.
    """
    if not health_controller._check_node_api(node):
        # Node API is down; the SPDK process on the same host is not reachable
        # to serve IO either. Safe to proceed.
        logger.info(
            f"Node {node.get_id()} API unreachable at {node.mgmt_ip}:5000; "
            f"assuming SPDK is not serving"
        )
        return True

    # Short-circuit when the SPDK container is already gone (common after a
    # `docker kill spdk_*`: by the time this task body runs, SNodeAPI reports
    # the container in `exited` state).  Skipping the kill RPC avoids a ~30 s
    # retry-then-timeout cycle on an already-dead container.
    try:
        client = node.client(timeout=5, retry=2)
        is_up, _ = client.spdk_process_is_up(node.rpc_port, node.cluster_id)
        if not is_up:
            logger.info(
                f"SPDK on {node.get_id()} already not running; skipping kill"
            )
            return True
    except Exception as exc:
        # If the probe itself fails, fall through and try the kill — it's
        # the conservative path (better to over-kill than leave SPDK serving).
        logger.warning(
            f"spdk_process_is_up probe failed on {node.get_id()}: {exc}; "
            f"proceeding with kill"
        )

    try:
        logger.info(f"Killing SPDK on node {node.get_id()} (rpc_port={node.rpc_port})")
        node.client(timeout=10, retry=5).spdk_process_kill(node.rpc_port, node.cluster_id)
    except SNodeClientException as exc:
        logger.error(
            f"Failed to kill SPDK on {node.get_id()}: {exc}; "
            f"leaving DB state unchanged to avoid split-brain"
        )
        return False
    except Exception as exc:
        # Other transport errors — treat as unreachable (process also unreachable).
        logger.warning(
            f"spdk_process_kill transport error on {node.get_id()}: {exc}; "
            f"assuming SPDK is not serving"
        )
        return True

    # Confirm the process is actually gone before reporting success. The kill
    # RPC returns as soon as SIGKILL is *delivered* — the SNodeAPI handler does
    # not wait for the kernel reap or dockerd record cleanup — so trusting its
    # bare return races a subsequent spdk_process_start that would launch a
    # fresh SPDK while the old instance (or its teardown) is still settling.
    # That is the kill/start race behind the 2026-06-03 LVS_8720 zero-leader
    # outage. Poll spdk_process_is_up (a Unix-socket liveness probe) until it
    # reports down, bounded; refuse to declare "killed" if it never does.
    deadline = time.time() + 30
    while time.time() < deadline:
        try:
            is_up, _ = node.client(timeout=5, retry=2).spdk_process_is_up(
                node.rpc_port, node.cluster_id)
        except Exception as exc:
            logger.warning(
                f"spdk_process_is_up confirm-probe failed on {node.get_id()}: "
                f"{exc}; assuming SPDK is down"
            )
            return True
        if not is_up:
            logger.info(f"Confirmed SPDK down on {node.get_id()} after kill")
            return True
        time.sleep(2)

    logger.error(
        f"SPDK on {node.get_id()} still up 30s after kill; refusing to report it "
        f"killed (would race a fresh spdk_process_start)"
    )
    return False


def _reset_if_transient(node_id, expired_claim=None):
    """Roll the node back to STATUS_OFFLINE if a partial shutdown/restart
    left it stuck in an intermediate CP state. Without this, a failed
    attempt leaves the node pinned in STATUS_IN_SHUTDOWN or STATUS_RESTARTING,
    which (a) blocks future restart attempts via the mutual-exclusion guard,
    and (b) causes peers' cluster_map health checks to fail cluster-wide.

    Before flipping to OFFLINE we confirm the SPDK process is not running
    on the node's host — otherwise we'd risk a split-brain where the DB
    says OFFLINE but SPDK is still serving IO.

    ``expired_claim`` is for the caller that decided on a restart claim whose
    driver is gone: the (owner, timestamp) it read. A restart asked for again
    takes such a claim over, and the reset below takes tens of seconds, so the
    reset is done under a claim of its own: taken in the one transaction that
    finds ``expired_claim`` unchanged, held while the SPDK is taken down and
    the status written, and released after. A claim refreshed or taken over
    since it was read keeps its SPDK, and a restart that comes during the
    reset is refused by a live claim, as it is under any other driver. Where
    the SPDK cannot be confirmed down, the claim is given back as it was
    found, and the next pass finds the node as this one did.
    """
    try:
        node = db.get_storage_node_by_id(node_id)
    except KeyError:
        return
    if node.status not in (StorageNode.STATUS_IN_SHUTDOWN, StorageNode.STATUS_RESTARTING):
        return
    if expired_claim is None:
        _reset_to_offline(node)
        return

    own_claim = (storage_node_ops._new_restart_claim_token(), str(datetime.datetime.now(datetime.UTC)))
    if node.status != StorageNode.STATUS_RESTARTING or not db.replace_node_restart_claim(
            node_id, expired_claim, own_claim):
        logger.info(
            f"Node {node_id} is no longer under the restart claim {expired_claim[0]} last "
            f"refreshed at {expired_claim[1]}; leaving it to its driver")
        return
    reset = False
    try:
        reset = _reset_to_offline(node, claim_owner=own_claim[0])
    finally:
        if reset:
            db.release_node_restart_claim(node_id, own_claim[0])
        else:
            db.replace_node_restart_claim(node_id, own_claim, expired_claim)


def _reset_to_offline(node, claim_owner=None):
    """Confirm the node's SPDK down and write it OFFLINE; whether it did.
    ``claim_owner`` is the restart claim the caller holds on the node, which
    the status is written for."""
    node_id = node.get_id()
    logger.warning(
        f"Node {node_id} left in {node.status} after failed restart attempt; "
        f"verifying SPDK is not serving before resetting to OFFLINE"
    )
    if not _ensure_spdk_killed(node):
        logger.error(
            f"Could not confirm SPDK is down on {node_id}; refusing to flip to "
            f"OFFLINE to avoid split-brain. Next retry will attempt again."
        )
        return False
    # Only the claimed write names the claim, so the unclaimed one keeps the
    # call every other caller of this reset has always made.
    for_claim = {} if claim_owner is None else {"claim_owner": claim_owner}
    try:
        # Tag as restart_cleanup so the RESTARTING-lock guard in
        # set_node_status admits this transition (we've just verified
        # SPDK is dead, so the lock is no longer protecting anything).
        written = storage_node_ops.set_node_status(
            node_id, StorageNode.STATUS_OFFLINE, caused_by="restart_cleanup", **for_claim)
    except Exception as exc:
        logger.error(f"Failed to reset node {node_id} to OFFLINE: {exc}")
        return False
    if written:
        logger.info(f"Node {node_id} reset to OFFLINE (SPDK confirmed down)")
    return bool(written)


def task_runner(task):
    if task.function_name == JobSchedule.FN_DEV_RESTART:
        return task_runner_device(task)
    if task.function_name == JobSchedule.FN_NODE_RESTART:
        return task_runner_node(task)
    if task.function_name == JobSchedule.FN_JM_RAID_RESHAPE:
        return task_runner_jm_reshape(task)


# Consecutive polls, one runner cycle apart, that must find every journal in
# sync before a rebuilt JM raid counts as resynchronised: the journal
# coordinator starts its replication a few seconds after the new JM connects,
# and a poll that lands before that reads "in sync" too.
JM_RESHAPE_READY_POLLS = 3


def _jm_reshape_record_blocker(task) -> str:
    """The part of _jm_reshape_blocker that is read from the database alone:
    the cluster, its nodes and its open tasks. No node is asked anything."""
    cluster = db.get_cluster_by_id(task.cluster_id)
    if cluster.status != Cluster.STATUS_ACTIVE:
        return f"cluster is {cluster.status}"
    for peer in db.get_storage_nodes_by_cluster_id(task.cluster_id):
        if peer.status not in (StorageNode.STATUS_ONLINE, StorageNode.STATUS_REMOVED):
            return f"node {peer.get_id()} is {peer.status}"
    blocking = tasks_controller.get_jm_raid_reshape_blocking_tasks(task.cluster_id)
    if blocking:
        return f"task {blocking[0].function_name} {blocking[0].uuid} is open"
    for other in tasks_controller.get_active_jm_raid_reshape_tasks(task.cluster_id):
        if other.uuid != task.uuid and other.function_params.get("phase"):
            return f"the JM raid of node {other.node_id} is being rebuilt"
    return ""


def _jm_reshape_blocker(task, node) -> str:
    """Why the JM raid rebuild of ``node`` must not start now, or "".

    The rebuild leaves the node without a journal copy of its own until the
    resync is done, so it starts only when nothing else is in the way: every
    node online, the cluster active, no data movement or restart queued, no
    other node being rebuilt, every journal this JM belongs to in sync and
    held by another JM that is online (device_controller.
    jm_raid_reshape_unsafe), and every member of the new raid present."""
    blocker = _jm_reshape_record_blocker(task)
    if blocker:
        return blocker
    pending = device_controller.jm_resync_pending(node)
    if pending:
        return f"journal not in sync: {'; '.join(pending)}"
    unsafe, _ = device_controller.jm_raid_reshape_unsafe(node)
    if unsafe:
        return unsafe
    return device_controller.jm_raid_reshape_not_ready(node)


def task_runner_jm_reshape(task):
    """Rebuild the JM raid of the task's node over its current devices and
    wait for the journal resync (device_controller.reshape_jm_raid).

    Three stages, recorded in function_params["phase"] so that a runner that
    dies in between carries on where it was: not started (every precondition
    is checked, nothing was touched), "rebuild" (the old JM stack is being or
    was taken down; the build is repeated until it succeeds), "resync" (the
    new JM is up; every journal it is a copy of is synchronised on its LVS
    leader once, then polled until all of them are in sync).

    Once the old JM is down the task does not give up and cannot be canceled
    away: a failed build is repeated on every cycle without consuming a retry,
    and a task that would end in the "rebuild" or the "resync" stage is kept
    in it (_finish_task). A node left online without a JM, or with one that
    was built empty and never synchronised, by a task that ended quietly, is
    the outcome this is written against.

    The "rebuild" stage says that the old JM may be down, not that it is.
    That it is, the task records itself, as ``taken_down``, in the moment
    before the rebuild deletes the first piece of the stack; the record of
    the JM does not tell, as other code writes it too. A task found in the
    stage without it starts over from "not started": the checks that let a
    rebuild begin were made for a moment that has passed, and every one of
    them is made again.

    The node's devices can change again while the task runs. A task that
    finds the raid no longer matching them when the journals are in sync
    starts over as well, so that the change is not lost with a task that
    reports the rebuild done."""
    try:
        node = db.get_storage_node_by_id(task.node_id)
    except KeyError:
        raise TaskAbort("node not found")
    if node.status == StorageNode.STATUS_REMOVED:
        raise TaskAbort("node is removed")
    if node.status != StorageNode.STATUS_ONLINE:
        raise TaskDefer(f"node is {node.status}")

    phase = task.function_params.get("phase")
    if phase == "rebuild" and not task.function_params.get("taken_down"):
        task = drop_params(task, "phase", "from_members", "down_reported")
        if task is None:
            raise TaskAbort("canceled before the JM raid rebuild started")
        phase = None
    if not phase:
        if not device_controller.jm_raid_reshape_needed(node):
            set_result(task, "JM raid already matches the node's devices")
            return
        # A node that does not answer one of the checks is a reason to wait,
        # not a failed attempt: nothing was begun, and a task that runs out
        # of retries here ends with the rebuild never made.
        try:
            unsafe, permanent = device_controller.jm_raid_reshape_unsafe(node)
            blocker = "" if unsafe and permanent else _jm_reshape_blocker(task, node)
        except RPCException as e:
            raise TaskDefer(f"JM raid rebuild waits: a node did not answer the checks ({e})")
        if unsafe and permanent:
            # No other copy of the journal, and none to wait for.
            storage_events.jm_raid_not_rebuilt(node, unsafe)
            set_result(task, f"JM raid not rebuilt: {unsafe}")
            return
        if blocker:
            raise TaskDefer(f"JM raid rebuild waits: {blocker}")
        # What the checks read from the database, and the record of the
        # stage, are one step for the whole cluster: two runner hosts would
        # otherwise each find it quiet for a different node at the same
        # moment, as neither task is in a stage the other's check could see.
        # The nodes were asked above, outside the lock, which is held for
        # these reads and one write only; from here on the stage on the row
        # is what holds the others up.
        try:
            with DbLock(f"jm_raid_reshape/{task.cluster_id}",
                        timeout=constants.JM_RESHAPE_START_LOCK_WAIT_SEC):
                blocker = _jm_reshape_record_blocker(task)
                if blocker:
                    raise TaskDefer(f"JM raid rebuild waits: {blocker}")
                staged = checkpoint(task, phase="rebuild",
                                    from_members=list(node.jm_device.jm_nvme_bdev_list))
        except (DbLockBusyError, DbLockUnavailableError) as e:
            raise TaskDefer(f"JM raid rebuild waits: the start of a rebuild is not free ({e})")
        except DbLockLostError as e:
            # The stage may be on the row, and another task may have recorded
            # its own since: this one starts over.
            drop_params(task, "phase", "from_members")
            raise TaskDefer(f"JM raid rebuild waits: the start of the rebuild was interrupted ({e})")
        if staged is None:
            raise TaskAbort("canceled before the JM raid rebuild started")
        task = staged
        phase = "rebuild"

    if phase == "rebuild":
        was_down = bool(task.function_params.get("taken_down"))
        down = [was_down]

        def _taking_down():
            # The last moment before the JM goes: recorded on the task, so
            # that whatever ends this attempt, the task knows the JM is gone.
            if not was_down and checkpoint(task, taken_down=True) is None:
                raise TaskAbort("canceled before the JM was taken down")
            down[0] = True

        try:
            members = device_controller.reshape_jm_raid(
                node.get_id(), from_members=task.function_params.get("from_members"),
                taken_down=was_down, before_first_delete=_taking_down)
        except (device_controller.JMReshapeNotReady, device_controller.JMReshapeError,
                RPCException) as e:
            if isinstance(e, device_controller.JMStackUntouched) and not was_down:
                down[0] = False
            if not down[0]:
                # Nothing was taken down: a member that is not there, a call
                # that failed before the first delete, or that delete refused
                # with its piece left in place. The stage is dropped with it,
                # so that the attempt that follows checks every precondition
                # again and not only the one that failed here. On a task
                # canceled meanwhile as well: its terminal commit reads these.
                drop_params(task, "phase", "from_members", "taken_down", on_canceled=True)
                raise TaskDefer(f"JM raid rebuild waits: {e}")
            if not task.function_params.get("down_reported"):
                storage_events.jm_raid_rebuild_failing(node, str(e))
                checkpoint(task, down_reported=True)
            raise TaskProgress(f"JM raid rebuild failed, the node has no JM until it succeeds: {e}")
        # The JM was built empty just now: whatever an earlier pass through
        # this stage synchronised (a second runner that took the task over
        # while this one was stalled) is gone with the JM it went to.
        task = checkpoint(task, phase="resync", members=members, ready_polls=0,
                          synced=[], sync_calls=0)
        if task is None:
            # Canceled meanwhile. The JM is rebuilt and empty, so the task is
            # kept and carries on with the resync (_finish_task).
            raise TaskAbort("canceled after the JM raid was rebuilt")
        # The journal coordinator needs a few seconds to see the new JM and
        # start replicating to it; a poll before that reads "in sync".
        time.sleep(5)

    node = db.get_storage_node_by_id(task.node_id)
    # Every journal the new JM is a copy of is synchronised on its LVS leader
    # once: the journal coordinator does not replicate by itself to a JM that
    # was away for less than 15 seconds, and a rebuild is faster than that
    # (device_controller.start_jm_resync).
    # A node that did not connect to the new JM is connected now: a journal
    # is synchronised only over a connection, and the task does not end
    # while one is missing (device_controller.jm_resync_pending).
    try:
        device_controller.connect_peers_to_jm(node.get_id())
    except RPCException as e:
        raise TaskProgress(f"connecting the other nodes to the rebuilt JM: {e}")
    synced = list(task.function_params.get("synced", []))
    started = device_controller.start_jm_resync(node, synced)
    if started:
        sync_calls = int(task.function_params.get("sync_calls", 0)) + 1
        checkpoint(task, ready_polls=0, sync_calls=sync_calls,
                   synced=sorted(set(synced) | set(started)))
        raise TaskProgress(f"journal synchronisation started for {started}")
    pending = device_controller.jm_resync_pending(node)
    if pending:
        if task.function_params.get("ready_polls"):
            checkpoint(task, ready_polls=0)
        raise TaskProgress(f"journal resync running: {'; '.join(pending)}")
    # "In sync" is what the leader reports for an empty JM too. A journal
    # counts only once its explicit synchronisation was started successfully;
    # one whose call failed is tried again on the next cycle.
    unsynced = sorted(set(device_controller.jm_journal_names(node)) - set(synced))
    if unsynced:
        raise TaskProgress(f"journal synchronisation not started yet for {unsynced}")
    polls = int(task.function_params.get("ready_polls", 0)) + 1
    if polls < JM_RESHAPE_READY_POLLS:
        checkpoint(task, ready_polls=polls)
        raise TaskProgress(f"journals in sync ({polls}/{JM_RESHAPE_READY_POLLS} polls)")
    if device_controller.jm_raid_reshape_needed(db.get_storage_node_by_id(task.node_id)):
        # A device of the node changed while this ran, and the task that
        # change queued was folded into this one. The JM is in sync, so it
        # starts over like a task that has touched nothing.
        drop_params(task, "phase", "from_members", "taken_down", "members", "synced",
                    "ready_polls", "sync_calls", "down_reported")
        raise TaskProgress("the node's devices changed during the rebuild; rebuilding again")
    set_result(task, f"JM raid rebuilt over {task.function_params.get('members')}; journals in sync")


def task_runner_device(task):
    device = _get_device(task)

    if not _validate_no_task_node_restart(task.cluster_id, task.node_id):
        # The node-level restart supersedes this device-level one.
        device_controller.device_set_unavailable(device.get_id())
        raise TaskAbort("canceled: node restart found")

    node = db.get_storage_node_by_id(task.node_id)
    if node.status != StorageNode.STATUS_ONLINE:
        logger.error(f"Node is not online: {node.get_id()}, retry")
        raise TaskRetry("Node is offline")

    if device.status == NVMeDevice.STATUS_ONLINE and device.io_error is False:
        logger.info(f"Device is online: {device.get_id()}")
        set_result(task, "Device is online")
        return

    if device.status in [NVMeDevice.STATUS_REMOVED, NVMeDevice.STATUS_FAILED]:
        logger.info(f"Device is not unavailable: {device.get_id()}, {device.status} , stopping task")
        raise TaskAbort(f"stopped because dev is {device.status}")

    # set device online for the first 3 retries
    if task.retry < 3:
        logger.info(f"Set device online {device.get_id()}")
        device_controller.device_set_io_error(device.get_id(), False)
        device_controller.device_set_state(device.get_id(), NVMeDevice.STATUS_ONLINE)
    else:
        logger.info(f"Restarting device {device.get_id()}")
        device_controller.restart_device(device.get_id(), force=True)

    # check device status
    time.sleep(5)
    device = _get_device(task)
    if device.status != NVMeDevice.STATUS_ONLINE or device.io_error is not False:
        raise TaskRetry(f"Device is {device.status}, retry")

    logger.info(f"Device is online: {device.get_id()}")
    set_result(task, "done")
    tasks_controller.add_device_mig_task_for_node(task.node_id)


def _give_up_on_device(task):
    """The retry ceiling has terminated a device-restart task."""
    device = _get_device(task)
    if device is None:
        return
    device_controller.device_set_unavailable(device.get_id())
    device_controller.device_set_retries_exhausted(device.get_id(), True)


def _jm_reshape_owed(task) -> str:
    """The stage a JM raid rebuild task must still finish, or "".

    What the task began and did not finish (tasks_controller.
    jm_raid_reshape_task_owes), unless its node is gone. In the "resync"
    stage that matters as much as in "rebuild": the journal coordinator does
    not replicate by itself to a JM that was away for less than 15 seconds,
    and the leader reports such a JM ready (device_controller.
    start_jm_resync), so nothing else would fill it and the gap would show
    at the node's next restart."""
    owed = tasks_controller.jm_raid_reshape_task_owes(task)
    if not owed:
        return ""
    try:
        node = db.get_storage_node_by_id(task.node_id)
    except KeyError:
        return ""
    if node.status == StorageNode.STATUS_REMOVED:
        return ""
    return owed


def _report_kept(task, owed, ending, result):
    """Says in the cluster's events that a rebuild task was kept. A task that
    fails the same way every time is kept without end, cannot be canceled and
    holds up the rebuild of every other node; the log line alone would leave
    it looking slow. The task is kept whether or not this is written."""
    try:
        node = db.get_storage_node_by_id(task.node_id)
    except KeyError:
        return
    storage_events.jm_raid_rebuild_kept(
        node, task.uuid, owed, ending.value, result, int(task.function_params.get("kept") or 0))


def _finish_task(task, ending, result):
    """Driver finish: the terminal commit of every task of this runner.

    A JM raid rebuild that is canceled, aborted or out of retries while it
    still owes a stage (_jm_reshape_owed) is not ended: the row is committed
    back to NEW in that stage, in the one transaction that would have ended
    it, so no runner that dies and no failed write can leave the task DONE
    with the stage owed. A task kept in "resync" forgets which journals it
    synchronised and synchronises all of them again. Everything else is the
    driver's own DONE."""
    if task.function_name == JobSchedule.FN_JM_RAID_RESHAPE and ending is not Ending.SUCCEEDED:
        owed = _jm_reshape_owed(task)
        if owed:
            logger.warning("JM raid rebuild task %s of node %s would end in the %s stage (%s: %s); "
                           "keeping it", task.uuid, task.node_id, owed, ending.value, result)
            kept = rearm(
                task, f"{result}; kept, the JM raid rebuild still owes its {owed} stage",
                context=SPEC_NAME,
                drop_params=("synced", "ready_polls") if owed == "resync" else (),
                count_param="kept")
            if kept is not None:
                _report_kept(kept, owed, ending, result)
            return kept
    return finish_done(task, result, context=SPEC_NAME)


def _abandon_task(task):
    """Driver on_finish: the terminal paths a handler never reaches.

    Only two need anything. The retry ceiling gives up on the target, which for
    a node means parking it OFFLINE and re-queueing, and for a device means
    marking it unavailable and out of retries. A cancellation stops a device
    task retrying forever. Everything else — success, the aborts the handler
    raises itself — leaves the target alone.
    """
    ceiling_reached = 0 <= task.max_retry <= task.retry

    if task.function_name == JobSchedule.FN_JM_RAID_RESHAPE:
        # Ended with nothing owed (_finish_task); it has no device to mark.
        return

    if task.function_name == JobSchedule.FN_NODE_RESTART:
        if ceiling_reached and not task.canceled:
            _give_up_on_node(task)
        return

    if task.canceled:
        device = _get_device(task)
        if device is not None:
            device_controller.device_set_retries_exhausted(device.get_id(), True)
    elif ceiling_reached:
        _give_up_on_device(task)


def _give_up_on_node(task):
    """The retry ceiling has terminated a node-restart task. Reached through
    the driver's on_finish, since the handler never sees that path."""
    # restart_cleanup: this task ran try_set_node_restarting earlier
    # and is the lock owner; tagging unblocks the RESTARTING-lock
    # guard so the giving-up flip lands.
    storage_node_ops.set_node_status(
        task.node_id, StorageNode.STATUS_OFFLINE, caused_by="restart_cleanup")
    # Re-queue a fresh auto-restart task so the node does not get
    # stranded in OFFLINE forever. Without this, the legitimate
    # auto-restart trigger (set_node_offline) won't fire either —
    # it skips when status is already OFFLINE — so the only path
    # back is operator intervention. Hours-of-backoff exhaustion
    # almost always means a long peer-side recovery is in flight;
    # once it clears, the new task can succeed.
    try:
        node_obj = db.get_storage_node_by_id(task.node_id)
        tasks_controller.add_node_to_auto_restart(node_obj)
    except KeyError:
        logger.debug(
            f"Node {task.node_id} no longer exists, skipping auto-restart re-queue")
    except Exception as exc:
        logger.error(f"Failed to re-queue auto-restart for {task.node_id}: {exc}")


def task_runner_node(task):
    try:
        node = db.get_storage_node_by_id(task.node_id)
    except KeyError:
        raise TaskAbort("node not found")

    if node.status in [StorageNode.STATUS_REMOVED, StorageNode.STATUS_SCHEDULABLE]:
        logger.info(f"Node is {node.status}, stopping task")
        raise TaskAbort(f"Node is {node.status}, stopping")
    # DOWN used to short-circuit here too. After removing the monitor's
    # set_node_online (which previously did DOWN -> ONLINE on health-check
    # pass), DOWN must be handled by this runner: shutdown + restart drives
    # the node through IN_RESTART -> ONLINE, which is the only legal path.

    # The node-restart task is meant to fix the NODE, not individual devices.
    # Previously this short-circuit also required `unavailable_devices_count
    # == 0`, which meant a node that was ONLINE but still had any residual
    # UNAVAILABLE device (a routine transient right after an outage — peer
    # nodes call device_set_unavailable on the target's remote-device records
    # and clearing those is decoupled from the target node's own restart
    # completion) would be treated as "still broken", and the runner would
    # slam through another shutdown + restart cycle even though the node was
    # serving IO just fine. That produced visible online → in_shutdown →
    # offline → in_restart cycles.
    #
    # Device-level recovery has its own task type (add_device_to_auto_restart
    # / FN_DEV_RESTART); this one only needs the NODE to be healthy.
    #
    # CRITICAL: short-circuit on ANY ONLINE status, regardless of health_check.
    # health_check=False can be set by the health service for many non-fatal
    # reasons (peer-side device records, port checks, transient lvstore
    # consistency blips). A destructive SPDK kill+restart on a serving node is
    # never the right remedy for those — they have dedicated tasks
    # (FN_DEV_RESTART, FN_PORT_ALLOW, peer-side recreate_lvstore). Requiring
    # health_check==True here caused observable online → in_shutdown → offline
    # cycles when an FN_NODE_RESTART task queued during a legitimate OFFLINE
    # window was consumed later, after the node had come back ONLINE but with
    # a still-False health_check from auxiliary checks.
    if node.status == StorageNode.STATUS_ONLINE:
        logger.info(f"Node is online: {node.get_id()}")
        set_result(task, "Node is online")
        return

    # A restart already in flight makes this task redundant — unless it is our
    # own from an earlier attempt. This used to be inferred from the task still
    # being NEW/SUSPENDED, which no longer distinguishes anything now that the
    # driver moves the task to RUNNING before calling; the marker below records
    # the fact directly, and also covers an attempt that issued the restart and
    # then died, whose RESTARTING is ours to finish rather than defer to.
    if (node.status == StorageNode.STATUS_RESTARTING
            and not task.function_params.get("restart_issued")):
        logger.info("Node is restarting, stopping task")
        raise TaskAbort("Node is restarting")

    # Peer-restart mutual-exclusion pre-check: if any peer is RESTARTING
    # or IN_SHUTDOWN we cannot proceed (try_set_node_restarting in the
    # restart impl uses an FDB-tx with the same predicate and would fail
    # acquisition). This is purely transient — burning a retry on a lock
    # we know we can't acquire just collapses the backoff budget, so it
    # defers instead: no retry consumed, re-polled on the next short pass.
    # Once the peer finishes its transition, this check passes and we
    # proceed with a fresh budget.
    #
    # Skipped only for a SUSPENDED **and drained** cluster: recovery restarts
    # run in parallel then (see the dispatch loop below) so peers in
    # RESTARTING / IN_SHUTDOWN are expected, not a conflict. The FDB guard in
    # restart_storage_node is relaxed the same way (allow_concurrent_peers).
    # An operator-caused suspension never drains — its survivors still serve
    # IO — so it keeps the full pre-check.
    if not _parallel_restart_allowed(node):
        # Strict one-restart-at-a-time outside the two sanctioned cases:
        # drained suspension, and a fully-dead failure domain
        # (fd_dead_recovery_allowed — no domain member ONLINE, so parallel
        # recovery cannot touch served IO; see the predicate's docstring).
        # The former relaxation that fanned out same-domain restarts while
        # the domain was still SERVING (2026-07-16 violation: parallel
        # in_restart while DEGRADED) remains removed.
        for peer in db.get_storage_nodes_by_cluster_id(node.cluster_id):
            if peer.get_id() == node.get_id():
                continue
            if peer.status in (StorageNode.STATUS_RESTARTING,
                               StorageNode.STATUS_IN_SHUTDOWN):
                raise TaskDefer(f"Peer {peer.get_id()[:8]} is {peer.status}; "
                                f"deferring (no retry consumed)")

    # is node reachable?
    ping_check = health_controller._check_node_ping(node.mgmt_ip)
    logger.info(f"Check: ping mgmt ip {node.mgmt_ip} ... {ping_check}")
    node_api_check = health_controller._check_node_api(node)
    logger.info(f"Check: node API {node.mgmt_ip}:5000 ... {node_api_check}")
    # A node on the pod network holds its data addresses inside the SPDK pod,
    # and _check_ping_from_node asks that pod's proxy. A node that is down to
    # be restarted has no pod to answer, so the probe can only be inconclusive
    # and would hold the restart back forever (Talos lab, 2026-10-25: every
    # node stayed "unreachable" after a reboot). The restart recreates the pod
    # and verifies its attachment itself, so the host-side prerequisite is the
    # management path alone.
    node_data_nic_ping_check = node.on_pod_network
    if node.on_pod_network:
        logger.info("Check: data nic lives in the SPDK pod the restart recreates ... skipped")
    for data_nic in ([] if node.on_pod_network else node.data_nics):
        if data_nic.ip4_address:
            data_ping_check = health_controller._check_ping_from_node(data_nic.listen_address, ifname=data_nic.if_name, node=node)
            logger.info(f"Check: ping data nic {data_nic.ip4_address} ... {data_ping_check}")
            # data_ping_check is tri-state (True/False/None): None means the
            # SnodeAPI call itself errored/timed out (inconclusive), not that
            # the ping failed. `|=` against None raises TypeError and crashes
            # task processing every retry, wedging the task in a non-DONE
            # state forever. Only an explicit True should flip this to True.
            if data_ping_check is True:
                node_data_nic_ping_check = True
    if not ping_check or not node_api_check or not node_data_nic_ping_check:
        logger.info(f"Node is not reachable: {task.node_id}, retry")
        raise TaskRetry("Node is unreachable, retry")

    # Last-line defense before the destructive shutdown/restart sequence:
    # everything above ran against reads taken seconds ago (the reachability
    # checks alone take a while). A cancellation committed meanwhile
    # (set_node_status(ONLINE) -> cancel_pending_node_restart_tasks) must stop
    # this entry HERE — in the 2026-07-29 double restart the second entry never
    # re-checked and force-shut a node that was back up and serving.
    fresh = db.get_task_by_id(task.uuid)
    if fresh is None or fresh.canceled or fresh.status == JobSchedule.STATUS_DONE:
        logger.info(
            f"Task {task.uuid} was canceled/finished concurrently; "
            f"stopping before shutdown")
        raise TaskAbort("canceled")
    task = fresh

    # Cross-actor claim check on a fresh node read: a live driver (e.g. a
    # manual `sn restart`) mid-transition on this node holds the per-node
    # restart claim. Proceeding would shutdown+restart over its in-flight
    # work (2026-08-06 iter-50: this exact path destroyed a CLI restart's
    # SPDK container at finalization). The shutdown/restart guards below
    # would refuse anyway — but only after burning a retry; defer like the
    # peer-exclusion pre-check instead, without consuming the budget. When
    # the driver finishes (node ONLINE cancels this task) or dies (claim
    # expires within RESTART_CLAIM_TTL_SEC), the next cycle proceeds.
    try:
        node = db.get_storage_node_by_id(task.node_id)
    except KeyError:
        raise TaskAbort("node not found")
    if node.status in (StorageNode.STATUS_RESTARTING, StorageNode.STATUS_IN_SHUTDOWN):
        claim_holder = db_controller.restart_claim_active(node)
        if claim_holder:
            raise TaskDefer(f"Node restart claim held by {claim_holder}; "
                            f"deferring (no retry consumed)")

    # Cleanup shutdown before the restart — but only when there is something
    # to clean: a node that is already OFFLINE had SPDK confirmed gone (that
    # is what put it in OFFLINE), so force-shutting it down again only walks
    # it through a pointless offline -> in_shutdown -> offline cycle. And run
    # it at most ONCE per task: re-running the full shutdown on every retry
    # multiplied the state churn during whole-cluster recovery (2026-07-13:
    # every FDB-contention retry replayed in_shutdown -> offline -> in_restart
    # on all 32 nodes). The once-flag is persisted on the task so it survives
    # runner restarts. A node stuck in a non-OFFLINE state from a dead
    # attempt (e.g. RESTARTING) still gets exactly one cleanup shutdown.
    shutdown_needed = (node.status != StorageNode.STATUS_OFFLINE
                       and not task.function_params.get("cleanup_shutdown_done"))
    shutdown_succeeded = not shutdown_needed
    try:
        if shutdown_needed:
            try:
                # shutting down node
                logger.info(f"Shutdown node {node.get_id()}")
                # task.uuid so check_node_shutdown_preconditions recognizes
                # this task as the shutdown's own driver instead of reporting
                # it as a competing restart task.
                ret = storage_node_ops.shutdown_storage_node(
                    node.get_id(), force=True, current_restart_task_id=task.uuid)
                if ret:
                    logger.info("Node shutdown succeeded")
                    shutdown_succeeded = True
                    updated = checkpoint(task, cleanup_shutdown_done=True)
                    if updated is None:
                        # Canceled under us right after the shutdown; do not
                        # drive the restart of a canceled task. The monitor's
                        # offline re-queue scan picks the node up again.
                        raise TaskAbort("canceled during cleanup shutdown")
                    task = updated
                else:
                    logger.error("Node shutdown returned False; will retry after reset")
                time.sleep(3)
            except (TaskAbort, TaskDefer, TaskRetry):
                raise
            except Exception as e:
                logger.error(e)
                # Preserved as a defer, not a failure: this branch never
                # consumed a retry, and restart's give-up has side effects
                # (OFFLINE flip + re-queue) that a changed verdict would start
                # triggering where it previously could not.
                raise TaskDefer(f"cleanup shutdown raised: {e}")
        else:
            logger.info(
                f"Skipping cleanup shutdown for {node.get_id()}: "
                f"status={node.status}, "
                f"already_done={bool(task.function_params.get('cleanup_shutdown_done'))}")

        # Skip the restart step if shutdown did not succeed — restarting on top
        # of a half-shutdown node produced the in_restart hang we're guarding
        # against. Let the outer retry reattempt the whole cycle.
        if not shutdown_succeeded:
            raise TaskRetry("Node shutdown did not succeed")

        try:
            # resetting node
            logger.info(f"Restart node {node.get_id()}")
            # task.uuid, NOT task.get_id(): get_active_node_restart_task (the
            # guard restart_storage_node compares this against) returns the
            # bare uuid, while JobSchedule.get_id() is the composite
            # "cluster/date/uuid" FDB key. Passing the composite here meant
            # the comparison could never match, so this call's own task was
            # never recognized as "ours" — masked only because this call
            # uses force=True, which proceeds past the guard regardless and
            # just logged a spurious "Restart task found" error every time.
            # Recorded before the call: a restart that starts and then loses
            # this process still owns the node's RESTARTING state, and the next
            # attempt must recognise it as ours rather than stopping for it.
            updated = checkpoint(task, restart_issued=True)
            if updated is None:
                raise TaskAbort("canceled before restart")
            task = updated
            ret = storage_node_ops.restart_storage_node(node.get_id(), force=True, current_restart_task_id=task.uuid)
            if ret:
                logger.info("Node restart succeeded")
        except (TaskAbort, TaskDefer, TaskRetry):
            raise
        except Exception as e:
            logger.error(e)
            raise TaskDefer(f"restart raised: {e}")

        time.sleep(3)
        node = db.get_storage_node_by_id(task.node_id)
        if ret and node.status == StorageNode.STATUS_RESTARTING:
            # Self-heal for the silent stale-write race (2026-07-21,
            # d3fc2c16): the restart impl SUCCEEDED and committed the
            # in_restart->online CAS, but within ~2.5s a stale full-object
            # node write resurrected status=in_restart — no event, no log
            # (the [NODE-WRITE] tripwire in BaseModel.write_to_db names the
            # writer on the next occurrence). Without this branch the
            # re-read below declares the successful restart failed and the
            # finally-guard kills SPDK on a healthy, serving node — a
            # 2-minute self-inflicted outage per hit. Re-assert ONLINE
            # (atomic CAS; the FSM allows RESTARTING->ONLINE) and continue.
            # A genuinely new concurrent restart would have logged its own
            # guard acquisition + event; none existed in the incident.
            logger.warning(
                "Node %s reads in_restart although its restart just "
                "succeeded — stale-write resurrection suspected; "
                "re-asserting ONLINE (see [NODE-WRITE] tripwire)",
                task.node_id)
            storage_node_ops.set_node_status(
                task.node_id, StorageNode.STATUS_ONLINE, caused_by="restart")
            node = db.get_storage_node_by_id(task.node_id)
        # Mirrors the task-entry short-circuit: success of THIS task is
        # "node is ONLINE". health_check / residual device UNAVAILABLE flags
        # are the responsibility of other recovery paths (FN_DEV_RESTART,
        # health service auto-fix, peer-side recreate_lvstore). Requiring
        # health_check==True here would cause repeat shutdown+restart cycles
        # of an already-serving node when an auxiliary check happens to be
        # False at the moment we re-read the DB.
        if node.status == StorageNode.STATUS_ONLINE:
            logger.info(f"Node is online: {node.get_id()}")
            set_result(task, "done")
            return

        raise TaskRetry("Node did not come back online")
    finally:
        # On any non-success exit from the shutdown/restart sequence, make sure
        # we don't leave the node pinned in STATUS_IN_SHUTDOWN or
        # STATUS_RESTARTING — both are terminal traps if the task doesn't
        # reach STATUS_ONLINE.
        try:
            post_node = db.get_storage_node_by_id(task.node_id)
            if post_node.status != StorageNode.STATUS_ONLINE:
                _reset_if_transient(task.node_id)
        except KeyError:
            pass
        except Exception as exc:
            logger.error(f"Post-task status reset check failed: {exc}")


# A genuine restart FAILURE first retries at a steady 1-minute cadence for a few
# attempts (so a node that just needs a moment to come back recovers quickly),
# then falls back to exponential backoff capped at
# RESTART_TASK_EXEC_INTERVAL_MAX_SEC. A DEFER (peer-restart mutual exclusion) is
# NOT a failure and does not back off at all — the driver re-polls it next pass.
RESTART_LEAD_IN_RETRIES = 3
RESTART_LEAD_IN_INTERVAL_SEC = 60


def _restart_backoff_seconds(retry):
    """Delay before the next attempt of a FAILED restart (one that consumed a
    retry). First RESTART_LEAD_IN_RETRIES attempts use a constant 1-minute
    cadence; after that exponential backoff applies, continuing upward from the
    lead-in interval and capped at the configured maximum."""
    if retry <= RESTART_LEAD_IN_RETRIES:
        return RESTART_LEAD_IN_INTERVAL_SEC
    exp = RESTART_LEAD_IN_INTERVAL_SEC * (2 ** (retry - RESTART_LEAD_IN_RETRIES))
    return min(exp, constants.RESTART_TASK_EXEC_INTERVAL_MAX_SEC)


# Watchdog for orphaned transitional states. A node whose restart/shutdown
# flow is interrupted (this runner's pod evicted mid-restart during a node
# drain, node crash, ...) is left in STATUS_RESTARTING / STATUS_IN_SHUTDOWN
# with no pending task and no live process owning the transition. Those
# states are locked against outside writers (set_node_status) and the only
# sanctioned cleanup, _reset_if_transient, runs solely while a task for that
# node is being processed — so an ownerless node is wedged forever. The k8s
# operator's nodedrain controller then holds its drain slot waiting for the
# node to come online, deadlocking MachineConfig rollouts cluster-wide
# (incident 2026-07-04: every MCO reboot wedged the rollout until the node
# was manually reset).
#
# First-seen tracking is in-memory: a runner restart resets the clock, which
# only delays recovery by one grace period. Two grace tiers: when the node's
# SPDK pod is absent, nothing can be mid-flight on the data plane and we
# recover fast; when a pod exists, an unseen foreground CLI restart (which
# holds no task and looks ownerless to this check) may be driving it, and
# resetting under it would kill the SPDK it just started — so wait long
# enough for any legitimate restart to finish.
#
# A restart's driver is seen through the per-node restart claim it refreshes
# while it runs (constants.RESTART_CLAIM_TTL_SEC). For a node in_restart the
# claim decides before the tiers do. Under an expired one the driver is gone,
# an API pod replaced by a rollout of its Deployment mid-restart, and the node
# is recovered (2026-12-01: a MachineConfig rollout stood still for 20 minutes
# on a node whose claim was 17 minutes past its 3-minute lifetime). Under a
# fresh one a driver is at work and the node is left alone past the tiers. The
# tiers remain for a node that carries no claim, and for a shutdown, which
# takes none.
#
# Neither reading is taken at first sight for more than it says:
#
# * An expired claim is acted on once it has stayed as it is, owner and
#   timestamp, for EXPIRED_CLAIM_CONFIRM_SEC, two heartbeats. A driver whose
#   heartbeat was held up by what held this watchdog up too (a FoundationDB
#   stall) is one heartbeat late when the watchdog reads again, and is not
#   gone. And the claim's age is the driver host's clock against this one's:
#   two clocks more than the claim's lifetime apart make every claim read
#   expired, and a live driver's still advances with each heartbeat.
# * A fresh claim says its process is alive, not that the restart advances:
#   the heartbeat is a thread of its own. It is still a driver, which acts on
#   the node and writes its outcome when it ends, so a restart that is still
#   claimed after CLAIMED_STATE_GRACE_SEC is reported, every
#   CLAIMED_STATE_REPORT_SEC, and left to it. Resetting it killed the SPDK of
#   a restart that was only slow (an lvstore load of over an hour), and the
#   driver then wrote its failure over the restart queued in its place.
#
# These timers are this process's own observations of how long it has seen a
# state, as _transitional_first_seen always was; what they are compared
# against, the claim, is the record every process shares.
_transitional_first_seen: dict = {}
# node id -> ((owner, timestamp), when this process first read that claim expired)
_claim_expired_first_seen: dict = {}
_claimed_state_reported: dict = {}
ORPHANED_STATE_GRACE_SEC = 20 * 60
ORPHANED_STATE_FAST_GRACE_SEC = 5 * 60
EXPIRED_CLAIM_CONFIRM_SEC = 2 * constants.RESTART_CLAIM_HEARTBEAT_SEC
CLAIMED_STATE_GRACE_SEC = 60 * 60
CLAIMED_STATE_REPORT_SEC = 10 * 60


def _spdk_pod_exists(node):
    """Whether the node's SPDK pod exists (kubernetes mode). Used only to
    pick the watchdog grace tier — on any doubt return True so the
    conservative (long) tier applies."""
    try:
        cluster = db.get_cluster_by_id(node.cluster_id)
        if cluster.mode != "kubernetes":
            return True
        utils.load_kube_config_with_fallback()
        from kubernetes import client as k8s_client
        namespace = getattr(node, "cr_namespace", "") or constants.K8S_NAMESPACE
        prefix = f"snode-spdk-pod-{node.rpc_port}-"
        for pod in k8s_client.CoreV1Api().list_namespaced_pod(namespace=namespace).items:
            if pod.metadata.name.startswith(prefix):
                return True
        return False
    except Exception as e:
        logger.debug(f"SPDK pod lookup failed for {node.get_id()}: {e}")
        return True


def _watchdog_orphaned_transitional_nodes(cluster_id):
    """Detect nodes stuck in a transitional CP state with no restart task
    owning them, and route them through the sanctioned recovery: verify the
    data plane is down, reset to OFFLINE (_reset_if_transient), then queue a
    normal auto-restart task."""
    for node in db.get_storage_nodes_by_cluster_id(cluster_id):
        node_id = node.get_id()
        if node.status not in (StorageNode.STATUS_RESTARTING, StorageNode.STATUS_IN_SHUTDOWN):
            _transitional_first_seen.pop(node_id, None)
            _claim_expired_first_seen.pop(node_id, None)
            _claimed_state_reported.pop(node_id, None)
            continue
        # An unfinished restart task owns this state; its own flow calls
        # _reset_if_transient when appropriate.
        if not _validate_no_task_node_restart(cluster_id, node_id):
            _transitional_first_seen.pop(node_id, None)
            _claim_expired_first_seen.pop(node_id, None)
            continue
        restarting = node.status == StorageNode.STATUS_RESTARTING
        expired = restarting and db_controller.restart_claim_expired(node)
        if not expired:
            _claim_expired_first_seen.pop(node_id, None)
        first_seen = _transitional_first_seen.setdefault(node_id, time.time())
        elapsed = time.time() - first_seen
        if expired:
            claim = (node.restart_claim_owner, node.restart_claim_ts)
            seen_claim, since = _claim_expired_first_seen.get(node_id, (None, 0.0))
            if seen_claim != claim:
                _claim_expired_first_seen[node_id] = (claim, time.time())
                continue
            if time.time() - since < EXPIRED_CLAIM_CONFIRM_SEC:
                continue
            logger.warning(
                f"Node {node_id} is {node.status} under a restart claim that "
                f"{node.restart_claim_owner} last refreshed at {node.restart_claim_ts}; "
                f"its driver is gone, attempting reset to OFFLINE")
            _reset_if_transient(node_id, expired_claim=claim)
        elif restarting and db_controller.restart_claim_active(node):
            if elapsed < CLAIMED_STATE_GRACE_SEC:
                continue
            if time.time() - _claimed_state_reported.get(node_id, 0.0) >= CLAIMED_STATE_REPORT_SEC:
                _claimed_state_reported[node_id] = time.time()
                logger.error(
                    f"Node {node_id} has been {node.status} for {int(elapsed)}s under a restart "
                    f"claim {node.restart_claim_owner} still refreshes: its driver is alive and "
                    f"the restart does not end. Left to its driver; ending that process frees "
                    f"the node for a reset")
            continue
        else:
            grace = ORPHANED_STATE_GRACE_SEC if _spdk_pod_exists(node) else ORPHANED_STATE_FAST_GRACE_SEC
            if elapsed < grace:
                continue
            logger.warning(
                f"Node {node_id} stuck in {node.status} for {int(elapsed)}s with no "
                f"restart task owning it; attempting reset to OFFLINE")
            _reset_if_transient(node_id)
        node = db.get_storage_node_by_id(node_id)
        if node.status == StorageNode.STATUS_OFFLINE:
            _transitional_first_seen.pop(node_id, None)
            if tasks_controller.add_node_to_auto_restart(node):
                logger.info(f"Queued auto-restart for recovered node {node_id}")


SPEC_NAME = "tasks-runner-restart"

SPEC = RunnerSpec(
    name=SPEC_NAME,
    function_names=[JobSchedule.FN_DEV_RESTART, JobSchedule.FN_NODE_RESTART,
                    JobSchedule.FN_JM_RAID_RESHAPE],
    handler=task_runner,
    finish=_finish_task,
    on_finish=_abandon_task,
    on_cycle=lambda cluster: _watchdog_orphaned_transitional_nodes(cluster.get_id()),
    is_eligible=_is_eligible,
    interval=constants.TASK_EXEC_INTERVAL_SEC,
    # Parallel restart execution for SUSPENDED clusters: during full-cluster
    # recovery every node is offline and no client IO flows, so node restarts
    # cannot violate FTT and are fanned out (~70 s each; strictly sequential
    # recovery of a 32-node cluster took ~38 min, 2026-07-08). The per-primary
    # consistency of the cross-node connect section is preserved by
    # storage_node_ops._remote_connect_gate, and the peer-exclusion guards
    # (the pre-check in task_runner_node + try_set_node_restarting) are relaxed
    # under exactly the same condition. Online clusters stay sequential.
    concurrency=constants.NODE_RESTART_MAX_PARALLEL_SUSPENDED,
    serialize=_serialize,
    # Never two restart tasks for the same node at once: multiple node_restart
    # tasks can be queued for one node (escalation + requeue paths), and
    # excluding by task alone let them run concurrently — each kill-and-
    # restarting the same SPDK out from under the other, flipping the node
    # offline/in_restart in a loop (2026-07-10 mass-reboot recovery: 79
    # concurrent same-node dispatches, nodes bouncing for 10+ minutes).
    exclusion_key=lambda task: task.node_id or None,
    backoff=_restart_backoff_seconds,
)


def main():
    serve(SPEC)


if __name__ == "__main__":
    main()
