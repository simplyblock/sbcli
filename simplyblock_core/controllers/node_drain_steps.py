"""The two node-removal phases a Kubernetes drain drives on its own.

``remove_storage_node`` runs the whole removal as one call: shutdown, own
replicas, JM, hosted replicas, verify, finalize, devices. That is the right shape
for ``sbctl sn remove``, and the wrong one for an operator, which has to report
progress and fail a step at a time. Under Kubernetes the drain is the
StorageNodeOps CR, and it needs the device rebuild and the replica reallocation
as separate, restartable steps with something to poll.

Both steps are the same phase functions ``remove_storage_node`` already calls,
driven here to completion in a worker thread:

* ``_fail_and_migrate_node_devices`` fails every data device and waits for the
  rebuild onto peers. It skips devices already ``failed_and_migrated``, so
  re-driving it is how it makes progress rather than something to guard against.
  It leaves the journal alone: taking this node's JM out of its peers' JC groups
  is phase 2 of the removal, and it is only correct after phase 3a has torn down
  this node's own replicas. The drain runs before either.
* ``_relocate_replicas_hosted_on`` reallocates the lvstore replica roles that
  other nodes keep on this one.

Starting either twice is a no-op: a step already running is left alone, and a
step already finished answers from the database. That is what lets a controller
which restarts mid-drain re-POST without restarting the work it is waiting for.

The thread belongs to the process that asked for the step, and so does the
decision what happens to it when that process stops. The caller passes
``start`` to say how the thread is started: the web API passes its own
``operations.start``, whose threads it waits for before it exits. Without one
the thread is a daemon, which is right for a caller that does not outlive its
own call.
"""

import logging
import threading
import time
from collections.abc import Callable
from typing import Protocol

from simplyblock_core.db_controller import DBController
from simplyblock_core.exceptions import NodeTransitionInProgress
from simplyblock_core.models.nvme_device import NVMeDevice

logger = logging.getLogger()

# How long a pass that reports "still migrating" waits before being re-driven.
# The device rebuild moves real data, so this is a coarse poll, not a spin.
_RETRY_INTERVAL_SEC = 10.0

# An upper bound on a single step, so a rebuild that can never finish ends as a
# failed step with a message rather than a thread that lives as long as the
# process does.
_STEP_DEADLINE_SEC = 4 * 60 * 60

#: node_id -> (thread, step_name). Guarded by ``_running_lock``.
_running: dict[tuple[str, str], threading.Thread] = {}
_running_lock = threading.Lock()

#: (node_id, step) -> message, for the last failure a step ended with.
_last_error: dict[tuple[str, str], str] = {}


class StartThread(Protocol):
    """Starts ``target`` on a thread of its own and returns that thread, the
    one ``target`` runs on, already started."""

    def __call__(self, target: Callable[[], None], *, name: str) -> threading.Thread:
        """Start ``target`` and return its thread."""


def _start_daemon(target: Callable[[], None], *, name: str) -> threading.Thread:
    thread = threading.Thread(target=target, name=name, daemon=True)
    thread.start()
    return thread


def _wait_for_next_pass(stopping: Callable[[], bool] | None) -> bool:
    """Wait out the interval between two passes. False when the process that
    drives the step is stopping, which is asked every second of the wait."""
    waited = 0.0
    while waited < _RETRY_INTERVAL_SEC:
        if stopping is not None and stopping():
            return False
        time.sleep(min(1.0, _RETRY_INTERVAL_SEC - waited))
        waited += 1.0
    return not (stopping is not None and stopping())


def _spawn(node_id: str, step: str, drive, start: StartThread | None = None,
           stopping: Callable[[], bool] | None = None) -> bool:
    """Start ``drive`` for one step of one node, unless it is already running.

    Returns True if this call started it, False if it was already in flight --
    both are success for the caller, because the work is under way either way.

    ``start`` is called with ``_running_lock`` held, which the thread takes
    when it ends: it has to return without waiting for the thread.

    ``stopping`` says that the process driving the step is on its way out. The
    step is passes ``_RETRY_INTERVAL_SEC`` apart for up to
    ``_STEP_DEADLINE_SEC``, and a process that waits for its threads before it
    exits would wait that long for this one. The step ends after the pass it is
    in, with no error: every pass is idempotent, and the caller that polls it
    finds it neither running nor failed and drives it again, which is what it
    does when the process is gone.
    """
    key = (node_id, step)
    with _running_lock:
        existing = _running.get(key)
        if existing is not None and existing.is_alive():
            logger.info(f"[DRAIN] {node_id}: {step} already running, not starting a second pass")
            return False
        _last_error.pop(key, None)

        def run():
            deadline = time.time() + _STEP_DEADLINE_SEC
            try:
                while time.time() < deadline:
                    try:
                        if drive():
                            logger.info(f"[DRAIN] {node_id}: {step} complete")
                            return
                    except Exception as e:
                        # Recorded rather than raised: this runs on a worker
                        # thread nobody joins, so an exception that escapes is
                        # a step that stops with the poller none the wiser.
                        logger.exception(f"[DRAIN] {node_id}: {step} raised")
                        _last_error[key] = str(e)
                        return
                    if not _wait_for_next_pass(stopping):
                        logger.info(f"[DRAIN] {node_id}: {step} left between passes, "
                                    f"its process is stopping; the next call drives it on")
                        return
                _last_error[key] = f"{step} did not finish within {_STEP_DEADLINE_SEC}s"
                logger.error(f"[DRAIN] {node_id}: {_last_error[key]}")
            finally:
                with _running_lock:
                    if _running.get(key) is threading.current_thread():
                        del _running[key]

        _running[key] = (start or _start_daemon)(run, name=f"drain-{step}-{node_id[:8]}")
        logger.info(f"[DRAIN] {node_id}: {step} started")
        return True


def _is_running(node_id: str, step: str) -> bool:
    with _running_lock:
        thread = _running.get((node_id, step))
        return thread is not None and thread.is_alive()


def _refuse_during_site_activation(node, db) -> None:
    """A drain step waits for a running site activation of a sync-replication
    cluster, as the removal task does (tasks_runner_node_removal); the
    operator re-POSTs on the retryable refusal."""
    from simplyblock_core.controllers import activation_gate

    blocked_by = activation_gate.site_activation_blocks(db.get_cluster_by_id(node.cluster_id))
    if blocked_by:
        raise NodeTransitionInProgress(f"node {node.get_id()}: {blocked_by}")


def start_device_decommission(node_id: str, start: StartThread | None = None,
                              stopping: Callable[[], bool] | None = None) -> bool:
    """Shut the node down, then rebuild its data devices onto its peers.

    Shutdown comes first, as it does in the CLI removal: a node being removed
    stops serving before anything is moved, and its volumes are served by their
    replicas for the rest of the drain. Both removal paths therefore mean the
    same thing by MIGRATING_DEVICES -- the node is down -- and every check that
    asks "can this node still answer?" gets one answer whichever path is
    driving. When the two disagreed, each such check had to be found the hard
    way, on a live cluster, one at a time.

    The stamp also does the job it always did: failing a device queues a rebuild
    task against every node whose distribs reference it, and the runner will not
    run one on a node that is not ONLINE, so a task queued against this node
    retries for ever while its device never reaches failed_and_migrated. The
    status is what tells the queuing side to skip this node and put its
    distribs' work on a replica peer instead.

    Idempotent: a node already shut down by an earlier pass is left alone, so
    re-POSTing the step does not try to stop it twice.

    ``start`` starts the thread the rebuild runs on (see the module docstring).
    """
    from simplyblock_core import storage_node_ops
    from simplyblock_core.models.storage_node import StorageNode

    db = DBController()
    node = db.get_storage_node_by_id(node_id)
    # A shutdown still running -- the operator's own ShuttingDown step started
    # it -- ends by writing OFFLINE. Stamping MIGRATING_DEVICES under it lost
    # the stamp to that write, and with it the one thing that sends the rebuild
    # of this node's own distribs to a peer (2026-09-30, runs 19 and 24).
    if node.status == StorageNode.STATUS_IN_SHUTDOWN:
        raise NodeTransitionInProgress(
            f"node {node_id} is still shutting down; start the device rebuild once it is offline")
    # Past the device half already: stamping MIGRATING_DEVICES here would move
    # the removal backwards. Nothing to start. (REMOVED_FAILED is a re-drive
    # and does start again.)
    if node.status in (StorageNode.STATUS_MIGRATING_LVOLS, StorageNode.STATUS_IN_REMOVAL,
                       StorageNode.STATUS_REMOVED):
        logger.info(f"[DRAIN] {node_id}: already {node.status}; device rebuild not restarted")
        return False
    _refuse_during_site_activation(node, db)
    # The same predicate remove_storage_node's phase 1 uses: shut down only a
    # node that is actually still running. A node already stopped -- by the
    # operator's own ShuttingDown step, or by an earlier pass of this one, or
    # because it went offline by itself -- is left alone, so the two owners of
    # the shutdown cannot fight over it.
    if node.status in (StorageNode.STATUS_ONLINE,) + StorageNode.DRAINING_STATUSES:
        logger.info(f"[DRAIN] {node_id}: shutting the node down before the drain")
        ret = storage_node_ops.shutdown_storage_node(node_id, force=True)
        if isinstance(ret, tuple):
            ret, reason = ret
            if not ret:
                logger.error(f"[DRAIN] {node_id}: shutdown failed: {reason}")
                return False
        elif not ret:
            logger.error(f"[DRAIN] {node_id}: shutdown failed")
            return False

    # Stamped outside the branch above: the node may already be stopped -- the
    # operator has its own ShuttingDown step -- and it still has to carry the
    # status that says which half of the drain is running, or the queuing side
    # has nothing to skip on and `sbctl sn list` shows a removal that could be
    # anywhere.
    node = DBController().get_storage_node_by_id(node_id)
    if node.status != StorageNode.STATUS_MIGRATING_DEVICES:
        storage_node_ops.set_node_status(
            node_id, StorageNode.STATUS_MIGRATING_DEVICES, caused_by="drain")
        logger.info(f"[DRAIN] {node_id}: marked migrating_devices")

    # Devices only, never the journal. _decommission_node_devices would also
    # run _decommission_node_jm, here, before phase 3a and without the peers
    # that host this node's own replica. On those peers jc_replace_jm then
    # refuses the whole batch (-17, "the replacements do not cover all jm_vuids
    # that use name_old"), the JM is marked removed anyway, and the removal's
    # own phase 2 -- the one call with the right ordering -- finds nothing left
    # to do. Every CRD removal left its two replica peers retrying a dead JM for
    # good (2026-09-29, runs 15-17 on vm12).
    #
    # When every device is rebuilt the node moves on to MIGRATING_LVOLS by
    # itself: that is the end of the removal's first step, and the volume half
    # starts from it.
    def drive():
        node = DBController().get_storage_node_by_id(node_id)
        if not storage_node_ops._fail_and_migrate_node_devices(node):
            return False
        mark_migrating_lvols(node_id)
        return True

    return _spawn(node_id, 'devices', drive, start, stopping)


def device_decommission_progress(node_id: str) -> dict:
    """Where the device rebuild has got to, counted from the devices themselves.

    The device records are the truth here rather than the migration tasks: a
    device reaches ``failed_and_migrated`` only once its data is rebuilt, which
    is the thing the caller is waiting for, and it stays that way across a
    control-plane restart that would lose any in-memory count.
    """
    from simplyblock_core import storage_node_ops

    node = DBController().get_storage_node_by_id(node_id)
    data_devices = [
        dev for dev in (node.nvme_devices or [])
        if dev.status != NVMeDevice.STATUS_JM
    ]
    total = len(data_devices)
    # Counted as "not pending" rather than "== failed_and_migrated" so this and
    # the removal's phase-5 skip agree by construction: they are the same
    # predicate, and a device state that one treats as done must not be one the
    # other still waits for.
    pending = storage_node_ops.data_devices_pending_migration(node)
    completed = total - len(pending)

    error = _last_error.get((node_id, 'devices'))
    running = _is_running(node_id, 'devices')

    return {
        'done': completed == total and not running,
        'total': total,
        'completed': completed,
        # A step that gave up is reported as one failure rather than a count of
        # devices: which device stalled is in the message, and the caller's only
        # decision is whether to carry on, which a single non-zero already
        # settles.
        'failed': 1 if error else 0,
        'message': error or (
            f"{completed} of {total} devices rebuilt onto peers" if total else 'no data devices'
        ),
    }


def mark_migrating_lvols(node_id: str) -> bool:
    """Record that the drain has moved on from devices to volumes.

    The CLI removal stamps both halves itself, because it runs both. The
    Kubernetes drain runs only the device half through this module -- the
    volume half is the operator creating VolumeMigration CRs -- so without
    this the node would sit in MIGRATING_DEVICES for the whole of a phase it
    finished long ago, and `sbctl sn list` would disagree with the CR about
    which step a removal is on.

    Idempotent, and never moves a node backwards: a removal that has already
    reached IN_REMOVAL or beyond keeps the status it has.
    """
    from simplyblock_core import storage_node_ops
    from simplyblock_core.models.storage_node import StorageNode

    node = DBController().get_storage_node_by_id(node_id)
    if node.status == StorageNode.STATUS_MIGRATING_LVOLS:
        return True
    if node.status in StorageNode.REMOVAL_SHUT_DOWN_STATUSES and \
            node.status != StorageNode.STATUS_MIGRATING_DEVICES:
        logger.info(f"[DRAIN] {node_id}: past the volume phase already ({node.status}); "
                    f"not stamping migrating_lvols")
        return True

    storage_node_ops.set_node_status(
        node_id, StorageNode.STATUS_MIGRATING_LVOLS, caused_by="drain")
    logger.info(f"[DRAIN] {node_id}: marked migrating_lvols")
    return True


def prepare_node_for_removal(node_id: str, force_remove: bool = False,
                             start: StartThread | None = None,
                             stopping: Callable[[], bool] | None = None) -> dict:
    """The removal's first step: admit, shut down, rebuild the devices.

    1. The same admission checks remove_storage_node makes (FTT headroom,
       failure-domain balance, replica-relocation feasibility, active tasks),
       except "no snapshots on the node": the volumes and their snapshots are
       migrated after this. A refusal raises PreconditionError and changes
       nothing; a running site activation (sync replication) raises the
       retryable NodeTransitionInProgress, also before any change.
    2. PENDING_REMOVAL is stamped. There is no way back from it: every later
       status only moves forward, and a failure leaves the node to be driven
       again, not resumed.
    3. The node is shut down and its devices rebuilt onto its peers
       (start_device_decommission); when that finishes the node is
       MIGRATING_LVOLS.

    Idempotent. On a node already past admission (pending_removal or later)
    it only makes sure the device rebuild is running; on one already past the
    device half it does nothing. Returns the node status and whether this call
    started the rebuild.

    ``start`` starts the thread the rebuild runs on (see the module docstring).
    """
    from simplyblock_core import storage_node_ops
    from simplyblock_core.exceptions import PreconditionError
    from simplyblock_core.models.storage_node import StorageNode

    db = DBController()
    node = db.get_storage_node_by_id(node_id)
    if node.status == StorageNode.STATUS_REMOVED:
        raise PreconditionError(f"node {node_id} is already removed")

    if node.status not in StorageNode.DEPARTING_STATUSES:
        _refuse_during_site_activation(node, db)
        ok, reason = storage_node_ops.check_removal_admission(
            node, db, force_remove=force_remove, check_snapshots=False)
        if not ok:
            raise PreconditionError(f"Can not remove node {node_id}: {reason}")
        storage_node_ops.set_node_status(
            node_id, StorageNode.STATUS_PENDING_REMOVAL, caused_by="remove")
        logger.info(f"[DRAIN] {node_id}: marked pending_removal")

    started = start_device_decommission(node_id, start=start, stopping=stopping)
    return {'status': db.get_storage_node_by_id(node_id).status, 'started': started}


def prepare_progress(node_id: str) -> dict:
    """The first step's progress: the device rebuild, plus the node status.

    ``done`` once the node has left the first step -- MIGRATING_LVOLS or
    later -- which happens only after every device is rebuilt.
    """
    from simplyblock_core.models.storage_node import StorageNode

    progress = device_decommission_progress(node_id)
    status = DBController().get_storage_node_by_id(node_id).status
    progress['node_status'] = status
    progress['done'] = progress['done'] and status in (
        StorageNode.STATUS_MIGRATING_LVOLS, StorageNode.STATUS_IN_REMOVAL,
        StorageNode.STATUS_REMOVED)
    return progress


def verify_node_drained(node_id: str) -> dict:
    """The removal's second step, closing the volume half: is anything left?

    The volumes are moved by the caller (on Kubernetes, the operator's
    VolumeMigration CRs); this is the control plane's own check that the node
    no longer hosts a volume or a snapshot, before the node DELETE dismantles
    it. It moves no data and changes no status.
    """
    from simplyblock_core import storage_node_ops

    db = DBController()
    lvols = [lv.get_id() for lv in db.get_lvols_by_node_id(node_id)]
    snaps = [sn.get_id() for sn in db.get_snapshots()
             if sn.deleted is False
             and storage_node_ops._snapshot_lives_on_node(sn, node_id, db)]
    return {'drained': not lvols and not snaps, 'lvols': lvols, 'snapshots': snaps}


# Replica-role reallocation deliberately has no step here.
#
# It is phase 3b of the control plane's removal, and it has a precondition the
# drain cannot meet: phase 3a frees the departing node's OWN replica slots
# first, and 3b needs those slots to have anywhere to move into. Exposed as a
# drain step it ran without 3a, so on a cluster whose replica slots are all
# occupied it found no free slot, walked the ring of occupants and refused on a
# cycle -- and the step retried that for four hours (2026-09-26, a 7-node FTT2
# cluster where every node was the next one's secondary).
#
# The removal owns that ordering, so the drain hands the node to it: once the
# volumes are off, the node is deleted and remove_storage_node does 3a then 3b
# exactly as it always did.


def _reset_for_test() -> None:
    """Drop the in-process step state. Tests only."""
    with _running_lock:
        _running.clear()
    _last_error.clear()


__all__ = [
    'device_decommission_progress',
    'mark_migrating_lvols',
    'prepare_node_for_removal',
    'prepare_progress',
    'start_device_decommission',
    'verify_node_drained',
]
