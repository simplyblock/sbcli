import collections
import threading
import time
from datetime import datetime
from typing import Any

import fdb

from simplyblock_core import (
    constants,
    db_controller,
    distr_controller,
    multi_attach,
    rpc_client,
    utils,
)
from simplyblock_core.arbitration import events as arbitration_events
from simplyblock_core.controllers import (
    control_plane_controller,
    device_controller,
    events_controller,
    storage_events,
    sync_replication_controller,
)
from simplyblock_core.models.events import EventObj
from simplyblock_core.models.nvme_device import NVMeDevice
from simplyblock_core.models.storage_node import StorageNode

utils.init_sentry_sdk()
logger = utils.get_logger(__name__)

# get DB controller
db = db_controller.DBController()


def cluster_of(snode):
    """The node's cluster record (read per event batch; remote-JM events are rare)."""
    return db.get_cluster_by_id(snode.cluster_id)

EVENTS_LIST = ['SPDK_BDEV_EVENT_REMOVE', "error_open", 'error_read', "error_write", "error_unmap",
               "error_write_cannot_allocate"]

# A nominally "healthy" remote NVMe controller normally earns its device a pass
# on an IO-timeout error event (the error is assumed transient). A controller can
# however stay "connected" while its IO keeps timing out (wedged/slow device,
# stuck or duplicate qpair), producing an endless timeout/reset loop with the
# device never excluded (incident 2026-06-24: storage_id 31 skipped 38x while the
# distrib kept using it). To escalate without over-reacting to a single node's
# bad path, we require a QUORUM: a majority of the online consumer nodes must
# EACH have timed out to the device >= REMOTE_IO_TIMEOUT_LIMIT times (recently)
# before the device is forced globally UNAVAILABLE.
REMOTE_IO_TIMEOUT_LIMIT = 1          # per-node IO-error reports before that node "votes" the device bad
# One ~8s IO-timeout cycle reports a batch (read/write/unmap within ~200ms);
# debounce so a single batch advances a node's count once.
REMOTE_IO_TIMEOUT_DEBOUNCE_SEC = 6.0
# Reset/validity window: a node's vote only counts toward quorum if it reported
# an IO error this recently. If a quorum is not reached while votes are live they
# expire and the accumulation resets — so sporadic, non-concurrent errors spread
# over a long period never add up to an exclusion.
REMOTE_IO_VOTE_VALIDITY_SEC = 300.0  # 5 min
_REMOTE_IO_TIMEOUT_MESSAGES = ('error_read', 'error_write', 'error_unmap')

# Two devices on the SAME home node reach IO-error quorum a few seconds apart:
# their events are processed on independent per-node collector threads, and the
# first device to trip clears its own votes on force (below). So the raw
# "does a sibling also have quorum right now" check is racy -- when device A trips
# it may not yet see device B's quorum, and once A forces+clears, B (tripping a
# moment later) can no longer see A's. To recognize the node outage regardless of
# ordering, we ALSO remember which devices were just quorum-forced: if a sibling
# was force-marked within this window, the current trip is node-wide, not a bad
# device. Must comfortably exceed the inter-sibling trip gap (observed ~2s).
SIBLING_FORCE_EVIDENCE_SEC = 30.0

# Shared across the per-node collector threads (one process). Keyed by
# (event_node_id, device_id) -> (count, last_io_error_ts).
_remote_timeout_lock = threading.Lock()
_remote_timeout_votes: dict = {}

# device_id -> wall-clock ts of the last remote-IO-quorum force. Lets a sibling
# tripping shortly after recognize a node-wide outage even though the first
# device's votes were cleared on force.
_recent_quorum_force_lock = threading.Lock()
_recent_quorum_forced: dict = {}


def _record_remote_timeout(event_node_id, device_id):
    """Debounced per-(reporting-node, device) IO-error vote counter. Also purges
    votes older than the validity window so the quorum accumulation resets once a
    device stops erroring."""
    now = time.time()
    with _remote_timeout_lock:
        cnt, tsc = _remote_timeout_votes.get((event_node_id, device_id), (0, 0.0))
        if now - tsc > REMOTE_IO_TIMEOUT_DEBOUNCE_SEC:
            cnt += 1
        _remote_timeout_votes[(event_node_id, device_id)] = (cnt, now)
        stale = [k for k, (_, t) in _remote_timeout_votes.items()
                 if now - t > REMOTE_IO_VOTE_VALIDITY_SEC]
        for k in stale:
            del _remote_timeout_votes[k]


def _remote_timeout_quorum_reached(device_id, other_nodes):
    """Quorum check over the cluster's nodes other than the device's home node.

    other_nodes: list of (node_id, is_online) for every cluster node except the
    device's home node (removed nodes already filtered out by the caller).

    A node is a VOTER if it has recently timed out to this device
    >= REMOTE_IO_TIMEOUT_LIMIT times -- even if it has since gone offline: a node
    that already decided the device is bad keeps its vote (and stays in the
    denominator). A node counts toward the quorum DENOMINATOR if it is either
    currently online or already a voter; an offline node that never reached the
    limit counts toward neither. Quorum = N // 2 + 1 over that denominator
    (always >= 1; if the denominator is 0 -- e.g. only the home node is online and
    nobody has voted -- no quorum is possible and the device is not excluded).
    """
    now = time.time()
    denom = 0
    voters = 0
    with _remote_timeout_lock:
        for node_id, is_online in other_nodes:
            cnt, tsc = _remote_timeout_votes.get((node_id, device_id), (0, 0.0))
            has_vote = cnt >= REMOTE_IO_TIMEOUT_LIMIT and now - tsc <= REMOTE_IO_VOTE_VALIDITY_SEC
            if has_vote:
                voters += 1
                denom += 1
            elif is_online:
                denom += 1
    if denom <= 0:
        return False
    quorum = denom // 2 + 1
    return voters >= quorum


def _clear_remote_timeout_votes(device_id):
    with _remote_timeout_lock:
        for key in [k for k in _remote_timeout_votes if k[1] == device_id]:
            del _remote_timeout_votes[key]


def _record_quorum_force(device_id):
    with _recent_quorum_force_lock:
        _recent_quorum_forced[device_id] = time.time()


def _recently_quorum_forced(device_id):
    """True if this device was force-marked unavailable by the remote-IO quorum
    within the recent evidence window (used as node-outage evidence for a sibling
    tripping shortly after)."""
    with _recent_quorum_force_lock:
        ts = _recent_quorum_forced.get(device_id, 0.0)
        return (time.time() - ts) <= SIBLING_FORCE_EVIDENCE_SEC


def _clear_quorum_force(device_id):
    with _recent_quorum_force_lock:
        _recent_quorum_forced.pop(device_id, None)


def _readmit_racing_forced_siblings(siblings, logger):
    """Undo a quorum-force on a sibling that tripped moments earlier: once we know
    the outage is node-wide, a sibling force-marked in the race was wrong. Only
    re-admit devices forced by the quorum (status=UNAVAILABLE, io_error=False,
    not retries_exhausted) -- a genuine local failure sets io_error and is left to
    the device-restart/removal path."""
    for d in siblings:
        if not _recently_quorum_forced(d.get_id()):
            continue
        try:
            fresh = db.get_storage_device_by_id(d.get_id())
        except KeyError:
            _clear_quorum_force(d.get_id())
            continue
        if (fresh.status == NVMeDevice.STATUS_UNAVAILABLE
                and not fresh.io_error and not fresh.retries_exhausted):
            logger.warning(
                f"Re-admitting sibling device {d.get_id()} that was quorum-forced "
                f"in the node-outage race")
            device_controller.device_set_online(d.get_id())
        _clear_quorum_force(d.get_id())


def _get_target_remote_device(node_obj, device_id):
    fresh = db.get_storage_node_by_id(node_obj.get_id())
    for rem_dev in fresh.remote_devices:
        if rem_dev.get_id() == device_id:
            return rem_dev
    return None


def _is_target_remote_controller_healthy(device_obj, event_node_obj):
    remote_dev = _get_target_remote_device(event_node_obj, device_obj.get_id())
    remote_bdev = None
    if remote_dev and remote_dev.remote_bdev:
        remote_bdev = remote_dev.remote_bdev
    else:
        remote_bdev = f"remote_{device_obj.alceml_bdev}n1"

    ctrl_name = remote_bdev.removesuffix("n1")
    ret = event_node_obj.rpc_client().bdev_nvme_controller_list(ctrl_name)
    if not ret:
        return False

    ctrlrs = ret[0].get("ctrlrs", []) if ret else []
    if not ctrlrs:
        return False

    bad_states = {"failed", "deleting", "resetting", "reconnect_is_delayed"}
    healthy = False
    for controller in ctrlrs:
        controller_state = controller.get("state", "")
        if controller_state not in bad_states:
            healthy = True
            break

    if not healthy:
        return False

    return bool(event_node_obj.rpc_client().bdev_get(remote_bdev))


def remove_remote_device_from_node(node_id, device_id):
    # Re-read node immediately before write to avoid overwriting concurrent changes
    # (e.g. lvstore_ports set during cluster activation)
    node = db.get_storage_node_by_id(node_id)
    updated_devices = [d for d in node.remote_devices if d.get_id() != device_id]
    if len(updated_devices) != len(node.remote_devices):
        fresh = db.get_storage_node_by_id(node_id)
        fresh.remote_devices = [d for d in fresh.remote_devices if d.get_id() != device_id]
        fresh.write_to_db()


def process_device_event(event, logger):
    if event.message in EVENTS_LIST:
        node_id = event.node_id
        storage_id = event.storage_id
        event_node_obj = db.get_storage_node_by_id(node_id)

        device_obj = None
        device_node_obj = None
        # `cluster_device_order` is ordered within one cluster, so the search
        # belongs in the reporting node's cluster; it carries no index of its
        # own, which is what keeps this a loop rather than a lookup.
        for node in db.get_storage_nodes_by_cluster_id(event_node_obj.cluster_id):
            for dev in node.nvme_devices:
                if dev.cluster_device_order == storage_id:
                    device_obj = dev
                    device_node_obj = node
                    break

        if device_obj is None or device_node_obj is None:
            logger.info(f"Device not found!, storage id: {storage_id} from node: {node_id}")
            event.status = 'device_not_found'
            return

        if "timestamp" in event.object_dict:
            ev_time = event.object_dict['timestamp']
            time_delta = datetime.now() - datetime.strptime(ev_time, '%Y-%m-%dT%H:%M:%S.%fZ')
            if time_delta.total_seconds() > 8:
                if _is_target_remote_controller_healthy(device_obj, event_node_obj):
                    logger.info(f"event was fired {time_delta.total_seconds()} seconds ago, target remote controller ok, skipping")
                    event.status = f'skipping_late_by_{int(time_delta.total_seconds())}s_but_controller_ok'
                    return
                if device_obj.bdev_type == "aio":
                    # AIO devices have no nvme controller — probe the base
                    # bdev instead: bdev gone => the late event is real.
                    controller_missing = event_node_obj.rpc_client().bdev_get(device_obj.nvme_bdev) is None
                else:
                    controller_missing = not event_node_obj.rpc_client().bdev_nvme_controller_list(
                        device_obj.nvme_controller)
                if controller_missing:
                    logger.info(f"event was fired {time_delta.total_seconds()} seconds ago, checking controller filed")
                    event.status = f'late_by_{int(time_delta.total_seconds())}s'
                else:
                    logger.info(f"event was fired {time_delta.total_seconds()} seconds ago, controller/bdev still present, skipping")
                    event.status = f'late_by_{int(time_delta.total_seconds())}s_skipping'
                    return

        if multi_attach.served_elsewhere(device_obj, event_node_obj.get_id()):
            # A multi-attach LUN this node reaches through another node's
            # export: its I/O errors are about that path. The LUN watchdog
            # and the takeover handle a lost serving node and switch every
            # node's path; marking the device unavailable for this node (or
            # dropping its remote device) only turns a short hold into
            # failed I/O on 1+0, and nothing marks it available again
            # (2026-11-21 FTT2 bed: such events, processed during a
            # takeover, left a device unavailable in a node's map; an LVS
            # failover read there failed and its SPDK aborted).
            logger.info(f"Multi-attach device {device_obj.get_id()} is served by "
                        f"{device_obj.serving_node()}, not by reporting node {event_node_obj.get_id()}: "
                        f"{event.message} left to the LUN takeover")
            event.status = 'skipped:multi_attach_remote_path'
            return

        if multi_attach.in_takeover_window(device_obj, getattr(event, "date", 0)):
            # Served by this node now, but only since a takeover moments ago:
            # the error is from the I/O that was still on the old serving
            # node's path (2026-11-24 FTT1 bed: the LUN went back to its home
            # node; the home node's old-path read error then set the device
            # unavailable cluster-wide, EIO on 3 of 4 volumes).
            logger.info(f"Multi-attach device {device_obj.get_id()}: {event.message} from "
                        f"{event_node_obj.get_id()} raised within "
                        f"{constants.MULTI_ATTACH_TAKEOVER_PATH_ERROR_GRACE_MS} ms of its takeover; "
                        f"left to the takeover")
            event.status = 'skipped:multi_attach_takeover_path'
            return

        if device_obj.is_connection_in_progress_to_node(event_node_obj.get_id()):
            logger.warning("Connection attempt was found from node to device, sleeping 5 seconds")
            time.sleep(5)

        device_obj.lock_device_connection(event_node_obj.get_id())
        is_remote = device_node_obj.get_id() != event_node_obj.get_id()

        if is_remote:
            # Record a per-(reporting node, device) IO-error vote, but only while
            # the device's HOME node is ONLINE: an IO error against a device whose
            # node is offline/down is an expected node-outage effect (handled by
            # the node-status paths below), not evidence the device itself is bad.
            if (event.message in _REMOTE_IO_TIMEOUT_MESSAGES
                    and device_node_obj.status == StorageNode.STATUS_ONLINE):
                _record_remote_timeout(event_node_obj.get_id(), device_obj.get_id())

            # Quorum over all cluster nodes except the device's home node. Each
            # node carries its online flag; the helper counts a node toward the
            # denominator if it is online OR already voted, and as a voter once it
            # has reached REMOTE_IO_TIMEOUT_LIMIT recent IO errors (a vote survives
            # the voter going offline). Quorum = N//2+1.
            other_nodes = [
                (n.get_id(), n.status == StorageNode.STATUS_ONLINE)
                for n in db.get_storage_nodes_by_cluster_id(device_obj.cluster_id)
                if n.get_id() != device_node_obj.get_id() and n.status != StorageNode.STATUS_REMOVED
            ]
            if _remote_timeout_quorum_reached(device_obj.get_id(), other_nodes):
                # Node-outage vs. bad-device disambiguation. During ANY node outage
                # (graceful / forced / container_kill / host_reboot / network) the
                # peers time out on EVERY one of that node's devices in the same
                # IO-timeout cycle -- so a sibling device on the same home node also
                # reaches quorum. A genuine single-device fault trips only its own
                # device. This signal is evaluated from the SAME in-memory vote
                # store that just tripped, so it is true at the instant of the trip
                # (unlike node.status or the peers' JM-controller state, both of
                # which lag the device IO-error quorum by a second or more and left
                # the earlier guard firing 0/N times). If a sibling also reached
                # quorum, treat this as a node outage and do NOT force the device
                # globally unavailable -- the node-status paths handle exclusion and
                # the device is re-admitted when the node recovers/restarts.
                # The two siblings do NOT trip simultaneously: their events are
                # processed on independent per-node collector threads and cross the
                # quorum threshold a few seconds apart, and the first to trip clears
                # its own votes on force (below). So checking only "does a sibling
                # have quorum right now" is racy and misses the node outage in both
                # directions -- the first tripper doesn't yet see the second's
                # quorum, and once it forces+clears, the second can't see the first's
                # (this is why the guard fired 0/N while both siblings were forced).
                # We therefore also treat a sibling that was quorum-FORCED within the
                # recent window as node-outage evidence, and re-admit it: whichever
                # sibling tripped first was wrongly forced and must be undone now that
                # we know the outage is node-wide.
                siblings = [
                    d for d in device_node_obj.nvme_devices
                    if d.get_id() != device_obj.get_id()
                ]
                node_outage_sibling = next(
                    (d for d in siblings
                     if _remote_timeout_quorum_reached(d.get_id(), other_nodes)
                     or _recently_quorum_forced(d.get_id())),
                    None,
                )
                if node_outage_sibling is not None:
                    logger.warning(
                        f"IO-error quorum for storage_id {storage_id}, but sibling "
                        f"device {node_outage_sibling.get_id()} on home node "
                        f"{device_node_obj.get_id()} also reached quorum / was just "
                        f"force-marked -- treating as a NODE outage, NOT forcing "
                        f"device globally unavailable")
                    event.status = 'skipped:node_wide_io_quorum'
                    _readmit_racing_forced_siblings(siblings, logger)
                    device_obj.release_device_connection()
                    return
                # Only THIS device is failing across the cluster => the device itself
                # is bad: set it GLOBALLY unavailable, independent of what the remote
                # NVMe controller's state reports. Erasure coding compensates;
                # re-admitted on device/node restart or port_allow recovery.
                logger.warning(
                    f"IO-error quorum reached for storage_id {storage_id}; "
                    f"forcing device globally UNAVAILABLE")
                device_controller.device_set_unavailable(device_obj.get_id())
                _record_quorum_force(device_obj.get_id())
                _clear_remote_timeout_votes(device_obj.get_id())
                event.status = 'forced_unavailable:remote_io_quorum'
                device_obj.release_device_connection()
                return

            if _is_target_remote_controller_healthy(device_obj, event_node_obj):
                # No quorum and the remote controller still reports healthy => treat
                # the error as transient and skip (do not exclude).
                event.status = 'skipped:remote_controller_healthy'
                device_obj.release_device_connection()
                return
            # No quorum but the controller is NOT healthy => exclude the device
            # only in the context of THIS initiator node (per-node); the remote
            # branch below sends the UNAVAILABLE status event to this node and
            # drops it from this node's remote_devices.

        if device_obj.status not in [NVMeDevice.STATUS_ONLINE, NVMeDevice.STATUS_READONLY,
                                     NVMeDevice.STATUS_CANNOT_ALLOCATE]:
            logger.info(f"The device is not online, skipping. status: {device_obj.status}")
            event.status = f'skipped:dev_{device_obj.status}'
            distr_controller.send_dev_status_event(device_obj, device_obj.status, event_node_obj)
            remove_remote_device_from_node(event_node_obj.get_id(), device_obj.get_id())
            device_obj.release_device_connection()
            return


        if event_node_obj.status not in [StorageNode.STATUS_ONLINE, StorageNode.STATUS_SUSPENDED]:
            distr_controller.send_dev_status_event(device_obj, NVMeDevice.STATUS_UNAVAILABLE, event_node_obj)
            logger.info(f"Node is not online, skipping. status: {event_node_obj.status}")
            event.status = 'skipped:node_offline'
            remove_remote_device_from_node(event_node_obj.get_id(), device_obj.get_id())
            device_obj.release_device_connection()
            return

        if device_node_obj.status not in [StorageNode.STATUS_ONLINE, StorageNode.STATUS_SUSPENDED, StorageNode.STATUS_DOWN]:
            distr_controller.send_dev_status_event(device_obj, NVMeDevice.STATUS_UNAVAILABLE, event_node_obj)
            logger.info(f"Node is not online, skipping. status: {device_node_obj.status}")
            event.status = f'skipped:device_node_{device_node_obj.status}'
            remove_remote_device_from_node(event_node_obj.get_id(), device_obj.get_id())
            device_obj.release_device_connection()
            return


        # On multi-attach the home node of a LUN served by another node reads
        # it remotely like any peer: its error is about that path, not the
        # LUN (2026-11-20 FTT2 bed: a home node's error_read on the dead
        # serving node's export, processed after the takeover, marked the
        # taken-over LUN unavailable cluster-wide and blocked every LVS).
        if device_node_obj.get_id() == event_node_obj.get_id() and                 not multi_attach.served_elsewhere(device_obj, event_node_obj.get_id()):
            # The device's home node itself reported an IO error against its
            # local device — this is the only path that may count toward the
            # per-device flap budget. The CAUSE_LOCAL_FAILURE opt-in is
            # gated by the equality check above (event_node == device_node).
            if event.message in ['SPDK_BDEV_EVENT_REMOVE', 'error_open']:
                # Catastrophic-failure path: the local SPDK fired a REMOVE
                # (or error_open) on this device, which means either the
                # NVMe controller was destructed after timeout-driven reset
                # failures, or the underlying device was hot-removed, or
                # AER reported the namespace gone. From here we cannot tell
                # those apart — but for the flap counter all three are
                # legitimate per-device failure events from the home node,
                # so we count them. (CLI-initiated removes use the default
                # cause and are not counted.)
                logger.info(f"Removing storage id: {storage_id} from node: {node_id}")
                device_controller.device_remove(
                    device_obj.get_id(),
                    cause=device_controller.CAUSE_LOCAL_FAILURE,
                )

            elif event.message in ['error_write', 'error_unmap']:
                logger.info("Setting device to read-only")
                device_controller.device_set_read_only(
                    device_obj.get_id(),
                    cause=device_controller.CAUSE_LOCAL_FAILURE,
                )

            elif event.message == 'error_write_cannot_allocate':
                logger.info("Setting device to cannot_allocate")
                device_controller.device_set_state(
                    device_obj.get_id(),
                    NVMeDevice.STATUS_CANNOT_ALLOCATE,
                    cause=device_controller.CAUSE_LOCAL_FAILURE,
                )

            else:
                logger.info("Setting device to unavailable")
                device_controller.device_set_unavailable(
                    device_obj.get_id(),
                    cause=device_controller.CAUSE_LOCAL_FAILURE,
                )
                device_controller.device_set_io_error(device_obj.get_id(), True)
        else:
            distr_controller.send_dev_status_event(device_obj, NVMeDevice.STATUS_UNAVAILABLE, event_node_obj)
            remove_remote_device_from_node(event_node_obj.get_id(), device_obj.get_id())

        event.status = 'processed'
        device_obj.release_device_connection()


#: (vuid, error) -> wall-clock time the operator alert was last raised. One
#: collector process serves a cluster (one thread per node), and this only
#: rate-limits a duplicate alert -- every raw event is still written to the
#: cluster log below -- so a per-process memory is enough.
_distr_error_alerted: dict = {}
_distr_error_alerted_lock = threading.Lock()


def lvstore_owner_of_distrib(vuid, nodes):
    """The node whose lvstore stack holds ``distrib_<vuid>``, or None."""
    name = f"distrib_{vuid}"
    for node in nodes:
        for bdev in node.lvstore_stack or []:
            if bdev.get("type") == "bdev_raid" and name in bdev.get("distribs_list", []):
                return node
    return None


def alert_distr_error(event, vuid, load_nodes, logger, now=None):
    """Raise the operator alert for a distrib IO error, once per
    (distrib, error) per DISTR_ERROR_ALERT_DEBOUNCE_SEC.

    The raw ``error_read``/... event already reaches the cluster log; what it
    lacked was an owner and a meaning. A distrib error says a stripe could not
    be served from the chunks the distrib can reach -- redundancy is lost on
    that stripe, and every volume on the owning lvstore is exposed the next
    time one of the stripe's nodes is down. prod 2026-11-01: these events sat
    in the log for two weeks before the outage they predicted.
    """
    now = time.time() if now is None else now
    key = (vuid, event.message)
    # Debounce first, so the hundreds of suppressed repeats never load the
    # node list; the key is stamped only once the alert is actually out, so a
    # failed alert is retried on the next event instead of silenced for a
    # whole window (review of #1580).
    with _distr_error_alerted_lock:
        if now - _distr_error_alerted.get(key, 0.0) < constants.DISTR_ERROR_ALERT_DEBOUNCE_SEC:
            return False
    owner = lvstore_owner_of_distrib(vuid, load_nodes())
    if owner is None:
        logger.error(f"Distrib {vuid} reported {event.message} but no lvstore stack owns it")
        return False
    storage_events.snode_distrib_io_error(owner, vuid, event.message, event.count, event.node_id)
    with _distr_error_alerted_lock:
        _distr_error_alerted[key] = now
    return True


#: What the alert may fail with without costing the event: the node-list
#: read and the event write both go to FDB; a node vanishing between the
#: two is a KeyError.
_ALERT_ERRORS = (fdb.FDBError, KeyError)  # type: ignore[attr-defined]


def alert_distr_error_after_write(event, vuid, logger) -> bool:
    """The alert, once the event itself is safely in FDB. Never raises:
    an alert that fails must not leave the event in status ``new`` (where
    the check surfaces would not count it) or make the batch handler
    re-process the whole page (review of #1580)."""
    try:
        return alert_distr_error(
            event, vuid, lambda: db.get_storage_nodes_by_cluster_id(event.cluster_uuid), logger)
    except _ALERT_ERRORS as e:
        logger.error(f"Distrib {vuid} {event.message}: event {event.get_id()} filed, alert failed: {e}")
        return False


def process_lvol_event(event, logger):
    """Set the event's status. Returns the distrib vuid when the event is an
    IO error that deserves an alert (raised by the caller after the write),
    None otherwise."""
    if event.message in ["error_open", 'error_read', "error_write", "error_unmap"]:
        vuid = event.object_dict['vuid']
        event.status = f'distr error {vuid}'
        return vuid
    logger.error(f"Unknown event message: {event.message}")
    event.status = "event_unknown"
    return None


def process_event(event, logger):
    alert_vuid = None
    if event.event == "device_status":
        if event.storage_id >= 0:
            process_device_event(event, logger)

        if event.vuid >= 0:
            alert_vuid = process_lvol_event(event, logger)

    event.write_to_db(db.kv_store)
    if alert_vuid is not None:
        alert_distr_error_after_write(event, alert_vuid, logger)


def start_event_collector_on_node(node_id):
    snode = db.get_storage_node_by_id(node_id)

    logger.info(f"Starting Distr event collector on node: {node_id}")

    client = snode.rpc_client(timeout=2, retry=2)

    try:
        while True:
            # Same reason as the JM collector: removal leaves the record in
            # place with status=removed, so nothing else here would ever end
            # this loop and it would keep polling a node whose SPDK is gone.
            try:
                if db.get_storage_node_by_id(node_id).status == StorageNode.STATUS_REMOVED:
                    logger.info(f"Node {node_id} removed; stopping Distr collector")
                    return
            except KeyError:
                logger.info(f"Node {node_id} deleted; stopping Distr collector")
                return

            page = 1
            events_groups: dict[Any, dict[Any, dict[Any, EventObj]]] = {}
            events_list = []
            while True:
                try:
                    events = client.distr_status_events_discard_then_get(
                        0, constants.DISTR_EVENT_COLLECTOR_NUM_OF_EVENTS * page)
                    if events is False:
                        logger.error("No events received")
                        return

                    if events:
                        logger.info(f"Found events: {len(events)}")
                        for event_dict in events:
                            if event_dict.get('event_type') == sync_replication_controller.SYNC_EVENT_TYPE:
                                # Sync-replication state changes are a
                                # sequence, not repeats: each one is recorded
                                # in batch order, never aggregated (the
                                # latest remote-journal event of an LVS is its
                                # state), and a journal event carries only
                                # jm_vuid, which the grouping below drops.
                                event = events_controller.log_distr_event(
                                    snode.cluster_id, snode.get_id(), event_dict,
                                    level=sync_replication_controller.sync_event_level(event_dict["status"]))
                                sync_replication_controller.record_sync_event(snode.get_id(), event_dict)
                                logger.info(f"Processed sync-replication event: {event.get_id()}")
                                continue

                            # JC's remote-JM health events carry only jm_vuid:
                            # they used to fall into "Unknown event" below and
                            # were dropped. Log them, and hand them to the
                            # two-node arbiter (docs/design/two-node-arbitration.md).
                            # The event type is checked first, so the cluster
                            # is read only for these (dual-node) events, never
                            # for the regular event stream.
                            if arbitration_events.is_legacy_jm_event(event_dict):
                                arbitration_events.forward_legacy_jm_event(
                                    db, cluster_of(snode), snode.get_id(), event_dict)
                                events_controller.log_jm_event(snode.cluster_id, snode.get_id(), event_dict)
                                continue
                            if "storage_ID" in event_dict:
                                sid = event_dict['storage_ID']
                            elif "vuid" in event_dict:
                                sid = event_dict['vuid']
                            else:
                                logger.error(f"Unknown event: {event_dict}")
                                continue

                            # Ignore type errors, this can be simplified to avoid them
                            et = event_dict['event_type']
                            msg = event_dict['status']
                            # Repeats of the same (storage_id, event_type,
                            # status) inside one batch are aggregated onto a
                            # single event with a count instead of each being
                            # logged separately.
                            #
                            # The previous form of this used annotation
                            # statements -- "events_groups[sid][et]: {msg: 1}"
                            # -- which are evaluated and discarded and create
                            # nothing. So the first time a node reported a
                            # SECOND event_type for one storage_id in a batch,
                            # the assignment below raised KeyError, the
                            # enclosing except aborted the batch, and the rest
                            # of it was neither logged nor discarded: the next
                            # poll re-read the same events and hit the same
                            # wall. Events could therefore go missing from the
                            # cluster event log indefinitely.
                            group = events_groups.setdefault(sid, {}).setdefault(et, {})
                            seen_event = group.get(msg)
                            if seen_event is not None:
                                seen_event.count += 1
                                continue

                            event = events_controller.log_distr_event(snode.cluster_id, snode.get_id(), event_dict)
                            logger.info(f"Processing event: {event.get_id()}")
                            process_event(event, logger)
                            group[msg] = event
                            events_list.append(event)

                        for ev in events_list:
                            if ev.count > 1 :
                                ev.write_to_db(db.kv_store)

                        logger.info(f"Discarding events: {len(events)}")
                        client.distr_status_events_discard_then_get(len(events), 0)
                        page *= 10
                    else:
                        logger.info("no events found, sleeping")
                        break
                except Exception as e:
                    logger.error(f"Failed to process distr events: {e}")
                    break

            time.sleep(constants.DISTR_EVENT_COLLECTOR_INTERVAL_SEC)
    except Exception as e:
        logger.error(e)

    logger.info(f"Stopping Distr event collector on node: {node_id}")


def _jm_event_key(event_dict):
    """Identity of a JM event, for "have I logged this already?".

    jm_get_events has no discard counterpart: it returns everything the JM
    holds on every call. Nothing but the event's own content distinguishes a
    re-read from a new occurrence, so identity is the whole tuple -- two
    genuinely distinct events would have to share a microsecond timestamp,
    vuid, type, status and error code to collide.
    """
    return (
        str(event_dict.get("timestamp", "")),
        str(event_dict.get("event_type", "")),
        str(event_dict.get("jm_vuid", "")),
        str(event_dict.get("status", "")),
        str(event_dict.get("error_code", "")),
    )


#: Nodes whose SPDK build predates jm_get_events. Kept so main() does not
#: respawn a collector every few seconds for a node that can never serve one.
jm_unsupported_nodes: set[str] = set()


def check_jm_compression_backlog(client, snode, alerted):
    """Alert once when an lvs journal accumulates too many records for compression.

    ``alerted`` is the per-node latch: alert on the upward crossing of
    JM_COMPRESSION_BACKLOG_ALERT_RECORDS, then stay quiet until the backlog
    falls back below the re-arm fraction, so a count oscillating around the
    threshold cannot flap events every poll. Returns the new latch state.

    Non-fatal by design: this rides the JM event collector thread, and a node
    that cannot answer bdev_jm_get_status must not take event collection down
    with it.
    """
    if not snode.jm_vuid:
        return alerted
    try:
        status = client.bdev_jm_get_status(snode.jm_vuid)
        if not status or not isinstance(status, dict):
            return alerted
        total_records = int(status.get("total_records") or 0)
    except Exception as e:
        logger.debug(f"bdev_jm_get_status failed on {snode.get_id()}: {e}")
        return alerted

    threshold = constants.JM_COMPRESSION_BACKLOG_ALERT_RECORDS
    rearm_below = threshold * constants.JM_COMPRESSION_BACKLOG_REARM_FRACTION

    if alerted:
        if total_records < rearm_below:
            logger.info(
                f"JM compression backlog on {snode.get_id()} (lvs "
                f"{snode.lvstore}, jm_vuid={snode.jm_vuid}) back under "
                f"{rearm_below:.0f} records ({total_records}); alert re-armed")
            return False
        return True

    if total_records > threshold:
        try:
            events_controller.log_event_cluster(
                cluster_id=snode.cluster_id,
                domain=events_controller.DOMAIN_STORAGE,
                event="JM_COMPRESSION_BACKLOG",
                db_object=snode,
                caused_by=events_controller.CAUSED_BY_MONITOR,
                message=(f"LVS {snode.lvstore} (jm_vuid={snode.jm_vuid}) on "
                         f"node {snode.get_id()} has accumulated "
                         f"{total_records} journal records for compression "
                         f"(threshold {threshold}). Compression is not keeping "
                         f"up; journal replay on the next restart or failover "
                         f"grows with every record."),
                node_id=snode.get_id(),
                event_level="Error",
                code="jm_compression_backlog")
        except Exception as event_error:
            logger.warning(
                f"Could not log JM compression backlog event: {event_error}")
            return False
        return True
    return alerted


def start_jm_event_collector_on_node(node_id):
    """Poll jm_get_events on one node and mirror every event to the cluster log.

    Runs in its own thread, separate from the distrib collector for the same
    node: the two sources are independent, and a slow or wedged poll of one
    must not hold up the other. Combined with one thread per node in main(),
    that gives (nodes x sources) collectors in parallel.

    Events are only read here, never acted upon -- unlike distrib events, which
    can force a device unavailable. Only FAILED events reach the cluster event
    log: compression emits a started and a finished event per cycle per node,
    and persisting those drowned the log an operator scans for faults. The full
    history stays in the service log and in the JM's own event list.
    """
    try:
        snode = db.get_storage_node_by_id(node_id)
    except KeyError:
        return

    logger.info(f"Starting JM event collector on node: {node_id}")
    client = snode.rpc_client(timeout=5, retry=1)

    seen = set()
    seen_order: collections.deque[tuple[str, ...]] = collections.deque()

    backlog_alerted = False
    try:
        while True:
            try:
                try:
                    snode = db.get_storage_node_by_id(node_id)
                except KeyError:
                    logger.info(f"Node {node_id} deleted; stopping JM collector")
                    return
                if snode.status == StorageNode.STATUS_REMOVED:
                    # Removal does not delete the record, so the KeyError above
                    # never fires for a removed node -- this is what the
                    # message there always meant to catch.
                    logger.info(f"Node {node_id} removed; stopping JM collector")
                    return
                backlog_alerted = check_jm_compression_backlog(
                    client, snode, backlog_alerted)
                events = client.jm_get_events()

                if events == rpc_client.RPC_UNSUPPORTED:
                    logger.info(
                        f"Node {node_id} does not implement jm_get_events; "
                        f"JM event collection disabled for it")
                    jm_unsupported_nodes.add(node_id)
                    return

                if events is None:
                    logger.warning(f"Failed to read JM events from node {node_id}")
                elif events:
                    fresh = 0
                    for event_dict in events:
                        key = _jm_event_key(event_dict)
                        if key in seen:
                            continue
                        seen.add(key)
                        seen_order.append(key)
                        if len(seen_order) > constants.JM_EVENT_DEDUPE_MAX:
                            seen.discard(seen_order.popleft())

                        # Returns None for a successful compression:
                        # those are service-log only, so the cluster
                        # event log is not two records per node per
                        # compression cycle.
                        event = events_controller.log_jm_event(
                            snode.cluster_id, node_id, event_dict)
                        fresh += 1
                        logger.info(
                            f"JM event "
                            f"{event.get_id() if event else '(not persisted)'}: "
                            f"{event_dict.get('event_type')} "
                            f"{event_dict.get('status')} "
                            f"jm_vuid={event_dict.get('jm_vuid')} "
                            f"error_code={event_dict.get('error_code')}")
                    if fresh:
                        logger.info(
                            f"Node {node_id}: {fresh} new JM event(s) of "
                            f"{len(events)} reported")
            except Exception as e:
                logger.error(f"Failed to process JM events on {node_id}: {e}")

            time.sleep(constants.JM_EVENT_COLLECTOR_INTERVAL_SEC)
    except Exception as e:
        logger.error(e)

    logger.info(f"Stopping JM event collector on node: {node_id}")


threads_maps: dict[str, threading.Thread] = {}

def ensure_collectors(nodes):
    """Start a collector per (node, event source), restarting any that died.

    One thread per source rather than one per node: distrib and JM events are
    independent, and a slow or wedged poll of one source must not delay the
    other. Keys carry the source so the two are tracked -- and restarted --
    independently.
    """
    for snode in nodes:
        node_id = snode.get_id()
        if snode.status == StorageNode.STATUS_REMOVED:
            # A removed node's record is NOT deleted -- it stays with
            # status=removed -- so without this check we keep (re)starting
            # collectors that RPC a node whose SPDK is gone, forever. Live
            # 2026-09-02: 1036 "Failed to process JM events ... connection
            # error" in the 1.5h after one removal, still going. The collector
            # loops exit on removal too, but on their own that is not enough:
            # this function restarts anything not alive within ~5s.
            for source in ("distr", "jm"):
                threads_maps.pop(f"{node_id}:{source}", None)
            continue
        sources = [("distr", start_event_collector_on_node)]
        if node_id not in jm_unsupported_nodes:
            sources.append(("jm", start_jm_event_collector_on_node))
        for source, target in sources:
            key = f"{node_id}:{source}"
            thread = threads_maps.get(key)
            if thread is None or thread.is_alive() is False:
                t = threading.Thread(
                    target=target,
                    args=(node_id,),
                    daemon=True,  # prevents main thread failures from keeping the process alive
                )
                t.start()
                threads_maps[key] = t


def main():
    while True:
        control_plane_controller.wait_until_services_enabled("main-distr-event-collector")
        try:
            db.get_clusters()
        except Exception as e:
            logger.error(f"Failed to get clusters: {e}")
            time.sleep(3)
            continue
        clusters = db.get_clusters()
        for cluster in clusters:
            cluster_id = cluster.get_id()

            nodes = db.get_storage_nodes_by_cluster_id(cluster_id)
            ensure_collectors(nodes)

        time.sleep(5)


if __name__ == "__main__":
    main()
