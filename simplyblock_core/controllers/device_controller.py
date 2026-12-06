import logging
import threading
import time
import uuid

from simplyblock_core import (
    constants,
    distr_controller,
    jm_raid,
    multi_attach,
    storage_node_ops,
    utils,
)
from simplyblock_core.controllers import device_events, tasks_controller
from simplyblock_core.db_controller import DBController
from simplyblock_core.models.cluster import Cluster
from simplyblock_core.models.nvme_device import JMDevice, NVMeDevice
from simplyblock_core.models.storage_node import StorageNode
from simplyblock_core.prom_client import PromClient
from simplyblock_core.rpc_client import RPCClient, RPCException, RPCRemoteError
from simplyblock_core.snode_client import SNodeClientException
from simplyblock_core.utils.helpers import single_or_none

# Debounce window for the per-device flap counter: two countable
# online→not-online transitions within this many seconds are treated as
# one error storm and only advance the counter once. Anything that lasts
# longer than the typical SPDK timeout/reset cycle is sufficient — 10 s
# comfortably exceeds the 4 s timeout_us + reset round-trip.
DEVICE_FLAP_DEBOUNCE_SEC = 10.0

# Appended to a failed device's serial number once it has been replaced by a
# fresh device record, marking the original as spent.
FAILED_SERIAL_SUFFIX = "_failed"

logger = logging.getLogger()


def _explode_devices(nodes, node_id):
    # Devices are embedded in their StorageNode record; expose them as per-device
    # entries so the diff yields device-level events. The one place that knows
    # devices live inside nodes.
    for node in nodes:
        if node.get_id() == node_id:
            return list(node.nvme_devices)
    return []


async def watch_devices(cluster_id, node_id):
    """Stream device changes for one storage node (a device change is a node write)."""
    db = DBController()
    async for batch in db.watch(
            StorageNode, scope=(cluster_id,), entity_id=node_id,
            select=lambda nodes: _explode_devices(nodes, node_id),
            ancestors=[(Cluster, (), cluster_id), (StorageNode, (cluster_id,), node_id)]):
        yield batch


async def watch_device(cluster_id, node_id, device_id):
    """Stream changes for a single device."""
    db = DBController()
    async for batch in db.watch(
            StorageNode, scope=(cluster_id,), entity_id=node_id,
            select=lambda nodes: [
                device for device in _explode_devices(nodes, node_id)
                if device.get_id() == device_id
            ],
            ancestors=[(Cluster, (), cluster_id), (StorageNode, (cluster_id,), node_id)]):
        yield batch


def get_storage_node_by_jm_device(db_controller: DBController, id) -> StorageNode:
    """The node whose *journal* device this is.

    Every caller goes on to act on ``snode.jm_device``, so resolving an NVMe id
    here would silently operate on a different device — `sn remove-jm-device`
    with a mistyped id would tear down the node's journal. Hence the kind is
    part of the lookup, not a filter callers are trusted to remember.
    """
    node = single_or_none(db_controller.query(
        StorageNode, 'device_id', id, StorageNode.DEVICE_KIND_JM))
    if (node is None) or (node.jm_device is None):
        raise KeyError(f'No storage node with JM device {id}')
    return node


# Allowed values for the `cause` argument of device_set_state.
#
# CAUSE_OTHER (default): operator-driven actions (`sn remove_device`) and
# node-driven cascades (shutdown, restart task, health_controller pulling
# devices when their node went offline, etc.). Does not count toward the
# flap budget; cannot exit STATUS_FAILED.
#
# CAUSE_LOCAL_FAILURE: the device's home node SPDK spontaneously reported
# an unsolicited per-device failure event — IO error (error_write,
# error_read, error_unmap, error_write_cannot_allocate) OR a REMOVE /
# error_open event. SPDK fires SPDK_BDEV_EVENT_REMOVE identically for
# PCIe surprise-removal, controller destruct after timeout-driven reset
# failures, and AER namespace-removed; we don't try to tell those apart.
# Any unsolicited transition out of online reported by the home node is a
# failure event for the flap counter. The opt-in is gated in
# main_distr_event_collector by `event_node == device_node`.
#
# CAUSE_DEVICE_RESTART: explicit operator restart (`sn restart_device` /
# `sn reset_device`). One of the two allowed exits from STATUS_FAILED;
# clears flap_count when bringing the device back online.
#
# CAUSE_FAILURE_MIGRATION: failure data migration completed. The other
# allowed exit from STATUS_FAILED (→ STATUS_FAILED_AND_MIGRATED).
CAUSE_OTHER = "other"
CAUSE_LOCAL_FAILURE = "local_failure"
CAUSE_DEVICE_RESTART = "device_restart"
CAUSE_FAILURE_MIGRATION = "failure_migration"
# CAUSE_ADMIN_REMOVE: the operator asked for the device to go away
# (`sn remove-device`, or the v1/v2 API remove endpoints). It is the ONLY
# removal that self-repair refuses to undo -- see device_repair_due(). Every
# other route to STATUS_REMOVED is an unsolicited SPDK removal and is a
# candidate for repair, because SPDK also unregisters a bdev for reasons that
# have nothing to do with the device being gone: the ALCEML stuck-IO watchdog
# unregisters on stalled queue heads, and it cannot tell a device that has
# stopped completing IO from a poller thread that has not been scheduled
# (2026-09-05: a starved host stalled the distrib reactors for 6-7s, the
# watchdog attributed it to the device at 4s and unregistered a drive that was
# demonstrably healthy -- the JM alceml on the same physical SSD never
# faltered. 6 migration tasks then span for hours on "only 7 devices online").
CAUSE_ADMIN_REMOVE = "admin_remove"
# Network-outage recovery (tasks_runner_port_allow): the node is provably
# reachable again (mgmt + data-NIC gates passed) but its FDB status flips
# ONLINE only after the port unblock — re-admitting its devices must happen
# BEFORE the unblock so every distrib in the cluster sees them serviceable
# when IO resumes (2026-07-06 failback incident: placement failures because
# peers still saw the recovering node's devices UNAVAILABLE).
CAUSE_NODE_RECOVERY = "node_recovery"
# Multi-attach array LUN mode: the device's LUN is served by another node
# (controllers/lun_takeover) while its owner is not ONLINE. The device may go
# ONLINE as long as its SERVING node is ONLINE.
CAUSE_LUN_TAKEOVER = "lun_takeover"


def _atomic_device_set(db_controller, node_id, device_id, apply_fields):
    """Atomically apply field changes to the NVMeDevice ``device_id`` inside
    StorageNode ``node_id``.

    NVMeDevice has no own DB key — it is persisted as part of the StorageNode
    row. A plain ``snode.write_to_db()`` therefore re-serializes the WHOLE node
    (including ``node.status``) and silently clobbers any concurrent change to
    another field — the lost-update that wedged a node in ``in_shutdown`` after
    ``set_node_status`` had already committed ``offline`` (incident
    2026-06-18). Routing the write through ``atomic_update`` re-reads the node
    fresh inside the FDB transaction and mutates only the matching device, so
    a concurrent status flip is preserved.

    ``apply_fields(dev)`` must be side-effect-free (it may be replayed on write
    conflict) and may return ``False`` to abort. Returns the fresh node, or
    ``None`` if the node no longer exists.
    """
    node = db_controller.get_storage_node_by_id(node_id)

    def _mut(n):
        for d in n.nvme_devices:
            if d.get_id() == device_id:
                return apply_fields(d)
        return False

    return db_controller.atomic_update(node, _mut)


def connect_peers_to_node_devices(snode):
    """Make every ONLINE peer (re)connect to ``snode``'s devices.

    DELTA reconcile, fanned out across peers: only ``snode``'s devices
    changed, so each peer reconnects to those alone. The previous inline
    full-inventory ``_connect_to_remote_devs(peer)`` probed every device of
    every node on every peer, per device event — O(n²·d) RPCs per single
    ``device_set_online`` and ~131k RPCs across a whole-cluster recovery
    (2026-07-13 audit). Peers are independent (each worker writes only its
    own record via atomic_update — same pattern as
    ``_reconnect_peers_to_restarted_node``), and per-peer failures are
    logged, not raised: a stuck peer must not block the device re-admit.
    """
    db_controller = DBController()
    snodes = db_controller.get_storage_nodes_by_cluster_id(snode.cluster_id)

    def _connect_peer(peer_id):
        try:
            peer = db_controller.get_storage_node_by_id(peer_id)
            remote_devices = storage_node_ops._connect_to_remote_devs(
                peer, only_node_id=snode.get_id())
            db_controller.atomic_update(
                peer, lambda n, rd=remote_devices: setattr(n, "remote_devices", rd))
        except Exception as e:
            logger.warning(
                f"Peer {peer_id} reconnect to node {snode.get_id()} devices "
                f"failed: {e}")

    logger.info("Make other nodes connect to the node devices")
    threads = []
    for node in snodes:
        if node.get_id() == snode.get_id() or node.status != StorageNode.STATUS_ONLINE:
            continue
        th = threading.Thread(
            target=_connect_peer, args=(node.get_id(),),
            name=f"dev-online-connect-{node.get_id()[:8]}")
        th.start()
        threads.append(th)
    for th in threads:
        th.join()


def _serving_node_online(db_controller, device):
    try:
        server = db_controller.get_storage_node_by_id(device.serving_node())
    except KeyError:
        return False
    return server.status == StorageNode.STATUS_ONLINE


def _served_by_online_node(db_controller, device, cause):
    """CAUSE_LUN_TAKEOVER only: the multi-attach device is served by another
    node (serving_node_id) and that node is ONLINE."""
    if cause != CAUSE_LUN_TAKEOVER or not multi_attach.served_elsewhere(device, device.node_id):
        return False
    return _serving_node_online(db_controller, device)


def device_set_state(device_id, state, cause=CAUSE_OTHER, connect_peers=True):
    db_controller = DBController()
    try:
        dev = db_controller.get_storage_device_by_id(device_id)
    except KeyError:
        logger.error("device not found")
        return False

    try:
        snode = db_controller.get_storage_node_by_id(dev.node_id)
    except KeyError:
        logger.exception("node not found")
        return False

    device = None
    for dev in snode.nvme_devices:
        if dev.get_id() == device_id:
            device = dev
            break

    if not device:
        logger.error("device not found")
        return False

    # Stale re-online guard: a device may only go ONLINE while its parent node
    # is itself ONLINE. During a node OFFLINE / UNREACHABLE / restart window the
    # node's own bring-up path re-onlines its devices directly (raw write in the
    # restart impl, which does not route through here), so routing a device
    # ONLINE through this function while the node is not ONLINE can only come
    # from a stale observation (health service, distrib event, or device_monitor
    # acting on a cached snapshot). Honouring it resurrects a device the monitor
    # just marked unavailable and undoes a node-down cascade (incident
    # 2026-06-24). The explicit device-restart path runs only on an already
    # ONLINE node, so it is unaffected.
    if (state == NVMeDevice.STATUS_ONLINE
            and snode.status != StorageNode.STATUS_ONLINE
            and cause not in (CAUSE_DEVICE_RESTART, CAUSE_NODE_RECOVERY)
            and not _served_by_online_node(db_controller, device, cause)):
        logger.warning(
            f"Refusing to set device {device_id} ONLINE while node "
            f"{snode.get_id()} is {snode.status} (cause={cause}); "
            f"node bring-up owns device re-online")
        return False

    # Multi-attach: a device whose LUN another node serves is ONLINE only
    # while that node is; its owner's recovery does not bring it back (the
    # owner built nothing for it).
    if (state == NVMeDevice.STATUS_ONLINE
            and multi_attach.served_elsewhere(device, snode.get_id())
            and not _serving_node_online(db_controller, device)):
        logger.warning(
            f"Refusing to set device {device_id} ONLINE: its LUN is served by node "
            f"{device.serving_node()}, which is not ONLINE (cause={cause})")
        return False
    if (state == NVMeDevice.STATUS_ONLINE
            and multi_attach.fenced_from(device, device.serving_node())):
        logger.warning(
            f"Refusing to set device {device_id} ONLINE: node {device.serving_node()} "
            f"is fenced from its LUN (cause={cause})")
        return False

    # Failed-and-migrated is final: the device's data was moved elsewhere and
    # its place in the cluster was given up. Nothing brings that record back --
    # a replacement enters the cluster as a new device (new_device_from_failed
    # adds a new record and leaves this one as it is). Every other writer is
    # refused here, whatever its cause: the node monitor re-admitting a
    # recovered node's devices set three migrated-out devices ONLINE, SPDK
    # could open none of them, and with one more node restarting the cluster
    # was suspended (lab, 2026-11-23).
    if (device.status == NVMeDevice.STATUS_FAILED_AND_MIGRATED
            and state != NVMeDevice.STATUS_FAILED_AND_MIGRATED):
        logger.error(
            f"Device {device_id} is failed_and_migrated; rejecting transition "
            f"to {state} (cause={cause})")
        return False

    # Failed is a terminal state. The only allowed exits are:
    #   STATUS_FAILED → STATUS_FAILED_AND_MIGRATED  (failure data migration)
    #   STATUS_FAILED → STATUS_ONLINE               (explicit device restart)
    # Any other transition out of failed is rejected so that automatic
    # recovery paths (device_monitor, storage_node_monitor, distrib events)
    # can't pull a known-bad device back into rotation.
    if device.status == NVMeDevice.STATUS_FAILED:
        if state == NVMeDevice.STATUS_FAILED_AND_MIGRATED:
            if cause != CAUSE_FAILURE_MIGRATION:
                logger.error(
                    f"Device {device_id} is failed; transition to "
                    f"failed_and_migrated requires failure migration "
                    f"(cause={cause})"
                )
                return False
        elif state == NVMeDevice.STATUS_ONLINE:
            if cause != CAUSE_DEVICE_RESTART:
                logger.error(
                    f"Device {device_id} is failed; only an explicit device "
                    f"restart can bring it back online (cause={cause})"
                )
                return False
        elif state != NVMeDevice.STATUS_FAILED:
            logger.error(
                f"Device {device_id} is failed; rejecting transition to "
                f"{state} (cause={cause})"
            )
            return False

    if state == NVMeDevice.STATUS_ONLINE:
        device.retries_exhausted = False

    if state == NVMeDevice.STATUS_REMOVED:
        device.deleted = True

    if state == NVMeDevice.STATUS_READONLY and device.status == NVMeDevice.STATUS_UNAVAILABLE:
        return False

    if state == NVMeDevice.STATUS_ONLINE and (device.repair_attempts or device.last_repair_tsc):
        # Reaching ONLINE ends the unavailability episode, so the repair budget
        # is spent. This is the ONLY reset, and it is deliberately route-blind:
        # `sn restart-device`, a node restart (which sets its devices online on
        # the way back up), a successful self-repair and an operator fixing the
        # network all land here. Without it, five failed attempts against a
        # cause that later cleared would strand a healthy device for good.
        logger.info(
            "Device %s back online: clearing repair budget (was %d/%d attempts)",
            device_id, device.repair_attempts,
            len(constants.DEVICE_REPAIR_BACKOFF_SEC))
        device.repair_attempts = 0
        device.last_repair_tsc = 0.0

    if state == NVMeDevice.STATUS_ONLINE:
        # A device that is online is neither deleted nor operator-removed.
        # STATUS_REMOVED sets deleted=True above, so a repair (or an operator
        # re-adding the device) has to clear it here or the record stays
        # logically deleted while serving IO.
        if device.deleted or device.admin_removed:
            logger.info(
                "Device %s back online: clearing deleted/admin_removed flags",
                device_id)
        device.deleted = False
        device.admin_removed = False

    if device.status != state:
        device.previous_status = device.status
        device.status = state
        # Persist only the fields this call mutated, on a freshly-read node, so
        # a concurrent node.status change is not clobbered (see _atomic_device_set).
        new_fields = {
            "status": device.status,
            "previous_status": device.previous_status,
            "retries_exhausted": device.retries_exhausted,
            "repair_attempts": device.repair_attempts,
            "last_repair_tsc": device.last_repair_tsc,
            "admin_removed": device.admin_removed,
            "deleted": device.deleted,
        }

        def _apply(d, _f=new_fields):
            for _k, _v in _f.items():
                setattr(d, _k, _v)
            return True

        _atomic_device_set(db_controller, snode.get_id(), device_id, _apply)
        device_events.device_status_change(device, device.status, device.previous_status)

    if state == NVMeDevice.STATUS_ONLINE and connect_peers:
        connect_peers_to_node_devices(snode)

    distr_controller.send_dev_status_event(device, device.status)

    return True


def device_set_io_error(device_id, is_error):
    db_controller = DBController()
    try:
        dev = db_controller.get_storage_device_by_id(device_id)
        snode = db_controller.get_storage_node_by_id(dev.node_id)
    except KeyError as e:
        logger.error(e)
        return False

    for dev in snode.nvme_devices:
        if dev.get_id() == device_id:
            device = dev
            break

    if device.io_error == is_error:
        return True

    device.io_error = is_error
    _atomic_device_set(db_controller, snode.get_id(), device_id,
                       lambda d, v=is_error: setattr(d, "io_error", v))
    return True


def device_set_unavailable(device_id, cause=CAUSE_OTHER):
    return device_set_state(device_id, NVMeDevice.STATUS_UNAVAILABLE, cause=cause)


def device_set_read_only(device_id, cause=CAUSE_OTHER):
    return device_set_state(device_id, NVMeDevice.STATUS_READONLY, cause=cause)


def device_set_online(device_id, cause=CAUSE_OTHER, connect_peers=True):
    ret = device_set_state(device_id, NVMeDevice.STATUS_ONLINE, cause=cause,
                           connect_peers=connect_peers)
    if ret:
        logger.info("Adding task to device data migration")
        dev = DBController().get_storage_device_by_id(device_id)
        task_id = tasks_controller.add_device_mig_task_for_node(dev.node_id)
        if task_id:
            logger.info(f"Task id: {task_id}")
    return ret


#: What drive_identity found under a device record's namespace bdev name.
DRIVE_SAME = "same"
DRIVE_OTHER = "other"
DRIVE_ABSENT = "absent"


def drive_identity(device_obj, snode, rpc_client=None):
    """Say whether the bdev SPDK holds under a device record's name is the
    drive the record describes.

    Returns ``(verdict, serial)``: DRIVE_SAME when the namespace bdev exists and
    its serial is the record's, DRIVE_OTHER when it exists with another serial,
    DRIVE_ABSENT when no such bdev exists. ``serial`` is what SPDK reported,
    or None.

    A record identifies its drive by serial. Its bdev and controller names are
    derived from the PCI address, and a PCI address names a slot, not a disk:
    the same addresses recur on every host built alike, and a node relocated
    onto such a host (StorageNodeOps Migrate) finds controllers of the right
    NAME holding drives it has never seen. Anything that rebuilds a device
    stack from the names alone then puts a second alceml on a namespace that
    another device already owns, and two stacks writing one disk is data
    corruption (Talos lab 2026-11-12: a relocated node's three origin devices
    were "repaired" onto the target's drives and a verifying client read back
    bad blocks).

    A record without a serial (an AIO device) or a bdev that is not an NVMe
    namespace has nothing to compare and answers DRIVE_SAME.
    """
    rpc_client = rpc_client or snode.rpc_client()
    if device_obj.bdev_type == "aio" or not device_obj.serial_number:
        return DRIVE_SAME, None
    name = device_obj.nvme_bdev or f"{device_obj.nvme_controller}n1"
    if not name:
        return DRIVE_SAME, None
    bdev = rpc_client.bdev_get(name)
    if not bdev:
        return DRIVE_ABSENT, None
    nvme = (bdev.get("driver_specific") or {}).get("nvme") or []
    if not nvme or "ctrlr_data" not in nvme[0]:
        return DRIVE_SAME, None
    found = utils.nvme_namespace_serial(nvme[0], snode.id_device_by_nqn)
    if found == device_obj.serial_number:
        return DRIVE_SAME, found
    return DRIVE_OTHER, found


def _refuse_foreign_drive(device_obj, snode, found, doing):
    logger.error(
        "Device %s: %s on node %s holds a drive with serial %s, and this device "
        "is the drive with serial %s. That is another disk, in the slot this "
        "device had on another host; %s would put a second stack on a drive "
        "another device owns. Not touching it.",
        device_obj.get_id(), device_obj.nvme_bdev or device_obj.nvme_controller,
        snode.get_id(), found, device_obj.serial_number, doing)


def probe_device_stack(device_obj, snode, rpc_client=None):
    """Report which layers of a device's stack are present, bottom-up.

    Returns (present: dict[str, bool], missing: list[str]).

    The point is to distinguish a device whose LOCAL stack has lost a layer
    from one that is intact and unavailable for a remote reason. The
    `unavailable` verdict is reached by consensus -- more than half the nodes
    failing to reach the device over NVMe-oF -- so a network fault between
    nodes produces exactly the same verdict as a deleted bdev. Rebuilding a
    stack that is already whole cannot fix the former, and must not consume a
    repair attempt.

    Every probe is a single bounded RPC and nothing here retries, so a wedged
    layer cannot make the repair itself hang.
    """
    rpc_client = rpc_client or snode.rpc_client()
    present: dict = {}

    def _safe(label, fn):
        try:
            present[label] = bool(fn())
        except Exception as e:
            logger.warning("probe %s for device %s raised: %s",
                           label, device_obj.get_id(), e)
            present[label] = False

    _safe("nvme_controller",
          lambda: rpc_client.bdev_nvme_controller_list(device_obj.nvme_controller))
    if device_obj.alceml_bdev:
        _safe("alceml", lambda: rpc_client.bdev_get(device_obj.alceml_bdev))
        _safe("pt", lambda: rpc_client.bdev_get(f"{device_obj.alceml_bdev}_PT"))
    if device_obj.nvmf_nqn:
        subsys: list = []

        def _get_subsys():
            # subsystem_get returns the one subsystem as a dict (None when
            # absent). Extending a list with that dict appended its KEYS, so
            # the entry read below was a string, listener and namespace always
            # looked missing, and no repair could ever complete (bf5
            # 2026-10-29: device b09c1063 looped "still missing after repair:
            # listener, namespace" with both in place).
            entry = rpc_client.subsystem_get(device_obj.nvmf_nqn)
            if entry:
                subsys.append(entry)
            return entry

        _safe("subsystem", _get_subsys)
        if subsys:
            entry = subsys[0] if isinstance(subsys[0], dict) else {}
            present["listener"] = bool(entry.get("listen_addresses"))
            present["namespace"] = bool(entry.get("namespaces"))
        else:
            present["listener"] = False
            present["namespace"] = False

    missing = [k for k, v in present.items() if not v]
    return present, missing


def device_repair(device_id, force=False):
    """Bounded, differential self-repair of an `unavailable` device.

    Deliberately NOT restart_device(): that tears the subsystem, PT and alceml
    down before rebuilding, which forces every consumer to disconnect. Here we
    probe first and let _def_create_device_stack() -- which is additive, every
    layer guarded by an existence check -- fill in only what is missing.

    Attempts are budgeted by constants.DEVICE_REPAIR_BACKOFF_SEC (immediate,
    10s, 60s, 3m, 10m) and the budget is cleared the moment the device reaches
    ONLINE by any route. An attempt is only counted when there was something
    local to rebuild: a fully intact stack means the device is unavailable for
    a remote reason and no number of local rebuilds will change that.

    Returns True if the device was brought back online.
    """
    db_controller = DBController()
    device = db_controller.get_storage_device_by_id(device_id)
    if not device:
        logger.error("device not found: %s", device_id)
        return False
    snode = db_controller.get_storage_node_by_id(device.node_id)

    if device.admin_removed:
        # Not overridable by force: force forgives the retry budget, it does
        # not overrule an operator who asked for this device to be removed.
        logger.info(
            "Device %s was removed by operator request; not repairing",
            device_id)
        return False
    if multi_attach.not_servable_here(device, device.node_id):
        logger.info("Device %s: its LUN is served by node %s (owner fenced: %s); "
                    "the owner does not repair it", device_id, device.serving_node(),
                    multi_attach.fenced_from(device, device.node_id))
        return False

    if device.status != NVMeDevice.STATUS_ONLINE and device.retries_exhausted and not force:
        logger.debug("Device %s repair budget exhausted; not retrying", device_id)
        return False

    device_obj = next((d for d in snode.nvme_devices if d.get_id() == device_id), None)
    if not device_obj:
        logger.error("device %s not on node %s", device_id, snode.get_id())
        return False

    rpc_client = snode.rpc_client()
    verdict, found = drive_identity(device_obj, snode, rpc_client)
    if verdict == DRIVE_OTHER:
        # Not a repair attempt that failed: the drive is not here. The budget
        # still counts it, so the message repeats on the backoff schedule and
        # then stops, instead of on every monitor cycle.
        _refuse_foreign_drive(device_obj, snode, found, "repairing it")
        return _count_failed_repair(db_controller, snode, device_id, device.repair_attempts)

    present, missing = probe_device_stack(device_obj, snode, rpc_client)
    logger.info("Device %s repair probe: present=%s missing=%s",
                device_id, present, missing)

    if not missing and device_obj.status == NVMeDevice.STATUS_REMOVED:
        # REMOVED is local: SPDK unregistered the bdev (e.g. an alceml stuck-IO
        # shutdown). An intact stack means an earlier attempt already rebuilt
        # it, so the only step left is the one that attempt never reached.
        # Without this the device stayed removed with a whole stack (bf5
        # 2026-10-29, device b09c1063).
        logger.info("Device %s is removed but its local stack is intact; "
                    "setting online", device_id)
        device_set_io_error(device_id, False)
        device_set_online(device_id, cause=CAUSE_DEVICE_RESTART, connect_peers=True)
        return True

    if not missing:
        # Intact locally. The unavailability is remote (consensus) and a
        # rebuild would be a no-op, so do not spend an attempt on it.
        logger.info(
            "Device %s local stack is intact; unavailability is remote "
            "(consensus) -- not counting a repair attempt", device_id)
        return False

    attempts = device.repair_attempts
    logger.warning("Device %s repairing, attempt %d/%d, missing: %s",
                   device_id, attempts + 1,
                   len(constants.DEVICE_REPAIR_BACKOFF_SEC), ", ".join(missing))

    ok = True
    if not present.get("nvme_controller", False):
        # Bottom layer gone: rebind the PCIe function before anything above it
        # can be rebuilt.
        try:
            snode.client(timeout=30, retry=1).bind_device_to_spdk(device_obj.pcie_address)
            rpc_client.bdev_nvme_controller_attach(device_obj.nvme_controller,
                                                   device_obj.pcie_address)
            rpc_client.bdev_examine(f"{device_obj.nvme_controller}n1")
            rpc_client.bdev_wait_for_examine()
        except Exception as e:
            logger.error("Device %s: re-attaching the nvme controller failed: %s",
                         device_id, e)
            ok = False
        if ok:
            # The slot was re-attached by address; only now is there a serial
            # to read. A foreign drive is detached again so nothing of it is
            # left under this device's names.
            verdict, found = drive_identity(device_obj, snode, rpc_client)
            if verdict == DRIVE_OTHER:
                _refuse_foreign_drive(device_obj, snode, found, "rebuilding its stack")
                try:
                    rpc_client.bdev_nvme_detach_controller(device_obj.nvme_controller)
                except Exception as e:
                    logger.error("Device %s: detaching the foreign controller %s failed: %s",
                                 device_id, device_obj.nvme_controller, e)
                return _count_failed_repair(db_controller, snode, device_id, attempts)

    if ok:
        try:
            ok = bool(_def_create_device_stack(device_obj, snode))
        except Exception as e:
            logger.error("Device %s: stack recreate raised: %s", device_id, e)
            ok = False

    if ok:
        _present2, missing2 = probe_device_stack(device_obj, snode, rpc_client)
        if missing2:
            logger.error("Device %s still missing after repair: %s",
                         device_id, ", ".join(missing2))
            ok = False

    if ok:
        logger.info("Device %s repaired; setting online", device_id)
        device_set_io_error(device_id, False)
        # connect_peers=True is what re-establishes the remote NVMe-oF clients.
        device_set_online(device_id, cause=CAUSE_DEVICE_RESTART, connect_peers=True)
        return True

    return _count_failed_repair(db_controller, snode, device_id, attempts)


def _count_failed_repair(db_controller, snode, device_id, attempts):
    """Count a failed repair attempt and arm the next backoff step. Always
    returns False, so an exit can ``return`` it."""
    attempts += 1
    exhausted = attempts >= len(constants.DEVICE_REPAIR_BACKOFF_SEC)

    _now = time.time()
    def _apply(d, _a=attempts, _t=_now, _e=exhausted):
        d.repair_attempts = _a
        d.last_repair_tsc = _t
        if _e:
            d.retries_exhausted = True
        return True

    _atomic_device_set(db_controller, snode.get_id(), device_id, _apply)
    if exhausted:
        logger.error(
            "Device %s: %d repair attempts failed; giving up. It stays "
            "unavailable until it is failed or repaired by hand (a device "
            "restart or a node restart clears the budget).",
            device_id, attempts)
    return False


#: States a device can be self-repaired out of.
#:
#: STATUS_UNAVAILABLE is a consensus verdict -- more than half the nodes failed
#: to reach the device over NVMe-oF -- and can be produced by a purely remote
#: cause such as a network problem.
#:
#: STATUS_REMOVED means SPDK unregistered the bdev and the control plane tore
#: the rest of the stack down after it. That is equally repairable, and for the
#: same reason: an unsolicited SPDK removal is not proof the hardware is gone.
#: The exception is a removal the operator asked for, which admin_removed
#: records and which is never undone here.
DEVICE_REPAIRABLE_STATES = (
    NVMeDevice.STATUS_UNAVAILABLE,
    NVMeDevice.STATUS_REMOVED,
)


def device_repair_due(device):
    """True when a device is due its next self-repair attempt."""
    if device.status not in DEVICE_REPAIRABLE_STATES or device.retries_exhausted:
        return False
    if device.admin_removed:
        # The operator removed this device on purpose. Never resurrect it --
        # not on any attempt, and not under force.
        return False
    if multi_attach.not_servable_here(device, device.node_id):
        # Multi-attach: another node serves the LUN (or the owner is fenced
        # from it). Repair rebuilds the stack on the owner, which must not
        # hold one; the serving node's stack is the takeover's business.
        return False
    schedule = constants.DEVICE_REPAIR_BACKOFF_SEC
    if device.repair_attempts >= len(schedule):
        return False
    wait = schedule[device.repair_attempts]
    return (time.time() - device.last_repair_tsc) >= wait


def get_alceml_name(alceml_id):
    return f"alceml_{alceml_id}"


#: What _def_create_device_stack records on the device it is given: the bdevs
#: of the stack it built and where the device is served. A caller that builds
#: the stack of a device whose record does not hold these yet (add_device)
#: writes them with the device's other changes; a field set there and not
#: named here is lost.
DEVICE_STACK_FIELDS = (
    "testing_bdev", "hang_bdev", "alceml_bdev", "alceml_name", "pt_bdev",
    "nvmf_nqn", "nvmf_ip", "nvmf_port",
)


def _def_create_device_stack(device_obj, snode, force=False, clear_data=False):
    db_controller = DBController()

    rpc_client = snode.rpc_client(timeout=600)

    # Every path that builds a device's stack comes through here, so this is
    # where a record is held to the drive it describes. force forgives a layer
    # that fails to build; it does not make another disk this device.
    verdict, found = drive_identity(device_obj, snode, rpc_client)
    if verdict == DRIVE_OTHER:
        _refuse_foreign_drive(device_obj, snode, found, "building its stack")
        return False

    nvme_bdev = device_obj.nvme_bdev
    if snode.enable_test_device:
        test_name = f"{device_obj.nvme_bdev}_test"
        if not rpc_client.bdev_get(test_name):
            # create testing bdev
            try:
                rpc_client.bdev_passtest_create(test_name, device_obj.nvme_bdev)
            except RPCException as e:
                logger.error("Failed to create bdev %s: %s", test_name, e)
                if not force:
                    return False
        else:
            logger.info(f"bdev already exists {test_name}")
        device_obj.testing_bdev = test_name
        nvme_bdev = test_name

    cluster = db_controller.get_cluster_by_id(snode.cluster_id)

    if cluster.enable_hang_device:
        # Insert a transparent delay bdev between the nvme bdev and alceml so the
        # device can be made to "hang" on demand (chaos testing). Created with zero
        # latency; arm via device_controller.set_device_hang / bdev_delay_update_latency.
        hang_name = f"{device_obj.nvme_bdev}_hang"
        if not rpc_client.bdev_get(hang_name):
            try:
                rpc_client.bdev_delay_create(hang_name, nvme_bdev)
            except RPCException as e:
                logger.error("Failed to create hang bdev %s: %s", hang_name, e)
                if not force:
                    return False
        else:
            logger.info(f"bdev already exists {hang_name}")
        device_obj.hang_bdev = hang_name
        nvme_bdev = hang_name

    alceml_id = device_obj.get_id()
    alceml_name = get_alceml_name(alceml_id)
    if not rpc_client.bdev_get(alceml_name):
        checksum_method, cache_size, cache_eviction_threshold = utils.alceml_checksum_params(cluster, device_obj)
        if cluster.inline_checksum and not device_obj.md_supported:
            logger.warning(
                f"Inline checksum: device {device_obj.get_id()} ({device_obj.pcie_address}) has no NVMe metadata; "
                f"alceml will run in fallback mode (extra md page, ~1.17%% capacity overhead)."
            )
        try:
            snode.create_alceml(
                alceml_name, nvme_bdev, alceml_id,
                pba_init_mode=3 if clear_data else 2,
                write_protection=cluster.distr_ndcs > 1,
                pba_page_size=cluster.page_size_in_blocks,
                full_page_unmap=cluster.full_page_unmap,
                checksum_method=checksum_method,
                cache_size=cache_size,
                cache_eviction_threshold=cache_eviction_threshold,
                **multi_attach.alceml_create_kwargs(device_obj, snode, cluster),
            )
        except RPCException as e:
            logger.error("Failed to create alceml bdev %s: %s", alceml_name, e)
            if not force:
                return False
    else:
        logger.info(f"bdev already exists {alceml_name}")

    # add pass through
    pt_name = f"{alceml_name}_PT"
    if not rpc_client.bdev_get(pt_name):
        try:
            rpc_client.bdev_PT_NoExcl_create(pt_name, alceml_name)
        except RPCException as e:
            logger.error("Failed to create pt noexcl bdev %s: %s", pt_name, e)
            if not force:
                return False
    else:
        logger.info(f"bdev already exists {pt_name}")

    # Multi-attach: host-independent NQN (multi_attach.device_subsystem_nqn).
    subsystem_nqn = multi_attach.device_subsystem_nqn(snode, device_obj, cluster)
    namespace_found = False
    subsys_found = False
    ret = rpc_client.subsystem_get(subsystem_nqn)
    if ret :
        subsys_found = True
        if ret["namespaces"]:
            for ns in ret["namespaces"]:
                if ns['name'] == pt_name:
                    namespace_found = True
                    break

    if not subsys_found:
        logger.info("Creating subsystem %s", subsystem_nqn)
        ret = rpc_client.subsystem_create(
            subsystem_nqn, 'sbcli-cn', alceml_id,
            **multi_attach.subsystem_create_kwargs(snode, device_obj, db_controller))
        for iface in snode.data_nics:
            if iface.ip4_address:
                ret = rpc_client.listeners_create(subsystem_nqn, iface.trtype, iface.listen_address, snode.nvmf_port)
                break
    else:
        logger.info(f"subsystem already exists {subsys_found}")
    # Recorded whether the subsystem was made now or found: an add that built
    # it and died before its write is run again, finds it, and would
    # otherwise record a device with no address for the other nodes.
    for iface in snode.data_nics:
        if iface.ip4_address:
            device_obj.nvmf_ip = iface.ip4_address
            break

    if not namespace_found:
        logger.info(f"Adding {pt_name} to the subsystem")
        if multi_attach.is_multi_attach(device_obj):
            # Every node that exports the LUN must use the same namespace
            # UUID: SPDK multipath joins paths by namespace identity.
            ret = rpc_client.nvmf_subsystem_add_ns(
                subsystem_nqn, pt_name, multi_attach.namespace_uuid(device_obj),
                nguid=multi_attach.namespace_nguid(device_obj))
        else:
            ret = rpc_client.nvmf_subsystem_add_ns(subsystem_nqn, pt_name)
    else:
        logger.info(f"bdev already added to subsys {pt_name}")

    device_obj.alceml_bdev = alceml_name
    device_obj.alceml_name = alceml_name
    device_obj.pt_bdev = pt_name
    device_obj.nvmf_nqn = subsystem_nqn
    device_obj.nvmf_port = snode.nvmf_port
    return True


def restart_device(device_id, force=False):
    db_controller = DBController()
    try:
        dev = db_controller.get_storage_device_by_id(device_id)
    except KeyError:
        logger.error("device not found")
        return False

    # restart_device is one of the two allowed exits from STATUS_FAILED
    # (the other being failure migration via device_set_failed_and_migrated).
    if dev.status not in (NVMeDevice.STATUS_REMOVED, NVMeDevice.STATUS_FAILED):
        logger.error(
            f"Device must be in removed or failed status, current: {dev.status}"
        )
        if not force:
            return False

    snode = db_controller.get_storage_node_by_id(dev.node_id)
    if not snode:
        logger.error("node not found")
        return False

    device_obj = None
    for dev in snode.nvme_devices:
        if dev.get_id() == device_id:
            device_obj = dev
            break

    if not device_obj:
        logger.error("device not found")
        return False

    task_id = tasks_controller.get_active_dev_restart_task(snode.cluster_id, device_id)
    if task_id:
        logger.error(f"Restart task found: {task_id}, can not restart device")
        if force is False:
            return False

    logger.info(f"Restarting device {device_id}")
    device_set_retries_exhausted(device_id, True)
    device_set_unavailable(device_id, cause=CAUSE_DEVICE_RESTART)

    # Best-effort teardown of the existing fabric/bdev stack before the recreate
    # below. _def_create_device_stack() is additive -- it reuses any subsystem /
    # PT / alceml it still finds -- so without this, restart_device re-admits the
    # device onto the SAME stack and cannot clear a wedged subsystem (e.g.
    # stuck/duplicate qpairs left by a connect/disconnect race). Deleting the
    # subsystem forces consumers to disconnect cleanly (dropping the zombie
    # qpairs); the recreate then rebuilds a fresh subsystem/listener/namespace
    # and consumers reconnect with new cntlids. Kept idempotent: each step is
    # isolated so an already-gone (or failing) layer does not abort the rebuild
    # -- the idempotent recreate fills back in whatever the teardown removed.
    teardown_client = snode.rpc_client()
    teardown_errors = []
    if device_obj.nvmf_nqn:
        try:
            if teardown_client.subsystem_get(device_obj.nvmf_nqn):
                logger.info(f"Tearing down subsystem {device_obj.nvmf_nqn}")
                teardown_client.subsystem_delete(device_obj.nvmf_nqn)
        except Exception as e:
            teardown_errors.append(f"subsystem {device_obj.nvmf_nqn}: {e}")
    if device_obj.alceml_bdev:
        try:
            teardown_client.bdev_PT_NoExcl_delete(f"{device_obj.alceml_bdev}_PT")
        except Exception as e:
            teardown_errors.append(f"pt {device_obj.alceml_bdev}_PT: {e}")
        try:
            teardown_client.bdev_alceml_delete(device_obj.alceml_bdev)
        except Exception as e:
            teardown_errors.append(f"alceml {device_obj.alceml_bdev}: {e}")
    if teardown_errors:
        # The recreate below is idempotent, so we proceed -- but a failed
        # teardown means the device may be re-admitted onto part of the old
        # (possibly wedged) stack, so surface it: a WARNING log plus a WARNING
        # cluster-log event for operator visibility.
        msg = (f"Device {device_id} restart: {len(teardown_errors)} teardown step(s) "
               f"failed, recreating anyway: " + "; ".join(teardown_errors))
        logger.warning(msg)
        try:
            device_events.device_restart_teardown_warning(device_obj, msg)
        except Exception as e:
            logger.error(f"Failed to log teardown-warning event for {device_id}: {e}")

    if device_obj.bdev_type == "aio":
        # lblk mode: the base bdev is an AIO bdev over a kernel block device.
        # Re-resolve serial-first (kernel names shift), recreate if gone.
        if not snode.rpc_client().bdev_get(device_obj.nvme_bdev):
            try:
                filename = device_obj.by_id_path or device_obj.device_path
                live = None
                try:
                    inventory, _ = snode.client(timeout=30, retry=1).get_blockdevices()
                    for blk in inventory or []:
                        if blk.get("serial") == device_obj.serial_number:
                            live = blk
                            filename = blk.get("by_id_path") or blk.get("device_path")
                            device_obj.device_path = blk.get("device_path", device_obj.device_path)
                            device_obj.by_id_path = blk.get("by_id_path", device_obj.by_id_path)
                            break
                except Exception as e:
                    logger.warning(f"blockdevices inventory failed, using stored path: {e}")
                if not filename:
                    logger.error(f"No block device path known for {device_id}")
                    return False
                # The block size the device was formatted with (0: legacy).
                block_size = (device_obj.aio_block_size
                              or utils.recorded_aio_block_size(snode, device_obj.serial_number)
                              or 0)
                # aio, or uring for a device-mapper node.
                device_obj.lblk_io_engine = utils.lblk_io_engine_of_device(
                    snode, device_obj, live, filename)
                utils.create_aio_bdev(snode.rpc_client(), device_obj.nvme_bdev,
                                      filename, block_size,
                                      io_engine=device_obj.lblk_io_engine)
                snode.rpc_client().bdev_examine(device_obj.nvme_bdev)
                snode.rpc_client().bdev_wait_for_examine()
                snode.rpc_client().bdev_set_qd_sampling_period(
                    device_obj.nvme_bdev, constants.AIO_QD_SAMPLING_PERIOD_US)
            except Exception as e:
                logger.error(e)
                return False
    elif not snode.rpc_client().bdev_nvme_controller_list(device_obj.nvme_controller):
        try:
            ret = snode.client(timeout=30, retry=1).bind_device_to_spdk(device_obj.pcie_address)
            logger.debug(ret)
            snode.rpc_client().bdev_nvme_controller_attach(device_obj.nvme_controller, device_obj.pcie_address)
            snode.rpc_client().bdev_examine(f"{device_obj.nvme_controller}n1")
            snode.rpc_client().bdev_wait_for_examine()
        except Exception as e:
            logger.error(e)
            return False

    ret = _def_create_device_stack(device_obj, snode, force=force)

    if not ret:
        logger.error("Failed to create device stack")
        if not force:
            return False

    logger.info("Setting device io_error to False")
    device_set_io_error(device_id, False)
    logger.info("Setting device online")
    device_set_online(device_id, cause=CAUSE_DEVICE_RESTART)
    device_events.device_restarted(device_obj)

    if snode.jm_device:
        if not snode.jm_device.raid_bdev:
            if snode.jm_device.status == JMDevice.STATUS_UNAVAILABLE:
                set_jm_device_state(snode.jm_device.get_id(), JMDevice.STATUS_ONLINE)
        else:
            # looking for jm partition
            rpc_client = snode.rpc_client()
            if dev.bdev_type == "aio":
                # lblk: the journal partition of the device is an AIO bdev of
                # its own, dropped when the device went away.
                jm_dev_part = _jm_raid_member_of_device(snode, dev)
                ret = bool(jm_dev_part) and _ensure_aio_jm_member(snode, dev, jm_dev_part, rpc_client)
            else:
                jm_dev_part = f"{dev.nvme_bdev[:-1]}1"
                ret = rpc_client.bdev_get(jm_dev_part)
            if ret:
                logger.info(f"JM part found: {jm_dev_part}")
                jm_down = snode.jm_device.status in [JMDevice.STATUS_UNAVAILABLE, JMDevice.STATUS_REMOVED]
                if rpc_client.bdev_get(snode.jm_device.raid_bdev):
                    # Re-add the leg whatever the JM status: removing a leg
                    # while another one remains leaves the JM ONLINE.
                    _readd_jm_raid_leg(snode, jm_dev_part, rpc_client)
                    if jm_down:
                        logger.info("Raid found, setting jm device online")
                        set_jm_device_state(snode.jm_device.get_id(), JMDevice.STATUS_ONLINE)
                elif jm_down:
                    logger.info("Raid not found, restarting jm device")
                    restart_jm_device(snode.jm_device.get_id(), force=True)

    return "Done"


def set_device_testing_mode(device_id, mode):
    db_controller = DBController()
    try:
        device = db_controller.get_storage_device_by_id(device_id)
        snode = db_controller.get_storage_node_by_id(device.node_id)
    except KeyError as e:
        logger.error(e)
        return False

    if not snode.enable_test_device:
        logger.error("Test device is disabled on this storage node")
        return False

    logger.info(f"Set device:{device_id} Test mode:{mode}")
    rpc_client = snode.rpc_client()

    ret = rpc_client.bdev_passtest_mode(device.testing_bdev, mode)
    return ret


def set_device_hang(device_id, seconds):
    """Make a device 'hang' (chaos injection). Sets the inserted delay bdev's
    read/write latency to `seconds` (0 disarms). Requires the cluster to have been
    created with enable_hang_device."""
    db_controller = DBController()
    try:
        device = db_controller.get_storage_device_by_id(device_id)
        snode = db_controller.get_storage_node_by_id(device.node_id)
    except KeyError as e:
        logger.error(e)
        return False

    if not device.hang_bdev:
        logger.error(
            "Device has no hang bdev; the cluster must be created with "
            "--enable-hang-device for device-hang injection")
        return False

    latency_us = int(seconds * 1_000_000)
    logger.info(f"Set device:{device_id} hang:{seconds}s (delay bdev {device.hang_bdev})")
    rpc_client = snode.rpc_client()
    ok = True
    for latency_type in ("avg_read", "p99_read", "avg_write", "p99_write"):
        try:
            rpc_client.bdev_delay_update_latency(device.hang_bdev, latency_type, latency_us)
        except RPCException as e:
            logger.error("Failed to set %s latency on %s: %s", latency_type, device.hang_bdev, e)
            ok = False
    return ok


# def set_jm_device_testing_mode(device_id, mode):
#     db_controller = DBController()
#     snode = db_controller.get_storage_by_jm_id(device_id)
#     if not snode:
#         logger.error("node not found")
#         return False
#     jm_device = snode.jm_device
#
#     if not snode.enable_test_device:
#         logger.error("Test device is disabled on this storage node")
#         return False
#
#     logger.info(f"Set device:{device_id} Test mode:{mode}")
#     # creating RPCClient instance
#     rpc_client = RPCClient(
#         snode.mgmt_ip, snode.rpc_port,
#         snode.rpc_username, snode.rpc_password)
#
#     ret = rpc_client.bdev_passtest_mode(jm_device.testing_bdev, mode)
#     return ret


def device_remove(device_id, force=True, cause=CAUSE_OTHER):
    """
    Remove a device. Two distinct callers:
      * operator CLI (`sn remove_device`) — passes default cause=CAUSE_OTHER,
        does NOT count toward the per-device flap budget.
      * main_distr_event_collector reacting to a REMOVE/error_open event from
        the device's home node — passes cause=CAUSE_LOCAL_FAILURE so the
        catastrophic-failure path counts toward the budget exactly like
        error_write/error_read do.

    From the bdev event itself we cannot tell PCIe surprise-removal,
    controller-fatal-status-after-failed-reset, and AER-driven namespace
    removal apart — they all arrive as SPDK_BDEV_EVENT_REMOVE. That's fine
    for the flap counter: any unsolicited REMOVE on a previously-online
    device is a per-device failure event, indistinguishable in intent from
    a write/read error storm that destructed the controller.
    """
    db_controller = DBController()
    try:
        dev = db_controller.get_storage_device_by_id(device_id)
        snode = db_controller.get_storage_node_by_id(dev.node_id)
    except KeyError as e:
        logger.error(e)
        return False

    device = None
    for dev in snode.nvme_devices:
        if dev.get_id() == device_id:
            device = dev
            break

    if not device:
        logger.error("device not found")
        return False

    if device.status in [NVMeDevice.STATUS_REMOVED, NVMeDevice.STATUS_FAILED, NVMeDevice.STATUS_FAILED_AND_MIGRATED,
                         NVMeDevice.STATUS_NEW]:
        logger.error(f"Unsupported device status: {device.status}")
        if force is False:
            return False

    # Record operator intent BEFORE the teardown, and durably: everything below
    # can fail or be interrupted, and if the device ends up REMOVED anyway the
    # monitor must still see that a human asked for it. Written atomically
    # because the flag lives inside the StorageNode record.
    admin = (cause == CAUSE_ADMIN_REMOVE)
    if admin != device.admin_removed:
        def _mark(d, _a=admin):
            d.admin_removed = _a
            return True

        _atomic_device_set(db_controller, snode.get_id(), device_id, _mark)
        device.admin_removed = admin
    if admin:
        logger.info(
            "Device %s removal is operator-initiated; self-repair will not "
            "bring it back (use `sn add-device` / `sn restart-device`)",
            device_id)

    task_id = tasks_controller.get_active_dev_restart_task(snode.cluster_id, device_id)
    if task_id:
        logger.error(f"Restart task found: {task_id}, can not remove device")
        if force is False:
            return False

    logger.info("Setting device unavailable")
    # The unavailable→removed walk inside this function is internal
    # bookkeeping. Pass the caller's cause through so a SPDK-event-driven
    # remove counts toward the flap budget, while an operator-initiated
    # `sn remove_device` does not.
    device_set_unavailable(device_id, cause=cause)

    logger.info("Disconnecting device from all nodes")
    # Detach the peers' controllers ONLY when a human asked for this removal.
    # See distr_controller.disconnect_device() for why an unsolicited removal
    # must leave them attached.
    distr_controller.disconnect_device(
        device, detach_controllers=(cause == CAUSE_ADMIN_REMOVE))

    logger.info("Removing device fabric")
    rpc_client = snode.rpc_client()

    if rpc_client.subsystem_get(device.nvmf_nqn):
        logger.info("Removing device subsystem")
        try:
            rpc_client.subsystem_delete(device.nvmf_nqn)
        except RPCException as e:
            logger.error("Failed to remove subsystem %s: %s", device.nvmf_nqn, e)
            if not force:
                return False

    if  rpc_client.bdev_get(f"{device.alceml_bdev}_PT") or force:
        logger.info("Removing device PT")
        try:
            rpc_client.bdev_PT_NoExcl_delete(f"{device.alceml_bdev}_PT")
        except RPCException as e:
            logger.error("Failed to remove bdev %s_PT: %s", device.alceml_bdev, e)
            if not force:
                return False

    if  rpc_client.bdev_get(device.alceml_bdev ) or force:
        try:
            rpc_client.bdev_alceml_delete(device.alceml_bdev)
        except RPCRemoteError:
            logger.error(f"Failed to remove bdev: {device.alceml_bdev}")
            if not force:
                return False

    if  rpc_client.bdev_get(device.qos_bdev) or force:
        try:
            rpc_client.qos_vbdev_delete(device.qos_bdev)
        except RPCRemoteError:
            logger.error(f"Failed to remove bdev: {device.qos_bdev}")
            if not force:
                return False

    if snode.enable_test_device and (rpc_client.bdev_get(device.testing_bdev) or force):
        try:
            rpc_client.bdev_passtest_delete(device.testing_bdev)
        except RPCException as e:
            logger.error("Failed to remove bdev %s: %s", device.testing_bdev, e)
            if not force:
                return False

    # Final unavailable→removed transition. Cause is no longer relevant for
    # the flap counter (online→unavailable above already counted it if this
    # was a SPDK-event-driven remove), but we pass it through for symmetry.
    device_set_state(device_id, NVMeDevice.STATUS_REMOVED, cause=cause)

    if snode.jm_device and not snode.jm_device.raid_bdev:
        # A JM on a dedicated device: tear it down only when it is that device
        # that went away, not on the removal of any device of the node.
        jm_base = snode.jm_device.nvme_bdev
        if _on_controller(jm_base, device.nvme_controller) and not rpc_client.bdev_get(jm_base):
            remove_jm_device(snode.jm_device.get_id())
    elif snode.jm_device:
        _remove_jm_raid_leg_of_device(snode, device, rpc_client)

    return True


def _remove_jm_raid_leg_of_device(snode: StorageNode, device: NVMeDevice, rpc_client: RPCClient) -> None:
    """Take the removed device's JM partition out of the JM raid -- but only
    when that partition is physically gone.

    device_remove() also runs for logical removals (the alceml stuck-IO
    watchdog, distrib errors) that leave the SSD and its JM partition in
    place. Pulling a still-present partition out of the raid lets it go stale
    while the JM keeps writing to the other leg, and the raid is rebuilt
    without a superblock on node restart, so the stale leg is then mounted as
    current and the JM alceml fails to load (SFAM-2843).
    """
    dev_to_remove = _jm_raid_member_of_device(snode, device)
    if not dev_to_remove:
        return

    if len(snode.jm_device.jm_nvme_bdev_list) == 1:
        # Single-drive JM: raid_bdev is the bare partition, not a raid.
        if not _jm_raid_member_present(snode, device, dev_to_remove, rpc_client):
            set_jm_device_state(snode.jm_device.get_id(), JMDevice.STATUS_UNAVAILABLE)
        return

    jm = snode.jm_device
    if jm_raid.runs_on_single_leg(jm.raid_bdev, jm.jm_nvme_bdev_list, jm.jm_leg_bdevs):
        # No mirror to take a leg out of: the JM runs on the one leg a restart
        # found complete. Losing a member of that leg is losing the JM; a
        # member of the other leg was not in use.
        surviving = jm_raid.leg_of(dev_to_remove, jm.jm_leg_bdevs, jm.jm_leg_members) == jm.raid_bdev
        if surviving and not _jm_raid_member_present(snode, device, dev_to_remove, rpc_client):
            set_jm_device_state(jm.get_id(), JMDevice.STATUS_UNAVAILABLE)
        return
    # The top raid1 holds the member itself, or the raid0 leg it sits in. Only
    # an lblk member is looked up by its leg: the NVMe path matches the
    # partition name alone, as it always has, so a drive lost from a raid0 leg
    # of three or more NVMe drives is left to the raid.
    leg = dev_to_remove
    if device.bdev_type == "aio":
        leg = jm_raid.leg_of(dev_to_remove, jm.jm_leg_bdevs, jm.jm_leg_members)
    raid_found = False
    for raid_info in rpc_client.bdev_raid_get_bdevs():
        if raid_info["name"] == snode.jm_device.raid_bdev:
            raid_found = True
            base_bdevs = raid_info.get("base_bdevs_list", [])
            if any(bdev["name"] in (dev_to_remove, leg) for bdev in base_bdevs):
                if _jm_raid_member_present(snode, device, dev_to_remove, rpc_client):
                    logger.info(
                        "JM partition %s is still present: keeping it in %s",
                        dev_to_remove, snode.jm_device.raid_bdev)
                else:
                    remove_from_jm_device(snode.jm_device.get_id(), dev_to_remove)
                    _delete_gone_aio_jm_member(device, dev_to_remove, rpc_client)
    if not raid_found:
        set_jm_device_state(snode.jm_device.get_id(), JMDevice.STATUS_UNAVAILABLE)


def _jm_raid_member_of_device(snode: StorageNode, device: NVMeDevice) -> str:
    """The JM raid member that shares the physical device with ``device``, or
    "" when the JM raid has none on it.

    On an NVMe drive it is the JM partition of the same controller. On an
    lblk node the journal partition and the data partition of a device are
    two block devices, each an AIO bdev of its own, and the node's device
    list (StorageNode.lblk_devices) records which belong together."""
    members = snode.jm_device.jm_nvme_bdev_list
    if device.bdev_type == "aio":
        member = utils.lblk_journal_raid_member_bdev(snode.lblk_devices, device.serial_number)
        return member if member in members else ""
    for part in members:
        if _on_controller(part, device.nvme_controller):
            return part
    return ""


def _jm_raid_member_present(snode: StorageNode, device: NVMeDevice, member: str,
                            rpc_client: RPCClient) -> bool:
    """Whether the JM raid member ``member`` on the device of ``device`` is
    still physically there.

    SPDK unregisters the bdevs of a hot-removed NVMe drive, so the bdev tells.
    An AIO bdev outlives its block device, so for an lblk node the host's
    block-device inventory tells. A member whose presence cannot be
    determined counts as present: taking a present member out of the raid is
    the hazard (SFAM-2843), leaving a gone one in is not -- the raid drops a
    member that fails its IO."""
    if device.bdev_type != "aio":
        return bool(rpc_client.bdev_get(member))
    serials = {e.get("serial") for e in snode.lblk_devices or []
               if e.get("journal_raid") and e.get("data_serial") == device.serial_number}
    try:
        inventory, _ = snode.client(timeout=10, retry=1).get_blockdevices()
    except SNodeClientException as e:
        logger.warning("block-device inventory of node %s failed, keeping JM raid member %s: %s",
                       snode.get_id(), member, e)
        return True
    if not inventory:
        return True
    return any(d.get("serial") in serials for d in inventory)


def _delete_gone_aio_jm_member(device: NVMeDevice, member: str, rpc_client: RPCClient) -> None:
    """Drop the AIO bdev of a JM raid member whose block device is gone. It
    still holds the device node that went away; a member that comes back is
    opened anew (_ensure_aio_jm_member)."""
    if device.bdev_type != "aio":
        return
    try:
        # By the engine the bdev was opened with (aio, or uring for a
        # device-mapper node); a bdev that does not say is an aio one.
        io_engine = utils.bdev_io_engine(rpc_client.bdev_get(member)) or constants.LBLK_IO_ENGINE_AIO
        utils.delete_lblk_bdev(rpc_client, member, io_engine)
    except RPCException as e:
        logger.warning("Failed to delete the AIO bdev of gone JM raid member %s: %s", member, e)


def _ensure_aio_jm_member(snode: StorageNode, device: NVMeDevice, member: str,
                          rpc_client: RPCClient) -> bool:
    """Make sure the AIO bdev of the JM raid member on the device of
    ``device`` exists, opening its block device again when it was dropped
    (_delete_gone_aio_jm_member). Returns whether the bdev is there."""
    if rpc_client.bdev_get(member):
        return True
    entry = next((e for e in snode.lblk_devices or []
                  if e.get("journal_raid") and e.get("data_serial") == device.serial_number), None)
    if entry is None:
        return False
    try:
        inventory, _ = snode.client(timeout=30, retry=1).get_blockdevices()
    except SNodeClientException as e:
        logger.warning("block-device inventory of node %s failed, JM raid member %s "
                       "stays out of the raid: %s", snode.get_id(), member, e)
        return False
    live = next((d for d in inventory or [] if d.get("serial") == entry.get("serial")), None)
    if live is None:
        logger.warning("JM raid member %s (serial %s) is not on the host", member, entry.get("serial"))
        return False
    filename = entry.get("path") or live.get("by_id_path") or live.get("device_path")
    # The member holds a part of the journal raid: it is opened again with the
    # block size and the I/O engine it was created with (utils.addAioDevices
    # recorded both on the node's lblk_devices entry).
    serial = entry.get("serial")
    io_engine = utils.choose_lblk_io_engine(
        utils.recorded_lblk_io_engine(snode, serial),
        utils.lblk_io_engine_for({**live, "filename": filename}),
        what=f"JM raid member {member}")
    try:
        utils.create_aio_bdev(rpc_client, member, filename,
                              utils.recorded_aio_block_size(snode, serial) or 0,
                              io_engine=io_engine)
    except Exception as e:  # create_aio_bdev raises a plain Exception for every failure
        logger.warning("JM raid member %s could not be opened on %s, it stays out of the "
                       "raid: %s", member, filename, e)
        return False
    rpc_client.bdev_examine(member)
    rpc_client.bdev_wait_for_examine()
    return bool(rpc_client.bdev_get(member))


def _on_controller(bdev_name: str, nvme_controller: str) -> bool:
    """True if ``bdev_name`` (``<ctrl>n<ns>[p<part>]``) belongs to ``nvme_controller``.

    A bare prefix match is not enough: controller names drop every 0 of the
    PCI address, so 0000:06:01.0 is nvme_61 and 0000:06:11.0 is nvme_611.
    """
    return bool(nvme_controller) and bdev_name.startswith(f"{nvme_controller}n")


def _set_jm_leg_stale(db_controller: DBController, node_id: str, leg: str, stale: bool) -> None:
    """Atomically add ``leg`` to, or drop it from, the JM's stale_jm_legs."""
    def _mut(n: StorageNode) -> bool:
        if not n.jm_device:
            return False
        legs = [x for x in n.jm_device.stale_jm_legs if x != leg]
        if stale:
            legs.append(leg)
        if legs == n.jm_device.stale_jm_legs:
            return False
        n.jm_device.stale_jm_legs = legs
        return True

    db_controller.atomic_update(db_controller.get_storage_node_by_id(node_id), _mut)


def _readd_jm_raid_leg(snode: StorageNode, member: str, rpc_client: RPCClient) -> None:
    """Put the leg carrying ``member`` back into the JM raid1, which rebuilds it
    from the surviving leg. The leg stays in stale_jm_legs until
    clear_rebuilt_jm_legs() sees the rebuild finish."""
    jm = snode.jm_device
    if jm_raid.runs_on_single_leg(jm.raid_bdev, jm.jm_nvme_bdev_list, jm.jm_leg_bdevs):
        # The JM runs on one leg with no raid1 above it, so there is nothing
        # to add the returning leg to. The mirror is re-created, and this leg
        # rebuilt as stale, by the node restart that finds every member.
        logger.warning("JM of node %s runs on leg %s alone: the mirror with %s is "
                       "re-created on node restart", snode.get_id(), jm.raid_bdev, member)
        return
    leg = jm_raid.leg_of(member, jm.jm_leg_bdevs, jm.jm_leg_members)
    raid = next((r for r in rpc_client.bdev_raid_get_bdevs() if r["name"] == jm.raid_bdev), None)
    if raid is None:
        return
    if any(b.get("name") == leg for b in raid.get("base_bdevs_list", [])):
        return
    if not rpc_client.bdev_get(leg):
        # A raid0 leg that lost a member is rebuilt from its members on node restart.
        logger.warning("JM raid leg %s not found: it is re-created on node restart", leg)
        return
    _set_jm_leg_stale(DBController(), snode.get_id(), leg, True)
    logger.info("Adding to raid: %s", leg)
    rpc_client.bdev_raid_add_base_bdev(jm.raid_bdev, leg)


def clear_rebuilt_jm_legs(snode: StorageNode, rpc_client: RPCClient) -> None:
    """Drop from stale_jm_legs every leg whose raid1 rebuild has finished."""
    jm = snode.jm_device
    if not jm or not jm.stale_jm_legs:
        return
    raid = next((r for r in rpc_client.bdev_raid_get_bdevs() if r["name"] == jm.raid_bdev), None)
    if raid is None:
        return
    db_controller = DBController()
    for leg in jm.stale_jm_legs:
        if jm_raid.leg_in_sync(raid, leg):
            logger.info("JM raid leg %s rebuilt: no longer stale", leg)
            _set_jm_leg_stale(db_controller, snode.get_id(), leg, False)


class JMReshapeNotReady(Exception):
    """The JM raid of a node cannot be rebuilt over its current devices now.
    Nothing was changed; a later attempt may find the node ready."""


class JMReshapeError(Exception):
    """Rebuilding the JM raid of a node failed after its old JM stack was
    taken down. The node has no journal of its own until a retry succeeds."""


class JMStackUntouched(JMReshapeError):
    """The first call that would have deleted a piece of a node's JM stack was
    refused by the node, and the piece is still there: the teardown was
    announced (_delete_jm_stack, ``before_first_delete``) and took nothing
    down."""


def _devices_of_jm_member(snode: StorageNode, member: str) -> list[NVMeDevice]:
    """The data devices that share their physical device with the JM raid
    member ``member``: the inverse of _jm_raid_member_of_device.

    On an lblk node that is the data partition recorded next to the journal
    partition (StorageNode.lblk_devices); on an NVMe drive every data
    partition of the member's controller."""
    for entry in snode.lblk_devices or []:
        if (entry.get("journal_raid") and entry.get("serial")
                and utils.aio_bdev_name_for_serial(entry["serial"]) == member):
            return [d for d in snode.nvme_devices if d.serial_number == entry.get("data_serial")]
    return [d for d in snode.nvme_devices
            if d.bdev_type != "aio" and _on_controller(member, d.nvme_controller)]


def _jm_members_in_service(snode: StorageNode) -> list[str]:
    """The journal partition of every device of the node that serves data
    (ONLINE), in the order of the node's device records.

    An lblk device carries one when the configure split it
    (utils.split_lblk_journal_raid) and the node record knows the pair. An
    NVMe drive carries one as its first partition when the node cuts its
    drives into a journal and data partitions."""
    members: list[str] = []
    online = {d.serial_number for d in snode.nvme_devices if d.status == NVMeDevice.STATUS_ONLINE}
    for entry in snode.lblk_devices or []:
        if entry.get("journal_raid") and entry.get("serial") and entry.get("data_serial") in online:
            members.append(utils.aio_bdev_name_for_serial(entry["serial"]))
    if snode.num_partitions_per_dev and snode.jm_percent:
        for dev in snode.nvme_devices:
            if dev.status != NVMeDevice.STATUS_ONLINE or dev.bdev_type == "aio" or not dev.is_partition:
                continue
            base, sep, number = dev.nvme_bdev.rpartition("p")
            if not sep or not number.isdigit() or number == "1":
                continue
            member = f"{base}p1"
            if member not in members:
                members.append(member)
    return members


def jm_raid_target_members(snode: StorageNode) -> list[str]:
    """The members the JM raid of ``snode`` consists of once it follows the
    node's devices; empty for a node whose journal is not a raid over its
    devices, or that has no device left to build one on.

    A member leaves when every device on its physical device was migrated
    out after a failure (FAILED_AND_MIGRATED): that device is gone for good.
    A member joins when a device that serves data carries a journal partition
    the raid does not use. A device that is only missing -- removed,
    unavailable, not found by a restart -- keeps its member: the raid runs
    without it and rebuilds it when it returns
    (storage_node_ops._create_jm_stack_on_raid)."""
    jm = snode.jm_device
    if not jm or not jm.jm_nvme_bdev_list:
        return []
    current = list(jm.jm_nvme_bdev_list)
    gone = []
    for member in current:
        devices = _devices_of_jm_member(snode, member)
        if devices and all(d.status == NVMeDevice.STATUS_FAILED_AND_MIGRATED for d in devices):
            gone.append(member)
    return jm_raid.reshaped_members(current, gone, _jm_members_in_service(snode))


def jm_raid_reshape_needed(snode: StorageNode) -> bool:
    """Whether the JM raid of ``snode`` is built over other members than the
    node's devices call for (jm_raid_target_members)."""
    target = jm_raid_target_members(snode)
    return bool(target) and target != list(snode.jm_device.jm_nvme_bdev_list)


def queue_jm_raid_reshape(node_id: str) -> None:
    """Queue the rebuild of the node's JM raid when a device change left it
    built over the wrong members. The task runs when the cluster is quiet and
    takes one node at a time (tasks_runner_restart.task_runner_jm_reshape)."""
    db_controller = DBController()
    try:
        snode = db_controller.get_storage_node_by_id(node_id)
    except KeyError:
        return
    # A node that is leaving has its devices retired by its own removal, each
    # one asking for a rebuild here. The rebuild runs only on an online node,
    # and the node will not have a journal to rebuild once it is gone.
    if snode.status in StorageNode.DEPARTING_STATUSES:
        logger.info("JM raid of node %s is not rebuilt: the node is %s", node_id, snode.status)
        return
    if jm_raid_reshape_needed(snode):
        logger.info("JM raid of node %s no longer matches its devices: queueing a rebuild over %s",
                    node_id, jm_raid_target_members(snode))
        tasks_controller.add_jm_raid_reshape_task(snode.cluster_id, node_id)


def _delete_jm_stack(snode: StorageNode, rpc_client: RPCClient, before_first_delete=None) -> None:
    """Take down the node's whole JM stack, from the nvmf subsystem to the
    raid0 legs, deleting what is there and skipping what is not, so that a
    second call after a failure half way finishes the job.

    The legs are deleted with the top raid: bdev_raid_create answers with the
    bdev that already has the name, so a leg left behind would be reused with
    its old members by the build that follows.

    ``before_first_delete`` is called once, right before the first call that
    deletes something, and not at all when nothing is there to delete. The
    calls before it only read: one of them failing leaves the stack as it
    was. For a caller that asked to be told, a first delete that the node
    refuses, with the piece found still there, raises JMStackUntouched in
    place of the RPCRemoteError. Only a refusal counts: a delete that timed
    out or lost its connection may still be carried out by the node, and a
    piece that cannot be asked for counts as gone."""
    jm = snode.jm_device
    pending = [before_first_delete] if before_first_delete else []
    deleted: list = []

    def _delete(present, call, *args, **kwargs):
        if pending:
            pending.pop()()
        try:
            result = call(*args, **kwargs)
        except RPCRemoteError as e:
            if before_first_delete and not deleted and present():
                raise JMStackUntouched(str(e)) from e
            raise
        deleted.append(call)
        return result

    if snode.enable_ha_jm and jm.nvmf_nqn and rpc_client.subsystem_get(jm.nvmf_nqn):
        _delete(lambda: rpc_client.subsystem_get(jm.nvmf_nqn), rpc_client.subsystem_delete, jm.nvmf_nqn)
    if jm.pt_bdev and rpc_client.bdev_get(jm.pt_bdev):
        _delete(lambda: rpc_client.bdev_get(jm.pt_bdev), rpc_client.bdev_PT_NoExcl_delete, jm.pt_bdev)
    if jm.jm_bdev and rpc_client.bdev_get(jm.jm_bdev):
        _delete(lambda: rpc_client.bdev_get(jm.jm_bdev), rpc_client.bdev_jm_delete, jm.jm_bdev,
                safe_removal=snode.enable_ha_jm)
    if jm.alceml_bdev and rpc_client.bdev_get(jm.alceml_bdev):
        _delete(lambda: rpc_client.bdev_get(jm.alceml_bdev), rpc_client.bdev_alceml_delete, jm.alceml_bdev)
    raids = [r.get("name", "") for r in rpc_client.bdev_raid_get_bdevs(category="all") or []]
    # Shortest name first: the top raid1 goes before the legs it sits on.
    for name in sorted((n for n in raids if jm_raid.is_jm_raid_bdev(n, snode.get_id())), key=len):
        _delete(lambda n=name: rpc_client.bdev_get(n), rpc_client.bdev_raid_delete, name)


#: How long the rebuild waits for the other nodes to let go of the JM it took
#: down. They do so by themselves about a second after its subsystem is gone
#: (bdev_nvme ctrlr_loss_timeout_sec).
JM_PEER_RELEASE_TIMEOUT_SEC = 20


def _peers_of_jm(snode: StorageNode) -> list[tuple[StorageNode, str]]:
    """Every other online node of the cluster, with the name of the bdev its
    connection to the JM of ``snode`` appears under."""
    db_controller = DBController()
    peers = []
    for node in db_controller.get_storage_nodes_by_cluster_id(snode.cluster_id):
        if node.get_id() == snode.get_id() or node.status != StorageNode.STATUS_ONLINE:
            continue
        controller = storage_node_ops.remote_jm_controller_name(
            node.site, snode.site, snode.jm_device.jm_bdev)
        peers.append((node, f"{controller}n1"))
    return peers


def _wait_for_peers_to_release_jm(snode: StorageNode) -> None:
    """Wait until no other node holds a connection to the JM of ``snode``
    that was just taken down.

    The new JM answers under the same subsystem name. A node whose old
    connection is still there when it is told to connect finds "already
    connected" and does nothing, the old connection then goes away, and that
    node never reaches the new JM: the journal it leads is not copied to it,
    while the leader reports nothing as not ready (lab, 2026-11-25: the
    connect came 0.7 s after the subsystem was deleted; the journal was not on
    the JM's disks at the next restart). Raises JMReshapeError when a
    connection is still there after JM_PEER_RELEASE_TIMEOUT_SEC."""
    if not snode.enable_ha_jm:
        return
    deadline = time.monotonic() + JM_PEER_RELEASE_TIMEOUT_SEC
    while True:
        holding = []
        for node, bdev in _peers_of_jm(snode):
            try:
                if node.rpc_client(timeout=5, retry=1).bdev_get(bdev):
                    holding.append(node.get_id())
            except RPCException as e:
                logger.warning("Cannot ask node %s whether it still holds %s: %s",
                               node.get_id(), bdev, e)
                holding.append(node.get_id())
        if not holding:
            return
        if time.monotonic() >= deadline:
            raise JMReshapeError(
                f"node(s) {holding} still hold a connection to the old JM of node "
                f"{snode.get_id()} after {JM_PEER_RELEASE_TIMEOUT_SEC}s")
        time.sleep(1)


def connect_peers_to_jm(node_id: str) -> list[str]:
    """Connect every other online node that has no connection to the JM of
    the node to it, and return the ids of the nodes still without one."""
    db_controller = DBController()
    snode = db_controller.get_storage_node_by_id(node_id)
    if not snode.enable_ha_jm or not snode.jm_device:
        return []
    missing = []
    for node, bdev in _peers_of_jm(snode):
        if node.rpc_client(timeout=5, retry=1).bdev_get(bdev):
            continue
        logger.info("Node %s has no connection to the JM of node %s, connecting",
                    node.get_id(), node_id)
        remote_jm_devices = storage_node_ops._connect_to_remote_jm_devs(node)
        db_controller.atomic_update(
            db_controller.get_storage_node_by_id(node.get_id()),
            lambda n, rd=remote_jm_devices: setattr(n, "remote_jm_devices", rd))
        if not node.rpc_client(timeout=5, retry=1).bdev_get(bdev):
            missing.append(node.get_id())
    return missing


def jm_raid_reshape_not_ready(snode: StorageNode) -> str:
    """Why the JM raid of ``snode`` cannot be rebuilt over its current devices
    now, or "" when it can. Touches nothing.

    The node must be online and have a JM raid over its devices, and every
    member the new raid consists of must be there: a device that is only
    missing keeps its member (jm_raid_target_members), and a raid is not built
    over a list with a hole in it."""
    if snode.status != StorageNode.STATUS_ONLINE:
        return f"node {snode.get_id()} is {snode.status}"
    target = jm_raid_target_members(snode)
    if not target:
        return f"node {snode.get_id()} has no JM raid over its devices to rebuild"
    rpc_client = snode.rpc_client()
    absent = [m for m in target if not rpc_client.bdev_get(m)]
    if absent:
        return (f"JM raid member(s) {absent} of node {snode.get_id()} are not present; the "
                f"raid is rebuilt once they are back or their devices are migrated out")
    return ""


def jm_raid_reshape_unsafe(snode: StorageNode) -> tuple[str, bool]:
    """Why the JM of ``snode`` must not be emptied now, or "" when it may be,
    and whether that reason is one that waiting does not change.

    A rebuild formats the JM, and the journals it holds come back from their
    other copies. The rule for when a JM may be emptied is the one a restart
    applies before it wipes a corrupt JM (storage_node_ops.jm_wipe_safety):
    every journal on it has another copy on a JM that is online on an online
    node. A node without HA JM has no other copy, and never will: its JM raid
    is not rebuilt, it keeps the geometry it has until a restart builds one."""
    safe, reason = storage_node_ops.jm_wipe_safety(snode)
    if safe:
        return "", False
    permanent = not snode.enable_ha_jm or int(snode.ha_jm_count or 0) < 2
    return reason, permanent


def jm_journal_names(snode: StorageNode) -> list[str]:
    """The LVS names of the journals the JM of ``snode`` is a copy of."""
    return [journal["lvs"] for journal in _jm_journals(snode)]


def reshape_jm_raid(node_id: str, from_members=None, taken_down: bool = False,
                    before_first_delete=None) -> list[str]:
    """Rebuild the JM raid of a node over the devices it has now, empty, and
    return the new member list.

    The raid cannot grow or lose a member in place: a raid0 leg has no way to
    take one in or give one up, and the raid carries no superblock. So the
    journal of the node is stopped, the raid is created anew over the members
    jm_raid_target_members names, the journal storage is formatted on it and
    the JM started again. The journal coordinator of the LVS leader then
    brings the empty JM up to date from the node's other journal copies, by
    itself where it reaches the JM over the network and when told to for its
    own local JM (start_jm_resync; jm_resync_pending tells when it is done). Until then the node
    relies on those copies, so the caller rebuilds one node at a time and only
    on a cluster whose journals are all in sync.

    Raises JMReshapeNotReady, before anything is touched by this call, when
    the node is not online, has no JM raid over its devices, a member it
    needs is not there, or the JM is up and emptying it would lose the only
    copy of a journal (jm_raid_reshape_unsafe). Raises JMReshapeError or an
    RPCException once the old stack is down; calling again finishes the
    rebuild. A call that finds the JM already built over the target members
    returns them and builds nothing.

    Whether a call took anything down is not something the record of the JM
    tells afterwards: its status is written by other code too, and the member
    list a rebuild ends on can be the one it began with. So the caller is
    told, and keeps the fact itself:

    - ``before_first_delete`` is called right before the first piece of the
      stack is deleted, or before the build when nothing was left to delete.
      An RPCException raised before it came from a call that only reads. It
      may raise, which stops the rebuild with the stack as it was.
    - JMStackUntouched is raised when the node refused that first delete and
      its piece is in place; the JM is as it was, its status included.
    - ``taken_down`` says an earlier call of the same rebuild got past that
      point, and ``from_members`` names the members the JM had then. A JM
      found built over the target is then taken for the result of the
      rebuild only when its members differ from those: over the same
      members, it may be the old record with pieces of a build under it, and
      it is built again, which loses nothing as it is empty either way."""
    db_controller = DBController()
    snode = db_controller.get_storage_node_by_id(node_id)
    reason = jm_raid_reshape_not_ready(snode)
    if reason:
        raise JMReshapeNotReady(reason)
    target = jm_raid_target_members(snode)
    jm = snode.jm_device
    rpc_client = snode.rpc_client()

    if rpc_client.bdev_get(jm.jm_bdev):
        ambiguous = taken_down and list(jm.jm_nvme_bdev_list) == list(from_members or [])
        if list(jm.jm_nvme_bdev_list) == list(target) and not ambiguous:
            # An earlier call built it and the caller did not get to record
            # that (a runner that died after the build, a status write that
            # failed). Building again would format a JM that is being, or
            # was, resynchronised.
            logger.info("JM raid of node %s is already built over %s", node_id, target)
            if jm.status != JMDevice.STATUS_ONLINE:
                set_jm_device_state(jm.get_id(), JMDevice.STATUS_ONLINE)
            return target
        # The JM is up and about to be emptied: the last moment to refuse.
        # A JM that is already down is built whatever the cluster looks like.
        reason, _ = jm_raid_reshape_unsafe(snode)
        if reason:
            raise JMReshapeNotReady(reason)

    layout = jm_raid.layout_of_record(jm.jm_nvme_bdev_list, jm.raid_bdev, jm.jm_leg_bdevs)
    logger.info("Rebuilding the JM raid of node %s: members %s -> %s (%s)",
                node_id, jm.jm_nvme_bdev_list, target, layout)
    status_before = jm.status
    announced = []

    def _taking_down():
        # The caller first: it may refuse, and then nothing is changed.
        if before_first_delete:
            before_first_delete()
        announced.append(True)
        set_jm_device_state(jm.get_id(), JMDevice.STATUS_UNAVAILABLE)

    try:
        _delete_jm_stack(snode, rpc_client, before_first_delete=_taking_down)
    except JMStackUntouched:
        # A plain status write: no node was told the JM is gone, so none has
        # to be told to connect again. Only the status written above is put
        # back; one another writer has set since is newer than status_before.
        db_controller.atomic_update(
            db_controller.get_storage_node_by_id(node_id),
            lambda n, v=status_before: (
                setattr(n.jm_device, "status", v)
                if n.jm_device and n.jm_device.status == JMDevice.STATUS_UNAVAILABLE else False))
        raise
    if not announced:
        # Nothing was there to delete: an earlier call took it all down.
        _taking_down()
    _wait_for_peers_to_release_jm(snode)
    new_jm = storage_node_ops._create_jm_stack_on_raid(
        rpc_client, target, snode, after_restart=False, layout=layout)
    if not new_jm:
        raise JMReshapeError(f"failed to build the JM stack of node {node_id} over {target}")
    db_controller.atomic_update(
        db_controller.get_storage_node_by_id(node_id),
        lambda n, jm_new=new_jm: setattr(n, "jm_device", jm_new))
    # Makes every online node connect to the JM under its new subsystem.
    set_jm_device_state(new_jm.get_id(), JMDevice.STATUS_ONLINE)
    return target


def _jm_journals(snode: StorageNode) -> list[dict]:
    """The journals the JM of ``snode`` is a copy of, each with what is known
    about its synchronisation.

    The JM of a node holds the journal of the node's own LVS and of every LVS
    whose owner picked it as a remote copy (StorageNode.jm_ids). The journal
    coordinator of an LVS runs its synchronisation on the node that leads the
    LVS, so that node is the one asked. Per journal:

      lvs, jm_vuid  the LVS and its journal group
      leader        the node leading the LVS, or None when none is found
      busy          the JMs the leader reports as not ready or replicating
                    (jc_get_jm_status), None when the leader cannot be asked
                    or names no JM at all
      error         why leader or busy is unknown, or ""

    jc_get_jm_status on the leader is the only status asked. The JM's own
    bdev_jm_get_status is a debugging call and says nothing about whether the
    journal is on the JM's disks.
    """
    from simplyblock_core.controllers import lvol_controller

    db_controller = DBController()
    nodes = db_controller.get_storage_nodes_by_cluster_id(snode.cluster_id)
    by_id = {n.get_id(): n for n in nodes}
    jm_id = snode.jm_device.get_id() if snode.jm_device else ""
    journals = []
    for owner in nodes:
        if not owner.lvstore or owner.status == StorageNode.STATUS_REMOVED:
            continue
        if owner.get_id() != snode.get_id() and jm_id not in owner.jm_ids:
            continue
        journal: dict = {"lvs": owner.lvstore, "jm_vuid": owner.jm_vuid, "leader": None,
                         "busy": None, "error": ""}
        journals.append(journal)
        hosts = [owner] + [by_id[i] for i in (owner.secondary_node_id, owner.tertiary_node_id)
                           if i in by_id]
        journal["leader"] = next((h for h in hosts if h.status == StorageNode.STATUS_ONLINE
                                  and lvol_controller.is_node_leader(h, owner.lvstore)), None)
        if journal["leader"] is None:
            journal["error"] = "no leader found"
            continue
        try:
            status = journal["leader"].rpc_client(timeout=10, retry=1).jc_get_jm_status(owner.jm_vuid)
        except RPCException as e:
            journal["error"] = str(e)
            continue
        if not status:
            journal["error"] = "no JM reported"
            continue
        # A leader on another node reaches the JM over the network. Without
        # that connection nothing it does arrives, and its status does not
        # say so.
        if snode.enable_ha_jm and journal["leader"].get_id() != snode.get_id():
            controller = storage_node_ops.remote_jm_controller_name(
                journal["leader"].site, snode.site, snode.jm_device.jm_bdev)
            try:
                connected = journal["leader"].rpc_client(timeout=10, retry=1).bdev_get(f"{controller}n1")
            except RPCException as e:
                journal["error"] = str(e)
                continue
            if not connected:
                journal["error"] = (f"its leader {journal['leader'].get_id()} has no connection "
                                    f"to the JM of node {snode.get_id()}")
                continue
        journal["busy"] = sorted(name for name, ready in status.items() if ready is False)
    return journals


def jm_resync_pending(snode: StorageNode) -> list[str]:
    """The journals the JM of ``snode`` is a copy of that are not known to be
    in sync, each with the reason; empty when all of them are.

    In sync means the LVS leader reports every JM of the journal ready and no
    replication running (jc_get_jm_status). That alone does not show that a
    JM rebuilt empty was brought up to date: see start_jm_resync, which is
    what makes it so. A journal whose state cannot be established counts as
    pending: an unknown answer is not "in sync"."""
    pending = []
    for journal in _jm_journals(snode):
        if journal["error"]:
            pending.append(f"{journal['lvs']}: {journal['error']}")
        elif journal["busy"]:
            pending.append(f"{journal['lvs']}: {journal['busy']}")
    return pending


def start_jm_resync(snode: StorageNode, synced=()) -> list[str]:
    """Start the synchronisation of the journals the rebuilt JM of ``snode``
    is a copy of, on their LVS leaders, and return the LVS names it was
    started for.

    Every journal is synchronised explicitly once after a rebuild; ``synced``
    names the ones already done. The journal coordinator replicates to a JM
    by itself only when the JM was away for at least 15 seconds between its
    disconnect and its reconnect. A rebuild takes the JM away for about five,
    so nothing is replicated to the empty JM, while the leader reports it
    ready (jc_get_jm_status): a restart of the node then finds the journal
    not on its disks (lab, 2026-11-23 and 2026-11-24, 24 minutes of client IO
    without a replication). jc_explicit_synchronization on the leader
    replicates it within seconds, and that copy reads back after a restart.

    Only ever on the confirmed leader of the LVS: explicit synchronisation
    makes the calling node's journal coordinator the journal writer, and on a
    follower that takes the leadership away from the real leader
    (storage_node_ops.resync_solo_lvs_on_leaders). A journal with replication
    already running, or whose state is unknown, is left for a later call."""
    synced = set(synced)
    started = []
    for journal in _jm_journals(snode):
        if journal["error"] or journal["busy"] or journal["lvs"] in synced:
            continue
        leader = journal["leader"]
        logger.info("Synchronising the journal of %s (jm_vuid %s) to the JM of node %s on the "
                    "LVS leader %s", journal["lvs"], journal["jm_vuid"],
                    snode.get_id(), leader.get_id())
        try:
            leader.rpc_client(timeout=10, retry=0).jc_explicit_synchronization(journal["jm_vuid"])
        except RPCException as e:
            logger.warning("jc_explicit_synchronization %s on leader %s failed: %s",
                           journal["jm_vuid"], leader.get_id(), e)
            continue
        started.append(journal["lvs"])
    return started


def remove_from_jm_device(device_id, jm_bdev):
    db_controller = DBController()

    try:
        snode = get_storage_node_by_jm_device(db_controller, device_id)
    except KeyError as e:
        logger.error(e)
        return False

    if snode.status == StorageNode.STATUS_ONLINE:
        rpc_client = snode.rpc_client()

        if snode.jm_device.raid_bdev:
            jm = snode.jm_device
            # Under RAID 0+1 the partition may sit inside a raid0 leg; the top
            # raid1 can only drop that whole leg.
            leg = jm_raid.leg_of(jm_bdev, jm.jm_leg_bdevs, jm.jm_leg_members)
            logger.info("device part of raid1: only remove leg %s from raid", leg)
            try:
                has_any = False
                for raid_info in rpc_client.bdev_raid_get_bdevs():
                    if raid_info["name"] == jm.raid_bdev:
                        base_bdevs = raid_info.get("base_bdevs_list", [])
                        if any(bdev["name"] and bdev["name"] != leg for bdev in base_bdevs):
                            has_any = True
                if has_any:
                    # Recorded before the removal: a crash in between must not
                    # leave a leg that misses writes unrecorded.
                    _set_jm_leg_stale(db_controller, snode.get_id(), leg, True)
                    rpc_client.bdev_raid_remove_base_bdev(leg)
                    return True
                else:
                    set_jm_device_state(snode.jm_device.get_id(), JMDevice.STATUS_UNAVAILABLE)

            except KeyError as e:
                logger.error(e)
                return False

    return True


def get_device(device_id):
    db_controller = DBController()
    try:
        device = db_controller.get_storage_device_by_id(device_id)
    except KeyError:
        logger.error("device not found")
        return False

    out = [device.get_clean_dict()]
    return utils.print_table(out)


def get_device_capacity(device_id, history, records_count=20, parse_sizes=True):
    db_controller = DBController()
    try:
        device = db_controller.get_storage_device_by_id(device_id)
    except KeyError:
        logger.error("device not found")
        return False

    if history:
        records_number = utils.parse_history_param(history)
        if not records_number:
            return False
    else:
        records_number = records_count

    # records = db_controller.get_device_capacity(device, records_number)
    cap_stats_keys = [
        "date",
        "size_total",
        "size_used",
        "size_free",
        "size_util",
    ]
    prom_client = PromClient(device.cluster_id)
    records = prom_client.get_device_metrics(device_id, cap_stats_keys, history)
    records_list = utils.process_records(records, records_count, keys=cap_stats_keys)

    if not parse_sizes:
        return records_list

    out = []
    for record in records_list:
        out.append({
            "Date": time.strftime("%Y-%m-%d %H:%M:%S", time.gmtime(record['date'])),
            "Absolut": utils.humanbytes(record['size_total']),
            "Used": utils.humanbytes(record['size_used']),
            "Free": utils.humanbytes(record['size_free']),
            "Util %": f"{record['size_util']}%",
        })
    return out


def get_device_iostats(device_id, history, records_count=20, parse_sizes=True):
    db_controller = DBController()
    try:
        device = db_controller.get_storage_device_by_id(device_id)
    except KeyError:
        logger.error("device not found")
        return False

    io_stats_keys = [
        "date",
        "read_bytes",
        "read_bytes_ps",
        "read_io_ps",
        "read_io",
        "read_latency_ps",
        "write_bytes",
        "write_bytes_ps",
        "write_io",
        "write_io_ps",
        "write_latency_ps",
    ]
    prom_client = PromClient(device.cluster_id)
    records = prom_client.get_device_metrics(device_id, io_stats_keys, history)
    # combine records
    new_records = utils.process_records(records, records_count, keys=io_stats_keys)

    if not parse_sizes:
        return new_records

    out = []
    for record in new_records:
        out.append({
            "Date": time.strftime("%Y-%m-%d %H:%M:%S", time.gmtime(record['date'])),
            "Read speed": utils.humanbytes(record['read_bytes_ps']),
            "Read IOPS": record["read_io_ps"],
            "Read lat": record["read_latency_ps"],
            "Write speed": utils.humanbytes(record["write_bytes_ps"]),
            "Write IOPS": record["write_io_ps"],
            "Write lat": record["write_latency_ps"],
        })
    return out


def reset_storage_device(dev_id):
    db_controller = DBController()
    try:
        device = db_controller.get_storage_device_by_id(dev_id)
        snode = db_controller.get_storage_node_by_id(device.node_id)
    except KeyError as e:
        logger.error(e)
        return False

    # reset_storage_device is one of the two allowed exits from STATUS_FAILED
    # (the other being failure migration). FAILED_AND_MIGRATED stays terminal —
    # the device's data has moved elsewhere, the operator must add a fresh
    # device, not reset this one.
    if device.status in [NVMeDevice.STATUS_REMOVED, NVMeDevice.STATUS_FAILED_AND_MIGRATED]:
        logger.error(f"Unsupported device status: {device.status}")
        return False

    task_id = tasks_controller.get_active_dev_restart_task(snode.cluster_id, dev_id)
    if task_id:
        logger.error(f"Restart task found: {task_id}, can not reset device")
        return False

    logger.info("Setting devices to unavailable")
    device_set_unavailable(dev_id, cause=CAUSE_DEVICE_RESTART)
    # devs = []
    # for dev in snode.nvme_devices:
    #     if dev.get_id() == device.get_id():
    #         continue
    #     if dev.status == NVMeDevice.STATUS_ONLINE and dev.physical_label == device.physical_label:
    #         devs.append(dev)
    #         device_set_unavailable(dev.get_id())

    logger.info("Resetting device")
    rpc_client = snode.rpc_client()

    if device.bdev_type == "aio":
        # No controller-reset primitive for AIO bdevs, and deleting/
        # recreating the bdev here would cascade a REMOVE through the
        # alceml stack. Liveness-probe instead: bdev present => clear the
        # error state below (device_set_online also forgives flaps);
        # bdev gone => fail so the tasks framework escalates to
        # restart_device, whose full stack rebuild is the real recovery.
        if not rpc_client.bdev_get(device.nvme_bdev):
            logger.error(f"AIO bdev {device.nvme_bdev} is gone; reset cannot "
                         f"recover it — restart the device instead")
            return False
    else:
        controller_name = device.nvme_controller
        response = rpc_client.reset_device(controller_name)
        if not response:
            logger.error(f"Failed to reset NVMe BDev {controller_name}")
            return False
        time.sleep(3)

    # set io_error flag False
    device_set_io_error(dev_id, False)
    device_set_retries_exhausted(dev_id, False)
    # set device to online
    device_set_online(dev_id, cause=CAUSE_DEVICE_RESTART)
    device_events.device_reset(device)
    return True


def device_set_retries_exhausted(device_id, retries_exhausted):
    db_controller = DBController()
    try:
        dev = db_controller.get_storage_device_by_id(device_id)
        snode = db_controller.get_storage_node_by_id(dev.node_id)
    except KeyError as e:
        logger.error(e)
        return False

    if dev.retries_exhausted == retries_exhausted:
        return True

    dev.retries_exhausted = retries_exhausted
    _atomic_device_set(db_controller, snode.get_id(), device_id,
                       lambda d, v=retries_exhausted: setattr(d, "retries_exhausted", v))
    return True


def device_set_failed(device_id):
    db_controller = DBController()
    try:
        dev = db_controller.get_storage_device_by_id(device_id)
        snode = db_controller.get_storage_node_by_id(dev.node_id)
    except KeyError as e:
        logger.error(e)
        return False

    if dev.status != NVMeDevice.STATUS_REMOVED:
        logger.error(f"Device must be in removed status, current status: {dev.status}")
        return False

    task_id = tasks_controller.get_active_dev_restart_task(snode.cluster_id, device_id)
    if task_id:
        logger.error(f"Restart task found: {task_id}, can not fail device")
        return False

    for n in db_controller.get_storage_nodes_by_cluster_id(snode.cluster_id):
        if tasks_controller.get_active_lvol_migration(n.get_id()):
            msg = f"LVol migration tasks found on node: {n.get_id()}"
            logger.error(msg)
            return False

    ret = device_set_state(device_id, NVMeDevice.STATUS_FAILED)
    if not ret:
        logger.warning("Failed to set device state to failed")
    for node in db_controller.get_storage_nodes_by_cluster_id(snode.cluster_id):
        if node.status == StorageNode.STATUS_ONLINE:
            rpc_client = node.rpc_client()
            rpc_client.distr_replace_id_in_map_prob(dev.cluster_device_order, -1)

    tasks_controller.add_device_failed_mig_task(device_id)
    return True


def _node_cuts_its_drives(snode: StorageNode) -> bool:
    """Whether the node cuts every NVMe drive into a journal partition (the
    first) and data partitions, with its journal on the raid over the journal
    partitions."""
    return bool(snode.num_partitions_per_dev and snode.jm_percent
                and snode.jm_device and snode.jm_device.jm_nvme_bdev_list)


def _partition_number(bdev_name: str) -> int:
    number = bdev_name.rpartition("p")[2]
    return int(number) if number.isdigit() else 0


def _cut_new_drive(snode: StorageNode, device_obj: NVMeDevice) -> list[str] | None:
    """Cut a new whole NVMe drive the way the node's other drives are cut: a
    journal partition and the node's number of data partitions.

    The record ``device_obj`` (kept under its id) becomes the first data
    partition; further data partitions are added to the node as new devices
    and their ids returned. The journal partition is not a device of its own:
    once a data partition of the drive serves data, the node's JM raid is
    rebuilt to take it in (jm_raid_target_members). Returns None when the
    drive could not be cut; nothing is recorded then."""
    db_controller = DBController()
    rpc_client = snode.rpc_client()
    wanted = 1 + snode.num_partitions_per_dev
    parts = storage_node_ops._search_for_partitions(rpc_client, device_obj)
    if len(parts) != wanted:
        index = next((i for i, d in enumerate(snode.nvme_devices)
                      if d.get_id() == device_obj.get_id()), len(snode.nvme_devices))
        logger.info("Cutting new drive %s into a journal partition and %d data partition(s)",
                    device_obj.nvme_bdev, snode.num_partitions_per_dev)
        if not storage_node_ops._create_device_partitions(
                rpc_client, device_obj, snode, snode.num_partitions_per_dev,
                snode.jm_percent, snode.partition_size, index + 1):
            return None
        parts = storage_node_ops._search_for_partitions(rpc_client, device_obj)
    if len(parts) != wanted:
        logger.error("Drive %s has %d partition(s) after cutting, expected %d",
                     device_obj.nvme_bdev, len(parts), wanted)
        return None
    parts.sort(key=lambda d: _partition_number(d.nvme_bdev))
    first, others = parts[1], parts[2:]

    def _as_partition(dev, part=first):
        dev.nvme_bdev = part.nvme_bdev
        dev.device_name = part.device_name
        dev.size = part.size
        dev.is_partition = True

    _as_partition(device_obj)
    if _atomic_device_set(db_controller, snode.get_id(), device_obj.get_id(), _as_partition) is None:
        return None
    for part in others:
        part.status = NVMeDevice.STATUS_NEW
        part.cluster_device_order = -1
    if others:
        db_controller.atomic_update(
            db_controller.get_storage_node_by_id(snode.get_id()),
            lambda n, new=others: n.nvme_devices.extend(new))
    return [part.get_id() for part in others]


def _bare_drive_of_missing_partition(snode: StorageNode,
                                     device_obj: NVMeDevice) -> tuple[str, str, int] | None:
    """The drive of a partition record that is not there, when the drive came
    back with no partitions at all: (namespace bdev, device name, size).

    None when the partition is there (its stack is built on it as before),
    when the record names no partition of a namespace, when the namespace is
    not attached, or when the namespace carries other partitions: a table that
    is not this node's is not cut over."""
    namespace, sep, number = device_obj.nvme_bdev.rpartition("p")
    if not sep or not number.isdigit() or not namespace:
        return None
    rpc_client = snode.rpc_client()
    if rpc_client.bdev_get(device_obj.nvme_bdev):
        return None
    bdev = rpc_client.bdev_get(namespace)
    if not bdev:
        logger.error("Neither %s nor its drive %s is attached on node %s",
                     device_obj.nvme_bdev, namespace, snode.get_id())
        return None
    probe = NVMeDevice(device_obj.to_dict())
    probe.nvme_bdev = namespace
    found = storage_node_ops._search_for_partitions(rpc_client, probe)
    if found:
        logger.error("Drive %s carries partitions %s but not %s; it is not cut over",
                     namespace, sorted(p.nvme_bdev for p in found), device_obj.nvme_bdev)
        return None
    return namespace, namespace, bdev["block_size"] * bdev["num_blocks"]


def _missing_stack_layers(snode: StorageNode, device_obj: NVMeDevice) -> list[str]:
    """The layers of a device's stack that are not on the node: its alceml,
    its passthrough, and its subsystem holding the passthrough."""
    rpc_client = snode.rpc_client()
    missing = [name for name in (device_obj.alceml_bdev, device_obj.pt_bdev)
               if not name or not rpc_client.bdev_get(name)]
    subsystem = rpc_client.subsystem_get(device_obj.nvmf_nqn) if device_obj.nvmf_nqn else None
    if not subsystem or not any(ns.get("name") == device_obj.pt_bdev
                                for ns in subsystem.get("namespaces") or []):
        missing.append(device_obj.nvmf_nqn or "subsystem")
    return missing


def add_device(device_id, add_migration_task=True):
    db_controller = DBController()
    try:
        dev = db_controller.get_storage_device_by_id(device_id)
        snode = db_controller.get_storage_node_by_id(dev.node_id)
    except KeyError as e:
        logger.error(e)
        return False

    if dev.status != NVMeDevice.STATUS_NEW:
        logger.error("Device must be in new state")
        return False

    device_obj = None
    for dev in snode.nvme_devices:
        if dev.get_id() == device_id:
            device_obj = dev
            break

    if not device_obj:
        logger.error("device not found")
        return False

    logger.info(f"Adding device {device_id}")
    more_partitions: list[str] = []
    cuts = _node_cuts_its_drives(snode) and device_obj.bdev_type != "aio"
    if cuts and device_obj.is_partition:
        # A device made by new_device_from_failed is a copy of the failed one,
        # which on a node that cuts its drives names a partition. The drive
        # that comes back in its place carries none: a replacement is blank,
        # and the failed drive's table was not kept. It is cut like a new one.
        whole = _bare_drive_of_missing_partition(snode, device_obj)
        if whole is not None:
            logger.info("Drive of device %s came back with no partitions (%s is not there); "
                        "it is cut like a new drive", device_id, device_obj.nvme_bdev)
            device_obj.nvme_bdev, device_obj.device_name, device_obj.size = whole
            device_obj.is_partition = False
    if cuts and not device_obj.is_partition:
        # A whole drive on a node whose drives are cut: without its journal
        # partition the node's JM raid could never grow onto it.
        cut = _cut_new_drive(snode, device_obj)
        if cut is None:
            logger.error("Failed to cut the new drive %s into partitions", device_obj.nvme_bdev)
            return False
        more_partitions = cut
    ret = _def_create_device_stack(device_obj, snode, force=True, clear_data=True)
    if not ret:
        logger.error("Failed to create device stack")
        return False
    # force=True above forgives a layer that fails to build, which a device
    # that is about to serve data cannot have: it would be set online with
    # nothing under it, the other nodes would fail to connect to it, and the
    # node's health would stay false.
    missing = _missing_stack_layers(snode, device_obj)
    if missing:
        logger.error("Device %s is not added: its stack is missing %s", device_id, missing)
        return False
    dev_order = storage_node_ops.get_next_cluster_device_order(db_controller, snode.cluster_id)
    device_obj.cluster_device_order = dev_order
    placement = storage_node_ops.scaled_placement_size(db_controller, snode.cluster_id, device_obj.size)
    device_obj.placement_size = placement
    logger.info("Setting device online")
    device_obj.status = NVMeDevice.STATUS_ONLINE
    # The stack was built under this device's own id. The record has other
    # names, or none: a device made by new_device_from_failed is a copy of the
    # failed one and still names that one's alceml and subsystem. Written
    # with the status, or the other nodes are sent to a subsystem that does
    # not exist and the health check looks for bdevs that are not there.
    stack = {field: getattr(device_obj, field) for field in DEVICE_STACK_FIELDS}

    def _apply_online(d, o=dev_order, p=placement, built=stack):
        for field, value in built.items():
            setattr(d, field, value)
        d.cluster_device_order = o
        d.placement_size = p
        d.status = NVMeDevice.STATUS_ONLINE
    _atomic_device_set(db_controller, snode.get_id(), device_id, _apply_online)
    device_events.device_create(device_obj)

    logger.info("Make other nodes connect to the node devices")
    snodes = db_controller.get_storage_nodes_by_cluster_id(snode.cluster_id)
    for node in snodes:
        if node.get_id() == snode.get_id() or node.status != StorageNode.STATUS_ONLINE:
            continue
        remote_devices = storage_node_ops._connect_to_remote_devs(node, force_connect_restarting_nodes=True)
        db_controller.atomic_update(
            db_controller.get_storage_node_by_id(node.get_id()),
            lambda n, rd=remote_devices: setattr(n, "remote_devices", rd))

    snodes = db_controller.get_storage_nodes_by_cluster_id(snode.cluster_id)
    for node in snodes:
        if node.status in [StorageNode.STATUS_ONLINE, StorageNode.STATUS_DOWN]:
            distr_controller.send_cluster_map_add_device(device_obj, node)
    if add_migration_task:
        tasks_controller.add_new_device_mig_task(device_id)
    for partition_id in more_partitions:
        if not add_device(partition_id, add_migration_task=add_migration_task):
            logger.error("Failed to add data partition %s of the new drive", partition_id)
    # A device that brings a journal partition extends the node's JM raid. On
    # an lblk node the partition's bdev was dropped when its device went away
    # (_delete_gone_aio_jm_member) and is opened again here; a member that
    # cannot be opened keeps the rebuild waiting (jm_raid_reshape_not_ready).
    if device_obj.bdev_type == "aio":
        member = utils.lblk_journal_raid_member_bdev(snode.lblk_devices, device_obj.serial_number)
        if member:
            try:
                _ensure_aio_jm_member(snode, device_obj, member, snode.rpc_client())
            except RPCException as e:
                logger.warning("Failed to open JM raid member %s of device %s: %s",
                               member, device_id, e)
    queue_jm_raid_reshape(snode.get_id())
    return device_id


def device_set_failed_and_migrated(device_id):
    db_controller = DBController()
    device_set_state(
        device_id, NVMeDevice.STATUS_FAILED_AND_MIGRATED,
        cause=CAUSE_FAILURE_MIGRATION,
    )
    dev = db_controller.get_storage_device_by_id(device_id)
    # The device is gone for good, and its journal partition with it. Queued
    # before the nodes are told: this runs once, from a hook whose failure is
    # only logged, and a node that does not answer below must not cost the
    # rebuild its only request.
    queue_jm_raid_reshape(dev.node_id)
    for node in db_controller.get_storage_nodes_by_cluster_id(dev.cluster_id):
        if node.status == StorageNode.STATUS_ONLINE:
            rpc_client = node.rpc_client()
            rpc_client.distr_replace_id_in_map_prob(dev.cluster_device_order, -1)
    return True


def set_jm_device_state(device_id, state):
    db_controller = DBController()

    try:
        snode = get_storage_node_by_jm_device(db_controller, device_id)
    except KeyError as e:
        logger.error(e)
        return False

    jm_device = snode.jm_device

    if jm_device.status != state:
        jm_device.status = state
        # Atomic: the JM device lives in the node row; a full write would
        # clobber a concurrent node.status change (see _atomic_device_set).
        db_controller.atomic_update(
            db_controller.get_storage_node_by_id(snode.get_id()),
            lambda n, v=state: setattr(n.jm_device, "status", v) if n.jm_device else False)

    if snode.enable_ha_jm and state == NVMeDevice.STATUS_ONLINE:
        # rpc_client = RPCClient(snode.mgmt_ip, snode.rpc_port, snode.rpc_username, snode.rpc_password, timeout=5)
        # jm_bdev = f"jm_{snode.get_id()}"
        # subsystem_nqn = snode.subsystem + ":dev:" + jm_bdev
        #
        # for iface in snode.data_nics:
        #     if iface.ip4_address:
        #         ret = rpc_client.nvmf_subsystem_listener_set_ana_state(
        #             subsystem_nqn, iface.ip4_address, "4420", True)
        #         break

        # make other nodes connect to the new devices
        snodes = db_controller.get_storage_nodes_by_cluster_id(snode.cluster_id)
        for node_index, node in enumerate(snodes):
            if node.status != StorageNode.STATUS_ONLINE:
                continue
            logger.info(f"Connecting to node: {node.get_id()}")
            remote_jm_devices = storage_node_ops._connect_to_remote_jm_devs(node)
            db_controller.atomic_update(
                db_controller.get_storage_node_by_id(node.get_id()),
                lambda n, rd=remote_jm_devices: setattr(n, "remote_jm_devices", rd))
            logger.info(f"connected to devices count: {len(remote_jm_devices)}")

    return True


def remove_jm_device(device_id, force=False):
    """Take the node's journal device out of service and tear its whole stack
    down, the raid0 legs included (_delete_jm_stack).

    The legs used to be left behind: only the top raid was deleted. A leg
    keeps its member partitions claimed, and bdev_raid_create answers with the
    bdev that already has the name, so the next build of the node's JM got
    the old leg with its old members.

    When the teardown fails, the JM stays unavailable and False is returned;
    with ``force`` the record is set removed all the same (a node that is
    being removed, whose SPDK may no longer answer)."""
    db_controller = DBController()

    try:
        snode = get_storage_node_by_jm_device(db_controller, device_id)
    except KeyError as e:
        logger.error(e)
        return False

    set_jm_device_state(snode.jm_device.get_id(), JMDevice.STATUS_UNAVAILABLE)

    if snode.status == StorageNode.STATUS_ONLINE:
        try:
            _delete_jm_stack(snode, snode.rpc_client())
        except RPCException as e:
            if not force:
                logger.error("Failed to tear down the JM stack of node %s, the JM device stays "
                             "unavailable: %s", snode.get_id(), e)
                return False
            logger.warning("Failed to tear down the JM stack of node %s (forced removal "
                           "goes on): %s", snode.get_id(), e)

    set_jm_device_state(snode.jm_device.get_id(), JMDevice.STATUS_REMOVED)
    return True


def restart_jm_device(device_id, force=False, format_alceml=False):
    db_controller = DBController()

    try:
        snode = get_storage_node_by_jm_device(db_controller, device_id)
    except KeyError as e:
        logger.error(e)
        return False

    jm_device = snode.jm_device

    if jm_device.status == JMDevice.STATUS_ONLINE:
        logger.warning("device is online")
        if not force:
            return False

    # add to jm raid
    if snode.jm_device:
        rpc_client = snode.rpc_client()
        if snode.jm_device.raid_bdev:
            # The raid is rebuilt over the member list it was first built
            # with, in that order -- the list is the raid geometry -- and the
            # members that are not there are named as missing, not left out
            # (storage_node_ops._create_jm_stack_on_raid).
            jm_nvme_bdevs = list(snode.jm_device.jm_nvme_bdev_list)
            jm_missing = [m for m in jm_nvme_bdevs if not rpc_client.bdev_get(m)]
            if not jm_nvme_bdevs:
                # A record without a member list: the members are the JM
                # partitions of the node's drives.
                for dev in snode.nvme_devices:
                    if dev.status not in [NVMeDevice.STATUS_ONLINE, NVMeDevice.STATUS_NEW]:
                        continue
                    dev_part = f"{dev.nvme_bdev[:-2]}p1"
                    if rpc_client.bdev_get(dev_part):
                        if dev_part not in jm_nvme_bdevs:
                            jm_nvme_bdevs.append(dev_part)

            if len(jm_nvme_bdevs) > len(jm_missing):
                try:
                    new_jm = storage_node_ops._create_jm_stack_on_raid(
                        rpc_client, jm_nvme_bdevs, snode, after_restart=not format_alceml,
                        missing=jm_missing)
                except storage_node_ops.JMRaidNoCurrentLeg as e:
                    logger.error("failed to create jm stack: %s", e)
                    return False
                if not new_jm:
                    logger.error("failed to create jm stack")
                    return False

                else:
                    snode = db_controller.atomic_update(
                        db_controller.get_storage_node_by_id(snode.get_id()),
                        lambda n, jm=new_jm: setattr(n, "jm_device", jm))
                    set_jm_device_state(snode.jm_device.get_id(), JMDevice.STATUS_ONLINE)
        else:
            nvme_bdev = jm_device.nvme_bdev
            cluster = db_controller.get_cluster_by_id(snode.cluster_id)
            try:
                snode.create_alceml(
                    jm_device.alceml_bdev, nvme_bdev, jm_device.get_id(),
                    pba_init_mode=1,
                    pba_page_size=cluster.page_size_in_blocks,
                    full_page_unmap=cluster.full_page_unmap
                )
            except RPCException as e:
                logger.error("Failed to create alceml bdev %s: %s", jm_device.alceml_bdev, e)
                if not force:
                    return False

            jm_bdev = f"jm_{snode.get_id()}"
            try:
                rpc_client.bdev_jm_create(jm_bdev, jm_device.alceml_bdev, jm_cpu_mask=snode.jm_cpu_mask,
                                          compression_thread=False,
                                          compression_cpu_mask=snode.compression_cpu_mask)
            except RPCException as e:
                logger.error("Failed to create %s: %s", jm_bdev, e)
                if not force:
                    return False

            if snode.enable_ha_jm:
                # add pass through
                pt_name = f"{jm_bdev}_PT"
                try:
                    rpc_client.bdev_PT_NoExcl_create(pt_name, jm_bdev)
                except RPCException as e:
                    logger.error("Failed to create pt noexcl bdev %s: %s", pt_name, e)
                    if not force:
                        return False

                subsystem_nqn = snode.subsystem + ":dev:" + jm_bdev
                logger.info("creating subsystem %s", subsystem_nqn)
                try:
                    rpc_client.subsystem_create(subsystem_nqn, 'sbcli-cn', jm_bdev)
                except RPCException as e:
                    logger.warning("Failed to create subsystem %s: %s", subsystem_nqn, e)
                for iface in snode.data_nics:
                    if iface.ip4_address:
                        logger.info("adding listener for %s on IP %s" % (subsystem_nqn, iface.ip4_address))
                        try:
                            rpc_client.listeners_create(subsystem_nqn, iface.trtype, iface.listen_address, snode.nvmf_port)
                        except RPCException as e:
                            logger.warning("Failed to create listener for %s on IP %s: %s",
                                           subsystem_nqn, iface.ip4_address, e)
                        break
                logger.info(f"add {pt_name} to subsystem")
                ret = rpc_client.nvmf_subsystem_add_ns(subsystem_nqn, pt_name)
                if not ret:
                    logger.error(f"Failed to add: {pt_name} to the subsystem: {subsystem_nqn}")
                    if not force:
                        return False

                set_jm_device_state(snode.jm_device.get_id(), JMDevice.STATUS_ONLINE)

    return True


def new_device_from_failed(device_id):
    db_controller = DBController()
    try:
        device_node = db_controller.get_storage_node_by_device_id(device_id)
    except KeyError:
        logger.info("node not found")
        return False

    device = next(
        (dev for dev in device_node.nvme_devices if dev.get_id() == device_id), None)
    if not device:
        logger.info(f"Device not found: {device_id}")
        return False

    if device.status != NVMeDevice.STATUS_FAILED_AND_MIGRATED:
        logger.error(f"Device status: {device.status} but expected status is {NVMeDevice.STATUS_FAILED_AND_MIGRATED}")
        return False

    if device.serial_number.endswith(FAILED_SERIAL_SUFFIX):
        logger.error("Device is already added back from failed")
        return False

    if device.bdev_type == "aio":
        # lblk mode: ensure the AIO bdev exists again (serial-first
        # re-resolution against the live host; stored path as fallback).
        if not device_node.rpc_client().bdev_get(device.nvme_bdev):
            try:
                filename = device.by_id_path or device.device_path
                live = None
                try:
                    inventory, _ = device_node.client(timeout=30, retry=1).get_blockdevices()
                    for blk in inventory or []:
                        if blk.get("serial") == device.serial_number:
                            live = blk
                            filename = blk.get("by_id_path") or blk.get("device_path")
                            break
                except Exception as e:
                    logger.warning(f"blockdevices inventory failed, using stored path: {e}")
                if not filename:
                    logger.error(f"No block device path known for {device_id}")
                    return False
                # The block size the device was formatted with (0: legacy).
                block_size = (device.aio_block_size
                              or utils.recorded_aio_block_size(device_node, device.serial_number)
                              or 0)
                # aio, or uring for a device-mapper node; the new device
                # record below copies it.
                device.lblk_io_engine = utils.lblk_io_engine_of_device(
                    device_node, device, live, filename)
                utils.create_aio_bdev(device_node.rpc_client(), device.nvme_bdev,
                                      filename, block_size,
                                      io_engine=device.lblk_io_engine)
                device_node.rpc_client().bdev_examine(device.nvme_bdev)
                device_node.rpc_client().bdev_wait_for_examine()
                device_node.rpc_client().bdev_set_qd_sampling_period(
                    device.nvme_bdev, constants.AIO_QD_SAMPLING_PERIOD_US)
            except Exception as e:
                logger.error(e)
                return False
        if not device_node.rpc_client().bdev_get(device.nvme_bdev):
            logger.error(f"Failed to find AIO bdev {device.nvme_bdev}")
            return False
    else:
        if not device_node.rpc_client().bdev_nvme_controller_list(device.nvme_controller):
            try:
                ret = device_node.client(timeout=30, retry=1).bind_device_to_spdk(device.pcie_address)
                logger.debug(ret)
                device_node.rpc_client().bdev_nvme_controller_attach(device.nvme_controller, device.pcie_address)
            except Exception as e:
                logger.error(e)
                return False

        if not device_node.rpc_client().bdev_nvme_controller_list(device.nvme_controller):
            logger.error(f"Failed to find device nvme controller {device.nvme_controller}")
            return False

    new_device = NVMeDevice(device.to_dict())
    new_device.uuid = str(uuid.uuid4())
    new_device.status = NVMeDevice.STATUS_NEW
    new_device.cluster_device_order = -1
    # A new device enters the cluster map with a weight of its own, on the
    # scale of the cluster's (possibly grown) devices.
    new_device.placement_size = storage_node_ops.scaled_placement_size(
        db_controller, device_node.cluster_id, new_device.size)
    new_device.deleted = False
    new_device.io_error = False
    new_device.retries_exhausted = False

    # Atomic: append the new device and rename the failed one on a freshly-read
    # node so a concurrent node.status / device change is not clobbered.
    def _mut(n, nd=new_device, old_id=device_id):
        for d in n.nvme_devices:
            if d.get_id() == old_id:
                d.serial_number = f"{d.serial_number}{FAILED_SERIAL_SUFFIX}"
                break
        n.nvme_devices.append(nd)
        return True

    db_controller.atomic_update(
        db_controller.get_storage_node_by_id(device_node.get_id()), _mut)
    logger.info(f"New device created from failed device: {device_id}, new device id: {new_device.get_id()}")
    return new_device.get_id()


#: Health-log fields, under the names SPDK's
#: ``bdev_nvme_get_controller_health_info`` uses. The host-side readers (nvme-cli,
#: smartctl) are mapped onto these where they report the same quantity, so a
#: consumer reads one shape whatever the device is attached through.
HEALTH_INFO_FIELDS = (
    "model_number", "serial_number", "firmware_revision", "traddr",
    "critical_warning", "temperature_celsius", "available_spare_percentage",
    "available_spare_threshold_percentage", "percentage_used",
    "data_units_read", "data_units_written", "host_read_commands",
    "host_write_commands", "controller_busy_time", "power_cycles",
    "power_on_hours", "unsafe_shutdowns", "media_errors", "num_err_log_entries",
    "warning_temperature_time_minutes",
    "critical_composite_temperature_time_minutes",
)

HEALTH_SOURCE_SPDK = "spdk"
HEALTH_SOURCE_NVME_CLI = "nvme-cli"
HEALTH_SOURCE_SMARTCTL = "smartctl"

# NVMe health-log field (SPDK name) -> the name nvme-cli's `smart-log -o json`
# gives it. Temperature is handled separately: NVMe reports it in Kelvin.
_NVME_CLI_KEYS = {
    "critical_warning": "critical_warning",
    "available_spare_percentage": "avail_spare",
    "available_spare_threshold_percentage": "spare_thresh",
    "percentage_used": "percent_used",
    "data_units_read": "data_units_read",
    "data_units_written": "data_units_written",
    "host_read_commands": "host_read_commands",
    "host_write_commands": "host_write_commands",
    "controller_busy_time": "controller_busy_time",
    "power_cycles": "power_cycles",
    "power_on_hours": "power_on_hours",
    "unsafe_shutdowns": "unsafe_shutdowns",
    "media_errors": "media_errors",
    "num_err_log_entries": "num_err_log_entries",
    "warning_temperature_time_minutes": "warning_temp_time",
    "critical_composite_temperature_time_minutes": "critical_comp_time",
}
# The same log as smartctl's `nvme_smart_health_information_log` names it.
_SMARTCTL_NVME_KEYS = dict(
    _NVME_CLI_KEYS,
    available_spare_percentage="available_spare",
    available_spare_threshold_percentage="available_spare_threshold",
    percentage_used="percentage_used",
    host_read_commands="host_reads",
    host_write_commands="host_writes",
)

#: ATA SMART attribute ids: Reallocated_Sector_Ct and Current_Pending_Sector.
_ATA_REALLOCATED_SECTORS = 5
_ATA_PENDING_SECTORS = 197

#: Kelvin offset of the NVMe composite temperature.
_KELVIN_OFFSET = 273


def _as_int(value):
    """An integer health-log value, or None when the tool did not give one.

    Newer nvme-cli releases wrap some fields as ``{"value": n, ...}`` and print
    128-bit counters as decimal strings; both are accepted.
    """
    if isinstance(value, dict):
        value = value.get("value")
    if isinstance(value, bool) or value is None:
        return None
    if isinstance(value, (int, float)):
        return int(value)
    if isinstance(value, str):
        digits = value.replace(",", "").strip()
        if digits.isdigit():
            return int(digits)
    return None


def _empty_health_info(device, supported, source):
    info: dict = {field: None for field in HEALTH_INFO_FIELDS}
    # Identity is known from the device record whatever the source says.
    info["model_number"] = device.model_id or None
    info["serial_number"] = device.serial_number or None
    info.update({
        "supported": supported,
        "source": source,
        "smart_passed": None,
        "reallocated_sectors": None,
        "pending_sectors": None,
    })
    return info


def _map_nvme_log(info, log, keys):
    for field, key in keys.items():
        info[field] = _as_int(log.get(key))
    kelvin = _as_int(log.get("temperature"))
    if kelvin is not None:
        info["temperature_celsius"] = kelvin - _KELVIN_OFFSET


def _map_smartctl(info, data):
    info["model_number"] = data.get("model_name") or info["model_number"]
    info["serial_number"] = data.get("serial_number") or info["serial_number"]
    info["firmware_revision"] = data.get("firmware_version") or None

    nvme_log = data.get("nvme_smart_health_information_log")
    if isinstance(nvme_log, dict):
        # An NVMe device read through smartctl: its verdict is
        # critical_warning, as for every other NVMe source, so smart_passed
        # stays None.
        _map_nvme_log(info, nvme_log, _SMARTCTL_NVME_KEYS)
        return

    passed = (data.get("smart_status") or {}).get("passed")
    info["smart_passed"] = passed if isinstance(passed, bool) else None
    info["temperature_celsius"] = _as_int((data.get("temperature") or {}).get("current"))
    info["power_on_hours"] = _as_int((data.get("power_on_time") or {}).get("hours"))
    info["power_cycles"] = _as_int(data.get("power_cycle_count"))
    for attr in (data.get("ata_smart_attributes") or {}).get("table") or []:
        raw = _as_int((attr.get("raw") or {}).get("value"))
        if attr.get("id") == _ATA_REALLOCATED_SECTORS:
            info["reallocated_sectors"] = raw
        elif attr.get("id") == _ATA_PENDING_SECTORS:
            info["pending_sectors"] = raw


def map_host_smart(device, result):
    """Map the storage node agent's ``device_smart`` result onto the SPDK
    health-info shape (see ``HEALTH_INFO_FIELDS``)."""
    if not result or not result.get("supported"):
        return _empty_health_info(device, False, "")
    source = result.get("source") or ""
    data = result.get("data") or {}
    info = _empty_health_info(device, True, source)
    if source == HEALTH_SOURCE_NVME_CLI:
        _map_nvme_log(info, data, _NVME_CLI_KEYS)
    elif source == HEALTH_SOURCE_SMARTCTL:
        _map_smartctl(info, data)
    else:
        raise ValueError(f"unknown health-log source {source!r} from storage node")
    return info


def get_device_health_info(device_id) -> dict:
    """The device's health log, in one shape for every attachment type.

    SPDK-attached NVMe devices are read with
    ``bdev_nvme_get_controller_health_info``. AIO (lblk) devices are invisible
    to that RPC, so the storage node agent reads them from the host instead
    (nvme-cli for kernel NVMe namespaces, smartctl otherwise). A device that
    has no health log at all is ``supported: False`` -- a property of the
    device, not an error. An unreachable node or agent raises.

    Raises KeyError for an unknown device or node.
    """
    db_controller = DBController()
    device = db_controller.get_storage_device_by_id(device_id)
    snode = db_controller.get_storage_node_by_id(device.node_id)

    if device.bdev_type == "aio":
        path = device.device_path or device.by_id_path
        if not path:
            return _empty_health_info(device, False, "")
        result, error = snode.client(timeout=30, retry=1).device_smart(path)
        if error:
            raise ValueError(f"storage node failed to read the health log of {path}: {error}")
        return map_host_smart(device, result)

    rpc_client = snode.rpc_client()
    ret = rpc_client.bdev_nvme_get_controller_health_info(device.nvme_controller)
    if not isinstance(ret, dict):
        raise ValueError(
            f"no health info for controller {device.nvme_controller}: {ret!r}")
    info = _empty_health_info(device, True, HEALTH_SOURCE_SPDK)
    info.update(ret)
    return info


def set_device_health_assessment(node_id, device_id, assessment: dict):
    """Store an externally computed health assessment on the device, verbatim.

    Devices live inside their node's record, so the write goes through
    ``atomic_update`` on the node (``_atomic_device_set``) and touches only
    this device's ``health_assessment``: an assessment arriving every few
    minutes must never clobber a concurrent status change.

    Raises KeyError when the node or the device on it does not exist.
    """
    db_controller = DBController()
    found = []

    def _apply(dev):
        # Replayed on write conflict: record the find, mutate, nothing else.
        found.append(True)
        dev.health_assessment = dict(assessment)
        return True

    fresh = _atomic_device_set(db_controller, node_id, device_id, _apply)
    if fresh is None or not found:
        raise KeyError(f"device {device_id} not found on node {node_id}")
    return fresh


# ---------------------------------------------------------------------------
# Online growth of lblk devices (LUNs grown on their storage array).
#
# The base bdev of an lblk device is an SPDK AIO bdev over a kernel block
# device, and alceml sits directly on it. alceml can swap its backing bdev
# for a larger one without losing state: resize_begin holds new I/O, drains
# pending I/O and closes the backing bdev; resize_end reopens it and takes
# the size of the whole block device (alceml has no size limit of its own),
# so the pages beyond the old end become allocatable. Layers above alceml see
# a fixed virtual size and need no change.
#
# Growth is uniform only. The cluster-map weight of a device is derived from
# NVMeDevice.placement_size, the size the device had when it was placed, and
# never changes. Weights only matter relative to each other, so the cluster
# can grow without any data movement exactly when every data device grows by
# the same factor. grow_cluster_devices therefore rescans every data device,
# takes the SMALLEST growth factor across all of them, and grows every device
# by exactly that factor: with three LUNs grown by 1.5 and three by 2.0,
# every device grows by 1.5. A device whose block device did not grow keeps
# the factor at 1.0, and nothing grows. The rest of a larger LUN stays unused:
# placement fills every device in proportion to its weight, so it is never
# reached, and the capacity statistics leave it out (NVMeDevice.backend_size).
#
# A block device smaller than its storage device is never accepted: the
# rescan records it, logs an error event, raises the device_shrunk alert, and
# nothing grows until the LUN is restored and rescanned.
#
# A device that enters the cluster later gets a weight on the same scale as
# the grown devices (storage_node_ops.scaled_placement_size), so a growth
# followed by an expansion does not overfill the new device.
# ---------------------------------------------------------------------------

#: Timeout for alceml_bdev_backend_resize_begin, which answers only after
#: the pending I/O of the device has drained.
RESIZE_RPC_TIMEOUT_SEC = 120
#: Attempts to reopen the backing bdev before the device is given up.
RESIZE_END_ATTEMPTS = 3
#: A cluster-wide growth factor below this counts as no growth.
GROWTH_MIN_FACTOR = 1.001
#: Grown device sizes are rounded down to this alignment.
GROWTH_SIZE_ALIGN = 1024 * 1024


def cluster_growth_uniformity(cluster_id):
    """Whether all data devices of a cluster have grown by the same factor
    relative to their placement size. Returns ``(uniform, min_ratio,
    max_ratio)``; journal, new, and failed devices are ignored."""
    return storage_node_ops.cluster_growth_ratios(DBController(), cluster_id)


def _growth_devices(db_controller, cluster_id):
    """``(node, device)`` for every data device of the cluster that counts
    for the growth factor: the same set as the cluster-map weights."""
    pairs = []
    for node in db_controller.get_storage_nodes_by_cluster_id(cluster_id):
        if node.is_secondary_node:
            continue
        for dev in node.nvme_devices:
            if dev.status in (NVMeDevice.STATUS_JM, NVMeDevice.STATUS_NEW,
                              NVMeDevice.STATUS_FAILED, NVMeDevice.STATUS_FAILED_AND_MIGRATED):
                continue
            if dev.cluster_device_order < 0:
                continue
            pairs.append((node, dev))
    return pairs


def _resizable_errors(db_controller, cluster, pairs) -> dict:
    """``{device_id: reason}`` for every device of ``pairs`` that cannot be
    grown online right now (_check_resizable on its serving node)."""
    errors = {}
    for node, dev in pairs:
        try:
            host = _growth_host(db_controller, node, dev)[0]
            _check_resizable(cluster, dev, node, host)
        except (ValueError, KeyError) as e:
            errors[dev.get_id()] = str(e)
    return errors


def _growth_host(db_controller, snode, dev):
    """``(node, base_bdev, path)`` where the alceml of ``dev`` runs now: the
    owner ``snode``, or for a multi-attach device whose LUN another node took
    over (lun_takeover), that serving node, with the base bdev and block
    device path the takeover recorded for it."""
    if not multi_attach.served_elsewhere(dev, snode.get_id()):
        return snode, dev.nvme_bdev, dev.by_id_path or dev.device_path
    host = db_controller.get_storage_node_by_id(dev.serving_node())
    p = (dev.node_paths or {}).get(host.get_id()) or {}
    base = p.get("bdev") or utils.aio_bdev_name_for_serial(dev.serial_number)
    return host, base, p.get("path") or dev.by_id_path or dev.device_path


def _check_resizable(cluster, dev, snode, host=None):
    """Raise ValueError when ``dev`` (owned by ``snode``) cannot be grown
    online right now. ``host`` is the node whose alceml serves it
    (_growth_host), the owner by default: a LUN served elsewhere after a
    takeover is grown on its serving node. The owner must still be online,
    so growth never runs while a node of the cluster is out."""
    host = host or snode
    if cluster.device_mode != constants.DEVICE_MODE_LBLK or dev.bdev_type != "aio":
        raise ValueError("Online resizing is only supported for Linux block devices (lblk device mode)")
    if dev.status != NVMeDevice.STATUS_ONLINE:
        raise ValueError(f"Device must be online, current status: {dev.status}")
    if snode.status != StorageNode.STATUS_ONLINE:
        raise ValueError(f"Storage node must be online, current status: {snode.status}")
    if dev.is_partition:
        raise ValueError("Partitions cannot be resized online")
    if dev.testing_bdev or dev.hang_bdev:
        raise ValueError("Device runs with a testing or hang bdev under alceml, remove it first")
    if not dev.alceml_bdev or not dev.nvme_bdev:
        raise ValueError("Device has no alceml or AIO bdev recorded")
    if host.get_id() != snode.get_id() and host.status != StorageNode.STATUS_ONLINE:
        raise ValueError(f"The device's LUN is served by node {host.get_id()} after a takeover; "
                         f"that node must be online, current status: {host.status}")
    if multi_attach.served_elsewhere(dev, host.get_id()):
        raise ValueError(f"The device's LUN is served by node {dev.serving_node()}, not by "
                         f"{host.get_id()}")
    if tasks_controller.get_active_dev_restart_task(snode.cluster_id, dev.get_id()):
        raise ValueError("A restart task is active for the device")


def _rescan_size(snode, dev, path=None):
    """Make the storage node's host re-read the size of the device's block
    device (SCSI or NVMe rescan) and return it in bytes."""
    path = path or dev.by_id_path or dev.device_path
    if not path:
        raise ValueError("No block device path known for the device")
    result, err = snode.client(timeout=60, retry=1).rescan_block_device(path)
    if err or not result:
        raise ValueError(f"Rescan of {path} failed: {err}")
    return int(result["size"])


def _reopen_after_resize(rpc_client, dev):
    """Leave alceml's resize state with the backing bdev reopened. Returns
    True on success. On persistent failure alceml is told to fail its I/O,
    which hands the device to the regular failure handling."""
    for attempt in range(1, RESIZE_END_ATTEMPTS + 1):
        try:
            rpc_client.alceml_bdev_backend_resize_end(
                dev.alceml_bdev, b_fail=False, cntr_path="",
                request_timeout=RESIZE_RPC_TIMEOUT_SEC)
            return True
        except RPCException as e:
            logger.error(f"alceml resize_end for {dev.alceml_bdev}, attempt {attempt}: {e}")
            time.sleep(1)
    try:
        rpc_client.alceml_bdev_backend_resize_end(
            dev.alceml_bdev, b_fail=True, cntr_path="",
            request_timeout=RESIZE_RPC_TIMEOUT_SEC)
    except RPCException as e:
        logger.error(f"alceml resize_end(b_fail) for {dev.alceml_bdev}: {e}")
    return False


def _resize_failed(device_id, dev, msg, set_unavailable):
    if set_unavailable:
        device_set_unavailable(device_id, cause=CAUSE_LOCAL_FAILURE)
        msg += "; the backing bdev could not be reopened, the device was set unavailable"
    else:
        msg += "; the device is unchanged"
    device_events.device_resize_failed(dev, f"Device growth failed: {msg}")
    return ValueError(msg)


def _reopen_alceml(snode, dev, base_bdev=None):
    """Let alceml reopen its AIO bdev at the size the block device has now:
    resize_begin -> bdev_aio_rescan (bdev_uring_rescan for a uring device)
    -> resize_end, on ``snode`` (the node serving the device) with its base
    bdev ``base_bdev`` (default: the owner's). Raises ValueError."""
    device_id = dev.get_id()
    base_bdev = base_bdev or dev.nvme_bdev
    rpc_client = snode.rpc_client()
    io_engine = utils.lblk_io_engine_of_device(snode, dev)
    try:
        rpc_client.alceml_bdev_backend_resize_begin(
            dev.alceml_bdev, request_timeout=RESIZE_RPC_TIMEOUT_SEC)
    except RPCException as e:
        # A timeout may leave alceml in its resize state anyway: reopen.
        reopened = _reopen_after_resize(rpc_client, dev)
        raise _resize_failed(device_id, dev, f"alceml resize_begin failed: {e}", not reopened) from e

    rescan_error = None
    try:
        utils.rescan_lblk_bdev(rpc_client, base_bdev, io_engine)
    except RPCException as e:
        rescan_error = e

    if not _reopen_after_resize(rpc_client, dev):
        raise _resize_failed(device_id, dev, "alceml resize_end failed", True)
    if rescan_error is not None:
        raise _resize_failed(device_id, dev, f"{io_engine} rescan failed: {rescan_error}", False)


def _growth_result(grown, factor, devices, errors, reason, shrunk=()):
    return {"grown": grown, "factor": round(factor, 6), "devices": devices,
            "errors": errors, "reason": reason, "shrunk": list(shrunk)}


def _device_report(dev, old_size):
    return {"device_id": dev.get_id(), "old_size": old_size, "new_size": dev.size,
            "backend_size": dev.backend_size, "unused_size": dev.unused_size(),
            "placement_size": dev.weight_size()}


def grow_cluster_devices(cluster_id, lun_factor=None, lun_size=None):
    """Grow every data device of an lblk cluster by the same factor (see
    _grow_cluster_devices).

    ``lun_factor`` (multi-attach cluster with a registered array only): grow
    every LUN the array plugin created by this factor at the array first and
    wait until every node it is presented to sees the new size
    (array_controller.grow_luns). If any LUN fails, nothing is grown on the
    cluster; the uniform growth below would refuse anyway, since growth takes
    the smallest factor of all block devices. The result then also carries
    ``luns``.

    ``lun_size`` instead of ``lun_factor``: grow every LUN to that many bytes
    (a LUN already that large is left alone, so a failed growth is simply
    repeated) and make it the LUN size of nodes added later."""
    if lun_factor is None and lun_size is None:
        return _grow_cluster_devices(cluster_id)
    from simplyblock_core.controllers import array_controller
    # Check before the array is touched: a refusal after the LUNs grew would
    # leave them grown and the cluster not, and a re-run with the factor
    # would grow them again.
    db_controller = DBController()
    cluster = db_controller.get_cluster_by_id(cluster_id)
    if cluster.device_mode == constants.DEVICE_MODE_LBLK:
        errors = _resizable_errors(db_controller, cluster, _growth_devices(db_controller, cluster_id))
        if errors:
            result = _growth_result(False, 1.0, [], errors,
                                    "Not every data device can be grown; no LUN was grown at "
                                    "the array")
            result["luns"] = {}
            return result
    lun_report = array_controller.grow_luns(cluster_id, lun_factor, size=lun_size)
    if lun_report["errors"]:
        result = _growth_result(False, 1.0, [], dict(lun_report["errors"]),
                                "Not every LUN could be grown at the array; nothing was grown "
                                "on the cluster")
    else:
        result = _grow_cluster_devices(cluster_id)
    result["luns"] = lun_report["luns"]
    return result


def _grow_cluster_devices(cluster_id):
    """Grow every data device of an lblk cluster by the same factor: the
    smallest growth of any of their block devices (see the section comment).

    Every data device must be online and growable; otherwise nothing grows.
    All block devices are rescanned first and their sizes recorded. If one
    of them is smaller than its device, the shrink is reported (event and
    device_shrunk alert) and nothing grows. Otherwise every alceml reopens
    its grown block device, and only when all of them succeeded is every
    device size set to ``size * factor``; a failure in between leaves all
    recorded sizes unchanged, so the cluster stays uniform and a re-run
    finishes the job. Repeated runs without new growth change nothing.

    Returns ``{"grown": bool, "factor": float, "devices": [...],
    "errors": {device_id: message}, "reason": str, "shrunk": [device_id]}``;
    every device entry has
    ``device_id``, ``old_size``, ``new_size``, ``backend_size``,
    ``unused_size`` and ``placement_size``."""
    db_controller = DBController()
    cluster = db_controller.get_cluster_by_id(cluster_id)
    if cluster.device_mode != constants.DEVICE_MODE_LBLK:
        raise ValueError("Online resizing is only supported for Linux block devices (lblk device mode)")
    pairs = _growth_devices(db_controller, cluster_id)
    if not pairs:
        return _growth_result(False, 1.0, [], {}, "The cluster has no data devices")

    errors = _resizable_errors(db_controller, cluster, pairs)
    if errors:
        return _growth_result(False, 1.0, [], errors,
                              "Not every data device can be grown; growth is uniform across all "
                              "data devices, so nothing was grown")

    hosts = {dev.get_id(): _growth_host(db_controller, node, dev) for node, dev in pairs}
    backend = {}
    for node, dev in pairs:
        host, _, path = hosts[dev.get_id()]
        try:
            backend[dev.get_id()] = _rescan_size(host, dev, path)
        except ValueError as e:
            errors[dev.get_id()] = str(e)
    if errors:
        return _growth_result(False, 1.0, [], errors,
                              "Not every block device could be rescanned; nothing was grown")

    for node, dev in pairs:
        size = backend[dev.get_id()]
        if dev.backend_size != size:
            _atomic_device_set(db_controller, node.get_id(), dev.get_id(),
                               lambda d, s=size: setattr(d, "backend_size", s))
            dev.backend_size = size
    shrunk = [(node, dev) for node, dev in pairs if dev.is_shrunk()]
    if shrunk:
        for _, dev in shrunk:
            device_events.device_shrink_detected(dev, dev.backend_size)
            errors[dev.get_id()] = (
                f"The block device shrank to {dev.backend_size} bytes, below the device size of "
                f"{dev.size} bytes. Shrinking is not supported: restore the LUN to at least the "
                f"device size")
        return _growth_result(False, 1.0, [], errors,
                              "A block device is smaller than its device; nothing was grown",
                              shrunk=[dev.get_id() for _, dev in shrunk])

    factor = min(backend[dev.get_id()] / dev.size for _, dev in pairs)
    if factor < GROWTH_MIN_FACTOR:
        return _growth_result(False, 1.0, [_device_report(dev, dev.size) for _, dev in pairs], {},
                              "Not every block device has grown; growth is uniform across all data "
                              "devices, so nothing was grown")

    targets = {}
    for _, dev in pairs:
        target = int(dev.size * factor) // GROWTH_SIZE_ALIGN * GROWTH_SIZE_ALIGN
        targets[dev.get_id()] = min(max(target, dev.size), backend[dev.get_id()])

    logger.info(f"Growing {len(pairs)} data devices of cluster {cluster_id} by factor {factor:.4f}")
    for node, dev in pairs:
        host, base, _ = hosts[dev.get_id()]
        try:
            _reopen_alceml(host, dev, base)
        except ValueError as e:
            errors[dev.get_id()] = str(e)
            return _growth_result(False, factor, [], errors,
                                  "A device failed to grow; all device sizes are unchanged, run "
                                  "grow-devices again once the device is back")

    reports = []
    for node, dev in pairs:
        old_size = dev.size
        new_size = targets[dev.get_id()]

        def _apply(d, n=new_size):
            if d.placement_size <= 0:
                d.placement_size = d.size
            d.size = n
        _atomic_device_set(db_controller, node.get_id(), dev.get_id(), _apply)
        fresh = db_controller.get_storage_device_by_id(dev.get_id())
        device_events.device_resized(fresh, old_size, new_size)
        reports.append(_device_report(fresh, old_size))
    return _growth_result(True, factor, reports, {}, "")
