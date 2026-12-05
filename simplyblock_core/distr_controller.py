import datetime
import logging
import re
import threading

from simplyblock_core import multi_attach, utils
from simplyblock_core.db_controller import DBController
from simplyblock_core.models.nvme_device import NVMeDevice, RemoteDevice
from simplyblock_core.models.storage_node import StorageNode
from simplyblock_core.rpc_client import RPCException

logger = logging.getLogger()


class DistribHomeSiteError(LookupError):
    """A sync-replication cluster map was asked for without the home site of
    its distrib. Such a map cannot be built: without the replica flags every
    node would land in the primary zone of the distrib."""


def lvs_owners_on_node(node: StorageNode, nodes) -> list[StorageNode]:
    """The owner (primary) nodes whose LVS has an instance on ``node``.

    That is ``node`` itself when it owns an LVS, the owners it hosts as
    secondary / tertiary (its back-references), and on a sync-replication
    cluster the owners whose remote triplet contains it. Owners are looked up
    in ``nodes`` by id; a reference to a node missing there is skipped with a
    warning, removed owners are skipped. Deduplicated, in that order.
    """
    by_id = {n.get_id(): n for n in nodes}
    node_id = node.get_id()
    owner_ids = []
    if node.lvstore_stack:
        owner_ids.append(node_id)
    for backref in (node.lvstore_stack_secondary, node.lvstore_stack_tertiary):
        if not backref:
            continue
        if backref not in by_id:
            logger.warning("Node %s references unknown primary %r; skipping it",
                           node_id, backref)
            continue
        owner_ids.append(backref)
    for owner in nodes:
        if node_id in (owner.remote_primary_node_id, owner.remote_secondary_node_id,
                       owner.remote_tertiary_node_id):
            owner_ids.append(owner.get_id())
    owners = []
    for owner_id in dict.fromkeys(owner_ids):
        owner = by_id.get(owner_id)
        if owner is not None and owner.status != StorageNode.STATUS_REMOVED:
            owners.append(owner)
    return owners


def distribs_on_node(node: StorageNode, nodes) -> list[tuple[str, str]]:
    """``(distrib name, home site)`` of every distrib instance on ``node``.

    The home site of a distrib is the site of the owner of its LVS (see
    lvs_owners_on_node); names are deduplicated.
    """
    result: dict[str, str] = {}
    for owner in lvs_owners_on_node(node, nodes):
        for bdev in owner.lvstore_stack or []:
            if bdev.get("type") == "bdev_distr":
                result.setdefault(bdev["name"], owner.site)
    return list(result.items())


#: Control-plane node statuses the data plane has no vocabulary for. They must
#: be canonicalised to UNREACHABLE before being sent to it or compared against
#: what it reports.
#:
#: This matters more than a cosmetic mismatch: SPDK's decoder rejects the WHOLE
#: status-event batch when it meets a status string it does not know, and does
#: so silently from our side -- the RPC returns success while SPDK logs
#: `!lctx||spdk_json_decode_object(&lctx->d)` and drops the event. When
#: node-removal grew MIGRATING_LVOLS and REMOVED_FAILED this list still named
#: only IN_REMOVAL and PENDING_REMOVAL, so every node-status event for a node
#: being removed was discarded for the entire removal: 106 of 194 events
#: rejected on one node between 17:20 and 17:34 (cluster a6e7569d, 2026-09-15),
#: starting with the very first `'status': 'migrating_lvols'`.
#:
#: Derived from DEPARTING_STATUSES so the next removal status cannot miss it.
#: REMOVED is excluded deliberately -- the data plane knows that one and the
#: control plane has always passed it through unchanged.
_DATA_PLANE_UNKNOWN_NODE_STATUSES = (
    StorageNode.STATUS_SCHEDULABLE,
) + tuple(st for st in StorageNode.DEPARTING_STATUSES
          if st != StorageNode.STATUS_REMOVED)


def data_plane_node_status(node_status):
    """The status string to hand the data plane for a control-plane status.

    One owner for the translation, so a caller cannot send a status the data
    plane will silently drop by forgetting to canonicalise it first.
    """
    if node_status in _DATA_PLANE_UNKNOWN_NODE_STATUSES:
        return StorageNode.STATUS_UNREACHABLE
    return node_status


def _remote_device_from_device(device, status, remote_bdev=None):
    remote_device = RemoteDevice()
    remote_device.uuid = device.uuid
    remote_device.alceml_name = device.alceml_name
    remote_device.node_id = device.node_id
    remote_device.size = device.size
    remote_device.status = status
    remote_device.nvmf_multipath = device.nvmf_multipath
    remote_device.remote_bdev = remote_bdev or f"remote_{device.alceml_bdev}n1"
    return remote_device


def _remote_bdev_present(node, device) -> bool:
    """Whether ``node``'s SPDK holds the remote bdev of ``device`` now.

    One bounded, name-filtered probe (a registry lookup, never a bdev dump),
    asked only on the path that would otherwise downgrade the device for the
    node. Unknown (RPC error, timeout) reads as absent: the downgrade is the
    conservative answer when the data path cannot be asked.
    """
    if not device.alceml_bdev:
        return False
    try:
        return bool(node.rpc_client(timeout=1, retry=0).bdev_get(f"remote_{device.alceml_bdev}n1"))
    except Exception as e:
        logger.debug("Remote bdev probe of %s on %s failed: %s", device.get_id(), node.get_id(), e)
        return False


def _persist_target_device_event(device, status, target_node):
    # Atomic CAS on the node row, NOT read + full-object write_to_db: this
    # runs once per cluster node per device event, so a 16-node restart wave
    # has many concurrent read-modify-write cycles against the same node
    # records. The full-object write silently reverted a node's freshly
    # committed in_restart -> online status flip to in_restart, which blinded
    # every guard downstream (2026-07-29 double restart). The mutator only
    # touches the device entries; a concurrent status/field update on the
    # same node survives.
    db_controller = DBController()

    def _mutate(node):
        if node.get_id() == device.node_id:
            for dev in node.nvme_devices:
                if dev.get_id() == device.get_id():
                    dev.status = status
                    break
        else:
            new_remote_devices = []
            found = False
            for rem_dev in node.remote_devices:
                if rem_dev.get_id() == device.get_id():
                    rem_dev.status = status
                    if not rem_dev.remote_bdev and status == NVMeDevice.STATUS_ONLINE:
                        rem_dev.remote_bdev = f"remote_{device.alceml_bdev}n1"
                    found = True
                new_remote_devices.append(rem_dev)
            if not found and status == NVMeDevice.STATUS_ONLINE:
                new_remote_devices.append(_remote_device_from_device(device, status))
            node.remote_devices = new_remote_devices
        return True

    node = db_controller.get_storage_node_by_id(target_node.get_id())
    db_controller.atomic_update(node, _mutate)


#: Nodes that can actually receive a status event. A departing node's SPDK is
#: stopped and its mgmt hostname no longer resolves, so an event addressed to
#: it cannot land; DOWN is included because only its client-facing LVS port is
#: fenced -- SPDK and its RPC channel are alive.
_EVENT_RECIPIENT_STATUSES = (
    StorageNode.STATUS_ONLINE,
    StorageNode.STATUS_SUSPENDED,
    StorageNode.STATUS_DOWN,
)


def send_node_status_event(node, node_status, target_node=None):
    db_controller = DBController()
    node_id = node.get_id()
    node_status = data_plane_node_status(node_status)
    logger.info(f"Sending event updates, node: {node_id}, status: {node_status}")
    node_status_event = {
        "timestamp": datetime.datetime.now().isoformat("T", "seconds") + 'Z',
        "event_type": "node_status",
        "UUID_node": node_id,
        "status": node_status}
    events = {"events": [node_status_event]}
    logger.debug(node_status_event)
    skipped_nodes = []
    connect_threads = []
    if target_node:
        snodes = [target_node]
    else:
        snodes = db_controller.get_storage_nodes_by_cluster_id(node.cluster_id)
        for node in snodes:
            if node.status == StorageNode.STATUS_SCHEDULABLE:
                skipped_nodes.append(node)

    for node in snodes:
        if node.status not in _EVENT_RECIPIENT_STATUSES:
            continue
        node_found_same_host = False
        for n in skipped_nodes:
            if node.mgmt_ip == n.mgmt_ip:
                node_found_same_host = True
                break
        if node_found_same_host:
            continue
        logger.info(f"Sending to: {node.get_id()}")
        t = threading.Thread(
            target=_send_event_to_node,
            args=(node, events,))
        connect_threads.append(t)
        t.start()

    for t in connect_threads:
        t.join()


def send_dev_status_event(device, status, target_node=None):
    if status == NVMeDevice.STATUS_NEW:
        return
    db_controller = DBController()
    storage_ID = device.cluster_device_order
    skipped_nodes = []
    connect_threads = []
    if target_node:
        snodes = [db_controller.get_storage_node_by_id(target_node.get_id())]
    else:
        snodes = db_controller.get_storage_nodes_by_cluster_id(device.cluster_id)
        for node in snodes:
            if node.status == StorageNode.STATUS_SCHEDULABLE:
                skipped_nodes.append(node)

    results = []
    for node in snodes:
        # Same positive condition as send_node_status_event above, not an
        # exclusion list. Written as [OFFLINE, REMOVED] this skipped no
        # in-flight removal status, so every device event was also fanned out
        # to a node whose SPDK the removal had already stopped. That send can
        # only fail, and the caller's gate is `all(results)` -- so the failure
        # is not merely wasted, it is indistinguishable from a real peer that
        # refused the event.
        #
        # tasks_runner_port_allow uses that gate as its positive confirmation
        # before touching hublvols, leadership or the port. A node recovering
        # while another was being removed therefore parked forever on
        # "Local device status for <dev> not applied by all distribs, retry
        # task" -- the unreachable "peer" being the node on its way out
        # (cluster a6e7569d, 2026-09-15).
        if node.status not in _EVENT_RECIPIENT_STATUSES:
            logger.info(f"skipping node: {node.get_id()} with status: {node.status}")
            continue
        node_found_same_host = False
        for n in skipped_nodes:
            if node.mgmt_ip == n.mgmt_ip:
                node_found_same_host = True
                break
        if node_found_same_host:
            continue
        dev_status = status

        if status == NVMeDevice.STATUS_ONLINE and node.get_id() != device.node_id:
            dev_node = db_controller.get_storage_node_by_id(device.node_id)
            rem_dev = None
            for dev2 in node.remote_devices:
                if dev2.get_id() == device.get_id() :
                    rem_dev = dev2
                    break

            if not rem_dev or rem_dev.status != NVMeDevice.STATUS_ONLINE:
                # Don't downgrade to unavailable if the device's node is just
                # temporarily down — the device is still running and may be
                # reachable via other paths.
                if dev_node and dev_node.status == StorageNode.STATUS_DOWN:
                    logger.info(f"Device not connected to node but device node is down (transient), keeping online status, dev: {device.get_id()}, node: {node.get_id()}")
                elif _remote_bdev_present(node, device):
                    # The record is stale, the connection is not: SPDK on the
                    # recipient holds the remote bdev (outage 18, 2026-11-27:
                    # vm204's record had just been rebuilt without vm202's
                    # devices although its controllers to them were up, and
                    # `unavailable` here took the last readable column of a
                    # 1+1 stripe away). Send what the data path has; the
                    # persist below puts the record back.
                    logger.warning(
                        f"Device is not recorded as connected to node but SPDK holds its "
                        f"bdev, sending online, dev: {device.get_id()}, node: {node.get_id()}")
                else:
                    dev_status = NVMeDevice.STATUS_UNAVAILABLE
                    logger.warning(f"Device is not connected to node, dev: {device.get_id()}, node: {node.get_id()}")

        events = {"events": [{
            "timestamp": datetime.datetime.now().isoformat("T", "seconds") + 'Z',
            "event_type": "device_status",
            "storage_ID": storage_ID,
            "status": dev_status}]}
        logger.debug(f"Sending event updates, device: {storage_ID}, status: {dev_status}, node: {node.get_id()}")
        if target_node:
            sent = _send_event_to_node(node, events)
            results.append(sent)
            if sent:
                _persist_target_device_event(device, dev_status, node)
        else:
            result = {"sent": False, "node": node, "status": dev_status}
            t = threading.Thread(
                target=_send_event_to_node,
                args=(node, events, result))
            connect_threads.append((t, result))
            t.start()

    for t, result in connect_threads:
        t.join()
        results.append(result["sent"])
        if result["sent"]:
            _persist_target_device_event(device, result["status"], result["node"])

    return all(results) if results else False


def send_dev_statuses_to_node(node, statuses) -> bool:
    """Deliver the ``(device, status)`` pairs of ``statuses`` to ``node`` in ONE
    ``distr_status_events_update`` - posted to every distrib of that SPDK
    process, so to every LVS instance it hosts - and record them in the node's
    view of the devices. Unlike send_dev_status_event this is strict: the
    answer is whether the node acknowledged (an RPC error or a false answer
    is False), for a caller that must know every distrib applied it."""
    statuses = list(statuses)
    if not statuses:
        return True
    now = datetime.datetime.now().isoformat("T", "seconds") + 'Z'
    events = {"events": [{"timestamp": now, "event_type": "device_status",
                          "storage_ID": dev.cluster_device_order, "status": status}
                         for dev, status in statuses]}
    try:
        acked = node.rpc_client(timeout=10, retry=1).distr_status_events_update(events)
    except Exception as e:
        logger.warning("Device statuses for %d device(s) not delivered to %s: %s",
                       len(statuses), node.get_id(), e)
        return False
    if not acked:
        logger.warning("Device statuses for %d device(s) refused by %s", len(statuses), node.get_id())
        return False
    for dev, status in statuses:
        _persist_target_device_event(dev, status, node)
    return True


def disconnect_device(device, detach_controllers=True):
    """Drop the peers' remote controllers for ``device``.

    ``detach_controllers=False`` leaves them attached deliberately. Only an
    operator-initiated removal (``CAUSE_ADMIN_REMOVE``) should detach, for two
    reasons:

    * bdev_nvme_detach_controller cancels SPDK's auto-reconnect poller, so a
      device that is only transiently unreachable can no longer come back on
      its own. And since device self-repair now re-attaches after a non-admin
      removal, detach-then-attach is exactly the sequence that has produced
      duplicate IO qpair IDs on the target.
    * it frequently does not even achieve the removal. 2026-09-05: the detach
      of remote_alceml_794a1db1 left "NVMe path ... still exists after delete"
      because distrib never released all 15 of its io_channels, and the
      controller then sat in the deleting state logging "Submitting Keep Alive
      failed" every few seconds from 21:56:02 to 22:08:47 -- 13 minutes of a
      wedged controller and error spam, having removed nothing.

    Graceful shutdown keeps its own detach loop
    (storage_node_ops._detach_remote_controllers_from_peers): there the node
    really is going away, and cancelling the peers' reconnect pollers so they
    cannot reattach to a dying node is the whole point.
    """
    if not detach_controllers:
        logger.info(
            "Device %s removal is not operator-initiated: leaving peers' "
            "remote controllers attached so SPDK can reconnect and the "
            "device can be repaired without a fresh attach",
            device.get_id())
        return

    db_controller = DBController()
    snodes = db_controller.get_storage_nodes_by_cluster_id(device.cluster_id)
    for node in snodes:
        if node.status != node.STATUS_ONLINE:
            continue
        new_remote_devices = []
        rpc_client = node.rpc_client(timeout=5, retry=2)
        for rem_dev in node.remote_devices:
            if rem_dev.get_id() == device.get_id():
                ctrl_name = rem_dev.remote_bdev[:-2]
                rpc_client.bdev_nvme_detach_controller(ctrl_name)
            else:
                new_remote_devices.append(rem_dev)
        node.remote_devices = new_remote_devices
        node.write_to_db(db_controller.kv_store)


def get_distr_cluster_map(snodes, target_node, distr_name="", home_site=None):
    """Build the cluster map of ``distr_name`` on ``target_node``.

    On a sync-replication cluster the map belongs to ONE distrib, whose LVS
    has its home on ``home_site``: nodes of the other site form its replica
    zone ("replica": true on the node and on its map_prob bucket).

    Raises:
        DistribHomeSiteError: sync-replication cluster and no ``home_site``.
    """
    map_cluster = {}
    map_prob = {}
    local_node_index = 0
    db_controller = DBController()
    cluster = db_controller.get_cluster_by_id(target_node.cluster_id)
    sync = cluster.sync_replication
    if sync and home_site is None:
        raise DistribHomeSiteError(
            f"cluster map of distrib {distr_name!r} on node {target_node.get_id()}: "
            f"a sync-replication map needs the home site of its LVS")
    # Sync only: the target's position among the EMITTED map_cluster entries,
    # the index ppln1 / replica_ppln1 refer to (None: the target is not in it).
    sync_target_index = None
    # Index the target's remote-device records once: the per-device linear
    # scan below made every map build O(D²) in total cluster devices — and a
    # map is built per target per push (n pushes per recovering node).
    target_remote_by_id = {rd.get_id(): rd for rd in target_node.remote_devices}
    for index, snode in enumerate(snodes):
        if snode.is_secondary_node:  # pass
            continue
        dev_map = {}
        dev_w_map = {}
        node_w = 0
        for i, dev in enumerate(snode.nvme_devices):
            if dev.status in [NVMeDevice.STATUS_JM, NVMeDevice.STATUS_NEW]:
                continue
            dev_w_gib = utils.convert_size(dev.weight_size(), 'GiB') or 1
            name = None
            dev_status = dev.status
            own = snode.get_id() == target_node.get_id()
            if own:
                local_node_index = index
            if own and not multi_attach.is_multi_attach(dev):
                name = dev.alceml_bdev
            else:
                # A peer's device, or an own multi-attach device: the owner's
                # distribs reach it through its loopback controller too, so a
                # takeover path covers them as well.
                dev2 = target_remote_by_id.get(dev.get_id())
                if dev2 is not None:
                    name = dev2.remote_bdev
                    dev_status = dev.status
            if not name:
                name = f"remote_{dev.alceml_bdev}n1"
                if dev_status == NVMeDevice.STATUS_ONLINE:
                    dev_status = NVMeDevice.STATUS_UNAVAILABLE
            logger.debug(f"Device: {dev.get_id()}, status: {dev_status}, bdev_name: {name}")
            dev_map[dev.cluster_device_order] = {
                "UUID": dev.get_id(),
                "bdev_name": name,
                "status": dev_status,
            }
            if (dev.physical_label>0):
                dev_map[dev.cluster_device_order].update({"physical_label": dev.physical_label})

            if dev.status in [NVMeDevice.STATUS_FAILED, NVMeDevice.STATUS_FAILED_AND_MIGRATED]:
                dev_w_map[dev.cluster_device_order] = {"weight": dev_w_gib, "id": -1}
            else:
                dev_w_map[dev.cluster_device_order] = {"weight": dev_w_gib, "id": dev.cluster_device_order}
            # Keep the failed device's weight in the node total so the parent (node) weight
            # stays constant across full-map regens. id=-1 already marks the slot dead to the
            # data plane; dropping its weight here would shrink the node's share of the
            # placement tree and trigger a full-cluster rebalance on the next distr_send_cluster_map.
            node_w += dev_w_gib

        node_status = data_plane_node_status(snode.status)
        map_cluster[snode.get_id()] = {
            "status": node_status,
            "devices": dev_map}
        # Failure-domain anti-affinity: hand the per-node failure-domain id to
        # the data plane (32-bit int, default -1; a value >= 0 activates the
        # feature) so it spreads chunks across distinct domains. Set at node
        # level in map_cluster, alongside "status" and "devices".
        if cluster.enable_failure_domain and snode.failure_domain >= 0:
            map_cluster[snode.get_id()]["failure_domain"] = snode.failure_domain
        map_prob[snode.get_id()] = {
            "weight": node_w,
            "items": [d for k, d in dev_w_map.items()]}
        if sync:
            if snode.get_id() == target_node.get_id():
                sync_target_index = len(map_cluster) - 1
            # The zone flag of a node and of its bucket must agree, or the
            # data plane rejects the whole map; the primary zone omits it.
            if snode.site != home_site:
                map_cluster[snode.get_id()]["replica"] = True
                map_prob[snode.get_id()]["replica"] = True
    cl_map = {
        "name": distr_name,
        "UUID_node_target": target_node.get_id(),
        "timestamp": datetime.datetime.now().isoformat("T", "seconds")+'Z',
        "map_cluster": map_cluster,
        "map_prob": [d for k, d in map_prob.items()]
    }
    if sync:
        # One preferred column-0 node per zone: the target is a valid
        # preference only for its own zone, and only by its emitted position.
        if cluster.enable_node_affinity and sync_target_index is not None:
            key = "replica_ppln1" if target_node.site != home_site else "ppln1"
            cl_map[key] = sync_target_index
    elif cluster.enable_node_affinity:
        # if target_node.is_secondary_node and distr_name:
        #     for index, snode in enumerate(snodes):
        #         for bdev in snode.lvstore_stack:
        #             if bdev['type'] == "bdev_distr" and bdev['name'] == distr_name:
        #                 local_node_index = index
        #                 break
        cl_map['ppln1'] = local_node_index
    return cl_map


# Node states in which the node is not serving client IO. A node in any of
# these legitimately appears offline/unreachable in peers' data-plane cluster
# maps, and its devices legitimately appear `unavailable` there. Neither is a
# health failure: without this, one transiently down/unreachable node flips the
# whole cluster's Storage-node Health=False until it recovers (incident
# 2026-06-30 — a node's SPDK process died, leaving a device `online` in the CP
# DB while peers' cluster maps reported it `unavailable`, failing the distr-map
# check ~350x and flagging Health=False cluster-wide for the entire window).
# DOWN is intentionally excluded: a DOWN node only has its client-facing LVS
# port firewall-blocked; SPDK and its devices stay alive and reachable to peers.
_NODE_NOT_SERVING = frozenset({
    StorageNode.STATUS_OFFLINE,
    StorageNode.STATUS_UNREACHABLE,
    StorageNode.STATUS_SCHEDULABLE,
    StorageNode.STATUS_RESTARTING,
    StorageNode.STATUS_IN_SHUTDOWN,
})

#: What the CP status is canonicalised to before comparing it with what the
#: data plane reports. The statuses the data plane cannot name (above) plus the
#: transient CP-side states during which its cluster map still shows the last
#: reachability event rather than the state we are in.
_HEALTH_CHECK_NOT_SERVING_STATUSES = _DATA_PLANE_UNKNOWN_NODE_STATUSES + (
    StorageNode.STATUS_RESTARTING,
    StorageNode.STATUS_IN_SHUTDOWN,
)


def parse_distr_cluster_map(map_string, nodes=None, devices=None):
    db_controller = DBController()
    # status is a single token; do NOT greedily swallow trailing fields such as
    # the failure-domain suffix the data plane now appends to node lines
    # (e.g. "uuid_node=<uuid>  status=online  failure_domain=0"). A greedy
    # ".*$" here captured "online  failure_domain=0" and mismatched the DB's
    # desired "online", flipping Health=False cluster-wide (2026-06-25).
    node_pattern = re.compile(r".*uuid_node=(.*?)  status=(\S+)", re.IGNORECASE)
    device_pattern = re.compile(
        r".*storage_ID=(.*)  status=(.*)  uuid_device=(.*)  storage_bdev_name=(.*)$", re.IGNORECASE)

    if not nodes or not devices:
        nodes = {}
        devices = {}
        for n in db_controller.get_storage_nodes():
            nodes[n.get_id()] = n
            for dev in n.nvme_devices:
                devices[dev.get_id()] = dev

    results = []
    passed = True
    for line in map_string.split('\n'):
        line = line.strip()
        m = node_pattern.match(line)
        if m:
            node_id, status = m.groups()
            data = {
                "Kind": "Node",
                "UUID": node_id,
                "Found Status": status,
                "Desired Status": "",
                "Results": "",
            }
            try:
                node_status = nodes[node_id].status
                # Canonicalise CP states whose data-plane representation is
                # "node not serving" — SPDK cluster maps reflect the last
                # reachability event, which is offline/unreachable during
                # CP-side restart or shutdown transitions. Treating these as
                # strict mismatches caused peers' health checks to flip
                # Health=False cluster-wide while one node was stuck in a
                # transient state.
                if node_status in _HEALTH_CHECK_NOT_SERVING_STATUSES:
                    node_status = StorageNode.STATUS_UNREACHABLE
                data["Desired Status"] = node_status
                # An exact match is ok; so is any pairing of two "not serving"
                # states (e.g. CP=unreachable vs. data-plane=offline) — both
                # mean the node isn't serving, so it is not a real mismatch.
                if node_status == status or (
                        node_status in _NODE_NOT_SERVING and status in _NODE_NOT_SERVING):
                    data["Results"] = "ok"
                else:
                    data["Results"] = "failed"
                    passed = False
            except KeyError:
                data["Results"] = "not found"
                passed = False
            results.append(data)
        m = device_pattern.match(line)
        if m:
            storage_id, status, device_id, bdev_name = m.groups()
            data = {
                "Kind": "Device",
                "UUID": device_id,
                "Found Status": status,
                "Desired Status": "",
                "Results": "",
            }
            try:
                sd =  devices[device_id]
                data["Desired Status"] = sd.status
                owner = nodes.get(sd.node_id) if nodes else None
                if sd.status == status:
                    data["Results"] = "ok"
                elif status == NVMeDevice.STATUS_UNAVAILABLE and \
                        owner is not None and owner.status in _NODE_NOT_SERVING:
                    # The device's owning node is not serving IO, so peers
                    # correctly report its devices `unavailable` in the cluster
                    # map even while the CP DB still shows the device `online`
                    # (until escalation reconciles it). Not a health failure.
                    data["Results"] = "ok"
                else:
                    data["Results"] = "failed"
                    passed = False
            except KeyError:
                data["Results"] = "not found"
                passed = False
            results.append(data)
    return results, passed


def _sync_replication(node: StorageNode) -> bool:
    return DBController().get_cluster_by_id(node.cluster_id).sync_replication


def _distrib_not_built(rpc_client, node: StorageNode, distr_name: str) -> bool:
    """After a failed named push: whether ``distr_name`` simply does not exist
    on ``node`` yet. The roles naming an instance are recorded before its
    distribs are built (activation, a member that was offline, a removal
    re-selecting a remote-triplet member); such a distrib gets its full map
    when it is created (send_cluster_map_to_distr), so the push is skipped,
    not failed. Only an explicit "no such device" counts: an unreachable node
    keeps the failure."""
    try:
        if rpc_client.bdev_get(distr_name) is not None:
            return False
    except RPCException:
        return False
    logger.info("Distrib %s is not built on node %s yet; skipping it", distr_name, node.get_id())
    return True


def send_cluster_map_to_node(node: StorageNode):
    """Push the full cluster map to every distrib on ``node``.

    One broadcast without a name, except on a sync-replication cluster: there
    each distrib has its own zones, so every distrib gets its own map (all are
    attempted; the result is False if any push failed).
    """
    db_controller = DBController()
    snodes = db_controller.get_storage_nodes_by_cluster_id(node.cluster_id)
    if not _sync_replication(node):
        cluster_map_data = get_distr_cluster_map(snodes, node)
        try:
            node.rpc_client(timeout=10).distr_send_cluster_map(cluster_map_data)
        except Exception:
            logger.error("Failed to send cluster map")
            logger.info(cluster_map_data)
            return False
        return True

    maps_by_site: dict = {}
    all_ok = True
    for distr_name, home_site in distribs_on_node(node, snodes):
        if home_site not in maps_by_site:
            maps_by_site[home_site] = get_distr_cluster_map(snodes, node, home_site=home_site)
        cluster_map_data = {**maps_by_site[home_site], "name": distr_name}
        rpc_client = node.rpc_client(timeout=10)
        try:
            ret = rpc_client.distr_send_cluster_map(cluster_map_data)
        except Exception:
            ret = None
        if not ret and not _distrib_not_built(rpc_client, node, distr_name):
            # An exception, or a JSON-RPC error handed back as an empty result.
            logger.error("Failed to send cluster map to distrib %s", distr_name)
            logger.info(cluster_map_data)
            all_ok = False
    return all_ok


def send_cluster_map_to_distr(node: StorageNode, distr_name: str, home_site=None):
    """Push the full cluster map to one distrib on ``node``.

    ``home_site``: sync replication only, the site of the distrib's LVS owner;
    looked up from the node's hosted LVS when not given.
    """
    db_controller = DBController()
    snodes = db_controller.get_storage_nodes_by_cluster_id(node.cluster_id)
    if home_site is None and _sync_replication(node):
        home_site = dict(distribs_on_node(node, snodes)).get(distr_name)
    cluster_map_data = get_distr_cluster_map(snodes, node, distr_name, home_site=home_site)
    try:
        ret = node.rpc_client(timeout=10).distr_send_cluster_map(cluster_map_data)
    except Exception:
        logger.error("Failed to send cluster map")
        logger.info(cluster_map_data)
        return False
    if not ret:
        # The RPC client hands a JSON-RPC error back as an empty result.
        logger.error("Distrib %s on node %s rejected its cluster map", distr_name, node.get_id())
        logger.info(cluster_map_data)
        return False
    return True


def send_cluster_map_add_node(snode, target_node):
    """Add ``snode`` to the cluster maps of the distribs on ``target_node``.

    One call for all distribs, except on a sync-replication cluster: there
    ``snode`` is in the primary zone of some distribs and in the replica zone
    of others, so each distrib gets its own call (all are attempted).
    """
    if target_node.status != StorageNode.STATUS_ONLINE:
        return False
    logger.info(f"Sending to: {target_node.get_id()}")
    if not _sync_replication(target_node):
        cluster_map_data = get_distr_cluster_map([snode], target_node)
        cl_map = {
            "map_cluster": cluster_map_data['map_cluster'],
            "map_prob": cluster_map_data['map_prob']}
        try:
            target_node.rpc_client(timeout=10).distr_add_nodes(cl_map)
        except Exception:
            logger.error("Failed to send cluster map")
            return False
        return True

    snodes = DBController().get_storage_nodes_by_cluster_id(target_node.cluster_id)
    all_ok = True
    for distr_name, home_site in distribs_on_node(target_node, snodes):
        cluster_map_data = get_distr_cluster_map([snode], target_node, home_site=home_site)
        cl_map = {
            "map_cluster": cluster_map_data['map_cluster'],
            "map_prob": cluster_map_data['map_prob']}
        rpc_client = target_node.rpc_client(timeout=10)
        try:
            ret = rpc_client.distr_add_nodes(cl_map, name=distr_name)
        except Exception:
            ret = None
        if not ret and not _distrib_not_built(rpc_client, target_node, distr_name):
            logger.error("Failed to add node %s to distrib %s", snode.get_id(), distr_name)
            all_ok = False
    return all_ok


"""

{
	"UUID_node" : "2373f2e5-609d-471c-8756-ba71c4e45069",
        "devices": {
            "4": {
                "physical_label": "1",
                "UUID": "67eadedc-94e6-4a47-a74a-10dbe847f3f9",
                "bdev_name": "alloc0004",
                "status": "online",
                "weight": 1000
            },
            "5": {
                "physical_label": "3",
                "UUID": "6c304117-66b3-4508-b9fc-84d2dbd482ff",
                "bdev_name": "alloc0005",
                "status": "online",
                "weight": 1000
            }
        }
}
"""
def send_cluster_map_add_device(device: NVMeDevice, target_node: StorageNode):
    """Add ``device`` to the cluster maps of the distribs on ``target_node``.

    One call for all distribs, except on a sync-replication cluster, where
    every distrib is addressed by name, like the other senders (all are
    attempted). The payload carries no zone flag: the distrib already knows
    the zone of the device's node.
    """
    db_controller = DBController()
    try:
        dnode = db_controller.get_storage_node_by_id(device.node_id)
    except KeyError:
        logger.exception("Node not found")
        return False
    dev_w_gib = utils.convert_size(device.weight_size(), 'GiB') or 1
    if target_node.status == StorageNode.STATUS_ONLINE:
        rpc_client = target_node.rpc_client(timeout=3)

        if target_node.get_id() == dnode.get_id() and not multi_attach.is_multi_attach(device):
            name = device.alceml_bdev
        else:
            name = f"remote_{device.alceml_bdev}n1"

        cl_map = {
            "UUID_node": dnode.get_id(),
            "devices" : {device.cluster_device_order: {
                "UUID": device.get_id(),
                "bdev_name": name,
                "status": device.status,
                "weight": dev_w_gib,
                "physical_label":  device.physical_label if device.physical_label > 0 else -1,
            }}
        }
        if not _sync_replication(target_node):
            try:
                rpc_client.distr_add_devices(cl_map)
            except Exception:
                logger.error("Failed to send cluster map")
                return False
            return True

        snodes = db_controller.get_storage_nodes_by_cluster_id(target_node.cluster_id)
        all_ok = True
        for distr_name, _home_site in distribs_on_node(target_node, snodes):
            try:
                ret = rpc_client.distr_add_devices(cl_map, name=distr_name)
            except Exception:
                ret = None
            if not ret and not _distrib_not_built(rpc_client, target_node, distr_name):
                logger.error("Failed to add device %s to distrib %s", device.get_id(), distr_name)
                all_ok = False
        return all_ok
    return True


def _send_event_to_node(node, events, result=None):
    try:
        node.rpc_client(timeout=1, retry=0).distr_status_events_update(events)
        if result is not None:
            result["sent"] = True
        return True
    except Exception as e:
        # Best-effort broadcast. Peer may be restarting / port-blocked /
        # momentarily unreachable; periodic device-status resync will
        # converge it. Demoted to debug so the restart log isn't noisy
        # with non-fatal delivery misses.
        logger.debug("Failed to send event update to %s: %s", node.get_id(), e)
        if result is not None:
            result["sent"] = False
        return False
