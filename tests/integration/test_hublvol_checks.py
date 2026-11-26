"""The hublvol checks and repairs of an LVS's members, against the real
FoundationDB: the health check service, the storage-node monitor, the
monitor's stale port-block remediation and port-allow (its peer gate and its
own outbound and inbound repairs).

The layout has two owners on a plain cluster or on a stretched one (nodes
carrying a site): a0 owns LVS_1 with a1 a2 as its secondary and tertiary, b0
owns LVS_2 with b1 b2. A health or a monitor pass over an LVS whose owner is
stamped primary leaves it as it found it, whether the owner reports the
leadership yet or not: no grant, no task, no status or port change. A member
of LVS_1 that holds no hublvol of it fails its check and is repaired.
Storage nodes (RPC, node API), ping and the hublvol side effects are mocked;
the database, the task queue and the status writes never are.
"""
import threading
import time
from contextlib import contextmanager
from unittest.mock import MagicMock, create_autospec, patch

import pytest

from simplyblock_core import distr_controller, utils
from simplyblock_core import storage_node_ops as ops
from simplyblock_core.controllers import health_controller, tasks_controller
from simplyblock_core.models.cluster import Cluster
from simplyblock_core.models.job_schedule import JobSchedule
from simplyblock_core.models.nvme_device import (
    JMDevice,
    NVMeDevice,
    RemoteDevice,
    RemoteJMDevice,
)
from simplyblock_core.models.storage_node import StorageNode
from simplyblock_core.rpc_client import RPCClient
from simplyblock_core.services import (
    health_check_service,
    storage_node_monitor,
    tasks_runner_port_allow,
)
from simplyblock_core.services.task_runner_base import TaskDefer
from tests.integration import stretched_layout as layout_helpers

_update, _fresh, _hub_callers = layout_helpers._update, layout_helpers._fresh, layout_helpers._hub_callers

db = layout_helpers.db
hub = layout_helpers.hub

#: The RPCs that hand an LVS its leadership (the reload and the grant) or take it away.
_LEADERSHIP_RPCS = ("bdev_lvol_set_leader", "bdev_lvol_update_lvstore")

_HUB_BDEV = "LVS_1/hublvol"
_HUB_NQN = "nqn.hub.1"


class _Spdk(dict):
    """One fake SPDK per node id, healthy in everything a health or a monitor
    pass asks for: every bdev, subsystem and controller exists (a controller
    with two paths), the cluster map agrees with the database, no port is
    blocked. A test varies two things: what a node reports for an lvstore
    (``reports``) and which of its ports are blocked (``block``).

    The mocks are made up front (``add``), never on first use: both passes
    call a node from several threads at once."""

    _PATHS = ({"state": "enabled", "trid": {"traddr": "10.9.0.1", "trsvcid": "4420"}},
              {"state": "enabled", "trid": {"traddr": "10.9.0.2", "trsvcid": "4420"}})

    def __init__(self, db):
        super().__init__()
        self.db = db
        #: Every port fence, ``(node, port, block=..., is_reject=...)``.
        self.set_port = MagicMock(name="set_port")
        self._lvs: dict = {}
        self._blocked: dict = {}

    def add(self, node):
        node_id = node.get_id()
        lvs = self._lvs[node_id] = {}
        blocked = self._blocked[node_id] = set()
        rpc = create_autospec(RPCClient, instance=True, name=f"rpc-{node_id}")
        rpc.get_version.return_value = {"version": "test"}
        rpc.bdev_get.side_effect = lambda name: {"name": name}
        rpc.subsystem_get.side_effect = lambda nqn: {
            "nqn": nqn, "namespaces": [{"uuid": "ns"}],
            "listen_addresses": [{"traddr": "10.9.0.1", "trsvcid": "4420"}]}
        rpc.bdev_nvme_controller_list.side_effect = lambda name=None: self._controllers(node_id, name)
        rpc.distr_get_cluster_map.side_effect = lambda distr: self._cluster_map()
        rpc.nvmf_get_blocked_ports.side_effect = lambda: set(blocked)
        rpc.nvmf_port_block.side_effect = (
            lambda port, is_reject=False: self.set_port(node, port, block=True, is_reject=is_reject))
        rpc.nvmf_port_unblock.side_effect = lambda port: self.set_port(node, port, block=False)
        rpc.jc_get_jm_status.return_value = {"jm": True}
        rpc.get_lvstore.side_effect = lambda name: dict(lvs[name]) if name in lvs else None
        self[node_id] = rpc

    def reports(self, node, info):
        """``node`` answers get_lvstore for ``info["name"]`` with ``info``."""
        self._lvs[node.get_id()][info["name"]] = info

    def block(self, node, port):
        self._blocked[node.get_id()].add(port)

    def lvstore_reads(self, node):
        """The lvstore names ``node`` was asked about, in order."""
        return [c.args[0] for c in self[node.get_id()].get_lvstore.call_args_list]

    def _controllers(self, node_id, name):
        """The named controller, or - asked for all - the ones the node's
        records say it has attached (the remote device sweep reads that)."""
        if name:
            return [{"name": name, "ctrlrs": list(self._PATHS)}]
        node = self.db.get_storage_node_by_id(node_id)
        return [{"name": dev.remote_bdev.removesuffix("n1"), "ctrlrs": list(self._PATHS)}
                for dev in (*node.remote_devices, *node.remote_jm_devices)]

    def _cluster_map(self):
        lines = []
        for node in self.db.get_storage_nodes():
            lines.append(f"uuid_node={node.get_id()}  status={node.status}")
            lines.extend(
                f"storage_ID={dev.cluster_device_order}  status={dev.status}  "
                f"uuid_device={dev.get_id()}  storage_bdev_name={dev.alceml_bdev}"
                for dev in node.nvme_devices)
        return "\n".join(lines)


@pytest.fixture()
def spdk(db):
    spdk = _Spdk(db)
    api = MagicMock(name="node-api")
    api.is_live.return_value = (True, None)
    api.spdk_process_is_up.return_value = (True, None)
    api.ping_ip.return_value = (True, None)
    with patch.object(StorageNode, "rpc_client", autospec=True,
                      side_effect=lambda self, *args, **kwargs: spdk[self.get_id()]), \
            patch.object(StorageNode, "client", autospec=True, return_value=api), \
            patch.object(utils, "ping_host", return_value=True), \
            patch.object(ops, "ensure_nvme_options", return_value=(True, {})):
        yield spdk


class _Checks:
    """The verdicts of the two hublvol checks, the real ones called through."""

    def __init__(self):
        self.own: list = []   # (node id, verdict)
        self.sec: list = []   # (node id, primary id, verdict)
        self._lock = threading.Lock()

    def record(self, into, entry):
        with self._lock:
            into.append(entry)


@pytest.fixture()
def checks():
    """Spies on the two checks that list the leadership as expected. The
    health service runs them from worker threads."""
    seen = _Checks()
    real_own, real_sec = health_controller._check_node_hublvol, health_controller._check_sec_node_hublvol

    def _own(node):
        verdict = real_own(node)
        seen.record(seen.own, (node.get_id(), verdict))
        return verdict

    def _sec(node, auto_fix=False, primary_node_id=None, repair_paths=False):
        verdict = real_sec(node, auto_fix=auto_fix, primary_node_id=primary_node_id, repair_paths=repair_paths)
        seen.record(seen.sec, (node.get_id(), primary_node_id, verdict))
        return verdict

    with patch.object(health_controller, "_check_node_hublvol", side_effect=_own), \
            patch.object(health_controller, "_check_sec_node_hublvol", side_effect=_sec):
        yield seen


# ---------------------------------------------------------------------------
# seeding
# ---------------------------------------------------------------------------

def _mesh(db, nodes):
    """Every node holds its remote data device and remote journal of every
    peer, as after a clean start: the passes find nothing to reconnect."""
    for node in nodes:
        devices, journals = [], []
        for peer in nodes:
            if peer.get_id() == node.get_id():
                continue
            for dev in peer.nvme_devices:
                remote = RemoteDevice()
                remote.uuid = dev.uuid
                remote.node_id = peer.get_id()
                remote.size = dev.size
                remote.status = NVMeDevice.STATUS_ONLINE
                remote.remote_bdev = f"remote_{dev.alceml_bdev}n1"
                devices.append(remote)
            journal = RemoteJMDevice()
            journal.uuid = peer.jm_device.uuid
            journal.node_id = peer.get_id()
            journal.jm_bdev = peer.jm_device.jm_bdev
            journal.status = JMDevice.STATUS_ONLINE
            journal.remote_bdev = ops.remote_jm_controller_name(
                node.site, peer.site, peer.jm_device.jm_bdev) + "n1"
            journals.append(journal)
        _update(db, node, remote_devices=devices, remote_jm_devices=journals)


def _lvs_info(owner, cluster, *, primary, leading):
    """What an instance of ``owner``'s LVS reports: stamped ``primary`` or a
    non-leader behind the hublvol, ``leading`` or not."""
    info = {"name": owner.lvstore, "base_bdev": owner.raid, "block_size": cluster.blk_size,
            "cluster_size": cluster.page_size_in_blocks, "lvs_read_only": False,
            "lvs_primary": primary, "lvs_secondary": not primary, "lvs leadership": leading}
    if not primary:
        info.update(lvs_redirect=True, connect_state=True,
                    remote_bdev=owner.hublvol.get_remote_bdev_name())
    return info


class _Layout:
    """a0 owns LVS_1 over a0 a1 a2, b0 owns LVS_2 over b0 b1 b2, on
    FIRST_SITE / SECOND_SITE (``sited``) or on a plain cluster. Every member
    has its LVS's ports recorded. The owner a0 is stamped primary of LVS_1 and
    reports the leadership only with ``leading``; LVS_2 is led by b0."""

    def __init__(self, db, spdk, *, leading, sited=True):
        cluster, a, b, owner_a, owner_b = layout_helpers._two_owner_layout(db, sited=sited)
        # settled: the monitor's one-shot placement / write-protection switches have run
        cluster.shared_placement = True
        cluster.write_protection_v2 = True
        cluster.write_to_db(db.kv_store)
        for node in (*a, *b):
            # the layout records an LVS's ports on its owner only
            _update(db, node, lvstore_ports=ops._derive_lvstore_ports(_fresh(db, node), None, db))
        _mesh(db, [_fresh(db, n) for n in (*a, *b)])
        self.cluster = cluster
        self.a = [_fresh(db, n) for n in a]
        self.b = [_fresh(db, n) for n in b]
        self.nodes = [*self.a, *self.b]
        for node in self.nodes:
            spdk.add(node)
        for node in self.a:
            owner = node.get_id() == owner_a.get_id()
            spdk.reports(node, _lvs_info(owner_a, cluster, primary=owner, leading=owner and leading))
        for node in self.b:
            owner = node.get_id() == owner_b.get_id()
            spdk.reports(node, _lvs_info(owner_b, cluster, primary=owner, leading=owner))


def _nothing_done(db, spdk, layout):
    """The pass left the LVS and its nodes as it found them: no leadership
    RPC in either direction, no task queued, every node and the cluster in
    their status, no LVS port blocked, opened or re-recorded."""
    for node in layout.nodes:
        rpc = spdk[node.get_id()]
        for method in (*_LEADERSHIP_RPCS, "nvmf_port_block", "nvmf_port_unblock"):
            getattr(rpc, method).assert_not_called()
        fresh = _fresh(db, node)
        assert fresh.status == StorageNode.STATUS_ONLINE
        assert set(node.lvstore_ports) == ({"LVS_1"} if node.get_id().startswith("a") else {"LVS_2"})
        assert fresh.lvstore_ports == node.lvstore_ports
        assert fresh.lvol_subsys_port == node.lvol_subsys_port
    spdk.set_port.assert_not_called()
    assert db.get_job_tasks(layout.cluster.get_id()) == []
    assert db.get_cluster_by_id(layout.cluster.get_id()).status == Cluster.STATUS_ACTIVE


#: The owner stamped primary is checked twice: with nobody leading, and with
#: the owner leading as the reference that the leaderless case must match.
_states = pytest.mark.parametrize("leading", [
    pytest.param(False, id="nobody-leads"),
    pytest.param(True, id="owner-leads"),
])


# ---------------------------------------------------------------------------
# the health check service
# ---------------------------------------------------------------------------

def _health_pass(db, layout):
    for node in layout.nodes:
        health_check_service.check_node(_fresh(db, node))


class TestHealthPass:

    @_states
    def test_nothing_is_granted_queued_or_changed(self, db, spdk, checks, leading):
        layout = _Layout(db, spdk, leading=leading)
        a, b = layout.a, layout.b

        _health_pass(db, layout)

        _nothing_done(db, spdk, layout)
        # The checks that list the leadership ran on each owner and its
        # secondaries, and passed whatever the instance reports.
        assert sorted(checks.own) == [(a[0].get_id(), True), (b[0].get_id(), True)]
        assert sorted(checks.sec) == sorted([
            (a[1].get_id(), a[0].get_id(), True), (a[2].get_id(), a[0].get_id(), True),
            (b[1].get_id(), b[0].get_id(), True), (b[2].get_id(), b[0].get_id(), True)])
        # Each member is read for its own LVS only; the owner's instance is
        # read by the distrib stack check and by the hublvol check.
        for node in a:
            assert set(spdk.lvstore_reads(node)) == {"LVS_1"}
        for node in b:
            assert set(spdk.lvstore_reads(node)) == {"LVS_2"}
        assert spdk.lvstore_reads(a[0]).count("LVS_1") >= 2
        # healthy all the same, and nothing was dialled to get there
        for node in layout.nodes:
            assert _fresh(db, node).health_check is True
            spdk[node.get_id()].bdev_nvme_attach_controller.assert_not_called()

    def test_blocked_lvs_port_queues_its_port_allow_task(self, db, spdk):
        # the control of the "no task" assertion: the pass does queue one for a real finding
        layout = _Layout(db, spdk, leading=False)
        owner = layout.a[0]
        port = owner.get_lvol_subsys_port(owner.lvstore)
        spdk.block(owner, port)

        health_check_service.check_node(_fresh(db, owner))

        tasks = db.get_job_tasks(layout.cluster.get_id())
        assert [(t.function_name, t.node_id, t.function_params) for t in tasks] == [
            (JobSchedule.FN_PORT_ALLOW, owner.get_id(), {"port_number": port})]
        for method in _LEADERSHIP_RPCS:
            getattr(spdk[owner.get_id()], method).assert_not_called()


# ---------------------------------------------------------------------------
# the storage-node monitor
# ---------------------------------------------------------------------------

def _monitor_pass(db, layout):
    """One round of the monitor's loop: every node, then the cluster."""
    for node in layout.nodes:
        storage_node_monitor.check_node(_fresh(db, node))
    storage_node_monitor.update_cluster_status(layout.cluster.get_id())


class TestMonitorPass:

    @_states
    def test_nothing_is_granted_queued_or_changed(self, db, spdk, checks, leading):
        layout = _Layout(db, spdk, leading=leading)
        a, b = layout.a, layout.b

        _monitor_pass(db, layout)

        _nothing_done(db, spdk, layout)
        # It looked: the ports of each owner, and its OWN lvstore once, for the
        # cluster status.
        for owner in (a[0], b[0]):
            spdk[owner.get_id()].nvmf_get_blocked_ports.assert_called()
        assert spdk.lvstore_reads(a[0]) == ["LVS_1"]
        assert spdk.lvstore_reads(b[0]) == ["LVS_2"]
        # With every port open the monitor runs no check that lists the leadership.
        assert checks.own == [] and checks.sec == []

    def test_blocked_lvs_port_takes_node_down(self, db, spdk):
        # the control of the "no status change" assertion: a real finding does change it
        layout = _Layout(db, spdk, leading=False)
        owner = layout.a[0]
        spdk.block(owner, owner.get_lvol_subsys_port(owner.lvstore))

        storage_node_monitor.check_node(_fresh(db, owner))

        assert _fresh(db, owner).status == StorageNode.STATUS_DOWN
        for method in _LEADERSHIP_RPCS:
            getattr(spdk[owner.get_id()], method).assert_not_called()


# ---------------------------------------------------------------------------
# a member without its hublvol
# ---------------------------------------------------------------------------

def _no_hublvol(spdk, nodes):
    """``nodes`` hold no hublvol of LVS_1: no bdev, no subsystem, no controller."""
    for node in nodes:
        rpc = spdk[node.get_id()]
        bdev, subsystem, controllers = (
            rpc.bdev_get.side_effect, rpc.subsystem_get.side_effect, rpc.bdev_nvme_controller_list.side_effect)
        rpc.bdev_get.side_effect = lambda name, real=bdev: None if name.startswith(_HUB_BDEV) else real(name)
        rpc.subsystem_get.side_effect = lambda nqn, real=subsystem: None if nqn == _HUB_NQN else real(nqn)
        rpc.bdev_nvme_controller_list.side_effect = (
            lambda name=None, real=controllers: [] if name and name.startswith(_HUB_BDEV) else real(name))


def _missing_hublvol(db, spdk, sited):
    """LVS_1 led by its owner a0; a0 a1 a2 hold no hublvol of it."""
    layout = _Layout(db, spdk, leading=True, sited=sited)
    _no_hublvol(spdk, layout.a)
    return layout


#: The same checks on a stretched cluster and on a plain one.
_both_layouts = pytest.mark.parametrize("sited", [
    pytest.param(True, id="sited"),
    pytest.param(False, id="plain"),
])


class TestOwnerCheck:

    @_both_layouts
    def test_missing_hublvol_fails(self, db, spdk, sited):
        layout = _missing_hublvol(db, spdk, sited)

        assert health_controller._check_node_hublvol(_fresh(db, layout.a[0])) is False


class TestPeerCheck:

    @_both_layouts
    @pytest.mark.parametrize("slot", [1, 2])
    def test_missing_controller_is_reconnected(self, db, spdk, hub, sited, slot):
        layout = _missing_hublvol(db, spdk, sited)
        owner, peer = layout.a[0], layout.a[slot]

        assert health_controller._check_sec_node_hublvol(
            _fresh(db, peer), auto_fix=True, primary_node_id=owner.get_id()) is False

        assert _hub_callers(hub, "connect_to_hublvol") == [peer.get_id()]


@contextmanager
def _node_probes():
    """Ping and the node API answer; the RPCs are the fake SPDK's."""
    with patch.object(health_controller, "_check_node_ping", return_value=True), \
            patch.object(health_controller, "_check_node_api", return_value=True):
        yield


class TestCheckNode:

    @_both_layouts
    def test_sec_1_gets_its_secondary_hublvol(self, db, spdk, hub, sited):
        layout = _missing_hublvol(db, spdk, sited)
        owner = layout.a[0]

        with _node_probes():
            assert health_controller.check_node(owner.get_id()) is False

        assert _hub_callers(hub, "create_secondary_hublvol") == [layout.a[1].get_id()]


class TestHealthService:

    @_both_layouts
    def test_missing_hublvol_is_unhealthy(self, db, spdk, hub, sited):
        layout = _missing_hublvol(db, spdk, sited)
        owner = layout.a[0]

        health_check_service.check_node(_fresh(db, owner))

        assert _fresh(db, owner).health_check is False


# ---------------------------------------------------------------------------
# the monitor's stale port-block remediation
# ---------------------------------------------------------------------------

@pytest.fixture()
def blocked_since():
    storage_node_monitor._blocked_port_since.clear()
    yield storage_node_monitor._blocked_port_since
    storage_node_monitor._blocked_port_since.clear()


def _remediate(db, blocked_since, node, owner):
    """Run one remediation pass on ``node`` for the owner's LVS port, blocked
    for longer than STALE_PORT_BLOCK_SEC. Returns the port."""
    port = owner.get_lvol_subsys_port(owner.lvstore)
    blocked_since[(node.get_id(), port)] = time.monotonic() - 10 * storage_node_monitor.STALE_PORT_BLOCK_SEC
    storage_node_monitor._remediate_stale_port_blocks(
        db, _fresh(db, node), {port: False}, {port: owner.get_id()})
    return port


def _unblocked(spdk):
    return [(c.args[0].get_id(), c.args[1]) for c in spdk.set_port.call_args_list if not c.kwargs["block"]]


class TestStalePortBlock:

    @_both_layouts
    @pytest.mark.parametrize("slot", [0, 1])
    def test_block_stays_while_the_hublvol_is_missing(self, db, spdk, blocked_since, sited, slot):
        layout = _missing_hublvol(db, spdk, sited)

        _remediate(db, blocked_since, layout.a[slot], _fresh(db, layout.a[0]))

        assert _unblocked(spdk) == []


# ---------------------------------------------------------------------------
# port-allow's peer gate
# ---------------------------------------------------------------------------

@pytest.fixture()
def peer_gate():
    """Mock the peer gate's strict verification, forced reconnect and retry
    delays; verification and reconnect fail."""
    with patch.object(tasks_runner_port_allow, "_hublvol_verified_open", return_value=False) as verify, \
            patch.object(tasks_runner_port_allow, "_reconnect_peer_hublvol_once", return_value=False) as reconnect, \
            patch.object(tasks_runner_port_allow.time, "sleep") as sleep:
        yield verify, reconnect, sleep


class TestPeerGate:

    @_both_layouts
    def test_gate_drives_its_reconnects(self, db, spdk, hub, peer_gate, sited):
        layout = _missing_hublvol(db, spdk, sited)
        _, reconnect, sleep = peer_gate

        assert tasks_runner_port_allow._verify_or_reconnect_peer_hublvol(
            _fresh(db, layout.a[1]), _fresh(db, layout.a[0])) is False

        assert reconnect.call_count == tasks_runner_port_allow._HUBLVOL_MAX_ATTEMPTS
        assert sleep.call_count == tasks_runner_port_allow._HUBLVOL_MAX_ATTEMPTS - 1


# ---------------------------------------------------------------------------
# port-allow's own outbound repairs, and the whole task
# ---------------------------------------------------------------------------

@pytest.fixture()
def verified():
    """Mock a successful strict verification, so a reconnect succeeds."""
    with patch.object(tasks_runner_port_allow, "_hublvol_verified_open", return_value=True) as verify:
        yield verify


class TestOwnOutboundHublvols:

    @_both_layouts
    def test_tertiary_connects_to_acting_leader(self, db, spdk, hub, sited):
        layout = _missing_hublvol(db, spdk, sited)
        owner = _update(db, layout.a[0], status=StorageNode.STATUS_OFFLINE)
        sec, tert = layout.a[1], layout.a[2]

        assert tasks_runner_port_allow._reconnect_own_sec_tert_hublvols(_fresh(db, tert)) == (True, "")

        [call] = hub["connect_to_hublvol"].call_args_list
        assert [node.get_id() for node in call.args] == [tert.get_id(), sec.get_id()]
        assert call.kwargs["role"] == "tertiary"
        assert call.kwargs["lvs_node"].get_id() == owner.get_id()


def _lvs_ports(layout):
    """The client port of LVS_1, the one LVS that a0 a1 a2 serve."""
    return [layout.a[0].lvol_subsys_port]


def _after_outage(db, spdk, layout, node):
    """``node``'s port-allow task after a network outage, which blocked every
    LVS port the node serves. Returns the task and the port it names."""
    for port in _lvs_ports(layout):
        spdk.block(node, port)
    port = layout.a[0].lvol_subsys_port
    task_id = tasks_controller.add_port_allow_task(layout.cluster.get_id(), node.get_id(), port)
    return db.get_task_by_id(task_id), port


@contextmanager
def _recovering(db):
    """Mock the recovery steps that run before the hublvol repairs: the node
    pings, its remote devices and journals reconnect (the ones the database
    records), and every distrib applies the device-status events."""
    def _devices(node, reattach=False):
        return list(_fresh(db, node).remote_devices)

    def _journals(node, jm_ids=None, only_node_id=None):
        return list(_fresh(db, node).remote_jm_devices)

    with _node_probes(), \
            patch.object(ops, "_connect_to_remote_devs", side_effect=_devices), \
            patch.object(ops, "_connect_to_remote_jm_devs", side_effect=_journals), \
            patch.object(distr_controller, "send_dev_status_event", return_value=True):
        yield


class TestPortAllowTask:

    @_both_layouts
    def test_secondary_repairs_its_hublvols_first(self, db, spdk, hub, verified, sited):
        layout = _missing_hublvol(db, spdk, sited)
        sec, tert = layout.a[1], layout.a[2]
        task, _ = _after_outage(db, spdk, layout, sec)

        with _recovering(db):
            tasks_runner_port_allow.exec_port_allow_task(task)

        callers = _hub_callers(hub, "connect_to_hublvol")
        assert callers and set(callers) == {sec.get_id()}
        assert _hub_callers(hub, "create_secondary_hublvol") == [sec.get_id()]
        assert _hub_callers(hub, "add_hublvol_failover_path") == [tert.get_id()]
        assert sorted(_unblocked(spdk)) == [(sec.get_id(), p) for p in _lvs_ports(layout)]

    @_both_layouts
    def test_owner_waits_for_its_hublvol(self, db, spdk, hub, sited):
        layout = _missing_hublvol(db, spdk, sited)
        task, _ = _after_outage(db, spdk, layout, layout.a[0])

        with _recovering(db), pytest.raises(TaskDefer, match="Node hublvol check fail"):
            tasks_runner_port_allow.exec_port_allow_task(task)

        assert _unblocked(spdk) == []
