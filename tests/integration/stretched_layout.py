"""Seeding helpers and fixtures shared by the real-FoundationDB tests of LVS
stacks, volume publication and their monitors, on a plain cluster and on a
stretched one (storage nodes that carry a site).

A layout here is the home placement every cluster has: an owner leads its LVS
with its secondary and tertiary (FTT1: secondary only) on the owner's own
site. Storage nodes (RPC) and the hublvol / port-block side effects are
mocked; the database never is.

Fixtures are bound into a test module by assignment (``rpcs = layout.rpcs``),
which pytest collects like a fixture defined there. ``env`` routes the port
fences of the fixture named ``rpcs``, so a test that uses both binds the RPC
mocks under that name. ``rpcs``, ``spdk`` and ``no_rpc`` each patch
``StorageNode.rpc_client``: a test requests one of them.
"""
import copy
import uuid
from contextlib import ExitStack
from unittest.mock import MagicMock, create_autospec, patch

import pytest
from fastapi.testclient import TestClient

from simplyblock_core import storage_node_ops as ops
from simplyblock_core.controllers import lvol_controller
from simplyblock_core.db_controller import DBController
from simplyblock_core.models.cluster import Cluster
from simplyblock_core.models.hublvol import HubLVol
from simplyblock_core.models.iface import IFace
from simplyblock_core.models.lvol_model import LVol
from simplyblock_core.models.nvme_device import JMDevice, NVMeDevice
from simplyblock_core.models.pool import Pool
from simplyblock_core.models.storage_node import StorageNode
from simplyblock_core.rpc_client import RPCClient, RPCRemoteError

FIRST_SITE = "site-a"
SECOND_SITE = "site-b"
_order = iter(range(1, 1000000))


@pytest.fixture()
def db():
    return DBController()


# ---------------------------------------------------------------------------
# RPC and side-effect mocks
# ---------------------------------------------------------------------------

class _Rpcs(dict):
    """One RPC mock per node id: nothing built yet, no leadership anywhere.
    Spec'd on RPCClient, so a method the client lacks fails the test.

    ``fence``, when a test's environment sets it (``env``), also receives
    every port fence a node's client sends, as ``fence(node, port,
    block=..., is_reject=...)`` with the node object the caller held; the RPC
    mock still records the call."""

    fence = None

    def client(self, node):
        rpc = self[node.get_id()]
        fence = self.fence
        if fence is not None:
            rpc.nvmf_port_block.side_effect = (
                lambda port, is_reject=False: fence(node, port, block=True, is_reject=is_reject))
            rpc.nvmf_port_unblock.side_effect = lambda port: fence(node, port, block=False)
        return rpc

    def __missing__(self, node_id):
        rpc = create_autospec(RPCClient, instance=True, name=f"rpc-{node_id}")
        rpc.bdev_get.return_value = None
        rpc.jc_suspend_compression.return_value = True
        rpc.jc_compression_get_status.return_value = False
        rpc.bdev_distrib_check_inflight_io.return_value = False
        rpc.get_lvstore.return_value = {"lvs leadership": False}
        # instance attributes, which the spec does not carry (the restart
        # evicts the node's pooled RPC sessions by them)
        rpc.host, rpc.port = f"{node_id}-host", 8080
        self[node_id] = rpc
        return rpc

    def lead(self, node):
        self[node.get_id()].get_lvstore.return_value = {"lvs leadership": True}


@pytest.fixture()
def rpcs():
    rpcs = _Rpcs()
    with patch.object(StorageNode, "rpc_client", autospec=True,
                      side_effect=lambda self, *args, **kwargs: rpcs.client(self)):
        yield rpcs


@pytest.fixture()
def hub():
    """The hublvol side effects of every node, recorded (self is the node)."""
    names = ("connect_to_hublvol", "create_hublvol", "create_transfer_hublvol",
             "create_secondary_hublvol", "add_hublvol_failover_path", "prestage_hublvol_subsystem",
             "recreate_hublvol")
    with ExitStack() as stack:
        yield {name: stack.enter_context(patch.object(StorageNode, name, autospec=True, return_value=True))
               for name in names}


@pytest.fixture()
def adopt():
    with patch.object(StorageNode, "adopt_hublvol", autospec=True, return_value="nqn") as m:
        yield m


class _Env:
    def __init__(self):
        self.down: set = set()
        #: Every port fence, ``(node, port, block=..., is_reject=...)``.
        self.set_port = MagicMock(name="set_port")
        self.set_node_status = MagicMock(name="set_node_status")

    def route_fences(self, request):
        """Record the fences of the test's ``rpcs`` mocks in ``set_port``."""
        if "rpcs" in request.fixturenames:
            request.getfixturevalue("rpcs").fence = self.set_port

    def blocked(self):
        """Node ids port-blocked, in order."""
        return [c.args[0].get_id() for c in self.set_port.call_args_list if c.kwargs.get("block")]

    def unblocked(self):
        return [c.args[0].get_id() for c in self.set_port.call_args_list if not c.kwargs.get("block")]


@pytest.fixture()
def env(request):
    """The restart / rebuild environment: remote device connects, the map
    push, events and the node status writes are mocked; a node in
    ``env.down`` is a disconnected peer."""
    e = _Env()
    e.route_fences(request)
    with patch.object(ops, "_connect_to_remote_devs", return_value=[]), \
            patch.object(ops, "_connect_to_remote_jm_devs", return_value=[]), \
            patch.object(ops.distr_controller, "send_cluster_map_to_distr", return_value=True), \
            patch.object(ops, "_check_peer_disconnected",
                         side_effect=lambda node, lvs_peer_ids=None, fresh=False: node.get_id() in e.down), \
            patch.object(ops, "tcp_ports_events"), \
            patch.object(ops, "storage_events"), \
            patch.object(ops, "set_node_status", e.set_node_status), \
            patch.object(ops.constants, "NON_LEADER_BLOCK_QUIESCE_SEC", 0), \
            patch.object(StorageNode, "client", autospec=True), \
            patch("simplyblock_core.utils.hublvol_reconnect.HublvolReconnectCoordinator"):
        yield e


@pytest.fixture()
def no_rpc():
    with patch.object(StorageNode, "rpc_client", autospec=True,
                      side_effect=AssertionError("no RPC may run")):
        yield


@pytest.fixture()
def web_client():
    from simplyblock_web.api.v2._auth import verify_api_token
    from simplyblock_web.app import app
    app.dependency_overrides[verify_api_token] = lambda: None
    yield TestClient(app, raise_server_exceptions=False)
    app.dependency_overrides.pop(verify_api_token, None)


# ---------------------------------------------------------------------------
# seeding
# ---------------------------------------------------------------------------

def _seed_cluster(db, *, ftt=2, **fields):
    """An active HA cluster; ``fields`` are set on the record as given."""
    cluster = Cluster()
    cluster.uuid = str(uuid.uuid4())
    cluster.nqn = f"nqn.2023-02.io.simplyblock:{cluster.uuid}"
    cluster.status = Cluster.STATUS_ACTIVE
    cluster.ha_type = "ha"
    cluster.max_fault_tolerance = ftt
    cluster.distr_ndcs = 1
    cluster.distr_npcs = 1
    for key, value in fields.items():
        setattr(cluster, key, value)
    cluster.write_to_db(db.kv_store)
    return cluster


def _seed_node(db, cluster, name, site, *, status=StorageNode.STATUS_ONLINE, **fields):
    """An online node with one JM and one device; ``site`` "" on a plain
    cluster."""
    node = StorageNode()
    node.uuid = f"{name}-{uuid.uuid4().hex[:8]}"
    node.cluster_id = cluster.get_id()
    node.site = site
    node.mgmt_ip = f"10.{3 if site != SECOND_SITE else 4}.{next(_order) % 250}.{next(_order) % 250 + 1}"
    node.status = status
    node.enable_ha_jm = True
    node.ha_jm_count = 3
    node.number_of_distribs = 2
    jm = JMDevice()
    jm.uuid = f"jm-{node.uuid}"
    jm.node_id = node.uuid
    jm.jm_bdev = f"jm_{node.uuid}"
    jm.status = JMDevice.STATUS_ONLINE
    node.jm_device = jm
    dev = NVMeDevice()
    dev.uuid = str(uuid.uuid4())
    dev.node_id = node.uuid
    dev.status = NVMeDevice.STATUS_ONLINE
    dev.size = 10 * 1024 ** 3
    dev.cluster_device_order = next(_order)
    dev.alceml_bdev = f"alceml_{dev.uuid}"
    node.nvme_devices = [dev]
    for key, value in fields.items():
        setattr(node, key, value)
    node.write_to_db(db.kv_store)
    return node


def _update(db, node, **fields):
    fresh = db.get_storage_node_by_id(node.get_id())
    for key, value in fields.items():
        setattr(fresh, key, value)
    fresh.write_to_db(db.kv_store)
    return fresh


def _fresh(db, node):
    return db.get_storage_node_by_id(node.get_id())


def _sites(db, cluster, per_site=3, *, sited=True, **kwargs):
    """Nodes a0.. and b0..: on FIRST_SITE / SECOND_SITE, or without a site
    (``sited=False``, a plain cluster)."""
    first, second = (FIRST_SITE, SECOND_SITE) if sited else ("", "")
    a = [_seed_node(db, cluster, f"a{i}", first, **kwargs) for i in range(per_site)]
    b = [_seed_node(db, cluster, f"b{i}", second, **kwargs) for i in range(per_site)]
    return a, b


def _distrib_params(name, jm_vuid, vuid):
    """The params a distrib's stack entry carries (create_lvstore's)."""
    return {"name": name, "jm_vuid": jm_vuid, "vuid": vuid, "ndcs": 1, "npcs": 1,
            "num_blocks": 262144, "block_size": 4096, "chunk_size": 4096, "pba_page_size": 2097152}


def _stack(lvs_id):
    return [
        {"type": "bdev_distr", "name": f"distrib_{lvs_id}1",
         "params": _distrib_params(f"distrib_{lvs_id}1", lvs_id, lvs_id * 10 + 1)},
        {"type": "bdev_distr", "name": f"distrib_{lvs_id}2",
         "params": _distrib_params(f"distrib_{lvs_id}2", lvs_id, lvs_id * 10 + 2)},
        {"type": "bdev_raid", "name": f"raid0_{lvs_id}",
         "params": {"name": f"raid0_{lvs_id}", "strip_size_kb": 64},
         "distribs_list": [f"distrib_{lvs_id}1", f"distrib_{lvs_id}2"]},
        {"type": "bdev_lvstore", "name": f"LVS_{lvs_id}", "params": {"name": f"LVS_{lvs_id}"}},
    ]


def _make_owner(db, owner, members, *, lvs_id, ftt=2, built=True):
    """``owner`` owns an LVS whose secondary and tertiary (FTT1: secondary
    only) are the other nodes of ``members``; its journal copies are theirs.
    With ``built`` the LVS exists (stack, ports, lvstore_status ready)."""
    local = [n for n in members if n.get_id() != owner.get_id()]
    peers = local[:2] if ftt >= 2 else local[:1]
    fields = {
        "secondary_node_id": local[0].get_id(),
        "tertiary_node_id": local[1].get_id() if ftt >= 2 else "",
        "jm_ids": [n.jm_device.get_id() for n in peers],
    }
    if built:
        port = 4400 + lvs_id * 2
        fields.update(lvstore=f"LVS_{lvs_id}", raid=f"raid0_{lvs_id}", jm_vuid=lvs_id,
                      lvstore_stack=_stack(lvs_id), lvstore_status="ready", lvol_subsys_port=port,
                      lvstore_ports={f"LVS_{lvs_id}": {"lvol_subsys_port": port, "hublvol_port": port + 1}},
                      hublvol=HubLVol({"nvmf_port": port + 1, "uuid": f"hub-{lvs_id}",
                                       "nqn": f"nqn.hub.{lvs_id}", "bdev_name": f"LVS_{lvs_id}/hublvol",
                                       "model_number": "m", "nguid": "0" * 32}))
    owner = _update(db, owner, **fields)
    _update(db, local[0], lvstore_stack_secondary=owner.get_id())
    if ftt >= 2:
        _update(db, local[1], lvstore_stack_tertiary=owner.get_id())
    return owner


def _one_owner_layout(db, *, sited=True, **cluster_fields):
    """a0 owns LVS_1 over a0 a1 a2; b0 b1 b2 host nothing."""
    cluster = _seed_cluster(db, **cluster_fields)
    a, b = _sites(db, cluster, sited=sited)
    return cluster, a, b, _make_owner(db, a[0], a, lvs_id=1)


def _two_owner_layout(db, *, ftt=2, sited=True, **cluster_fields):
    """a0 owns LVS_1 over a0 a1 a2, b0 owns LVS_2 over b0 b1 b2."""
    cluster = _seed_cluster(db, ftt=ftt, **cluster_fields)
    a, b = _sites(db, cluster, sited=sited)
    owner_a = _make_owner(db, a[0], a, lvs_id=1, ftt=ftt)
    owner_b = _make_owner(db, b[0], b, lvs_id=2, ftt=ftt)
    return cluster, a, b, owner_a, owner_b


# ---------------------------------------------------------------------------
# reading the mocks
# ---------------------------------------------------------------------------

def _roles(rpc):
    return [c.kwargs["role"] for c in rpc.bdev_lvol_set_lvs_opts.call_args_list]


def _hub_callers(hub, name):
    return [c.args[0].get_id() for c in hub[name].call_args_list]


def _took_leadership(rpc):
    return any(c.kwargs.get("leader") for c in rpc.bdev_lvol_set_leader.call_args_list)


def _grant_takes(rpcs, node):
    """A set_leader(True) on ``node`` makes it report the leadership."""
    rpc = rpcs[node.get_id()]

    def _set_leader(lvs_name, leader=False, **kwargs):
        if leader:
            rpc.get_lvstore.return_value = {"lvs leadership": True}
        return True
    rpc.bdev_lvol_set_leader.side_effect = _set_leader


def _goes_silent(rpcs, node, answer):
    """``node`` stops answering the leadership probe: it raises ``answer`` or
    returns it (None: no lvstore)."""
    probe = rpcs[node.get_id()].get_lvstore
    if isinstance(answer, Exception):
        probe.side_effect = answer
    else:
        probe.return_value = answer


# ---------------------------------------------------------------------------
# restart
# ---------------------------------------------------------------------------

def _restart(db, node):
    """Restart dispatch of ``node``; its own LVS (Step 1) is mocked."""
    with patch.object(ops, "recreate_lvstore", return_value=True) as own:
        ret = ops.recreate_all_lvstores(_fresh(db, node))
    assert all("lvs_primary" not in c.kwargs for c in own.call_args_list), "took over an LVS"
    return ret


def _restart_for_real(db, node):
    """Restart dispatch of ``node`` with every rebuild real. Returns the
    outcome and the leader rebuilds the dispatch ran, as ``(node id, owner
    id)``. The one call answered here is Step 1 of a node that owns no LVS:
    the layouts have such nodes, a cluster does not."""
    real = ops.recreate_lvstore
    leader_rebuilds = []

    def _rebuild(snode, force=False, lvs_primary=None, activation_mode=False):
        if lvs_primary is None and not snode.lvstore:
            return True
        leader_rebuilds.append((snode.get_id(), (lvs_primary or snode).get_id()))
        return real(snode, force=force, lvs_primary=lvs_primary, activation_mode=activation_mode)

    with patch.object(ops, "recreate_lvstore", side_effect=_rebuild):
        return ops.recreate_all_lvstores(_fresh(db, node)), leader_rebuilds


# ---------------------------------------------------------------------------
# volumes
# ---------------------------------------------------------------------------

def _nic(ip):
    nic = IFace()
    nic.ip4_address = ip
    nic.trtype = "TCP"
    return nic


def _layout(db, *, ftt=2, nics=1, sited=True, **cluster_fields):
    """a0 owns LVS_1 over a0 a1 a2 (FTT1: a0 a1); b0 b1 b2 host nothing.
    Every node has data NICs; the owner's secondary and tertiary serve the LVS
    on its port as well."""
    cluster = _seed_cluster(db, ftt=ftt, **cluster_fields)
    a, b = _sites(db, cluster, sited=sited)
    owner = _make_owner(db, a[0], a, lvs_id=1, ftt=ftt)
    ports = dict(owner.lvstore_ports)
    peers = {owner.secondary_node_id, owner.tertiary_node_id} - {""}
    for node in (*a, *b):
        fields = {"data_nics": [_nic(f"{node.mgmt_ip}{'' if i == 0 else f'.{i}'}")
                                for i in range(nics)],
                  "max_lvol": 100}
        if node.get_id() in peers:
            fields["lvstore_ports"] = ports
        _update(db, node, **fields)
    return cluster, [_fresh(db, n) for n in a], [_fresh(db, n) for n in b], _fresh(db, owner)


def _pool(db, cluster):
    pool = Pool()
    pool.uuid = str(uuid.uuid4())
    pool.pool_name = f"pool-{pool.uuid[:8]}"
    pool.cluster_id = cluster.get_id()
    pool.status = Pool.STATUS_ACTIVE
    pool.write_to_db(db.kv_store)
    return pool


def _volume(db, cluster, owner, pool, *, nqn=None, namespaced=False, ns_id=0, nodes=None,
            status=LVol.STATUS_ONLINE):
    lv = LVol()
    lv.uuid = str(uuid.uuid4())
    lv.lvol_name = f"vol-{lv.uuid[:8]}"
    lv.place_in_pool(pool)
    lv.node_id = owner.get_id()
    lv.hostname = owner.hostname
    lv.lvs_name = owner.lvstore
    lv.lvol_bdev = f"LVOL_{lv.uuid[:8]}"
    lv.top_bdev = f"{owner.lvstore}/{lv.lvol_bdev}"
    lv.base_bdev = lv.top_bdev
    lv.lvol_uuid = lv.uuid
    lv.guid = "0" * 16
    lv.ha_type = "ha"
    lv.fabric = "tcp"
    lv.size = 1024 ** 3
    lv.nqn = nqn or f"{cluster.nqn}:lvol:{lv.uuid}"
    lv.namespace = "shared" if namespaced else ""
    lv.max_namespace_per_subsys = 32 if namespaced else 1
    lv.ns_id = ns_id
    lv.status = status
    lv.nodes = nodes if nodes is not None else [owner.get_id()] + lvol_controller.role_secondary_ids(owner)
    lv.write_to_db(db.kv_store)
    return lv


def _ip(node, i=0):
    return node.data_nics[i].ip4_address


def _ana_calls(rpc, nqn):
    """(anagrpid, ana) of every group state set for ``nqn``."""
    return [(c.kwargs.get("anagrpid"), c.kwargs.get("ana"))
            for c in rpc.nvmf_subsystem_listener_set_ana_state.call_args_list if c.args[0] == nqn]


def _states_by_node(rpcs, nodes, nqn):
    return {n.get_id(): _ana_calls(rpcs[n.get_id()], nqn) for n in nodes}


# ---------------------------------------------------------------------------
# a stateful nvmf target
# ---------------------------------------------------------------------------

class FakeSpdk:
    """The nvmf state of one node: subsystems, namespaces, listeners (created
    with a listener-wide ANA state) and the per-group ANA state set later.
    Every other RPC is a MagicMock; a method RPCClient lacks is refused."""

    def __init__(self, node_id):
        self.node_id = node_id
        self.subsystems: dict = {}
        self.default: dict = {}   # (nqn, ip) -> state the listener was created with
        self.groups: dict = {}    # (nqn, ip, nsid) -> state set per group
        self.fail_probe = False
        self.others: dict = {}

    def __getattr__(self, name):
        if name.startswith("__") or not callable(getattr(RPCClient, name, None)):
            raise AttributeError(name)
        return self.others.setdefault(name, MagicMock(name=f"{self.node_id}.{name}"))

    # subsystems / namespaces
    def subsystem_get(self, nqn):
        if self.fail_probe:
            raise RuntimeError("probe failed")
        sub = self.subsystems.get(nqn)
        return copy.deepcopy(sub) if sub else None

    def subsystem_create(self, nqn, serial_number, model_number, min_cntlid=1, max_namespaces=32,
                         allow_any_host=True):
        self.subsystems.setdefault(nqn, {"nqn": nqn, "min_cntlid": min_cntlid, "namespaces": [],
                                         "listen_addresses": []})
        return True

    def nvmf_subsystem_add_ns2(self, nqn, dev_name, uuid=None, nguid=None, nsid=None, eui64=None,
                               idempotent=True):
        sub = self.subsystems.get(nqn)
        if sub is None:
            raise RPCRemoteError(message="no subsystem", code=-32602)
        nsid = nsid or max((n["nsid"] for n in sub["namespaces"]), default=0) + 1
        sub["namespaces"].append({"nsid": nsid, "uuid": uuid, "bdev_name": dev_name})
        return nsid

    def nvmf_subsystem_add_ns(self, nqn, dev_name, uuid=None, nguid=None, nsid=None, eui64=None,
                              idempotent=True):
        sub = self.subsystems.get(nqn)
        if sub is not None and nsid and any(n["nsid"] == nsid for n in sub["namespaces"]):
            return nsid     # idempotent re-add
        try:
            return self.nvmf_subsystem_add_ns2(nqn, dev_name, uuid, nguid, nsid)
        except RPCRemoteError:
            return None

    def nvmf_subsystem_remove_ns(self, nqn, nsid):
        sub = self.subsystems.get(nqn)
        if sub:
            sub["namespaces"] = [n for n in sub["namespaces"] if n["nsid"] != nsid]
        return True

    # listeners
    def _add_listener(self, nqn, trtype, ip, port, state):
        sub = self.subsystems.get(nqn)
        if sub is None:
            return False
        if any(la["traddr"] == ip and la["trsvcid"] == str(port) for la in sub["listen_addresses"]):
            return False
        sub["listen_addresses"].append({"trtype": trtype, "traddr": ip, "trsvcid": str(port)})
        self.default[(nqn, ip)] = state or "optimized"
        return True

    def listeners_create(self, nqn, trtype, traddr, trsvcid, ana_state=None):
        return self._add_listener(nqn, trtype, traddr, trsvcid, ana_state) or None

    def listeners_del(self, nqn, trtype, traddr, trsvcid):
        sub = self.subsystems.get(nqn)
        if sub:
            sub["listen_addresses"] = [la for la in sub["listen_addresses"] if la["traddr"] != traddr]
        return True

    def nvmf_subsystem_listener_set_ana_state(self, nqn, ip, port, trtype="TCP", is_optimized=True,
                                              ana=None, anagrpid=None):
        sub = self.subsystems.get(nqn)
        if not sub or not any(la["traddr"] == ip for la in sub["listen_addresses"]):
            return False
        self.groups[(nqn, ip, anagrpid)] = ana
        return True

    def bdev_get(self, name):
        return {"name": name, "uuid": "bdev-uuid", "driver_specific": {"lvol": {"blobid": 7}}}

    def listeners_list(self, nqn):
        """nvmf_subsystem_get_listeners: every listener with the state of
        each ANA group (group id = nsid), as SPDK dumps it."""
        sub = self.subsystems.get(nqn)
        if sub is None:
            return None
        top = max((n["nsid"] for n in sub["namespaces"]), default=0)
        return [{"address": dict(la),
                 "ana_states": [{"ana_group": g, "ana_state": self.state(nqn, la["traddr"], g)}
                                for g in range(1, top + 1)]}
                for la in sub["listen_addresses"]]

    # reading back
    def state(self, nqn, ip, nsid):
        """What a host sees for namespace ``nsid`` through listener ``ip``."""
        if (nqn, ip, nsid) in self.groups:
            return self.groups[(nqn, ip, nsid)]
        return self.default.get((nqn, ip))


class _Targets(dict):
    def __missing__(self, node_id):
        self[node_id] = FakeSpdk(node_id)
        return self[node_id]


@pytest.fixture()
def spdk():
    targets = _Targets()
    with patch.object(StorageNode, "rpc_client", autospec=True,
                      side_effect=lambda self, *args, **kwargs: targets[self.get_id()]), \
            patch.object(lvol_controller, "_create_bdev_stack", return_value=(True, None)):
        yield targets


def _register_everywhere(db, lvol, leader, members):
    """The create sequence of add_lvol_ha: the leader, then every other path."""
    bdev, err = lvol_controller.add_lvol_on_node(lvol, leader)
    assert err is None, err
    for member in members:
        if member.get_id() == leader.get_id():
            continue
        _, err = lvol_controller.add_lvol_on_node(
            lvol, member, is_primary=False,
            secondary_index=lvol_controller._lvol_secondary_index(lvol, member))
        assert err is None, err
    return bdev
