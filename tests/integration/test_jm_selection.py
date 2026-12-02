"""The journal of an LVS, against the real FoundationDB: the JM copies
get_sorted_ha_jms picks on a plain cluster, their names on the node that runs
the distribs (get_node_jm_names, bounded to ``ha_jm_count`` on a plain and on
a stretched cluster), the members a deleted vuid's cleanup offers back to JC,
and the distrib creation that hands the names to the data plane. Storage nodes
(RPC) are mocked; the database never is.
"""
import uuid
from unittest.mock import create_autospec, patch

import pytest

from simplyblock_core import storage_node_ops as ops
from simplyblock_core.models.cluster import Cluster
from simplyblock_core.models.nvme_device import JMDevice
from simplyblock_core.models.storage_node import StorageNode
from simplyblock_core.rpc_client import RPCClient, RPCRemoteError
from tests._mocks import unique_ip
from tests.integration import stretched_layout as layout

db = layout.db

FIRST_SITE, SECOND_SITE = layout.FIRST_SITE, layout.SECOND_SITE
SITE_FD = {FIRST_SITE: 0, SECOND_SITE: 1}


class _Rpcs(dict):
    """One RPC mock per node id, created on first use."""

    def __missing__(self, node_id):
        rpc = create_autospec(RPCClient, instance=True, name=f"rpc-{node_id}")
        rpc.bdev_get.side_effect = lambda name: {"name": name}
        self[node_id] = rpc
        return rpc


@pytest.fixture()
def rpcs():
    rpcs = _Rpcs()
    with patch.object(StorageNode, "rpc_client", autospec=True,
                      side_effect=lambda self, **kwargs: rpcs[self.get_id()]):
        yield rpcs


def _seed_cluster(db, *, stretched=False):
    """A plain 1+1 cluster, or with ``stretched`` the site-bound 1+1 layout of
    a stretched control plane (failure domains on, a failure domain per site)."""
    cluster = Cluster()
    cluster.uuid = str(uuid.uuid4())
    cluster.status = Cluster.STATUS_ACTIVE
    cluster.ha_type = "ha"
    cluster.max_fault_tolerance = 1
    cluster.distr_ndcs = 1
    cluster.distr_npcs = 1
    if stretched:
        cluster.stretched_control_plane = True
        cluster.enable_failure_domain = True
        cluster.leader_site = FIRST_SITE
    cluster.write_to_db(db.kv_store)
    return cluster


def _seed_node(db, cluster, name, *, ha_jm_count=3, site=""):
    """A node with an online JM, on ``site`` (its failure domain on a
    stretched cluster) or without one; ``name`` makes ids, hosts and JM names
    readable."""
    node = StorageNode()
    node.uuid = f"{name}-{uuid.uuid4().hex[:8]}"
    node.cluster_id = cluster.get_id()
    node.mgmt_ip = unique_ip(node.uuid)
    node.status = StorageNode.STATUS_ONLINE
    node.enable_ha_jm = True
    node.ha_jm_count = ha_jm_count
    if site:
        node.site = site
        node.failure_domain = SITE_FD[site]
    dev = JMDevice()
    dev.uuid = f"jm-{node.uuid}"
    dev.node_id = node.uuid
    dev.jm_bdev = f"jm_{node.uuid}"
    dev.status = JMDevice.STATUS_ONLINE
    node.jm_device = dev
    node.write_to_db(db.kv_store)
    return node


def _jm(node):
    return node.jm_device.get_id()


def _owner_with_journal(db, count=3):
    """n1 owns the journal: its own JM plus the JMs of n2.. as ``jm_ids``."""
    cluster = _seed_cluster(db)
    nodes = [_seed_node(db, cluster, f"n{i}") for i in range(1, count + 1)]
    owner = nodes[0]
    owner.jm_ids = [_jm(n) for n in nodes[1:]]
    owner.write_to_db(db.kv_store)
    return owner, nodes


class TestJournalCopies:

    def test_plain_cluster_picks_two_foreign_jms(self, db):
        cluster = _seed_cluster(db)
        nodes = [_seed_node(db, cluster, f"n{i}") for i in range(1, 5)]
        picked = ops.get_sorted_ha_jms(nodes[0])
        assert len(picked) == 2 and _jm(nodes[0]) not in picked


def _bdev(node):
    return node.jm_device.jm_bdev


def _stretched_owner_with_long_journal(db):
    """Owner a1 on the first site with ``ha_jm_count`` 4 and five foreign JMs
    in ``jm_ids``, the sites interleaved (b1, a2, b2, a3, b3) - a list longer
    than the journal, as the expansion's union of two nodes' ``jm_ids``
    leaves it. Every node journals 4 copies, the minimum with failure
    domains."""
    cluster = _seed_cluster(db, stretched=True)
    a = {i: _seed_node(db, cluster, f"a{i}", ha_jm_count=4, site=FIRST_SITE) for i in (1, 2, 3)}
    b = {i: _seed_node(db, cluster, f"b{i}", ha_jm_count=4, site=SECOND_SITE) for i in (1, 2, 3)}
    owner = a[1]
    owner.jm_vuid = 7
    owner.jm_ids = [_jm(n) for n in (b[1], a[2], b[2], a[3], b[3])]
    owner.write_to_db(db.kv_store)
    return owner, a, b


class TestJournalNames:

    def test_names_are_cut_to_ha_jm_count(self, db):
        owner, nodes = _owner_with_journal(db, count=4)
        assert ops.get_node_jm_names(owner) == [owner.jm_device.jm_bdev, f"remote_jm_{nodes[1].get_id()}n1",
                                                f"remote_jm_{nodes[2].get_id()}n1"]

    def test_stretched_names_are_cut_to_ha_jm_count(self, db):
        owner, a, b = _stretched_owner_with_long_journal(db)
        assert ops.get_node_jm_names(owner) == [
            _bdev(owner), f"remote_xs_{_bdev(b[1])}n1", f"remote_{_bdev(a[2])}n1", f"remote_xs_{_bdev(b[2])}n1"]

    def test_replica_names_are_cut_to_owners_count(self, db):
        owner, a, b = _stretched_owner_with_long_journal(db)
        # A replica host whose own journal is shorter: the owner's journal
        # keeps the owner's count. The host is read back and never stored.
        host = db.get_storage_node_by_id(b[1].get_id())
        host.ha_jm_count = 3
        assert ops.get_node_jm_names(owner, remote_node=host) == [
            f"remote_xs_{_bdev(owner)}n1", _bdev(b[1]), f"remote_xs_{_bdev(a[2])}n1", f"remote_{_bdev(b[2])}n1"]


class TestDeletedVuidCleanup:

    def _released(self, rpcs, host):
        return [c.args[0] for c in rpcs[host.get_id()].jc_remove_jm.call_args_list]

    def test_stretched_host_offers_every_member(self, db, rpcs):
        # A site-bearing stack can open members beyond the creation limit.
        # Cleanup includes those members when the vuid is deleted.
        owner, a, b = _stretched_owner_with_long_journal(db)
        ops._release_jm_contexts_of_deleted_vuid(b[1], owner)
        released = self._released(rpcs, b[1])
        assert sorted(released) == sorted([
            f"remote_xs_{_bdev(owner)}n1", f"remote_xs_{_bdev(a[2])}n1", f"remote_{_bdev(b[2])}n1",
            f"remote_xs_{_bdev(a[3])}n1", f"remote_{_bdev(b[3])}n1"])
        assert _bdev(b[1]) not in released

    def test_plain_host_offers_bounded_journal(self, db, rpcs):
        cluster = _seed_cluster(db)
        nodes = [_seed_node(db, cluster, f"n{i}") for i in range(1, 5)]
        owner = nodes[0]
        owner.jm_vuid = 7
        owner.jm_ids = [_jm(n) for n in nodes[1:]]
        owner.write_to_db(db.kv_store)
        host = nodes[1]
        ops._release_jm_contexts_of_deleted_vuid(host, owner)
        # owner's journal on host: owner's JM, host's own, n3 (ha_jm_count 3); n4 is not a member
        assert sorted(self._released(rpcs, host)) == sorted([
            f"remote_{_bdev(owner)}n1", f"remote_{_bdev(nodes[2])}n1"])


def _distr_stack():
    return [{"type": "bdev_distr", "name": "distrib_1",
             "params": layout._distrib_params("distrib_1", 7, 11)}]


class TestDistribCreation:

    def test_rejected_map_push_is_retried(self, db, rpcs):
        # a JSON-RPC error of the push raises; send_cluster_map_to_distr reads it as False
        owner, _ = _owner_with_journal(db)
        rpc = rpcs[owner.get_id()]
        rpc.bdev_get.side_effect = lambda name: None
        rpc.distr_send_cluster_map.side_effect = [RPCRemoteError(message="stale map", code=-22), True]
        with patch.object(ops.time, "sleep"):
            ok, err = ops._create_bdev_stack(owner, _distr_stack())
        assert ok is True, err
        assert rpc.bdev_distrib_create.call_count == 2
        assert [c.args[0]["name"] for c in rpc.distr_send_cluster_map.call_args_list] == ["distrib_1"] * 2

    def test_distrib_gets_its_journal_names(self, db, rpcs):
        owner, nodes = _owner_with_journal(db)
        rpcs[owner.get_id()].bdev_get.side_effect = lambda name: None   # nothing exists yet
        with patch.object(ops.distr_controller, "send_cluster_map_to_distr", return_value=True) as push:
            ok, err = ops._create_bdev_stack(owner, _distr_stack())
        assert ok is True, err
        params = rpcs[owner.get_id()].bdev_distrib_create.call_args.kwargs
        assert params["name"] == "distrib_1"
        assert params["jm_vuid"] == 7
        assert params["jm_names"] == [owner.jm_device.jm_bdev, f"remote_jm_{nodes[1].get_id()}n1",
                                      f"remote_jm_{nodes[2].get_id()}n1"]
        assert push.call_args.args[:2] == (owner, "distrib_1")
