"""The journal of an LVS on a plain cluster, against the real FoundationDB:
the JM copies get_sorted_ha_jms picks, their names on the node that runs the
distribs (get_node_jm_names), and the distrib creation that hands them to the
data plane. Storage nodes (RPC) are mocked; the database never is.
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


def _seed_cluster(db):
    cluster = Cluster()
    cluster.uuid = str(uuid.uuid4())
    cluster.status = Cluster.STATUS_ACTIVE
    cluster.ha_type = "ha"
    cluster.max_fault_tolerance = 1
    cluster.distr_ndcs = 1
    cluster.distr_npcs = 1
    cluster.write_to_db(db.kv_store)
    return cluster


def _seed_node(db, cluster, name, *, ha_jm_count=3):
    """A node without a site with an online JM; ``name`` makes ids, hosts and
    JM names readable."""
    node = StorageNode()
    node.uuid = f"{name}-{uuid.uuid4().hex[:8]}"
    node.cluster_id = cluster.get_id()
    node.mgmt_ip = unique_ip(node.uuid)
    node.status = StorageNode.STATUS_ONLINE
    node.enable_ha_jm = True
    node.ha_jm_count = ha_jm_count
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


class TestJournalNames:

    def test_names_are_cut_to_ha_jm_count(self, db):
        owner, nodes = _owner_with_journal(db, count=4)
        jm = ops.get_node_jm_names(owner)
        assert jm.names == [owner.jm_device.jm_bdev, f"remote_jm_{nodes[1].get_id()}n1",
                            f"remote_jm_{nodes[2].get_id()}n1"]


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
