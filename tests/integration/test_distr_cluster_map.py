"""The distrib cluster map of a plain cluster and the senders that push it,
against the real FoundationDB: one map for every distrib of a node, sent as
one broadcast without a distrib name. Storage nodes (RPC) are mocked; the
database never is.
"""
import uuid
from unittest.mock import MagicMock, patch

import pytest

from simplyblock_core import distr_controller
from simplyblock_core.db_controller import DBController
from simplyblock_core.models.cluster import Cluster
from simplyblock_core.models.nvme_device import NVMeDevice
from simplyblock_core.models.storage_node import StorageNode

_order = iter(range(1, 100000))


@pytest.fixture()
def db():
    return DBController()


@pytest.fixture()
def rpcs():
    rpcs: dict = {}

    def _rpc(self, **kwargs):
        return rpcs.setdefault(self.get_id(), MagicMock(name=f"rpc-{self.get_id()}"))

    with patch.object(StorageNode, "rpc_client", autospec=True, side_effect=_rpc):
        yield rpcs


def _seed_cluster(db):
    cluster = Cluster()
    cluster.uuid = str(uuid.uuid4())
    cluster.status = Cluster.STATUS_ACTIVE
    cluster.ha_type = "ha"
    cluster.write_to_db(db.kv_store)
    return cluster


def _device(node_id):
    dev = NVMeDevice()
    dev.uuid = str(uuid.uuid4())
    dev.node_id = node_id
    dev.status = NVMeDevice.STATUS_ONLINE
    dev.size = 10 * 1024 ** 3
    dev.cluster_device_order = next(_order)
    dev.alceml_bdev = f"alceml_{dev.uuid}"
    return dev


def _seed_node(db, cluster, name, *, distribs=()):
    node = StorageNode()
    node.uuid = f"{name}-{uuid.uuid4().hex[:8]}"
    node.cluster_id = cluster.get_id()
    node.status = StorageNode.STATUS_ONLINE
    node.nvme_devices = [_device(node.uuid)]
    node.lvstore_stack = [{"type": "bdev_distr", "name": d, "params": {}} for d in distribs]
    node.write_to_db(db.kv_store)
    return node


class TestPlainClusterMap:

    def test_map_lists_every_node_and_its_bucket(self, db):
        cluster = _seed_cluster(db)
        nodes = [_seed_node(db, cluster, f"n{i}") for i in range(3)]
        cl_map = distr_controller.get_distr_cluster_map(nodes, nodes[0])
        assert cl_map["name"] == ""
        assert cl_map["UUID_node_target"] == nodes[0].get_id()
        assert list(cl_map["map_cluster"]) == [n.get_id() for n in nodes]
        assert len(cl_map["map_prob"]) == len(nodes)
        for node, bucket in zip(nodes, cl_map["map_prob"]):
            [device] = node.nvme_devices
            entry = cl_map["map_cluster"][node.get_id()]
            assert set(entry["devices"]) == {device.cluster_device_order}
            assert bucket["items"] == [{"weight": bucket["weight"], "id": device.cluster_device_order}]
        # one map for the whole cluster: no node or bucket is flagged as a zone of its own
        assert all("replica" not in entry for entry in cl_map["map_cluster"].values())
        assert all("replica" not in bucket for bucket in cl_map["map_prob"])


class TestPlainClusterSenders:

    def test_one_broadcast_without_name(self, db, rpcs):
        cluster = _seed_cluster(db)
        nodes = [_seed_node(db, cluster, f"n{i}", distribs=[f"d_{i}"]) for i in range(3)]
        target, new = nodes[0], nodes[1]
        assert distr_controller.send_cluster_map_to_node(target) is True
        rpc = rpcs[target.get_id()]
        rpc.distr_send_cluster_map.assert_called_once()
        assert rpc.distr_send_cluster_map.call_args.args[0]["name"] == ""
        assert distr_controller.send_cluster_map_add_node(new, target) is True
        rpc.distr_add_nodes.assert_called_once()
        assert rpc.distr_add_nodes.call_args.kwargs == {}
        assert distr_controller.send_cluster_map_add_device(new.nvme_devices[0], target) is True
        rpc.distr_add_devices.assert_called_once()
        assert rpc.distr_add_devices.call_args.kwargs == {}
