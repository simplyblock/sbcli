"""A storage-node restart against the real FoundationDB: whether it rebuilds
the node's lvstores follows the stored cluster status - a serving (active or
degraded) cluster takes the LVS path, a suspended one brings the node back
ONLINE without lvstores - on a plain and on a stretched cluster alike.

The restart runs the real ``_restart_storage_node_impl`` with its boundary
mocked: the node API, the RPC of every node (stretched_layout rpcs), the
device / JM connects and the broadcasts; the node and cluster records, the
restart claim and the status writes are real.
"""
import uuid
from contextlib import ExitStack
from unittest.mock import MagicMock, patch

import pytest

from simplyblock_core import storage_node_ops as ops
from simplyblock_core.controllers import health_controller
from simplyblock_core.models.cluster import Cluster
from simplyblock_core.models.nvme_device import NVMeDevice
from simplyblock_core.models.storage_node import StorageNode
from tests.integration import stretched_layout as layout

ONLINE, OFFLINE = StorageNode.STATUS_ONLINE, StorageNode.STATUS_OFFLINE
_fresh, _update = layout._fresh, layout._update

db = layout.db
rpcs = layout.rpcs


def _cluster(db, status):
    return layout._seed_cluster(db, status=status, cluster_vip="10.0.0.1")


def _restartable(db, node, status=OFFLINE):
    """``node`` as a restart finds it: in ``status``, with a CPU mask and a
    serial number per device (what the device discovery matches on)."""
    fresh = _fresh(db, node)
    fresh.status = status
    fresh.spdk_cpu_mask = "0x3"
    for i, dev in enumerate(fresh.nvme_devices):
        dev.serial_number = f"SN-{fresh.get_id()}-{i}"
    fresh.write_to_db(db.kv_store)
    return fresh


class _Restart:
    """The boundary of _restart_storage_node_impl, each mock by name. The LVS
    path is a tripwire: recreate_all_lvstores answers False (the restart then
    aborts), so a test that expects the LVS path asserts it was taken."""

    def __init__(self):
        self.api = MagicMock(name="node-api")
        self.api.info.return_value = ({
            "memory_details": {"total": 64 << 30, "free": 32 << 30, "huge_total": 8 << 30},
            "spdk_pcie_list": []}, None)
        self.api.spdk_process_start.return_value = (True, None)
        self.api.read_allowed_list.return_value = ([], None)

    @staticmethod
    def _found(rpc, snode, ssds):
        """The device discovery finds the node's devices again (by serial)."""
        out = []
        for db_dev in snode.nvme_devices:
            dev = NVMeDevice()
            dev.uuid = str(uuid.uuid4())
            dev.serial_number = db_dev.serial_number
            dev.nvme_bdev = f"{db_dev.serial_number}n1"
            out.append(dev)
        return out

    def patches(self):
        return {
            "check_api": patch.object(health_controller, "_check_node_api", return_value=True),
            "client": patch.object(StorageNode, "client", autospec=True,
                                   side_effect=lambda node, *args, **kwargs: self.api),
            "stop": patch.object(ops, "ensure_spdk_stopped"),
            "sleep": patch.object(ops.time, "sleep"),
            "discover": patch.object(ops.utils, "addNvmeDevices", side_effect=self._found),
            "prepare": patch.object(ops, "_prepare_cluster_devices_on_restart", return_value=True),
            "connect": patch.object(ops, "_connect_to_remote_devs", return_value=[]),
            "connect_jm": patch.object(ops, "_connect_to_remote_jm_devs", return_value=[]),
            "dev_events": patch.object(ops.distr_controller, "send_dev_status_event"),
            "node_events": patch.object(ops.distr_controller, "send_node_status_event"),
            "maps": patch.object(ops.distr_controller, "send_cluster_map_to_distr", return_value=True),
            "jm_online": patch.object(ops.device_controller, "set_jm_device_state"),
            "device_events": patch.object(ops, "device_events"),
            "storage_events": patch.object(ops, "storage_events"),
            "ana": patch.object(ops, "trigger_ana_failback_for_node"),
            "refresh": patch.object(ops, "_refresh_cluster_maps_after_node_recovery"),
            "migration": patch.object(ops.tasks_controller, "add_device_mig_task_for_node"),
            "reconnect": patch.object(ops, "_reconnect_peers_to_restarted_node", return_value=(set(), set())),
            "coverage": patch.object(ops, "_verify_online_device_coverage", return_value=[]),
            "recreate": patch.object(ops, "recreate_all_lvstores", return_value=False),
            "kill": patch.object(ops, "_kill_spdk_until_dead"),
        }


@pytest.fixture()
def restart():
    r = _Restart()
    with ExitStack() as es:
        for name, p in r.patches().items():
            setattr(r, name, es.enter_context(p))
        yield r


def _took_the_lvs_path(r):
    return r.reconnect.called and r.recreate.called


def test_node_of_a_stretched_cluster_rebuilds_its_lvstores(db, rpcs, restart):
    """3 + 3 nodes on two sites, a0 owning LVS_1 over a0 a1 a2 and b0 owning
    LVS_2 over b0 b1 b2; the nodes of the first site are OFFLINE without
    lvstores. The restart of a1 on the degraded cluster takes the LVS path."""
    cluster = _cluster(db, Cluster.STATUS_DEGRADED)
    a, b = layout._sites(db, cluster)
    layout._make_owner(db, a[0], a, lvs_id=1)
    layout._make_owner(db, b[0], b, lvs_id=2)
    for node in a:
        _update(db, node, status=OFFLINE, lvstore_status="")
    node = _restartable(db, a[1])
    assert ops._restart_storage_node_impl(node.get_id()) is False
    assert _took_the_lvs_path(restart)


class TestRestartByClusterStatus:
    """A restart on a plain cluster follows the stored cluster status alone."""

    def _nodes(self, db, status):
        cluster = _cluster(db, status)
        nodes = [layout._seed_node(db, cluster, f"n{i}", "") for i in range(3)]
        return cluster, nodes

    @pytest.mark.parametrize("status", [Cluster.STATUS_ACTIVE, Cluster.STATUS_DEGRADED])
    def test_serving_cluster_rebuilds_lvstores(self, db, rpcs, restart, status):
        cluster, nodes = self._nodes(db, status)
        node = _restartable(db, nodes[0])
        assert ops._restart_storage_node_impl(node.get_id()) is False
        assert _took_the_lvs_path(restart)

    def test_suspended_cluster_restarts_without_lvstores(self, db, rpcs, restart):
        cluster, nodes = self._nodes(db, Cluster.STATUS_SUSPENDED)
        node = _restartable(db, nodes[0])
        assert ops._restart_storage_node_impl(node.get_id()) is True
        assert (_fresh(db, node).status, _fresh(db, node).lvstore_status) == (ONLINE, "")
        restart.recreate.assert_not_called()
