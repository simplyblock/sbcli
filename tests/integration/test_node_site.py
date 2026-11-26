"""The site of a storage node on add-node, against the real FoundationDB: a
cluster with a stretched control plane needs a well-formed site for every
node and keeps one host on one site; any other cluster refuses a site. The
check runs before any host setup, persists the site with the node's first
write, ends a node-add task with an invalid site, and answers the v2 route
before a task is queued. Storage nodes and every other external side effect
are mocked; the database never is.
"""
import uuid
from unittest.mock import MagicMock, patch

import pytest
from fastapi import FastAPI
from fastapi.testclient import TestClient
from pydantic import SecretStr

import simplyblock_web.api.v2 as v2
import simplyblock_web.api.v2._auth as auth_module
from simplyblock_core import cluster_ops, storage_node_ops
from simplyblock_core.controllers import tasks_controller
from simplyblock_core.models.cluster import Cluster, DeployConfig
from simplyblock_core.models.job_schedule import JobSchedule
from simplyblock_core.models.nvme_device import NVMeDevice
from simplyblock_core.models.storage_node import StorageNode
from simplyblock_core.services import tasks_runner_node_add
from tests.integration import stretched_layout as layout
from tests.integration.task_driver import drive

NODE_ADDR = "10.1.0.10:5000"
HOST_IP = "10.1.0.10"

db = layout.db


# ---------------------------------------------------------------------------
# seeding
# ---------------------------------------------------------------------------

def _seed_cluster(db, *, stretched=False, status=Cluster.STATUS_UNREADY, activated=(), spdk_vcpu_count=0):
    """A docker-mode HA cluster, with a stretched control plane when
    ``stretched``."""
    cluster = Cluster()
    cluster.uuid = str(uuid.uuid4())
    cluster.cluster_name = f"cl-{cluster.uuid[:8]}"
    cluster.nqn = f"nqn.2023-02.io.simplyblock:{cluster.uuid}"
    cluster.status = status
    cluster.ha_type = "ha"
    cluster.stretched_control_plane = stretched
    cluster.distr_ndcs = 1
    cluster.distr_npcs = 1
    cluster.max_fault_tolerance = 1
    cluster.activated_node_ids = list(activated)
    cluster.mode = "docker"
    cluster.cluster_vip = "10.0.0.1"
    cluster.spdk_vcpu_count = spdk_vcpu_count
    cluster.write_to_db(db.kv_store)
    return cluster


def _seed_node(db, cluster, site, *, host=None, status=StorageNode.STATUS_ONLINE):
    node = StorageNode()
    node.uuid = str(uuid.uuid4())
    node.cluster_id = cluster.get_id()
    node.site = site
    node.mgmt_ip = host or f"10.2.{len(site)}.{uuid.uuid4().int % 250 + 1}"
    node.status = status
    device = NVMeDevice()
    device.uuid = str(uuid.uuid4())
    device.status = NVMeDevice.STATUS_ONLINE
    device.size = 10 * 1024 ** 3
    node.nvme_devices = [device]
    node.write_to_db(db.kv_store)
    return node


def _seed_two_sites(db, cluster, per_site=3, *, b_status=StorageNode.STATUS_ONLINE):
    nodes = [_seed_node(db, cluster, layout.FIRST_SITE, host=f"10.3.0.{i}") for i in range(1, per_site + 1)]
    nodes += [_seed_node(db, cluster, layout.SECOND_SITE, host=f"10.4.0.{i}", status=b_status)
              for i in range(1, per_site + 1)]
    return nodes


def _seed_deploy_config(db):
    cfg = DeployConfig()
    cfg.mode = "docker"
    cfg.disable_monitoring = True
    cfg.grafana_endpoint = "http://grafana.example"
    cfg.grafana_secret = SecretStr("graf-secret")
    cfg.db_connection = SecretStr("db-conn")
    cfg.write_to_db(db.kv_store)


def _add_cluster(name, **kwargs):
    params = dict(
        blk_size=4096, page_size_in_blocks=2, cap_warn=80, cap_crit=90, prov_cap_warn=80,
        prov_cap_crit=90, distr_ndcs=1, distr_npcs=1, distr_bs=4096, distr_chunk_bs=4096,
        ha_type="ha", enable_node_affinity=False, qpair_count=4, max_queue_size=128,
        inflight_io_threshold=64, strict_node_anti_affinity=False, is_single_node=False, name=name,
    )
    params.update(kwargs)
    return cluster_ops.add_cluster(**params)


# ---------------------------------------------------------------------------
# add-node
# ---------------------------------------------------------------------------

def _node_config(slot):
    return {
        "isolated": [1 + 4 * slot, 2 + 4 * slot, 3 + 4 * slot, 4 + 4 * slot],
        "cpu_mask": hex(0xf << (1 + 4 * slot)),
        "l-cores": f"{1 + 4 * slot}-{4 + 4 * slot}",
        "socket": slot,
        "number_of_alcemls": 1,
        "small_pool_count": 0,
        "large_pool_count": 0,
        "number_of_distribs": 2,
        "max_lvol": 10,
        "sys_memory": 1024 ** 3,
        "ssd_pcis": [f"0000:0{slot}:00.0"],
        "distribution": {
            "poller_cpu_cores": [1 + 4 * slot],
            "alceml_cpu_cores": [2 + 4 * slot],
            "distrib_cpu_cores": [3 + 4 * slot],
            "alceml_worker_cpu_cores": [2 + 4 * slot],
            "jc_singleton_core": [4 + 4 * slot],
            "app_thread_core": [1 + 4 * slot],
            "jm_cpu_core": [4 + 4 * slot],
            "lvol_poller_core": [4 + 4 * slot],
            "compression_core": None,
        },
    }


def _node_info(slots=1, host_ip=HOST_IP):
    return {
        "nodes_config": {"nodes": [_node_config(slot) for slot in range(slots)]},
        "hostname": "host-a",
        "system_id": "sys-a",
        "cloud_instance": {"id": "i-1", "type": "t", "cloud": "c", "ip": host_ip, "public_ip": host_ip},
        "network_interface": {"eth0": {"ip": host_ip, "status": "up", "net_type": "ether"}},
        "memory_details": {"total": 64 * 1024 ** 3, "free": 32 * 1024 ** 3,
                           "huge_total": 16 * 1024 ** 3, "huge_free": 16 * 1024 ** 3},
        "cpu_count": 16,
        "spdk_pcie_list": [],
        # kernel-visible NVMe devices: add_node sizes the SPDK memory limit from them
        "nvme_devices": [{"address": f"0000:0{slot}:00.0", "size": 1024 ** 4} for slot in range(slots)],
    }


def _snode_api(node_info):
    api = MagicMock()
    api.info.return_value = (node_info, None)
    api.spdk_process_start.return_value = (True, None)
    api.read_allowed_list.return_value = ([], None)
    return api


class _AddNodeWorld:
    """Everything add_node reaches beyond the database, mocked."""

    def __init__(self, node_info):
        self.api = _snode_api(node_info)
        self.patches = [
            patch.object(storage_node_ops, "SNodeClient", return_value=self.api),
            patch.object(storage_node_ops, "apply_cluster_vcpu_count", return_value=True),
            patch.object(storage_node_ops, "reserve_cluster_hugepages", return_value=True),
            patch.object(storage_node_ops, "apply_cluster_hugepages", return_value=4 * 1024 ** 3),
            patch.object(storage_node_ops.utils, "calculate_spdk_memory", return_value=(True, None)),
            patch.object(storage_node_ops.utils, "get_max_parallel_node_adds_from_cr", return_value=None),
            patch.object(storage_node_ops.utils, "get_storage_node_api_log_type", return_value=None),
            patch.object(storage_node_ops.time, "sleep"),
            patch("simplyblock_core.models.storage_node.RPCClient"),
            patch.object(storage_node_ops.utils, "addNvmeDevices", return_value=[]),
            patch.object(storage_node_ops, "_connect_to_remote_devs", return_value=[]),
            patch.object(storage_node_ops, "_connect_to_remote_jm_devs", return_value=[]),
            patch.object(storage_node_ops, "distr_controller"),
        ]
        self.mocks = {}

    def __enter__(self):
        for p in self.patches:
            self.mocks[p.attribute] = p.start()
        return self

    def __exit__(self, *exc):
        for p in reversed(self.patches):
            p.stop()


def _add_node(cluster, site, **kwargs):
    return storage_node_ops.add_node(
        cluster.get_id(), NODE_ADDR, "eth0", [], max_snap=500, spdk_image="img",
        spdk_debug=False, num_partitions_per_dev=1, jm_percent=3, enable_ha_jm=True,
        site=site, **kwargs)


class TestAddNodeSite:

    @pytest.mark.parametrize("slots", [1, 2])
    def test_node_has_its_site_from_first_write(self, db, slots):
        cluster = _seed_cluster(db, stretched=True)
        original_write = StorageNode.write_to_db
        persisted = []

        def spy(node, *args, **kwargs):
            persisted.append((node.get_id(), node.site))
            return original_write(node, *args, **kwargs)

        with _AddNodeWorld(_node_info(slots)), \
                patch.object(StorageNode, "write_to_db", autospec=True, side_effect=spy):
            assert _add_node(cluster, "site-a") == "Success"

        nodes = db.get_storage_nodes_by_cluster_id(cluster.get_id())
        assert len(nodes) == slots
        assert {n.site for n in nodes} == {"site-a"}
        assert {n.status for n in nodes} == {StorageNode.STATUS_ONLINE}
        for node in nodes:
            writes = [site for node_id, site in persisted if node_id == node.get_id()]
            assert writes, "the node was never persisted through write_to_db"
            assert writes[0] == "site-a", "the first persisted record lacked the site"
            assert set(writes) == {"site-a"}

    def test_plain_cluster_add_succeeds_without_site(self, db):
        cluster = _seed_cluster(db)
        with _AddNodeWorld(_node_info()):
            assert _add_node(cluster, None) == "Success"
        (node,) = db.get_storage_nodes_by_cluster_id(cluster.get_id())
        assert node.site == ""
        assert node.status == StorageNode.STATUS_ONLINE

    @pytest.mark.parametrize("stretched, site, message", [
        (True, None, "--site is required"),
        (True, "a:b", "invalid site"),
        (False, "site-a", "--site was given"),
    ])
    def test_invalid_site_is_refused_before_host_setup(self, db, stretched, site, message):
        cluster = _seed_cluster(db, stretched=stretched, spdk_vcpu_count=4)
        with _AddNodeWorld(_node_info()) as world, \
                pytest.raises(storage_node_ops.NodeSiteError, match=message):
            _add_node(cluster, site)
        world.mocks["apply_cluster_vcpu_count"].assert_not_called()
        world.mocks["reserve_cluster_hugepages"].assert_not_called()
        world.api.spdk_process_start.assert_not_called()
        assert db.get_storage_nodes_by_cluster_id(cluster.get_id()) == []

    def test_another_sites_host_is_refused_before_setup(self, db):
        cluster = _seed_cluster(db, stretched=True, spdk_vcpu_count=4)
        existing = _seed_node(db, cluster, "site-b", host=HOST_IP)
        with _AddNodeWorld(_node_info()) as world, \
                pytest.raises(storage_node_ops.NodeSiteError, match="already belongs to site 'site-b'"):
            _add_node(cluster, "site-a")
        world.mocks["apply_cluster_vcpu_count"].assert_not_called()
        world.mocks["reserve_cluster_hugepages"].assert_not_called()
        world.api.spdk_process_start.assert_not_called()
        assert [n.get_id() for n in db.get_storage_nodes_by_cluster_id(cluster.get_id())] == [
            existing.get_id()]

    @pytest.mark.parametrize("network", [
        {"pod_network": True},
        {"networks": [{"name": "fabric", "namespace": "infra", "interface": "data0",
                       "ips": ["10.10.10.101/24"]}]},
    ])
    def test_other_sites_host_refused_off_host_network(self, db, network):
        # Off the host network the agent sees only the pod's interfaces and
        # reports the host's address as host_ip.
        cluster = _seed_cluster(db, stretched=True, spdk_vcpu_count=4)
        existing = _seed_node(db, cluster, "site-b", host=HOST_IP)
        node_info = _node_info(host_ip="10.42.1.5")
        node_info["host_ip"] = HOST_IP
        with _AddNodeWorld(node_info) as world, \
                pytest.raises(storage_node_ops.NodeSiteError, match="already belongs to site 'site-b'"):
            _add_node(cluster, "site-a", **network)
        world.mocks["apply_cluster_vcpu_count"].assert_not_called()
        world.api.spdk_process_start.assert_not_called()
        assert [n.get_id() for n in db.get_storage_nodes_by_cluster_id(cluster.get_id())] == [
            existing.get_id()]


def test_invalid_site_ends_node_add_task(db):
    cluster = _seed_cluster(db, stretched=True, spdk_vcpu_count=4)
    task_id = tasks_controller.add_node_add_task(cluster.get_id(), {
        "cluster_id": cluster.get_id(), "node_addr": NODE_ADDR, "iface_name": "eth0",
        "data_nics_list": [], "max_snap": 500, "site": None,
    })
    with _AddNodeWorld(_node_info()) as world:
        stored = drive(tasks_runner_node_add.SPEC, db.get_task_by_id(task_id))
    assert stored.status == JobSchedule.STATUS_DONE
    assert stored.function_result.startswith("invalid input:")
    assert "--site is required" in stored.function_result
    assert stored.retry == 0
    world.mocks["apply_cluster_vcpu_count"].assert_not_called()
    world.mocks["reserve_cluster_hugepages"].assert_not_called()
    assert db.get_storage_nodes_by_cluster_id(cluster.get_id()) == []


# ---------------------------------------------------------------------------
# v2 route
# ---------------------------------------------------------------------------

@pytest.fixture()
def client():
    app = FastAPI()
    app.include_router(v2.api, prefix='/api/v2')
    app.dependency_overrides[auth_module.verify_api_token] = lambda: None
    return TestClient(app)


def _post_node(client, cluster, **extra):
    return client.post(f"/api/v2/clusters/{cluster.get_id()}/storage-nodes/",
                       json={"node_address": NODE_ADDR, "interface_name": "eth0", **extra})


def _node_add_tasks(db, cluster):
    return [t for t in db.get_job_tasks(cluster.get_id()) if t.function_name == JobSchedule.FN_NODE_ADD]


class TestStorageNodeRoute:

    @pytest.mark.parametrize("stretched, extra, message", [
        (True, {}, "--site is required"),
        (True, {"site": "a/b"}, "invalid site"),
        (False, {"site": "site-a"}, "--site was given"),
    ])
    def test_invalid_site_is_rejected_without_task(self, db, client, stretched, extra, message):
        cluster = _seed_cluster(db, stretched=stretched)
        response = _post_node(client, cluster, **extra)
        assert response.status_code == 400
        assert message in response.json()["detail"]
        assert _node_add_tasks(db, cluster) == []

    def test_valid_site_reaches_task(self, db, client):
        cluster = _seed_cluster(db, stretched=True)
        response = _post_node(client, cluster, site="site-a")
        assert response.status_code == 201
        (task,) = _node_add_tasks(db, cluster)
        assert task.function_params["site"] == "site-a"
        assert response.json() == task.uuid

    def test_plain_cluster_without_site_reaches_task(self, db, client):
        cluster = _seed_cluster(db)
        response = _post_node(client, cluster)
        assert response.status_code == 201
        (task,) = _node_add_tasks(db, cluster)
        assert task.function_params["site"] is None
