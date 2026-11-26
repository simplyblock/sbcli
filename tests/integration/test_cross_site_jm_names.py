"""The controller names of remote journal (JM) devices on a stretched
cluster, against the real FoundationDB: a node reaches a JM of its own site
as ``remote_<jm_bdev>`` and a JM of the other site as
``remote_xs_<jm_bdev>`` (storage_node_ops.remote_jm_controller_name), when it
connects them, when the liveness probes ask each peer for its own name of a
node's JM, and in the node health check. Storage nodes (RPC) are mocked; the
database never is.
"""
import json
import uuid
from unittest.mock import MagicMock, create_autospec, patch
from urllib.parse import urlparse

import pytest

from simplyblock_core import storage_node_ops as ops
from simplyblock_core.controllers import health_controller
from simplyblock_core.models.cluster import Cluster
from simplyblock_core.models.nvme_device import JMDevice, RemoteJMDevice
from simplyblock_core.models.storage_node import StorageNode
from simplyblock_core.rpc_client import RPCClient
from simplyblock_core.services import storage_node_monitor
from tests._mocks import unique_ip
from tests.integration import stretched_layout as layout

FIRST_SITE, SECOND_SITE = layout.FIRST_SITE, layout.SECOND_SITE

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


def _seed_node(db, cluster, name, site, **fields):
    """A node on ``site`` with an online JM; ``name`` makes ids, hosts and JM
    names readable."""
    node = StorageNode()
    node.uuid = f"{name}-{uuid.uuid4().hex[:8]}"
    node.cluster_id = cluster.get_id()
    node.site = site
    node.mgmt_ip = unique_ip(node.uuid)
    node.status = StorageNode.STATUS_ONLINE
    node.enable_ha_jm = True
    node.ha_jm_count = 3
    dev = JMDevice()
    dev.uuid = f"jm-{node.uuid}"
    dev.node_id = node.uuid
    dev.jm_bdev = f"jm_{node.uuid}"
    dev.status = JMDevice.STATUS_ONLINE
    node.jm_device = dev
    for key, value in fields.items():
        setattr(node, key, value)
    node.write_to_db(db.kv_store)
    return node


def _jm(node):
    return node.jm_device.get_id()


class TestCrossSiteJmNames:

    def test_connections_name_other_site_jms_cross_site(self, db, rpcs):
        cluster = _seed_cluster(db)
        a = [_seed_node(db, cluster, f"a{i}", FIRST_SITE) for i in range(1, 4)]
        b = [_seed_node(db, cluster, f"b{i}", SECOND_SITE) for i in range(1, 4)]
        owner = a[0]
        owner.jm_ids = [_jm(n) for n in (*a[1:], *b)]
        owner.write_to_db(db.kv_store)
        with patch.object(ops, "connect_device", side_effect=lambda name, *a, **k: f"{name}n1") as connect:
            records = ops._connect_to_remote_jm_devs(owner, owner.jm_ids)
        controllers = {call.args[0] for call in connect.call_args_list}
        assert controllers == ({f"remote_jm_{n.get_id()}" for n in a[1:]}
                               | {f"remote_xs_jm_{n.get_id()}" for n in b})
        assert {r.remote_bdev for r in records} == {f"{c}n1" for c in controllers}

    def test_quorum_probe_asks_each_peer_for_its_own_name(self, db, rpcs):
        cluster = _seed_cluster(db)
        target = _seed_node(db, cluster, "t", FIRST_SITE)
        this = _seed_node(db, cluster, "x", FIRST_SITE)
        same = _seed_node(db, cluster, "p1", FIRST_SITE, jm_vuid=1)
        cross = _seed_node(db, cluster, "p2", SECOND_SITE, jm_vuid=2)
        rpcs[same.get_id()].jc_get_jm_status.return_value = {f"remote_jm_{target.get_id()}n1": False}
        rpcs[cross.get_id()].jc_get_jm_status.return_value = {f"remote_xs_jm_{target.get_id()}n1": True}
        assert ops._peer_reachable_via_jm_quorum(target.get_id(), this) is True
        # the same-site spelling from a cross-site peer is not an answer
        rpcs[cross.get_id()].jc_get_jm_status.return_value = {f"remote_jm_{target.get_id()}n1": True}
        assert ops._peer_reachable_via_jm_quorum(target.get_id(), this) is False

    def test_data_plane_vote_asks_each_peer_own_name(self, db, rpcs):
        cluster = _seed_cluster(db)
        node = _seed_node(db, cluster, "t", FIRST_SITE)
        same = _seed_node(db, cluster, "p1", FIRST_SITE, jm_vuid=1)
        cross = _seed_node(db, cluster, "p2", SECOND_SITE, jm_vuid=2)
        for peer in (same, cross):
            rpcs[peer.get_id()].bdev_nvme_controller_list.return_value = [{"ctrlrs": [{"state": "enabled"}]}]
        with patch.object(health_controller, "repairs_allowed", return_value=True):
            assert storage_node_monitor._count_data_plane_votes_uncached(node) == (0, 2)
        rpcs[same.get_id()].bdev_get.assert_called_with(f"remote_jm_{node.get_id()}n1")
        rpcs[same.get_id()].bdev_nvme_controller_list.assert_called_with(f"remote_jm_{node.get_id()}")
        rpcs[cross.get_id()].bdev_get.assert_called_with(f"remote_xs_jm_{node.get_id()}n1")
        rpcs[cross.get_id()].bdev_nvme_controller_list.assert_called_with(f"remote_xs_jm_{node.get_id()}")

    def test_data_plane_vote_through_real_client(self, db):
        """The peers answer as JSON-RPC: a remote error of the bdev probe is
        an abstain, a present bdev whose controller lookup comes back EINVAL
        (unmatched name, 22 un-negated) a disconnected vote, an enabled
        controller a connected one."""
        cluster = _seed_cluster(db)
        node = _seed_node(db, cluster, "t", FIRST_SITE)
        busy = _seed_node(db, cluster, "p1", FIRST_SITE, jm_vuid=1)
        gone = _seed_node(db, cluster, "p2", SECOND_SITE, jm_vuid=2)
        up = _seed_node(db, cluster, "p3", FIRST_SITE, jm_vuid=3)
        controllers = [{"ctrlrs": [{"state": "enabled"}]}]
        answers = {
            busy.mgmt_ip: {"bdev_get_bdevs": {"code": -16, "message": "busy"}},
            gone.mgmt_ip: {"bdev_get_bdevs": [{"name": "x"}],
                           "bdev_nvme_get_controllers": {"code": 22, "message": "no such controller"}},
            up.mgmt_ip: {"bdev_get_bdevs": [{"name": "x"}], "bdev_nvme_get_controllers": controllers},
        }

        def _post(url, data, **kwargs):
            answer = answers[urlparse(url).hostname][json.loads(data)["method"]]
            body = ({"jsonrpc": "2.0", "id": 1, "error": answer} if isinstance(answer, dict)
                    else {"jsonrpc": "2.0", "id": 1, "result": answer})
            response = MagicMock(status_code=200, text=json.dumps(body))
            response.json.return_value = body
            return response

        with patch("simplyblock_core.rpc_client.requests.session") as session, \
                patch.object(health_controller, "repairs_allowed", return_value=True):
            session.return_value.post.side_effect = _post
            assert storage_node_monitor._count_data_plane_votes_uncached(node) == (1, 2)
        sent = [(urlparse(c.args[0]).hostname, json.loads(c.kwargs["data"]))
                for c in session.return_value.post.call_args_list]
        assert (gone.mgmt_ip, {"id": 1, "method": "bdev_get_bdevs",
                               "params": {"name": f"remote_xs_jm_{node.get_id()}n1"}}) in sent

    def test_health_check_uses_cross_site_controller(self, db, rpcs):
        cluster = _seed_cluster(db)
        owner = _seed_node(db, cluster, "a1", FIRST_SITE)
        record = RemoteJMDevice()
        record.uuid = _jm(owner)
        record.node_id = owner.get_id()
        record.jm_bdev = owner.jm_device.jm_bdev
        record.remote_bdev = f"remote_xs_{owner.jm_device.jm_bdev}n1"
        node = _seed_node(db, cluster, "b1", SECOND_SITE, jm_ids=[_jm(owner)], remote_jm_devices=[record])
        rpc = rpcs[node.get_id()]
        rpc.bdev_get.side_effect = lambda name: {"name": name, "driver_specific": {"mp_policy": "x"}}
        rpc.bdev_nvme_controller_list.return_value = [
            {"ctrlrs": [{"trid": {"traddr": "10.0.0.1", "trsvcid": "4420"}}]}]
        with patch.object(health_controller, "_check_node_ping", return_value=True), \
                patch.object(health_controller, "_check_node_api", return_value=True), \
                patch.object(health_controller, "check_node_rpc", return_value=(True, True)), \
                patch.object(health_controller, "check_ports_on_node", return_value={}), \
                patch.object(health_controller, "check_jm_device", return_value=True):
            health_controller.check_node(node.get_id())
        rpc.bdev_nvme_controller_list.assert_any_call(f"remote_xs_{owner.jm_device.jm_bdev}")
