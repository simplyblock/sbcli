"""Outage 18 of run k8s_native_rapid_failover_no_gap-20261127-215355 (1+1,
2026-11-27 02:36): a client EIO from two control-plane faults that met.

* 02:36:21 vm203's s-node-api was OOM-killed. The monitor flipped vm203
  UNREACHABLE and told every distrib, although vm203's SPDK kept serving and
  0/2 peers reported its data path gone. Column 1 left the read path.
* 02:36:42 the port-allow task of vm204 rebuilt vm204's remote_devices while
  vm202 was in_restart and vm203 unreachable, so both peers' devices vanished
  from the list, and wrote the whole node record over the restart flow's
  connect-back of 02:36:22. The 02:36:43 fan-out then read "not connected"
  and sent vm204 `unavailable` for vm202's devices 4 and 5. Column 0 gone too:
  "Unable to read stripe" at 02:36:44.7, first EIO at 02:36:51.

Covered here:
  1. _connect_to_remote_devs keeps the records of peers it does not reconcile
     while SPDK still holds their bdev, and drops them once it does not.
  2. tasks_runner_port_allow never full-object-writes the node record.
  3. send_dev_status_event asks the recipient's SPDK before downgrading a
     device whose record is missing, and repairs the record on the way.
  4. The monitor keeps a node whose agent is down while its SPDK answers and
     its peers still see its data path; it flips UNREACHABLE when either
     fails; the clear UNREACHABLE/DOWN -> ONLINE still needs the agent.
"""
import inspect
import os
import unittest
from unittest.mock import MagicMock, patch

from simplyblock_core import distr_controller, storage_node_ops
from simplyblock_core.models.nvme_device import NVMeDevice, RemoteDevice
from simplyblock_core.models.storage_node import StorageNode
from simplyblock_core.services import storage_node_monitor as monitor


def _node(uuid, status=StorageNode.STATUS_ONLINE):
    n = StorageNode()
    n.uuid = uuid
    n.status = status
    n.cluster_id = "c1"
    n.nvme_devices = []
    n.remote_devices = []
    n.mgmt_ip = f"10.0.0.{len(uuid) % 200}"
    return n


def _dev(uuid, node_id, status=NVMeDevice.STATUS_ONLINE):
    d = NVMeDevice()
    d.uuid = uuid
    d.node_id = node_id
    d.status = status
    d.alceml_bdev = f"alceml_{uuid}"
    d.alceml_name = f"alceml_{uuid}"
    d.cluster_device_order = 4
    d.cluster_id = "c1"
    d.size = 1024
    d.nvmf_multipath = False
    return d


def _remote(uuid, node_id, bdev=None, status=NVMeDevice.STATUS_ONLINE):
    r = RemoteDevice()
    r.uuid = uuid
    r.node_id = node_id
    r.status = status
    r.remote_bdev = bdev if bdev is not None else f"remote_alceml_{uuid}n1"
    return r


class TestCarryOverOfUnreconciledPeers(unittest.TestCase):
    """Invariant 1, the pure rule."""

    def test_record_of_restarting_peer_is_kept_while_spdk_holds_the_bdev(self):
        existing = {"d4": _remote("d4", "vm202"), "d5": _remote("d5", "vm202")}
        kept = storage_node_ops._carry_over_unreconciled_remote_devices(
            existing, reconciled_owner_ids={"vm204", "vm201"}, remote_device_ids=set(),
            bdev_present=lambda name: True)
        self.assertEqual(sorted(r.get_id() for r in kept), ["d4", "d5"])

    def test_record_is_dropped_once_the_bdev_is_gone(self):
        existing = {"d4": _remote("d4", "vm202"), "d5": _remote("d5", "vm202")}
        kept = storage_node_ops._carry_over_unreconciled_remote_devices(
            existing, reconciled_owner_ids=set(), remote_device_ids=set(),
            bdev_present=lambda name: name == "remote_alceml_d4n1")
        self.assertEqual([r.get_id() for r in kept], ["d4"])

    def test_reconciled_owners_and_listed_devices_are_not_carried(self):
        existing = {"d1": _remote("d1", "vm201"), "d4": _remote("d4", "vm202"),
                    "d6": _remote("d6", "vm203")}
        kept = storage_node_ops._carry_over_unreconciled_remote_devices(
            existing, reconciled_owner_ids={"vm201"}, remote_device_ids={"d6"},
            bdev_present=lambda name: True)
        self.assertEqual([r.get_id() for r in kept], ["d4"])

    def test_record_without_a_bdev_name_is_not_carried(self):
        existing = {"d4": _remote("d4", "vm202", bdev="")}
        kept = storage_node_ops._carry_over_unreconciled_remote_devices(
            existing, reconciled_owner_ids=set(), remote_device_ids=set(),
            bdev_present=lambda name: True)
        self.assertEqual(kept, [])


class TestConnectToRemoteDevsKeepsRestartingPeersDevices(unittest.TestCase):
    """Invariant 1 through _connect_to_remote_devs itself: the 02:36:41
    rebuild on vm204 with vm202 in_restart and vm203 unreachable."""

    def _rebuild(self, present):
        vm204 = _node("vm204")
        vm204.remote_devices = [_remote("d4", "vm202"), _remote("d5", "vm202"),
                                _remote("d6", "vm203")]
        vm202 = _node("vm202", StorageNode.STATUS_RESTARTING)
        vm202.nvme_devices = [_dev("d4", "vm202"), _dev("d5", "vm202")]
        vm203 = _node("vm203", StorageNode.STATUS_UNREACHABLE)
        vm203.nvme_devices = [_dev("d6", "vm203")]
        db = MagicMock()
        db.get_storage_nodes_by_cluster_id.return_value = [vm202, vm203, vm204]
        vm204.rpc_client = MagicMock(return_value=MagicMock())
        with patch.object(storage_node_ops, "DBController", return_value=db), \
             patch.object(storage_node_ops.multi_attach, "own_multi_attach_devices",
                          return_value=[]), \
             patch.object(storage_node_ops.multi_attach, "served_by_online_node",
                          return_value=[]), \
             patch.object(storage_node_ops, "_fetch_bdev_name_set", return_value=present):
            return storage_node_ops._connect_to_remote_devs(vm204, reattach=False)

    def test_devices_of_skipped_peers_stay_listed(self):
        rebuilt = self._rebuild({"remote_alceml_d4n1", "remote_alceml_d5n1",
                                 "remote_alceml_d6n1"})
        self.assertEqual(sorted(r.get_id() for r in rebuilt), ["d4", "d5", "d6"])
        self.assertTrue(all(r.status == NVMeDevice.STATUS_ONLINE for r in rebuilt))

    def test_only_what_spdk_still_holds(self):
        rebuilt = self._rebuild({"remote_alceml_d4n1"})
        self.assertEqual([r.get_id() for r in rebuilt], ["d4"])


class TestPortAllowWritesNoFullNodeRecord(unittest.TestCase):
    """Invariant 2 (the `[NODE-WRITE] ... tasks_runner_port_allow.py:708`
    line of the outage)."""

    def _src(self):
        root = os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
        with open(os.path.join(root, "simplyblock_core/services/tasks_runner_port_allow.py")) as f:
            return f.read()

    def test_no_write_to_db(self):
        self.assertNotIn("write_to_db(", self._src())

    def test_remote_device_lists_are_written_by_cas(self):
        from simplyblock_core.services import tasks_runner_port_allow as mod
        src = inspect.getsource(mod.exec_port_allow_task)
        self.assertIn('setattr(n, "remote_devices", rd)', src)
        self.assertIn('setattr(n, "remote_jm_devices", rjd)', src)
        self.assertIn("_remote_connect_lock(task.node_id)", src)


class TestFanoutAsksSpdkBeforeDowngrading(unittest.TestCase):
    """Invariant 3: the 02:36:43 fan-out, with vm204's record just emptied."""

    def _fan_out(self, bdev_on_recipient):
        owner = _node("vm202")
        device = _dev("d4", "vm202")
        owner.nvme_devices = [device]
        vm204 = _node("vm204")
        vm204.remote_devices = []                   # the overwritten record
        rpc = MagicMock()
        rpc.bdev_get.return_value = {"name": "remote_alceml_d4n1"} if bdev_on_recipient else None
        vm204.rpc_client = MagicMock(return_value=rpc)
        db = MagicMock()
        db.get_storage_nodes_by_cluster_id.return_value = [vm204]
        db.get_storage_node_by_id.side_effect = lambda nid: {"vm202": owner, "vm204": vm204}[nid]
        sent = {}

        def _fake_send(node, events, result=None):
            sent[node.get_id()] = events["events"][0]["status"]
            if result is not None:
                result["sent"] = True
            return True

        with patch.object(distr_controller, "DBController", return_value=db), \
             patch.object(distr_controller, "_send_event_to_node", side_effect=_fake_send), \
             patch.object(distr_controller, "_persist_target_device_event") as persist:
            ok = distr_controller.send_dev_status_event(device, NVMeDevice.STATUS_ONLINE)
        self.assertTrue(ok)
        rpc.bdev_get.assert_called_once_with("remote_alceml_d4n1")
        return sent["vm204"], persist

    def test_connected_in_spdk_is_sent_online_and_the_record_repaired(self):
        status, persist = self._fan_out(bdev_on_recipient=True)
        self.assertEqual(status, NVMeDevice.STATUS_ONLINE)
        persist.assert_called_once()
        self.assertEqual(persist.call_args.args[1], NVMeDevice.STATUS_ONLINE)

    def test_not_in_spdk_is_still_downgraded(self):
        status, _ = self._fan_out(bdev_on_recipient=False)
        self.assertEqual(status, NVMeDevice.STATUS_UNAVAILABLE)

    def test_probe_failure_reads_as_absent(self):
        vm204 = _node("vm204")
        rpc = MagicMock()
        rpc.bdev_get.side_effect = RuntimeError("timeout")
        vm204.rpc_client = MagicMock(return_value=rpc)
        self.assertFalse(distr_controller._remote_bdev_present(vm204, _dev("d4", "vm202")))


class TestMonitorKeepsNodeWhoseAgentIsDown(unittest.TestCase):
    """Invariant 4: vm203 at 02:36:21."""

    def setUp(self):
        monitor._agent_down_first_seen.clear()
        self.node = _node("vm203")
        self.rpc = patch.object(monitor.health_controller, "check_node_rpc",
                                return_value=(True, True)).start()
        self.votes = patch.object(monitor, "_count_data_plane_votes",
                                  return_value=(0, 2)).start()
        self.event = patch.object(monitor.storage_events, "snode_agent_down").start()
        self.addCleanup(patch.stopall)
        self.addCleanup(monitor._agent_down_first_seen.clear)

    def test_spdk_alive_and_peers_connected_keeps_the_node(self):
        self.assertTrue(monitor._agent_down_but_spdk_alive(self.node))
        self.event.assert_called_once()
        self.assertIn("vm203", monitor._agent_down_first_seen)

    def test_event_is_logged_once_per_episode_within_grace(self):
        monitor._agent_down_but_spdk_alive(self.node)
        monitor._agent_down_but_spdk_alive(self.node)
        self.event.assert_called_once()
        monitor._note_agent_alive(self.node)
        self.assertNotIn("vm203", monitor._agent_down_first_seen)

    def test_spdk_not_answering_flips_as_before(self):
        self.rpc.return_value = (False, False)
        self.assertFalse(monitor._agent_down_but_spdk_alive(self.node))
        self.event.assert_not_called()

    def test_every_peer_reporting_disconnected_flips_as_before(self):
        self.votes.return_value = (2, 2)
        self.assertFalse(monitor._agent_down_but_spdk_alive(self.node))
        self.event.assert_not_called()

    def test_one_peer_still_connected_keeps_the_node(self):
        self.votes.return_value = (1, 2)
        self.assertTrue(monitor._agent_down_but_spdk_alive(self.node))

    def test_no_voting_peer_keeps_the_node_on_the_rpc_alone(self):
        self.votes.return_value = (0, 0)
        self.assertTrue(monitor._agent_down_but_spdk_alive(self.node))

    def test_rpc_probe_is_bounded(self):
        monitor._agent_down_but_spdk_alive(self.node)
        self.rpc.assert_called_once_with(self.node, timeout=5, retry=0)


class TestMonitorWiring(unittest.TestCase):
    """The liveness pass consults the split before set_node_unreachable, and
    does not clear UNREACHABLE/DOWN to ONLINE on SPDK alone."""

    def test_agent_failure_routes_through_the_split(self):
        src = inspect.getsource(monitor)
        self.assertIn("elif not _agent_down_but_spdk_alive(snode):", src)

    def test_clear_to_online_needs_the_agent(self):
        src = inspect.getsource(monitor)
        clear = src.index("clearing to ONLINE (SPDK alive; peer keep-alive reconnects)")
        guard = src.rindex("if not agent_alive:", 0, clear)
        self.assertLess(clear - guard, 600)
