"""
test_cluster_suspend_recovery.py — regression tests for the
auto-recovery deadlock that left clusters DEGRADED instead of SUSPENDED
when more than ``distr_npcs`` nodes went non-online together.

Three interlocking bugs were fixed in
``simplyblock_core/services/storage_node_monitor.py``:

1. ``get_next_cluster_status`` only marked a node "affected" when its
   ``nvme_devices[*].status`` were not ONLINE. ``set_node_unreachable``
   leaves device records ONLINE, so a multi-node UNREACHABLE outage was
   under-counted and left the cluster DEGRADED when FTT semantics require
   SUSPENDED — UNREACHABLE / SCHEDULABLE now count toward the affected bucket.

   DOWN is the deliberate exception: a DOWN node has SPDK + devices alive and
   only its client-facing LVS port firewall-blocked (recovered by port-unblock,
   not a restart), so it never counts toward suspension regardless of duration.
   See TestDownNeverCounts.

2. ``add_node_to_auto_restart`` refuses to queue when
   ``offline_nodes > distr_npcs`` *unless* the cluster is already
   SUSPENDED. With bug #1 the cluster never suspends -> the queue is
   never accepted -> no auto-recovery. ``set_node_offline`` only queues
   once (it guards on the OFFLINE no-op), so no path retries the queue
   after the first refusal. Fix: ``update_cluster_status`` now scans for
   OFFLINE nodes without an active restart task and re-queues them every
   monitor tick. (SCHEDULABLE is deliberately excluded from this scan --
   auto-restart must never run for a node in that status.)

3. ``_check_data_plane_and_escalate`` used to require all peers to vote
   "disconnected" to escalate UNREACHABLE -> OFFLINE. In a severe
   outage, every peer is itself non-online and ``_count_data_plane_votes``
   returns ``(0, 0)`` -> no escalation -> stuck UNREACHABLE. Fix: when
   there are no peer votes, fall back to a direct
   ``snode_api.spdk_process_is_up`` probe on the node itself.

Plus a robustness fix for ``set_node_offline``: each follow-up step
(``update_cluster_status``, ANA failover, auto-restart queue) is its
own try/except so an exception in one cannot strand the node OFFLINE
with no restart queued.
"""

import unittest
from unittest.mock import MagicMock, patch

import pytest

from simplyblock_core import storage_node_ops
from simplyblock_core.models.cluster import Cluster
from simplyblock_core.models.nvme_device import NVMeDevice
from simplyblock_core.models.storage_node import StorageNode
from simplyblock_core.services import storage_node_monitor as monitor
from tests._mocks import unique_ip
from tests.integration import stretched_layout as layout

# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------


def _dev(status=NVMeDevice.STATUS_ONLINE, uuid="dev-x"):
    d = MagicMock(spec=NVMeDevice)
    d.status = status
    d.get_id = MagicMock(return_value=uuid)
    return d


def _node(uuid, status=StorageNode.STATUS_ONLINE, mgmt_ip=None,
          n_online_devs=2, n_offline_devs=0, cluster_id="cluster-1",
          jm_vuid=999, rpc_port=8080, online_since="", down_since=""):
    """Build a mock StorageNode with a populated nvme_devices list.

    The default 2 online / 0 offline devices matches a healthy node and
    also matches what ``set_node_down`` leaves behind (devices stay
    ONLINE even though node status flipped to DOWN). A DOWN node never counts
    toward the suspend bucket, so ``down_since`` is informational only.
    """
    n = MagicMock(spec=StorageNode)
    n.status = status
    n.cluster_id = cluster_id
    n.mgmt_ip = mgmt_ip or unique_ip(uuid)
    # Default False: a bare MagicMock attribute is truthy, which would make
    # the re-queue scan treat every node as a deliberate shutdown and skip it.
    n.auto_restart_disabled = False
    # -1 = no failure domain assigned: keeps the FD-aware suspend branch
    # (get_next_cluster_status -> failure_domain >= 0) from choking on a bare
    # MagicMock and lets these tests exercise the flat per-node suspend logic.
    n.failure_domain = -1
    n.jm_vuid = jm_vuid
    n.rpc_port = rpc_port
    n.online_since = online_since
    n.down_since = down_since
    n.lvstore = "LVS_X"
    n.lvstore_status = "ready"
    n.get_id = MagicMock(return_value=uuid)
    n.nvme_devices = (
        [_dev(NVMeDevice.STATUS_ONLINE, f"{uuid}-on-{i}") for i in range(n_online_devs)] +
        [_dev(NVMeDevice.STATUS_UNAVAILABLE, f"{uuid}-off-{i}") for i in range(n_offline_devs)]
    )
    return n


def _cluster(status=Cluster.STATUS_ACTIVE, distr_ndcs=1, distr_npcs=2,
             strict_anti_affinity=False, suspend_drain_complete=False):
    c = MagicMock(spec=Cluster)
    c.uuid = "cluster-1"
    c.status = status
    c.distr_ndcs = distr_ndcs
    c.distr_npcs = distr_npcs
    c.strict_node_anti_affinity = strict_anti_affinity
    c.max_fault_tolerance = distr_npcs
    # Real bool default: a bare MagicMock attribute is truthy, which would make
    # is_auto_restart_paused / the drain checks misbehave.
    c.suspend_drain_complete = suspend_drain_complete
    # Same truthiness trap: an unset MagicMock attribute would enable the
    # failure-domain-aware suspend path, whose _fd_aware_cluster_status reads
    # node.failure_domain as an int. These tests exercise the flat per-node
    # logic, so keep the feature off (FD-aware cases live in the unit suite's
    # test_failure_domain.py).
    c.enable_failure_domain = False
    # A migration that left pages without full fault tolerance degrades the
    # cluster; these clusters have none (the model default is an empty dict).
    c.migration_ft_impact = {}
    c.get_id = MagicMock(return_value="cluster-1")
    return c


# ===========================================================================
# Fix 1: get_next_cluster_status counts non-ONLINE nodes as affected
# ===========================================================================


class TestGetNextClusterStatusCountsNonOnline(unittest.TestCase):
    """When a node is non-ONLINE its data plane is unavailable to clients
    even if its NVMe device records still say ONLINE. The cluster
    state machine must count these toward the FTT bucket — otherwise
    multi-node DOWN/UNREACHABLE outages leave the cluster DEGRADED and
    auto-restart stays blocked by the peer-count guard.
    """

    def _run(self, nodes, cluster):
        from simplyblock_core.services import storage_node_monitor as mod
        with patch.object(mod, "db") as mock_db:
            mock_db.get_cluster_by_id.return_value = cluster
            mock_db.get_primary_storage_nodes_by_cluster_id.return_value = nodes
            return mod.get_next_cluster_status("cluster-1")

    # ---- baseline behavior preserved ------------------------------------

    def test_all_online_active(self):
        # Healthy 1x2 cluster: 5 online nodes (the n+2k node floor), devices
        # all online.
        nodes = [_node(f"n{i}") for i in range(5)]
        c = _cluster(distr_ndcs=1, distr_npcs=2)
        self.assertEqual(self._run(nodes, c), Cluster.STATUS_ACTIVE)

    def test_one_offline_node_zero_online_devs_degraded(self):
        # 1 of 4 OFFLINE (devices unavailable) — affected_nodes == 1, k == 2,
        # so affected_nodes < k -> ACTIVE (no degradation: still within FTT).
        # The DEGRADED gate is "affected_nodes == k". Switch to k=1 to
        # exercise that specific gate.
        nodes = [_node(f"n{i}") for i in range(4)]
        nodes[0] = _node("n0", status=StorageNode.STATUS_OFFLINE,
                         n_online_devs=0, n_offline_devs=2)
        c = _cluster(distr_ndcs=1, distr_npcs=1)
        self.assertEqual(self._run(nodes, c), Cluster.STATUS_DEGRADED)

    # ---- UNREACHABLE / SCHEDULABLE contribute; DOWN does NOT ------------

    def test_down_nodes_do_not_count_as_affected(self):
        # 2 nodes OFFLINE (devs 2/0) and 2 nodes DOWN (devs 2/2) on a 1x2
        # cluster (k=2). DOWN never counts toward the FTT bucket (SPDK + devices
        # alive, only the client port blocked), so affected_nodes = 2 (the
        # OFFLINE ones) == k -> DEGRADED, not SUSPENDED.
        nodes = [
            _node("n0", status=StorageNode.STATUS_OFFLINE,
                  n_online_devs=0, n_offline_devs=2),
            _node("n1", status=StorageNode.STATUS_OFFLINE,
                  n_online_devs=0, n_offline_devs=2),
            # DOWN nodes: set_node_down does not flip devices, so they
            # remain ONLINE in the DB.
            _node("n2", status=StorageNode.STATUS_DOWN,
                  n_online_devs=2, n_offline_devs=0),
            _node("n3", status=StorageNode.STATUS_DOWN,
                  n_online_devs=2, n_offline_devs=0),
        ]
        c = _cluster(distr_ndcs=1, distr_npcs=2)
        self.assertEqual(self._run(nodes, c), Cluster.STATUS_DEGRADED)

    def test_two_offline_plus_down_and_online_is_degraded(self):
        # 2 OFFLINE (2/0 devs), 1 DOWN (2/2), 1 ONLINE on a 1x2 (k=2) cluster.
        # The DOWN node does not count, so affected = 2 == k -> DEGRADED.
        nodes = [
            _node("n0", status=StorageNode.STATUS_OFFLINE,
                  n_online_devs=0, n_offline_devs=2),
            _node("n1", status=StorageNode.STATUS_OFFLINE,
                  n_online_devs=0, n_offline_devs=2),
            _node("n2", status=StorageNode.STATUS_DOWN,
                  n_online_devs=2, n_offline_devs=0),
            _node("n3", status=StorageNode.STATUS_ONLINE),
        ]
        c = _cluster(distr_ndcs=1, distr_npcs=2)
        self.assertEqual(self._run(nodes, c), Cluster.STATUS_DEGRADED)

    def test_unreachable_node_counts_as_affected(self):
        # UNREACHABLE is a mgmt-plane verdict; since the data-plane gating
        # (fix(suspend): gate mgmt-unreachable on data-plane loss) it counts
        # toward suspension only once a peer quorum confirms the node's data
        # plane is gone. With the quorum confirming, 3 unreachable > k=2
        # -> SUSPENDED.
        from simplyblock_core.services import storage_node_monitor as mod
        nodes = [
            _node("n0", status=StorageNode.STATUS_UNREACHABLE),
            _node("n1", status=StorageNode.STATUS_UNREACHABLE),
            _node("n2", status=StorageNode.STATUS_UNREACHABLE),
            _node("n3", status=StorageNode.STATUS_ONLINE),
        ]
        c = _cluster(distr_ndcs=1, distr_npcs=2)
        with patch.object(mod, "is_node_data_plane_disconnected_quorum",
                          return_value=True):
            self.assertEqual(self._run(nodes, c), Cluster.STATUS_SUSPENDED)

    def test_unreachable_without_data_plane_loss_not_counted(self):
        # The gate itself: mgmt-unreachable with the data plane still serving
        # (quorum says connected) must NOT suspend — an API blip or mgmt-NIC
        # flap leaves clients unaffected. 5 ONLINE nodes keep the cluster at
        # the resource floors (n+2k), so the verdict is the suspend rules'.
        from simplyblock_core.services import storage_node_monitor as mod
        nodes = [
            _node("n0", status=StorageNode.STATUS_UNREACHABLE),
            _node("n1", status=StorageNode.STATUS_UNREACHABLE),
            _node("n2", status=StorageNode.STATUS_UNREACHABLE),
        ] + [_node(f"on{i}", status=StorageNode.STATUS_ONLINE) for i in range(5)]
        c = _cluster(distr_ndcs=1, distr_npcs=2)
        with patch.object(mod, "is_node_data_plane_disconnected_quorum",
                          return_value=False):
            self.assertEqual(self._run(nodes, c), Cluster.STATUS_ACTIVE)

    def test_schedulable_node_counts_as_affected(self):
        # SCHEDULABLE means SPDK RPC double-timed-out — SPDK is sick. Counts
        # once the data-plane quorum confirms (same gate as UNREACHABLE).
        from simplyblock_core.services import storage_node_monitor as mod
        nodes = [
            _node("n0", status=StorageNode.STATUS_SCHEDULABLE),
            _node("n1", status=StorageNode.STATUS_SCHEDULABLE),
            _node("n2", status=StorageNode.STATUS_SCHEDULABLE),
            _node("n3", status=StorageNode.STATUS_ONLINE),
        ]
        c = _cluster(distr_ndcs=1, distr_npcs=2)
        with patch.object(mod, "is_node_data_plane_disconnected_quorum",
                          return_value=True):
            self.assertEqual(self._run(nodes, c), Cluster.STATUS_SUSPENDED)

    def test_removed_node_does_not_count_as_affected(self):
        # REMOVED nodes are excluded from the cluster — they should not
        # contribute to the affected count.
        nodes = [
            _node("n0", status=StorageNode.STATUS_REMOVED,
                  n_online_devs=0, n_offline_devs=0),
            _node("n1", status=StorageNode.STATUS_ONLINE),
            _node("n2", status=StorageNode.STATUS_ONLINE),
            _node("n3", status=StorageNode.STATUS_ONLINE),
            _node("n4", status=StorageNode.STATUS_ONLINE),
            _node("n5", status=StorageNode.STATUS_ONLINE),
        ]
        c = _cluster(distr_ndcs=1, distr_npcs=2)
        # 0 affected, 5 online (the n+2k node floor) -> ACTIVE
        self.assertEqual(self._run(nodes, c), Cluster.STATUS_ACTIVE)


# ===========================================================================
# DOWN never counts toward suspension (regardless of duration)
# ===========================================================================


class TestDownNeverCounts(unittest.TestCase):
    """A DOWN node is temporary — SPDK and its devices are alive, only the
    client-facing LVS port is firewall-blocked (set_node_down flips node status
    only). Recovery is a port-unblock, not a destructive restart, so a DOWN node
    must NEVER contribute to the cluster's affected/FTT bucket, no matter how
    long it has been DOWN.
    """

    def _run(self, nodes, cluster):
        from simplyblock_core.services import storage_node_monitor as mod
        with patch.object(mod, "db") as mock_db:
            mock_db.get_cluster_by_id.return_value = cluster
            mock_db.get_primary_storage_nodes_by_cluster_id.return_value = nodes
            return mod.get_next_cluster_status("cluster-1")

    def test_down_third_node_does_not_suspend(self):
        # 2 physical nodes genuinely OFFLINE (affected==k, survivable) + a 3rd
        # node DOWN. The DOWN node is not counted -> DEGRADED, not SUSPENDED.
        nodes = [
            _node("off-1", status=StorageNode.STATUS_OFFLINE,
                  mgmt_ip="10.0.0.1", n_online_devs=0, n_offline_devs=2),
            _node("off-2", status=StorageNode.STATUS_OFFLINE,
                  mgmt_ip="10.0.0.2", n_online_devs=0, n_offline_devs=2),
            _node("down-1", status=StorageNode.STATUS_DOWN,
                  mgmt_ip="10.0.0.3", n_online_devs=2, n_offline_devs=0),
            _node("on-1", status=StorageNode.STATUS_ONLINE, mgmt_ip="10.0.0.4"),
        ]
        c = _cluster(distr_ndcs=1, distr_npcs=2)
        self.assertEqual(self._run(nodes, c), Cluster.STATUS_DEGRADED)

    def test_lone_down_stays_active(self):
        # A single DOWN node with everything else online: not counted -> ACTIVE.
        nodes = [
            _node("down-1", status=StorageNode.STATUS_DOWN,
                  mgmt_ip="10.0.0.1", n_online_devs=2, n_offline_devs=0),
            _node("on-1", status=StorageNode.STATUS_ONLINE, mgmt_ip="10.0.0.2"),
            _node("on-2", status=StorageNode.STATUS_ONLINE, mgmt_ip="10.0.0.3"),
            _node("on-3", status=StorageNode.STATUS_ONLINE, mgmt_ip="10.0.0.4"),
            _node("on-4", status=StorageNode.STATUS_ONLINE, mgmt_ip="10.0.0.5"),
            _node("on-5", status=StorageNode.STATUS_ONLINE, mgmt_ip="10.0.0.6"),
        ]
        # 5 ONLINE besides the DOWN one: at the n+2k node floor.
        c = _cluster(distr_ndcs=1, distr_npcs=2)
        self.assertEqual(self._run(nodes, c), Cluster.STATUS_ACTIVE)

    def test_many_down_nodes_never_suspend(self):
        # Even several DOWN nodes never tip the cluster to SUSPENDED — they
        # recover via port-unblock. 3 DOWN (> k) + 5 ONLINE (the n+2k node
        # floor, so the floors do not degrade it) on a 1x2 cluster -> ACTIVE.
        nodes = [
            _node(f"down-{i}", status=StorageNode.STATUS_DOWN,
                  mgmt_ip=f"10.0.0.{i + 1}", n_online_devs=2, n_offline_devs=0)
            for i in range(3)
        ]
        nodes += [
            _node(f"on-{i}", status=StorageNode.STATUS_ONLINE, mgmt_ip=f"10.0.0.{i + 10}")
            for i in range(5)
        ]
        c = _cluster(distr_ndcs=1, distr_npcs=2)
        self.assertEqual(self._run(nodes, c), Cluster.STATUS_ACTIVE)


# ===========================================================================
# Fix 2: update_cluster_status re-queues stuck OFFLINE nodes
# (SCHEDULABLE is deliberately excluded -- see test_schedulable_node_not_requeued)
# ===========================================================================


class TestUpdateClusterStatusRequeuesOffline(unittest.TestCase):
    """When set_node_offline's auto-restart queue was refused (because the
    cluster was DEGRADED at the moment with too many peers offline), no
    code path retries the queue afterwards. The monitor's
    update_cluster_status now scans for OFFLINE nodes with no active
    restart task and re-queues them.

    SCHEDULABLE nodes are deliberately excluded from this scan (and from
    set_node_schedulable's own queue call) -- auto-restart must not run for
    a node in that status; see test_schedulable_node_not_requeued.
    """

    def _patched_mod(self, cluster, nodes, active_restart_tasks=None):
        """Patch storage_node_monitor's db + cluster_ops + tasks_controller
        and return (mod, mocks_dict)."""
        from simplyblock_core.services import storage_node_monitor as mod

        # active_restart_tasks: mapping of node_id -> bool (True = has active task)
        active = active_restart_tasks or {}

        db_p = patch.object(mod, "db")
        co_p = patch.object(mod, "cluster_ops")
        tc_p = patch.object(mod, "tasks_controller")
        mock_db = db_p.start()
        mock_co = co_p.start()
        mock_tc = tc_p.start()
        self.addCleanup(db_p.stop)
        self.addCleanup(co_p.stop)
        self.addCleanup(tc_p.stop)

        mock_db.get_cluster_by_id.return_value = cluster
        # get_next_cluster_status uses these:
        mock_db.get_primary_storage_nodes_by_cluster_id.return_value = nodes
        mock_db.get_storage_nodes_by_cluster_id.return_value = nodes
        mock_db.get_job_tasks.return_value = []  # no rebalancing tasks

        mock_tc.get_active_node_restart_task.side_effect = \
            lambda cid, nid: active.get(nid, False)
        mock_tc.add_node_to_auto_restart = MagicMock(return_value="task-uuid")
        # _requeue_stuck_auto_restarts gates on is_auto_restart_paused (since
        # c8d30507); a bare MagicMock return value is truthy and silently
        # skips the whole re-queue scan. Mirror the real semantics (paused
        # only while a SUSPENDED cluster's drain is incomplete) so both the
        # re-queue tests and test_requeue_paused_while_suspended_draining
        # exercise the actual gating behavior.
        mock_tc.is_auto_restart_paused.side_effect = (
            lambda cl: cl.status == Cluster.STATUS_SUSPENDED
            and not getattr(cl, "suspend_drain_complete", False))
        # is_suspension_operator_caused stays a truthy MagicMock on purpose:
        # it keeps update_cluster_status's SUSPENDED drain branch inert, the
        # same benign path these tests exercised before the gate existed.

        return mod, {"db": mock_db, "co": mock_co, "tc": mock_tc}

    def test_offline_node_without_active_task_is_requeued(self):
        # 2 OFFLINE + 2 DOWN on a 1x2 cluster -> next status is SUSPENDED
        # (per Fix 1). Neither OFFLINE node has an active restart task.
        # The monitor must call add_node_to_auto_restart for each.
        nodes = [
            _node("off-1", status=StorageNode.STATUS_OFFLINE,
                  n_online_devs=0, n_offline_devs=2),
            _node("off-2", status=StorageNode.STATUS_OFFLINE,
                  n_online_devs=0, n_offline_devs=2),
            _node("down-1", status=StorageNode.STATUS_DOWN),
            _node("down-2", status=StorageNode.STATUS_DOWN),
        ]
        # suspend_drain_complete=True: the suspend-recovery drain has finished,
        # so auto-restart is no longer paused and the re-queue scan runs. (While
        # the drain is still in progress the scan is paused — see
        # test_requeue_paused_while_suspended_draining.)
        c = _cluster(status=Cluster.STATUS_SUSPENDED, distr_ndcs=1, distr_npcs=2)
        c.suspend_drain_complete = True
        mod, mocks = self._patched_mod(c, nodes)
        # next status will compute SUSPENDED, current is SUSPENDED,
        # so update_cluster_status would call cluster_activate only if
        # can_activate is True — it isn't here (nodes are not ONLINE).
        # That's fine; what we care about is the re-queue scan.
        mod.update_cluster_status("cluster-1")

        called_for = [
            call.args[0].get_id()
            for call in mocks["tc"].add_node_to_auto_restart.call_args_list
        ]
        self.assertIn("off-1", called_for)
        self.assertIn("off-2", called_for)
        # DOWN nodes must NOT be re-queued for auto-restart — DOWN is not
        # an auto-restart trigger (SPDK alive, only port blocked).
        self.assertNotIn("down-1", called_for)
        self.assertNotIn("down-2", called_for)

    def test_offline_node_with_active_task_not_requeued(self):
        nodes = [
            _node("off-1", status=StorageNode.STATUS_OFFLINE,
                  n_online_devs=0, n_offline_devs=2),
            _node("on-1", status=StorageNode.STATUS_ONLINE),
        ]
        c = _cluster(status=Cluster.STATUS_DEGRADED, distr_ndcs=1, distr_npcs=2)
        mod, mocks = self._patched_mod(
            c, nodes, active_restart_tasks={"off-1": True})
        mod.update_cluster_status("cluster-1")
        mocks["tc"].add_node_to_auto_restart.assert_not_called()

    def test_schedulable_node_not_requeued(self):
        # A SCHEDULABLE node must never be auto-restarted (see
        # storage_node_monitor's set_node_schedulable and
        # _requeue_stuck_auto_restarts, which both deliberately skip it).
        nodes = [
            _node("sched-1", status=StorageNode.STATUS_SCHEDULABLE),
            _node("on-1", status=StorageNode.STATUS_ONLINE),
        ]
        c = _cluster(status=Cluster.STATUS_DEGRADED, distr_ndcs=1, distr_npcs=2)
        mod, mocks = self._patched_mod(c, nodes)
        mod.update_cluster_status("cluster-1")
        mocks["tc"].add_node_to_auto_restart.assert_not_called()

    def test_deliberately_shut_down_offline_node_not_requeued(self):
        # An OFFLINE node carrying auto_restart_disabled=True was stopped on
        # purpose via `sn shutdown`; the re-queue scan must leave it alone
        # even though it has no active restart task.
        off = _node("off-1", status=StorageNode.STATUS_OFFLINE,
                    n_online_devs=0, n_offline_devs=2)
        off.auto_restart_disabled = True
        nodes = [off, _node("on-1", status=StorageNode.STATUS_ONLINE)]
        c = _cluster(status=Cluster.STATUS_DEGRADED, distr_ndcs=1, distr_npcs=2)
        mod, mocks = self._patched_mod(c, nodes)
        mod.update_cluster_status("cluster-1")
        mocks["tc"].add_node_to_auto_restart.assert_not_called()

    def test_online_nodes_never_requeued(self):
        nodes = [_node(f"n{i}", status=StorageNode.STATUS_ONLINE) for i in range(3)]
        c = _cluster(status=Cluster.STATUS_ACTIVE, distr_ndcs=1, distr_npcs=2)
        mod, mocks = self._patched_mod(c, nodes)
        mod.update_cluster_status("cluster-1")
        mocks["tc"].add_node_to_auto_restart.assert_not_called()

    def test_requeue_exception_does_not_prevent_other_nodes(self):
        nodes = [
            _node("off-1", status=StorageNode.STATUS_OFFLINE,
                  n_online_devs=0, n_offline_devs=2),
            _node("off-2", status=StorageNode.STATUS_OFFLINE,
                  n_online_devs=0, n_offline_devs=2),
        ]
        c = _cluster(status=Cluster.STATUS_SUSPENDED, distr_ndcs=1, distr_npcs=2)
        c.suspend_drain_complete = True  # drain done -> re-queue scan active
        mod, mocks = self._patched_mod(c, nodes)

        # First call raises, second must still run.
        mocks["tc"].add_node_to_auto_restart.side_effect = [
            RuntimeError("FDB blip"), "task-uuid",
        ]
        mod.update_cluster_status("cluster-1")
        self.assertEqual(mocks["tc"].add_node_to_auto_restart.call_count, 2)

    def test_requeue_paused_while_suspended_draining(self):
        # While a SUSPENDED cluster is still draining (suspend_drain_complete
        # False), the re-queue scan is paused: no auto-restart is queued until
        # the whole cluster has reached offline.
        nodes = [
            _node("off-1", status=StorageNode.STATUS_OFFLINE,
                  n_online_devs=0, n_offline_devs=2),
            _node("down-1", status=StorageNode.STATUS_DOWN),
        ]
        c = _cluster(status=Cluster.STATUS_SUSPENDED, distr_ndcs=1, distr_npcs=2)
        c.suspend_drain_complete = False
        mod, mocks = self._patched_mod(c, nodes)
        mod.update_cluster_status("cluster-1")
        mocks["tc"].add_node_to_auto_restart.assert_not_called()


# ===========================================================================
# Fix 3: _check_data_plane_and_escalate falls back to SnodeAPI when no peers
# ===========================================================================


class TestDataPlaneEscalateNoPeersFallback(unittest.TestCase):
    """When no online peers exist (every other node is non-online too),
    the peer-quorum data-plane check returns (0, 0) -> abstain. Without
    the fallback, an UNREACHABLE node whose SPDK actually died stays
    UNREACHABLE forever. Fix: probe the node's own SnodeAPI directly;
    if SPDK is confirmed gone, escalate to OFFLINE.
    """

    def _patched_mod(self, target_node, votes, spdk_up=None, spdk_exc=None):
        from simplyblock_core.services import storage_node_monitor as mod

        db_p = patch.object(mod, "db")
        votes_p = patch.object(mod, "_count_data_plane_votes", return_value=votes)
        sno_p = patch.object(mod, "set_node_offline")
        mock_db = db_p.start()
        votes_p.start()
        mock_sno = sno_p.start()
        self.addCleanup(db_p.stop)
        self.addCleanup(votes_p.stop)
        self.addCleanup(sno_p.stop)

        mock_db.get_storage_node_by_id.return_value = target_node

        # snode_api.spdk_process_is_up(rpc_port, cluster_id) -> (bool, msg)
        if spdk_exc is not None:
            target_node.client = MagicMock(side_effect=spdk_exc)
        else:
            api = MagicMock()
            api.spdk_process_is_up.return_value = (spdk_up, "")
            target_node.client = MagicMock(return_value=api)

        return mod, mock_sno

    def test_peer_quorum_unanimous_disconnect_escalates(self):
        # Baseline: with peer votes, fallback is not consulted.
        target = _node("t", status=StorageNode.STATUS_UNREACHABLE)
        mod, mock_sno = self._patched_mod(target, votes=(3, 3))
        mod._check_data_plane_and_escalate(target)
        mock_sno.assert_called_once()
        # The SnodeAPI fallback should not have been used.
        target.client.assert_not_called() if hasattr(target.client, "assert_not_called") \
            else self.assertFalse(target.client.called)

    def test_partial_peer_disconnect_does_not_escalate(self):
        target = _node("t", status=StorageNode.STATUS_UNREACHABLE)
        mod, mock_sno = self._patched_mod(target, votes=(2, 3))
        mod._check_data_plane_and_escalate(target)
        mock_sno.assert_not_called()
        # Fallback must NOT fire when peers cast votes — those votes are
        # the authoritative signal.
        self.assertFalse(target.client.called)

    def test_no_peers_and_spdk_dead_escalates(self):
        # The headline case: cluster has lost too many nodes to vote, but
        # the node's own SnodeAPI confirms SPDK is gone -> escalate to
        # OFFLINE so auto-restart can fire.
        target = _node("t", status=StorageNode.STATUS_UNREACHABLE)
        mod, mock_sno = self._patched_mod(target, votes=(0, 0), spdk_up=False)
        mod._check_data_plane_and_escalate(target)
        mock_sno.assert_called_once()

    def test_no_peers_and_spdk_alive_does_not_escalate(self):
        # If SnodeAPI says SPDK is alive, the node is in a strange but
        # potentially recoverable state — do not destructively flip to
        # OFFLINE just because the cluster is too damaged to vote.
        target = _node("t", status=StorageNode.STATUS_UNREACHABLE)
        mod, mock_sno = self._patched_mod(target, votes=(0, 0), spdk_up=True)
        mod._check_data_plane_and_escalate(target)
        mock_sno.assert_not_called()

    def test_no_peers_and_snodeapi_unreachable_does_not_escalate(self):
        # SnodeAPI itself is down too -> we have no signal. Stay
        # conservative: do not escalate. The next monitor tick will retry.
        target = _node("t", status=StorageNode.STATUS_UNREACHABLE)
        mod, mock_sno = self._patched_mod(
            target, votes=(0, 0), spdk_exc=ConnectionError("boom"))
        mod._check_data_plane_and_escalate(target)
        mock_sno.assert_not_called()

    def test_restarting_node_skipped(self):
        # Sanity: the existing skip for RESTARTING is preserved.
        target = _node("t", status=StorageNode.STATUS_RESTARTING)
        mod, mock_sno = self._patched_mod(target, votes=(3, 3))
        mod._check_data_plane_and_escalate(target)
        mock_sno.assert_not_called()


# ===========================================================================
# Fix 4: set_node_offline always reaches add_node_to_auto_restart
# ===========================================================================


class TestSetNodeOfflineRobustness(unittest.TestCase):
    """An exception in update_cluster_status or trigger_ana_failover_for_node
    must not strand the node OFFLINE without a queued auto-restart. The
    fix isolates each follow-up step in its own try/except.
    """

    def _patched_mod(self, node, peers=None,
                     update_cluster_status_exc=None,
                     ana_exc=None):
        from simplyblock_core.services import storage_node_monitor as mod

        db_p = patch.object(mod, "db")
        ops_p = patch.object(mod, "storage_node_ops")
        dc_p = patch.object(mod, "device_controller")
        tc_p = patch.object(mod, "tasks_controller")
        ucs_p = patch.object(mod, "update_cluster_status")
        mock_db = db_p.start()
        mock_ops = ops_p.start()
        mock_dc = dc_p.start()
        mock_tc = tc_p.start()
        mock_ucs = ucs_p.start()
        self.addCleanup(db_p.stop)
        self.addCleanup(ops_p.stop)
        self.addCleanup(dc_p.stop)
        self.addCleanup(tc_p.stop)
        self.addCleanup(ucs_p.stop)

        mock_db.get_storage_node_by_id.return_value = node
        mock_db.get_storage_nodes_by_cluster_id.return_value = peers or [node]

        if update_cluster_status_exc:
            mock_ucs.side_effect = update_cluster_status_exc
        if ana_exc:
            mock_ops.trigger_ana_failover_for_node.side_effect = ana_exc

        return mod, {
            "ops": mock_ops, "dc": mock_dc, "tc": mock_tc,
            "ucs": mock_ucs, "db": mock_db,
        }

    def test_set_node_offline_queues_auto_restart_on_happy_path(self):
        node = _node("n", status=StorageNode.STATUS_DOWN,
                     n_online_devs=2, n_offline_devs=0)
        mod, mocks = self._patched_mod(node)
        mod.set_node_offline(node)

        mocks["ops"].set_node_status.assert_called_once()
        args, _ = mocks["ops"].set_node_status.call_args
        self.assertEqual(args[0], "n")
        self.assertEqual(args[1], StorageNode.STATUS_OFFLINE)
        # All ONLINE devs flipped to unavailable.
        self.assertEqual(mocks["dc"].device_set_unavailable.call_count, 2)
        mocks["ucs"].assert_called_once()
        mocks["ops"].trigger_ana_failover_for_node.assert_called_once()
        mocks["tc"].add_node_to_auto_restart.assert_called_once_with(node)

    def test_update_cluster_status_exception_does_not_prevent_auto_restart(self):
        # Headline case: update_cluster_status throws but the auto-restart
        # queue call must still run.
        node = _node("n", status=StorageNode.STATUS_DOWN,
                     n_online_devs=2, n_offline_devs=0)
        mod, mocks = self._patched_mod(
            node, update_cluster_status_exc=RuntimeError("cluster activate failed"))
        mod.set_node_offline(node)

        # Status was flipped, devs were marked unavailable, then UCS raised.
        mocks["ops"].set_node_status.assert_called_once()
        self.assertEqual(mocks["dc"].device_set_unavailable.call_count, 2)
        mocks["ucs"].assert_called_once()
        # Critical: auto-restart still queued.
        mocks["tc"].add_node_to_auto_restart.assert_called_once_with(node)

    def test_ana_failover_exception_does_not_prevent_auto_restart(self):
        node = _node("n", status=StorageNode.STATUS_DOWN,
                     n_online_devs=2, n_offline_devs=0)
        mod, mocks = self._patched_mod(
            node, ana_exc=RuntimeError("ANA RPC timeout"))
        mod.set_node_offline(node)

        mocks["ops"].trigger_ana_failover_for_node.assert_called_once()
        mocks["tc"].add_node_to_auto_restart.assert_called_once_with(node)

    def test_skip_when_already_offline(self):
        # The guard at the top of set_node_offline still skips OFFLINE
        # nodes so we don't churn a node already in the right state.
        node = _node("n", status=StorageNode.STATUS_OFFLINE,
                     n_online_devs=0, n_offline_devs=2)
        mod, mocks = self._patched_mod(node)
        mod.set_node_offline(node)
        mocks["ops"].set_node_status.assert_not_called()
        mocks["tc"].add_node_to_auto_restart.assert_not_called()

    def test_skip_when_in_shutdown_or_restarting(self):
        for st in (StorageNode.STATUS_IN_SHUTDOWN, StorageNode.STATUS_RESTARTING):
            with self.subTest(status=st):
                node = _node("n", status=st)
                mod, mocks = self._patched_mod(node)
                mod.set_node_offline(node)
                mocks["ops"].set_node_status.assert_not_called()
                mocks["tc"].add_node_to_auto_restart.assert_not_called()


# ===========================================================================
# Suspend recovery: pause auto-restart + auto-shutdown drain to all-offline
# ===========================================================================


class TestIsAutoRestartPaused(unittest.TestCase):
    """Auto-restart is paused only while a cluster is SUSPENDED and the
    all-offline drain has not yet completed."""

    def test_paused_when_suspended_and_not_drained(self):
        from simplyblock_core.controllers import tasks_controller
        c = _cluster(status=Cluster.STATUS_SUSPENDED, suspend_drain_complete=False)
        self.assertTrue(tasks_controller.is_auto_restart_paused(c))

    def test_not_paused_when_suspended_and_drained(self):
        from simplyblock_core.controllers import tasks_controller
        c = _cluster(status=Cluster.STATUS_SUSPENDED, suspend_drain_complete=True)
        self.assertFalse(tasks_controller.is_auto_restart_paused(c))

    def test_not_paused_when_active(self):
        from simplyblock_core.controllers import tasks_controller
        c = _cluster(status=Cluster.STATUS_ACTIVE, suspend_drain_complete=False)
        self.assertFalse(tasks_controller.is_auto_restart_paused(c))

    def test_not_paused_when_degraded(self):
        from simplyblock_core.controllers import tasks_controller
        c = _cluster(status=Cluster.STATUS_DEGRADED, suspend_drain_complete=False)
        self.assertFalse(tasks_controller.is_auto_restart_paused(c))


class TestAddNodeToAutoRestartSuspendGate(unittest.TestCase):
    """add_node_to_auto_restart must refuse while a suspended cluster is still
    draining, and proceed once the drain is complete."""

    def _call(self, node, cluster):
        from simplyblock_core.controllers import tasks_controller
        with patch.object(tasks_controller, "db") as mock_db, \
             patch.object(tasks_controller, "_add_task") as mock_add_task:
            mock_db.get_cluster_by_id.return_value = cluster
            mock_db.get_storage_node_by_id.return_value = node
            mock_db.get_storage_nodes_by_cluster_id.return_value = [node]
            mock_add_task.return_value = "task-uuid"
            return tasks_controller.add_node_to_auto_restart(node), mock_add_task

    def test_refused_while_suspended_draining(self):
        node = _node("off-1", status=StorageNode.STATUS_OFFLINE,
                     n_online_devs=0, n_offline_devs=2)
        c = _cluster(status=Cluster.STATUS_SUSPENDED, suspend_drain_complete=False)
        result, add_task = self._call(node, c)
        self.assertFalse(result)
        add_task.assert_not_called()

    def test_allowed_once_drained(self):
        node = _node("off-1", status=StorageNode.STATUS_OFFLINE,
                     n_online_devs=0, n_offline_devs=2)
        c = _cluster(status=Cluster.STATUS_SUSPENDED, suspend_drain_complete=True)
        result, add_task = self._call(node, c)
        self.assertEqual(result, "task-uuid")
        add_task.assert_called_once()


class TestDriveSuspendRecovery(unittest.TestCase):
    """_drive_suspend_recovery force-shuts-down still-up nodes, escalates
    unreachable ones, and flips suspend_drain_complete once all are offline."""

    def _patched_mod(self, cluster, nodes, fresh_cluster=None):
        from simplyblock_core.services import storage_node_monitor as mod
        db_p = patch.object(mod, "db")
        spawn_p = patch.object(mod, "_spawn_recovery_shutdown")
        offline_p = patch.object(mod, "set_node_offline")
        mock_db = db_p.start()
        mock_spawn = spawn_p.start()
        mock_offline = offline_p.start()
        self.addCleanup(db_p.stop)
        self.addCleanup(spawn_p.stop)
        self.addCleanup(offline_p.stop)
        mock_db.get_storage_nodes_by_cluster_id.return_value = nodes
        mock_db.get_cluster_by_id.return_value = fresh_cluster or cluster
        return mod, {"db": mock_db, "spawn": mock_spawn, "offline": mock_offline}

    def test_online_and_down_nodes_are_force_shutdown(self):
        nodes = [
            _node("on-1", status=StorageNode.STATUS_ONLINE),
            _node("down-1", status=StorageNode.STATUS_DOWN),
        ]
        c = _cluster(status=Cluster.STATUS_SUSPENDED, suspend_drain_complete=False)
        mod, mocks = self._patched_mod(c, nodes)
        mod._drive_suspend_recovery(c)
        shut = [call.args[0].get_id() for call in mocks["spawn"].call_args_list]
        self.assertCountEqual(shut, ["on-1", "down-1"])

    def test_operator_stopped_node_not_touched(self):
        on = _node("on-1", status=StorageNode.STATUS_ONLINE)
        on.auto_restart_disabled = True
        c = _cluster(status=Cluster.STATUS_SUSPENDED, suspend_drain_complete=False)
        mod, mocks = self._patched_mod(c, [on])
        mod._drive_suspend_recovery(c)
        mocks["spawn"].assert_not_called()
        mocks["offline"].assert_not_called()

    def test_unreachable_node_escalated_to_offline(self):
        unr = _node("unr-1", status=StorageNode.STATUS_UNREACHABLE)
        c = _cluster(status=Cluster.STATUS_SUSPENDED, suspend_drain_complete=False)
        mod, mocks = self._patched_mod(c, [unr])
        mod._drive_suspend_recovery(c)
        mocks["offline"].assert_called_once()
        self.assertEqual(mocks["offline"].call_args.args[0].get_id(), "unr-1")
        mocks["spawn"].assert_not_called()

    def test_drain_incomplete_does_not_set_flag(self):
        # one node still ONLINE -> drain not complete
        nodes = [
            _node("off-1", status=StorageNode.STATUS_OFFLINE,
                  n_online_devs=0, n_offline_devs=2),
            _node("on-1", status=StorageNode.STATUS_ONLINE),
        ]
        c = _cluster(status=Cluster.STATUS_SUSPENDED, suspend_drain_complete=False)
        fresh = _cluster(status=Cluster.STATUS_SUSPENDED, suspend_drain_complete=False)
        mod, mocks = self._patched_mod(c, nodes, fresh_cluster=fresh)
        mod._drive_suspend_recovery(c)
        self.assertFalse(fresh.suspend_drain_complete)
        fresh.write_to_db.assert_not_called()

    def test_drain_complete_sets_flag(self):
        # all nodes OFFLINE/REMOVED -> drain complete
        nodes = [
            _node("off-1", status=StorageNode.STATUS_OFFLINE,
                  n_online_devs=0, n_offline_devs=2),
            _node("rm-1", status=StorageNode.STATUS_REMOVED),
        ]
        c = _cluster(status=Cluster.STATUS_SUSPENDED, suspend_drain_complete=False)
        fresh = _cluster(status=Cluster.STATUS_SUSPENDED, suspend_drain_complete=False)
        mod, mocks = self._patched_mod(c, nodes, fresh_cluster=fresh)
        mod._drive_suspend_recovery(c)
        self.assertTrue(fresh.suspend_drain_complete)
        fresh.write_to_db.assert_called_once()

    def test_operator_stopped_node_does_not_block_drain(self):
        # an operator-stopped node that is still ONLINE must not block the drain
        on = _node("op-1", status=StorageNode.STATUS_ONLINE)
        on.auto_restart_disabled = True
        off = _node("off-1", status=StorageNode.STATUS_OFFLINE,
                    n_online_devs=0, n_offline_devs=2)
        c = _cluster(status=Cluster.STATUS_SUSPENDED, suspend_drain_complete=False)
        fresh = _cluster(status=Cluster.STATUS_SUSPENDED, suspend_drain_complete=False)
        mod, mocks = self._patched_mod(c, [on, off], fresh_cluster=fresh)
        mod._drive_suspend_recovery(c)
        self.assertTrue(fresh.suspend_drain_complete)

    def test_noop_when_already_drained(self):
        on = _node("on-1", status=StorageNode.STATUS_ONLINE)
        c = _cluster(status=Cluster.STATUS_SUSPENDED, suspend_drain_complete=True)
        mod, mocks = self._patched_mod(c, [on])
        mod._drive_suspend_recovery(c)
        mocks["spawn"].assert_not_called()
        mocks["offline"].assert_not_called()
        mocks["db"].get_storage_nodes_by_cluster_id.assert_not_called()


class TestSetClusterStatusDrainReset(unittest.TestCase):
    """set_cluster_status clears suspend_drain_complete on return to a healthy
    status, but leaves it across the suspended<->in_activation recovery flap."""

    def _call(self, from_status, to_status, drain_complete=True):
        from simplyblock_core import cluster_ops
        cl = MagicMock(spec=Cluster)
        cl.status = from_status
        cl.suspend_drain_complete = drain_complete
        with patch.object(cluster_ops, "db_controller") as mock_dbc, \
             patch.object(cluster_ops, "cluster_events"):
            mock_dbc.get_cluster_by_id.return_value = cl
            # set_cluster_status mutates via a compare-and-set closure:
            # atomic_update(obj, fn) runs fn(obj) inside a tx and returns the
            # object if it changed, else None. Emulate that so the closure's
            # status / in_activation_since / suspend_drain_complete updates
            # actually run against `cl`.
            mock_dbc.atomic_update.side_effect = lambda obj, fn: obj if fn(obj) else None
            cluster_ops.set_cluster_status("cluster-1", to_status)
        return cl

    def test_reset_on_active(self):
        cl = self._call(Cluster.STATUS_SUSPENDED, Cluster.STATUS_ACTIVE)
        self.assertFalse(cl.suspend_drain_complete)

    def test_reset_on_degraded(self):
        cl = self._call(Cluster.STATUS_SUSPENDED, Cluster.STATUS_DEGRADED)
        self.assertFalse(cl.suspend_drain_complete)

    def test_kept_on_in_activation(self):
        # suspended -> in_activation is part of the same recovery; the drain
        # marker must survive so a failed activation does not re-drain.
        cl = self._call(Cluster.STATUS_SUSPENDED, Cluster.STATUS_IN_ACTIVATION)
        self.assertTrue(cl.suspend_drain_complete)

    def test_kept_on_suspended(self):
        cl = self._call(Cluster.STATUS_IN_ACTIVATION, Cluster.STATUS_SUSPENDED)
        self.assertTrue(cl.suspend_drain_complete)



# ---------------------------------------------------------------------------
# The monitor pass over the real database: a suspended stretched cluster
# (3 + 3 nodes on two sites, npcs 1)
# ---------------------------------------------------------------------------

db = layout.db
rpcs = layout.rpcs


class _Pass:
    """One monitor pass over the real database: the probe of the verdict
    answers from ``majority`` (the node ids a peer majority reports
    disconnected), every status write is recorded."""

    def __init__(self, db):
        self.db = db
        self.majority: set = set()
        self.status_writes: list = []

    def probes(self, snodes):
        return {}, {node_id: True for node_id in self.majority}

    def run(self, cluster):
        monitor.update_cluster_status(cluster.get_id())
        return self.db.get_cluster_by_id(cluster.get_id())


@pytest.fixture()
def monitor_pass(db, rpcs):
    """The pass with its RPC-backed and threaded side effects patched at their
    boundaries: the probes, the drain's shutdown thread, the activation, the
    ANA fail-over and the distr broadcasts of a status change."""
    from simplyblock_core import cluster_ops
    p = _Pass(db)
    set_status = cluster_ops.set_cluster_status

    def _set_status(cluster_id, status):
        p.status_writes.append(status)
        return set_status(cluster_id, status)

    with patch.object(monitor, "_collect_status_probes", side_effect=p.probes), \
            patch.object(monitor, "_spawn_recovery_shutdown") as shutdown, \
            patch.object(cluster_ops, "set_cluster_status", side_effect=_set_status), \
            patch.object(cluster_ops, "cluster_activate") as activate, \
            patch.object(monitor, "_maybe_enable_shared_placement"), \
            patch.object(monitor, "_maybe_switch_write_protection"), \
            patch.object(storage_node_ops, "trigger_ana_failover_for_node"), \
            patch("simplyblock_core.distr_controller.send_node_status_event"), \
            patch("simplyblock_core.distr_controller.send_dev_status_event"):
        p.shutdown, p.activate = shutdown, activate
        yield p


def _seed_suspend_cluster(db, **fields):
    """A stored SUSPENDED cluster whose suspend drain has not run, with 3 + 3
    ONLINE nodes on two sites."""
    cluster = layout._seed_cluster(db, status=Cluster.STATUS_SUSPENDED, suspend_drain_complete=False,
                                   **fields)
    a, b = layout._sites(db, cluster)
    return cluster, a, b


def _statuses(db, nodes):
    return [(layout._fresh(db, n).status, layout._fresh(db, n).nvme_devices[0].status) for n in nodes]


OFFLINE_DEV = (StorageNode.STATUS_OFFLINE, NVMeDevice.STATUS_UNAVAILABLE)


class TestStretchedSuspendDrain:

    def test_suspension_is_drained_then_reactivated(self, db, monitor_pass):
        cluster, a, b = _seed_suspend_cluster(db)
        monitor_pass.run(cluster)
        assert monitor_pass.shutdown.call_count == 6
        monitor_pass.activate.assert_called_once_with(cluster.get_id(), force=True)

    def test_suspension_drain_escalates_every_unreachable_node(self, db, monitor_pass):
        # the suspend drain shuts down every ONLINE / DOWN node and escalates
        # every UNREACHABLE one, whatever a peer reports
        monitor_pass.shutdown.side_effect = lambda node: layout._update(
            db, node, status=StorageNode.STATUS_OFFLINE)
        cluster, a, b = _seed_suspend_cluster(db)
        layout._update(db, a[1], status=StorageNode.STATUS_UNREACHABLE)
        layout._update(db, a[2], status=StorageNode.STATUS_DOWN)
        layout._update(db, b[1], status=StorageNode.STATUS_UNREACHABLE)
        layout._update(db, b[2], status=StorageNode.STATUS_OFFLINE)
        after = monitor_pass.run(cluster)
        assert (sorted(c.args[0].get_id() for c in monitor_pass.shutdown.call_args_list)
                == sorted(n.get_id() for n in (a[0], a[2], b[0])))
        assert _statuses(db, [a[1], b[1]]) == [OFFLINE_DEV] * 2
        assert after.status == Cluster.STATUS_SUSPENDED
        assert after.suspend_drain_complete is True


if __name__ == "__main__":
    unittest.main()
