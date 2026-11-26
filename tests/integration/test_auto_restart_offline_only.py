"""
test_auto_restart_offline_only.py – guard tests for
``simplyblock_core.controllers.tasks_controller.add_node_to_auto_restart``
and the recovery tail in ``storage_node_monitor.check_node``.

Background: the storage_node_monitor used to queue an auto-restart task
on any node whose status fell into {DOWN, UNREACHABLE, SCHEDULABLE}.
The DOWN branch turned a port-block (SPDK still alive, recovery is
port-unblock) into a destructive kill-and-replay; on a stressed cluster
that kill-and-replay hit placement errors during lvstore-failover
replay (incident 2026-05-02: worker5 crash-looped 16 times in 52
minutes after a writer-conflict DOWN got queued for restart and the
restart hit unreachable peers).

Subsequent incident 2026-05-06 showed UNREACHABLE shouldn't trigger
auto-restart either: while UNREACHABLE the node's SnodeAPI is by
definition not reachable, so a restart can't run. The natural path is
UNREACHABLE → (mgmt-plane returns) → either ONLINE (if SPDK was alive
throughout) or OFFLINE (SnodeAPI authoritatively reports SPDK gone) →
auto-restart from OFFLINE. So the accepted state set is now just
{OFFLINE, SCHEDULABLE}.

The check_node tail no longer queues auto-restart at all. When health
checks pass on an UNREACHABLE/DOWN node, it flips directly to ONLINE —
SPDK is alive end-to-end and peer NVMe keep-alive rebuilds the data
plane links without a destructive restart.
"""

import unittest
import uuid
from unittest.mock import MagicMock, patch

from simplyblock_core.controllers import tasks_controller
from simplyblock_core.models.cluster import Cluster
from simplyblock_core.models.job_schedule import JobSchedule
from simplyblock_core.models.storage_node import StorageNode
from simplyblock_core.services import tasks_runner_restart as restart_runner
from tests.integration import stretched_layout as layout
from tests.integration.task_driver import handler_reached


def _make_cluster(status=Cluster.STATUS_ACTIVE, distr_npcs=2,
                  enable_failure_domain=False, mode="docker"):
    c = MagicMock(spec=Cluster)
    c.status = status
    c.distr_npcs = distr_npcs
    # Must be an explicit bool: the guard branches on
    # `not cluster.enable_failure_domain`, and a bare MagicMock attribute is
    # truthy — which would silently skip the flat offline-peer-count guard.
    c.enable_failure_domain = enable_failure_domain
    # Default "docker" (matches the model default): the k8s-CR-adoption
    # guard only applies when mode == "kubernetes", so leaving this as the
    # model default keeps every test that doesn't care about it unaffected.
    c.mode = mode
    return c


def _make_node(status, uuid="node-under-test", cluster_id="cluster-1",
               mgmt_ip="10.0.0.1", auto_restart_disabled=False,
               cr_namespace="simplyblock"):
    n = MagicMock(spec=StorageNode)
    n.status = status
    n.cluster_id = cluster_id
    n.mgmt_ip = mgmt_ip
    # Default False: a bare MagicMock attribute is truthy, which would trip
    # the deliberate-shutdown guard and reject every node.
    n.auto_restart_disabled = auto_restart_disabled
    # Default non-empty: only the k8s-CR-adoption tests care about this
    # being unset, and a bare MagicMock attribute is truthy anyway, so this
    # just makes the "CR-linked" default explicit for every other test.
    n.cr_namespace = cr_namespace
    n.get_id = MagicMock(return_value=uuid)
    return n


class TestAddNodeToAutoRestartGuard(unittest.TestCase):
    """add_node_to_auto_restart enqueues only for OFFLINE / SCHEDULABLE;
    everything else (including DOWN and UNREACHABLE) is rejected."""

    def _call(self, node, peers=None, cluster=None):
        """Invoke add_node_to_auto_restart with patched DB + _add_task.

        Returns (return_value, add_task_mock) so the test can assert both
        the result and whether the underlying task was queued.
        """
        peers = peers or []
        cluster = cluster or _make_cluster()
        from simplyblock_core.controllers import tasks_controller

        with patch.object(tasks_controller, "db") as mock_db, \
             patch.object(tasks_controller, "_add_task") as mock_add_task:
            mock_db.get_cluster_by_id.return_value = cluster
            mock_db.get_storage_nodes_by_cluster_id.return_value = peers
            # The function re-fetches the node from DB to defend against
            # callers passing stale local objects (the typical bug:
            # set_node_status flips DB to OFFLINE but the caller's local
            # node.status is still ONLINE). Returning the same test node
            # is fine — its .status reflects the scenario under test.
            mock_db.get_storage_node_by_id.return_value = node
            mock_add_task.return_value = "task-uuid"
            result = tasks_controller.add_node_to_auto_restart(node)
            return result, mock_add_task

    # --- rejection paths ----------------------------------------------------

    def test_rejects_DOWN(self):
        node = _make_node(StorageNode.STATUS_DOWN)
        result, add_task = self._call(node)
        self.assertFalse(result)
        add_task.assert_not_called()

    def test_rejects_UNREACHABLE(self):
        # UNREACHABLE is no longer an auto-restart trigger: while
        # UNREACHABLE, SnodeAPI cannot be reached so a restart can't
        # run. The node converges to OFFLINE (or back to ONLINE) on its
        # own; auto-restart is paired with the OFFLINE flip there.
        node = _make_node(StorageNode.STATUS_UNREACHABLE)
        result, add_task = self._call(node)
        self.assertFalse(result)
        add_task.assert_not_called()

    def test_rejects_ONLINE(self):
        node = _make_node(StorageNode.STATUS_ONLINE)
        result, add_task = self._call(node)
        self.assertFalse(result)
        add_task.assert_not_called()

    def test_rejects_RESTARTING(self):
        node = _make_node(StorageNode.STATUS_RESTARTING)
        result, add_task = self._call(node)
        self.assertFalse(result)
        add_task.assert_not_called()

    def test_rejects_IN_SHUTDOWN(self):
        node = _make_node(StorageNode.STATUS_IN_SHUTDOWN)
        result, add_task = self._call(node)
        self.assertFalse(result)
        add_task.assert_not_called()

    def test_rejects_REMOVED(self):
        node = _make_node(StorageNode.STATUS_REMOVED)
        result, add_task = self._call(node)
        self.assertFalse(result)
        add_task.assert_not_called()

    # --- accept paths -------------------------------------------------------

    def _assert_enqueued(self, status):
        node = _make_node(status)
        result, add_task = self._call(node)
        self.assertEqual(result, "task-uuid")
        add_task.assert_called_once()
        from simplyblock_core.models.job_schedule import JobSchedule
        args, kwargs = add_task.call_args
        self.assertEqual(args[0], JobSchedule.FN_NODE_RESTART)
        self.assertEqual(args[1], node.cluster_id)
        self.assertEqual(args[2], node.get_id())

    def test_accepts_OFFLINE_and_enqueues(self):
        self._assert_enqueued(StorageNode.STATUS_OFFLINE)

    def test_accepts_SCHEDULABLE_and_enqueues(self):
        self._assert_enqueued(StorageNode.STATUS_SCHEDULABLE)

    # --- the OFFLINE path still honors pre-existing guards ------------------

    def test_OFFLINE_still_rejected_when_cluster_inactive(self):
        # Even an OFFLINE node should not be queued if the cluster is in a
        # state where restart is not meaningful (e.g. UNAVAILABLE / removing).
        node = _make_node(StorageNode.STATUS_OFFLINE)
        cluster = _make_cluster(status="unavailable")
        result, add_task = self._call(node, cluster=cluster)
        self.assertFalse(result)
        add_task.assert_not_called()

    # --- deliberate-shutdown guard ------------------------------------------

    def test_OFFLINE_rejected_when_deliberately_shut_down(self):
        # A node stopped on purpose via `sn shutdown` lands in OFFLINE just
        # like a failure-detected node, but carries auto_restart_disabled=True.
        # Auto-restart must refuse it so a deliberate stop stays stopped.
        node = _make_node(StorageNode.STATUS_OFFLINE, auto_restart_disabled=True)
        result, add_task = self._call(node)
        self.assertFalse(result)
        add_task.assert_not_called()

    def test_SCHEDULABLE_rejected_when_deliberately_shut_down(self):
        node = _make_node(StorageNode.STATUS_SCHEDULABLE, auto_restart_disabled=True)
        result, add_task = self._call(node)
        self.assertFalse(result)
        add_task.assert_not_called()

    def test_OFFLINE_rejected_when_too_many_peers_offline(self):
        # The pre-existing offline-peer-count guard still applies. With
        # distr_npcs=2 and 3 other peers not online (and not the same
        # mgmt_ip), the cluster cannot afford the additional outage.
        node = _make_node(StorageNode.STATUS_OFFLINE,
                          uuid="self", mgmt_ip="10.0.0.1")
        peers = [
            _make_node(StorageNode.STATUS_OFFLINE,
                       uuid=f"peer-{i}", mgmt_ip=f"10.0.0.{i+2}")
            for i in range(3)
        ]
        # include self in the list to exercise the "skip self" branch
        peers.append(node)
        cluster = _make_cluster(status=Cluster.STATUS_ACTIVE, distr_npcs=2)
        result, add_task = self._call(node, peers=peers, cluster=cluster)
        self.assertFalse(result)
        add_task.assert_not_called()

    def test_FD_cluster_allows_restart_when_whole_domain_offline(self):
        # Failure-domain regression (incident 2026-07-08): a 1+1 FD cluster
        # loses a whole domain (15 other peers offline). The FD-aware status
        # logic keeps it DEGRADED (never SUSPENDED), so the flat
        # offline_nodes(15) > npcs(1) guard would permanently block
        # auto-restart. With enable_failure_domain the count guard must be
        # skipped and the restart enqueued — otherwise the rebooted domain
        # never comes back online.
        node = _make_node(StorageNode.STATUS_OFFLINE, uuid="self",
                          mgmt_ip="10.0.0.1")
        peers = [
            _make_node(StorageNode.STATUS_OFFLINE,
                       uuid=f"peer-{i}", mgmt_ip=f"10.0.0.{i + 2}")
            for i in range(15)
        ]
        peers.append(node)
        cluster = _make_cluster(status=Cluster.STATUS_DEGRADED, distr_npcs=1,
                                enable_failure_domain=True)
        result, add_task = self._call(node, peers=peers, cluster=cluster)
        self.assertEqual(result, "task-uuid")
        add_task.assert_called_once()

    def test_FD_cluster_still_paused_when_suspended_not_drained(self):
        # The SUSPENDED-not-drained pause (is_auto_restart_paused) still wins
        # over the FD short-circuit — genuinely past-tolerance loss must wait
        # for the drain regardless of failure domains.
        from simplyblock_core.controllers import tasks_controller
        node = _make_node(StorageNode.STATUS_OFFLINE, uuid="self")
        cluster = _make_cluster(status=Cluster.STATUS_SUSPENDED, distr_npcs=1,
                                enable_failure_domain=True)
        with patch.object(tasks_controller, "is_auto_restart_paused",
                          return_value=True):
            result, add_task = self._call(node, cluster=cluster)
        self.assertFalse(result)
        add_task.assert_not_called()


class TestAddNodeToAutoRestartK8sAdoptionGuard(unittest.TestCase):
    """A k8s-managed node that hasn't been CR-linked yet (cr_namespace
    unset) must not get an auto-restart task queued.

    Background (2026-08-10 helm-to-operator upgrade test): the health
    check's data-nic ping builds a k8s-service hostname from
    node.cr_namespace. An empty cr_namespace (a node mid-adoption, whose
    CR refs get patched in a later step) produces an unresolvable
    "..svc" hostname, which the runner treats as
    "unreachable, retry" forever — and the resulting task's mere
    existence blocks any manual `sn restart`/`sn shutdown` on the node,
    crash or no crash. Refusing to queue the task at all is what actually
    protects the manual path.

    Docker deployments must be unaffected: cr_namespace is legitimately
    always empty there, so the guard only applies when cluster.mode is
    "kubernetes".
    """

    def _call(self, node, cluster):
        from simplyblock_core.controllers import tasks_controller
        with patch.object(tasks_controller, "db") as mock_db, \
             patch.object(tasks_controller, "_add_task") as mock_add_task:
            mock_db.get_cluster_by_id.return_value = cluster
            mock_db.get_storage_nodes_by_cluster_id.return_value = []
            mock_db.get_storage_node_by_id.return_value = node
            mock_add_task.return_value = "task-uuid"
            result = tasks_controller.add_node_to_auto_restart(node)
            return result, mock_add_task

    def test_rejects_k8s_node_without_cr_namespace(self):
        node = _make_node(StorageNode.STATUS_OFFLINE, cr_namespace="")
        cluster = _make_cluster(mode="kubernetes")
        result, add_task = self._call(node, cluster)
        self.assertFalse(result)
        add_task.assert_not_called()

    def test_accepts_k8s_node_once_cr_linked(self):
        node = _make_node(StorageNode.STATUS_OFFLINE, cr_namespace="simplyblock")
        cluster = _make_cluster(mode="kubernetes")
        result, add_task = self._call(node, cluster)
        self.assertEqual(result, "task-uuid")
        add_task.assert_called_once()

    def test_docker_node_without_cr_namespace_still_enqueues(self):
        # Docker deployments never populate cr_namespace at all — the guard
        # must not mistake that for "mid-adoption" and block real auto-restart.
        node = _make_node(StorageNode.STATUS_OFFLINE, cr_namespace="")
        cluster = _make_cluster(mode="docker")
        result, add_task = self._call(node, cluster)
        self.assertEqual(result, "task-uuid")
        add_task.assert_called_once()


class TestSetNodeOfflinePairing(unittest.TestCase):
    """Sanity check: set_node_offline is the canonical caller that pairs
    the OFFLINE flip with the auto-restart queue, so its call site is the
    one that must continue to work post-fix.
    """

    def test_set_node_offline_calls_add_node_to_auto_restart(self):
        # Verify the source still has the call: a regression guard that
        # nobody accidentally removes the only legitimate auto-restart
        # trigger while tightening the controller guard.
        import os
        path = os.path.join(
            os.path.dirname(__file__), "..", "..",
            "simplyblock_core", "services", "storage_node_monitor.py",
        )
        with open(path, "r") as f:
            src = f.read()
        # The set_node_offline body must still include the auto-restart call.
        self.assertIn("def set_node_offline", src)
        # Locate the function span and verify add_node_to_auto_restart appears
        # within it (use a simple slice between this def and the next def).
        start = src.index("def set_node_offline")
        nxt = src.index("\ndef ", start + 1)
        body = src[start:nxt]
        self.assertIn("add_node_to_auto_restart", body,
                      "set_node_offline must still queue auto-restart")


class TestCheckNodeTail(unittest.TestCase):
    """Source-level guard: the tail of check_node() in storage_node_monitor
    no longer queues auto-restart at all. Instead, when an UNREACHABLE
    or DOWN node passes every health probe, the tail flips it directly
    to STATUS_ONLINE — SPDK is alive end-to-end and peer NVMe keep-alive
    handles data-plane reconnect.

    Assertion is source-level rather than runtime because the service
    module has a ``while True`` and pulling it in requires the full
    module-load dance the other service tests already use.
    """

    def _check_node_body(self):
        import os
        path = os.path.join(
            os.path.dirname(__file__), "..", "..",
            "simplyblock_core", "services", "storage_node_monitor.py",
        )
        with open(path, "r") as f:
            src = f.read()
        start = src.index("def check_node(")
        nxt = src.index("\ndef ", start + 1)
        return src[start:nxt]

    def test_tail_flips_UNREACHABLE_or_DOWN_to_ONLINE(self):
        body = self._check_node_body()
        # The tail's recovery branch must mention BOTH STATUS_UNREACHABLE
        # and STATUS_DOWN, and call set_node_status with STATUS_ONLINE.
        self.assertIn("STATUS_UNREACHABLE", body)
        self.assertIn("STATUS_DOWN", body)
        # Use the LAST occurrence of STATUS_UNREACHABLE — earlier
        # occurrences are in the early-skip / state-classification
        # blocks at the head of check_node and aren't the recovery branch.
        idx = body.rindex("STATUS_UNREACHABLE")
        window = body[idx:idx + 2000]
        self.assertIn("STATUS_ONLINE", window,
                      "tail recovery branch must flip to STATUS_ONLINE")
        self.assertIn("set_node_status", window,
                      "tail recovery branch must call set_node_status")

    def test_tail_does_not_queue_auto_restart(self):
        body = self._check_node_body()
        # The check_node tail (after the port/data-nic check is collected) must
        # not call add_node_to_auto_restart for any state. Auto-restart is paired
        # at its own state-flip site (set_node_offline / set_node_schedulable).
        # The port check now runs in a parallel thread; its result is read into
        # `node_port_check`, so anchor the tail there.
        self.assertIn("node_port_check", body)
        tail = body[body.index("node_port_check"):]
        self.assertNotIn(
            "add_node_to_auto_restart", tail,
            "auto-restart must not be queued from the check_node tail; "
            "the legitimate triggers (OFFLINE, SCHEDULABLE) pair with the "
            "state flip at their own call sites",
        )

    def test_set_node_offline_branch_still_intact(self):
        body = self._check_node_body()
        # Sanity: the spdk_process_is_up=False branch still calls
        # set_node_offline (which is the legitimate OFFLINE trigger).
        self.assertIn("set_node_offline(snode)", body)


class TestDeliberateShutdownWiring(unittest.TestCase):
    """Source-level guards for the deliberate-shutdown flag lifecycle:
    set on shutdown, cleared on the ONLINE transition, and honored by the
    monitor's re-queue scan. Source-level (like TestCheckNodeTail) because
    the runtime paths need a live DBController.
    """

    def _read(self, *parts):
        import os
        path = os.path.join(os.path.dirname(__file__), "..", "..", *parts)
        with open(path, "r") as f:
            return f.read()

    def _func_body(self, src, signature):
        start = src.index(signature)
        nxt = src.index("\ndef ", start + 1)
        return src[start:nxt]

    def test_shutdown_sets_flag(self):
        src = self._read("simplyblock_core", "storage_node_ops.py")
        body = self._func_body(src, "def shutdown_storage_node(")
        self.assertIn("auto_restart_disabled = True", body,
                      "shutdown_storage_node must mark the node "
                      "auto_restart_disabled so the monitor leaves it alone")

    def test_set_node_status_clears_flag_on_online(self):
        src = self._read("simplyblock_core", "storage_node_ops.py")
        body = self._func_body(src, "def set_node_status(")
        # The clear must live inside the ONLINE branch.
        idx = body.index("STATUS_ONLINE:")
        window = body[idx:idx + 800]
        self.assertIn("auto_restart_disabled = False", window,
                      "set_node_status must clear auto_restart_disabled "
                      "when the node returns ONLINE")

    def test_requeue_scan_skips_deliberately_shut_down(self):
        src = self._read("simplyblock_core", "services", "storage_node_monitor.py")
        body = self._func_body(src, "def _requeue_stuck_auto_restarts(")
        self.assertIn("auto_restart_disabled", body,
                      "the re-queue scan must skip deliberately shut-down nodes")



# ---------------------------------------------------------------------------
# Against the real database: a stretched cluster of 3 + 3 nodes on two
# sites, npcs 1, no failure domains
# ---------------------------------------------------------------------------

db = layout.db


def _stretched(db, status, **fields):
    """The cluster stored ``status``; nodes a0..a2 OFFLINE, b0..b2 ONLINE."""
    cluster = layout._seed_cluster(db, status=status, enable_failure_domain=False, **fields)
    a, b = layout._sites(db, cluster)
    a = [layout._update(db, node, status=StorageNode.STATUS_OFFLINE) for node in a]
    return cluster, a, b


def _restart_task(db, cluster, node_id):
    """A queued restart task of ``node_id``, as stored."""
    task = JobSchedule()
    task.uuid = str(uuid.uuid4())
    task.cluster_id = cluster.get_id()
    task.function_name = JobSchedule.FN_NODE_RESTART
    task.node_id = node_id
    task.status = JobSchedule.STATUS_NEW
    task.max_retry = 10
    task.write_to_db(db.kv_store)
    return task


def _deferred(task):
    """The restart runner, driven through its spec, leaves ``task`` waiting."""
    return not handler_reached(restart_runner.SPEC, task)


def test_runner_with_task_of_missing_node_waits_for_the_suspend_drain(db):
    # the cluster-wide pause of an undrained suspension holds a task whose
    # node is gone as well
    cluster, _, _ = _stretched(db, Cluster.STATUS_SUSPENDED, suspend_drain_complete=False)
    assert _deferred(_restart_task(db, cluster, "no-such-node")) is True


def test_stretched_cluster_keeps_flat_guard(db):
    # three nodes offline with npcs 1 on a DEGRADED cluster without failure
    # domains: the flat past-FTT node-count guard refuses the restart
    cluster, a, _ = _stretched(db, Cluster.STATUS_DEGRADED)
    assert tasks_controller.add_node_to_auto_restart(layout._fresh(db, a[0])) is False
    assert tasks_controller.get_active_node_restart_task(cluster.get_id(), a[0].get_id()) is False


if __name__ == "__main__":
    unittest.main()
