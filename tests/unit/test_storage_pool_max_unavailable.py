"""How many workers the storage MachineConfigPool may take at once.

The pool's maxUnavailable is what OpenShift reads when it rolls a MachineConfig
over the storage workers. It used to be the fault tolerance counted in workers,
which made a rollout take one worker at a time on a cluster that can lose a
whole failure domain. It is now the largest set of workers the storage can
afford to lose together, narrowed by the cap the cluster's owner states.
"""

import unittest
from unittest.mock import MagicMock, patch

from simplyblock_core import cluster_ops, utils
from simplyblock_core.models.cluster import Cluster
from simplyblock_core.models.storage_node import StorageNode


def _cluster(ndcs=1, npcs=1, tolerance=1, domains=True):
    cluster = Cluster()
    cluster.distr_ndcs = ndcs
    cluster.distr_npcs = npcs
    cluster.max_fault_tolerance = tolerance
    cluster.enable_failure_domain = domains
    return cluster


def _node(host, domain, status=StorageNode.STATUS_ONLINE):
    node = StorageNode()
    node.mgmt_ip = host
    node.failure_domain = domain
    node.status = status
    return node


def _racks(*sizes):
    """One worker per node, sizes[i] of them in failure domain i."""
    return [_node(f"10.0.{rack}.{n}", rack)
            for rack, size in enumerate(sizes) for n in range(size)]


class TestStoragePoolMaxUnavailable(unittest.TestCase):

    def test_a_whole_failure_domain_may_go_at_once(self):
        value = cluster_ops.storage_pool_max_unavailable(_cluster(), _racks(3, 3, 3))
        self.assertEqual(value, 3)

    def test_the_largest_failure_domain_sets_the_size(self):
        value = cluster_ops.storage_pool_max_unavailable(_cluster(), _racks(4, 3, 2))
        self.assertEqual(value, 4)

    def test_a_fault_tolerance_of_two_affords_the_two_largest_domains(self):
        cluster = _cluster(ndcs=2, npcs=2, tolerance=2)
        value = cluster_ops.storage_pool_max_unavailable(cluster, _racks(3, 2, 4, 2, 1, 1))
        self.assertEqual(value, 7)

    def test_one_plus_one_on_three_racks_affords_a_rack(self):
        """Two racks stay up, and two failure domains are what 1+1 needs."""
        value = cluster_ops.storage_pool_max_unavailable(_cluster(), _racks(3, 3, 3))
        self.assertEqual(value, 3)

    def test_as_many_domains_as_a_stripe_has_chunks_keep_the_fault_tolerance(self):
        """The control plane refuses a planned shutdown that leaves fewer
        failure domains online than a stripe has chunks (floors.py, floor 3).
        With exactly that many domains the last worker of a rack is refused,
        so a pool the size of a rack only lets OpenShift cordon a worker that
        then waits, cordoned, for one of its rack to come back."""
        self.assertEqual(cluster_ops.storage_pool_max_unavailable(_cluster(), _racks(3, 3)), 1)
        cluster = _cluster(ndcs=2, npcs=2, tolerance=2)
        self.assertEqual(cluster_ops.storage_pool_max_unavailable(cluster, _racks(3, 2, 4, 2)), 2)

    def test_a_domain_of_secondary_nodes_alone_is_not_a_domain_of_the_stripes(self):
        """The shutdown guard counts the failure domains of the primary nodes
        (floors.primary_members): a secondary-only node holds no chunk. Two
        racks of primaries and a third of secondaries are two domains, which
        is what 1+1 needs with none to spare, and the last worker of a rack
        would be refused."""
        nodes = _racks(3, 3, 3)
        for node in nodes[6:]:
            node.is_secondary_node = True
        self.assertEqual(cluster_ops.storage_pool_max_unavailable(_cluster(), nodes), 1)

    def test_a_secondary_node_in_a_domain_of_primaries_is_one_of_its_workers(self):
        """Its worker is in the pool and goes down with its rack."""
        nodes = _racks(3, 3, 3)
        extra = _node("10.0.0.99", 0)
        extra.is_secondary_node = True
        self.assertEqual(cluster_ops.storage_pool_max_unavailable(_cluster(), nodes + [extra]), 4)

    def test_a_secondary_node_with_no_domain_does_not_turn_the_rule_off(self):
        nodes = _racks(3, 3, 3)
        extra = _node("10.0.9.9", -1)
        extra.is_secondary_node = True
        self.assertEqual(cluster_ops.storage_pool_max_unavailable(_cluster(), nodes + [extra]), 3)

    def test_the_domains_it_affords_must_all_be_spare(self):
        """Five racks under 2+2 with a fault tolerance of two: the two racks
        the pool would be sized by leave three, one short of a stripe."""
        cluster = _cluster(ndcs=2, npcs=2, tolerance=2)
        self.assertEqual(cluster_ops.storage_pool_max_unavailable(cluster, _racks(3, 2, 4, 2, 1)), 2)

    def test_every_rack_the_pool_is_sized_by_can_be_shut_down_whole(self):
        """The sizing and the shutdown guard must agree: with the other
        workers of the domains the pool was sized by offline, the last of
        them passes the failure-domain floor exactly when the pool is sized
        by domain."""
        from simplyblock_core import floors
        layouts = (
            (_cluster(), _racks(3, 3, 3)),
            (_cluster(), _racks(3, 3)),
            (_cluster(ndcs=2, npcs=1), _racks(2, 2, 2)),
            (_cluster(ndcs=2, npcs=1), _racks(2, 2, 2, 2)),
            (_cluster(ndcs=2, npcs=2, tolerance=2), _racks(2, 2, 2, 2, 2)),
            (_cluster(ndcs=2, npcs=2, tolerance=2), _racks(2, 2, 2, 2, 2, 2)),
        )
        for cluster, nodes in layouts:
            for index, node in enumerate(nodes):
                node.uuid = f"node-{index}"
            tolerance = cluster.max_fault_tolerance
            by_domain = cluster_ops.storage_pool_max_unavailable(cluster, nodes) > tolerance
            taken = sorted({n.failure_domain for n in nodes})[:tolerance]
            last = next(n for n in nodes if n.failure_domain in taken)
            online = [n for n in nodes if n.failure_domain not in taken or n is last]
            refused = [v for v in floors.evaluate(cluster, nodes, exclude_node_id=last.get_id(),
                                                  online_nodes=online)
                       if v.startswith("failure domains")]
            self.assertEqual(by_domain, not refused,
                             (cluster.distr_ndcs, cluster.distr_npcs, len(nodes), refused))

    def test_a_cluster_outside_failure_domain_mode_keeps_its_fault_tolerance(self):
        value = cluster_ops.storage_pool_max_unavailable(
            _cluster(domains=False), _racks(3, 3, 3))
        self.assertEqual(value, 1)

    def test_too_few_domains_for_a_stripe_keep_the_fault_tolerance(self):
        """Two domains hold the three chunks of a 2+1 stripe, so one of them
        holds two, and two of its workers down are two chunks lost."""
        cluster = _cluster(ndcs=2, npcs=1)
        value = cluster_ops.storage_pool_max_unavailable(cluster, _racks(3, 3))
        self.assertEqual(value, 1)

    def test_a_node_in_no_domain_keeps_the_fault_tolerance(self):
        nodes = _racks(3, 3, 3) + [_node("10.0.9.9", -1)]
        value = cluster_ops.storage_pool_max_unavailable(_cluster(), nodes)
        self.assertEqual(value, 1)

    def test_a_cluster_without_parity_keeps_its_fault_tolerance(self):
        cluster = _cluster(ndcs=1, npcs=0)
        value = cluster_ops.storage_pool_max_unavailable(cluster, _racks(3, 3, 3))
        self.assertEqual(value, 1)

    def test_a_removed_node_is_not_a_worker_of_its_domain(self):
        nodes = _racks(3, 3, 3) + [_node("10.0.0.9", 0, StorageNode.STATUS_REMOVED)]
        value = cluster_ops.storage_pool_max_unavailable(_cluster(), nodes)
        self.assertEqual(value, 3)

    def test_two_nodes_on_one_host_are_one_worker(self):
        """The pool counts machines, and a multi-socket host is one machine."""
        nodes = _racks(2, 2, 2) + [_node("10.0.0.0", 0), _node("10.0.0.1", 0)]
        value = cluster_ops.storage_pool_max_unavailable(_cluster(), nodes)
        self.assertEqual(value, 2)

    def test_the_owners_cap_narrows_it(self):
        value = cluster_ops.storage_pool_max_unavailable(
            _cluster(), _racks(10, 10, 10), worker_cap=3)
        self.assertEqual(value, 3)

    def test_the_owners_cap_does_not_widen_it(self):
        value = cluster_ops.storage_pool_max_unavailable(
            _cluster(), _racks(3, 3, 3), worker_cap=8)
        self.assertEqual(value, 3)

    def test_it_is_never_below_one(self):
        """A pool at zero never rolls a node."""
        cluster = _cluster(tolerance=0, domains=False)
        value = cluster_ops.storage_pool_max_unavailable(cluster, _racks(3))
        self.assertEqual(value, 1)


class TestAClusterSpreadOverSites(unittest.TestCase):
    """On a cluster spread over sites a failure domain is not a rack. With a
    stretched control plane the failure domain of a node is its site, and with
    sync replication the cluster's nodes are on two sites while the pool
    selects the workers of one. A pool sized by failure domain there would let
    a rollout take a site's worth of workers at once, so such a cluster keeps
    what it had: the fault tolerance, counted in workers."""

    def test_a_sync_replication_cluster_is_counted_in_workers(self):
        cluster = _cluster()
        cluster.sync_replication = True
        self.assertEqual(cluster_ops.storage_pool_max_unavailable(cluster, _racks(3, 3, 3)), 1)

    def test_a_stretched_control_plane_is_counted_in_workers(self):
        """Whatever its node records say: the flag is the cluster's own word."""
        cluster = _cluster()
        cluster.stretched_control_plane = True
        self.assertEqual(cluster_ops.storage_pool_max_unavailable(cluster, _racks(3, 3, 3)), 1)

    def test_a_site_on_a_removed_node_does_not_count(self):
        nodes = _racks(3, 3, 3)
        gone = _node("10.0.9.9", 0, status=StorageNode.STATUS_REMOVED)
        gone.site = "site-a"
        self.assertEqual(cluster_ops.storage_pool_max_unavailable(_cluster(), [*nodes, gone]), 3)

    def test_nodes_that_carry_a_site_are_counted_in_workers(self):
        nodes = _racks(3, 3, 3)
        for node in nodes:
            node.site = "site-a" if node.failure_domain == 0 else "site-b"
        self.assertEqual(cluster_ops.storage_pool_max_unavailable(_cluster(), nodes), 1)

    def test_the_owners_cap_still_narrows_it(self):
        cluster = _cluster(npcs=2, tolerance=2)
        cluster.sync_replication = True
        value = cluster_ops.storage_pool_max_unavailable(cluster, _racks(3, 3, 3), worker_cap=1)
        self.assertEqual(value, 1)


class TestMaxConcurrentWorkerRestartsFromCR(unittest.TestCase):

    def _read(self, cr):
        api = MagicMock()
        api.get_namespaced_custom_object.return_value = cr
        with patch.object(utils, "load_kube_config_with_fallback"), \
                patch.object(utils.client, "CustomObjectsApi", return_value=api):
            return utils.get_max_concurrent_worker_restarts_from_cr("a-cluster", "simplyblock")

    def test_it_is_read_from_the_spec(self):
        self.assertEqual(self._read({"spec": {"maxConcurrentWorkerRestarts": 3}}), 3)

    def test_an_unstated_cap_is_no_cap(self):
        self.assertIsNone(self._read({"spec": {}}))

    def test_a_cluster_with_no_custom_resource_has_no_cap(self):
        self.assertIsNone(utils.get_max_concurrent_worker_restarts_from_cr("", ""))

    def _read_failing_with(self, error):
        api = MagicMock()
        api.get_namespaced_custom_object.side_effect = error
        with patch.object(utils, "load_kube_config_with_fallback"), \
                patch.object(utils.client, "CustomObjectsApi", return_value=api), \
                patch.object(utils.time, "sleep"):
            return utils.get_max_concurrent_worker_restarts_from_cr("a-cluster", "simplyblock"), api

    def test_a_custom_resource_that_does_not_exist_states_no_cap(self):
        from kubernetes.client.rest import ApiException
        value, api = self._read_failing_with(ApiException(status=404, reason="Not Found"))
        self.assertIsNone(value)
        self.assertEqual(api.get_namespaced_custom_object.call_count, 1)

    def test_a_cap_that_cannot_be_read_is_not_taken_for_no_cap(self):
        """An API server that cannot be reached says nothing about the cap.
        Read as no cap, it left the pool at the size of a rack on a cluster
        whose owner allows one restart at a time."""
        from kubernetes.client.rest import ApiException
        from urllib3.exceptions import MaxRetryError
        for error in (MaxRetryError(None, "/apis", "connection refused"),
                      ConnectionResetError("reset by peer"),
                      ApiException(status=503, reason="Service Unavailable"),
                      ApiException(status=403, reason="Forbidden")):
            with self.assertRaises(utils.WorkerRestartCapUnreadableError):
                self._read_failing_with(error)

    def test_a_read_that_failed_at_first_is_made_again(self):
        from kubernetes.client.rest import ApiException
        value, api = self._read_failing_with([
            ApiException(status=503, reason="Service Unavailable"),
            {"spec": {"maxConcurrentWorkerRestarts": 2}},
        ])
        self.assertEqual(value, 2)

    def test_a_cap_that_is_not_a_number_is_not_taken_for_no_cap(self):
        for spec in ({"maxConcurrentWorkerRestarts": "two"}, {"maxConcurrentWorkerRestarts": {"a": 1}},
                     "not a mapping"):
            with self.assertRaises(utils.WorkerRestartCapUnreadableError):
                self._read({"spec": spec})


class TestThePoolUnderACapThatCannotBeRead(unittest.TestCase):
    """Activation sizes the pool once. A cap it could not read may be any
    number, one included, so the pool takes one worker at a time: the
    strictest a cap can ask for. The activation itself goes on."""

    def _cap(self, read):
        cluster = _cluster()
        cluster.cr_name, cluster.cr_namespace, cluster.cr_plural = "a-cluster", "simplyblock", "storageclusters"
        with patch.object(utils, "get_max_concurrent_worker_restarts_from_cr", **read) as reader:
            cap = cluster_ops._storage_pool_worker_cap(cluster)
        reader.assert_called_once_with("a-cluster", "simplyblock", "storageclusters")
        return cluster_ops.storage_pool_max_unavailable(cluster, _racks(3, 3, 3), cap)

    def test_a_cap_that_cannot_be_read_keeps_the_pool_at_one(self):
        value = self._cap({"side_effect": utils.WorkerRestartCapUnreadableError("no answer")})
        self.assertEqual(value, 1)

    def test_a_cap_that_was_read_is_applied(self):
        self.assertEqual(self._cap({"return_value": 2}), 2)

    def test_no_cap_leaves_the_storages_own_limit(self):
        self.assertEqual(self._cap({"return_value": None}), 3)

    def test_activation_reads_the_cap_through_it(self):
        import inspect
        source = inspect.getsource(cluster_ops._cluster_activate)
        self.assertIn("_storage_pool_worker_cap(cluster)", source)
        self.assertNotIn("get_max_concurrent_worker_restarts_from_cr", source)


if __name__ == "__main__":
    unittest.main()
