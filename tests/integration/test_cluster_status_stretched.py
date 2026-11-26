"""The cluster status verdict of the storage node monitor
(storage_node_monitor._next_cluster_verdict) on a stretched cluster: 3 + 3
nodes on two sites, ndcs 1 / npcs 1, against the real FoundationDB. The sites
do not split the verdict: it counts the nodes of the whole cluster against
its fault tolerance. The RPC probes the verdict reads are mocked at their
boundary; the database never is.
"""
from unittest.mock import patch

from simplyblock_core.models.cluster import Cluster
from simplyblock_core.models.storage_node import StorageNode
from simplyblock_core.services import storage_node_monitor as monitor
from tests.integration import stretched_layout as layout

db = layout.db


def _verdict(db, cluster, dp_gone=()):
    """The status verdict; ``dp_gone``: nodes a peer majority reports gone
    from the data plane."""
    probes = ({}, {node.get_id(): True for node in dp_gone})
    with patch.object(monitor, "_collect_status_probes", return_value=probes):
        return monitor._next_cluster_verdict(cluster.get_id())


def _status(db, cluster, dp_gone=()):
    return _verdict(db, cluster, dp_gone).status


class TestClusterStatus:

    def test_healthy(self, db):
        cluster = layout._seed_cluster(db)
        layout._sites(db, cluster)
        assert _status(db, cluster) == Cluster.STATUS_ACTIVE

    def test_site_offline_suspends(self, db):
        cluster = layout._seed_cluster(db)
        a, b = layout._sites(db, cluster)
        for node in a:
            layout._update(db, node, status=StorageNode.STATUS_OFFLINE)
        assert _status(db, cluster) == Cluster.STATUS_SUSPENDED
