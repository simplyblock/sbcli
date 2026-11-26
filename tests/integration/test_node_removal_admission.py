"""Node removal admission and the start of the Kubernetes drain on a cluster
whose nodes carry a site, against the real FoundationDB: an owner with
volumes is admitted (the drain migrates them), and a node's drain starts.
Storage nodes (RPC) are mocked; the database never is.
"""
from unittest.mock import patch

import pytest

from simplyblock_core import storage_node_ops as ops
from simplyblock_core.controllers import node_drain_steps
from simplyblock_core.models.storage_node import StorageNode
from tests.integration import stretched_layout as layout

db = layout.db
rpcs = layout.rpcs
_fresh = layout._fresh


@pytest.fixture()
def admissible():
    """The checks of check_removal_admission that are not about volumes
    pass: fault tolerance, failure-domain balance, replica relocation."""
    with patch.object(ops, "_check_ftt_allows_node_removal", return_value=(True, "")), \
            patch.object(ops, "_check_replica_relocation_feasible", return_value=(True, "")), \
            patch("simplyblock_core.controllers.cluster_expansion.preconditions."
                  "check_fd_admission_for_remove", return_value=(True, "")):
        yield


def _layout(db):
    """a0 owns LVS_1 over a0 a1 a2, b0 owns LVS_2 over b0 b1 b2."""
    cluster, a, b, owner_a, owner_b = layout._two_owner_layout(db)
    return cluster, a, b, owner_a


class TestAdmission:

    def test_the_drain_takes_the_volumes(self, db, rpcs, admissible):
        cluster, a, b, owner = _layout(db)
        layout._volume(db, cluster, owner, layout._pool(db, cluster))
        assert ops.check_removal_admission(_fresh(db, owner), db) == (True, "")


class TestDrainStart:

    def test_the_drain_starts(self, db, rpcs, admissible):
        # b1 is LVS_2's secondary and owns nothing.
        cluster, a, b, owner = _layout(db)
        with patch.object(ops, "shutdown_storage_node", return_value=True) as shutdown, \
                patch.object(node_drain_steps, "_spawn", return_value=True) as spawn:
            assert node_drain_steps.prepare_node_for_removal(b[1].get_id())["started"] is True
        shutdown.assert_called_once()
        spawn.assert_called_once()
        assert _fresh(db, b[1]).status == StorageNode.STATUS_MIGRATING_DEVICES
