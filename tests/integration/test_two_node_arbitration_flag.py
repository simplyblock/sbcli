"""Switching two-node arbitration on through its writer,
``cluster_ops.set_two_node_arbitration`` (behind the v2 PUT and the private
``cluster set``), against the real FoundationDB.
"""
from unittest.mock import patch

import pytest

from simplyblock_core import cluster_ops
from tests.integration import stretched_layout as layout

db = layout.db


@pytest.fixture()
def core_db(db):
    with patch.object(cluster_ops, "db_controller", db):
        yield db


def _flag(db, cluster):
    return db.get_cluster_by_id(cluster.get_id()).two_node_arbitration


def test_regular_cluster_takes_flag(core_db):
    cluster = layout._seed_cluster(core_db)
    cluster_ops.set_two_node_arbitration(cluster.get_id(), True)
    assert _flag(core_db, cluster) is True
