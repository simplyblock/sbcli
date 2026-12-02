"""StorageNode.add_hublvol_failover_path against the real FoundationDB: the
reconciled hublvol takes the LVS metadata from ``lvs_node`` when given (the
LVS owner, which a takeover by a secondary passes), else from the primary.
"""
from unittest.mock import patch

from tests.integration import stretched_layout as layout

db = layout.db


def test_failover_path_takes_metadata_from_lvs_node(db):
    cluster = layout._seed_cluster(db)
    tert, leader, peer, owner = (layout._seed_node(db, cluster, name, "") for name in ("t", "l", "p", "o"))
    with patch("simplyblock_core.utils.hublvol_reconnect.HublvolReconnectCoordinator") as coordinator:
        tert.add_hublvol_failover_path(leader, peer, lvs_node=owner)
        tert.add_hublvol_failover_path(leader, peer)
    calls = coordinator.return_value.reconcile.call_args_list
    assert calls[0].args == (tert, owner, [leader, peer])
    assert calls[1].args == (tert, leader, [leader, peer])
