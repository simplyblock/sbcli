"""find_leader_with_failover(recover=False) against the real FoundationDB: a
lookup that reports who leads an LVS and never makes a leader - nothing is
granted, forced or signalled, its miss is no no-leader verdict, and a cached
verdict is still honoured. a0 owns LVS_1 over a0 a1 a2 on a stretched
cluster. Storage nodes (RPC) and the hublvol / port-block side effects are
mocked; the database and its locks never are.
"""
from unittest.mock import patch

import pytest

from simplyblock_core import storage_node_ops as ops
from simplyblock_core.rpc_client import RPCException
from simplyblock_core.utils import ttl_cache
from tests.integration import stretched_layout as layout

_fresh = layout._fresh

db = layout.db
rpcs = layout.rpcs
hub = layout.hub
env = layout.env


@pytest.fixture()
def no_sleep():
    with patch.object(ops.time, "sleep"):
        yield


def _members(db, nodes):
    return [_fresh(db, n) for n in nodes]


def _grants(rpcs, nodes):
    """Node ids that were granted the leadership."""
    return [n.get_id() for n in nodes if layout._took_leadership(rpcs[n.get_id()])]


def _nothing_granted(rpcs, nodes):
    """No node of ``nodes`` got a grant: neither a set_leader(True) nor the
    metadata reload that precedes one."""
    assert _grants(rpcs, nodes) == []
    for node in nodes:
        rpcs[node.get_id()].bdev_lvol_update_lvstore.assert_not_called()


def _journal_ready(rpcs, node):
    """``node`` reports two ready copies of its journal on its own site."""
    rpcs[node.get_id()].jc_get_jm_status.return_value = {
        "jm_x": True, "remote_jm_yn1": True, "remote_xs_jm_zn1": False}


def _leaderless(db, rpcs):
    """Nobody leads LVS_1, and the recovery WOULD grant on its owner a0: its
    journal is ready and a grant on it takes."""
    cluster, a, b, owner = layout._one_owner_layout(db)
    _journal_ready(rpcs, owner)
    layout._grant_takes(rpcs, owner)
    return cluster, a, b


class TestLookupWithoutRecovery:

    def test_leaderless_lvs_has_no_leader_and_gets_none(self, db, rpcs, hub, env, no_sleep):
        cluster, a, b = _leaderless(db, rpcs)
        assert ops.find_leader_with_failover(_members(db, a), "LVS_1", recover=False) == (None, [])
        for node in (*a, *b):
            rpc = rpcs[node.get_id()]
            rpc.bdev_lvol_update_lvstore.assert_not_called()
            rpc.bdev_lvol_set_leader.assert_not_called()
            rpc.bdev_lvol_set_lvs_signal.assert_not_called()
        # the recovery takes this lock first and never releases it: free
        # means it did not start
        assert db.acquire_lvstore_lock(cluster.get_id(), "takeleader/LVS_1", "test") == (True, None)

    def test_answer_does_not_hold_off_later_recovery(self, db, rpcs, hub, env, no_sleep):
        _, a, b = _leaderless(db, rpcs)
        assert ops.find_leader_with_failover(_members(db, a), "LVS_1", recover=False) == (None, [])
        # not a "confirmed leaderless" verdict: the default lookup still recovers
        leader, _ = ops.find_leader_with_failover(_members(db, a), "LVS_1")
        assert leader.get_id() == a[0].get_id()
        assert _grants(rpcs, [*a, *b]) == [a[0].get_id()]

    def test_cached_no_leader_verdict_is_honoured(self, db, rpcs, env):
        cluster, a, b, _ = layout._one_owner_layout(db)
        rpcs.lead(a[0])
        ttl_cache.no_leader_cache.put((cluster.get_id(), "LVS_1"), True)
        assert ops.find_leader_with_failover(_members(db, a), "LVS_1", recover=False) == (None, [])
        for node in (*a, *b):
            rpcs[node.get_id()].get_lvstore.assert_not_called()

    def test_unreachable_member_forces_no_leader_change(self, db, rpcs, hub, env, no_sleep):
        _, a, b, _ = layout._one_owner_layout(db)
        # a0 does not answer on mgmt while its fabric is healthy
        layout._goes_silent(rpcs, a[0], RPCException("timeout"))
        assert ops.find_leader_with_failover(_members(db, a), "LVS_1", recover=False) == (None, [])
        for node in (*a, *b):
            rpcs[node.get_id()].bdev_lvol_set_lvs_signal.assert_not_called()
        # nor does the default lookup: it goes through the guarded leaderless
        # recovery, which grants nothing while no taker's journal is ready
        assert ops.find_leader_with_failover(_members(db, a), "LVS_1") == (None, [])
        for node in (*a, *b):
            rpcs[node.get_id()].bdev_lvol_set_lvs_signal.assert_not_called()
        _nothing_granted(rpcs, [*a, *b])
