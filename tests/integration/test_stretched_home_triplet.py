"""An LVS led by its home members on a stretched cluster (storage nodes that
carry a site), against the real FoundationDB: the owner rebuilds it as the
leader and only a member may, a restarting member stands behind the node
_rebuild_anchor names, a restart never writes the owner record whole, the
data-plane vote decides a peer's connectivity, and the ANA failover /
failback of a primary flips its next member. Storage nodes (RPC) and the
hublvol / port-block side effects are mocked; the database never is.
"""
import logging
import sys
from unittest.mock import MagicMock, patch

import pytest

from simplyblock_core import storage_node_ops as ops
from simplyblock_core.models.cluster import Cluster
from simplyblock_core.models.storage_node import StorageNode
from simplyblock_core.rpc_client import RPCConnectionError, RPCRemoteError
from simplyblock_core.services import storage_node_monitor
from tests.integration import stretched_layout as layout

ONLINE, OFFLINE = StorageNode.STATUS_ONLINE, StorageNode.STATUS_OFFLINE
_fresh, _update = layout._fresh, layout._update

db = layout.db
rpcs = layout.rpcs
hub = layout.hub
env = layout.env
adopt = layout.adopt


def _rpc_names(rpcs, node):
    """The RPC methods ``node`` received, in order."""
    return [c[0] for c in rpcs[node.get_id()].method_calls]


def _grants(rpcs, nodes):
    """Node ids that were granted the leadership."""
    return [n.get_id() for n in nodes if layout._took_leadership(rpcs[n.get_id()])]


def _nothing_granted(rpcs, nodes):
    """No node of ``nodes`` got a grant: neither a set_leader(True) nor the
    metadata reload that precedes one."""
    assert _grants(rpcs, nodes) == []
    for node in nodes:
        rpcs[node.get_id()].bdev_lvol_update_lvstore.assert_not_called()


def _wired(hub):
    """node id -> (role, target id) of every in-window hublvol connect."""
    return {c.args[0].get_id(): (c.kwargs["role"], c.args[1].get_id())
            for c in hub["connect_to_hublvol"].call_args_list if not c.kwargs.get("attach_only")}


def _examined_then_granted(rpcs, node):
    """``node`` examined the LVS and was then granted the leadership, once,
    with no metadata reload: the grant of a restart."""
    rpc = rpcs[node.get_id()]
    names = _rpc_names(rpcs, node)
    assert names.index("bdev_examine") < names.index("bdev_lvol_set_leader")
    rpc.bdev_examine.assert_called_once_with("raid0_1")
    rpc.bdev_lvol_set_leader.assert_called_once_with("LVS_1", leader=True)
    rpc.bdev_lvol_update_lvstore.assert_not_called()


def _built(rpcs, node):
    """``node`` built its instance of LVS_1 and examined it."""
    rpc = rpcs[node.get_id()]
    assert {c.kwargs["name"] for c in rpc.bdev_distrib_create.call_args_list} == {
        "distrib_11", "distrib_12"}
    rpc.bdev_examine.assert_called_once_with("raid0_1")


def _quiesced(env, nodes):
    """Exactly ``nodes`` were port-blocked, in that order, and released."""
    ids = [n.get_id() for n in nodes]
    assert env.blocked() == ids
    assert set(env.unblocked()) == set(ids)


def _verdicts_asked():
    """The disconnected verdicts asked of the ``env`` double, as ``(peer id,
    lvs_peer_ids, fresh)``."""
    return [(c.args[0].get_id(), c.kwargs.get("lvs_peer_ids"), c.kwargs.get("fresh", False))
            for c in ops._check_peer_disconnected.call_args_list]


# ---------------------------------------------------------------------------
# the leader rebuild
# ---------------------------------------------------------------------------

class TestLeaderRebuild:

    def test_home_led_lvs_rebuilt_by_owner_as_leader(self, db, rpcs, env):
        _, a, b, owner = layout._one_owner_layout(db)
        with patch.object(ops, "recreate_lvstore", return_value=True) as leader_rebuild, \
                patch.object(ops, "recreate_lvstore_on_non_leader") as rebuild:
            assert ops._recreate_all_lvstores_serial(_fresh(db, owner)) is True
        leader_rebuild.assert_called_once()
        rebuild.assert_not_called()

    def test_owner_rebuild_works_on_its_own_members(self, db, rpcs, hub, env, adopt):
        _, a, b, owner = layout._one_owner_layout(db)
        a0, a1, a2 = (n.get_id() for n in a)
        layout._grant_takes(rpcs, a[0])

        assert ops.recreate_lvstore(_fresh(db, owner)) is True

        _examined_then_granted(rpcs, a[0])
        assert layout._roles(rpcs[a0]) == ["primary"]
        assert sorted(env.blocked()) == sorted([a1, a2]) == sorted(env.unblocked())
        adopt.assert_not_called()
        assert layout._hub_callers(hub, "recreate_hublvol") == [a0]
        assert layout._hub_callers(hub, "create_secondary_hublvol") == [a1]
        assert _wired(hub) == {a1: ("secondary", a0), a2: ("tertiary", a0)}
        (failover,) = hub["add_hublvol_failover_path"].call_args_list
        assert [n.get_id() for n in failover.args] == [a2, a0, a1] and failover.kwargs == {}
        assert _fresh(db, owner).lvstore_status == "ready"


class TestLeaderRebuildGuard:
    """Who may rebuild an LVS of a node with a site as its leader
    (recreate_lvstore): a member of the LVS; in a cluster activation only
    its owner."""

    @pytest.fixture()
    def impl(self):
        with patch.object(ops, "_recreate_lvstore_impl", return_value=True) as impl:
            yield impl

    def _rebuild(self, db, node, owner, **kwargs):
        owner = _fresh(db, owner)
        if node.get_id() == owner.get_id():
            return ops.recreate_lvstore(owner, **kwargs)
        return ops.recreate_lvstore(_fresh(db, node), lvs_primary=owner, **kwargs)

    def _refused(self, db, node, owner, match=None, **kwargs):
        with pytest.raises(ops.LVSLeadershipElsewhereError, match=match):
            self._rebuild(db, node, owner, **kwargs)

    def test_only_a_member_rebuilds_the_leader(self, db, env, impl):
        # b0 b1 b2 are nodes of the other site that hold no instance of LVS_1
        _, a, b, owner = layout._one_owner_layout(db)
        for node in b:
            self._refused(db, node, owner, match="not a member")
        impl.assert_not_called()
        assert self._rebuild(db, a[0], owner) is True
        assert self._rebuild(db, a[1], owner) is True       # a takeover by the secondary
        assert [(c.args[0].get_id(), c.kwargs["lvs_primary"] and c.kwargs["lvs_primary"].get_id())
                for c in impl.call_args_list] == [(a[0].get_id(), None), (a[1].get_id(), owner.get_id())]

    def test_secondary_and_tertiary_keep_callers_precondition(self, db, env, impl):
        # the position is the caller's precondition (restart Step 2 decides,
        # nothing asks again): the secondary and the tertiary pass next to a
        # connected primary, and the guard asks no peer anything
        _, a, b, owner = layout._one_owner_layout(db)
        assert self._rebuild(db, a[1], owner) is True
        assert self._rebuild(db, a[2], owner) is True
        assert [c.args[0].get_id() for c in impl.call_args_list] == [a[1].get_id(), a[2].get_id()]
        assert _verdicts_asked() == []

    def test_activation_builds_on_the_owner_only(self, db, env, impl):
        _, a, b, owner = layout._one_owner_layout(db)
        self._refused(db, a[1], owner, match="activation", activation_mode=True)
        impl.assert_not_called()
        assert self._rebuild(db, a[0], owner, activation_mode=True) is True
        assert impl.call_args.args[0].get_id() == a[0].get_id()
        assert impl.call_args.kwargs["activation_mode"] is True
        # an activation asks for no disconnected verdict
        assert _verdicts_asked() == []


# ---------------------------------------------------------------------------
# the restart of a member
# ---------------------------------------------------------------------------

class TestRestartByPosition:
    """ops.recreate_all_lvstores with the real rebuilds
    (layout._restart_for_real)."""

    @pytest.mark.parametrize("restarting, role", [(1, "secondary"), (2, "tertiary")])
    def test_leaderless_home_led_lvs_blocks_no_restart(
            self, db, rpcs, hub, env, adopt, restarting, role):
        # an LVS before its first IO: the secondary and the tertiary rebuild
        # behind the primary although it does not lead
        _, a, b, owner = layout._one_owner_layout(db)

        ret, leader_rebuilds = layout._restart_for_real(db, a[restarting])

        assert ret is True and leader_rebuilds == []
        _built(rpcs, a[restarting])
        assert layout._roles(rpcs[a[restarting].get_id()]) == [role]
        _quiesced(env, [a[0]])
        assert _wired(hub)[a[restarting].get_id()] == (role, a[0].get_id())
        _nothing_granted(rpcs, [*a, *b])
        assert _fresh(db, owner).lvstore_status == "ready"

    @pytest.mark.parametrize("slot", ["secondary", "tertiary"])
    def test_local_restart_never_writes_whole_owner(self, db, rpcs, env, caplog, slot):
        # The owner is a live node: a stale full-object write of the caller's
        # copy would bring back what another flow changed on it meanwhile.
        _, a, b, owner_a = layout._one_owner_layout(db)
        rpcs.lead(owner_a)
        host = a[1] if slot == "secondary" else a[2]
        caplog.set_level(logging.INFO)
        with patch.object(ops, "recreate_lvstore_on_non_leader", return_value=True) as nl:
            assert layout._restart(db, host) is True
        assert [c.args[2].get_id() for c in nl.call_args_list] == [owner_a.get_id()]
        assert _fresh(db, owner_a).lvstore_status == "in_creation"
        stale = [r.getMessage() for r in caplog.records
                 if f"full-object write of {owner_a.get_id()}" in r.getMessage()
                 and "_recreate_all_lvstores_serial" in r.getMessage()]
        assert stale == []


class TestRebuildAnchor:
    """ops._rebuild_anchor by direct calls. a0 owns LVS_1 over a0 a1 a2
    (members 0..2); b0 b1 b2 hold no instance of it."""

    def _layout(self, db):
        _, a, b, owner = layout._one_owner_layout(db)
        return [*a, *b], owner

    def _anchor(self, db, owner, node):
        return ops._rebuild_anchor(_fresh(db, owner), _fresh(db, node), db).get_id()

    @pytest.mark.parametrize("answer", [RPCConnectionError("no answer"), None,
                                        RPCRemoteError(message="busy", code=-16)])
    @pytest.mark.parametrize("reporter", [None, 0])
    def test_silent_candidate_makes_leader_unknown(
            self, db, rpcs, env, answer, reporter):
        """A connected candidate that does not answer is never read as not leading."""
        # ... not even next to a candidate that reports the leadership: the
        # silent one may lead as well.
        members, owner = self._layout(db)
        layout._goes_silent(rpcs, members[1], answer)
        if reporter is not None:
            rpcs.lead(members[reporter])
        with pytest.raises(ops.LVSLeaderUnknownError, match="did not answer"):
            self._anchor(db, owner, members[2])

    def test_two_reported_leaders_make_leader_unknown(self, db, rpcs, env):
        members, owner = self._layout(db)
        rpcs.lead(members[0])
        rpcs.lead(members[1])
        with pytest.raises(ops.LVSLeaderUnknownError, match="more than one"):
            self._anchor(db, owner, members[2])

    def test_one_candidate_that_reports_leadership(self, db, rpcs, env):
        # the secondary, next to a connected non-leading primary
        members, owner = self._layout(db)
        rpcs.lead(members[1])
        assert self._anchor(db, owner, members[2]) == members[1].get_id()

    def test_nobody_leads_primary(self, db, rpcs, env):
        members, owner = self._layout(db)
        assert self._anchor(db, owner, members[1]) == members[0].get_id()
        # every other member was asked, nobody else
        asked = {n.get_id() for n in members if rpcs[n.get_id()].get_lvstore.called}
        assert asked == {members[0].get_id(), members[2].get_id()}

    def test_nobody_leads_primary_down_secondary(self, db, rpcs, env):
        members, owner = self._layout(db)
        env.down.add(members[0].get_id())
        # a disconnected candidate is not asked, so its silence is no "unknown"
        layout._goes_silent(rpcs, members[0], None)
        assert self._anchor(db, owner, members[2]) == members[1].get_id()
        rpcs[members[0].get_id()].get_lvstore.assert_not_called()

    def test_nobody_connected_first_candidate_and_no_probe(self, db, rpcs, env):
        members, owner = self._layout(db)
        env.down.update(n.get_id() for n in members[:2])
        assert self._anchor(db, owner, members[2]) == members[0].get_id()
        for node in members:
            assert rpcs[node.get_id()].method_calls == [], node.get_id()

    def test_siteless_owner_is_anchor_without_probe(self, db, rpcs, env):
        _, a, b, owner = layout._one_owner_layout(db, sited=False)
        owner = _fresh(db, owner)
        assert ops._leader_for_non_leader_rebuild(owner, _fresh(db, a[1]), db) is owner
        assert rpcs[a[0].get_id()].method_calls == []


# ---------------------------------------------------------------------------
# the data-plane vote and the in-site ANA flips
# ---------------------------------------------------------------------------

def _serving_layout(db, *, sited=True):
    """3 + 3 nodes of a degraded cluster: a0 owns LVS_1 over a0 a1 a2, b0
    owns LVS_2 over b0 b1 b2."""
    cluster = layout._seed_cluster(db, status=Cluster.STATUS_DEGRADED, cluster_vip="10.0.0.1")
    a, b = layout._sites(db, cluster, sited=sited)
    layout._make_owner(db, a[0], a, lvs_id=1)
    layout._make_owner(db, b[0], b, lvs_id=2)
    return cluster, [_fresh(db, n) for n in a], [_fresh(db, n) for n in b]


@pytest.fixture()
def links(request):
    """layout.env with the real connectivity classification: the data-plane
    vote, its boundary, reports every node connected. ``_check_peer_disconnected``
    imports storage_node_monitor at call time, so the module patched here is
    pinned in ``sys.modules`` for the test - whatever another test left there."""
    e = layout._Env()
    e.route_fences(request)
    e.votes = MagicMock(name="votes", side_effect=lambda node: (0, 3))
    monitor = storage_node_monitor
    with patch.dict(sys.modules, {monitor.__name__: monitor}), \
            patch.object(ops, "_connect_to_remote_devs", return_value=[]), \
            patch.object(ops, "_connect_to_remote_jm_devs", return_value=[]), \
            patch.object(ops.distr_controller, "send_cluster_map_to_distr", return_value=True), \
            patch.object(monitor, "_count_data_plane_votes_uncached", e.votes), \
            patch.object(ops, "tcp_ports_events"), \
            patch.object(ops, "storage_events"), \
            patch.object(ops, "set_node_status", e.set_node_status), \
            patch.object(ops.constants, "NON_LEADER_BLOCK_QUIESCE_SEC", 0), \
            patch.object(StorageNode, "client", autospec=True), \
            patch("simplyblock_core.utils.hublvol_reconnect.HublvolReconnectCoordinator"):
        yield e


@pytest.mark.parametrize("sited", [True, False], ids=["stretched", "plain"])
def test_vote_decides_peer_connectivity(db, links, sited):
    cluster, a, b = _serving_layout(db, sited=sited)
    assert ops._check_peer_disconnected(a[1]) is False
    assert links.votes.called


_ANA_TRIGGERS = {"failback": ops.trigger_ana_failback_for_node,
                 "failover": ops.trigger_ana_failover_for_node}


class TestAnaFlip:
    """The ANA failover / failback of a node flips the next member of every
    LVS the node is the primary of: a0 of LVS_1 (next member a1). Each
    volume's state is captured at _set_lvol_ana_on_node."""

    @pytest.fixture()
    def flips(self):
        with patch.object(ops, "_served_lvols", side_effect=lambda db_ctrl, owner_id: [f"vol-{owner_id}"]), \
                patch.object(ops, "_set_lvol_ana_on_node") as flip:
            yield flip

    @pytest.mark.parametrize("trigger", list(_ANA_TRIGGERS))
    def test_peer_holding_its_instance_is_flipped(self, db, flips, trigger):
        cluster, a, b = _serving_layout(db)
        ret = _ANA_TRIGGERS[trigger](_fresh(db, a[0]))
        assert {(c.args[0], c.args[1].get_id()) for c in flips.call_args_list} == {
            (f"vol-{a[0].get_id()}", a[1].get_id())}
        if trigger == "failover":
            assert ret is True


class TestFailover:
    """trigger_ana_failover_for_node on the volumes of a0's LVS_1, against the
    RPC mocks: which path is flipped and what counts as an attempt (the
    monitor's one-shot marker)."""

    def test_lost_primary_promotes_its_secondary(self, db, rpcs):
        cluster, a, b, owner = layout._layout(db)
        vol = layout._volume(db, cluster, owner, layout._pool(db, cluster), ns_id=1)
        assert ops.trigger_ana_failover_for_node(_fresh(db, a[0])) is True
        calls = layout._states_by_node(rpcs, (*a, *b), vol.nqn)
        assert calls[a[1].get_id()] == [(1, "optimized")]
        assert all(not v for k, v in calls.items() if k != a[1].get_id())

    def test_peer_with_no_volume_is_still_attempt(self, db, rpcs):
        _, a, b, owner = layout._layout(db)
        assert ops.trigger_ana_failover_for_node(_fresh(db, owner)) is True

    def test_offline_peer_is_skipped_until_it_is_back(self, db, rpcs):
        cluster, a, b, owner = layout._layout(db)
        vol = layout._volume(db, cluster, owner, layout._pool(db, cluster), ns_id=1)
        _update(db, a[1], status=OFFLINE)
        assert ops.trigger_ana_failover_for_node(_fresh(db, owner)) is False
        assert layout._ana_calls(rpcs[a[1].get_id()], vol.nqn) == []
        _update(db, a[1], status=ONLINE)
        assert ops.trigger_ana_failover_for_node(_fresh(db, owner)) is True
        assert layout._ana_calls(rpcs[a[1].get_id()], vol.nqn) == [(1, "optimized")]

    def test_non_primary_attempts_nothing(self, db, rpcs):
        cluster, a, b, owner = layout._layout(db)
        vol = layout._volume(db, cluster, owner, layout._pool(db, cluster), ns_id=1)
        assert ops.trigger_ana_failover_for_node(_fresh(db, a[1])) is False
        assert all(not v for v in layout._states_by_node(rpcs, (*a, *b), vol.nqn).values())

    def test_error_counts_as_attempt(self, db, rpcs):
        _, a, b, owner = layout._layout(db)
        with patch.object(ops, "_lvs_owners_on", side_effect=RuntimeError("db gone")):
            assert ops.trigger_ana_failover_for_node(_fresh(db, owner)) is True

    def test_removed_node_attempts_and_reads_nothing(self, db, rpcs, caplog):
        _, a, b, owner = layout._layout(db)
        removed = _update(db, owner, status=StorageNode.STATUS_REMOVED)
        with patch.object(ops, "_lvs_owners_on", wraps=ops._lvs_owners_on) as owners, \
                caplog.at_level(logging.INFO, logger=ops.logger.name):
            assert ops.trigger_ana_failover_for_node(removed) is False
        owners.assert_not_called()
        assert "ANA failover" not in caplog.text

    def test_monitor_retries_skipped_failover_then_stops(self, db, rpcs, monkeypatch):
        monkeypatch.setattr(storage_node_monitor, "_ana_failover_applied", set())
        cluster, a, b, owner = layout._layout(db)
        vol = layout._volume(db, cluster, owner, layout._pool(db, cluster), ns_id=1)
        owner = _update(db, owner, status=OFFLINE)
        _update(db, a[1], status=OFFLINE)
        assert storage_node_monitor._ana_failover_once(owner) is False
        assert owner.get_id() not in storage_node_monitor._ana_failover_applied
        _update(db, a[1], status=ONLINE)
        assert storage_node_monitor._ana_failover_once(owner) is True
        assert layout._ana_calls(rpcs[a[1].get_id()], vol.nqn) == [(1, "optimized")]
        assert storage_node_monitor._ana_failover_once(owner) is False
        assert layout._ana_calls(rpcs[a[1].get_id()], vol.nqn) == [(1, "optimized")]
