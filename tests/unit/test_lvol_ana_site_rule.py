"""The ANA rule of a volume's paths when its storage nodes carry a site (a
stretched cluster): lvol_ana_state, the in-site failover state of the LVS
secondary, the listener probe, the follower redirect check and the drift the
lvol monitor repairs. A volume is served from its owner's site; on a node
without a site every path keeps the state its caller passes.
"""
from types import SimpleNamespace
from unittest.mock import MagicMock, create_autospec

import pytest

from simplyblock_core import storage_node_ops as ops
from simplyblock_core.models.cluster import Cluster
from simplyblock_core.models.iface import IFace
from simplyblock_core.models.lvol_model import LVol
from simplyblock_core.models.storage_node import StorageNode
from simplyblock_core.rpc_client import (
    RPCClient,
    RPCConnectionError,
    RPCException,
    RPCHTTPError,
    RPCRemoteError,
)

FIRST_SITE, SECOND_SITE = "site-a", "site-b"


def _owner(**fields):
    """``p`` owns LVS_1 with secondary ``s`` and tertiary ``t``, on FIRST_SITE."""
    node = StorageNode()
    node.uuid = "p"
    node.site = FIRST_SITE
    node.lvstore = "LVS_1"
    node.secondary_node_id = "s"
    node.tertiary_node_id = "t"
    for key, value in fields.items():
        setattr(node, key, value)
    return node


def _node(node_id, site=FIRST_SITE):
    node = StorageNode()
    node.uuid = node_id
    node.site = site
    return node


def _lvol(**fields):
    lvol = LVol()
    lvol.uuid = "lv-1"
    lvol.node_id = "p"
    for key, value in fields.items():
        setattr(lvol, key, value)
    return lvol


def _ctx(owner=None, primary_status=""):
    return ops.SyncAnaContext(Cluster(), owner or _owner(), primary_status)


MEMBERS = [("p", FIRST_SITE), ("s", FIRST_SITE), ("t", FIRST_SITE)]


def _states(lvol, ctx, state="non_optimized", **kwargs):
    return {nid: ops.lvol_ana_state(lvol, _node(nid, site), state, ctx=ctx, **kwargs)
            for nid, site in MEMBERS}


class TestAnaRule:

    def test_paths_on_the_owner_site(self):
        # The volume names no site of its own: it is served from its owner's.
        assert _states(_lvol(), _ctx()) == {
            "p": "optimized", "s": "non_optimized", "t": "non_optimized"}

    def test_callers_inaccessible_closes_every_path(self):
        # Activation registers every path closed until its Pass 4.
        assert set(_states(_lvol(), _ctx(), state="inaccessible").values()) == {"inaccessible"}

    def test_promoted_member_is_optimized(self):
        assert ops.lvol_ana_state(_lvol(), _node("s"), "optimized",
                                  promoted=True, ctx=_ctx()) == "optimized"

    def test_ftt1_owner_without_tertiary(self):
        ctx = _ctx(_owner(tertiary_node_id=""))
        assert ops.lvol_ana_state(_lvol(), _node("s"), "optimized", ctx=ctx) == "non_optimized"
        assert ops.lvol_ana_state(_lvol(), _node("p"), "non_optimized", ctx=ctx) == "optimized"

    @pytest.mark.parametrize("site", ["", MagicMock(name="site")])
    def test_siteless_node_keeps_callers_state(self, site):
        # No ctx and no database in this tier: a read would raise.
        node = SimpleNamespace(site=site, get_id=lambda: "p")
        for state in ("optimized", "non_optimized", "inaccessible"):
            assert ops.lvol_ana_state(_lvol(), node, state) == state


class TestSecondaryWhilePrimaryIsDown:
    """The rule keeps the LVS secondary optimized while its primary is
    OFFLINE, without any caller's ``promoted``."""

    def _state(self, node, primary_status):
        return ops.lvol_ana_state(_lvol(), node, "non_optimized", ctx=_ctx(primary_status=primary_status))

    def test_primary_offline_secondary_is_optimized(self):
        assert self._state(_node("s"), StorageNode.STATUS_OFFLINE) == "optimized"

    @pytest.mark.parametrize("status", [StorageNode.STATUS_RESTARTING, StorageNode.STATUS_ONLINE,
                                        StorageNode.STATUS_UNREACHABLE])
    def test_otherwise_it_stays_non_optimized(self, status):
        assert self._state(_node("s"), status) == "non_optimized"

    def test_tertiary_is_unchanged(self):
        assert self._state(_node("t"), StorageNode.STATUS_OFFLINE) == "non_optimized"


class TestFollowerRedirectOk:

    @staticmethod
    def _rpc(answer=None, error=None):
        rpc = create_autospec(RPCClient, instance=True)
        if error is not None:
            rpc.get_lvstore.side_effect = error
        else:
            rpc.get_lvstore.return_value = answer
        return rpc

    @pytest.mark.parametrize("connected,redirect,expected", [
        (True, True, True), (False, True, False), (True, False, False), (False, False, False)])
    def test_follower_needs_both(self, connected, redirect, expected):
        rpc = self._rpc({"lvs leadership": False, "connect_state": connected, "lvs_redirect": redirect})
        assert ops.follower_redirect_ok(rpc, "LVS_1") is expected
        rpc.get_lvstore.assert_called_once_with("LVS_1")

    def test_leader_has_no_redirect_to_judge(self):
        rpc = self._rpc({"lvs leadership": True, "connect_state": False, "lvs_redirect": False})
        assert ops.follower_redirect_ok(rpc, "LVS_1") is None

    @pytest.mark.parametrize("answer", [
        None, "x", [{"lvs leadership": False, "connect_state": True, "lvs_redirect": True}],
        {"lvs leadership": False},
        {"lvs leadership": False, "connect_state": 1, "lvs_redirect": True},
        {"connect_state": True, "lvs_redirect": True},
        {"lvs leadership": "yes", "connect_state": True, "lvs_redirect": True}])
    def test_what_cannot_be_told_is_none(self, answer):
        # None: no lvstore (get_lvstore's ENODEV).
        assert ops.follower_redirect_ok(self._rpc(answer), "LVS_1") is None

    @pytest.mark.parametrize("error", [
        RPCConnectionError("down"), RPCRemoteError(message="busy", code=-16),
        RPCHTTPError("HTTP 500", status_code=500, response_text="")])
    def test_failing_rpc_is_none(self, error):
        assert ops.follower_redirect_ok(self._rpc(error=error), "LVS_1") is None


class TestUnwiredFollower:

    def _lvol(self):
        lvol = LVol()
        lvol.uuid, lvol.lvs_name, lvol.nqn, lvol.ns_id = "v1", "LVS_1", "nqn", 1
        return lvol

    def test_only_non_optimized_paths_are_checked_once(self):
        rpc = create_autospec(RPCClient, instance=True)
        rpc.get_lvstore.return_value = {"lvs leadership": False, "connect_state": False,
                                        "lvs_redirect": False}
        node, memo = _node("s"), {}
        assert not ops._unwired_follower(rpc, self._lvol(), node, "optimized", memo)
        assert not ops._unwired_follower(rpc, self._lvol(), node, "inaccessible", memo)
        rpc.get_lvstore.assert_not_called()
        assert ops._unwired_follower(rpc, self._lvol(), node, "non_optimized", memo)
        assert ops._unwired_follower(rpc, self._lvol(), node, "non_optimized", memo)
        assert rpc.get_lvstore.call_count == 1

    def test_unknown_changes_nothing(self):
        rpc = create_autospec(RPCClient, instance=True)
        rpc.get_lvstore.side_effect = RPCException("x")
        assert not ops._unwired_follower(rpc, self._lvol(), _node("s"), "non_optimized", {})


def _nic(ip, trtype="TCP"):
    nic = IFace()
    nic.ip4_address = ip
    nic.trtype = trtype
    return nic


class TestListenerProbe:

    def _node(self):
        node = _node("p")
        node.data_nics = [_nic("10.0.0.1"), _nic("10.0.0.2")]
        return node

    def test_only_listeners_that_exist(self):
        rpc = MagicMock()
        rpc.subsystem_get.return_value = {"listen_addresses": [
            {"trtype": "tcp", "traddr": "10.0.0.2", "trsvcid": "4420"}]}
        lvol = _lvol(fabric="tcp", nqn="nqn:1")
        assert ops.live_listener_nics(rpc, lvol, self._node(), 4420) == [("TCP", "10.0.0.2")]

    def test_other_port_does_not_count(self):
        rpc = MagicMock()
        rpc.subsystem_get.return_value = {"listen_addresses": [
            {"trtype": "TCP", "traddr": "10.0.0.2", "trsvcid": "4421"}]}
        assert ops.live_listener_nics(rpc, _lvol(fabric="tcp", nqn="nqn:1"), self._node(), 4420) == []

    def test_no_subsystem_means_no_listener(self):
        rpc = MagicMock()
        rpc.subsystem_get.return_value = None
        assert ops.live_listener_nics(rpc, _lvol(fabric="tcp", nqn="nqn:1"), self._node(), 4420) == []

    def test_failed_probe_is_never_read_as_absent(self):
        rpc = MagicMock()
        rpc.subsystem_get.side_effect = RuntimeError("timeout")
        with pytest.raises(RuntimeError):
            ops.live_listener_nics(rpc, _lvol(fabric="tcp", nqn="nqn:1"), self._node(), 4420)


class TestAnaDrift:
    """lvol_ana_drift: what the lvol monitor compares on a path of a node
    that carries a site."""

    def _node(self, node_id="s", site=FIRST_SITE):
        node = _node(node_id, site)
        node.lvol_subsys_port = 4402
        return node

    def _rpc(self, state, port="4402", group=1):
        rpc = MagicMock()
        rpc.listeners_list.return_value = [{
            "address": {"trtype": "TCP", "traddr": "10.0.0.1", "trsvcid": port},
            "ana_states": [{"ana_group": group, "ana_state": state}]}]
        return rpc

    def _drift(self, rpc, node=None, **fields):
        return ops.lvol_ana_drift(rpc, _lvol(nqn="nqn:1", ns_id=1, **fields),
                                  node or self._node(), ctx=_ctx())

    @pytest.mark.parametrize("state", ["optimized", "non_optimized"])
    def test_owner_site_accepts_either_accessible_state(self, state):
        assert self._drift(self._rpc(state)) is None

    def test_owner_site_left_inaccessible_is_drift(self):
        assert "inaccessible" in self._drift(self._rpc("inaccessible"))

    def test_other_site_reported_open_is_drift(self):
        assert "wants it inaccessible" in self._drift(self._rpc("optimized"),
                                                      node=self._node("x", SECOND_SITE))

    def test_other_site_inaccessible_is_right(self):
        assert self._drift(self._rpc("inaccessible"), node=self._node("x", SECOND_SITE)) is None

    @pytest.mark.parametrize("rpc_kwargs", [{"port": "4499"}, {"group": 7}])
    def test_other_listeners_and_groups_are_not_judged(self, rpc_kwargs):
        assert self._drift(self._rpc("inaccessible", **rpc_kwargs)) is None

    def test_no_listener_list_is_no_drift(self):
        rpc = MagicMock()
        rpc.listeners_list.return_value = None
        assert self._drift(rpc) is None

    def test_siteless_node_is_not_probed(self):
        rpc = MagicMock()
        node = MagicMock(site="")
        assert ops.lvol_ana_drift(rpc, _lvol(nqn="nqn:1", ns_id=1), node) is None
        rpc.listeners_list.assert_not_called()
