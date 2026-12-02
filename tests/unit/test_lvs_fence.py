"""The port fence of an LVS leadership hand-off (_LvsFence): the warning
before a peer that no longer leads is unblocked, the release of every blocked
peer on an abort, and the unblock itself. The RPC bounds of the fenced calls
are in tests/unit/test_fence_rpc_bounds.py.
"""
import logging
import time
from unittest.mock import MagicMock, create_autospec

import pytest

from simplyblock_core import storage_node_ops as ops
from simplyblock_core.models.cluster import Cluster
from simplyblock_core.models.storage_node import StorageNode
from simplyblock_core.rpc_client import RPCClient, RPCConnectionError


def _owner(**fields):
    node = StorageNode()
    node.uuid = "p"
    node.secondary_node_id = "s"
    node.tertiary_node_id = "t"
    for key, value in fields.items():
        setattr(node, key, value)
    return node


def _lvs_owner():
    return _owner(cluster_id="cl", lvstore="LVS_1", jm_vuid=1, lvol_subsys_port=4402,
                  lvstore_ports={"LVS_1": {"lvol_subsys_port": 4402, "hublvol_port": 4403}})


class _Recorder:
    """An RPC client that records ``(client kwargs, method)`` per call and
    answers every call with ``answers.get(method, True)``."""

    def __init__(self, kwargs, calls, answers):
        self._kwargs, self._calls, self._answers = kwargs, calls, answers

    def __getattr__(self, method):
        def _call(*args, **kwargs):
            self._calls.append((self._kwargs, method))
            answer = self._answers.get(method, True)
            if isinstance(answer, Exception):
                raise answer
            return answer
        return _call


def _taker(calls, answers=None, *, jm_vuid=7):
    """The taker of a hand-off (``fence.rpc_node``); its RPC clients record."""
    node = _owner(uuid="p", cluster_id="cl", jm_vuid=jm_vuid)
    node.rpc_client = MagicMock(side_effect=lambda **kw: _Recorder(kw, calls, answers or {}))
    return node


class TestFenceUnblockWarning:
    """_LvsFence.warn_if_unblocking_a_non_leader reads get_lvstore: only a
    peer whose lvstore answers "not leading" is warned about."""

    @staticmethod
    def _fence():
        lvs_node = MagicMock()
        lvs_node.lvstore = "LVS_1"
        lvs_node.get_lvol_subsys_port.return_value = 4402
        return ops._LvsFence(lvs_node, MagicMock(), None)

    @staticmethod
    def _peer(answer=None, error=None):
        rpc = create_autospec(RPCClient, instance=True)
        if error is not None:
            rpc.get_lvstore.side_effect = error
        else:
            rpc.get_lvstore.return_value = answer
        peer = MagicMock()
        peer.get_id.return_value = "peer-1234"
        peer.rpc_client.return_value = rpc
        return peer, rpc

    @pytest.mark.parametrize("answer, warned", [
        pytest.param({"name": "LVS_1", "lvs leadership": False}, True, id="not-leading"),
        pytest.param({"name": "LVS_1", "lvs leadership": True}, False, id="leading"),
        pytest.param(None, False, id="no-lvstore"),
        pytest.param(RPCConnectionError("down"), False, id="failed-probe"),
    ])
    def test_answer_decides(self, caplog, answer, warned):
        if isinstance(answer, Exception):
            peer, rpc = self._peer(error=answer)
        else:
            peer, rpc = self._peer(answer)
        with caplog.at_level(logging.ERROR):
            self._fence().warn_if_unblocking_a_non_leader(peer)
        rpc.get_lvstore.assert_called_once_with("LVS_1")
        assert ("NO LONGER leader" in caplog.text) is warned


class TestFenceRelease:

    @pytest.fixture(autouse=True)
    def _regular_cluster(self, monkeypatch):
        cluster = Cluster()
        cluster.uuid = "cl"
        ops._remember_cluster_arbitration(cluster)
        self.events = MagicMock(name="tcp_ports_events")
        monkeypatch.setattr(ops, "tcp_ports_events", self.events)
        self.clear_budget = MagicMock(name="clear_budget")
        monkeypatch.setattr(ops.rpc_budget, "clear_budget", self.clear_budget)

    @staticmethod
    def _peer(name, log):
        peer = _owner(uuid=name, cluster_id="cl")
        rpc = create_autospec(RPCClient, instance=True, name=f"rpc-{name}")
        rpc.get_lvstore.return_value = {"name": "LVS_1", "lvs leadership": True}
        rpc.nvmf_port_unblock.side_effect = lambda port: log.append(("unblock", name, port))
        peer.rpc_client = MagicMock(return_value=rpc)
        return peer, rpc

    def test_abort_releases_every_peer_before_its_own_step(self):
        log: list = []
        peers = [self._peer(name, log)[0] for name in ("s", "t", "u")]
        fence = ops._LvsFence(_lvs_owner(), _taker([]), None,
                              on_abort=lambda: log.append(("on_abort",)))
        fence.blocked_peers.extend(peers)
        for peer in peers:
            fence.block_started[peer.get_id()] = time.monotonic()
        with pytest.raises(ops.LeadershipTransferError, match="Abort restart: lost"):
            fence.abort("lost")
        assert log == [("unblock", "s", 4402), ("unblock", "t", 4402), ("unblock", "u", 4402),
                       ("on_abort",)]
        assert fence.blocked_peers == []

    def test_regular_cluster_unblocks_without_ha_state(self):
        log: list = []
        (s, s_rpc), (t, t_rpc) = self._peer("s", log), self._peer("t", log)
        fence = ops._LvsFence(_lvs_owner(), _taker([]), None)
        fence.blocked_peers.extend([s, t])
        fence.unblock_peer_port(s)
        assert log == [("unblock", "s", 4402)]
        assert fence.blocked_peers == [t]
        assert not fence.defer_gate_event.is_set()
        self.clear_budget.assert_not_called()
        fence.unblock_peer_port(t)
        assert log == [("unblock", "s", 4402), ("unblock", "t", 4402)]
        assert fence.blocked_peers == []
        assert fence.defer_gate_event.is_set()
        self.clear_budget.assert_called_once_with()
        s_rpc.jc_ha_status.assert_not_called()
        t_rpc.jc_ha_status.assert_not_called()

    def test_port_guard_keeps_blocked_is_dropped_unopened(self, monkeypatch):
        log: list = []
        asked: list = []

        def _guard(peer, jm_vuid, db_controller, rebuild_too=True):
            asked.append((peer.get_id(), jm_vuid, rebuild_too))
            return "LVS 7 is fenced on the peer"
        monkeypatch.setattr(ops, "_two_node_peer_port_must_stay_blocked", _guard)
        s, _ = self._peer("s", log)
        fence = ops._LvsFence(_lvs_owner(), _taker([], jm_vuid=7), None)
        fence.blocked_peers.append(s)
        fence.unblock_peer_port(s)
        assert log == []
        assert fence.blocked_peers == []
        # the restarting (taker) node's journal vuid, as main passes it
        assert asked == [("s", 7, False)]
