"""The probes a non-leader rebuild of an LVS stands on: the members that may
lead it, each member's answer to the leadership probe, and whether a volume's
bdev is registered on the rebuilt node.
"""
from types import SimpleNamespace
from unittest.mock import MagicMock, create_autospec

from simplyblock_core import storage_node_ops as ops
from simplyblock_core.models.storage_node import StorageNode
from simplyblock_core.rpc_client import RPCClient, RPCConnectionError, RPCRemoteError


def _owner(**fields):
    node = StorageNode()
    node.uuid = "p"
    node.secondary_node_id = "s"
    node.tertiary_node_id = "t"
    for key, value in fields.items():
        setattr(node, key, value)
    return node


class TestRebuildCandidates:

    def test_members_without_the_rebuilding_node(self):
        assert ops.non_leader_rebuild_candidates(_owner(), "s") == ["p", "t"]


class TestLvsLeadershipVerdict:
    """_lvs_leadership_verdict reads each member's get_lvstore: a dict that
    reports the leadership leads, no lvstore or a failed probe is silent."""

    @staticmethod
    def _member(node_id, answer=None, error=None):
        rpc = create_autospec(RPCClient, instance=True)
        if error is not None:
            rpc.get_lvstore.side_effect = error
        else:
            rpc.get_lvstore.return_value = answer
        node = StorageNode()
        node.uuid = node_id
        node.rpc_client = MagicMock(return_value=rpc)
        return node, rpc

    def test_each_answer_is_classified(self):
        members, rpcs = {}, {}
        for node_id, kwargs in (
                ("leads", {"answer": {"name": "LVS_1", "lvs leadership": True}}),
                ("follows", {"answer": {"name": "LVS_1", "lvs leadership": False}}),
                ("no_lvs", {"answer": None}),
                ("remote_err", {"error": RPCRemoteError(message="busy", code=-16)}),
                ("down", {"error": RPCConnectionError("down")})):
            members[node_id], rpcs[node_id] = self._member(node_id, **kwargs)
        verdict = ops._lvs_leadership_verdict("LVS_1", members)
        assert verdict.leading == ["leads"]
        assert verdict.silent == ["no_lvs", "remote_err", "down"]
        assert verdict.skipped == set()
        for rpc in rpcs.values():
            rpc.get_lvstore.assert_called_once_with("LVS_1")


class TestLvolBdevRegistered:
    """By uuid, else by <lvs>/<bdev>; a probe that raises counts as absent."""

    @staticmethod
    def _lvol():
        return SimpleNamespace(lvol_uuid="u-1", lvs_name="LVS_1", lvol_bdev="LVOL_1")

    def test_uuid_hit(self):
        rpc = create_autospec(RPCClient, instance=True)
        rpc.bdev_get.return_value = {"name": "u-1"}
        assert ops._lvol_bdev_registered(rpc, self._lvol()) is True
        rpc.bdev_get.assert_called_once_with("u-1")

    def test_absent_by_uuid_then_found_by_alias(self):
        rpc = create_autospec(RPCClient, instance=True)
        rpc.bdev_get.side_effect = [None, {"name": "LVS_1/LVOL_1"}]
        assert ops._lvol_bdev_registered(rpc, self._lvol()) is True
        assert [c.args[0] for c in rpc.bdev_get.call_args_list] == ["u-1", "LVS_1/LVOL_1"]

    def test_both_probes_raising_is_absent(self):
        rpc = create_autospec(RPCClient, instance=True)
        rpc.bdev_get.side_effect = [RPCRemoteError(message="busy", code=-16), RPCConnectionError("down")]
        assert ops._lvol_bdev_registered(rpc, self._lvol()) is False
