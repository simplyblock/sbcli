"""Pure node rules of the activation gate (``controllers/activation_gate``):
the parts of the node status rule of ``_activation_node_gate`` that
tests/unit/test_activation_gate.py does not cover."""
import pytest

from simplyblock_core.controllers import activation_gate as gate
from simplyblock_core.models.storage_node import StorageNode

TRANSITION = (StorageNode.STATUS_IN_SHUTDOWN, StorageNode.STATUS_IN_CREATION, StorageNode.STATUS_RESTARTING)


def _node(uuid, status=StorageNode.STATUS_ONLINE, *, auto_restart_disabled=False):
    node = StorageNode()
    node.uuid = uuid
    node.status = status
    node.auto_restart_disabled = auto_restart_disabled
    return node


def _stopped(uuid):
    return _node(uuid, StorageNode.STATUS_OFFLINE, auto_restart_disabled=True)


class TestActivationNodeStatusProblem:

    @pytest.mark.parametrize("status", [*TRANSITION, StorageNode.STATUS_UNREACHABLE])
    @pytest.mark.parametrize("deliberate", [False, True])
    def test_transitioning_node_refuses(self, status, deliberate):
        nodes = [_node("n0"), _node("n1", status, auto_restart_disabled=deliberate)]
        problem = gate.activation_node_status_problem(nodes, 1)
        assert "n1" in problem and "transitioning" in problem

    @pytest.mark.parametrize("status", [StorageNode.STATUS_OFFLINE, StorageNode.STATUS_DOWN,
                                        StorageNode.STATUS_SCHEDULABLE])
    def test_node_down_not_deliberately_refuses(self, status):
        problem = gate.activation_node_status_problem([_node("n0"), _node("n1", status)], 1)
        assert "n1" in problem and "not deliberately" in problem

    @pytest.mark.parametrize("ftt", [pytest.param(1, id="ftt1-2-stopped"), pytest.param(2, id="ftt2-3-stopped")])
    def test_stopped_nodes_beyond_ftt_refuse(self, ftt):
        nodes = [_node("n0"), *(_stopped(f"n{i}") for i in range(1, ftt + 2))]
        problem = gate.activation_node_status_problem(nodes, ftt)
        assert "fault tolerance" in problem

    @pytest.mark.parametrize("ftt", [0, None, "1"])
    def test_unusable_ftt_counts_as_one(self, ftt):
        assert gate.activation_node_status_problem([_node("n0"), _stopped("n1")], ftt) == ""
        assert "fault tolerance" in gate.activation_node_status_problem(
            [_node("n0"), _stopped("n1"), _stopped("n2")], ftt)
