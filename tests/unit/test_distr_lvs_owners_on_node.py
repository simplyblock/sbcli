"""Which LVS instances (and so which distribs) a node hosts: the node's own
LVS, then the owners it holds as secondary / tertiary - pure logic over node
records.
"""
import logging

from simplyblock_core import distr_controller
from simplyblock_core.models.storage_node import StorageNode


def _node(node_id, distribs=(), secondary_of="", tertiary_of="", status=StorageNode.STATUS_ONLINE):
    node = StorageNode()
    node.uuid = node_id
    node.status = status
    node.lvstore_stack = [{"type": "bdev_distr", "name": d, "params": {}} for d in distribs]
    if distribs:
        node.lvstore_stack.append({"type": "bdev_lvstore", "name": f"LVS_{node_id}", "params": {}})
    node.lvstore_stack_secondary = secondary_of
    node.lvstore_stack_tertiary = tertiary_of
    return node


def test_owners_are_the_node_itself_then_the_owners_it_hosts():
    a1 = _node("a1", distribs=["d_a1"])
    b1 = _node("b1", distribs=["d_b1"])
    a2 = _node("a2", distribs=["d_a2"], secondary_of="a1")
    x = _node("x", tertiary_of="b1")
    nodes = [a1, b1, a2, x]
    assert [n.get_id() for n in distr_controller.lvs_owners_on_node(a2, nodes)] == ["a2", "a1"]
    assert [n.get_id() for n in distr_controller.lvs_owners_on_node(x, nodes)] == ["b1"]


def test_node_with_no_stack_owns_nothing():
    lone = _node("lone")
    assert distr_controller.lvs_owners_on_node(lone, [lone]) == []


def test_missing_and_removed_owners_are_skipped(caplog):
    gone = _node("gone", distribs=["d_gone"], status=StorageNode.STATUS_REMOVED)
    host = _node("h", secondary_of="ghost", tertiary_of="gone")
    with caplog.at_level(logging.WARNING):
        assert distr_controller.lvs_owners_on_node(host, [gone, host]) == []
    assert "ghost" in caplog.text


def test_distribs_are_the_nodes_own_then_those_of_the_owners_it_hosts():
    a1 = _node("a1", distribs=["d_a1_1", "d_a1_2"])
    b1 = _node("b1", distribs=["d_b1"])
    b2 = _node("b2", distribs=["d_b2"], secondary_of="b1")
    assert distr_controller.distribs_on_node(b2, [a1, b1, b2]) == [("d_b2", ""), ("d_b1", "")]
