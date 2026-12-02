"""The NVMe controller name a node attaches for another node's JM: a JM on
another site gets the cross-site prefix, one on the same site (or on a
cluster without sites) the plain one."""
from simplyblock_core import storage_node_ops as ops


def test_remote_jm_names_by_site():
    assert ops.remote_jm_controller_name("a", "a", "jm_x") == "remote_jm_x"
    assert ops.remote_jm_controller_name("a", "b", "jm_x") == "remote_xs_jm_x"
    assert ops.remote_jm_controller_name("", "", "jm_x") == "remote_jm_x"
