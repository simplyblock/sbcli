"""The owner-node choice of a volume create on a cluster whose nodes carry a
site, against the real FoundationDB: without a site asked for, every online
node of every site is a candidate (lvol_controller._get_next_3_nodes).
Nothing reaches a storage node.
"""
from simplyblock_core.controllers import lvol_controller
from tests.integration import stretched_layout as layout

db = layout.db


def test_without_a_site_every_online_node_is_a_candidate(db):
    cluster, a, b, owner = layout._layout(db)
    seen = set()
    for _ in range(10):
        seen |= {n.site for n in lvol_controller._get_next_3_nodes(cluster.get_id())}
    assert seen == {layout.FIRST_SITE, layout.SECOND_SITE}
