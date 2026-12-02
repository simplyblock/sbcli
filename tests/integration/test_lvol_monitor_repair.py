"""The lvol monitor's non-leader self-heal (lvol_monitor.check_node), against
the real FoundationDB: an ONLINE member of a volume's LVS whose subsystem is
missing gets the volume registered back, on a plain cluster and on a
stretched one. Storage nodes are the stateful nvmf target of
stretched_layout; the database never is.
"""
import pytest

from simplyblock_core.services import lvol_monitor
from tests.integration import stretched_layout as layout

db = layout.db
spdk = layout.spdk


def _published_without(db, spdk, cluster, owner, members, missing):
    """A volume of ``owner``'s LVS on every member of ``members``, registered
    on all of them but ``missing``: the leader first, then every other path,
    as add_lvol_ha does."""
    vol = layout._volume(db, cluster, owner, layout._pool(db, cluster), ns_id=1)
    layout._register_everywhere(db, vol, owner, [n for n in members if n.get_id() != missing.get_id()])
    return db.get_lvol_by_id(vol.get_id())


@pytest.mark.parametrize("sited", [True, False], ids=["stretched", "plain"])
def test_member_without_its_subsystem_is_repaired(db, spdk, sited):
    cluster, a, b, owner = layout._layout(db, sited=sited)
    target = a[2]
    vol = _published_without(db, spdk, cluster, owner, a, target)
    assert target.get_id() in vol.nodes
    assert vol.nqn not in spdk[target.get_id()].subsystems

    lvol_monitor.check_node(db.get_cluster_by_id(cluster.get_id()), layout._fresh(db, owner), [vol],
                            subsys_check=True)

    registered = spdk[target.get_id()].subsystems[vol.nqn]
    assert [ns["nsid"] for ns in registered["namespaces"]] == [vol.ns_id]
