"""A consistency group's fail-back when the group it comes back from is on a
peer control plane (bed run 20261203-0241-ebs-splitdr, step F3: WordPress's
relocate back to site-a was refused with "group fail-over promoted no members").

Site-a's group was emptied by the relocate to site-b. The fail-back shipped the
data home as copies on site-a, tagged with site-b's group, whose record is only
in site-b's control plane, so failover_group found no peer group to clone home
from and no generation of its own group."""
from simplyblock_core.controllers import replication_policy_controller as rpc
from simplyblock_core.models.replication import ReplicationTarget
from simplyblock_core.test.test_cg_recovery_point import _DB, _group, _gsnap, _vol
from simplyblock_core.test.test_replication_policies import _install

HOME, PEER = "CL_A", "CL_B"


def _peer_target(db, cluster=HOME, toward=PEER, endpoint="https://site-b:15000"):
    t = ReplicationTarget()
    t.uuid, t.cluster_id, t.target_cluster_id = f"T_{toward}", cluster, toward
    t.target_name = f"simplyblock-repl-{toward}"
    t.peer_endpoint = endpoint
    db.written.append(t)
    return t


def _copy_home(db, uuid, peer_group, seq, created, name="wp", member="B_VOL"):
    """A copy on HOME of the peer group's member *member* at generation *seq*,
    as the peer API records it: the peer's group id, its name and members, and
    the source volume's record."""
    landing = _vol(f"LAND_{uuid}", HOME, node="NA")
    db._lvols.append(landing)
    s = _gsnap(uuid, landing, HOME, peer_group, seq, created, partner_src=f"SRC_{uuid}")
    s.source_group = {"group_name": name, "policy_id": "", "members": [member]}
    s.source_volume = _vol(member, PEER, node="NB").to_dict()
    db._snapshots.append(s)
    return s


def _setup(monkeypatch, with_target=True):
    db = _DB()
    _install(monkeypatch, db)
    home = _group("G_A", HOME)                       # emptied by the relocate, no policy
    db._groups.append(home)
    if with_target:
        _peer_target(db)
    return db, home


def _record(monkeypatch):
    clones, attached = [], []

    def clone(template, copy, source_cluster_id):
        clones.append((template.get_id(), copy.get_id(), source_cluster_id))
        return {"lvol_id": "CLONE", "connection_strings": []}

    def attach(group, toward, former_policy):
        attached.append((group.get_id(), toward))
    monkeypatch.setattr(rpc.lvol_controller, "failover_from_replicated_copy", clone)
    monkeypatch.setattr(rpc, "_attach_reverse_replication", attach)
    return clones, attached


def test_the_group_fails_back_from_the_peer_groups_copies_here(monkeypatch):
    db, home = _setup(monkeypatch)
    _copy_home(db, "C7", "G_B", 7, 1000)
    clones, attached = _record(monkeypatch)

    results = rpc.failover_group(home)

    assert clones == [("B_VOL", "C7", PEER)], \
        "clone the copy here, as the peer's volume, its relationship naming the peer"
    assert [r["status"] for r in results] == ["failed_over"]
    assert attached == [(home.get_id(), PEER)], "the home group replicates back toward the peer"


def test_the_newest_peer_group_of_the_name_is_the_one(monkeypatch):
    """An older hand-off left copies of another peer group of the same name."""
    db, home = _setup(monkeypatch)
    _copy_home(db, "OLD", "G_B_OLD", 3, 500)
    _copy_home(db, "NEW", "G_B", 7, 1000)
    clones, _ = _record(monkeypatch)

    rpc.failover_group(home)

    assert [c[1] for c in clones] == ["NEW"]


def test_copies_of_another_group_name_are_left_alone(monkeypatch):
    db, home = _setup(monkeypatch)
    _copy_home(db, "C7", "G_X", 7, 1000, name="gitea")
    clones, attached = _record(monkeypatch)

    assert rpc.failover_group(home) == []
    assert clones == [] and attached == []


def test_without_a_peer_target_nothing_is_promoted(monkeypatch):
    """A cluster no peer target names is in this control plane, where case 2
    would have found its group: the copies are not a peer's."""
    db, home = _setup(monkeypatch, with_target=False)
    _copy_home(db, "C7", "G_B", 7, 1000)
    clones, _ = _record(monkeypatch)

    assert rpc.failover_group(home) == []
    assert clones == []


def test_the_home_groups_own_copies_are_not_a_peer_group(monkeypatch):
    db, home = _setup(monkeypatch)
    _copy_home(db, "C7", home.get_id(), 7, 1000)
    clones, _ = _record(monkeypatch)

    assert rpc.failover_group(home) == []
    assert clones == []


def test_several_peers_and_no_policy_refuse_rather_than_guess(monkeypatch):
    db, home = _setup(monkeypatch)
    _peer_target(db, toward="CL_C", endpoint="https://site-c:15000")
    _copy_home(db, "C7", "G_B", 7, 1000)
    clones, _ = _record(monkeypatch)

    assert rpc.failover_group(home) == []
    assert clones == []
