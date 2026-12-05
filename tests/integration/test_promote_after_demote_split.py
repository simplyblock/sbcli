"""A promote on site A after site A's group was demoted, with site B on a peer
control plane, takes the newer copies site B shipped home, and does not take
the "already failed home" shortcut.

Bed run 20261205-0149-ebs-splitdr (split control planes, failure suite):
F3 relocated WordPress to site A, which cloned it home from site B's copies
and recorded the clone as failed home. F4 relocated it to site B and demoted
site A's clone. Site B's promote could not delete that clone, as a promote on
one control plane does for its peer, because it is in site A's records. F5
relocated it back to site A. The promote found the demoted clone, read its
"failed home" record as a Ramen re-drive of F3's promote, and reported
success. No clone was made from site B's newer data, the namespace stayed
withdrawn, and the VM's disk never came up.

Real FDB: site A's cluster, policy toward site B, group, member and
relationship are seeded and read back. The node-side delete, the source health
check and the clone from the local copies are mocked.
"""
import uuid
from datetime import datetime

import pytest

from simplyblock_core.controllers import lvol_controller
from simplyblock_core.controllers import replication_policy_controller as rpc
from simplyblock_core.models.lvol_model import LVol, LVolReplication
from simplyblock_core.models.replication import ConsistencyGroup
from tests.integration import test_deferred_peer_placement as deferred

PEER_CLUSTER = deferred.PEER_CLUSTER

db = deferred.db


@pytest.fixture()
def site_a(db, monkeypatch):
    """Site A after F4: the clone F3 made home, in site A's group, failed home
    from site B's volume and then demoted."""
    cluster, _node, policy, (clone,) = deferred._site_a(db)
    group = ConsistencyGroup()
    group.uuid = str(uuid.uuid4())
    group.cluster_id = cluster.get_id()
    group.group_name = "wordpress"
    group.policy_id = policy.get_id()
    group.members = {clone.get_id(): {"joined_seq": 1, "removed_seq": 0}}
    group.write_to_db(db.kv_store)
    clone = deferred._with(db, clone, group_id=group.get_id(),
                           replication_policy_id=policy.get_id(),
                           replication_demote_state=LVol.REPLICATION_DEMOTE_DONE)

    peer_volume = LVol()
    peer_volume.uuid = str(uuid.uuid4())
    rep = LVolReplication()
    rep.uuid = str(uuid.uuid4())
    rep.create_dt = str(datetime.now())
    rep.source_lvol = peer_volume
    rep.target_lvol = clone
    rep.source_cluster_id = PEER_CLUSTER
    rep.target_cluster_id = cluster.get_id()
    rep.state = LVolReplication.STATE_FAILED_OVER
    rep.write_to_db(db.kv_store)

    monkeypatch.setattr(lvol_controller, "replication_source_online", lambda lvol: True)
    return group, clone


class _Promote:
    """Records what the promote deletes and clones."""

    def __init__(self, monkeypatch, copies_here=True):
        self.deleted = []
        self.failed_back = []
        monkeypatch.setattr(lvol_controller, "delete_lvol",
                            lambda lvol, **kw: self.deleted.append(lvol.get_id()))
        monkeypatch.setattr(rpc, "_peer_generation_here", lambda group: copies_here,
                            raising=False)

        def failback(group, policy, former_policy):
            self.failed_back.append((group.get_id(), self.deleted[:]))
            return [{"lvol_id": "peer-volume", "status": "failed_over",
                     "target_lvol_id": "new-clone"}]
        monkeypatch.setattr(rpc, "_failback_group_from_local_copies", failback)


def test_a_demoted_group_fails_back_from_the_peers_copies(db, site_a, monkeypatch):
    group, clone = site_a
    promote = _Promote(monkeypatch)

    results = rpc.failover_group(db.get_consistency_group_by_id(group.get_id()))

    assert results == [{"lvol_id": "peer-volume", "status": "failed_over",
                        "target_lvol_id": "new-clone"}]
    assert promote.failed_back == [(group.get_id(), [clone.get_id()])], \
        "the demoted clone goes before the clone home takes its name and NQN"


def test_a_demoted_group_with_no_copy_here_keeps_its_volumes(db, site_a, monkeypatch):
    """The peer's demote cut has not landed: nothing is deleted and the promote
    fails, so Ramen asks again."""
    group, clone = site_a
    promote = _Promote(monkeypatch, copies_here=False)

    results = rpc.failover_group(db.get_consistency_group_by_id(group.get_id()))

    assert promote.deleted == [] and promote.failed_back == []
    assert [r["status"] for r in results] == ["failed"]
    assert results[0]["lvol_id"] == clone.get_id()


def test_a_redriven_promote_after_a_fail_back_is_still_a_no_op(db, site_a, monkeypatch):
    """Not demoted: the members are the clones the fail-back made, serving
    here, and a re-driven promote leaves them be."""
    group, clone = site_a
    deferred._with(db, clone, replication_demote_state="")
    promote = _Promote(monkeypatch)

    results = rpc.failover_group(db.get_consistency_group_by_id(group.get_id()))

    assert promote.deleted == [] and promote.failed_back == []
    assert [(r["lvol_id"], r["status"]) for r in results] == [(clone.get_id(), "already_primary")]
