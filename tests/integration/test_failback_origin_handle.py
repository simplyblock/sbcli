"""After a relocate a -> b -> a across split control planes, the handle a
PersistentVolume keeps (site A's first volume) resolves to the clone home.

Bed run 20261203-0603-ebs-splitdr (split control planes, failure suite F3):
WordPress was relocated to site B and back. Site A's control plane knew only
that the clone came from site B's volume; the relationship naming site A's
first volume, the one the PersistentVolume's handle keeps, was in site B's
records. The CSI driver's chain walk asked site A about that handle and got
"not found", so the VM's disk was never mapped and Ramen's restore hook failed.

The copy now carries the lineage origin, and the fail-back records origin ->
clone on site A. Real FDB: the clone, its group and both relationships are
seeded and read back through the controllers.
"""
import uuid
from datetime import datetime

import pytest

from simplyblock_core.controllers import lvol_controller
from simplyblock_core.controllers import replication_policy_controller as rpc
from simplyblock_core.db_controller import DBController
from simplyblock_core.models.lvol_model import LVol, LVolReplication
from simplyblock_core.models.replication import ConsistencyGroup
from simplyblock_core.models.snapshot import SnapShot
from tests.integration import test_deferred_peer_placement as deferred

PEER_CLUSTER = deferred.PEER_CLUSTER

db = deferred.db


@pytest.fixture()
def home(db):
    """Site A after the clone home was made, before any relationship: the
    clone, in site A's group, on site A's node; site B's volume (the copy's
    template) and site A's first volume (deleted, the origin) as records only."""
    cluster, node, _policy, (clone,) = deferred._site_a(db)
    group = ConsistencyGroup()
    group.uuid = str(uuid.uuid4())
    group.cluster_id = cluster.get_id()
    group.group_name = "wordpress"
    group.members = {clone.get_id(): {"joined_seq": 1, "removed_seq": 0}}
    group.write_to_db(db.kv_store)
    clone = db.get_lvol_by_id(clone.get_id())
    clone.group_id = group.get_id()
    clone.write_to_db(db.kv_store)

    template = LVol()
    template.uuid = str(uuid.uuid4())
    template.node_id = "site-b-node-1"
    template.pool_uuid = "site-b-pool"
    origin = {"lvol_id": str(uuid.uuid4()), "cluster_id": cluster.get_id(),
              "pool_id": clone.pool_uuid, "node_id": node.get_id(),
              "lvol_name": clone.lvol_name, "group_id": group.get_id()}
    return cluster, group, clone, template, origin


def _copy(origin):
    copy = SnapShot()
    copy.uuid = str(uuid.uuid4())
    copy.source_origin = dict(origin) if origin else {}
    return copy


def _fail_back(db, cluster, clone, template, origin):
    """What failover_from_replicated_copy records: the origin's hand-off, then
    the clone's own relationship from the peer's volume."""
    lvol_controller._record_origin_hand_off(
        DBController(), _copy(origin), template, clone, cluster.get_id())
    rep = LVolReplication()
    rep.uuid = str(uuid.uuid4())
    rep.create_dt = str(datetime.now())
    rep.source_lvol = template
    rep.target_lvol = clone
    rep.source_cluster_id = PEER_CLUSTER
    rep.target_cluster_id = cluster.get_id()
    rep.state = LVolReplication.STATE_FAILED_OVER
    rep.write_to_db(db.kv_store)


def _origin_notes(db, origin_id):
    return [r for r in db.get_lvol_replication_objects()
            if r.source_lvol and r.source_lvol.get_id() == origin_id]


def test_the_handle_of_the_first_volume_resolves_to_the_clone(db, home):
    """What the CSI driver's chain walk asks site A about the PV's handle: one
    hop, to the clone on this cluster."""
    cluster, _group, clone, template, origin = home
    _fail_back(db, cluster, clone, template, origin)

    rel = rpc.get_relationship(origin["lvol_id"])

    assert rel["is_source"] and rel["target_lvol_id"] == clone.get_id()
    assert rel["target_cluster_id"] == cluster.get_id()
    assert rel["active_lvol_id"] == clone.get_id()


def test_the_group_maps_the_pvs_handle_to_the_clone(db, home):
    cluster, group, clone, template, origin = home
    _fail_back(db, cluster, clone, template, origin)

    res = rpc.resolve_group(db.get_consistency_group_by_id(group.get_id()))

    expected = {"origin_handle": f"{cluster.get_id()}:{clone.pool_uuid}:{origin['lvol_id']}",
                "active_handle": f"{cluster.get_id()}:{clone.pool_uuid}:{clone.get_id()}"}
    assert expected in res["members"]


def test_the_clones_next_fail_back_still_goes_to_the_peer(db, home):
    """The clone's newest relationship stays the one from the peer's volume,
    which replication_failback and the demote read."""
    cluster, _group, clone, template, origin = home
    _fail_back(db, cluster, clone, template, origin)

    rep = lvol_controller._replication_for_lvol(DBController(), clone.get_id())

    assert rep.source_lvol.get_id() == template.get_id()
    assert rep.source_cluster_id == PEER_CLUSTER


def test_the_hand_off_is_recorded_once(db, home):
    cluster, _group, clone, template, origin = home
    for _ in range(2):
        lvol_controller._record_origin_hand_off(
            DBController(), _copy(origin), template, clone, cluster.get_id())

    assert len(_origin_notes(db, origin["lvol_id"])) == 1


def test_no_hand_off_when_the_origin_is_on_another_cluster(db, home):
    """A clone on a third cluster: this one is not the cluster the handle names."""
    cluster, _group, clone, template, origin = home
    lvol_controller._record_origin_hand_off(
        DBController(), _copy(dict(origin, cluster_id="site-c")), template, clone,
        cluster.get_id())

    assert _origin_notes(db, origin["lvol_id"]) == []


def test_no_hand_off_without_an_origin_or_when_the_template_is_the_origin(db, home):
    cluster, _group, clone, template, origin = home
    lvol_controller._record_origin_hand_off(
        DBController(), _copy(None), template, clone, cluster.get_id())
    lvol_controller._record_origin_hand_off(
        DBController(), _copy(dict(origin, lvol_id=template.get_id())), template, clone,
        cluster.get_id())

    assert db.get_lvol_replication_objects() == []
