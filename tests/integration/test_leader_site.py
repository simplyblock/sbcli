"""The leader site of a cluster with a stretched control plane, against the
real FoundationDB: the create records ``Cluster.leader_site`` (the creating
control plane's site unless another one is named), the read returns it, and
the operator's move sets it - only to a site the cluster has, idempotently,
and through a compare-and-set on the record the write lands on. A cluster
without a stretched control plane has no leader site.

The HTTP contract is pinned by tests/unit/web/api/v2/test_cluster_leader_site.py;
the routes here run end to end on the real database.
"""
from unittest.mock import patch

import pytest
from fastapi import FastAPI
from fastapi.testclient import TestClient

import simplyblock_web.api.v2 as v2
import simplyblock_web.api.v2._auth as auth_module
from simplyblock_core.controllers import sync_replication_controller as src
from simplyblock_core.exceptions import (
    SyncReplicationSiteError,
    SyncReplicationUnsupportedError,
)
from simplyblock_core.models.cluster import Cluster
from simplyblock_core.models.storage_node import StorageNode
from tests.integration import stretched_layout as layout
from tests.integration import test_node_site as node_site

FIRST_SITE, SECOND_SITE = layout.FIRST_SITE, layout.SECOND_SITE
SIZING = {"max_subsys": 40, "spdk_vcpu_count": 4}
#: The create parameters of a stretched control plane over 1+1 with failure domains.
STRETCHED = {"stretched_control_plane": True, "enable_failure_domain": True, "site": FIRST_SITE}

db = layout.db
_add_cluster = node_site._add_cluster


@pytest.fixture()
def client():
    app = FastAPI()
    app.include_router(v2.api, prefix='/api/v2')
    app.dependency_overrides[auth_module.verify_api_token] = lambda: None
    return TestClient(app, raise_server_exceptions=False)


def _stretched(db, *, leader="", stretched=True):
    cluster = node_site._seed_cluster(db, stretched=stretched)
    node_site._seed_two_sites(db, cluster, per_site=1)
    cluster.leader_site = leader
    cluster.write_to_db(db.kv_store)
    return cluster


def _stored(db, cluster) -> Cluster:
    return db.get_cluster_by_id(cluster.get_id())


def _not_first_cluster(db):
    """add_cluster reads the DeployConfig when a cluster already exists."""
    node_site._seed_deploy_config(db)
    node_site._seed_cluster(db)


# ---------------------------------------------------------------------------
# create
# ---------------------------------------------------------------------------

class TestCreate:

    def test_create_records_the_leader_site(self, db):
        # Named apart from the creating site: the explicit value is the one kept.
        _not_first_cluster(db)
        cluster_id = _add_cluster("stretched", leader_site=SECOND_SITE, **STRETCHED)
        assert db.get_cluster_by_id(cluster_id).leader_site == SECOND_SITE

    def test_stretched_create_without_a_leader_site_is_led_by_the_creating_site(self, db):
        _not_first_cluster(db)
        cluster_id = _add_cluster("stretched", **STRETCHED)
        assert db.get_cluster_by_id(cluster_id).leader_site == FIRST_SITE

    def test_create_without_a_leader_site_leaves_it_unset(self, db):
        _not_first_cluster(db)
        cluster_id = _add_cluster("plain")
        assert db.get_cluster_by_id(cluster_id).leader_site == ""

    def test_a_leader_site_without_a_stretched_control_plane_is_refused_and_creates_nothing(self, db):
        _not_first_cluster(db)
        before = {c.get_id() for c in db.get_clusters()}
        with pytest.raises(SyncReplicationSiteError, match="stretched_control_plane"):
            _add_cluster("plain", leader_site=FIRST_SITE)
        assert {c.get_id() for c in db.get_clusters()} == before

    def test_route_creates_and_reads_back_the_leader_site(self, db, client):
        _not_first_cluster(db)
        response = client.post('/api/v2/clusters/', json={
            "name": "stretched", "leader_site": SECOND_SITE, **STRETCHED, **SIZING})
        assert response.status_code == 201, response.text
        assert response.json()["leader_site"] == SECOND_SITE

        detail = client.get(f'/api/v2/clusters/{response.json()["id"]}/')
        assert detail.status_code == 200
        assert detail.json()["leader_site"] == SECOND_SITE

    def test_route_refuses_a_leader_site_without_a_stretched_control_plane(self, db, client):
        _not_first_cluster(db)
        before = {c.get_id() for c in db.get_clusters()}
        response = client.post('/api/v2/clusters/', json={"name": "plain", "leader_site": FIRST_SITE, **SIZING})
        assert response.status_code == 400
        assert "stretched_control_plane" in response.json()["detail"]["message"]
        assert {c.get_id() for c in db.get_clusters()} == before


# ---------------------------------------------------------------------------
# move (the operator's role swap)
# ---------------------------------------------------------------------------

class TestSetLeaderSite:

    def test_moves_the_leader_site(self, db):
        cluster = _stretched(db, leader=FIRST_SITE)
        src.check_leader_site(cluster, SECOND_SITE)
        src.set_leader_site(cluster.get_id(), SECOND_SITE)
        assert _stored(db, cluster).leader_site == SECOND_SITE

    def test_sets_an_unset_leader_site(self, db):
        cluster = _stretched(db)
        src.set_leader_site(cluster.get_id(), FIRST_SITE)
        assert _stored(db, cluster).leader_site == FIRST_SITE

    def test_is_idempotent(self, db):
        cluster = _stretched(db, leader=FIRST_SITE)
        events_before = len(db.get_events(cluster.get_id()))
        src.check_leader_site(cluster, FIRST_SITE)
        src.set_leader_site(cluster.get_id(), FIRST_SITE)
        assert _stored(db, cluster).leader_site == FIRST_SITE
        assert len(db.get_events(cluster.get_id())) == events_before

    def test_a_move_is_logged_as_a_cluster_event(self, db):
        cluster = _stretched(db, leader=FIRST_SITE)
        src.set_leader_site(cluster.get_id(), SECOND_SITE)
        messages = [e.message for e in db.get_events(cluster.get_id())]
        assert any(FIRST_SITE in m and SECOND_SITE in m and "leader site" in m for m in messages)

    def test_refused_on_a_cluster_without_a_stretched_control_plane(self, db):
        cluster = node_site._seed_cluster(db)
        with pytest.raises(SyncReplicationUnsupportedError, match="has no leader site"):
            src.check_leader_site(cluster, FIRST_SITE)
        with pytest.raises(SyncReplicationUnsupportedError):
            src.set_leader_site(cluster.get_id(), FIRST_SITE)
        assert _stored(db, cluster).leader_site == ""

    def test_refuses_an_empty_site(self, db):
        cluster = _stretched(db, leader=FIRST_SITE)
        with pytest.raises(SyncReplicationSiteError, match="empty"):
            src.check_leader_site(cluster, "")

    def test_refuses_a_site_the_cluster_does_not_have(self, db):
        cluster = _stretched(db, leader=FIRST_SITE)
        with pytest.raises(SyncReplicationSiteError, match="site-x"):
            src.check_leader_site(cluster, "site-x")
        with pytest.raises(SyncReplicationSiteError):
            src.set_leader_site(cluster.get_id(), "site-x")
        assert _stored(db, cluster).leader_site == FIRST_SITE

    def test_a_site_with_only_removed_nodes_is_not_a_site_of_the_cluster(self, db):
        # No management node carries site-c either: on a stretched control
        # plane a management node's site would qualify it.
        cluster = _stretched(db, leader=FIRST_SITE)
        node_site._seed_node(db, cluster, "site-c", status=StorageNode.STATUS_REMOVED)
        assert all(m.site != "site-c" for m in db.get_mgmt_nodes(cluster.get_id()))
        with pytest.raises(SyncReplicationSiteError, match="site-c"):
            src.check_leader_site(cluster, "site-c")

    def test_the_write_keeps_fields_written_since_the_caller_read(self, db):
        """No stale full-object write: a field another writer changes after
        the setter read the cluster (here: right after its check passed)
        survives the move."""
        cluster = _stretched(db, leader=FIRST_SITE)
        real_check = src.check_leader_site

        def _check_then_rename(checked, site):
            real_check(checked, site)
            meanwhile = _stored(db, checked)
            meanwhile.cluster_name = "renamed-meanwhile"
            meanwhile.write_to_db(db.kv_store)

        with patch.object(src, "check_leader_site", side_effect=_check_then_rename) as check:
            src.set_leader_site(cluster.get_id(), SECOND_SITE)

        assert check.call_count == 1
        stored = _stored(db, cluster)
        assert stored.leader_site == SECOND_SITE
        assert stored.cluster_name == "renamed-meanwhile"


# ---------------------------------------------------------------------------
# the PUT route, end to end
# ---------------------------------------------------------------------------

class TestUpdateRoute:

    def _put(self, client, cluster, body):
        return client.put(f'/api/v2/clusters/{cluster.get_id()}/', json=body)

    def test_moves_the_leader_site(self, db, client):
        cluster = _stretched(db, leader=FIRST_SITE)
        response = self._put(client, cluster, {"leader_site": SECOND_SITE})
        assert response.status_code == 204
        assert _stored(db, cluster).leader_site == SECOND_SITE

    def test_same_value_again_succeeds(self, db, client):
        cluster = _stretched(db, leader=FIRST_SITE)
        assert self._put(client, cluster, {"leader_site": FIRST_SITE}).status_code == 204
        assert _stored(db, cluster).leader_site == FIRST_SITE

    @pytest.mark.parametrize("stretched, site, fragment", [
        (False, FIRST_SITE, "has no leader site"),
        (True, "", "empty"),
        (True, "site-x", "site-x"),
    ])
    def test_400_changes_nothing(self, db, client, stretched, site, fragment):
        cluster = _stretched(db, leader=FIRST_SITE if stretched else "", stretched=stretched)
        name = cluster.cluster_name
        response = self._put(client, cluster, {"name": "renamed", "leader_site": site})
        assert response.status_code == 400
        assert fragment in response.json()["detail"]["message"]
        stored = _stored(db, cluster)
        assert stored.cluster_name == name
        assert stored.leader_site == (FIRST_SITE if stretched else "")
