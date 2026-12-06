"""Fail-back of a volume whose original source cluster is on a peer control
plane: the peer places it, preferring the original node.

Bed run 20261202-1421-ebs-splitdr (split control planes, failure suite F3):
WordPress was relocated from site A to site B, then back. Site B's group
resync configures the fail-back of each member, and replication_failback
looked the original source node up in site B's records. That node is site
A's, so it was never found: "Original source node not available", every
retry, and Ramen waited at WaitOnUserToCleanUp for good.

Real FDB: the volume, policy, target and fail-over relationship are seeded and
read back. The peer control plane (a remote API) is mocked.
"""
import uuid

import pytest

from simplyblock_core.controllers import lvol_controller
from simplyblock_core.models.lvol_model import LVol, LVolReplication
from simplyblock_core.peer.client import PeerUnreachableError
from simplyblock_core.peer.protocol import PlaceResponse
from tests.integration import test_deferred_peer_placement as deferred

PEER_CLUSTER = deferred.PEER_CLUSTER
ORIGINAL_NODE = "site-a-node-1"

db = deferred.db


class _Peer:
    """Site A's control plane: ``place`` answers *answer*, or raises *error*."""

    def __init__(self, answer=None, error=None):
        self.answer = answer
        self.error = error
        self.placed = []

    def place(self, request):
        self.placed.append(request)
        if self.error is not None:
            raise self.error
        return self.answer


@pytest.fixture()
def use_peer(monkeypatch):
    def _use(peer):
        monkeypatch.setattr(lvol_controller, "peer_for_target", lambda target: peer)
        return peer
    return _use


def _relocated_volume(db):
    """Site B's copy of a volume relocated from site A: the target of a
    relationship whose source is on site A's node, a record site B never holds.
    The volume names no policy toward site A."""
    _cluster, _node, _policy, (vol,) = deferred._site_a(db)
    source = LVol()
    source.uuid = str(uuid.uuid4())
    source.node_id = ORIGINAL_NODE
    rep = LVolReplication()
    rep.uuid = str(uuid.uuid4())
    rep.source_lvol = source
    rep.target_lvol = db.get_lvol_by_id(vol.get_id())
    rep.source_cluster_id = PEER_CLUSTER
    rep.target_cluster_id = _cluster.get_id()
    rep.state = LVolReplication.STATE_FAILED_OVER
    rep.write_to_db(db.kv_store)
    return vol


def test_the_peer_keeps_the_original_node(db, use_peer):
    peer = use_peer(_Peer(PlaceResponse(node_id=ORIGINAL_NODE, rule="preferred")))
    vol = _relocated_volume(db)

    assert lvol_controller.replication_failback(vol.get_id()) is True

    assert [r.preferred_node for r in peer.placed] == [ORIGINAL_NODE]
    stored = db.get_lvol_by_id(vol.get_id())
    assert stored.replication_node_id == ORIGINAL_NODE
    assert stored.do_replicate
    assert stored.replication_mode == "migration"


def test_another_node_holding_the_chain_is_accepted(db, use_peer):
    use_peer(_Peer(PlaceResponse(node_id="site-a-node-2", rule="chain")))
    vol = _relocated_volume(db)

    assert lvol_controller.replication_failback(vol.get_id()) is True
    assert db.get_lvol_by_id(vol.get_id()).replication_node_id == "site-a-node-2"


def test_a_node_without_the_chain_is_refused(db, use_peer):
    """Picked by capacity, the node holds nothing to link: the whole dataset
    would ship, so it is refused as the in-process path refuses it."""
    use_peer(_Peer(PlaceResponse(node_id="site-a-node-3", rule="capacity")))
    vol = _relocated_volume(db)

    assert lvol_controller.replication_failback(vol.get_id()) == (
        False, "Original source node not available")
    stored = db.get_lvol_by_id(vol.get_id())
    assert stored.replication_node_id == ""
    assert not stored.do_replicate


def test_an_unreachable_peer_is_refused_and_retried_by_the_caller(db, use_peer):
    use_peer(_Peer(error=PeerUnreachableError("timed out")))
    vol = _relocated_volume(db)

    assert lvol_controller.replication_failback(vol.get_id()) == (
        False, "Original source cluster does not answer")
    assert db.get_lvol_by_id(vol.get_id()).replication_node_id == ""
