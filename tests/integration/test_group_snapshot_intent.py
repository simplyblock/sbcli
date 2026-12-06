"""A group snapshot cut off before it learns its outcome leaves records the
reaper can resolve, not blobs nobody knows about.

Bed run 20261205-2341 (split control planes, protected fio load): the leader's
SPDK went down two minutes into ``bdev_lvol_snapshot_group``. It kept the
member blobs, the control plane had written no records for them, and every
later replication of those members refused its chain ("chain blob ... has no
snapshot record") for good, so the group was never protected again.

Real FDB; the storage nodes (RPC) are mocked.
"""
import time

import pytest

from simplyblock_core.controllers import consistency_group_controller as cgc
from simplyblock_core.controllers import snapshot_controller
from simplyblock_core.models.snapshot import SnapShot
from simplyblock_core.rpc_client import RPCConnectionError, RPCRemoteError
from tests.integration import test_consistency_group_concurrent_join as join
from tests.integration import test_sync_replication_cadence_snapshots as cadence

db = join.db
rpcs = join.rpcs
hub = join.hub
env = join.env
no_sleep = join.no_sleep
layout = join.layout


def _snapshots(db, lvol):
    return db.get_snapshots_by_lvol_id(lvol.get_id())


def _cut_off(rpcs, owner):
    rpcs[owner.get_id()].bdev_lvol_snapshot_group.side_effect = RPCConnectionError(
        "Did not get a response from remote within timeout")


def test_a_take_cut_off_in_the_rpc_leaves_an_intent_per_member(db, rpcs, layout):
    owner, group, first, _ = layout
    _cut_off(rpcs, owner)

    with pytest.raises(RPCConnectionError):
        cgc.create_group_snapshot_for_group(group)

    (snap,) = _snapshots(db, first)
    assert snap.status == SnapShot.STATUS_IN_CREATION
    assert not snap.group_id and not snap.group_seq, "no generation lookup sees an intent"
    assert db.get_consistency_group_by_id(group.get_id()).last_group_seq == 0


def test_a_member_with_an_intent_holds_off_the_next_take(db, rpcs, layout):
    owner, group, first, _ = layout
    _cut_off(rpcs, owner)
    with pytest.raises(RPCConnectionError):
        cgc.create_group_snapshot_for_group(group)

    seq, err = cgc.create_group_snapshot_for_group(group)

    assert seq is None and "still being created or resolved" in err
    assert rpcs[owner.get_id()].bdev_lvol_snapshot_group.call_count == 1
    assert len(_snapshots(db, first)) == 1


def test_the_reaper_clears_the_intent_and_the_next_take_runs(db, rpcs, layout):
    owner, group, first, _ = layout
    _cut_off(rpcs, owner)
    with pytest.raises(RPCConnectionError):
        cgc.create_group_snapshot_for_group(group)
    rpc = rpcs[owner.get_id()]
    rpc.bdev_get.side_effect = None
    rpc.bdev_get.return_value = None   # the rollback removed the blob

    resolved = snapshot_controller.reap_snapshot_intents(
        owner.cluster_id, now_ts=time.time() + 10_000, max_age=600)

    assert resolved == 1 and _snapshots(db, first) == []
    rpc.bdev_lvol_snapshot_group.side_effect = None
    rpc.bdev_lvol_snapshot_group.return_value = True
    rpc.bdev_get.side_effect = cadence._read_back
    assert cgc.create_group_snapshot_for_group(group) == (1, None)
    (snap,) = _snapshots(db, first)
    assert (snap.status, snap.group_seq) == (SnapShot.STATUS_ONLINE, 1)


def test_spdk_refusing_the_take_leaves_no_intent(db, rpcs, layout):
    """SPDK answered: it rolled the partial group back itself, so the intent
    goes once no member holds the blob."""
    owner, group, first, _ = layout
    rpc = rpcs[owner.get_id()]
    rpc.bdev_lvol_snapshot_group.side_effect = RPCRemoteError("busy", -16)
    rpc.bdev_get.side_effect = None
    rpc.bdev_get.return_value = None

    seq, err = cgc.create_group_snapshot_for_group(group)

    assert seq is None and "rolled the partial group back" in err
    assert _snapshots(db, first) == []


def test_a_whole_take_turns_its_intents_into_the_generation(db, rpcs, layout):
    owner, group, first, _ = layout
    rpcs[owner.get_id()].bdev_lvol_snapshot_group.return_value = True

    assert cgc.create_group_snapshot_for_group(group, request_id="r1") == (1, None)

    (snap,) = _snapshots(db, first)
    assert (snap.status, snap.group_id, snap.group_seq, snap.group_request_id) == \
        (SnapShot.STATUS_ONLINE, group.get_id(), 1, "r1")
    assert snap.blobid and snap.snap_uuid
