"""The direct snapshot-replication operations of a volume
(``lvol_controller.replication_*``, ``set_cutover_proceed``) against the real
FoundationDB: a missing volume answers False, a volume on a plain cluster
reaches each operation's own preconditions, and a policy-managed volume
refuses the raw verbs. No storage node is reached.
"""
import uuid
from unittest.mock import patch

import pytest

from simplyblock_core.controllers import lvol_controller, replication_policy_controller
from tests.integration import stretched_layout as layout

db = layout.db
no_rpc = layout.no_rpc


def _plain_volume(db, **fields):
    """A volume on the single node ``n0`` of a plain cluster, ``fields`` set
    on its record."""
    cluster = layout._seed_cluster(db)
    node = layout._seed_node(db, cluster, "n0", "")
    vol = layout._volume(db, cluster, node, layout._pool(db, cluster), nodes=[node.get_id()])
    return cluster, node, _set(db, vol, **fields)


def _set(db, vol, **fields):
    fresh = db.get_lvol_by_id(vol.get_id())
    for key, value in fields.items():
        setattr(fresh, key, value)
    fresh.write_to_db(db.kv_store)
    return fresh


def _record(db, vol):
    return db.get_lvol_by_id(vol.get_id()).to_dict()


class TestMissingVolume:

    @pytest.mark.parametrize("call", [
        lambda: lvol_controller.replication_start("no-such-volume"),
        lambda: lvol_controller.replication_stop("no-such-volume"),
        lambda: lvol_controller.replication_commit("no-such-volume"),
    ])
    def test_missing_volume_is_false(self, db, call):
        assert call() is False


class TestDirectOperations:

    def test_stop(self, db, no_rpc):
        cluster, node, vol = _plain_volume(db, do_replicate=True)

        assert lvol_controller.replication_stop(vol.get_id()) is True
        assert db.get_lvol_by_id(vol.get_id()).do_replicate is False

    def test_policy_managed_volume_refuses_raw_verbs(self, db, no_rpc):
        """Attaching a policy IS the way replication is started; calling the
        raw verb would let a volume run on settings that diverge from its
        policy."""
        cluster, node, vol = _plain_volume(db, replication_policy_id="CL_SRC/P1", do_replicate=True)
        before = _record(db, vol)

        assert lvol_controller.replication_start(vol.get_id(), replication_cluster_id=str(uuid.uuid4())) is False
        assert lvol_controller.replication_stop(vol.get_id()) is False
        assert _record(db, vol) == before

    def test_commit_reaches_its_own_preconditions(self, db, no_rpc):
        cluster, node, vol = _plain_volume(db)

        assert lvol_controller.replication_commit(vol.get_id()) is False  # no replication node

    def test_trigger_takes_its_snapshot(self, db, no_rpc):
        cluster, node, vol = _plain_volume(db)

        class _Reached(Exception):
            pass

        with patch.object(lvol_controller.snapshot_controller, "add", side_effect=_Reached) as add, \
                pytest.raises(_Reached):
            lvol_controller.replication_trigger(vol.get_id())
        add.assert_called_once()

    def test_cutover_proceed_looks_for_its_relationship(self, db):
        cluster, node, vol = _plain_volume(db)

        with pytest.raises(KeyError, match="No cutover_pending replication"):
            replication_policy_controller.set_cutover_proceed(vol.get_id())
