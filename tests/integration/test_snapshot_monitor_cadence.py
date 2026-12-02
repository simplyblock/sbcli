"""The timer of the scheduled snapshots (snapshot_monitor.take_due_internal_snapshots:
the interval snapshot of a replicated volume, the group snapshot of a
consistency group) on a plain cluster, against the real FoundationDB. A due
volume or group goes straight into its snapshot, which does its own leader
lookup: the timer asks no node anything and defers nothing. Storage nodes
(RPC) are mocked; the database never is.
"""
import logging
import time
import uuid
from unittest.mock import ANY, patch

from simplyblock_core.controllers import (
    consistency_group_controller,
    replication_delta,
    snapshot_controller,
)
from simplyblock_core.models.replication import ConsistencyGroup
from simplyblock_core.models.snapshot import SnapShot
from simplyblock_core.services import snapshot_monitor
from tests.integration import stretched_layout as layout

db = layout.db
rpcs = layout.rpcs


def _plain_layout(db):
    """n0 owns LVS_1, n1 / n2 are its secondary and tertiary, no node has a
    site. Nobody reports the leadership. One pool."""
    cluster = layout._seed_cluster(db)
    nodes = [layout._seed_node(db, cluster, f"n{i}", "") for i in range(3)]
    owner = layout._update(db, nodes[0], secondary_node_id=nodes[1].get_id(),
                           tertiary_node_id=nodes[2].get_id(), lvstore="LVS_1", lvstore_status="ready")
    return cluster, owner, layout._pool(db, cluster)


def _due_volume(db, cluster, owner, pool):
    """A volume on ``owner``'s LVS that replicates on a one-minute interval
    and has no internal snapshot yet: due on the next tick."""
    lvol = layout._volume(db, cluster, owner, pool)
    lvol.do_replicate = True
    lvol.replication_interval_min = 1
    lvol.write_to_db(db.kv_store)
    return lvol


def _group(db, cluster, owner, members):
    """A consistency group pinned to ``owner``'s LVS with ``members``."""
    group = ConsistencyGroup()
    group.uuid = str(uuid.uuid4())
    group.cluster_id = cluster.get_id()
    group.group_name = f"cg-{group.uuid[:8]}"
    group.node_id = owner.get_id()
    group.lvs_name = owner.lvstore
    group.members = {lvol.get_id(): {"joined_seq": 1, "removed_seq": 0} for lvol in members}
    group.write_to_db(db.kv_store)
    for lvol in members:
        lvol.group_id = group.get_id()
        lvol.write_to_db(db.kv_store)
    return group


def _tick(cluster):
    snapshot_monitor.take_due_internal_snapshots(cluster.get_id(), int(time.time()))


def _deferrals(caplog, lvs_name="LVS_1"):
    """The timer's own "deferred for a leaderless LVS" lines."""
    return [r.getMessage() for r in caplog.records
            if r.name == snapshot_monitor.logger.name
            and "scheduled snapshots are deferred" in r.getMessage() and lvs_name in r.getMessage()]


class TestPlainCluster:

    def test_due_volume_skips_leader_lookup(self, db, rpcs, caplog):
        cluster, owner, pool = _plain_layout(db)
        lvol = _due_volume(db, cluster, owner, pool)
        layout._volume(db, cluster, owner, pool)   # does not replicate
        caplog.set_level(logging.INFO)

        # the write counts a replication snapshot is bracketed with are RPCs
        # of their own, outside what this test is about
        with patch.object(snapshot_controller, "add", return_value=("snap-1", None)) as add, \
                patch.object(replication_delta, "local_write_counts", return_value={}):
            _tick(cluster)

        # straight into the snapshot, which does its own lookup
        add.assert_called_once_with(lvol.get_id(), ANY, snap_type=SnapShot.TYPE_INTERNAL, delete_wait=0)
        assert add.call_args.args[1].startswith(f"repl_internal_{lvol.get_id()[:8]}_")
        assert rpcs == {}                                 # the timer asked no node anything
        assert _deferrals(caplog) == []

    def test_due_group_skips_leader_lookup(self, db, rpcs, caplog):
        cluster, owner, pool = _plain_layout(db)
        group = _group(db, cluster, owner, [_due_volume(db, cluster, owner, pool) for _ in range(2)])
        caplog.set_level(logging.INFO)

        with patch.object(consistency_group_controller, "create_group_snapshot_for_group",
                          return_value=(["snap-1", "snap-2"], None)) as take, \
                patch.object(snapshot_controller, "add") as add:
            _tick(cluster)

        assert [c.args[0].get_id() for c in take.call_args_list] == [group.get_id()]
        add.assert_not_called()                           # members never snapshot one by one
        assert rpcs == {}
        assert _deferrals(caplog) == []
