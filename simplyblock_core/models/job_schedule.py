import datetime
from types import MappingProxyType
from typing import ClassVar

from simplyblock_core.models.base_model import BaseModel, default_factory
from simplyblock_core.models.indices import Index


class FrozenTaskError(RuntimeError):
    """A write to a task that was handed out for reading only."""


class JobSchedule(BaseModel):

    _WATCHED = True

    _INDEXES: ClassVar[tuple] = (
        # get_id() embeds cluster and date, which is what makes a per-cluster
        # range read cheap; `uuid` is what makes a lookup by the bare task id a
        # point read instead of a scan of the entire (never-pruned) table.
        Index('uuid'),
        Index(('cluster_id', 'function_name', 'status')),
        # The snapshot_replication task that ships a given snapshot, keyed by the
        # snapshot_id buried in function_params. A volume's replication-status
        # read resolves its own snapshots (SnapShot.lvol_uuid) and then the task
        # per snapshot through this index -- a handful of point reads instead of
        # a walk of the whole never-pruned task table to find the one task that
        # ships each (6245 tasks -> a 30s status read, live 2026-10-03). Only
        # snapshot_replication tasks carry a snapshot_id, so nothing else is
        # indexed; the relationship is 1:1 in steady state.
        Index('repl_snapshot_id', arity=1, extract=lambda t: (
            [(t.function_params['snapshot_id'],)]
            if t.function_name == t.FN_SNAPSHOT_REPLICATION
            and isinstance(t.function_params, dict)
            and t.function_params.get('snapshot_id')
            else []
        )),
        # Every backup s3_id a non-terminal FN_BACKUP_RESTORE task is reading
        # (its chain_ids -- see FN_BACKUP_RESTORE below -- are s3_ids, not
        # backup uuids). db_controller.claim_backup_chain_op reads this before
        # letting a delete or merge touch a chain, so a restore in flight blocks
        # them. Self-maintaining: the extractor yields nothing once the task
        # reaches STATUS_DONE or is canceled, so the entry disappears in the
        # same transaction as that write -- nothing decrements it by hand, and
        # nothing can leak it.
        Index('restore_chain_s3_id', arity=1, extract=lambda t: (
            [(s3_id,) for s3_id in (t.function_params.get('chain_ids') or [])]
            if t.function_name == t.FN_BACKUP_RESTORE
            and isinstance(t.function_params, dict)
            and t.status != t.STATUS_DONE
            and not t.canceled
            else []
        )),
    )

    STATUS_NEW = 'new'
    STATUS_RUNNING = 'running'
    STATUS_SUSPENDED = 'suspended'
    STATUS_DONE = 'done'

    FN_DEV_RESTART = "device_restart"
    FN_NODE_RESTART = "node_restart"
    FN_DEV_MIG = "device_migration"
    FN_FAILED_DEV_MIG = "failed_device_migration"
    FN_NEW_DEV_MIG = "new_device_migration"
    FN_NODE_ADD = "node_add"
    FN_NODE_REMOVAL = "node_removal"
    FN_PORT_ALLOW = "port_allow"
    FN_BALANCING_AFTER_NODE_RESTART = "balancing_on_restart"
    FN_BALANCING_AFTER_DEV_REMOVE = "balancing_on_dev_rem"
    FN_BALANCING_AFTER_DEV_EXPANSION = "balancing_on_dev_add"
    FN_JC_COMP_RESUME = "jc_comp_resume"
    FN_SNAPSHOT_REPLICATION = "snapshot_replication"
    FN_LVOL_SYNC_DEL = "lvol_sync_del"
    # Deferred per-node lvol operation ("register" / "resize") — DB-backed
    # replacement for the in-memory restart drain queue (incident 2026-07-10).
    FN_LVOL_SYNC_OP = "lvol_sync_op"
    FN_LVOL_MIG = "lvol_migration"
    FN_LVOL_BATCH_MIG = "lvol_batch_migration"
    FN_BACKUP = "s3_backup"
    FN_BACKUP_RESTORE = "s3_backup_restore"
    # Delete (or fold into its successor) ONE backup that has been claimed
    # for removal: remove its S3 objects directly if nothing chains against
    # it, or merge it into its successor (the data plane's bdev_lvol_s3_merge)
    # if something does -- the runner decides which, at execution time, from
    # the backup's current status and chain (tasks_runner_backup, D5/D8 of
    # docs/reviews/backup-deletion-review.md). Replaces a formerly separate
    # FN_BACKUP_MERGE task: dedup is then one check, by backup id, instead of
    # two. metadata-before-data on the way in (claim_backup_chain_op marks the
    # record DELETING first), data-before-metadata on the way out.
    FN_BACKUP_DELETE = "s3_backup_delete"
    # Delete every backup of one volume: always a direct S3 delete, never a
    # merge -- nothing outside the volume's own chain survives to chain
    # against any of its members. One task per lvol_id, carrying no explicit
    # backup list: the runner re-reads the volume's backups at execution time.
    FN_BACKUP_DELETE_CHAIN = "s3_backup_delete_chain"
    # Consistency-group backup commit: watch the member backups of one group
    # generation and publish the group manifest once every member completed,
    # the all-or-nothing barrier.
    FN_GROUP_BACKUP_COMMIT = "group_backup_commit"
    # Consistency-group backup delete: retire the member backups of a group
    # backup marked deleting, then remove its manifest and record.
    FN_GROUP_BACKUP_DELETE = "group_backup_delete"

    #: Every backup task function, in one place so `tasks_runner_backup`
    #: (which owns and drives them) and anything else that needs "is this a
    #: backup-family task" (e.g. cluster-expansion preconditions) read the
    #: same tuple instead of each hand-listing a subset that can drift stale.
    BACKUP_FUNCTIONS: ClassVar[tuple] = (
        FN_BACKUP, FN_BACKUP_RESTORE, FN_BACKUP_DELETE, FN_BACKUP_DELETE_CHAIN,
        FN_GROUP_BACKUP_COMMIT, FN_GROUP_BACKUP_DELETE,
    )

    FN_CLUSTER_EXPAND = "cluster_expand"
    # Cross-cluster replication cutover: freeze source IO, transfer the final
    # lvol delta to the target, flip ANA so the client fails over. Used for
    # migration commit and fail-back (fresh or recovered source).
    FN_REPLICATION_FINAL = "replication_final"
    FN_FDB_BACKUP = "fdb_backup"
    # Sync replication: move the leadership of one or more LVS to the other
    # site's triplet and open the promoted volumes there (promote,
    # tasks_runner_sync_promote). ``node_id`` is the owner of the first LVS;
    # ``function_params``: ``site`` (the target), ``lvol_ids`` (the volumes to
    # open there), ``lvs_names`` every LVS the promote may move (a group
    # promote spans several), ``owners`` ({lvs: owner id}), and the journal
    # the runner keeps: ``moves`` ({lvs: lvs_active_site before}, written in
    # the transaction that sets the ``moving:`` markers) and ``transferring``
    # (the LVS whose leadership hand-off has started). While such a task is
    # active with a live lease it owns the move: no leaderless recovery grants
    # for those LVS, and an LVS it left at ``moving:<site>`` is reconciled
    # only afterwards (storage_node_ops.reconcile_lvs_move). Its runner hands
    # the leadership off (without a grant: the taker leads from its first IO)
    # only through storage_node_ops.move_lvs_leadership, and on failure /
    # cancel records the task DONE BEFORE settling its markers (the previous
    # site written back before any hand-off, reconcile_lvs_move after one).
    # One pass, no retry: the caller's next promote call judges again.
    FN_SYNC_PROMOTE = "sync_promote"
    # Sync replication: catch up the lagging zone of one LVS after a zone
    # desync (tasks_runner_sync_resync). ``node_id`` is the owner of the LVS,
    # ``function_params["lvs_name"]`` the LVS; one active task per LVS
    # (tasks_controller.add_sync_resync_task). Unbounded (max_retry=-1): a
    # failed catch-up re-runs with backoff once the lagging zone is back.
    FN_SYNC_RESYNC = "sync_resync"
    # Sync replication: fence a lost site as a whole (the site-level fence
    # route, design-stretched §10.2) - the disaster site steps of a forced
    # promote, run once for the site and moving no leadership
    # (tasks_runner_sync_promote, which owns both functions so the steps have
    # one implementation). ``node_id`` is empty; ``function_params``: ``site``
    # (the site fenced), ``lvol_ids`` (always empty: no volume is excepted
    # from the fence) and, once the steps are done, ``fenced`` (True). One
    # active task per site (tasks_controller.add_sync_site_fence_task).
    FN_SYNC_SITE_FENCE = "sync_site_fence"
    # Rebuilds the JM raid of ``node_id`` over the devices the node has now,
    # after a device was migrated out for good or one was added
    # (device_controller.reshape_jm_raid). Runs on the restart runner, which
    # keeps it apart from a restart of the same node. function_params carries
    # ``phase`` once the rebuild has started: "rebuild" while the JM stack is
    # down or being built, "resync" while the empty JM is brought up to date,
    # then with ``ready_polls`` (consecutive polls that found every journal in
    # sync), ``sync_calls`` (cycles that started a journal synchronisation),
    # ``synced`` (the LVS whose journal was synchronised to the new JM at least
    # once) and ``members`` (the new member list). One open task per node
    # (tasks_controller.add_jm_raid_reshape_task).
    FN_JM_RAID_RESHAPE = "jm_raid_reshape"

    canceled: bool = False
    cluster_id: str = ""
    date: int = 0
    device_id: str = ""
    function_name: str = ""
    function_params: dict = default_factory(dict)
    function_result: str = ""
    max_retry: int = -1
    node_id: str = ""
    retry: int = 0
    sub_tasks: list = default_factory(list)
    # Hostname of the runner that currently holds this task's lease. Empty
    # means unclaimed. Combined with updated_at (refreshed on every write) this
    # gives a soft lease: a different host may take over only once the lease
    # goes stale (see constants.TASK_LEASE_TTL_SEC). See tasks_controller.claim_task.
    owner: str = ""

    # Set only on the view handed to a task handler. Deliberately not
    # annotated: the leading underscore keeps it out of the serialized
    # attributes (BaseModel._annotated_attrs).
    _frozen = False

    def __setattr__(self, name, value):
        if self._frozen:
            raise FrozenTaskError(
                f"{name}: this task is read-only. The driver re-reads the row "
                f"after the handler returns, so an in-memory write here would "
                f"be dropped; persist it with task_runner_base.checkpoint() or "
                f"set_result()."
            )
        super().__setattr__(name, value)

    def frozen_view(self):
        """An independent read-only copy, for handing to a task handler.

        Both the attributes and ``function_params`` reject writes, so a handler
        that mutates what it was given fails where it stands rather than losing
        the write silently.
        """
        view = JobSchedule().from_dict(self.to_dict())
        view.function_params = MappingProxyType(view.function_params)
        view._frozen = True
        return view

    def watch_scope(self):
        return (self.cluster_id,)

    def write_to_db(self, kv_store=None):
        self.updated_at = str(datetime.datetime.now(datetime.UTC))
        super().write_to_db(kv_store)


    def get_id(self):
        return "%s/%s/%s" % (self.cluster_id, self.date, self.uuid)
