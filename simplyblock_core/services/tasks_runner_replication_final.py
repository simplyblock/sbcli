"""Task runner for cross-cluster replication cutover (FN_REPLICATION_FINAL).

Consumes the task enqueued by migration-commit (D7) and fail-back (D8) and
drives the whole cutover:

  1. SHRINK phase (>=2 rounds): the controller took shrink snapshot #1 at
     commit time; this runner waits until it is replicated AND converted on the
     target (target_replicated_snap_uuid set happens after convert), then
     IMMEDIATELY takes the next shrink snapshot — whose delta covers only the
     wait window — and waits again. Each round shrinks the freeze residual.
  2. CUTOVER phase, immediately after the last round: build the writable
     target clone on the LAST replicated snapshot (guaranteed fresh by the
     shrink), resolve its map_id, record the LVolReplication, and run the
     IO-freeze final step + ANA flip via :mod:`replication_final_step`.

task.function_params:
    lvol_id, src_node_id, tgt_node_id, operation, final_state,
    shrink_round, shrink_snap_id, shrink_deadline
    (+ tgt_lvol_composite/tgt_map_id/tgt_snap_composite/replication_id once
     the cutover phase has prepared them)
"""
import contextlib
import time
import uuid as uuid_lib
from datetime import datetime
from typing import Any, NoReturn

from simplyblock_core import (
    constants,
    db_controller,
    migration_space,
    utils,
    xfer_timing,
)
from simplyblock_core.controllers import ns_host_guard
from simplyblock_core.models.job_schedule import JobSchedule
from simplyblock_core.models.lvol_model import LVol, LVolReplication
from simplyblock_core.models.snapshot import SnapShot
from simplyblock_core.models.storage_node import StorageNode
from simplyblock_core.rpc_client import (
    RPCConnectionError,
    RPCRemoteError,
    transfer_base_unreachable,
)
from simplyblock_core.services import replication_final_step
from simplyblock_core.services.task_runner_base import (
    RunnerSpec,
    TaskAbort,
    TaskDefer,
    TaskRetry,
    checkpoint,
    drop_params,
    serve,
    set_result,
)

logger = utils.get_logger(__name__)
utils.init_sentry_sdk(__name__)

db = db_controller.DBController()


def _lvs_cutover_owner(task, lvs_name, tasks):
    """Return the task that should own the active cutover slot, or None if *task* wins.

    Serializes cutovers per SOURCE lvstore: only one endgame may run at a time
    on an lvstore (consistency-group siblings join the owner); distinct
    lvstores cut over in parallel.  Deterministic: the earliest-created claimant wins
    (sorted by create_dt then id), so two tasks that both wrote a claim agree on
    the same winner regardless of interleaving.

    Callers MUST write their own ``cutover_lvs`` claim to DB **before** calling
    this function so they appear in the scan and participate in the sort.

    Returns None     → the caller is the rightful owner; proceed.
    Returns <other>  → that other task owns the slot; the caller should remove
                       its own claim and yield.

    ``tasks`` is the list the driver already read for this pass and handed over
    via ``RunnerSpec.wants_cycle_tasks``. Re-reading it per task would be O(N^2)
    DB reads over the full retention window, which the poll interval cannot
    afford.
    """
    if not lvs_name:
        return None
    owners = []
    for other in tasks:
        if other.function_name != JobSchedule.FN_REPLICATION_FINAL:
            continue
        if other.status == JobSchedule.STATUS_DONE or other.canceled:
            continue
        if (other.function_params or {}).get("cutover_lvs") != lvs_name:
            continue
        owners.append(other)
    if not owners:
        return None
    owners.sort(key=lambda t: (str(getattr(t, "create_dt", "")), t.get_id()))
    winner = owners[0]
    return None if winner.get_id() == task.get_id() else winner


def _group_id_for_lvol(lvol):
    """The consistency group *lvol* belongs to, or "".

    A member carries its group (group_id). Only a volume recorded before that
    field existed is resolved through its policy, to the group the policy owns
    if any: several standalone groups can follow one policy (bed run
    20261113-2112-ebs-splitdr: every replication task logged "Multiple values
    present" and the members counted as in no group).
    """
    gid = getattr(lvol, "group_id", "")
    if gid:
        return gid
    group = db.get_consistency_group_for_policy(getattr(lvol, "replication_policy_id", ""))
    return group.get_id() if group else ""


def _record(task, **params):
    """Persist handler progress and hand back the task carrying it.

    Every write below used to be an in-memory mutation of ``function_params``
    that the driver carried onto the row when it committed the outcome. It no
    longer does, so each one commits here and the caller rebinds.
    """
    updated = checkpoint(task, **params)
    if updated is None:
        raise TaskAbort("task canceled or finished underneath the cutover")
    return updated


def _release_lvs_claim(task):
    """Let other volumes on this LVS replicate again.

    The source write cap stays: a failed or abandoned attempt keeps the
    volume capped through the back-off and the prune gate, and the next
    endgame tightens it (_throttle_cap halves per attempt). Lifting it here
    let the volume write at full speed between attempts, so the next endgame
    opened with a backlog of minutes (bf18, 2026-11-09: first rounds of
    699-786 s at a 2-4 MB/s cap). The cap is lifted when the cutover is done
    (_record_cutover_done) or the task ends without one
    (_cleanup_unfinished_cutover).

    Direct rounds' snapshots of an attempt that ends here go to ordinary
    replication (_requeue_direct_rounds); after a cutover they were deleted
    before this runs.
    """
    _requeue_direct_rounds(task)
    drop_params(task, "cutover_lvs", "cutover_group", "cutover_cluster",
                "cutover_claimed_at", "throttle_tried")


def _throttle_cap(task):
    """The endgame's source write cap in MB/s: REPL_CUTOVER_THROTTLE_W_MBPS,
    halved for every attempt of this cutover that already failed or was
    abandoned (task.retry), down to REPL_CUTOVER_THROTTLE_MIN_MBPS.

    bf16 (2026-11-07): a volume replicating into a saturated cluster sent its
    rounds at 7-17 MB/s; at the 8 MB/s cap its random 4K writes dirtied about
    as much per round as it could ship, and three attempts never converged.
    Halving per failed attempt reaches a rate the slow path can outrun.
    """
    base = constants.REPL_CUTOVER_THROTTLE_W_MBPS
    if base <= 0:
        return base
    cap = base >> min(int(getattr(task, "retry", 0) or 0), 8)
    return max(cap, constants.REPL_CUTOVER_THROTTLE_MIN_MBPS)


def _apply_source_cap(task, lvol, cap, why):
    """Cap the source volume's writes at *cap* MB/s unless they already are
    at or under it; returns the task.

    The volume's own QoS values are kept on the task the first time
    (throttle_restore) and put back by _restore_source_throttle; the cap in
    force is throttle_mbps. A cap is only ever tightened here.
    """
    params = task.function_params or {}
    if cap <= 0 or not hasattr(lvol, "w_mbytes_per_sec"):
        return task
    applied = params.get("throttle_mbps")
    restore = params.get("throttle_restore")
    if restore is not None and applied and applied <= cap:
        return task
    if restore is None:
        try:
            restore = [int(getattr(lvol, n, 0) or 0) for n in
                       ("rw_ios_per_sec", "rw_mbytes_per_sec", "r_mbytes_per_sec",
                        "w_mbytes_per_sec")]
        except (TypeError, ValueError):
            return task                                   # no usable QoS record
        if 0 < restore[3] <= cap:
            return task                                   # already slower than the cap
    from simplyblock_core.controllers import lvol_controller
    try:
        ret = lvol_controller.set_lvol(lvol.get_id(), lvol.rw_ios_per_sec,
                                       lvol.rw_mbytes_per_sec, lvol.r_mbytes_per_sec, cap)
    except Exception as e:                                # noqa: BLE001
        ret = str(e)
    if ret is not True:
        logger.warning("cutover for lvol %s: source writes not capped at %d MB/s "
                       "(%s): %s", lvol.get_id(), cap, why, ret or "QoS refused")
        return task
    logger.info("cutover for lvol %s: source writes capped at %d MB/s (%s; own QoS %s)",
                lvol.get_id(), cap, why, restore)
    xfer_timing.stamp("source_throttled", lvol=lvol.get_id(), mbps=cap,
                      why=why.replace(" ", "_"), round=params.get("shrink_round", 0))
    return _record(task, throttle_restore=restore, throttle_mbps=cap)


def _throttle_source(task, lvol):
    """Cap the source volume's write bandwidth for the rest of the endgame.

    See REPL_CUTOVER_THROTTLE_AFTER_ROUND. Once per endgame: a refusal
    (pool-level QoS, an RPC failure) is recorded and not retried every round.
    A tighter catch-up cap (REPL_CATCHUP_*) stays in force.
    """
    params = task.function_params or {}
    if params.get("throttle_tried"):
        return task
    cap = _throttle_cap(task)
    if cap <= 0:
        return task
    task = _apply_source_cap(task, lvol, cap, "endgame")
    return _record(task, throttle_tried=True)


def _restore_source_throttle(task):
    """Put the source volume's own QoS back (see _throttle_source). Best
    effort: a source already deleted after its cutover has nothing to restore."""
    params = task.function_params or {}
    restore = params.get("throttle_restore")
    if restore is None:
        drop_params(task, "throttle_tried", "throttle_mbps")
        return
    lvol_id = params.get("lvol_id")
    from simplyblock_core.controllers import lvol_controller
    try:
        ret = lvol_controller.set_lvol(lvol_id, *restore)
    except KeyError:
        ret = True                                       # source gone with the cutover
    except Exception as e:                                # noqa: BLE001
        ret = str(e)
    if ret is True:
        logger.info("cutover for lvol %s: source write cap lifted (QoS restored to %s)",
                    lvol_id, restore)
        xfer_timing.stamp("source_throttle_lifted", lvol=lvol_id)
    else:
        logger.error("cutover for lvol %s: could not restore the source QoS %s: %s; "
                     "restore it by hand (sbctl volume update)", lvol_id, restore, ret)
    drop_params(task, "throttle_restore", "throttle_tried", "throttle_mbps")


def _record_cutover_done(task):
    """Record a completed cutover and retire the source.

    The driver owns the task row, so this keeps only what the success path has
    always done besides it: the replication state, the failback UUID swap, the
    source's cadence config and the optional ``--delete-source``.
    """
    params = task.function_params
    replication_id = params.get("replication_id")
    final_state = params.get("final_state", LVolReplication.STATE_CUTOVER_DONE)
    rep = None
    if replication_id:
        try:
            rep = db.get_lvol_replication_by_id(replication_id)
            rep.state = final_state
            rep.write_to_db(db.kv_store)
        except Exception as e:
            logger.error(f"Failed to update replication state: {e}")

    failback_source_id = params.get("failback_source_lvol_id")
    if failback_source_id and rep is not None:
        _swap_failback_lvol_uuid(rep, failback_source_id)
        # Remove the stale failed_over LVolReplication that predates the
        # failback. Without this the operator's get_relationship query keeps
        # finding the old record and reports failed_over indefinitely even
        # though IO has already returned to the original source cluster.
        prior_replication_id = params.get("failback_prior_replication_id")
        if prior_replication_id:
            with contextlib.suppress(KeyError):
                prior_rep = db.get_lvol_replication_by_id(prior_replication_id)
                prior_rep.remove(db.kv_store)
                logger.info(
                    "failback: removed stale failed_over replication record %s",
                    prior_replication_id)

    checkpoint(task, end_time=int(time.time()))
    set_result(task, "cutover done")

    _restore_source_throttle(task)
    _stop_source_replication(task)
    # After the stop: a transfer of the source still draining checks the
    # volume after its spare create and deletes the spare itself once the
    # volume no longer replicates; the one created before is gone here.
    _discard_cadence_spare(params.get("lvol_id"))
    _delete_direct_rounds(task)
    _prune_endgame_snapshots(task)
    _delete_source_if_requested(task)
    _reconstitute_group(rep)
    _release_lvs_claim(task)


def _stop_source_replication(task):
    """The hand-off is complete: the target serves the data from here on, so the
    SOURCE must stop replicating. Nothing else clears its cadence config, and a
    retired source otherwise keeps taking internal snapshots and shipping them
    to the very target it handed off to (observed 2026-08-21: replication_final
    done "cutover done" while the source volumes kept replicating). In-flight
    transfers drain naturally; this stops NEW cadence snapshots at the gate the
    monitor reads (do_replicate / replication_interval_min).
    """
    try:
        src_lvol = db.get_lvol_by_id(task.function_params.get("lvol_id"))
        if src_lvol.do_replicate:
            src_lvol.do_replicate = False
            src_lvol.replication_interval_min = 0
            src_lvol.replication_policy_id = ""
            src_lvol.write_to_db()
            logger.info(f"Cutover done: stopped replication on source "
                        f"volume {src_lvol.get_id()}")
    except KeyError:
        pass          # source already gone (e.g. deleted out of band)
    except Exception as e:
        logger.error(f"Could not stop replication on the source after "
                     f"cutover: {e}")


def _prune_endgame_snapshots(task):
    """Release the snapshots the endgame held: all but the newest pair go.

    Retention is held for the whole endgame (snapshot_replication.
    _cutover_holds_retention), so the shrink rounds' snapshots are still there,
    on both clusters: each one's landing copy is a layer under the volume that
    now serves IO on the target. Pruning deletes source and copy together, so
    it runs while the source still exists, before --delete-source retires what
    is left of the source's lineage (which no longer reaches the copies). bf6
    2026-10-29: skipped for --delete-source, every migrated volume sat on 13-15
    landing copies, past the page-copy chain limit.
    """
    try:
        from simplyblock_core.services import snapshot_replication
        src_lvol = db.get_lvol_by_id(task.function_params.get("lvol_id"))
        snapshot_replication.prune_after_cutover(src_lvol)
    except KeyError:
        pass          # source already gone
    except Exception as e:
        logger.error(f"Could not prune the endgame snapshots after the "
                     f"cutover: {e}")


def _delete_source_if_requested(task):
    """Optional migration semantics: the source volume has served its purpose
    once the client runs on the target, so `replication-commit --delete-source`
    retires it here. The relationship record is what later look-ups
    (target-by-source, active side) resolve through, and it survives the
    volume's deletion.
    """
    if not task.function_params.get("delete_source"):
        return

    src_lvol_id = task.function_params.get("lvol_id")
    try:
        from simplyblock_core.controllers import lvol_controller
        src_lvol = db.get_lvol_by_id(src_lvol_id)
        # A host still connected only to the source would lose its block
        # device with it; its CSI connects the target within seconds.
        deadline = time.time() + constants.REPL_NS_HOST_RECONNECT_WAIT_SEC
        while True:
            blocked = ns_host_guard.removal_blocked(
                getattr(src_lvol, "nqn", ""), ns_host_guard.volume_node_ids(src_lvol),
                _live_target_node_ids(src_lvol, task.function_params),
                f"deleting migrated-away source {src_lvol_id}")
            if not blocked or time.time() >= deadline:
                break
            time.sleep(5)
        if blocked:
            logger.error(f"{blocked}; the source volume is kept and must be "
                         f"deleted once the host runs on the target")
            return
        logger.info(f"Cutover committed with --delete-source: deleting "
                    f"source volume {src_lvol_id}")
        lvol_controller.delete_lvol(src_lvol)
    except Exception as e:
        # The cutover itself succeeded; a failed source delete is reported
        # loudly but does not un-succeed the task.
        logger.error(f"Source volume {src_lvol_id} could not be "
                     f"deleted after the cutover: {e}")
        return

    # The volume is going; the replication snapshots its data sat on are not
    # deleted with it and retention never runs for it again. Hand them to the
    # snapshot monitor, which deletes each one once nothing depends on it.
    try:
        from simplyblock_core.controllers import replication_snapshot_retire
        replication_snapshot_retire.retire_source_lineage(db, src_lvol)
    except Exception as e:
        logger.error(f"Replication snapshots of source volume {src_lvol_id} "
                     f"could not be retired after the cutover: {e}")


def _reconstitute_group(rep):
    """Re-form the consistency group on the destination cluster so the group
    stays crash-consistent across the cutover. Keyed by group name, so a
    fail-back RETURNS the volume to the SAME group it originally left (the UUID
    swap restored the original source UUID, whose epoch add_member_to_group
    re-opens). Runs after the swap so the member is keyed by its final UUID.
    Best-effort: never un-succeed the cutover.
    """
    try:
        if rep is not None and rep.source_lvol and rep.target_lvol                 and rep.source_lvol.group_id:
            from simplyblock_core.controllers import consistency_group_controller
            dest_lvol = db.get_lvol_by_id(rep.target_lvol.get_id())
            consistency_group_controller.reconstitute_group_after_handoff(
                rep.source_lvol, dest_lvol, rep.target_cluster_id)
    except Exception as e:
        logger.warning("Group reconstitution after cutover failed: %s", e)


def _cutover_failed(task, err, transient=False) -> NoReturn:
    """Turn a failed cutover attempt into the driver's retry semantics.

    A transient failure -- the target unreachable, or an RPC without an answer --
    raises :class:`TaskDefer` behind a cooldown without burning a retry, for
    REPL_CUTOVER_TRANSIENT_WINDOW_SEC from the first one, and indefinitely
    while the target node is not online. The window is the task's, not the
    retry's: it is not reset when a retry is burned, so it and max_retry are
    one budget rather than a product of two.

    Anything else raises :class:`TaskRetry` at once. A cutover that reached an
    online target and failed fails the same way on every attempt; waiting in
    front of each retry only multiplies the IO freezes.
    """
    params = task.function_params
    result = err or "cutover failed, retrying"
    # Keep the reason where the max-retry branch cannot overwrite it, and say
    # it out loud: a task that quietly retries to death costs a whole lab run
    # to diagnose (run 20260827_194551 -- 20 tasks, 160 attempts, no log line).
    task = _record(task, last_error=result)
    params = task.function_params
    logger.warning("cutover attempt %d/%d failed for lvol %s (%s): %s",
                   task.retry + 1, task.max_retry, params.get("lvol_id"),
                   "transient" if transient else "not transient", result)
    # A retry re-claims the LVS on its next pass; holding the claim across the
    # wait would stall every other volume's replication for nothing.
    _release_lvs_claim(task)

    if transient:
        tgt_node_id = params.get("tgt_node_id")
        node_offline = False
        if tgt_node_id:
            try:
                current_tgt = db.get_storage_node_by_id(tgt_node_id)
                node_offline = current_tgt.status != StorageNode.STATUS_ONLINE
            except KeyError:
                node_offline = True
        now = int(time.time())
        since = params.get("cutover_transient_since") or now
        if "cutover_transient_since" not in params:
            task = _record(task, cutover_transient_since=since)
        if node_offline or now - since <= constants.REPL_CUTOVER_TRANSIENT_WINDOW_SEC:
            _record(task, cutover_retry_after=(
                now + constants.REPL_CUTOVER_HUB_RETRY_COOLDOWN_SEC))
            logger.warning(
                "cutover for lvol %s: target unreachable for %ds (node_offline=%s); "
                "waiting %ds before retry",
                params.get("lvol_id"), now - since, node_offline,
                constants.REPL_CUTOVER_HUB_RETRY_COOLDOWN_SEC)
            raise TaskDefer(result)
        logger.warning(
            "cutover for lvol %s: target unreachable for %ds with the node online; "
            "burning a retry", params.get("lvol_id"), now - since)
        drop_params(task, "cutover_retry_after")

    raise TaskRetry(result)


def _swap_failback_lvol_uuid(rep, failback_source_id):
    """After a successful failback cutover, reassign the new clone's UUID to
    the original source lvol's UUID.

    The operator stores the original source lvolID in the ReplicationSlot's
    Spec.VolumeID. Preserving that UUID through the failback means the slot
    stays valid with no update required.

    The old source lvol DB record is removed first (its NVMf subsystem was
    already evicted by _evict_stale_namespace during _create_target_lvol_clone).
    The stale clone record at the old UUID is cleared last so there is never a
    window with two records under the same UUID.
    """
    try:
        new_lvol = db.get_lvol_by_id(rep.target_lvol.get_id())
    except KeyError:
        logger.error(
            "failback UUID swap: new clone %s not found in DB; skipping",
            rep.target_lvol.get_id())
        return

    stale_uuid = new_lvol.get_id()

    # The failover's _stop_source_replication() cleared do_replicate /
    # replication_interval_min /
    # replication_policy_id on the original cluster-1 source to stop it replicating.
    # Those cleared values must NOT be propagated here; instead restore them from
    # the failback source (cluster-2 volume) whose DB record is still intact at
    # this point — _stop_source_replication() clears its fields in a later step.
    failback_src_interval = 0
    failback_src_policy_id = ""
    try:
        failback_src = db.get_lvol_by_id(rep.source_lvol.get_id())
        failback_src_interval = failback_src.replication_interval_min
        failback_src_policy_id = failback_src.replication_policy_id
    except Exception as exc:
        logger.warning(
            "failback UUID swap: could not read failback source %s for interval/policy: %s",
            rep.source_lvol.get_id(), exc)

    # Copy replication_node_id / replication_mode from the original source —
    # these fields were NOT cleared by the failover's _stop_source_replication(),
    # so they still
    # point at the correct cluster-2 target node.
    try:
        old_lvol = db.get_lvol_by_id(failback_source_id)
        new_lvol.replication_node_id = old_lvol.replication_node_id
        new_lvol.replication_mode = old_lvol.replication_mode
        old_lvol.remove(db.kv_store)
    except KeyError:
        logger.warning(
            "failback UUID swap: original source lvol %s already absent from DB",
            failback_source_id)

    # Explicitly re-enable replication on the restored volume.  The original
    # source had do_replicate cleared during failover; failback means it is the
    # active source again and should resume its cadence.
    # A migration that returns a volume to a cluster it came from (A -> B -> A)
    # takes this path too, for the UUID swap, but has no pairing to resume: the
    # failback source follows the B -> A migration policy, and copying it here
    # made the volume on A replicate toward its own cluster.
    if rep.mode != "migration":
        new_lvol.do_replicate = True
        new_lvol.replication_interval_min = failback_src_interval
        new_lvol.replication_policy_id = failback_src_policy_id

    # Move the clone to the original source UUID and clear the record at its
    # old UUID in one transaction: that record holds the volume's unique
    # (pool, name) index key, so a separate write under the new UUID raised
    # UniqueIndexViolation -- after the cutover had already moved IO -- and
    # every retry of the task froze the volume again (A -> B -> A, EKS bed
    # 2026-10-26).
    # The removal reads the stored record for its index keys.
    stale = LVol()
    stale.uuid = stale_uuid
    stale.pool_uuid = new_lvol.pool_uuid    # its watch key
    new_lvol.uuid = failback_source_id
    new_lvol.write_replacing(stale, db.kv_store)

    # Keep the relationship's target reference consistent.
    rep.target_lvol.uuid = failback_source_id
    rep.write_to_db(db.kv_store)

    logger.info(
        "failback UUID swap complete: clone %s reassigned to original source UUID %s",
        stale_uuid, failback_source_id)


def _acquire_lvs_claim(task, lvol, tasks):
    """Take the lvstore for this cutover's endgame, or defer while another
    volume holds it.

    Queueing here is cheap: it happens with a nearly-converged delta and NO
    snapshot in hand. The previous design claimed on the task's first pass and
    held the lvstore through the entire catch-up, so queued volumes sat on an
    ageing round-1 snapshot and their "round" measured the queue rather than
    the transfer.
    """
    params = task.function_params
    lvs_name = getattr(lvol, "lvs_name", "")
    own_group = _group_id_for_lvol(lvol)
    owner = _lvs_cutover_owner(task, lvs_name, tasks)
    if owner is not None:
        owner_group = (owner.function_params or {}).get("cutover_group") or ""
        owner_lvol = str((owner.function_params or {}).get("lvol_id"))
        # A consistency group cuts over AS A GROUP, so a sibling member joins
        # the owner rather than queueing behind it.
        if not (own_group and own_group == owner_group):
            _record(task, shrink_deadline=(
                int(time.time()) + constants.REPL_CUTOVER_SHRINK_TIMEOUT_SEC))
            raise TaskDefer(f"queued for lvstore {lvs_name} behind "
                            f"{owner_lvol[:8]} (delta already converged)")
    cluster_id = migration_space.source_cluster_id(db, lvol, task.cluster_id)
    busy = _cluster_endgame_slots_taken(task, tasks, own_group, cluster_id)
    if busy:
        raise TaskDefer(busy)
    xfer_timing.stamp("lvs_claim_acquired", lvol=lvol.get_id(), lvs=lvs_name,
                      round=params.get("shrink_round"))
    # Committed immediately: the claim has to be visible to the other hosts'
    # scans for the whole cutover, not only once the task next changes state.
    # endgame_started_at survives a released-and-retaken claim: the plan
    # forecast measures a cutover from its FIRST claim to done.
    extra = {} if params.get("endgame_started_at") else {"endgame_started_at": time.time()}
    task = _record(task, cutover_lvs=lvs_name, cutover_group=own_group,
                   cutover_cluster=cluster_id, cutover_claimed_at=time.time(), **extra)
    task = drop_params(task, *_ENDGAME_QUEUE_PARAMS) or task
    return _confirm_cluster_endgame_slot(task, own_group, cluster_id)


def _endgame_unit(t):
    """What one endgame slot holds: a consistency group cuts over as one."""
    params = t.function_params or {}
    return params.get("cutover_group") or t.get_id()


def _cluster_endgame_holders(tasks, cluster_id):
    """The FN_REPLICATION_FINAL tasks of *tasks* that hold an endgame of
    *cluster_id* (a claimed lvstore), live ones only."""
    out = []
    for t in tasks or ():
        if t.function_name != JobSchedule.FN_REPLICATION_FINAL:
            continue
        if t.status == JobSchedule.STATUS_DONE or t.canceled:
            continue
        params = t.function_params or {}
        if not params.get("cutover_lvs"):
            continue
        # a claim from before the cluster was recorded counts where it runs
        if (params.get("cutover_cluster") or t.cluster_id) != cluster_id:
            continue
        out.append(t)
    return out


def _cluster_endgame_slots_taken(task, tasks, own_group, cluster_id):
    """Why this volume may not start an endgame on its source cluster now,
    or "" (rule 1 of simplyblock_core/migration_space.py).

    At most REPL_CUTOVER_MAX_ENDGAMES_PER_CLUSTER endgames run at once per
    source cluster, whatever lvstores they are on: each one takes a snapshot
    of its volume every round, and bf29 (2026-11-20) ran five at once and
    filled the source. A volume that waits here has taken no snapshot and
    holds no lvstore, so it keeps replicating on its ordinary cadence. A
    consistency-group sibling joins its group's slot."""
    limit = max(1, int(constants.REPL_CUTOVER_MAX_ENDGAMES_PER_CLUSTER))
    units = {_endgame_unit(t) for t in _cluster_endgame_holders(tasks, cluster_id)
             if t.get_id() != task.get_id()}
    if own_group and own_group in units:
        return ""
    now = time.time()
    if len(units) < limit:
        # A free slot goes to whoever has waited longest (see
        # REPL_ENDGAME_QUEUE_FRESH_SEC), not to whichever pass comes first:
        # otherwise a volume that cannot converge takes the slot again right
        # after each back-off, ahead of every volume queued behind it.
        ahead = _queued_ahead(task, tasks, own_group, cluster_id, now)
        if not ahead:
            return ""
        _mark_endgame_queued(task, cluster_id, now)
        return (f"queued for an endgame slot of source cluster {cluster_id}: "
                f"{len(ahead)} volume(s) queued earlier")
    _mark_endgame_queued(task, cluster_id, now)
    return (f"queued for an endgame slot of source cluster {cluster_id}: "
            f"{len(units)} of {limit} in use")


_ENDGAME_QUEUE_PARAMS = ("endgame_queued_at", "endgame_queue_seen", "endgame_queue_cluster")


def _mark_endgame_queued(task, cluster_id, now):
    """Record that *task* waits for an endgame slot of *cluster_id*: since
    when (kept across passes) and that it still does (renewed every pass)."""
    params = task.function_params or {}
    queued_at = params.get("endgame_queued_at")
    if params.get("endgame_queue_cluster") != cluster_id:
        queued_at = None
    _record(task, shrink_deadline=int(now) + constants.REPL_CUTOVER_SHRINK_TIMEOUT_SEC,
            endgame_queued_at=queued_at or now, endgame_queue_seen=now,
            endgame_queue_cluster=cluster_id)


def _queued_ahead(task, tasks, own_group, cluster_id, now):
    """The other volumes still waiting for an endgame slot of *cluster_id* that
    started waiting before *task* (a consistency-group sibling is not ahead:
    the group cuts over as one)."""
    params = task.function_params or {}
    own_key = (float(params.get("endgame_queued_at") or now)
               if params.get("endgame_queue_cluster") == cluster_id else now, task.get_id())
    ahead = []
    for t in tasks or ():
        if t.get_id() == task.get_id() or t.function_name != JobSchedule.FN_REPLICATION_FINAL:
            continue
        if t.status == JobSchedule.STATUS_DONE or t.canceled:
            continue
        p = t.function_params or {}
        if p.get("cutover_lvs") or p.get("endgame_queue_cluster") != cluster_id:
            continue
        if own_group and p.get("cutover_group") == own_group:
            continue
        if now - float(p.get("endgame_queue_seen") or 0) > constants.REPL_ENDGAME_QUEUE_FRESH_SEC:
            continue
        if (float(p.get("endgame_queued_at") or now), t.get_id()) < own_key:
            ahead.append(t)
    return ahead


def _endgame_waiters(task, cluster_id, now=None):
    """How many other volumes are waiting for an endgame slot of *cluster_id*
    right now; 0 when the task table cannot be read."""
    now = time.time() if now is None else now
    try:
        fresh = db.get_job_tasks(task.cluster_id)
    except Exception as e:                                # noqa: BLE001
        logger.warning("cannot read the tasks of cluster %s: %s", task.cluster_id, e)
        return 0
    n = 0
    for t in fresh:
        if t.get_id() == task.get_id() or t.function_name != JobSchedule.FN_REPLICATION_FINAL:
            continue
        if t.status == JobSchedule.STATUS_DONE or t.canceled:
            continue
        p = t.function_params or {}
        if p.get("cutover_lvs") or p.get("endgame_queue_cluster") != cluster_id:
            continue
        if now - float(p.get("endgame_queue_seen") or 0) <= constants.REPL_ENDGAME_QUEUE_FRESH_SEC:
            n += 1
    return n


def _confirm_cluster_endgame_slot(task, own_group, cluster_id):
    """Re-check the cluster's endgame slots after the claim is committed.

    The pre-check reads the pass's task list, which predates every claim made
    in this pass: volumes that all caught up in the same pass would each see
    the slots free. Every claimant writes its claim BEFORE this read, so of
    two racing claimants at least one sees the other, and both rank the
    claims the same way -- by claim time, so a running endgame is never
    displaced by a later claim. A claimant ranked past the limit withdraws.
    An unreadable task table leaves the pre-check's answer standing."""
    limit = max(1, int(constants.REPL_CUTOVER_MAX_ENDGAMES_PER_CLUSTER))
    try:
        fresh = db.get_job_tasks(task.cluster_id)
    except Exception as e:                                # noqa: BLE001
        logger.warning("cutover for lvol %s: cannot re-check the endgame slots of "
                       "cluster %s: %s", task.function_params.get("lvol_id"), cluster_id, e)
        return task
    first: dict[str, tuple[float, str]] = {}
    for t in _cluster_endgame_holders(fresh, cluster_id) + [task]:
        params = t.function_params or {}
        key = (float(params.get("cutover_claimed_at") or 0), t.get_id())
        unit = _endgame_unit(t)
        if unit not in first or key < first[unit]:
            first[unit] = key
    ranked = sorted(first, key=lambda u: first[u])
    own_unit = own_group or task.get_id()
    if own_unit in ranked[:limit]:
        return task
    logger.info("cutover for lvol %s: endgame slot of cluster %s lost to a concurrent "
                "claim; withdrawing", task.function_params.get("lvol_id"), cluster_id)
    drop_params(task, "cutover_lvs", "cutover_group", "cutover_cluster",
                "cutover_claimed_at")
    raise TaskDefer(f"queued for an endgame slot of source cluster {cluster_id}: "
                    f"lost to a concurrent claim")


def _await_cutover_proceed(task, params):
    """Hold until the operator signals that target NVMe paths are connected.

    The operator calls POST .../replication/cutover-proceed once its preconnect
    Job succeeds. REPL_CUTOVER_PROCEED_TIMEOUT_SEC is the safety fallback so a
    cutover still proceeds if the operator is unavailable. Every second spent
    here is a second of writes the FROZEN final step must copy, because the
    cutover clone's base snapshot was taken before it -- with no operator to
    signal, the 120s fallback fired 34 times in soak run 20260827_110415 and
    produced 25-72s freezes. Only wait when the deployment actually has an
    operator posting cutover-proceed.
    """
    replication_id = params.get("replication_id")
    if not (replication_id and constants.REPL_CUTOVER_PROCEED_REQUIRED):
        return

    try:
        rep = db.get_lvol_replication_by_id(replication_id)
    except KeyError:
        logger.warning(
            "replication record %s not found; proceeding with cutover", replication_id)
        return

    if rep.cutover_proceed:
        return

    deadline = params.get("cutover_proceed_timeout")
    if deadline is None:
        deadline = int(time.time()) + constants.REPL_CUTOVER_PROCEED_TIMEOUT_SEC
        _record(task, cutover_proceed_timeout=deadline)
    if int(time.time()) < deadline:
        xfer_timing.stamp("cutover_gate_wait", lvol=params.get("lvol_id"),
                          deadline=deadline)
        raise TaskDefer("cutover_pending: waiting for preconnect signal")

    logger.warning(
        "cutover proceed timeout for replication %s; proceeding without signal",
        replication_id)


def task_runner(task: JobSchedule, tasks):
    params = task.function_params
    lvol_id = params.get("lvol_id")
    if not lvol_id:
        raise TaskRetry("missing lvol_id in task params")

    try:
        lvol = db.get_lvol_by_id(lvol_id)
        tgt_node = db.get_storage_node_by_id(params["tgt_node_id"])
    except KeyError as e:
        raise TaskRetry(f"object not found: {e}")

    # The source may be gone entirely (fail-over after cluster loss).
    src_node = None
    try:
        src_node = db.get_storage_node_by_id(params["src_node_id"])
    except KeyError:
        pass

    # The target clone is created through the target PRIMARY, so until it exists
    # the primary has to be up. The source still serves the volume meanwhile,
    # so the wait costs the client nothing. Once the clone exists the final
    # delta goes to the settled primary or secondary leader (_cutover_target).
    if ("tgt_lvol_composite" not in params
            and tgt_node.status != StorageNode.STATUS_ONLINE):
        logger.warning("cutover for lvol %s waiting: target node %s is %s",
                       lvol_id, tgt_node.get_id(), tgt_node.status)
        _record(task, last_error=(
            f"target node {tgt_node.get_id()[:8]} is {tgt_node.status}"))
        # An endgame cannot progress meanwhile, and while it holds the volume
        # the volume replicates nothing (bed bf29 R3b): hand it back to the
        # ordinary cadence after a short grace (_suspend_endgame_for_target).
        if params.get("cutover_lvs") or params.get("shrink_snap_id"):
            task = _suspend_endgame_for_target(task, lvol, tgt_node)
        # Deferred rather than failed: a node being offline is transient, and
        # burning a retry per pass would exhaust them all before it recovers.
        raise TaskDefer("target node not online, waiting")
    if params.get("target_down_since"):
        logger.info("cutover for lvol %s: target node %s is back after %ds",
                    lvol_id, tgt_node.get_id(),
                    int(time.time() - params["target_down_since"]))
        task = drop_params(task, "target_down_since") or task
        params = task.function_params

    # Cooldown set after a hub-attach failure to give the target node time to
    # recover and the control plane time to reflect a down state in DB.
    if int(time.time()) < params.get("cutover_retry_after", 0):
        raise TaskDefer("waiting after connectivity failure")
    # The clone of a failed final step is deleted before anything else: a new
    # one is built under the same bdev name, and must not find the old one.
    if params.get("discard_tgt_lvol_id") or params.get("discard_replication_id"):
        task = _discard_failed_cutover(task)
        params = task.function_params

    # An endgame abandoned because its delta would not fit the final step
    # (_abandon_endgame) waits out its back-off on the ordinary cadence.
    if int(time.time()) < params.get("endgame_retry_after", 0):
        raise TaskDefer("endgame backing off: the delta did not converge enough "
                        "to freeze; retrying later")

    if src_node is None:
        raise TaskRetry("source node not found for cutover")

    # One line per runner pass: the spacing between these shows the task
    # scheduler's contribution, which is invisible in any per-phase number.
    xfer_timing.stamp("task_pass", lvol=lvol_id, state=task.status,
                      result=str(task.function_result)[:40].replace(" ", "_"))
    if "start_time" not in params:
        task = _record(task, start_time=int(time.time()))
        params = task.function_params

    # A clone prepared under a claim that a failed attempt released is stale:
    # the source has taken cadence snapshots since, so the delta a freeze
    # would copy no longer starts at the clone's base. Rebuild it after a
    # fresh endgame. (Also what an attempt that failed before this rule, e.g.
    # bf12's 2026-11-03 tasks, carries.)
    if not params.get("cutover_lvs") and "tgt_lvol_composite" in params:
        logger.warning("cutover for lvol %s: prepared clone %s is stale after a "
                       "failed attempt; discarding it and returning to "
                       "replicating", lvol_id, params.get("tgt_lvol_id"))
        _abandon_prepared_cutover(task)
        raise TaskDefer("discarding a stale cutover clone; the endgame starts over")

    # ---- WAIT FOR THE VOLUME TO CATCH UP -------------------------------- #
    # The iterative snapshots ARE the endgame. Until then the volume just
    # replicates on its ordinary cadence: the cutover takes no snapshots of its
    # own and holds nothing, so it adds no load to a cluster that is still
    # catching up -- exactly when it can least afford it.
    if not params.get("cutover_lvs"):
        if task.retry > 0:
            task = _prune_gate(task, lvol)
            params = task.function_params
        lag = _replication_lag_sec(lvol)
        # lag is None when the volume has no internal snapshot replicated in the
        # current source→target direction yet (e.g. a freshly set-up failback
        # pair that has not completed even one reverse-direction cycle). Treat
        # it as "no measurement" and proceed: the first shrink round captures all
        # outstanding delta, and _prepare_cutover will surface a proper error if
        # there is truly no base to chain onto. Only block when lag is a real
        # number that exceeds the gate.
        if lag is None and params.get("require_baseline"):
            # A fresh volume (a migration plan's) has not shipped its initial
            # copy yet. "No measurement" must not read as "caught up" here: the
            # endgame would take the lvstore and hold it through the whole
            # initial copy, queueing every other volume of the LVS behind it.
            _record(task, shrink_deadline=(
                int(time.time()) + constants.REPL_CUTOVER_SHRINK_TIMEOUT_SEC))
            raise TaskDefer("waiting for the initial copy to replicate before "
                            "the endgame")
        backlog = None
        if lag is not None and lag > constants.REPL_CUTOVER_ENDGAME_LAG_SEC:
            backlog, why = _endgame_backlog_bytes(lvol)
            if backlog is not None and backlog <= constants.REPL_CUTOVER_ENDGAME_BACKLOG_BYTES:
                logger.info("cutover for lvol %s: lag %.0fs is over the %ds gate but the "
                            "volume keeps up (%d MiB outstanding): entering the endgame",
                            lvol_id, lag, constants.REPL_CUTOVER_ENDGAME_LAG_SEC,
                            backlog >> 20)
            else:
                logger.debug("cutover for lvol %s: backlog gate closed: %s", lvol_id, why)
        if (lag is not None and lag > constants.REPL_CUTOVER_ENDGAME_LAG_SEC
                and (backlog is None
                     or backlog > constants.REPL_CUTOVER_ENDGAME_BACKLOG_BYTES)):
            task = _bound_catchup_after_failed_endgame(task, lag)
            xfer_timing.stamp("await_catchup", lvol=lvol_id, ms=lag * 1000.0)
            # Not a failure: no retry burned, and the deadline is pushed out
            # because catching up is legitimate progress, not a stall. A
            # catch-up that persistently makes none caps the source's writes.
            _track_catchup(task, lvol, lag, backlog, shrink_deadline=(
                int(time.time()) + constants.REPL_CUTOVER_SHRINK_TIMEOUT_SEC))
            raise TaskDefer(
                "waiting for replication to catch up before the endgame "
                "(lag %.0fs > %ds)" % (lag, constants.REPL_CUTOVER_ENDGAME_LAG_SEC))

        # Caught up (or no measurement): take the lvstore for the endgame.
        if "catchup_since" in params or "catchup_win" in params:
            # (the catch-up cap itself stays: see REPL_CATCHUP_STRIKES)
            task = drop_params(task, "catchup_since", "catchup_win", "catchup_prev",
                               "catchup_strikes") or task
            params = task.function_params
        # Nothing is claimed while the first round could not be taken anyway
        # (pending deletions, a source short of space): holding the lvstore
        # and the cluster's endgame slot through that wait would stop the
        # other volumes' transfers for nothing. The round checks again.
        held, task = _round_snapshot_hold(task, lvol)
        if held:
            raise TaskDefer(held)
        task = _acquire_lvs_claim(task, lvol, tasks)
        # The endgame gets its full convergence budget from here. The deadline
        # an abandon set (back-off + timeout) also had to cover the prune gate
        # between attempts, which takes minutes under load: bf18 (2026-11-09)
        # entered second endgames with the deadline already past or seconds
        # away, and abandoned them after one or a few rounds.
        task = _record(task, shrink_deadline=(
            int(time.time()) + constants.REPL_CUTOVER_SHRINK_TIMEOUT_SEC))
        params = task.function_params
        xfer_timing.stamp("endgame_entered", lvol=lvol_id, ms=(lag or 0) * 1000.0)

    # ---- EARLY PREPARE (REPL_CUTOVER_EARLY_PREPARE) ---------------------- #
    # The clone and the replication record exist from the start of the
    # endgame, so the operator's preconnect runs while the rounds converge
    # instead of after them -- and, with REPL_CUTOVER_DIRECT_ROUNDS, the
    # rounds send their deltas straight into it. Built before the first round
    # for that; it sits on the last replicated copy either way.
    # Direct rounds need the clone before round 1, so they prepare it early
    # even with REPL_CUTOVER_EARLY_PREPARE off (bf19 2026-11-09: off, so no
    # endgame ever went direct). Such a clone is never rebased onto an
    # ordinary round's copy -- the rebase is what early prepare is off for.
    early_for_direct = (not constants.REPL_CUTOVER_EARLY_PREPARE
                        and _direct_rounds_wanted(params))
    if ((constants.REPL_CUTOVER_EARLY_PREPARE or early_for_direct) and params.get("cutover_lvs")
            and "tgt_lvol_composite" not in params and not params.get("shrink_snap_id")):
        task = _prepare_early(task, lvol, src_node, tgt_node)
        if early_for_direct and task.function_params.get("early_prepared"):
            task = _record(task, early_for_direct=True)
        params = task.function_params

    # The first iterative snapshot belongs to the endgame, not to task creation:
    # taken here, its delta covers only the catch-up residual.
    if not params.get("shrink_snap_id"):
        # The snapshot exists once this returns, and a later attempt must chain
        # onto it rather than take a second one — so the round it recorded is
        # committed before anything else can fail.
        snap_err, task = _take_round(task, lvol)
        if snap_err:
            # a refused snapshot is transient: next pass, no attempt burned (bf17)
            raise TaskDefer(snap_err)
        params = task.function_params

    # ---- SHRINK PHASE --------------------------------------------------- #
    # Skip shrink entirely once the cutover clone is prepared: tgt_lvol_composite
    # being set means shrink already completed on a prior pass and the clone was
    # created from the resulting snapshot. Every retry after a failed run_cutover
    # should jump straight to run_cutover without redoing any shrink rounds.
    # An early-prepared clone exists before the rounds: shrink_converged says
    # when they are over.
    early = bool(params.get("early_prepared"))
    if "tgt_lvol_composite" not in params or (early and not params.get("shrink_converged")):
        if "shrink_snap_id" in params and params.get("shrink_round", 0) > 0:
            _shrink_step(task, lvol, tasks)
            task = _record(task, **({"shrink_converged": True} if early else {}))
            params = task.function_params
        # The rounds are over: the landing volume pre-staged for the next
        # one is not going to be used. (An early-prepared cutover keeps
        # converging while it waits for the preconnect, so it keeps it until
        # the gate below.)
        if not early:
            task = _discard_spare_landing(task)
            params = task.function_params

    # ---- CUTOVER PHASE (immediately after the last shrink round) -------- #
    # The freeze runs under the claim. A volume whose very first round was
    # already fast enough reaches here without having taken it.
    if not params.get("cutover_lvs"):
        task = _acquire_lvs_claim(task, lvol, tasks)
        params = task.function_params
    if "tgt_lvol_composite" not in params:
        with xfer_timing.phase("prepare_cutover", lvol=lvol_id):
            prepared = _prepare_cutover(task, lvol, src_node, tgt_node)
        if prepared is None:
            raise TaskAbort("canceled while preparing cutover")
        task = prepared
        params = task.function_params

    # The clone is prepared: from here to the freeze every write lands in the
    # final step. A volume that converged before REPL_CUTOVER_THROTTLE_AFTER_ROUND
    # was never throttled and waited for the preconnect and the runner at full
    # write speed -- bf17 (2026-11-08): 2.3 GB final steps, 11.6 s freezes.
    task = _throttle_source(task, lvol)
    params = task.function_params
    if params.get("early_prepared"):
        _await_proceed_converging(task, lvol, params)
    else:
        _await_cutover_proceed(task, params)
    task = _discard_spare_landing(task)
    params = task.function_params

    # Who freezes and who receives is resolved right before the freeze, on
    # every attempt: a member lost since the last pass is skipped, and one lost
    # DURING the freeze fails it -- the source paths are restored and the next
    # attempt resolves both sides again.
    src_exec, why = _cutover_source(lvol)
    if src_exec is None:
        _record(task, last_error=f"no source member to freeze on: {why}")
        raise TaskDefer(f"waiting for a source LVS leader ({why})")
    tgt_exec, why = _cutover_target(params, tgt_node)
    if tgt_exec is None:
        _record(task, last_error=f"no target member to receive on: {why}")
        raise TaskDefer(f"waiting for a settled target LVS leader ({why})")

    if params.get("direct_rounds"):
        # The rounds' deltas are in the clone itself: the final step sends
        # what was written since the last round's snapshot, so that round must
        # have arrived completely. The clone stays on its base copy.
        done, task = _round_done(task, lvol)
        params = task.function_params
        if not done:
            raise TaskDefer(f"waiting for round {params.get('shrink_round')} to "
                            f"arrive in the cutover clone before the freeze")
    elif params.get("early_prepared"):
        # The clone sits on the copy that was newest when it was built; the
        # final step re-chains it onto the copy of the last round, which is
        # what the source volume's delta is taken against.
        task = _rebase_on_last_round(task)
        params = task.function_params

    # Every host on the source must also be connected to the target before
    # the freeze: the flip leaves the source paths inaccessible, and a host
    # without a target controller would have no usable path (its CSI connects
    # the target within seconds of the clone's export).
    blocked = ns_host_guard.removal_blocked(
        lvol.nqn, ns_host_guard.volume_node_ids(lvol), _target_node_ids(params),
        f"cutover freeze of {lvol_id}")
    if blocked:
        _record(task, last_error=blocked)
        raise TaskDefer(blocked)

    # Marks the freeze as running: a plan cancel or a policy detach leaves a
    # freezing cutover alone (tasks_controller.cutover_is_freezing). Written
    # BEFORE the fence, and through the cancellation probe: a task canceled
    # in the meantime aborts here, with nothing fenced.
    task = _record(task, freeze_started_at=time.time())
    params = task.function_params

    try:
        with xfer_timing.phase("run_cutover", lvol=lvol_id):
            ok, err = replication_final_step.run_cutover(
                src_node, tgt_node, lvol,
                params["tgt_lvol_composite"], params["tgt_map_id"],
                params["tgt_snap_composite"],
                operation=params.get("operation", "replicate"),
                src_exec=src_exec, tgt_exec=tgt_exec,
                delta_base=(_direct_last_round(params) if params.get("direct_rounds")
                            else _clone_base_source(lvol, params)))
    except replication_final_step.CutoverUnreachable as e:
        _cutover_failed(task, str(e), transient=True)
    except RPCConnectionError as e:
        # Unreachable, or no answer within the timeout: waited out.
        _cutover_failed(task, str(e), transient=True)
    except Exception as e:
        # Anything else was answered, an RPC error included: it fails the
        # same way next time, and burns a retry.
        logger.exception(f"Cutover raised: {e}")
        _cutover_failed(task, str(e))

    if not ok:
        # run_cutover restored the source paths: nothing moved and the source
        # still serves. Recoverable -- go back to converging.
        _final_step_failed(task, err)

    if params.get("early_prepared"):
        _record_clone_base(params)
    _record_cutover_done(task)


def _suspend_endgame_for_target(task, lvol, tgt_node):
    """The target node is down before the cutover clone exists: after
    REPL_CUTOVER_TARGET_DOWN_GRACE_SEC, give the endgame up -- without
    burning an attempt and without a back-off -- and return the task.

    Bed bf29 R3b (2026-11-20): the target primary was shut down while a
    volume was in its endgame. The endgame waited for it (the clone is built
    through the target primary), and while it held the volume nothing
    replicated it: the endgame takes no snapshot while it waits, and the
    cadence snapshot and retention skip a volume in its endgame. No cycle
    completed for ~20 min (RPO 1280 s). The wait itself dates from feb45b996
    (2026-08-27), which made it a deferral instead of a burned retry, but
    left the endgame -- lvstore claim, round in flight -- in place for it.

    Giving it up drops the endgame's round state and releases the lvstore
    claim and the cluster's endgame slot, so the volume falls back to its
    ordinary cadence (snapshots + delta transfers to whichever target member
    leads, still under the migration space rules) and another volume can
    take the slot. The source write cap is lifted: the outage is not the
    volume's failure to converge, and may last long. The task stays: once the
    target is back, the catch-up gate lets it enter a fresh endgame.
    """
    params = task.function_params
    now = time.time()
    since = params.get("target_down_since")
    if not since:
        return _record(task, target_down_since=now)
    if now - since < constants.REPL_CUTOVER_TARGET_DOWN_GRACE_SEC:
        return task
    reason = (f"target node {tgt_node.get_id()[:8]} {tgt_node.status} for "
              f"{int(now - since)}s before the cutover clone exists")
    logger.warning("cutover for lvol %s: endgame suspended: %s; the volume replicates "
                   "on its ordinary cadence until the target is back",
                   lvol.get_id(), reason)
    xfer_timing.stamp("endgame_suspended_target_down", lvol=lvol.get_id(),
                      round=params.get("shrink_round"))
    task = _record(task, last_error=f"endgame suspended: {reason}")
    task = _discard_spare_landing(task) or task
    task = drop_params(task, *_ENDGAME_ROUND_PARAMS) or task
    _release_lvs_claim(task)
    _restore_source_throttle(task)
    # (the caller defers right away; the claim's release committed on its own)
    return task


def _prepare_early(task, lvol, src_node, tgt_node):
    """Build the cutover clone as the endgame starts (REPL_CUTOVER_EARLY_PREPARE).

    The clone and the LVolReplication record are what the operator's
    preconnect keys on; building them after the last round put the whole
    preconnect (21-101 s on bed bf12, 2026-11-03) between that round and the
    freeze, and every second of it into the frozen final step. Built here, the
    preconnect runs alongside the rounds. Without a replicated copy to build
    on yet, the clone is built after the rounds as before.
    """
    try:
        with xfer_timing.phase("prepare_cutover_early", lvol=lvol.get_id()):
            prepared = _prepare_cutover(task, lvol, src_node, tgt_node)
    except TaskRetry as e:
        logger.info("cutover for lvol %s: no early clone (%s); building it after "
                    "the rounds", lvol.get_id(), e)
        return task
    if prepared is None:
        raise TaskAbort("canceled while preparing cutover")
    return _record(prepared, early_prepared=True)


def _last_round_copy(params):
    """(copy id, copy bdev) of the last round's snapshot on the target, or
    (None, why)."""
    snap_id = params.get("shrink_snap_id")
    if not snap_id:
        return None, "no shrink round on record"
    try:
        copy_id = db.get_snapshot_by_id(snap_id).target_replicated_snap_uuid
    except KeyError:
        return None, f"shrink snapshot {snap_id} disappeared"
    if not copy_id:
        return None, f"shrink round {params.get('shrink_round')} is not replicated yet"
    try:
        return copy_id, db.get_snapshot_by_id(copy_id).snap_bdev
    except KeyError:
        return None, f"copy {copy_id} of shrink snapshot {snap_id} disappeared"


def _rebase_on_last_round(task):
    """Point the final step at the last round's copy; defer until it exists.

    The final step copies what was written since the source's newest snapshot,
    the last shrink snapshot, so the target must sit on that snapshot's copy
    -- never on an older one, whose missing rounds would read as holes.
    """
    copy_id, bdev = _last_round_copy(task.function_params)
    if copy_id is None:
        raise TaskDefer(f"waiting for the last round's copy: {bdev}")
    if task.function_params.get("tgt_snap_composite") == bdev:
        return task
    return _record(task, tgt_snap_composite=bdev, tgt_snap_id=copy_id)


def _record_clone_base(params):
    """The target volume now reads through the last round's copy: say so on
    its record (cloned_from_snap keeps that copy from being pruned under it)."""
    tgt_lvol_id = params.get("tgt_lvol_id")
    copy_id = params.get("tgt_snap_id")
    if not (tgt_lvol_id and copy_id):
        return
    try:
        copy = db.get_snapshot_by_id(copy_id)

        def _apply(lv):
            lv.cloned_from_snap = copy.get_id()
            lv.snapshot_name = copy.snap_bdev
        db.atomic_update(db.get_lvol_by_id(tgt_lvol_id), _apply)
    except Exception as e:                                # noqa: BLE001
        logger.error("Could not record %s as the base of cutover volume %s: %s",
                     copy_id, tgt_lvol_id, e)


def _await_proceed_converging(task, lvol, params):
    """_await_cutover_proceed for an early-prepared clone: keep converging.

    Waiting idle for the operator's signal lets the delta grow for as long as
    the preconnect takes. With the clone already built, the final step can
    sit on any later round's copy, so while the signal is outstanding another
    round runs each pass and the freeze starts from the freshest one.
    """
    try:
        _await_cutover_proceed(task, params)
    except TaskDefer:
        done, task = _round_done(task, lvol)
        if done:
            err, task = _take_round(task, lvol)
            if err:
                logger.warning("cutover for lvol %s: no round while waiting for "
                               "the preconnect: %s", lvol.get_id(), err)
            else:
                drop_params(task, "shrink_converged")
        raise


def _cutover_source(lvol):
    """The source member the freeze runs on, and why; (None, why).

    The freeze has to stop the IO where it is served, which is the lvstore's
    LEADER: the primary normally, the acting secondary or tertiary while the
    primary is down. Freezing a member that does not lead stops nothing. The
    first online member, in role order, that reports leadership wins -- the
    same rule the intra-cluster migration applies with active_source_node_id.
    """
    from simplyblock_core.controllers import lvol_controller
    skipped = []
    order = []
    for node_id in [lvol.node_id] + list(getattr(lvol, "nodes", None) or []):
        if node_id and node_id not in order:
            order.append(node_id)
    for node_id in order:
        try:
            node = db.get_storage_node_by_id(node_id)
        except KeyError:
            skipped.append(f"{node_id[:8]} unknown")
            continue
        if node.status != StorageNode.STATUS_ONLINE:
            skipped.append(f"{node_id[:8]} {node.status}")
            continue
        if not lvol_controller.is_node_leader(node, lvol.lvs_name):
            skipped.append(f"{node_id[:8]} not leader")
            continue
        return node, "; ".join(skipped)
    return None, "; ".join(skipped) or "no members"


def _cutover_target(params, tgt_node):
    """The target member that receives the final delta, and why; (None, why).

    The settled leader of the target lvstore -- the receive side of snapshot
    replication follows the same rule (snapshot_replication's start gate):
    the primary receives through its own transfer hub, an acting SECONDARY
    through its per-lvstore hub on the target lvstore
    (replication_final_step.receiving_hub). SPDK never demuxes hub IO on a
    TERTIARY, so while one leads the cutover waits; the source keeps serving.
    """
    from simplyblock_core.services import snapshot_replication
    tgt_lvol = None
    tgt_lvol_id = params.get("tgt_lvol_id")
    if not tgt_lvol_id and params.get("replication_id"):
        try:
            rep = db.get_lvol_replication_by_id(params["replication_id"])
            tgt_lvol_id = rep.target_lvol.get_id() if rep.target_lvol else ""
        except KeyError:
            tgt_lvol_id = ""
    if tgt_lvol_id:
        try:
            tgt_lvol = db.get_lvol_by_id(tgt_lvol_id)
        except KeyError:
            tgt_lvol = None
    if tgt_lvol is None:
        # An older task without the clone on record: only the primary is known.
        if tgt_node.status == StorageNode.STATUS_ONLINE:
            return tgt_node, ""
        return None, f"target primary {tgt_node.get_id()[:8]} is {tgt_node.status}"
    leader, why = snapshot_replication._stable_target_leader(tgt_lvol)
    if leader is None:
        return None, why
    if leader.get_id() not in (tgt_node.get_id(), tgt_node.secondary_node_id):
        return None, (f"target lvstore is led by its tertiary {leader.get_id()[:8]}, "
                      f"which cannot receive a transfer")
    return leader, ""


def _replication_lag_sec(lvol):
    """How far the target is behind: age of the newest REPLICATED snapshot.

    Returns None when no internal snapshot with target_replicated_snap_uuid
    exists for this volume in the current source→target direction.  The caller
    treats None as "no measurement available" and proceeds rather than blocking:
    this happens legitimately on failback pairs that have not yet completed
    their first reverse-direction replication cycle.

    Measuring lag from ordinary cadence replication costs nothing: the
    alternative (taking rounds to find out how fast a round is) adds snapshot
    and transfer load to a cluster that is still catching up, which is
    precisely when it can least afford it.
    """
    newest = None
    try:
        snaps = db.get_snapshots_by_node_id(lvol.node_id)
    except Exception as e:                                # noqa: BLE001
        logger.warning("Cannot read snapshots of %s to measure replication lag: %s",
                       lvol.get_id(), e)
        return None
    for s in snaps:
        if (s.lvol.get_id() == lvol.get_id()
                and s.snap_type == SnapShot.TYPE_INTERNAL
                and getattr(s, "target_replicated_snap_uuid", "")
                and (newest is None or s.created_at > newest.created_at)):
            newest = s
    if newest is None:
        return None
    return max(0.0, time.time() - float(newest.created_at))


def _prune_gate(task, lvol):
    """Between cutover attempts the volume is first pruned to ONE replicated
    snapshot pair; returns the task, raises TaskDefer while pruning runs.

    During an attempt pruning runs alongside the rounds and nothing waits for
    it (snapshot_replication.prune_async). A failed or abandoned attempt
    leaves every round snapshot behind, on both clusters; the next endgame
    would add its rounds on top. bf16 (2026-11-07): one volume went from 28 to
    15 to 20 replicated snapshots across three attempts, its target chain
    passed the page-copy limit and every landing write became a full 2 MiB
    copy. So the next endgame starts only once what existed when this gate
    opened is down to one; snapshots replicated since (the cadence keeps
    running) are pruned alongside as usual.
    """
    from simplyblock_core.services import snapshot_replication
    params = task.function_params
    since = params.get("prune_gate_since")
    if since is None:
        since = time.time()
        task = _record(task, prune_gate_since=since)
    old = [s for s in _volume_snapshots(lvol)
           if getattr(s, "target_replicated_snap_uuid", "")
           and s.status == SnapShot.STATUS_ONLINE
           and float(s.created_at) <= float(since)]
    if len(old) <= 1:
        return drop_params(task, "prune_gate_since") or task
    snapshot_replication.prune_async(lvol, keep=1)
    xfer_timing.stamp("prune_gate_wait", lvol=lvol.get_id(), left=len(old))
    raise TaskDefer(f"between cutover attempts: pruning to one replicated snapshot "
                    f"({len(old)} left)")


def _volume_snapshots(lvol):
    """The volume's internal snapshots, oldest first; [] when unreadable."""
    try:
        snaps = db.get_snapshots_by_node_id(lvol.node_id)
    except Exception as e:                                # noqa: BLE001
        logger.warning("Cannot read snapshots of %s: %s", lvol.get_id(), e)
        return []
    own = [s for s in snaps
           if s.lvol.get_id() == lvol.get_id() and s.snap_type == SnapShot.TYPE_INTERNAL]
    return sorted(own, key=lambda s: float(s.created_at))


def _endgame_backlog_bytes(lvol):
    """(bytes the target is behind, "") when the volume keeps up, else (None, why).

    The lag gate measures time: the age of the newest replicated snapshot. A
    volume written gigabytes per cadence interval never gets under it -- each
    cadence transfer alone takes minutes -- although its replication keeps
    pace (bf14, 2026-11-06: RPO 100-400 s for five of eight volumes, which
    never entered the endgame in two hours). What the endgame has to move is
    bytes: the snapshot still in flight, if any, plus what the live volume
    wrote since the newest snapshot. "Keeps up" means at most one snapshot
    is outstanding; a queue of them is a volume falling behind, which the
    endgame cannot fix and would only hold the lvstore through. Byte counts
    are the source leader's dirty-page counts (bdev_lvol_dirty_bitmap_info);
    a volume or snapshot without a complete count means "unknown" -- closed.
    """
    own = _volume_snapshots(lvol)
    replicated = [s for s in own if getattr(s, "target_replicated_snap_uuid", "")]
    if not replicated:
        return None, "nothing replicated yet"
    newest = replicated[-1]
    outstanding = [s for s in own if float(s.created_at) > float(newest.created_at)]
    if len(outstanding) > 1:
        return None, f"{len(outstanding)} snapshots not replicated yet (falling behind)"
    leader, why = _cutover_source(lvol)
    if leader is None:
        return None, f"no source leader to ask ({why})"
    try:
        rpc = leader.rpc_client(timeout=constants.REPL_FINAL_DELTA_COUNTS_TIMEOUT_SEC, retry=0)
        total = 0
        for bdev in [s.snap_bdev for s in outstanding] + [lvol.top_bdev]:
            info = rpc.bdev_lvol_dirty_bitmap_info(bdev)
            if not (isinstance(info, dict) and info.get("tracking") and info.get("complete")):
                return None, f"no complete dirty count for {bdev}"
            total += int(info.get("dirty_bytes") or 0)
    except Exception as e:                                # noqa: BLE001
        return None, f"dirty counts unavailable: {e}"
    return total, ""


def _clone_base_source(lvol, params):
    """The SOURCE snapshot whose copy the cutover clone sits on, or None.

    That is what the final step's delta is computed against (partial_base).
    None -- an older task without tgt_snap_id, a copy no source snapshot
    claims -- sends the final step in whole clusters, as before.
    """
    copy_id = params.get("tgt_snap_id")
    if not copy_id:
        return None
    for s in reversed(_volume_snapshots(lvol)):
        if getattr(s, "target_replicated_snap_uuid", "") == copy_id:
            return s
    return None


def _take_shrink_snapshot(task, lvol, direct=False):
    """Snapshot the source and record it as the round in flight.

    *direct*: a round sent straight into the cutover clone
    (REPL_CUTOVER_DIRECT_ROUNDS): the snapshot gets no replication task of
    its own and a name of its own kind (DIRECT_ROUND_PREFIX).
    """
    from simplyblock_core.controllers import replication_delta
    params = task.function_params
    # The gap since the previous round finished: dead time between a round
    # completing and the next snapshot existing is pure added delta.
    xfer_timing.gap("round_gap_to_next_snapshot",
                    params.get("shrink_round_done_at"), lvol=lvol.get_id(),
                    round=params.get("shrink_round", 0))
    name = params.get("next_shrink_snap_name") or _new_shrink_snap_name(direct)
    if direct != name.startswith(DIRECT_ROUND_PREFIX):
        # The landing volume pre-staged under the old name would never be
        # adopted (bf29: three 10 GiB REP_repl_round_* left on cluster A).
        _discard_landing_named(name, lvol.get_id(), task.cluster_id)
        name = _new_shrink_snap_name(direct)
    # The pre-recorded name may already exist: an earlier pass created the
    # snapshot but did not get to record it (bf17, 2026-11-08: "Snapshot name
    # must be unique" on every retry, attempts 7/8). The volume's own snapshot
    # by that name, online, IS this round's snapshot; anything else gets a
    # fresh name.
    existing = [x for x in _volume_snapshots(lvol) if getattr(x, "snap_name", "") == name]
    if existing and existing[0].status == SnapShot.STATUS_ONLINE:
        logger.info("cutover for lvol %s: adopting the existing shrink snapshot %s (%s)",
                    lvol.get_id(), existing[0].get_id(), name)
        new_snap, err = existing[0].get_id(), None
    else:
        if existing:
            _discard_landing_named(name, lvol.get_id(), task.cluster_id)
            name = _new_shrink_snap_name(direct)
        with xfer_timing.phase("take_shrink_snapshot", lvol=lvol.get_id(),
                               round=params.get("shrink_round", 0) + 1):
            new_snap, err = replication_delta.add_snapshot(
                lvol, name, snap_type=SnapShot.TYPE_INTERNAL,
                **({"replicate": False} if direct else {}))
        if err and "must be unique" in str(err):
            # taken by something not ours: next pass uses a fresh name, and
            # what was pre-staged for this one is never adopted
            _discard_landing_named(name, lvol.get_id(), task.cluster_id)
            task = _record(task, next_shrink_snap_name=_new_shrink_snap_name(direct))
    if err:
        # Three values like the success path: every caller unpacks three, and
        # the two-value return crashed the pass instead of retrying it -- and
        # nothing logged why (bf17, 2026-11-08: one volume's attempts went to
        # 4/8 on "not enough values to unpack" within minutes).
        msg = f"shrink round {params.get('shrink_round', 0) + 1} snapshot failed: {err}"
        logger.warning("cutover for lvol %s: %s", lvol.get_id(), msg)
        return None, msg, task
    # Name the NEXT round's snapshot now: the replication runner creates that
    # round's landing volume (REP_<name>) while this round transfers
    # (snapshot_replication._prestage_next_landing), so the next round adopts
    # it instead of creating one on its critical path.
    task = _record(task, shrink_round=params.get("shrink_round", 0) + 1,
                   shrink_snap_id=new_snap, shrink_started_at=time.time(),
                   next_shrink_snap_name=_new_shrink_snap_name(direct))
    return new_snap, None, task


def _new_shrink_snap_name(direct=False):
    return f"{DIRECT_ROUND_PREFIX if direct else 'repl_commit_'}{uuid_lib.uuid4()}"


# ---- direct rounds (REPL_CUTOVER_DIRECT_ROUNDS) ------------------------------ #
# A round replicated the ordinary way lands in a landing volume whose touched
# clusters the target then completes from the base, 2 MiB each, before the
# round counts as done. A randomly written volume touches nearly every cluster
# however little it writes: bf18 (2026-11-09) merged 9.2-9.8 GB per round of
# a 10 GiB volume, 35-44 s, at a 4 MB/s source cap -- a floor under every
# round that no throttle lowers. Direct rounds send each round snapshot's
# dirty pages straight into the cutover clone, as the final step does
# (cow_landing: a partial cluster is CoW'd from the clone's base by page
# copy, no merge). The final step then sends what was written since the last
# round. The round snapshots are never replicated themselves.

DIRECT_ROUND_PREFIX = "repl_round_"


def _direct_rounds_wanted(params):
    """Whether this cutover's endgames should try direct rounds at all:
    enabled, a replication (not a migration of a different kind), and not
    found impossible for this task before (direct_unsupported outlives the
    endgame)."""
    return bool(constants.REPL_CUTOVER_DIRECT_ROUNDS
                and params.get("operation", "replicate") == "replicate"
                and not params.get("direct_unsupported"))


def _direct_mode_possible(lvol, params):
    """Whether this endgame's rounds can go straight into the cutover clone:
    the clone exists (early prepare) and the source snapshot whose copy it
    sits on is known -- the first round's delta is taken against it."""
    if not _direct_rounds_wanted(params):
        return False
    if not (params.get("early_prepared") and params.get("tgt_lvol_composite")
            and params.get("tgt_map_id") is not None):
        return False
    return _clone_base_source(lvol, params) is not None


def _direct_round_base(lvol, params):
    """The source snapshot the round in flight is a delta against: the last
    round that arrived in the clone, or the clone's own base for the first."""
    done = params.get("direct_done_snap")
    if done:
        try:
            return db.get_snapshot_by_id(done)
        except KeyError:
            return None
    return _clone_base_source(lvol, params)


def _direct_last_round(params):
    """The last round's snapshot: the final step's delta base."""
    try:
        return db.get_snapshot_by_id(params.get("shrink_snap_id") or "")
    except KeyError:
        return None


def _round_snapshot_hold(task, lvol):
    """``(why, task)``: why the next round snapshot must wait, or "".

    Rules 2 and 3 of simplyblock_core/migration_space.py (bed bf29,
    2026-11-20: five endgames' round snapshots pinned ~440 MB/s of
    overwritten data and filled the source cluster):

    * Rule 2 -- no new round snapshot while one of the volume's snapshots is
      still being deleted: rounds then go only as fast as their predecessors
      are released, instead of stacking pending deletions. A deletion still
      pending after REPL_ENDGAME_DELETION_WAIT_MAX_SEC is set aside (logged)
      and no longer waited for; any newer one is.
    * Rule 3 -- no new round snapshot while the source cluster's free space
      is under the headroom the snapshot needs (migration_space.space_hold).

    Only this migration's snapshots wait; client IO is never held. The wait
    is bounded by the endgame's shrink deadline like any other: an endgame
    that cannot snapshot is abandoned, releasing its slot and lvstore.
    """
    params = task.function_params
    now = time.time()
    lvol_id = lvol.get_id()
    nxt = params.get("shrink_round", 0) + 1

    # ---- rule 2: the volume's earlier deletions have completed ----------- #
    ignored = set(params.get("deletion_ignored") or ())
    pending = [s for s in migration_space.deletions_pending(db, lvol) if s not in ignored]
    if pending:
        since = params.get("deletion_wait_since") or now
        if not params.get("deletion_wait_since"):
            task = _record(task, deletion_wait_since=since)
        waited = now - since
        if waited < constants.REPL_ENDGAME_DELETION_WAIT_MAX_SEC:
            xfer_timing.stamp("round_waits_deletion", lvol=lvol_id, round=nxt,
                              n=len(pending))
            return (f"round {nxt} snapshot waits for {len(pending)} deletion(s) of "
                    f"the volume's snapshots to complete "
                    f"({', '.join(p[:8] for p in pending)})"), task
        logger.warning("cutover for lvol %s: snapshot deletion(s) %s still pending after "
                       "%ds; no longer waiting for them before round %d",
                       lvol_id, ", ".join(pending), int(waited), nxt)
        task = _record(task, deletion_ignored=sorted(ignored | set(pending)))
        task = drop_params(task, "deletion_wait_since") or task
    elif params.get("deletion_wait_since"):
        logger.info("cutover for lvol %s: snapshot deletions completed after %ds; "
                    "taking round %d", lvol_id, int(now - params["deletion_wait_since"]), nxt)
        task = drop_params(task, "deletion_wait_since") or task
    params = task.function_params

    # ---- rule 3: free space on the source cluster ------------------------ #
    cluster_id = migration_space.source_cluster_id(db, lvol, task.cluster_id)
    unknown_since = params.get("space_unknown_since", 0) or 0
    why, new_unknown = migration_space.space_hold(db, lvol, cluster_id, unknown_since, now)
    if new_unknown != unknown_since:
        task = (_record(task, space_unknown_since=new_unknown) if new_unknown
                else drop_params(task, "space_unknown_since") or task)
    if why:
        if not params.get("space_low_since"):
            logger.warning("cutover for lvol %s: %s", lvol_id, why)
            migration_space.space_low_event(lvol, why)
            task = _record(task, space_low_since=now)
        xfer_timing.stamp("round_waits_space", lvol=lvol_id, round=nxt)
        return why, task
    if params.get("space_low_since"):
        logger.info("cutover for lvol %s: source space recovered after %ds; taking "
                    "round %d", lvol_id, int(now - params["space_low_since"]), nxt)
        task = drop_params(task, "space_low_since") or task
    return "", task


def _take_round(task, lvol):
    """Take the next round's snapshot and, with direct rounds, send it into
    the cutover clone; (error, task). Direct or not is decided once per
    endgame, at its first round: a clone holding direct rounds is never
    rebased onto ordinary rounds' copies.

    The snapshot waits (an error, so the caller defers) while the volume's
    earlier deletions are pending or the source is short of space
    (_round_snapshot_hold)."""
    held, task = _round_snapshot_hold(task, lvol)
    if held:
        return held, task
    params = task.function_params
    if "direct_rounds" not in params:
        direct = _direct_mode_possible(lvol, params)
        if not direct and params.get("early_for_direct"):
            # a clone built only for direct rounds is never rebased onto an
            # ordinary round's copy: this task goes on without direct rounds
            # discard the clone with it, or the next attempt finds it again
            task = _record(task, direct_unsupported=True)
            task = _abandon_prepared_cutover(task)
            _abandon_endgame(task, lvol, "the clone was prepared for direct rounds, "
                                         "but this endgame cannot run them")
        task = _record(task, direct_rounds=direct)
        params = task.function_params
        # say which mode the endgame runs in: a silent fallback hid that bf19
        # never ran a direct round
        logger.info("cutover for lvol %s: endgame rounds %s", lvol.get_id(),
                    f"go straight into the cutover clone {params.get('tgt_lvol_composite')}"
                    if direct else
                    "replicate into landing volumes ("
                    + ("direct rounds off" if not constants.REPL_CUTOVER_DIRECT_ROUNDS
                       else "direct rounds unsupported for this task"
                       if params.get("direct_unsupported")
                       else "no early-prepared clone" if not params.get("early_prepared")
                       else "the clone's base copy is unknown") + ")")
        xfer_timing.stamp("endgame_mode", lvol=lvol.get_id(), direct=1 if direct else 0)
    if not params.get("direct_rounds"):
        _, err, task = _take_shrink_snapshot(task, lvol)
        return err, task
    new_snap, err, task = _take_shrink_snapshot(task, lvol, direct=True)
    if err:
        return err, task
    # direct_rounds_used outlives the endgame's params: whatever ends this
    # attempt, its round snapshots must not be left unreplicated
    ids = list(task.function_params.get("direct_round_ids") or [])
    if new_snap and new_snap not in ids:
        ids.append(new_snap)
    task = _record(task, direct_submits=0, direct_xfer_node="", direct_rounds_used=True,
                   direct_round_ids=ids)
    err, task = _submit_direct_round(task, lvol)
    if err:
        # the snapshot exists; the next pass sends it (_direct_round_done)
        logger.warning("cutover for lvol %s: round %s not sent yet: %s", lvol.get_id(),
                       task.function_params.get("shrink_round"), err)
    task = _drop_superseded_rounds(task, lvol, new_snap)
    return None, task


def _drop_superseded_rounds(task, lvol, in_flight=None):
    """Delete this endgame's direct-round snapshots that nothing needs any
    more; returns the task.

    A direct round arrives in the cutover clone and the next round is a delta
    against it, so only two round snapshots are of use: the last one that
    arrived (the next round's base, and the final step's if this is the last
    round) and the one in flight. Every older one only pins what was written
    since it was taken, on the source. Held until the cutover, they filled
    bed bf24 (2026-11-14): endgames that did not converge took 10-13 rounds
    each, 30 s apart, five volumes in parallel. Under random overwrites every
    round touches nearly every cluster, so each held round pinned about the
    whole 10 GiB volume. The source cluster went from 36% to 88% in 15 minutes
    (17 -> 63 snapshots), three devices filled up and client writes failed
    with EIO.

    Deleting one merges it into its successor, which has arrived already and
    is not transferring (the round in flight is the successor's successor).
    The copy in flight reads only its own clusters, so the merge does not
    change what it sends. A delete that is refused now is tried again after
    the next round. Whatever is left over goes with the rest after the
    cutover (_delete_direct_rounds), or replicates the ordinary way if the
    endgame gives up (_requeue_direct_rounds).
    """
    params = task.function_params or {}
    ids = list(params.get("direct_round_ids") or [])
    keep = {params.get("direct_done_snap"), params.get("shrink_snap_id"), in_flight}
    superseded = [i for i in ids if i and i not in keep]
    if not superseded:
        return task
    base = _clone_base_source(lvol, params)
    if base is not None:
        keep.add(base.get_id())
        superseded = [i for i in superseded if i not in keep]
        if not superseded:
            return task
    from simplyblock_core.controllers import snapshot_controller
    dropped = []
    for snap_id in superseded:
        try:
            snap = db.get_snapshot_by_id(snap_id)
        except KeyError:
            dropped.append(snap_id)                       # gone already
            continue
        if snap.status == SnapShot.STATUS_IN_DELETION:
            dropped.append(snap_id)
            continue
        try:
            ok = snapshot_controller.delete(snap_id)
        except Exception as e:                            # noqa: BLE001
            ok = False
            logger.warning("cutover for lvol %s: superseded round snapshot %s not deleted: %s",
                           lvol.get_id(), snap_id, e)
        if ok:
            dropped.append(snap_id)
    if not dropped:
        return task
    logger.info("cutover for lvol %s: deleted %d superseded round snapshot(s) (%s); "
                "keeping %s", lvol.get_id(), len(dropped), ", ".join(dropped),
                ", ".join(sorted(k for k in keep if k)))
    xfer_timing.stamp("direct_rounds_dropped", lvol=lvol.get_id(), n=len(dropped),
                      round=params.get("shrink_round"))
    return _record(task, direct_round_ids=[i for i in ids if i not in dropped])


def _submit_direct_round(task, lvol):
    """Start sending the round in flight into the cutover clone; (error, task)."""
    from simplyblock_core.controllers import replication_delta
    from simplyblock_core.services import replication_final_step, snapshot_replication
    params = task.function_params
    rnd = params.get("shrink_round")
    try:
        snap = db.get_snapshot_by_id(params.get("shrink_snap_id") or "")
    except KeyError:
        return f"round {rnd} snapshot {params.get('shrink_snap_id')} disappeared", task
    base = _direct_round_base(lvol, params)
    if base is None:
        return f"the base of round {rnd} is gone", task
    src_exec, why = _cutover_source(lvol)
    if src_exec is None:
        return f"no source member to send round {rnd} from: {why}", task
    try:
        tgt_node = db.get_storage_node_by_id(params["tgt_node_id"])
    except KeyError as e:
        return f"target node not found: {e}", task
    tgt_exec, why = _cutover_target(params, tgt_node)
    if tgt_exec is None:
        return f"no target member to receive round {rnd}: {why}", task
    src_rpc = src_exec.rpc_client()
    try:
        _ctrl, hub_bdev, err = replication_final_step.ensure_hub_attached(src_rpc, tgt_exec, tgt_node)
    except Exception as e:                                # noqa: BLE001
        hub_bdev, err = None, str(e)
    if err:
        return f"transfer hub for round {rnd}: {err}", task
    ok, why = replication_delta.delta_basis(base, snap, src_exec.get_id())
    partial_base = int(base.blobid) if ok and getattr(base, "blobid", 0) else 0
    if not partial_base:
        # whole clusters into the clone are exact, only slower
        logger.info("cutover for lvol %s: round %s in whole clusters: %s", lvol.get_id(),
                    rnd, why or f"base {base.get_id()} has no blob id")
    read_class = (constants.QOS_REPLICATION_WIRE_CLASS
                  if snapshot_replication._replication_class_on(snap.cluster_id) else 0)
    xfer = dict(name=snap.snap_bdev, offset=0,
                batch_size=constants.REPL_XFER_PARTIAL_BATCH, bdev_name=hub_bdev,
                operation="replicate", lvol_id=params["tgt_map_id"],
                priority_class=read_class, dest_clone=True)
    try:
        try:
            src_rpc.bdev_lvol_transfer(allow_partial=bool(partial_base),
                                       partial_base=partial_base, **xfer)
        except RPCRemoteError as e:
            if not (partial_base and transfer_base_unreachable(e)):
                raise
            # simplyblock/spdk#108: the round's base is not reachable from its
            # snapshot through snapshots open on the source; SPDK sent nothing.
            # The same delta would be refused on every resubmit: send the
            # round in whole clusters now.
            logger.warning("cutover for lvol %s: SPDK refused round %s's delta against "
                           "base %#x (not reachable through open snapshots: %s); "
                           "sending it in whole clusters", lvol.get_id(), rnd,
                           partial_base, e)
            snapshot_replication._full_send_event(lvol, f"cutover round {rnd}", partial_base, e)
            partial_base = 0
            src_rpc.bdev_lvol_transfer(allow_partial=False, partial_base=0, **xfer)
    except RPCRemoteError as e:
        if "decode" in str(e):
            return None, _direct_unsupported(task, lvol, snap, e)
        return f"round {rnd} transfer did not start: {e}", task
    except Exception as e:                                # noqa: BLE001
        return f"round {rnd} transfer did not start: {e}", task
    xfer_timing.stamp("direct_round_submit", lvol=lvol.get_id(), snap=snap.get_id(),
                      round=rnd, delta=1 if partial_base else 0)
    task = _record(task, direct_xfer_node=src_exec.get_id(),
                   direct_submits=int(params.get("direct_submits") or 0) + 1)
    return None, task


def _direct_unsupported(task, lvol, snap, err):
    """The source SPDK cannot send into a clone (no dest_clone): this endgame
    goes on with ordinary rounds, the clone is rebased before the freeze as
    usual, and the round's snapshot replicates the ordinary way. Only while
    nothing reached the clone yet: one that holds direct rounds cannot be
    rebased, so that endgame is abandoned (a member with an older SPDK took
    over in between)."""
    from simplyblock_core.controllers import tasks_controller
    if task.function_params.get("direct_done_snap"):
        _abandon_endgame(task, lvol, f"the source SPDK no longer sends rounds into the "
                                     f"cutover clone ({err})")
    if task.function_params.get("early_for_direct"):
        # the clone was built only for direct rounds and must not be rebased:
        # give it up; the next attempt runs ordinary rounds without it (the
        # abandon re-queues this round's snapshot: _requeue_direct_rounds)
        task = _record(task, direct_unsupported=True)
        task = _abandon_prepared_cutover(task)
        _abandon_endgame(task, lvol, f"the source SPDK cannot send rounds into the "
                                     f"cutover clone ({err})")
    logger.warning("cutover for lvol %s: the source SPDK cannot send rounds into the "
                   "cutover clone (%s); ordinary rounds for this endgame",
                   lvol.get_id(), err)
    tasks_controller.add_snapshot_replication_task(snap.cluster_id, snap.lvol.node_id,
                                                   snap.get_id())
    return _record(task, direct_rounds=False)


def _direct_round_done(task, lvol):
    """(True | False | None, task): whether the round in flight arrived in the
    clone; None when its snapshot disappeared. A transfer that failed or never
    ran is sent again, REPL_CUTOVER_DIRECT_ROUND_SUBMITS times at most; then
    the endgame is abandoned."""
    params = task.function_params
    snap_id = params.get("shrink_snap_id")
    if snap_id and params.get("direct_done_snap") == snap_id:
        return True, task
    try:
        snap = db.get_snapshot_by_id(snap_id or "")
    except KeyError:
        return None, task
    node_id = params.get("direct_xfer_node")
    state = "not started"
    if node_id:
        try:
            node = db.get_storage_node_by_id(node_id)
            st = node.rpc_client(timeout=5, retry=1).bdev_lvol_transfer_stat(snap.snap_bdev) or {}
        except Exception as e:                            # noqa: BLE001
            logger.warning("cutover for lvol %s: round %s transfer state unreadable: %s",
                           lvol.get_id(), params.get("shrink_round"), e)
            return False, task
        state = str(st.get("transfer_state"))
        if state == "Done":
            landed_before = params.get("direct_done_snap")
            task = _record(task, direct_done_snap=snap_id)
            _drop_landed_round(lvol, landed_before, snap_id)
            return True, task
        if state == "In progress":
            return False, task
    if int(params.get("direct_submits") or 0) >= constants.REPL_CUTOVER_DIRECT_ROUND_SUBMITS:
        _abandon_endgame(task, lvol, f"round {params.get('shrink_round')} could not be sent "
                                     f"into the cutover clone ({state})")
    logger.warning("cutover for lvol %s: round %s transfer %s; sending it again",
                   lvol.get_id(), params.get("shrink_round"), state)
    err, task = _submit_direct_round(task, lvol)
    if err:
        logger.warning("cutover for lvol %s: %s", lvol.get_id(), err)
    return False, task


def _round_done(task, lvol):
    """(True | False | None, task) for the round in flight, either kind."""
    if task.function_params.get("direct_rounds"):
        return _direct_round_done(task, lvol)
    return _shrink_round_done(task.function_params.get("shrink_snap_id")), task


def _direct_round_snapshots(lvol_id):
    """The volume's direct-round snapshots that never replicated."""
    try:
        lvol = db.get_lvol_by_id(lvol_id or "")
    except KeyError:
        return []
    return [s for s in _volume_snapshots(lvol)
            if (getattr(s, "snap_name", "") or "").startswith(DIRECT_ROUND_PREFIX)
            and not getattr(s, "target_replicated_snap_uuid", "")
            and s.status == SnapShot.STATUS_ONLINE]


def _drop_landed_round(lvol, landed_before, landed_now):
    """Delete the round that landed before *landed_now*: once a round is in the
    clone, the one before it serves nothing. The next round's delta base is
    *landed_now* (_direct_round_base), and the delete swap-merges the older
    round INTO it -- below that base, so no later round's delta changes, and
    the surviving snapshot keeps its blob. The first round's base is the
    clone's base copy (not a round) and is never deleted here.

    bf23 (2026-11-11): rounds were kept until the endgame ended; an endgame
    runs up to REPL_CUTOVER_MAX_SHRINK_ROUNDS of them, every one pinning what
    the volume rewrote since the round before, and attempts that failed while
    the target cluster had a node down stacked theirs on top: cluster A held
    ~50 round snapshots, chains 8-10 deep, and went read-only (all devices
    cannot_allocate) under heavy rewrite load."""
    if not landed_before or landed_before == landed_now:
        return
    try:
        snap = db.get_snapshot_by_id(landed_before)
    except KeyError:
        return
    if not (snap.snap_name or "").startswith(DIRECT_ROUND_PREFIX) \
            or snap.target_replicated_snap_uuid \
            or snap.status != SnapShot.STATUS_ONLINE:
        return
    from simplyblock_core.controllers import snapshot_controller
    try:
        if snapshot_controller.delete(landed_before):
            logger.info("cutover for lvol %s: round snapshot %s superseded by %s; deleted",
                        lvol.get_id(), landed_before, landed_now)
    except Exception as e:                                # noqa: BLE001
        # best effort: the endgame's end deletes whatever is left
        logger.warning("cutover for lvol %s: could not delete superseded round "
                       "snapshot %s: %s", lvol.get_id(), landed_before, e)


def _requeue_direct_rounds(task):
    """An endgame that ends without a cutover leaves its direct rounds'
    snapshots on the source, sent only into the clone it discards. They are
    deleted, not replicated: each delete swap-merges a round into its
    successor, the newest into the live volume, so their data stays in the
    volume and the next ordinary cadence snapshot carries it, as a delta
    against the last snapshot that did replicate (the clone's base copy).

    Until bf23 they were each queued for ordinary replication. A failed
    attempt so left up to REPL_CUTOVER_MAX_SHRINK_ROUNDS snapshots that had to
    replicate one by one before the next endgame, and every further failed
    attempt (a target node down) stacked another set on top: the source
    cluster filled up and went read-only (2026-11-11, R3). Deleted, they
    neither pin space nor close the backlog gate."""
    _delete_direct_rounds(task)


def _delete_direct_rounds(task):
    """After the cutover the direct rounds' snapshots serve nothing."""
    from simplyblock_core.controllers import snapshot_controller
    if not (task.function_params or {}).get("direct_rounds_used"):
        return
    for s in _direct_round_snapshots(task.function_params.get("lvol_id")):
        try:
            snapshot_controller.delete(s.get_id())
        except Exception as e:                            # noqa: BLE001
            logger.error("Could not delete round snapshot %s: %s", s.get_id(), e)
    drop_params(task, "direct_rounds_used")


def _discard_cadence_spare(lvol_id):
    """Delete the cadence spare landing volume of *lvol_id* (replication_spare)."""
    if not lvol_id:
        return
    try:
        from simplyblock_core import replication_spare
        replication_spare.discard(lvol_id)
    except Exception as e:                                # noqa: BLE001
        logger.warning("Could not discard the cadence spare of %s: %s", lvol_id, e)


def _discard_spare_landing(task):
    """Delete the landing volume pre-staged for a round that will not run.

    The convergence names its next snapshot ahead of time and the replication
    runner creates that round's landing volume early; once the rounds are
    over, that volume is unused. The name is dropped from the task FIRST, so a
    pre-stage racing with this sees it gone and deletes its own volume.
    Best effort: a landing volume that survives this is an internal volume
    without a transfer, which nothing else reclaims, so say so loudly.
    """
    # The cadence spare of the volume (replication_spare) is idle too once the
    # rounds are over: the volume cuts over or gives up, either way no cadence
    # snapshot of it lands here again.
    _discard_cadence_spare((task.function_params or {}).get("lvol_id"))
    try:
        # The caller's copy may predate the rounds _shrink_step just ran.
        name = (db.get_task_by_id(task.uuid).function_params or {}).get(
            "next_shrink_snap_name")
    except Exception:                                     # noqa: BLE001
        name = (task.function_params or {}).get("next_shrink_snap_name")
    if not name:
        return task
    task = drop_params(task, "next_shrink_snap_name") or task
    _discard_landing_named(name, (task.function_params or {}).get("lvol_id"),
                           task.cluster_id)
    return task


def _landing_in_transfer(landing_id, cluster_id):
    """True when a live replication task transfers into *landing_id*, or when
    that cannot be ruled out (the task table is unreadable)."""
    try:
        tasks = db.get_job_tasks(cluster_id)
    except Exception as e:                                # noqa: BLE001
        logger.warning("Cannot read tasks to check landing volume %s: %s", landing_id, e)
        return True
    for t in tasks:
        if (t.function_name == JobSchedule.FN_SNAPSHOT_REPLICATION
                and t.status != JobSchedule.STATUS_DONE and not t.canceled
                and (t.function_params or {}).get("remote_lvol_id") == landing_id):
            return True
    return False


def _discard_landing_named(name, lvol_id, cluster_id):
    """Delete the landing volume pre-staged for round snapshot *name*
    (REP_<name>, snapshot_replication._prestage_next_landing) when that name
    will not be used: it exists, is online and no transfer lands in it.

    Nothing else reclaims such a volume: bed bf29 (2026-11-20) left three
    10 GiB REP_repl_round_* landing volumes on cluster A for good. Best
    effort, logged loudly when it fails."""
    if not name:
        return
    rep_name = f"REP_{name}"
    try:
        spare = db.get_lvol_by_name(rep_name)
    except KeyError:
        return
    except Exception as e:                                # noqa: BLE001
        logger.error("Could not look up the spare landing volume %s: %s", rep_name, e)
        return
    if spare.status != LVol.STATUS_ONLINE:
        return
    if _landing_in_transfer(spare.get_id(), cluster_id):
        logger.info("cutover for lvol %s: pre-staged landing volume %s is in use by a "
                    "transfer; kept", lvol_id, rep_name)
        return
    try:
        from simplyblock_core.controllers import lvol_controller
        logger.info("cutover for lvol %s: deleting the unused pre-staged landing "
                    "volume %s", lvol_id, rep_name)
        lvol_controller.delete_lvol(spare, force_delete=True)
    except Exception as e:                                # noqa: BLE001
        logger.error("Could not delete the unused pre-staged landing volume %s "
                     "(%s): %s", rep_name, spare.get_id(), e)


def _shrink_round_done(snap_id):
    """True once the round's snapshot is replicated AND chained on the target.

    target_replicated_snap_uuid is set at replicate-finish, after the target
    copy is chained and converted -- replicated and usable in one signal.
    """
    try:
        return bool(db.get_snapshot_by_id(snap_id).target_replicated_snap_uuid)
    except KeyError:
        return None                                  # disappeared


def _inline_window(last_round_secs):
    """How long a pass may poll inline, given the last round's transfer time.

    The runner is single-threaded, so a flat multi-minute budget would stall
    every other volume's cutover behind this one. Scaling to the last round
    keeps the loop inline exactly where it matters -- near convergence, where
    the next snapshot must follow within milliseconds -- and yields early when
    rounds are still long, which is where yielding costs nothing because the
    freeze is far away regardless.

    The floor is REPL_CUTOVER_MIN_INLINE_SEC rather than zero because yielding
    hands the round back to the pass loop, and being picked up again costs far
    more than the poll it replaces: the requirement is that NO time is lost
    between a transfer completing and the next snapshot starting.
    """
    return min(constants.REPL_CUTOVER_CONVERGE_BUDGET_SEC,
               max(constants.REPL_CUTOVER_MIN_INLINE_SEC, last_round_secs * 3))


def _shrink_step(task, lvol, tasks=()):
    """Converge the delta, then hand straight over to the cutover.

    Returns once the delta is as small as it is going to get and the freeze
    may start IMMEDIATELY. Raises :class:`TaskDefer` while a round is still in
    flight -- waiting on the target is not a failure, so it must not consume a
    retry; the wait is bounded by ``shrink_deadline`` instead.

    This loop deliberately does NOT return to the task scheduler between
    rounds. Each return costs TASK_EXEC_INTERVAL_SEC (10s) before the next
    pass, and every one of those seconds is written by the client and lands in
    the next round -- a floor on the delta that more rounds cannot lower. Here
    a round ends and the next snapshot is taken within
    REPL_CUTOVER_POLL_INTERVAL_SEC, so a round only carries the writes made
    during the previous round's transfer.
    """
    params = task.function_params
    deadline = params.get("shrink_deadline", 0)
    # How long this pass may poll inline before handing the runner back. The
    # runner is single-threaded, so a flat multi-minute budget would stall
    # every OTHER volume's cutover behind this one. Scale it to how long the
    # last round actually took: near convergence the rounds are seconds and we
    # stay inline (which is the whole point -- the next snapshot must follow
    # within milliseconds), while a slow early round yields quickly, and
    # yielding costs nothing there because we are far from the freeze anyway.
    budget_end = time.time() + _inline_window(
        (params.get("shrink_round_times") or [0])[-1])
    # The window is re-armed after every round, so rounds of 10-35 s kept one
    # volume inline for 11 min on bed bf16 (2026-11-07) while a prepared
    # cutover's dirty set grew to 5 GB. Bound the whole pass as well.
    pass_end = time.time() + constants.REPL_CUTOVER_PASS_MAX_INLINE_SEC

    while True:
        if int(time.time()) > deadline:
            # Deadline expired: stop adding rounds. Freeze only if the final
            # step can finish inside SPDK's limit; a freeze that cannot only
            # darkens the volume for 12s and then fails (bf12 2026-11-03).
            estimate = _final_delta_estimate(params)
            if estimate <= constants.REPL_CUTOVER_FREEZE_MAX_ROUND_SEC:
                logger.warning(
                    "cutover convergence: lvol=%s shrink deadline expired after "
                    "%d rounds (last round %.2fs); proceeding to cutover",
                    lvol.get_id(), params.get("shrink_round", 0), estimate)
                return
            _abandon_endgame(task, lvol, (
                f"shrink deadline expired after {params.get('shrink_round', 0)} "
                f"rounds; last round {estimate:.2f}s exceeds the "
                f"{constants.REPL_CUTOVER_FREEZE_MAX_ROUND_SEC:.1f}s a "
                f"{constants.REPL_CUTOVER_FINAL_STEP_LIMIT_SEC}s final step can "
                f"safely copy"))

        snap_id = params["shrink_snap_id"]
        done, task = _round_done(task, lvol)
        params = task.function_params
        if done is None:
            raise TaskRetry(f"shrink snapshot {snap_id} disappeared")

        if not done:
            if time.time() >= budget_end:
                # Give the pass back so the runner can service other tasks;
                # the round is still in flight and resumes on the next pass.
                raise TaskDefer(f"shrink round {params['shrink_round']}: waiting "
                                f"for {snap_id[:8]} to replicate")
            time.sleep(constants.REPL_CUTOVER_POLL_INTERVAL_SEC)
            continue

        started_at = params.get("shrink_started_at")
        times = params.get("shrink_round_times") or []
        if params.get("shrink_round_measured") == params["shrink_round"] and times:
            # Measured on an earlier pass, which then could not take the next
            # snapshot (_round_snapshot_hold, a refused snapshot): the round's
            # duration is what was measured then, not the time since.
            elapsed = float(times[-1])
        elif started_at is None:
            # Unmeasurable round (an older task, or one enqueued without the
            # stamp). Treat it as NOT converged rather than as instant: a
            # missing measurement must never be read as "the delta is small",
            # which is precisely the mistake that kept the freeze at 9-55s.
            elapsed = float("inf")
            logger.warning(
                "cutover convergence: lvol=%s round %d has no start stamp; "
                "taking another round rather than assuming it was fast",
                lvol.get_id(), params["shrink_round"])
        else:
            elapsed = time.time() - started_at
            round_times = list(params.get("shrink_round_times") or [])
            round_times.append(round(elapsed, 2))
            logger.info("cutover convergence: lvol=%s round %d transferred in %.2fs",
                        lvol.get_id(), params["shrink_round"], elapsed)
            # Structured twin of the line above. round_total is snapshot-taken
            # to replicated-and-chained, i.e. it INCLUDES all orchestration --
            # compare it against the transfer phase from snapshot_replication
            # to see how much is data movement.
            xfer_timing.stamp("round_total", lvol=lvol.get_id(),
                              snap=params.get("shrink_snap_id"),
                              round=params["shrink_round"],
                              ms=elapsed * 1000.0)
            task = _record(task, shrink_round_times=round_times,
                           shrink_round_done_at=time.time(),
                           shrink_round_measured=params["shrink_round"])
            params = task.function_params

        # Every round is an endgame round now -- the lvstore is held before the
        # first iterative snapshot is taken.
        if elapsed <= constants.REPL_CUTOVER_CONVERGE_TARGET_SEC:
            set_result(task, f"converged in {params['shrink_round']} rounds "
                             f"(last {elapsed:.2f}s)")
            return

        if params["shrink_round"] >= constants.REPL_CUTOVER_MAX_SHRINK_ROUNDS:
            # Written faster than it replicates. Freezing now is still the best
            # move IF the final step can copy the residual inside SPDK's
            # limit -- the freeze at least stops the writes -- but say so.
            if elapsed <= constants.REPL_CUTOVER_FREEZE_MAX_ROUND_SEC:
                logger.warning(
                    "cutover convergence: lvol=%s did not converge in %d rounds "
                    "(last round %.2fs > %.2fs target); freezing, the round fits "
                    "the %.1fs safe final-step window",
                    lvol.get_id(), params["shrink_round"], elapsed,
                    constants.REPL_CUTOVER_CONVERGE_TARGET_SEC,
                    constants.REPL_CUTOVER_FREEZE_MAX_ROUND_SEC)
                set_result(task, f"not converged after {params['shrink_round']} "
                                 f"rounds (last {elapsed:.2f}s)")
                return
            # A residual that takes longer than this to copy fails the final
            # step at SPDK's terminate timeout, after the source was fenced.
            # Keep converging while nobody waits; shrink_deadline bounds it.
            # With volumes queued for the cluster's endgame slot, give it up
            # now rather than at the deadline: past the round cap more rounds
            # rarely converge, and holding the slot stops every other cutover
            # of the cluster (bf36 R8a: one volume held it most of 150 min).
            waiting = _endgame_waiters(task, params.get("cutover_cluster") or task.cluster_id)
            if waiting:
                _abandon_endgame(task, lvol, (
                    f"did not converge in {params['shrink_round']} rounds (last round "
                    f"{elapsed:.2f}s > {constants.REPL_CUTOVER_FREEZE_MAX_ROUND_SEC:.1f}s safe); "
                    f"yielding the endgame slot to {waiting} queued volume(s)"))
            logger.warning(
                "cutover convergence: lvol=%s did not converge in %d rounds "
                "(last round %.2fs > %.1fs safe for the %ds final step); not "
                "freezing, taking another round", lvol.get_id(),
                params["shrink_round"], elapsed,
                constants.REPL_CUTOVER_FREEZE_MAX_ROUND_SEC,
                constants.REPL_CUTOVER_FINAL_STEP_LIMIT_SEC)

        # Not converged after the first rounds: the loop is at its floor
        # (overhead / (1 - W/T)); cap the source's writes so the next rounds
        # and the freeze carry a fraction of the delta (REPL_CUTOVER_THROTTLE_*).
        if params["shrink_round"] >= constants.REPL_CUTOVER_THROTTLE_AFTER_ROUND:
            task = _throttle_source(task, lvol)
            params = task.function_params

        # IMMEDIATELY take the next snapshot. This is the whole mechanism: the
        # next round carries only what was written while this one transferred,
        # so waiting here -- for the scheduler or for anything else -- puts
        # those seconds straight into the freeze. It happens before any
        # yielding decision for exactly that reason.
        # The round's snapshot exists once this returns and must not be retaken.
        err, task = _take_round(task, lvol)
        if err:
            # a refused snapshot is transient: next pass, no attempt burned (bf17)
            raise TaskDefer(err)
        params = task.function_params

        # Re-arm the inline window from what this round just measured: rounds
        # near convergence are short and stay inline, a slow one hands the
        # runner back so other volumes' cutovers are not stuck behind it.
        budget_end = min(pass_end, time.time() + _inline_window(
            elapsed if elapsed != float("inf") else 0))
        if time.time() >= budget_end:
            raise TaskDefer(f"shrink round {params['shrink_round'] - 1} done "
                            f"({elapsed:.2f}s); continuing next pass")
        ready = _other_cutover_ready(task, tasks)
        if ready:
            raise TaskDefer(f"shrink round {params['shrink_round'] - 1} done; yielding "
                            f"the runner to {ready}, ready to freeze")


def _other_cutover_ready(task, tasks):
    """The lvol id of another cutover that waits only for the runner to freeze
    it -- clone prepared, preconnect signalled -- or "".

    The runner is single-threaded and a converging volume polls its rounds
    inline for up to REPL_CUTOVER_CONVERGE_BUDGET_SEC per pass. Every second
    a READY cutover waits behind that is a second of writes its frozen final
    step must copy: bf15 (2026-11-07) froze one 3.5 min after its preconnect
    completed while another volume converged in 10-25 s rounds, and the
    final step failed at SPDK's 12 s limit. A round boundary is where the
    converging volume can hand over at the least cost.
    """
    for other in tasks or ():
        if (other.get_id() == task.get_id()
                or other.function_name != JobSchedule.FN_REPLICATION_FINAL
                or other.status == JobSchedule.STATUS_DONE or other.canceled):
            continue
        # The pass's task list predates whatever the other task did since;
        # its clone may have been prepared after this pass started (bf16).
        # get_task_by_id takes the task's uuid; get_id() is cluster/date/uuid
        # (bf17: every lookup raised KeyError, so the runner never yielded).
        try:
            other = db.get_task_by_id(other.uuid)
        except KeyError:
            continue
        if other.status == JobSchedule.STATUS_DONE or other.canceled:
            continue
        params = other.function_params or {}
        if "tgt_lvol_composite" not in params or not params.get("replication_id"):
            continue
        try:
            rep = db.get_lvol_replication_by_id(params["replication_id"])
        except KeyError:
            continue
        if rep.cutover_proceed:
            return params.get("lvol_id", other.get_id())
    return ""


def _final_delta_estimate(params):
    """How long the frozen final step would take to copy, as best known now.

    The last completed round's duration -- or the age of the round still in
    flight, when that is already longer. A task with no measurement at all is
    NOT assumed fast (inf), for the same reason an unstamped round is not.
    """
    times = params.get("shrink_round_times") or []
    estimate = float(times[-1]) if times else float("inf")
    started = params.get("shrink_started_at")
    done_at = params.get("shrink_round_done_at")
    if started is not None and (done_at is None or done_at < started):
        in_flight = time.time() - float(started)
        estimate = in_flight if not times else max(estimate, in_flight)
    return estimate


# What one endgame accumulates. Dropping them returns the task to "replicating":
# the next endgame takes a fresh first round (task_runner) under a new claim.
_ENDGAME_ROUND_PARAMS = ("shrink_snap_id", "shrink_round", "shrink_round_times",
                         "shrink_started_at", "shrink_round_done_at",
                         "direct_rounds", "direct_xfer_node", "direct_submits",
                         "direct_done_snap", "direct_round_ids",
                         # _round_snapshot_hold's waits (bf29)
                         "shrink_round_measured",
                         "deletion_wait_since", "deletion_ignored",
                         "space_low_since", "space_unknown_since")


def _abandon_endgame(task, lvol, reason) -> NoReturn:
    """Give the endgame up without freezing, and retry it later.

    Reached when the shrink deadline expires and no round was short enough
    for the final step to finish inside SPDK's limit. Freezing then fails
    with certainty, after fencing the source; waiting does not. So: release
    the lvstore (other volumes replicate again), let this volume fall back to
    its ordinary cadence, and come back after REPL_CUTOVER_ENDGAME_BACKOFF_SEC
    -- write load is often bursty, and the next endgame is gated on catching
    up again. It burns one attempt, so a volume that never converges ends in
    the task's terminal failure rather than looping forever.
    """
    now = int(time.time())
    retry_at = now + constants.REPL_CUTOVER_ENDGAME_BACKOFF_SEC
    task = _record(task, last_error=reason, endgame_retry_after=retry_at,
                   shrink_deadline=retry_at + constants.REPL_CUTOVER_SHRINK_TIMEOUT_SEC)
    logger.warning("cutover attempt %d/%d for lvol %s abandoned before the freeze: "
                   "%s; endgame retried in %ds", task.retry + 1, task.max_retry,
                   lvol.get_id(), reason, constants.REPL_CUTOVER_ENDGAME_BACKOFF_SEC)
    xfer_timing.stamp("endgame_abandoned", lvol=lvol.get_id(),
                      round=task.function_params.get("shrink_round"))
    task = _discard_spare_landing(task) or task
    # back of the queue after the back-off: a fresh wait mark (_mark_endgame_queued)
    drop_params(task, *_ENDGAME_ROUND_PARAMS, *_ENDGAME_QUEUE_PARAMS)
    _release_lvs_claim(task)
    raise TaskRetry(reason)


# What _prepare_cutover establishes for ONE freeze. Its clone is chained on the
# snapshot that was last replicated when it was built, so after a failed final
# step none of it can be reused: the source keeps writing and taking cadence
# snapshots, and a retry from the old base would copy a delta that no longer
# starts where the clone does.
_PREPARED_CUTOVER_PARAMS = ("tgt_lvol_composite", "tgt_lvol_id", "tgt_map_id",
                            "tgt_snap_composite", "tgt_snap_id", "replication_id",
                            "failback_source_lvol_id",
                            "failback_prior_replication_id",
                            "cutover_proceed_timeout", "freeze_started_at",
                            # early-prepare mode: the next attempt re-prepares
                            "early_prepared", "early_for_direct", "shrink_converged")


def _revert_cutover_relationship(replication_id):
    """Return the relationship of a cutover that did not happen from
    cutover_pending to replicating; idempotent.

    Left at cutover_pending it hands the client the target paths, reads as a
    cutover still pending to the operator, and makes detach_policy /
    stop_member_replication refuse the volume ("has a cutover in flight"):
    bf12 2026-11-03, 15h+ with nothing able to release it. Only a pending
    record is touched, never one that completed.

    Returns False when the record cut over (or failed over) after all: the
    caller must then leave its clone alone, it serves IO.
    """
    if not replication_id:
        return True
    try:
        rep = db.get_lvol_replication_by_id(replication_id)
    except KeyError:
        return True
    if rep.state in (LVolReplication.STATE_CUTOVER_DONE,
                     LVolReplication.STATE_FAILED_OVER):
        return False
    if rep.state != LVolReplication.STATE_CUTOVER_PENDING:
        return True
    try:
        rep.state = LVolReplication.STATE_REPLICATING
        rep.cutover_proceed = False
        # The record was created for THIS cutover's clone, which is being
        # discarded: leaving it named would make get_relationship report a
        # deleted volume as the target (and the operator connect to it).
        rep.target_lvol = None  # type: ignore[assignment]
        rep.target_nqn = ""
        rep.target_ns_id = 0
        rep.write_to_db(db.kv_store)
        logger.info("cutover relationship %s back to replicating: the cutover "
                    "did not happen", replication_id)
    except Exception as e:                              # noqa: BLE001
        logger.warning("Could not revert cutover relationship %s: %s",
                       replication_id, e)
    return True


def _final_step_failed(task, err) -> NoReturn:
    """A final step that failed after the source paths were restored.

    Nothing moved: the source is authoritative and serving again (bf12
    2026-11-03: fio saw no error). That is recoverable, so the volume goes
    back to replicating and the endgame runs again later -- converging afresh
    and building a new clone. The attempt counts against the task's budget
    (TaskRetry); when the budget is spent the driver ends the task and
    :func:`_cleanup_unfinished_cutover` releases what it held.

    Before this the prepared clone was kept, so the retry went straight to a
    second freeze from a stale base, or -- under heavy IO -- never re-entered
    the endgame at all, leaving the volume cutover_pending for 15h+.
    """
    params = task.function_params
    task = _abandon_prepared_cutover(task)
    logger.warning("cutover for lvol %s: final step failed with the source "
                   "restored; discarding the cutover clone %s and returning to "
                   "replicating, the endgame is retried", params.get("lvol_id"),
                   params.get("tgt_lvol_id"))
    _cutover_failed(task, err)


def _abandon_prepared_cutover(task):
    """Drop the prepared clone and the endgame's round state; mark the clone
    and relationship for :func:`_discard_failed_cutover`.

    The relationship goes back to replicating at once; the clone is deleted
    on a later pass, once SPDK has certainly ended any final step into it.
    Dropping shrink_snap_id also ends the endgame's retention hold
    (snapshot_replication._cutover_holds_retention), which otherwise held
    every snapshot of the volume for as long as the task lived.
    """
    params = task.function_params
    now = int(time.time())
    # Recorded before anything is released, so a crash in between still
    # finds the clone and relationship to discard on the next pass.
    task = _record(
        task,
        discard_tgt_lvol_id=params.get("tgt_lvol_id", ""),
        discard_replication_id=params.get("replication_id", ""),
        # SPDK ends a final step at its terminate timeout; only then is it
        # certain nothing still writes into the clone.
        discard_after=now + constants.REPL_CUTOVER_FINAL_STEP_LIMIT_SEC,
        shrink_deadline=now + constants.REPL_CUTOVER_SHRINK_TIMEOUT_SEC)
    task = _discard_spare_landing(task) or task
    task = drop_params(task, *(_PREPARED_CUTOVER_PARAMS + _ENDGAME_ROUND_PARAMS)) or task
    _revert_cutover_relationship(task.function_params.get("discard_replication_id"))
    return task


def _target_node_ids(params):
    """The nodes exporting the prepared cutover clone, if there is one."""
    clone_id = (params or {}).get("tgt_lvol_id")
    if not clone_id:
        return []
    try:
        return ns_host_guard.volume_node_ids(db.get_lvol_by_id(clone_id))
    except KeyError:
        return []


def _live_target_node_ids(src_lvol, params):
    """The nodes exporting the volume the source migrated to.

    After the cutover the prepared clone's record is gone: the volume runs
    under a new record carrying the same NQN. Bed bf29 (2026-11-20): the
    source-delete guard looked the target up by tgt_lvol_id, found nothing,
    took every host as stranded and kept the migrated-away source of two
    volumes (a full volume leaked per migration, and a same-named volume left
    on the cluster the next round migrates back to). So the target is found
    by NQN: every other live volume exporting it, plus the clone if it still
    exists."""
    ids = list(_target_node_ids(params))
    nqn = getattr(src_lvol, "nqn", "")
    if nqn:
        for cluster in db.get_clusters():
            for lv in db.get_lvols(cluster.get_id()):
                if (lv.get_id() != src_lvol.get_id() and getattr(lv, "nqn", "") == nqn
                        and lv.status not in (LVol.STATUS_IN_DELETION, LVol.STATUS_DELETED)):
                    ids.extend(ns_host_guard.volume_node_ids(lv))
    return list(dict.fromkeys(ids))


def _source_node_ids(lvol_id):
    try:
        return ns_host_guard.volume_node_ids(db.get_lvol_by_id(lvol_id))
    except KeyError:
        return []


class CloneRemovalBlocked(Exception):
    """A host reaches the volume only through the clone's namespace."""


def _delete_cutover_clone(clone_id, src_lvol_id=None):
    """Start deleting the clone; True once it is gone, False while it is not.

    Raises CloneRemovalBlocked while a host is connected to the clone's
    namespace and to none of the source's (ns_host_guard): deleting it would
    take that host's block device away for good (bed bf26 2026-11-17)."""
    from simplyblock_core.controllers import lvol_controller
    try:
        clone = db.get_lvol_by_id(clone_id)
    except KeyError:
        return True
    if clone.status == LVol.STATUS_DELETED:
        return True
    if clone.status != LVol.STATUS_IN_DELETION:
        blocked = ns_host_guard.removal_blocked(
            clone.nqn, ns_host_guard.volume_node_ids(clone),
            _source_node_ids(src_lvol_id) if src_lvol_id else [],
            f"discarding cutover clone {clone_id}")
        if blocked:
            raise CloneRemovalBlocked(blocked)
        lvol_controller.delete_lvol(clone)
    return False


def _discard_failed_cutover(task):
    """Finish discarding the clone and relationship of a failed final step.

    Defers until the clone is gone: the next clone takes the same bdev name,
    and the idempotent create would adopt the old one, chained on the old
    base. A clone that cannot be deleted ends the task rather than parking it
    forever.
    """
    params = task.function_params
    _revert_cutover_relationship(params.get("discard_replication_id"))
    clone_id = params.get("discard_tgt_lvol_id")
    if clone_id:
        now = time.time()
        discard_after = params.get("discard_after", 0)
        if now < discard_after:
            raise TaskDefer("waiting for SPDK to end the failed final step "
                            "before discarding its clone")
        try:
            gone = _delete_cutover_clone(clone_id, params.get("lvol_id"))
        except CloneRemovalBlocked as e:
            # Not counted against the discard deadline: the host is the one
            # that has to come back, and the source keeps serving meanwhile.
            logger.warning(str(e))
            _record(task, last_error=str(e))
            raise TaskDefer(str(e))
        except Exception as e:                          # noqa: BLE001
            gone = False
            task = _record(task, last_error=(
                f"could not delete the failed cutover's clone {clone_id}: {e}"))
        if not gone:
            if now - discard_after > constants.REPL_CUTOVER_SHRINK_TIMEOUT_SEC:
                raise TaskAbort(
                    f"the failed cutover's clone {clone_id} was not deleted "
                    f"within {constants.REPL_CUTOVER_SHRINK_TIMEOUT_SEC}s; the "
                    f"volume stays on the source")
            raise TaskDefer(f"waiting for the failed cutover's clone "
                            f"{clone_id[:8]} to be deleted")
    updated = drop_params(task, "discard_tgt_lvol_id", "discard_replication_id",
                          "discard_after")
    if updated is None:
        raise TaskAbort("task canceled or finished underneath the cutover")
    return updated


def _bound_catchup_after_failed_endgame(task, lag):
    """Bound the catch-up wait of a volume whose endgame already ran once.

    The first catch-up may take as long as the initial copy does. Once an
    endgame has run and failed or backed off, a volume that cannot get its
    lag under REPL_CUTOVER_ENDGAME_LAG_SEC again -- written about as fast as
    its cadence replicates -- would otherwise wait here forever, holding its
    node's migration turn. Each REPL_CUTOVER_SHRINK_TIMEOUT_SEC of that burns
    an attempt, so it ends in the task's terminal failure instead.
    """
    params = task.function_params
    if not params.get("endgame_started_at"):
        return task
    now = int(time.time())
    since = params.get("catchup_since")
    if not since:
        return _record(task, catchup_since=now)
    if now - since <= constants.REPL_CUTOVER_SHRINK_TIMEOUT_SEC:
        return task
    drop_params(task, "catchup_since")
    raise TaskRetry(f"replication did not catch up again within "
                    f"{constants.REPL_CUTOVER_SHRINK_TIMEOUT_SEC}s after a failed "
                    f"endgame (lag {lag:.0f}s)")


def _improved(before, after):
    return after < before * (1.0 - constants.REPL_CATCHUP_PROGRESS_FRACTION)


def _catchup_window_update(params, lag, backlog, now):
    """The catch-up tracking params after one sample (pure).

    catchup_win holds the window in progress: its start and the lowest lag
    and byte backlog seen in it. Lag saw-tooths with every replicated
    snapshot, so its low point is what says whether the target gets closer;
    the backlog (None while more than one snapshot is outstanding) is the
    same in bytes. A closed window is compared with the one before it
    (catchup_prev): progress resets catchup_strikes, none adds one.
    """
    win = params.get("catchup_win")
    if not win:
        return {"catchup_win": {"start": now, "lag": lag, "backlog": backlog}}
    win = dict(win)
    win["lag"] = min(float(win["lag"]), lag)
    if backlog is not None:
        win["backlog"] = backlog if win.get("backlog") is None else min(win["backlog"], backlog)
    if now - float(win["start"]) < constants.REPL_CATCHUP_WINDOW_SEC:
        return {"catchup_win": win}
    upd: dict[str, Any] = {"catchup_win": {"start": now, "lag": lag, "backlog": backlog},
           "catchup_prev": {"lag": win["lag"], "backlog": win.get("backlog")}}
    prev = params.get("catchup_prev")
    if prev is None:
        return upd                                        # the first window: a baseline
    progress = _improved(float(prev["lag"]), win["lag"]) or (
        prev.get("backlog") is not None and win.get("backlog") is not None
        and _improved(float(prev["backlog"]), win["backlog"]))
    upd["catchup_strikes"] = 0 if progress else int(params.get("catchup_strikes") or 0) + 1
    return upd


def _source_write_mbps(lvol):
    """The source volume's recent write rate in MB/s from its io stats, or None."""
    try:
        stats = db.get_lvol_stats(lvol, limit=6)
    except Exception as e:                                # noqa: BLE001
        logger.debug("no io stats for %s: %s", lvol.get_id(), e)
        return None
    rates = [int(getattr(st, "write_bytes_ps", 0) or 0) for st in stats or []]
    rates = [r for r in rates if r > 0]
    if not rates:
        return None
    return sum(rates) / len(rates) / 1e6


def _next_catchup_cap(params, lvol):
    """Half the measured write rate the first time, half the last cap after."""
    current = params.get("catchup_cap_mbps")
    if current:
        cap = int(current) // 2
    else:
        rate = _source_write_mbps(lvol)
        cap = (int(rate * constants.REPL_CATCHUP_THROTTLE_FACTOR) if rate
               else constants.REPL_CATCHUP_THROTTLE_START_MBPS)
    return max(cap, constants.REPL_CUTOVER_THROTTLE_MIN_MBPS)


def _track_catchup(task, lvol, lag, backlog, **extra):
    """Sample the catch-up wait and cap the source when it persistently makes
    no progress (REPL_CATCHUP_*); returns the task.

    Nothing here looks at how many volumes share the source or the target:
    a target that cannot absorb what the source writes shows as a lag and a
    backlog that stop shrinking, whatever the reason. The cap only tightens,
    and it is re-applied after a failed endgame restored the volume's own QoS.
    """
    params = task.function_params or {}
    upd = _catchup_window_update(params, lag, backlog, time.time())
    upd.update(extra)
    if int(upd.get("catchup_strikes") or 0) >= constants.REPL_CATCHUP_STRIKES:
        cap = _next_catchup_cap(params, lvol)
        logger.warning("cutover for lvol %s: replication has not caught up for %d "
                       "windows of %ds (lag %.0fs, backlog %s); capping source "
                       "writes at %d MB/s", lvol.get_id(), upd["catchup_strikes"],
                       constants.REPL_CATCHUP_WINDOW_SEC, lag,
                       "unknown" if backlog is None else "%d MiB" % (backlog >> 20), cap)
        xfer_timing.stamp("catchup_stalled", lvol=lvol.get_id(), mbps=cap,
                          ms=lag * 1000.0)
        upd["catchup_cap_mbps"] = cap
        upd["catchup_strikes"] = 0
    task = _record(task, **upd)
    cap = (task.function_params or {}).get("catchup_cap_mbps")
    if cap:
        task = _apply_source_cap(task, lvol, int(cap), "replication not catching up")
    return task


def _cleanup_unfinished_cutover(task):
    """RunnerSpec.on_finish: a cutover that ended without moving the volume
    (gave up, aborted, canceled) releases its target clone and relationship.

    The plan reads the task's terminal failure as a failed volume and the
    node's migration turn passes on (migration_turn); what is left here is the
    relationship, which otherwise stays cutover_pending forever, and the
    suspended clone on the target.
    """
    params = task.function_params or {}
    if params.get("end_time") or task.function_result == "cutover done":
        return
    _restore_source_throttle(task)
    _requeue_direct_rounds(task)
    if not _revert_cutover_relationship(params.get("discard_replication_id")
                                        or params.get("replication_id")):
        # The relationship says it cut over: the clone serves IO.
        return
    clone_id = params.get("discard_tgt_lvol_id") or params.get("tgt_lvol_id")
    if not clone_id:
        return
    try:
        _delete_cutover_clone(clone_id, params.get("lvol_id"))
        logger.info("cutover task %s ended without a cutover; deleting its "
                    "clone %s", task.uuid, clone_id)
    except CloneRemovalBlocked as e:
        # Left exported rather than taking a host's device away; the clone is
        # an orphan from here on and is reported loudly.
        logger.error("cutover task %s ended without a cutover; its clone %s is "
                     "kept: %s", task.uuid, clone_id, e)
    except Exception as e:                              # noqa: BLE001
        logger.error("cutover task %s ended without a cutover and its clone %s "
                     "could not be deleted: %s", task.uuid, clone_id, e)


def _prepare_cutover(task, lvol, src_node, tgt_node):
    """Build the target clone on the last replicated snapshot and record the
    relationship. Runs once, immediately after the shrink phase, so the base is
    guaranteed to be the freshly replicated shrink snapshot.

    Returns the task carrying what it established, or None if the task was
    canceled underneath it."""
    from simplyblock_core.controllers import lvol_controller

    prepared: dict = {}

    # Same resolution as fail-over: the destination is the cluster the volume
    # replicates INTO, and the pool comes from its policy's target. The source
    # cluster's outgoing config is only a fallback -- on a fail-back cutover it
    # describes the wrong direction, or is not set at all for a policy-driven
    # volume.
    target_cluster, target_pool_uuid = lvol_controller.resolve_replication_destination(
        db, lvol, tgt_node, src_node)

    new_lvol, snapshot, error = lvol_controller._clone_from_last_replicated(
        db, lvol.get_id(), lvol, tgt_node, target_pool_uuid, src_node.cluster_id,
        for_migration=True)
    if error:
        raise TaskRetry(f"cutover clone failed: {error}")

    new_lvol.status = LVol.STATUS_ONLINE
    new_lvol.write_to_db(db.kv_store)
    # Expose inaccessible until the final step flips ANA.
    lvol_controller.suspend_lvol(new_lvol.get_id())

    tgt_map_id = lvol_controller._resolve_target_map_id(tgt_node, new_lvol.lvol_bdev)
    if tgt_map_id is None:
        lvol_controller.delete_lvol_from_node(new_lvol, tgt_node)
        db.release_lvol_ns_slot(new_lvol)
        raise TaskRetry("could not resolve target map_id")

    rep = LVolReplication()
    rep.uuid = str(uuid_lib.uuid4())
    rep.create_dt = str(datetime.now())
    rep.source_lvol = lvol
    rep.target_lvol = new_lvol
    rep.source_cluster_id = src_node.cluster_id
    rep.target_cluster_id = target_cluster.get_id()
    rep.mode = lvol.replication_mode
    rep.state = LVolReplication.STATE_CUTOVER_PENDING
    rep.direction = LVolReplication.DIRECTION_TO_TARGET
    rep.target_nqn = new_lvol.nqn
    rep.target_ns_id = new_lvol.ns_id
    rep.write_to_db(db.kv_store)

    # Detect failback: if the current replication source (lvol) was previously
    # the TARGET in a completed relationship whose source cluster is now tgt_node,
    # this is a failback cutover. Store the original source UUID so the success
    # path can
    # reassign it to the new clone, keeping the operator's VolumeID valid.
    for prior in db.get_lvol_replication_objects():
        if (prior.target_lvol and prior.target_lvol.get_id() == lvol.get_id()
                and prior.source_cluster_id == tgt_node.cluster_id
                and prior.source_lvol):
            prepared["failback_source_lvol_id"] = prior.source_lvol.get_id()
            prepared["failback_prior_replication_id"] = prior.get_id()
            logger.info(
                "failback cutover detected: original source UUID %s will be "
                "preserved on new clone %s after cutover",
                prior.source_lvol.get_id(), new_lvol.get_id())
            break

    prepared.update({
        "tgt_lvol_composite": new_lvol.top_bdev,
        "tgt_lvol_id": new_lvol.get_id(),
        "tgt_map_id": tgt_map_id,
        "tgt_snap_composite": snapshot.snap_bdev,
        "tgt_snap_id": snapshot.get_id(),
        "replication_id": rep.get_id(),
    })
    # Checkpointed rather than left for the outcome: the clone and the
    # LVolReplication record above already exist, so a crash before the cutover
    # completes must not let the next attempt build a second clone.
    return checkpoint(task, **prepared)


def _any_cutover_in_flight(tasks):
    """True while some cutover is between its first snapshot and its freeze.

    Only then is a sub-second pass interval worth paying for: that is the
    window where a completed transfer must be picked up immediately.
    """
    for t in tasks:
        if t.function_name != JobSchedule.FN_REPLICATION_FINAL:
            continue
        if t.status == JobSchedule.STATUS_DONE or t.canceled:
            continue
        params = t.function_params or {}
        # claimed the lvstore, or already has a round in flight
        if params.get("cutover_lvs") or params.get("shrink_snap_id"):
            return True
    return False


def _poll_interval(tasks):
    """Poll fast only while a cutover is converging.

    Deliberately NOT a sub-second poll: a pass reads the task table (and each
    task), so polling it at 5Hz burns transactions proportional to
    clusters x tasks to learn nothing almost every time. The latency that
    mattered is gone from the hot path instead -- a transfer is awaited and
    finished in the pass that submitted it
    (snapshot_replication._await_transfer_completion, an RPC poll), and a
    converging round stays inside its own inline loop.
    """
    return (constants.REPL_CUTOVER_ACTIVE_POLL_SEC if _any_cutover_in_flight(tasks)
            else constants.TASK_EXEC_INTERVAL_SEC)


SPEC = RunnerSpec(
    name="tasks-runner-replication-final",
    function_names=[JobSchedule.FN_REPLICATION_FINAL],
    handler=task_runner,
    # The lvstore claim has to see the other cutovers in this pass, and the
    # driver has already read them.
    wants_cycle_tasks=True,
    dynamic_interval=_poll_interval,
    on_finish=_cleanup_unfinished_cutover,
)


def main():
    serve(SPEC)


if __name__ == "__main__":
    main()
