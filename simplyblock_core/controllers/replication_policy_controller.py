"""Replication targets, policies and volume assignment.

target -> policy -> volume. A source cluster has any number of named targets, a
target has one or more policies (cadence/mode/retention), and a volume follows
at most one policy.

Everything here is decided from records, never from ``Cluster.status``: cluster
status is a health signal that flips on its own (a "dead" source cluster
auto-recovers when its SPDK containers restart), so a decision keyed on it
reverts itself silently.
"""
import contextlib
import uuid as uuid_module
from dataclasses import dataclass

from pydantic import SecretStr
from tenacity import Retrying, retry_if_result, stop_after_delay, wait_fixed

from simplyblock_core import db_controller as db_module
from simplyblock_core import snapshot_retention, utils
from simplyblock_core.controllers import (
    lvol_controller,
    replication_recovery_points,
    snapshot_controller,
)
from simplyblock_core.models.job_schedule import JobSchedule
from simplyblock_core.models.lvol_model import LVol, LVolReplication
from simplyblock_core.models.pool import Pool
from simplyblock_core.models.replication import (
    ConsistencyGroup,
    ReplicationPolicy,
    ReplicationTarget,
)
from simplyblock_core.models.snapshot import SnapShot
from simplyblock_core.peer.client import HttpPeerClient, PeerError, peer_for_target
from simplyblock_core.peer.protocol import PEER_API_VERSION, REPLICATION_CAPABILITIES

logger = utils.get_logger(__name__)
db = db_module.DBController()


class ReplicationConfigError(Exception):
    """Invalid or conflicting replication configuration."""


# --------------------------------------------------------------------------- #
# Targets
# --------------------------------------------------------------------------- #

@dataclass(frozen=True)
class PeerConnection:
    """How to reach a target cluster managed by another control plane."""

    endpoint: str
    secret: SecretStr
    ca_cert: str = ""


def add_target(cluster_id, target_name, target_cluster_id, target_pool=None, timeout_sec=None,
               peer: PeerConnection | None = None):
    """Create a named replication destination for *cluster_id*.

    With *peer*, the target cluster belongs to another control plane: it is
    checked through that control plane's peer API instead of the local database.

    Raises:
        KeyError: *cluster_id*, a local *target_cluster_id*, or a local
            *target_pool* is not in this control plane's database.
        ReplicationConfigError: the target replicates to itself, its name is
            taken, its pool is unusable, or the peer answers for another
            cluster or another peer API version.
        PeerError: the peer cannot be reached or refuses the credential.
    """
    db.get_cluster_by_id(cluster_id)                      # raises when unknown
    if target_cluster_id == cluster_id:
        raise ReplicationConfigError("A cluster cannot replicate to itself")
    if peer is None:
        db.get_cluster_by_id(target_cluster_id)
    else:
        _check_peer(target_cluster_id, peer)

    for existing in db.get_replication_targets(cluster_id):
        if existing.target_name == target_name:
            raise ReplicationConfigError(
                f"Replication target '{target_name}' already exists on cluster {cluster_id}")

    pool_uuid = ""
    if target_pool and peer is not None:
        # The peer's pools are not in this database. Accept only an ID, which the
        # landing step checks on the peer; a name could not be resolved here.
        try:
            pool_uuid = str(uuid_module.UUID(target_pool))
        except ValueError as e:
            raise ReplicationConfigError(
                f"Pool {target_pool}: a target on a peer control plane takes a pool ID, not a name"
            ) from e
    elif target_pool:
        # Resolve to a UUID now: storing a NAME is what made the old
        # add_replication fail later with a KeyError despite accepting "id or name".
        pool = db.get_pool_by_id_or_name(target_pool)
        if pool.cluster_id != target_cluster_id:
            raise ReplicationConfigError(
                f"Pool {target_pool} is not on target cluster {target_cluster_id}")
        if pool.status != Pool.STATUS_ACTIVE:
            raise ReplicationConfigError(f"Pool {target_pool} is not active")
        pool_uuid = pool.get_id()

    target = ReplicationTarget()
    target.uuid = str(uuid_module.uuid4())
    target.cluster_id = cluster_id
    target.target_name = target_name
    target.target_cluster_id = target_cluster_id
    target.target_pool_uuid = pool_uuid
    if timeout_sec:
        target.timeout_sec = timeout_sec
    target.status = ReplicationTarget.STATUS_ACTIVE
    if peer is not None:
        target.peer_endpoint = peer.endpoint
        target.peer_secret = peer.secret
        target.peer_ca_cert = peer.ca_cert
    target.write_to_db(db.kv_store)
    logger.info("Created replication target %s -> cluster %s (%s)",
                target_name, target_cluster_id, target.get_id())
    return target.get_id()


def _check_peer(target_cluster_id, peer: PeerConnection):
    """Confirm that *peer* manages *target_cluster_id* and speaks our peer API.

    Raises:
        ReplicationConfigError: the peer answers for another cluster or
            speaks another peer API version.
        PeerError: the peer cannot be reached, refuses the credential, or
            answers with something this control plane does not understand.
    """
    info = HttpPeerClient(peer.endpoint, target_cluster_id, peer.secret, peer.ca_cert).info()
    if str(info.cluster_id) != target_cluster_id:
        raise ReplicationConfigError(
            f"Peer {peer.endpoint} answered for cluster {info.cluster_id}, not {target_cluster_id}")
    if info.api_version != PEER_API_VERSION:
        raise ReplicationConfigError(
            f"Peer {peer.endpoint} speaks peer API version {info.api_version}, "
            f"this control plane speaks {PEER_API_VERSION}")


def _check_peer_replicates(target):
    """Confirm the peer of *target* serves every step replication drives on it.

    A policy on a peer target makes the source run its transfers through the
    peer API; a peer on an older version that lacks one of those calls would
    fail mid-replication instead, so it is refused here, when the policy is made.

    Raises:
        ReplicationConfigError: the peer cannot be asked, or lacks a call.
    """
    try:
        info = peer_for_target(target).info()
    except PeerError as e:
        raise ReplicationConfigError(
            f"Replication target {target.target_name}: the peer control plane at "
            f"{target.peer_endpoint} cannot be asked what it serves: {e}") from e
    missing = sorted(REPLICATION_CAPABILITIES - set(info.capabilities))
    if missing:
        raise ReplicationConfigError(
            f"Replication target {target.target_name}: the peer control plane at "
            f"{target.peer_endpoint} does not serve {', '.join(missing)}; upgrade it first")


def list_targets(cluster_id=None):
    return db.get_replication_targets(cluster_id)


def remove_target(target_id):
    """Delete a target. Refused while any policy still references it."""
    target = db.get_replication_target_by_id(target_id)
    users = [p for p in db.get_replication_policies(target.cluster_id)
             if p.target_id.split('/')[-1] == target.uuid]
    if users:
        raise ReplicationConfigError(
            f"Replication target {target.target_name} is used by "
            f"{len(users)} policy(ies): {', '.join(p.policy_name for p in users)}")
    target.remove(db.kv_store)
    logger.info("Removed replication target %s", target_id)
    return True


# --------------------------------------------------------------------------- #
# Policies
# --------------------------------------------------------------------------- #

def add_policy(cluster_id, policy_name, target, interval_min=1, mode=None, keep_replicated=None,
               retention_schedule=None, consistency_group=False, rpo_target_seconds=None):
    """Create a policy on *target* (id or name).

    Raises:
        KeyError: *cluster_id* or *target* is unknown.
        ReplicationConfigError: the target belongs to another cluster or is on
            a peer control plane that does not serve every replication call, the
            name is taken, or a setting is out of range.
    """
    db.get_cluster_by_id(cluster_id)
    try:
        tgt = db.get_replication_target_by_id(target)
    except KeyError:
        tgt = db.get_replication_target_by_name(cluster_id, target)
    if tgt.cluster_id != cluster_id:
        raise ReplicationConfigError(
            f"Replication target {target} belongs to cluster {tgt.cluster_id}")
    if tgt.has_peer():
        _check_peer_replicates(tgt)

    for existing in db.get_replication_policies(cluster_id):
        if existing.policy_name == policy_name:
            raise ReplicationConfigError(
                f"Replication policy '{policy_name}' already exists on cluster {cluster_id}")

    if mode and mode not in (ReplicationPolicy.MODE_FAILOVER, ReplicationPolicy.MODE_MIGRATION):
        raise ReplicationConfigError(f"Unknown replication mode: {mode}")
    if interval_min is not None and interval_min < 0:
        raise ReplicationConfigError("interval_min cannot be negative")
    if keep_replicated is not None and keep_replicated < ReplicationPolicy.MIN_KEEP_REPLICATED:
        # Fewer than a pair leaves an arriving snapshot with nothing to chain
        # onto, so retention drops segments instead of swap-merging them.
        raise ReplicationConfigError(
            f"keep_replicated must be at least {ReplicationPolicy.MIN_KEEP_REPLICATED}")
    if rpo_target_seconds is not None and rpo_target_seconds < 0:
        raise ReplicationConfigError("rpo_target_seconds cannot be negative")

    if retention_schedule:
        # Validate at ingress: an unparseable schedule silently falling back to
        # flat retention would quietly discard the history the operator asked
        # for, and they would only find out at fail-over.
        try:
            snapshot_retention.parse_schedule(retention_schedule)
        except snapshot_retention.RetentionScheduleError as e:
            raise ReplicationConfigError(f"invalid retention schedule: {e}")

    policy = ReplicationPolicy()
    policy.uuid = str(uuid_module.uuid4())
    policy.cluster_id = cluster_id
    policy.policy_name = policy_name
    policy.target_id = tgt.get_id()
    if interval_min is not None:
        policy.interval_min = interval_min
    if mode:
        policy.mode = mode
    if keep_replicated is not None:
        policy.keep_replicated = keep_replicated
    if retention_schedule is not None:
        policy.retention_schedule = retention_schedule
    if rpo_target_seconds is not None:
        policy.rpo_target_seconds = rpo_target_seconds
    policy.consistency_group = bool(consistency_group)
    policy.status = ReplicationPolicy.STATUS_ACTIVE
    policy.write_to_db(db.kv_store)
    if policy.consistency_group:
        # Auto-created with the policy, auto-deleted with it (requirement 2).
        from simplyblock_core.controllers import consistency_group_controller
        consistency_group_controller.create_group_for_policy(policy)
    logger.info("Created replication policy %s on target %s (%s)",
                policy_name, tgt.target_name, policy.get_id())
    return policy.get_id()


def list_policies(cluster_id=None):
    return db.get_replication_policies(cluster_id)


def remove_policy(policy_id):
    """Delete a policy. Refused while any volume still follows it."""
    policy = db.get_replication_policy_by_id(policy_id)
    users = db.get_lvols_by_replication_policy(policy.get_id())
    if users:
        raise ReplicationConfigError(
            f"Replication policy {policy.policy_name} is followed by "
            f"{len(users)} volume(s); detach them first")
    if getattr(policy, "consistency_group", False):
        from simplyblock_core.controllers import consistency_group_controller
        consistency_group_controller.delete_group_for_policy(policy.get_id())
    policy.remove(db.kv_store)
    logger.info("Removed replication policy %s", policy_id)
    return True


# --------------------------------------------------------------------------- #
# Volume assignment
# --------------------------------------------------------------------------- #

def _active_relationship(lvol_id):
    """The newest LVolReplication whose SOURCE is *lvol_id*, or None."""
    for rep in reversed(db.get_lvol_replication_objects()):
        if rep.source_lvol and rep.source_lvol.get_id() == lvol_id:
            return rep
    return None


def _cutover_blocks_release(lvol, rep):
    """True when *lvol* cannot stop replicating because its cutover is inside
    the IO freeze (or done moving it).

    A cutover_pending relationship alone used to block, but that state also
    stands while the cutover is converging, waiting, retrying after a failed
    final step -- or, before that path was fixed, stuck for good (bf12
    2026-11-03: detach refused for 15h+). Anything short of the freeze is
    released: replication_stop cancels the cutover task, and the runner
    reverts the relationship and deletes the clone. When the tasks cannot be
    read, refuse.
    """
    if rep is None or rep.state != LVolReplication.STATE_CUTOVER_PENDING:
        return False
    try:
        cluster_id = db.get_storage_node_by_id(lvol.node_id).cluster_id
        tasks = db.get_job_tasks(cluster_id)
    except Exception as e:                              # noqa: BLE001
        logger.warning("Cannot read the cutover tasks of %s (%s); treating its "
                       "cutover as in flight", lvol.get_id(), e)
        return True
    from simplyblock_core.controllers import tasks_controller
    return tasks_controller.replication_final_task_freezing(tasks, lvol.get_id())


def _resolve_policy(policy):
    if not policy or not str(policy).strip():
        # An empty policy is not "no policy": attaching it would clear the
        # volume's replication configuration while claiming to set one.
        raise ReplicationConfigError("A replication policy id or name is required")
    try:
        return db.get_replication_policy_by_id(policy)
    except KeyError:
        pass
    for candidate in db.get_replication_policies():
        if candidate.policy_name == policy:
            return candidate
    raise KeyError(f'ReplicationPolicy {policy} not found')


def _refuse_encrypted(lvol):
    """Raise unless *lvol* may replicate.

    Checked before the policy pointer is written, so the API caller is told why
    rather than being handed the generic "could not start replication" of the
    roll-back path.

    Raises:
        ReplicationConfigError: The volume is encrypted.
    """
    if lvol.crypto_bdev:
        raise ReplicationConfigError(
            lvol_controller.ENCRYPTED_REPLICATION_REFUSAL.format(lvol.get_id()))


def start_member_replication(lvol_id, pol, target, defer_peer_placement=False):
    """Point one volume at *pol* and start replicating to *target*, WITHOUT
    touching consistency-group membership.

    Mirrors :func:`attach_policy`'s tail (set the policy pointer, start
    replication, roll the pointer back on failure), but adds no group member.
    ``attach_policy`` adds the volume to the policy's group first; the
    group-replication path (``consistency_group_controller.attach_group_policy``)
    calls this for members that ALREADY belong to the group, so re-adding them
    would reset their generation epochs (``add_member_to_group`` stamps a fresh
    ``joined_seq``) and tear the group's snapshot history.

    ``defer_peer_placement`` is passed to replication_start.
    """
    lvol = db.get_lvol_by_id(lvol_id)
    _refuse_encrypted(lvol)
    lvol.replication_policy_id = pol.get_id()
    lvol.write_to_db()
    ret = lvol_controller.replication_start(
        lvol_id,
        replication_cluster_id=target.target_cluster_id,
        mode=pol.mode,
        interval_min=pol.interval_min,
        from_policy=True,
        defer_peer_placement=defer_peer_placement,
    )
    if not ret:
        fresh = db.get_lvol_by_id(lvol_id)
        fresh.replication_policy_id = ""
        fresh.write_to_db()
        raise ReplicationConfigError(
            f"Could not start replication of {lvol_id} to target {target.target_name}")
    return True


def stop_member_replication(lvol_id):
    """Stop one volume replicating and purge its internal replication snapshots,
    WITHOUT touching consistency-group membership.

    Mirrors :func:`detach_policy`'s tail (cutover guard, clear the policy
    pointer, stop streaming, purge internal snapshots), but leaves the volume in
    its group: the group-replication path (``detach_group_policy``) disables
    replication for a group whose members stay grouped by their label. Idempotent
    no-op when the volume follows no policy.
    """
    lvol = db.get_lvol_by_id(lvol_id)
    if not lvol.replication_policy_id:
        logger.info("Volume %s follows no replication policy; stop is a no-op", lvol_id)
        return True
    rep = _active_relationship(lvol_id)
    if _cutover_blocks_release(lvol, rep):
        raise ReplicationConfigError(
            f"Volume {lvol_id} has a cutover in flight; wait for it to finish "
            f"before stopping its replication")
    lvol.replication_policy_id = ""
    lvol.write_to_db()
    lvol_controller.replication_stop(lvol_id, from_policy=True)
    removed = _purge_internal_replication_snapshots(lvol_id)
    logger.info("Volume %s replication stopped (%d internal replication "
                "snapshot(s) removed)", lvol_id, removed)
    return True


def attach_policy(lvol_id, policy):
    """Put a volume under a policy and start replicating.

    Changing policy is detach-then-attach, so the delta base on the old target is
    dropped and replication to the new target starts FULL. That is intended, but
    it is expensive for a large volume.
    """
    lvol = db.get_lvol_by_id(lvol_id)
    _refuse_encrypted(lvol)
    pol = _resolve_policy(policy)
    target = db.get_replication_target_by_id(pol.target_id)

    if pol.status != ReplicationPolicy.STATUS_ACTIVE:
        raise ReplicationConfigError(f"Replication policy {pol.policy_name} is not active")
    if target.status != ReplicationTarget.STATUS_ACTIVE:
        raise ReplicationConfigError(f"Replication target {target.target_name} is not active")

    current = getattr(lvol, 'replication_policy_id', '')
    if current and current.split('/')[-1] == pol.uuid:
        logger.info("Volume %s already follows policy %s", lvol_id, pol.policy_name)
        return True
    if current:
        logger.info("Volume %s changes policy: detaching from %s first", lvol_id, current)
        detach_policy(lvol_id)
        lvol = db.get_lvol_by_id(lvol_id)

    if getattr(pol, "consistency_group", False):
        # Requirement 1: all members share one LVS. Checked BEFORE any state
        # is written, so a failed attachment leaves the volume untouched.
        from simplyblock_core.controllers import consistency_group_controller
        consistency_group_controller.add_member(pol, lvol)

    lvol.replication_policy_id = pol.get_id()
    lvol.write_to_db()
    ret = lvol_controller.replication_start(
        lvol_id,
        replication_cluster_id=target.target_cluster_id,
        mode=pol.mode,
        interval_min=pol.interval_min,
        from_policy=True,
    )
    if not ret:
        # Do not leave the volume pointing at a policy that never started.
        lvol = db.get_lvol_by_id(lvol_id)
        lvol.replication_policy_id = ""
        lvol.write_to_db()
        if getattr(pol, "consistency_group", False):
            from simplyblock_core.controllers import consistency_group_controller
            consistency_group_controller.remove_member(pol.get_id(), lvol_id)
        raise ReplicationConfigError(
            f"Could not start replication of {lvol_id} to target {target.target_name}")
    logger.info("Volume %s now follows policy %s (target %s)",
                lvol_id, pol.policy_name, target.target_name)
    return True


def detach_policy(lvol_id):
    """Take a volume out of its policy and leave no replication residue.

    Stops replication, cancels the queued tasks, and deletes the volume's
    INTERNAL replication snapshots on the source AND on the target. User
    snapshots are never touched, and a target snapshot that a live volume is
    cloned from is kept: deleting it reaches SPDK as
    ``bdev_lvol_delete(sync=False)``, which frees the blocks immediately, so a
    failed-over volume built on it would start reading zeros.
    """
    lvol = db.get_lvol_by_id(lvol_id)

    if not lvol.replication_policy_id:
        # Idempotent no-op: there is no policy to detach and no policy
        # residue to clean. Returning early also keeps a detach from
        # reaching through and stopping a LEGACY (start/stop path) replication
        # the volume may be running, which no policy ever owned.
        logger.info("Volume %s follows no replication policy; detach is a no-op", lvol_id)
        return True

    rep = _active_relationship(lvol_id)
    if _cutover_blocks_release(lvol, rep):
        raise ReplicationConfigError(
            f"Volume {lvol_id} has a cutover in flight; wait for it to finish "
            f"before detaching the replication policy")

    detached_policy_id = lvol.replication_policy_id
    lvol.replication_policy_id = ""
    lvol.write_to_db()

    if detached_policy_id:
        try:
            pol = db.get_replication_policy_by_id(detached_policy_id)
        except KeyError:
            pol = None
        if pol is not None and getattr(pol, "consistency_group", False):
            from simplyblock_core.controllers import consistency_group_controller
            consistency_group_controller.remove_member(pol.get_id(), lvol_id)

    # Stops streaming and cancels the non-DONE FN_SNAPSHOT_REPLICATION tasks.
    lvol_controller.replication_stop(lvol_id, from_policy=True)
    # The spare landing volume kept ready on the destination has no transfer
    # to serve any more.
    from simplyblock_core import replication_spare
    replication_spare.discard(lvol_id)

    if lvol.replication_demote_state in (LVol.REPLICATION_DEMOTE_PENDING,
                                         LVol.REPLICATION_DEMOTE_DONE):
        # A demoted volume is a fail-over source whose successor is being
        # (or is about to be) cloned on the other side from the newest
        # replicated copy. That copy's data lives in its CHAIN -- every
        # internal snapshot below it -- so none of them may go while the
        # volume is demoted: Ramen's relocate deletes the source side's
        # VolumeReplication right after the demote, the driver turns that
        # into this detach, and the purge deleted the 13 ancestors of the
        # fail-over point 13 seconds before the promote cloned from it
        # (2026-10-01, wp-db on the real test bed). The chain goes with the
        # volume: the promote deletes the demoted predecessor, and
        # delete_lvol takes its snapshots along.
        logger.info("Volume %s detached from its replication policy; it is "
                    "demoted (%s), so its internal replication snapshots stay "
                    "until the volume itself is deleted",
                    lvol_id, lvol.replication_demote_state)
        return True

    removed = _purge_internal_replication_snapshots(lvol_id)
    logger.info("Volume %s detached from its replication policy (%d internal "
                "replication snapshot(s) removed)", lvol_id, removed)
    return True


def _purge_internal_replication_snapshots(lvol_id):
    """Delete the volume's internal replication snapshots, target copy first.

    The volume's NEWEST fully replicated pair -- the source record and its
    target copy -- survives unconditionally: it is the last recovery point,
    and a detach cannot know whether one is about to be needed. An unplanned
    failover reaches this purge with NO demote (nothing was reachable to
    demote) and NO dependent clone (the promote races this very teardown),
    because Ramen deletes the source side's VolumeReplication while flipping
    its VRG to Secondary; with only the demote and clone guards, the purge
    deleted the fail-over point mid-failover and the clone selector
    409-looped forever against a dead source (confirmed live 2026-09-25).
    Deleting the volume does not release it either: delete_lvol keeps the
    snapshots taken OF a volume, and the pair is what a relocate back clones
    the volume home from after the demoted source was deleted.

    For a consistency-group member, every snapshot of the group's newest
    complete generation survives as well (replication_recovery_points).
    """
    removed = 0
    handled = set()                               # never issue a delete twice
    demote_snapshot_id = db.get_lvol_by_id(lvol_id).replication_demote_snapshot_id
    newest_replicated_id = ""
    replicated = [
        s for s in db.get_snapshots()
        if not s.deleted and s.lvol and s.lvol.get_id() == lvol_id
        and s.snap_type == SnapShot.TYPE_INTERNAL
        and s.target_replicated_snap_uuid
    ]
    if replicated:
        newest_replicated_id = max(replicated, key=lambda s: s.created_at).get_id()
    # The newest complete generation of every group this volume took group
    # snapshots for survives too, on both sides: a member's own newest pair need
    # not be part of the group's newest COMPLETE generation (another member may
    # not have shipped it yet), and the group restores only as one cut.
    group_keep = replication_recovery_points.group_recovery_point_ids(
        {getattr(s, "group_id", "") for s in db.get_snapshots()
         if not s.deleted and s.lvol and s.lvol.get_id() == lvol_id}, db=db)
    for snap in db.get_snapshots():
        if snap.deleted or not snap.lvol or snap.lvol.get_id() != lvol_id:
            continue
        if snap.snap_type != SnapShot.TYPE_INTERNAL:
            continue                                  # user snapshots stay
        if snap.get_id() in handled:
            continue
        target_uuid = snap.target_replicated_snap_uuid or snap.source_replicated_snap_uuid
        if target_uuid and target_uuid not in handled:
            handled.add(target_uuid)
            if _has_dependent_clone(target_uuid):
                logger.info("Keeping replicated snapshot %s: a volume is cloned from it",
                            target_uuid)
            elif snap.get_id() == demote_snapshot_id:
                # This is the exact snapshot demote_lvol fenced the volume on
                # -- the volume is currently demoted and awaiting a pending
                # fail-over, and this target copy is the fail-over point a
                # PromoteVolume call may still need, even with no clone from
                # it yet. Deleting it strands every subsequent fail-over
                # attempt with "No replicated snapshot on target yet" for an
                # otherwise perfectly healthy, still-demoted volume (confirmed
                # live 2026-09-24, Ramen relocate M-02).
                logger.info("Keeping replicated snapshot %s: volume is demoted, "
                            "awaiting a pending fail-over", target_uuid)
            elif snap.get_id() == newest_replicated_id:
                # The newest fully replicated pair is the volume's last
                # recovery point and survives every detach (see docstring).
                logger.info("Keeping replicated snapshot %s: it is the volume's "
                            "newest replicated recovery point", target_uuid)
            elif target_uuid in group_keep or snap.get_id() in group_keep:
                logger.info("Keeping replicated snapshot %s: it belongs to its "
                            "consistency group's newest replicated generation", target_uuid)
            else:
                try:
                    db.get_snapshot_by_id(target_uuid)
                except KeyError:
                    pass                              # already gone
                else:
                    if snapshot_controller.delete(target_uuid):
                        removed += 1
                    else:
                        logger.warning("Could not delete remote snapshot copy %s", target_uuid)
        handled.add(snap.get_id())
        if _has_dependent_clone(snap.get_id()):
            logger.info("Keeping source snapshot %s: a volume is cloned from it", snap.get_id())
            continue
        if snap.get_id() == newest_replicated_id:
            # The pair's source half: last_replicated_target_snapshot resolves
            # by SOURCE snapshot id first, so the source record must survive
            # alongside the target copy preserved above.
            logger.info("Keeping source snapshot %s: it is the volume's "
                        "newest replicated recovery point", snap.get_id())
            continue
        if snap.get_id() in group_keep:
            logger.info("Keeping source snapshot %s: it belongs to its consistency "
                        "group's newest replicated generation", snap.get_id())
            continue
        if snap.get_id() == demote_snapshot_id:
            # last_replicated_target_snapshot resolves its candidates by
            # SOURCE snapshot id first (each completed replication task names
            # one in task.function_params["snapshot_id"]) and only then reads
            # target_replicated_snap_uuid off that record. Deleting this
            # source copy makes the whole candidate disappear before its
            # (already-preserved, see above) target copy is ever consulted --
            # the exact same "No replicated snapshot on target yet" stranding
            # this function exists to prevent, just reached from the other
            # side of the pair.
            logger.info("Keeping source snapshot %s: volume is demoted, "
                        "awaiting a pending fail-over", snap.get_id())
            continue
        if snapshot_controller.delete(snap.get_id()):
            removed += 1
        else:
            logger.warning("Could not delete internal snapshot %s", snap.get_id())
    return removed


def _has_dependent_clone(snapshot_uuid):
    from simplyblock_core.models.lvol_model import LVol
    for lvol in db.get_mini_lvols():
        if lvol.cloned_from_snap != snapshot_uuid:
            continue
        if lvol.status == LVol.STATUS_IN_DELETION:
            continue
        return True
    return False


# --------------------------------------------------------------------------- #
# Group fail-over
# --------------------------------------------------------------------------- #

def _group_and_standalone(policy, volumes):
    """Partition a policy's volumes into consistency-group members and volumes
    that merely share the policy.

    Membership is what makes a cut crash-consistent: a member carries its
    group_id, and those fail over together pinned to one common group
    generation, while volumes with no group_id fail over per volume. The legacy
    consistency_group flag predates group_id and treats the WHOLE policy as one
    group. Mixing the two tore a group fail-over apart: a policy shared by a
    group and an unrelated volume demanded a group generation for the non-member
    and refused the whole set ("generation N lacks <standalone volume>", live
    2026-09-27). Returns (group_members, standalone)."""
    if (getattr(policy, "consistency_group", False)
            and not any(getattr(v, "group_id", "") for v in volumes)):
        return list(volumes), []          # legacy policy-owned group
    group_members = [v for v in volumes if getattr(v, "group_id", "")]
    standalone = [v for v in volumes if not getattr(v, "group_id", "")]
    return group_members, standalone


def _failover_group_members(policy, group_members, label):
    """Fail over a set of consistency-group members as ONE crash-consistent unit,
    pinned to a common group generation. Returns per-member result dicts (all
    ``failed`` with the reason when no common generation qualifies)."""
    if not group_members:
        return []
    try:
        _, pinned = _resolve_group_failover_generation(policy, group_members)
    except ReplicationConfigError as e:
        logger.error("Group fail-over of %s refused: %s", label, e)
        return [{"lvol_id": v.get_id(), "status": "failed", "detail": str(e)}
                for v in group_members]
    return _failover_volumes(group_members, label, pinned=pinned)


def failover_policy(policy_id):
    """Fail over every volume following *policy_id*. Idempotent per volume.

    Consistency-group members fail over as ONE unit pinned to a common group
    generation (see _resolve_group_failover_generation); volumes that only share
    the policy fail over per volume. See _group_and_standalone for why the two
    must be kept apart.
    """
    policy = db.get_replication_policy_by_id(policy_id)
    volumes = db.get_lvols_by_replication_policy(policy.get_id())
    group_members, standalone = _group_and_standalone(policy, volumes)
    results = _failover_group_members(policy, group_members, f"policy {policy.policy_name}")
    if standalone:
        results.extend(_failover_volumes(standalone, f"policy {policy.policy_name}"))
    return results


def _members_reachable(members):
    """True when every member's storage node answers. This is the reachability
    test BOTH promote early-exits depend on: a member whose source is down or gone
    is an UNPLANNED fail-over, which the live-primary exit must decline and the
    failed-home exit must NOT mistake for a Ramen re-drive (finding #29)."""
    for m in members:
        try:
            if not lvol_controller.replication_source_online(m):
                return False                   # source down -> unplanned fail-over
        except KeyError:
            return False                       # source gone -> unplanned fail-over
    return True


def _members_are_live_primary(members):
    """True when every member is still the UNTOUCHED serving primary on its own
    cluster: not demoted, not failed over, and its storage node online.

    A promote of such members is the origin-primary / steady-state case (protect),
    not a hand-off -- the group path's counterpart of the per-volume endpoint's
    `planned && demote != DONE` guard, inferred from state because the driver does
    not forward the planned/forced flag for a group (its PromoteGroup comment:
    "the planned/forced split is the backend group failover's own concern").

    The three ways a promote IS a real hand-off, each disqualifying the no-op --
    the SAME distinctions the standalone volume fail-over draws (see the volume
    endpoint's `failover` guard and lvol_controller.replication_source_online):

      * **Demote in progress/done** -- a PLANNED relocate demotes the source first,
        and the source stays ONLINE throughout, so source health alone cannot tell
        a relocate from protect; the demote state can. This is the case source
        health would otherwise misread.
      * **Already failed over** -- a settled relationship means the copy lives on
        the peer now; a re-promote is a resume, not steady state.
      * **Source down** -- an UNPLANNED fail-over, where there is no demote to key
        off because the source died first. Decided by the SAME source-health check
        the standalone path uses (replication_source_online).
    """
    for m in members:
        if getattr(m, "replication_demote_state", ""):
            return False                       # a planned hand-off (relocate), source stays up
        if _settled_relationship(m.get_id()) is not None:
            return False                       # already failed over -> a resume
    return _members_reachable(members)         # source down/gone -> unplanned fail-over


def failover_group(group):
    """Fail over ONLY the members of consistency group *group*, as one
    crash-consistent unit (design-csi-addons-replication.md §14.4). Volumes that
    merely share the group's replication policy are NOT touched -- they carry
    their own DR lifecycle (e.g. a single-PVC workload under its own DRPC). This
    is the VGR fail-over entry point; failover_policy is the policy-wide one.
    """
    policy = None
    if group.policy_id:
        try:
            policy = db.get_replication_policy_by_id(group.policy_id)
        except KeyError:
            policy = None
    members = []
    if policy is not None:
        members = [v for v in db.get_lvols_by_replication_policy(policy.get_id())
                   if getattr(v, "group_id", "") == group.get_id()]
    if members:
        # Origin-primary promote (protect / steady state) is NOT a fail-over.
        # csi-addons calls PromoteGroup whenever the VGR is Primary -- including on
        # its own origin cluster during protect -- and the group path has no
        # equivalent of the per-volume endpoint's `planned && demote != DONE -> 409`
        # guard. Without this check every protect-promote cloned the still-primary
        # members to the target and stopped their replication, pre-staging hollow
        # clones and breaking protect (live 2026-09-27). When the members are still
        # the live primary here (their source nodes are online and none has failed
        # over), the promote is a no-op success; only a genuine fail-over -- the
        # source is down -- clones and completes.
        if _members_are_live_primary(members):
            logger.info("Promote of consistency group %s is a no-op: its %d "
                        "member(s) are the live primary on this cluster, not a "
                        "fail-over", group.group_name, len(members))
            return [{"lvol_id": m.get_id(), "status": "already_primary"}
                    for m in members]
        # Demoted here, and the group's peer is on another control plane. A
        # promote on the peer deletes the demoted predecessors in its own
        # records only, so these members outlive the hand-off and still carry
        # an earlier fail-home's mark: read below as a re-drive, the promote
        # reported success without serving (bed run 20261205-0149-ebs-splitdr,
        # F5: WordPress's third move home made no clone and its disk never
        # came up).
        if all(getattr(m, "replication_demote_state", "") == LVol.REPLICATION_DEMOTE_DONE
               for m in members) and _policy_targets_peer(policy):
            return _promote_demoted_group_from_peer(group, policy, members)
        # Fail-back already completed. After _failback_group clones the peer's
        # members HOME, this group's members ARE those home clones -- each the
        # settled TARGET of the reverse relationship. Ramen re-drives PromoteGroup
        # every reconcile, so the re-promote must report success. _failover_group_members
        # resolves the fail-over generation SOURCE-keyed (via _active_relationship),
        # so it reads these target-side members as pending, finds no generation that
        # qualifies for them, and refuses with "mixed-generation fail-over" -- leaving
        # the relocate stuck although the data is already home (live 2026-09-28).
        #
        # Only when the members are REACHABLE here, exactly as the live-primary exit
        # requires. The "failed home" mark is permanent, so after a fail-back it stays
        # on the member forever; a later UNPLANNED fail-over away from home -- home
        # partitioned, these nodes down -- is a real fail-over, not a re-drive, and
        # must fall through to _failover_group_members. Without the reachability gate
        # it returned success without promoting and the target attached the disk from
        # the dead home site (finding #29, WordPress stuck 77 min, 2026-10-10).
        if (all(_failed_home_relationship(m.get_id()) is not None for m in members)
                and _members_reachable(members)):
            logger.info("Promote of consistency group %s is a no-op: its %d "
                        "member(s) already failed home to this cluster",
                        group.group_name, len(members))
            return [{"lvol_id": m.get_id(), "status": "failed_over",
                     "target_lvol_id": m.get_id()} for m in members]
        return _failover_group_members(policy, members,
                                       f"consistency group {group.group_name}")
    # The local group has no live member to drive the promote. Three cases, told
    # apart by the peer group of the same name (the one a hand-off forms):
    peer = _resolve_peer_group(group, policy)
    peer_members = []
    if peer is not None:
        peer_members = [v for v in db.get_lvols(peer.cluster_id)
                        if getattr(v, "group_id", "") == peer.get_id()]
    former_policy = getattr(policy, "policy_name", "") if policy is not None else ""
    if peer_members and _members_are_live_primary(peer_members):
        # 1. Already promoted onto the peer: its members are the serving primary
        #    (not demoted, not down). Ramen re-drives the promote every reconcile;
        #    cloning them "home" here would undo the move it just made. The
        #    re-drive also heals a promote that left the peer group replicating
        #    nowhere (attach_reverse_replication is a no-op once attached).
        logger.info("Promote of consistency group %s is a no-op: its peer group %s "
                    "on %s serves it", group.group_name, peer.group_name, peer.cluster_id)
        _attach_reverse_replication(
            peer, group.cluster_id, former_policy)
        return [{"lvol_id": m.get_id(), "status": "failed_over", "target_lvol_id": m.get_id()}
                for m in peer_members]
    if peer_members:
        # 2. Fail-BACK. The members were failed over and now live in the peer
        #    group, which was demoted (relocate back) or is down. Promoting the
        #    empty local group clones nothing (the silent fail-back no-op caught
        #    live 2026-09-27, where the workload kept writing to the peer's clones
        #    while the promote reported success). Clone the peer's members home --
        #    the group analog of the driver's resolveToLocalReplica.
        results = _failback_group(group, policy, peer=peer)
        if _any_promoted(results):
            # Home again: replicate back toward the cluster the members came from.
            _attach_reverse_replication(
                group, peer.cluster_id, former_policy)
        return results
    # 3. Fail-over from the replicated generation. The members were demoted and
    #    their volumes deleted -- a relocate does that, a relocate back needs it --
    #    and the group was detached, so neither members nor policy can drive a
    #    fail-over. The group's newest complete replicated generation survives on
    #    the peer (2026-10-04, WordPress relocate: promote on site B refused with
    #    "not attached to a replication policy" against the emptied source group).
    results = _failover_group_from_target_copies(group)
    if not results:
        # 4. Fail-back across control planes. The peer group is in the peer's
        #    records, not here, so neither case 1 nor 2 saw it; its members'
        #    last data came home as copies on this cluster, tagged with the
        #    peer's group (bed run 20261203-0241-ebs-splitdr, F3: the relocate
        #    back refused with "promoted no members").
        return _failback_group_from_local_copies(group, policy, former_policy)
    _attach_promoted_peer(group, results, former_policy)
    return results


def _policy_targets_peer(policy):
    """Whether *policy* replicates to a cluster on a peer control plane."""
    try:
        target = db.get_replication_target_by_id(policy.target_id)
    except KeyError:
        return False
    return target.has_peer()


def _promote_demoted_group_from_peer(group, policy, members):
    """Promote *group*, whose *members* were demoted here and handed to the peer
    control plane, from the newest generation the peer shipped back.

    The members are what the peer took over from, and its data has moved on
    since. They hold the name and NQN the clones home must take, so they are
    deleted first, which leaves the group as case 4 of failover_group finds it
    after a first relocate. Their own snapshots stay: delete_lvol never removes
    a snapshot taken of the volume, and the peer's copies here may chain onto
    one. Nothing is deleted while this cluster holds no generation of the peer's
    group to clone from; the promote fails and is asked again. A delete is
    asynchronous, and a member keeps its name until its record is gone, so the
    promote waits for that (bounded) and fails, to be asked again, if it is
    still there."""
    if not _peer_generation_here(group):
        detail = (f"consistency group {group.group_name} was demoted here, and no "
                  "generation of its peer group has replicated back yet")
        logger.warning("Promote of %s refused", detail)
        return [{"lvol_id": m.get_id(), "status": "failed", "detail": detail}
                for m in members]
    for m in members:
        try:
            lvol_controller.delete_lvol(m)
        except Exception as e:                       # noqa: BLE001 -- refuse, Ramen asks again
            logger.error("Promote of consistency group %s: demoted member %s not deleted: %s",
                         group.group_name, m.get_id(), e)
            return [{"lvol_id": m.get_id(), "status": "failed",
                     "detail": f"demoted member not deleted: {e}"} for m in members]
        logger.info("Promote of consistency group %s: deleted demoted member %s, which "
                    "the peer took over from", group.group_name, m.get_id())
    left = _wait_members_gone(members)
    if left:
        detail = (f"consistency group {group.group_name}: demoted member(s) "
                  f"{', '.join(m.get_id() for m in left)} still being deleted after "
                  f"{DEMOTED_MEMBER_DELETE_WAIT_SEC}s; they hold the name the clone home takes")
        logger.warning("Promote refused: %s", detail)
        return [{"lvol_id": m.get_id(), "status": "failed", "detail": detail} for m in members]
    group = db.get_consistency_group_by_id(group.get_id())
    return _failback_group_from_local_copies(group, policy, getattr(policy, "policy_name", ""))


# How long a demoted group's promote waits for its members' deletes to finish.
# A volume's delete is asynchronous: its record stays (in_deletion) until the
# storage node has removed it, and with it the volume's name, which the clone
# home must take. About 26 s on the bed (2026-12-05). Well under the CSI
# driver's 120 s request timeout, so a slow wait is a refusal Ramen retries,
# not a second promote racing the first.
DEMOTED_MEMBER_DELETE_WAIT_SEC = 60


def _members_still_here(members):
    """The *members* whose records are still in the database."""
    left = []
    for m in members:
        # A KeyError is the delete having finished: the record is gone.
        with contextlib.suppress(KeyError):
            left.append(db.get_lvol_by_id(m.get_id()))
    return left


def _wait_members_gone(members):
    """Wait, bounded by DEMOTED_MEMBER_DELETE_WAIT_SEC, for the records of the
    deleted *members* to go; return those still there."""
    return Retrying(
        stop=stop_after_delay(DEMOTED_MEMBER_DELETE_WAIT_SEC),
        wait=wait_fixed(2),
        retry=retry_if_result(bool),
        retry_error_callback=lambda state: state.outcome.result() if state.outcome else members,
    )(_members_still_here, members)


def _peer_groups_copied_here(group):
    """Ids of the peer groups named like *group* with copies on its cluster,
    newest first: an older one is from an earlier hand-off."""
    own = (group.get_id() or "").split("/")[-1]
    candidates: dict[str, int] = {}
    for snap in db.get_snapshots(group.cluster_id):
        gid = (getattr(snap, "group_id", "") or "").split("/")[-1]
        name = (getattr(snap, "source_group", None) or {}).get("group_name", "")
        if gid and gid != own and name == group.group_name:
            candidates[gid] = max(candidates.get(gid, 0), getattr(snap, "created_at", 0) or 0)
    return sorted(candidates, key=lambda g: candidates[g], reverse=True)


def _peer_generation_here(group):
    """Whether *group*'s cluster holds a complete generation of a peer group
    named like it."""
    for gid in _peer_groups_copied_here(group):
        _, _, copies = replication_recovery_points.newest_group_generation(gid, db=db)
        if any(getattr(c, "cluster_id", "") == group.cluster_id for c in copies):
            return True
    return False


def _failback_group_from_local_copies(group, policy, former_policy):
    """Fail-back of *group* when the group it came back from is on a peer
    control plane: clone home the newest complete generation of the peer's
    group of the same name from its copies on this cluster, as the fail-over
    with the source cut off does (failover_replicated_group). The clones rejoin
    *group* by name, and replicate back toward the peer.

    Empty when there are no such copies, or when the peer's cluster cannot be
    told: the copies name the peer's group but not its cluster, which comes
    from *group*'s policy target, or from the only peer target here."""
    peer_cluster_id = _peer_cluster_of_group(group, policy)
    if not peer_cluster_id:
        return []
    for gid in _peer_groups_copied_here(group):
        peer = ConsistencyGroup()
        peer.uuid, peer.cluster_id, peer.group_name = gid, peer_cluster_id, group.group_name
        results = _failover_group_from_target_copies(peer, on_cluster=group.cluster_id,
                                                     source_cut_off=True)
        if not results:
            continue
        logger.info("Fail-back of consistency group %s from the copies of peer group %s "
                    "(cluster %s) on this cluster", group.group_name, gid, peer_cluster_id)
        if _any_promoted(results):
            _attach_reverse_replication(group, peer_cluster_id, former_policy)
        return results
    return []


def _peer_cluster_of_group(group, policy):
    """The cluster on a peer control plane that *group* replicates with: its
    policy's target when that is a peer, else the only peer target of its
    cluster; empty when there is none, or several and no policy to choose."""
    if policy is not None:
        try:
            target = db.get_replication_target_by_id(policy.target_id)
        except KeyError:
            target = None
        if target is not None and target.has_peer():
            return target.target_cluster_id
    peers = {t.target_cluster_id for t in db.get_replication_targets(group.cluster_id)
             if t.has_peer()}
    if len(peers) == 1:
        return peers.pop()
    if peers:
        logger.error("Fail-back of consistency group %s: several peer clusters %s and no "
                     "policy to choose one", group.group_name, sorted(peers))
    return ""


def _attach_reverse_replication(group, toward_cluster_id, former_policy):
    """consistency_group_controller.attach_reverse_replication, imported here:
    the two controllers import each other."""
    from simplyblock_core.controllers import consistency_group_controller
    try:
        return consistency_group_controller.attach_reverse_replication(group, toward_cluster_id, former_policy)
    except Exception as e:                          # noqa: BLE001 -- the promote stands regardless
        logger.error("Reverse replication of consistency group %s toward %s not set up: %s",
                     getattr(group, "group_name", group), toward_cluster_id, e)
        return None


def _any_promoted(results):
    """Whether any member of a promote's per-member results came up."""
    return any(r.get("status") in ("failed_over", "already_primary") for r in results or [])


def _attach_promoted_peer(group, results, former_policy):
    """After a fail-over from the replicated copy, attach the group that now
    holds the clones (the peer group of the same name, reconstituted by the
    hand-off) to its cluster's policy toward *group*'s cluster."""
    if not _any_promoted(results):
        return
    target_ids = [r.get("target_lvol_id") for r in results if r.get("target_lvol_id")]
    for lvol_id in target_ids:
        try:
            clone = db.get_lvol_by_id(lvol_id)
        except KeyError:
            continue
        gid = getattr(clone, "group_id", "")
        if not gid:
            continue
        try:
            peer = db.get_consistency_group_by_id(gid)
        except KeyError:
            continue
        _attach_reverse_replication(peer, group.cluster_id, former_policy)
        return
    logger.warning("Fail-over of consistency group %s: the clones belong to no group on "
                   "the peer; nothing to replicate back", group.group_name)


def _resolve_peer_group(group, policy):
    """The group of the same name on another cluster: through the policy's
    replication target when the group still has one, else by name on any other
    cluster (a detached group keeps its name, and hand-offs key groups by it)."""
    if policy is not None:
        peer = _resolve_active_peer_group(group, policy)
        if peer is not None:
            return peer
    name = getattr(group, "group_name", "")
    if not name or not hasattr(db, "get_consistency_groups"):
        return None
    for other in db.get_consistency_groups():
        if (other.get_id() != group.get_id() and other.cluster_id != group.cluster_id
                and getattr(other, "group_name", "") == name):
            return other
    return None


def _lvol_handle(lvol, cluster_id=""):
    """``<cluster>:<pool>:<lvol>`` -- the handle a PersistentVolume carries for
    *lvol*. *cluster_id* is used when given (a relationship records it); else it
    is the cluster of the volume's node."""
    if not cluster_id:
        try:
            cluster_id = db.get_storage_node_by_id(lvol.node_id).cluster_id
        except KeyError:
            cluster_id = ""
    pool = getattr(lvol, "pool_uuid", "") or ""
    if not (cluster_id and pool):
        return ""
    return f"{cluster_id}:{pool}:{lvol.get_id()}"


def lineage_origin(lvol_id, reps=None):
    """``(lvol_record, cluster_id)`` of the volume *lvol_id*'s lineage started
    from, by this control plane's relationships (*reps*, oldest first; read
    here when not given); ``(None, "")`` when *lvol_id* is its own origin."""
    if reps is None:
        reps = db.get_lvol_replication_objects()
    return _lineage_origin(lvol_id, list(reps))


def _lineage_origin(lvol_id, reps):
    """The volume a lineage started from: follow relationships TARGET -> SOURCE
    back to the oldest source. Returns ``(lvol_record, cluster_id)`` of that
    origin, or ``(None, "")`` when *lvol_id* is no relationship's target (it is
    its own origin; the caller has its record). *reps* is
    db.get_lvol_replication_objects() (oldest first)."""
    origin, cluster = None, ""
    current = lvol_id
    for _ in range(64):                           # defensive hop bound
        step = None
        for rep in reversed(reps):                # newest first
            tgt = rep.target_lvol.get_id() if rep.target_lvol else ""
            if tgt == current and rep.source_lvol is not None:
                step = rep
                break
        if step is None:
            break
        origin, cluster = step.source_lvol, step.source_cluster_id
        if origin.get_id() == current:
            break
        current = origin.get_id()
    return origin, cluster


def _is_superseded_failed_over_source(lvol_id, reps):
    """True when *lvol_id* is the SOURCE of a failed-over relationship: a former
    primary whose writes already moved to the peer's clone after an unplanned
    failover.

    Its volume still exists -- a re-protect deletes it only once the demote
    completes, unlike a relocate, which deletes the demoted members up front -- so
    it is still an open member of its group. But it no longer holds the group's
    live data, so resolve_group must not let it keep the group marked active (#33):
    counting it names the retired group for the window before deletion, and the
    driver resolves a re-protect resync to the group's active end, so that resync
    lands on the retired group instead of the live peer.

    The discriminator is the relationship state, the same one
    consistency_group_controller._members_are_superseded_source keys on for the
    demote; *reps* is db.get_lvol_replication_objects()."""
    for rep in reps:
        if (rep.state == LVolReplication.STATE_FAILED_OVER
                and rep.source_lvol is not None
                and rep.source_lvol.get_id() == lvol_id):
            return True
    return False


def resolve_group(group):
    """Where the data of consistency group *group* lives NOW, keyed the way
    PersistentVolumes keep it.

    A PV keeps its original volume handle across every move, and a VGR keeps its
    original group handle. After a relocate the source group is legitimately
    empty (its demoted members are deleted, so a relocate back is possible) and
    the data lives in the peer group of the same name, as clones whose
    relationships lead back to the original volumes (failover_from_replicated_copy,
    fail-back). The CSI driver resolves the original group handle through this:

    * ``active``: the group holding live members -- *group* itself while it has
      any, else its peer group (_resolve_peer_group) when that has; None when
      neither has (nothing serves the data).
    * ``members``: one entry per lineage with a live volume at its end:
      ``origin_handle`` (the handle the PV carries: the oldest volume of the
      lineage, from the relationship record, which outlives the volume) and
      ``active_handle`` (the volume serving the data now).

    The lineages are found from the open members of both groups and from every
    relationship whose source or target volume record names either group, so a
    group emptied by a relocate still lists the PVs it protected."""
    policy = None
    if group.policy_id:
        try:
            policy = db.get_replication_policy_by_id(group.policy_id)
        except KeyError:
            policy = None
    peer = _resolve_peer_group(group, policy)
    group_ids = {group.get_id()} | ({peer.get_id()} if peer is not None else set())

    def open_members(g):
        if g is None:
            return []
        return [v for v in db.get_lvols(g.cluster_id)
                if getattr(v, "group_id", "") == g.get_id()
                and v.status != LVol.STATUS_IN_DELETION]

    own, peer_own = open_members(group), open_members(peer)
    reps = db.get_lvol_replication_objects()
    # The active group is the one holding LIVE data. A superseded failed-over
    # source is still an open member until the demote deletes it, but its data has
    # moved to the peer's clone, so it must not count toward "active" -- otherwise
    # a re-protected old primary names itself active for the window before its
    # members are deleted, and the driver's resync resolves to the retired group
    # (#33). The full open sets still seed the member lineages below.
    own_live = [v for v in own if not _is_superseded_failed_over_source(v.get_id(), reps)]
    peer_live = [v for v in peer_own if not _is_superseded_failed_over_source(v.get_id(), reps)]
    active = group if own_live else (peer if peer_live else None)

    candidates = {v.get_id(): v for v in own + peer_own}
    for rep in reps:
        for side in (rep.source_lvol, rep.target_lvol):
            if side is not None and getattr(side, "group_id", "") in group_ids:
                candidates.setdefault(side.get_id(), side)

    members: dict[str, dict[str, str]] = {}
    for lvol_id, record in candidates.items():
        origin, origin_cluster = _lineage_origin(lvol_id, reps)
        if origin is None:
            origin, origin_cluster = record, ""
        if origin.get_id() in members:
            continue
        active_id = _resolve_active_lvol(origin.get_id())
        try:
            live = db.get_lvol_by_id(active_id)
        except KeyError:
            continue                              # the lineage ended: nothing to resolve to
        if live.status == LVol.STATUS_IN_DELETION:
            continue
        origin_handle = _lvol_handle(origin, origin_cluster)
        active_handle = _lvol_handle(live)
        if origin_handle and active_handle:
            members[origin.get_id()] = {"origin_handle": origin_handle,
                                        "active_handle": active_handle}
    return {
        "active_cluster_id": active.cluster_id if active is not None else "",
        # The bare group uuid: a "cg:<cluster>:<group>" handle carries that, while
        # get_id() is "<cluster>/<uuid>".
        "active_group_id": active.uuid if active is not None else "",
        "members": sorted(members.values(), key=lambda m: m["origin_handle"]),
    }


def _failover_group_from_target_copies(group, on_cluster="", source_cut_off=False):
    """Fail *group* over from its newest complete replicated generation, cloning
    every member from its copy on the peer (replication_recovery_points). The
    template of each clone is the volume record embedded in the member's source
    snapshot, so the clone keeps the volume's identity; when that snapshot is
    gone, the source volume's record the copy carries stands in, and failing
    that the copy's own record. Idempotent: a member whose copy already has a
    live clone reports that clone.

    *on_cluster* limits the copies to that cluster. *source_cut_off* is the
    fail-over ordered on the target with the source cluster unreachable
    (failover_replicated_group): no source snapshot is readable there, and a
    copy that carries no source volume is refused rather than cloned as its
    landing volume, which would give the clone the wrong name and NQN."""
    seq, origins, copies = replication_recovery_points.newest_group_generation(group.get_id(), db=db)
    copies = [c for c in copies if getattr(c, "cluster_id", "") != group.cluster_id]
    if on_cluster:
        copies = [c for c in copies if getattr(c, "cluster_id", "") == on_cluster]
    if not copies:
        logger.error("Fail-over of consistency group %s: no complete replicated generation "
                     "on a peer cluster to fail over from", group.group_name)
        return []
    peer_clusters = {getattr(c, "cluster_id", "") for c in copies}
    if len(peer_clusters) > 1:
        logger.error("Fail-over of consistency group %s: generation %d has copies on "
                     "several clusters %s", group.group_name, seq, sorted(peer_clusters))
        return [{"lvol_id": c.lvol.get_id() if c.lvol else c.get_id(), "status": "failed",
                 "detail": "generation copies span several clusters"} for c in copies]
    by_copy = {}
    for o in origins:
        partner = (getattr(o, "target_replicated_snap_uuid", "")
                   or getattr(o, "source_replicated_snap_uuid", ""))
        by_copy[partner] = o
    logger.info("Failing consistency group %s over from replicated generation %d "
                "(%d member(s)) on cluster %s", group.group_name, seq, len(copies),
                next(iter(peer_clusters)))
    results = []
    for copy in copies:
        origin = by_copy.get(copy.get_id())
        if origin is None and getattr(copy, "source_replicated_snap_uuid", None):
            try:
                origin = db.get_snapshot_by_id(copy.source_replicated_snap_uuid)
            except KeyError:
                origin = None
        if origin is not None and origin.lvol:
            template = origin.lvol
        elif getattr(copy, "source_volume", None):
            template = LVol().from_dict(copy.source_volume)
        elif source_cut_off:
            results.append({"lvol_id": copy.get_id(), "status": "failed",
                            "detail": f"replicated copy {copy.get_id()} carries no source volume "
                                      "record; the source cluster sent none, so the clone's "
                                      "identity is unknown here"})
            continue
        else:
            template = copy.lvol
        if template is None:
            results.append({"lvol_id": copy.get_id(), "status": "failed",
                            "detail": "replicated copy names no volume"})
            continue
        existing = [lv for lv in db.get_lvols(copy.cluster_id)
                    if getattr(lv, "cloned_from_snap", "") == copy.get_id()
                    and lv.status != LVol.STATUS_IN_DELETION]
        if existing:
            results.append({"lvol_id": template.get_id(), "status": "failed_over",
                            "target_lvol_id": existing[0].get_id(), "connection_strings": []})
            continue
        try:
            ret = lvol_controller.failover_from_replicated_copy(template, copy, group.cluster_id)
        except Exception as e:                       # one member must not stop the group
            logger.error("Fail-over of %s from copy %s failed: %s",
                         template.get_id(), copy.get_id(), e)
            results.append({"lvol_id": template.get_id(), "status": "failed", "detail": str(e)})
            continue
        results.append(_clone_result(template.get_id(), ret))
    return results


def failover_replicated_group(cluster_id, group_id):
    """Fail the source cluster's consistency group *group_id*
    (``<source cluster>/<group>``) over on *cluster_id*, from the copies here.

    The manual fail-over with the source cluster cut off, on a split control
    plane: this cluster's database holds no record of the source volumes, their
    snapshots, or the group, only the copies and the metadata each carries
    (``source_volume``, ``source_group``). The newest generation with a copy of
    every member is cloned, each clone keeping its source volume's identity, and
    the clones rejoin a group of the same name here.

    Whether to fail over is not decided here: the caller (the DR hub through
    the operator, or a person) ordered it, and fencing the old source when it
    returns is the hub's work. Returns per-member result dicts; empty when no
    complete generation is on this cluster. Idempotent: a member already cloned
    reports its clone.

    Raises:
        ValueError: *group_id* does not name the source cluster.
    """
    source_cluster_id, _, gid = group_id.rpartition("/")
    if not source_cluster_id or not gid:
        raise ValueError(f"group id {group_id!r} must be <source cluster>/<group>")
    group = ConsistencyGroup()
    group.uuid, group.cluster_id, group.group_name = gid, source_cluster_id, gid
    results = _failover_group_from_target_copies(group, on_cluster=cluster_id, source_cut_off=True)
    # Replicate back toward the source, as the central fail-over does: csi-addons
    # calls no Enable after a promote, so without it the clones' group ran
    # unprotected once the source returned (bed run 20261112-1712-ebs-splitdr).
    # Until the source answers, its replication retries as during the partition.
    _attach_promoted_peer(group, results, "")
    return results


def resolve_replicated_group(group_id):
    """resolve_group for the source cluster's group *group_id*
    (``<source cluster>/<group>``) on a control plane that holds only its
    copies (control-plane split). After failover_replicated_group, the group
    lives here as the clones' group of the same name, and each clone's
    relationship leads back to its source volume. Before that, nothing here
    serves the group: ``active_group_id`` is empty and the source's own control
    plane is the one to ask.

    The group's name comes from the metadata its copies carry; with no copy of
    the group here, nothing resolves."""
    source_cluster_id, _, gid = group_id.rpartition("/")
    name = ""
    for snap in db.get_snapshots():
        if (getattr(snap, "group_id", "") or "").split("/")[-1] == gid:
            name = (getattr(snap, "source_group", None) or {}).get("group_name", "")
            if name:
                break
    if not (source_cluster_id and gid and name):
        return {"active_cluster_id": "", "active_group_id": "", "members": []}
    group = ConsistencyGroup()
    group.uuid, group.cluster_id, group.group_name = gid, source_cluster_id, name
    return resolve_group(group)


def _failback_group(group, policy, peer=None):
    """Clone the members of *group* home from the peer group that holds them after
    a fail-over. Returns per-member result dicts (empty when no peer group or peer
    member is found; all ``failed`` when the demote cut has not finished shipping).
    """
    if peer is None:
        peer = _resolve_peer_group(group, policy)
    if peer is None:
        logger.error("Fail-back of consistency group %s: no peer group found to "
                     "clone home from", group.group_name)
        return []
    peer_members = [v for v in db.get_lvols(peer.cluster_id)
                    if getattr(v, "group_id", "") == peer.get_id()]
    if not peer_members:
        logger.error("Fail-back of consistency group %s: peer group %s has no "
                     "members to clone home", group.group_name, peer.group_name)
        return []
    try:
        seq, pinned = _resolve_group_failback_generation(
            peer, peer_members, home_cluster_id=group.cluster_id)
    except ReplicationConfigError as e:
        logger.error("Fail-back of consistency group %s refused: %s",
                     group.group_name, e)
        return [{"lvol_id": v.get_id(), "status": "failed", "detail": str(e)}
                for v in peer_members]
    logger.info("Failing back consistency group %s from peer group %s "
                "generation %d", group.group_name, peer.group_name, seq)
    return _clone_members_home(
        peer_members, pinned,
        f"consistency group {group.group_name} (fail-back)")


def _resolve_active_peer_group(group, policy):
    """The peer group that holds *group*'s data after a fail-over -- the source of
    a fail-back.

    Keyed by name on the policy's replication-target cluster, the same key
    reconstitute_group_after_handoff formed the peer group under, so a fail-back
    returns to the group its members left. Returns None when the target or the
    peer group cannot be resolved.
    """
    try:
        target = db.get_replication_target_by_id(policy.target_id)
    except KeyError:
        return None
    peer_cluster_id = getattr(target, "target_cluster_id", "")
    if not peer_cluster_id:
        return None
    return db.get_consistency_group_by_name(peer_cluster_id, group.group_name)


def _resolve_group_failback_generation(peer_group, peer_members, home_cluster_id=""):
    """The newest generation of *peer_group* every member has replicated home --
    the demote cut the peer shipped for fail-back.

    Returns ``(group_seq, {lvol_id: source_snapshot_id})`` where the source
    snapshot lives on the peer cluster; replicate_lvol_on_target_cluster resolves
    its home-side copy to clone from. A generation qualifies by the same rule
    _resolve_group_failover_generation applies (task DONE, target copy present and
    not being pruned), but this does NOT filter to unsettled members: a
    fail-back's members are the failed-over targets, all settled, and all are what
    we clone home. Raises ReplicationConfigError when no generation is fully
    replicated home for every member yet (the demote cut is still shipping).

    A copy counts only when it is ON *home_cluster_id* (when given): a copy
    recorded elsewhere -- on the peer's own cluster, when its replication was
    aimed at itself (#34) -- is not shipped home, however complete its task, and
    cloning from it fails on the home node with "No such device".
    """
    member_ids = {m.get_id() for m in peer_members}
    off_home = 0
    replicated = {
        task.function_params.get("snapshot_id")
        for task in db.get_job_tasks(peer_group.cluster_id)
        if task.function_name == JobSchedule.FN_SNAPSHOT_REPLICATION
        and task.status == JobSchedule.STATUS_DONE
    }
    by_seq: dict = {}
    for snap in db.get_snapshots():
        if getattr(snap, "group_id", "") != peer_group.get_id():
            continue
        seq = getattr(snap, "group_seq", 0)
        lvol_id = snap.lvol.get_id() if snap.lvol else ""
        if not seq or lvol_id not in member_ids:
            continue
        if snap.get_id() not in replicated or not snap.target_replicated_snap_uuid:
            continue
        try:
            target_copy = db.get_snapshot_by_id(snap.target_replicated_snap_uuid)
        except KeyError:
            continue
        if (target_copy.status == SnapShot.STATUS_IN_DELETION
                or getattr(target_copy, "deleted", False)):
            continue
        copy_cluster = getattr(target_copy, "cluster_id", "")
        if home_cluster_id and copy_cluster and copy_cluster != home_cluster_id:
            off_home += 1
            continue
        by_seq.setdefault(seq, {})[lvol_id] = snap.get_id()

    for seq in sorted(by_seq, reverse=True):
        if member_ids <= set(by_seq[seq]):
            return seq, by_seq[seq]

    missing = ""
    if by_seq:
        best = max(by_seq)
        absent = sorted(member_ids - set(by_seq[best]))
        missing = f"; generation {best} lacks {', '.join(absent)}"
    if off_home:
        missing += (f"; {off_home} replicated cop{'y is' if off_home == 1 else 'ies are'} "
                    f"not on the home cluster {home_cluster_id} -- the peer's replication "
                    "is not aimed home (#34)")
    raise ReplicationConfigError(
        f"No generation of consistency group {peer_group.group_name} is fully "
        f"replicated home for all {len(member_ids)} member(s); the demote cut "
        f"has not finished shipping{missing}")


def failover_target(target_id):
    """Fail over every volume whose policy points at *target_id*."""
    target = db.get_replication_target_by_id(target_id)
    results = []
    for policy in db.get_replication_policies(target.cluster_id):
        if policy.target_id.split('/')[-1] != target.uuid:
            continue
        # Through failover_policy, so a consistency-group policy keeps its
        # group-wide generation pinning on the target-scoped path too.
        results.extend(failover_policy(policy.get_id()))
    return results


def _settled_relationship(lvol_id):
    """The volume's relationship if it is already failed over, else None."""
    rep = _active_relationship(lvol_id)
    if rep is not None and rep.state in (LVolReplication.STATE_FAILED_OVER,
                                         LVolReplication.STATE_CUTOVER_DONE):
        return rep
    return None


def _failed_home_relationship(lvol_id):
    """The relationship in which *lvol_id* is the settled TARGET -- the clone that
    was failed HOME to this cluster and is now the local primary -- or None.

    The mirror of _settled_relationship, which is SOURCE-keyed (_active_relationship
    follows the source end). A fail-back's members are the home-side clones, i.e.
    the TARGET end of the reverse relationship, so the source-keyed check never sees
    them as settled and a re-promote reads them as pending."""
    for rep in reversed(db.get_lvol_replication_objects()):
        if (rep.target_lvol and rep.target_lvol.get_id() == lvol_id
                and rep.state in (LVolReplication.STATE_FAILED_OVER,
                                  LVolReplication.STATE_CUTOVER_DONE)):
            return rep
    return None


def _resolve_group_failover_generation(policy, volumes, peer=None):
    """The one generation every pending member fails over to.

    With *peer* (the policy's target is on another control plane), whether a
    copy still exists on the target is the peer's answer, not this database's.

    A consistency group restores as ONE crash-consistent cut, so every member
    must clone from a snapshot of the SAME group generation. Selecting per
    volume instead (each volume's own newest replicated snapshot) tears the
    group apart the moment a new generation has finished replicating for some
    members only — observed live on 2026-09-07 as a (3, 3, 4) restore.

    A generation qualifies when every member still to be failed over has a
    snapshot of it that is FULLY replicated, by the same rules
    lvol_controller.last_replicated_target_snapshot applies per volume: the
    replication task is DONE (a target record alone proves allocation, not
    data), and the target copy still exists and is not being deleted by
    retention.

    Members that already failed over pin the choice: their clones' group
    generation (target snapshot copies keep group_id/group_seq) is the
    incumbent, and a resumed run must join it rather than resolve afresh —
    a newer generation completing between the two passes would otherwise
    split the group across two cuts.

    Returns (seq, {lvol_id: source_snapshot_id}) for the pending members.
    Raises ReplicationConfigError when no generation qualifies.
    """
    # Resolve the group by membership first (a member carries its group id),
    # falling back to the legacy policy-owned link. A policy's volumes must all
    # sit in one group for the cut to be a single crash-consistent generation.
    group_ids = {getattr(v, "group_id", "") for v in volumes
                 if getattr(v, "group_id", "")}
    if len(group_ids) > 1:
        raise ReplicationConfigError(
            f"Policy {policy.policy_name} spans multiple consistency groups "
            f"{sorted(group_ids)}; refusing a mixed-group fail-over")
    group = None
    if group_ids:
        try:
            group = db.get_consistency_group_by_id(next(iter(group_ids)))
        except KeyError:
            group = None
    else:
        group = db.get_consistency_group_for_policy(policy.get_id())
    if group is None:
        raise ReplicationConfigError(
            f"Policy {policy.policy_name} volumes belong to a consistency group "
            f"but no group record was found")

    pending_ids = []
    incumbent_seqs = set()
    for lvol in volumes:
        rep = _settled_relationship(lvol.get_id())
        if rep is None:
            pending_ids.append(lvol.get_id())
            continue
        clone = getattr(rep, "target_lvol", None)
        if clone is None or not getattr(clone, "cloned_from_snap", ""):
            continue
        try:
            clone_base = db.get_snapshot_by_id(clone.cloned_from_snap)
        except KeyError:
            continue
        if getattr(clone_base, "group_seq", 0):
            incumbent_seqs.add(clone_base.group_seq)

    if not pending_ids:
        return 0, {}
    if len(incumbent_seqs) > 1:
        raise ReplicationConfigError(
            f"Consistency group of policy {policy.policy_name} is already split "
            f"across generations {sorted(incumbent_seqs)}; refusing to fail over "
            f"more members")

    replicated = {
        task.function_params.get("snapshot_id")
        for task in db.get_job_tasks(policy.cluster_id)
        if task.function_name == JobSchedule.FN_SNAPSHOT_REPLICATION
        and task.status == JobSchedule.STATUS_DONE
    }

    shipped = []
    # `group_id` carries no index of its own; the cluster scope is what keeps
    # this off a cluster-wide snapshot scan.
    for snap in db.get_snapshots(group.cluster_id):
        if getattr(snap, "group_id", "") != group.get_id():
            continue
        seq = getattr(snap, "group_seq", 0)
        lvol_id = snap.lvol.get_id() if snap.lvol else ""
        if not seq or lvol_id not in pending_ids:
            continue
        if snap.get_id() not in replicated or not snap.target_replicated_snap_uuid:
            continue
        shipped.append((seq, lvol_id, snap))

    if peer is not None:
        usable = set(lvol_controller.peer_usable_copies(
            peer, [snap.target_replicated_snap_uuid for _, _, snap in shipped]))
    else:
        usable = set()
        for _, _, snap in shipped:
            try:
                target_copy = db.get_snapshot_by_id(snap.target_replicated_snap_uuid)
            except KeyError:
                continue
            if (target_copy.status != SnapShot.STATUS_IN_DELETION
                    and not getattr(target_copy, "deleted", False)):
                usable.add(snap.target_replicated_snap_uuid)

    by_seq: dict = {}
    for seq, lvol_id, snap in shipped:
        if snap.target_replicated_snap_uuid in usable:
            by_seq.setdefault(seq, {})[lvol_id] = snap.get_id()

    candidates = (sorted(incumbent_seqs) if incumbent_seqs
                  else sorted(by_seq, reverse=True))
    for seq in candidates:
        covered = by_seq.get(seq, {})
        if set(pending_ids) <= set(covered):
            logger.info("Group fail-over of policy %s pinned to generation %d "
                        "(%d pending member(s)%s)", policy.policy_name, seq,
                        len(pending_ids),
                        ", resuming the incumbent" if incumbent_seqs else "")
            return seq, covered

    missing = ""
    if candidates:
        best = candidates[0]
        absent = sorted(set(pending_ids) - set(by_seq.get(best, {})))
        missing = f"; generation {best} lacks {', '.join(absent)}"
    raise ReplicationConfigError(
        f"No group generation of policy {policy.policy_name} is fully "
        f"replicated for all {len(pending_ids)} pending member(s); refusing a "
        f"mixed-generation fail-over{missing}")


def _policy_target_peer(policy):
    """The peer client of *policy*'s target when that target is on another
    control plane; None for a target in this control plane (or none at all)."""
    try:
        target = db.get_replication_target_by_id(policy.target_id)
    except KeyError:
        return None
    return peer_for_target(target) if target.has_peer() else None


def latest_replicated_generation(policy_id: str) -> tuple[int, dict[str, SnapShot]]:
    """The newest consistency-group generation every current member has fully
    replicated, as cloneable objects on the secondary.

    Reuses :func:`_resolve_group_failover_generation`'s refusal rule instead
    of its side effect: a generation qualifies only when every member has a
    snapshot of it that reached the target and is not being pruned, so a
    caller (the test-failover drill, design §14) never addresses a
    mixed-generation cut. Every current member is treated as pending -- this
    describes present-day, un-failed-over steady state, never a resumed
    fail-over that already has clones on the peer.

    Returns ``(group_seq, {lvol_id: target_snapshot})``. Raises
    ``ReplicationConfigError`` when the policy has no consistency group or no
    generation is fully replicated for every member yet.
    """
    policy = db.get_replication_policy_by_id(policy_id)
    volumes = db.get_lvols_by_replication_policy(policy.get_id())
    # Resolve the generation over the group's MEMBERS, not every volume on the
    # policy. A group attached with attach_group_policy sets group.policy_id, not
    # the legacy policy.consistency_group flag, so membership (a volume's group_id)
    # is the only reliable signal a group exists; and a policy shared with a
    # single-PVC workload carries a standalone volume that is not in the group's
    # generation, which would poison the cut ("generation N lacks <standalone>").
    # This is the same partition the fail-over path applies (_failover_group_members).
    group_members, _standalone = _group_and_standalone(policy, volumes)
    if not group_members:
        raise ReplicationConfigError(
            f"Policy {policy.policy_name} has no consistency group")
    peer = _policy_target_peer(policy)
    seq, covered = _resolve_group_failover_generation(policy, group_members, peer=peer)
    if not covered:
        raise ReplicationConfigError(
            f"Policy {policy.policy_name} has no member left to resolve a "
            f"generation for; every member has already failed over")

    members = {}
    if peer is not None:
        # The copies live in the peer's control plane: asked again for the
        # same reason the local branch re-fetches (retention may have run).
        wanted = {lvol_id: db.get_snapshot_by_id(sid).target_replicated_snap_uuid
                  for lvol_id, sid in covered.items()}
        copies = lvol_controller.peer_usable_copies(peer, list(wanted.values()))
        gone = sorted(lvol_id for lvol_id, cid in wanted.items() if cid not in copies)
        if gone:
            raise ReplicationConfigError(
                f"Generation {seq} of policy {policy.policy_name} lost the copies of "
                f"{', '.join(gone)} on peer cluster {peer.cluster_id}; try again")
        return seq, {lvol_id: copies[cid] for lvol_id, cid in wanted.items()}
    for lvol_id, source_snap_id in covered.items():
        source_snap = db.get_snapshot_by_id(source_snap_id)
        # Re-fetched rather than carried from the scan above: the scan proved
        # the target copy existed and was not being pruned at THAT instant,
        # and this is a read with no lock, so a concurrent retention pass
        # remains possible in the window between. Rare enough, and cheap
        # enough to just re-raise on, that a lock is not worth taking for a
        # status read.
        members[lvol_id] = db.get_snapshot_by_id(source_snap.target_replicated_snap_uuid)
    return seq, members


def _failover_volumes(volumes, what, pinned=None):
    """Per-volume results, so a partial failure is visible instead of silent.

    ``pinned`` maps lvol id to the snapshot the volume MUST clone from
    (consistency groups); a plain policy passes None and every volume picks
    its own newest replicated snapshot.
    """
    results = []
    logger.info("Failing over %d volume(s) of %s", len(volumes), what)
    for lvol in volumes:
        lvol_id = lvol.get_id()
        rep = _active_relationship(lvol_id)
        if rep is not None and rep.state in (LVolReplication.STATE_FAILED_OVER,
                                             LVolReplication.STATE_CUTOVER_DONE):
            results.append({"lvol_id": lvol_id, "status": "skipped",
                            "detail": f"already {rep.state}",
                            "target_lvol_id": rep.target_lvol.get_id() if rep.target_lvol else ""})
            continue
        try:
            if pinned is None:
                ret = lvol_controller.replicate_lvol_on_target_cluster(lvol_id)
            elif not pinned.get(lvol_id):
                results.append({"lvol_id": lvol_id, "status": "failed",
                                "detail": "no snapshot of the group's fail-over generation"})
                continue
            else:
                ret = lvol_controller.replicate_lvol_on_target_cluster(
                    lvol_id, pin_snapshot_id=pinned[lvol_id])
        except Exception as e:                       # one volume must not stop the group
            logger.error("Fail-over of %s failed: %s", lvol_id, e)
            results.append({"lvol_id": lvol_id, "status": "failed", "detail": str(e)})
            continue
        results.append(_clone_result(lvol_id, ret))
    return results


def _clone_result(lvol_id, ret):
    """Shape a replicate_lvol_on_target_cluster return into a per-volume result
    dict. ``ret`` is a truthy clone id / dict on success, ``(False, error)`` or a
    falsy value on failure. Shared by the fail-over and the fail-back paths so
    both report status identically."""
    if isinstance(ret, tuple):                       # (False, error)
        return {"lvol_id": lvol_id, "status": "failed", "detail": str(ret[1])}
    if not ret:
        return {"lvol_id": lvol_id, "status": "failed",
                "detail": "fail-over returned no volume"}
    if isinstance(ret, dict):
        return {"lvol_id": lvol_id, "status": "failed_over",
                "target_lvol_id": ret.get("lvol_id", ""),
                "connection_strings": ret.get("connection_strings", []),
                "warnings": ret.get("warnings", [])}
    return {"lvol_id": lvol_id, "status": "failed_over", "target_lvol_id": str(ret)}


def _clone_members_home(members, pinned, what):
    """Clone each failed-over member back to its origin cluster, pinned to the
    group's fail-back generation.

    The fail-back mirror of _failover_volumes, with one deliberate difference: it
    does NOT skip a member with a settled relationship. A fail-back's members are
    exactly the failed-over targets -- every one carries a STATE_FAILED_OVER
    relationship -- and they are precisely what must be cloned home. Routing them
    through _failover_volumes would skip all of them (the silent fail-back no-op
    caught live 2026-09-27). Each member's replication_node_id was pointed home at
    demote, so replicate_lvol_on_target_cluster clones it to the origin cluster
    and reconstitute_group_after_handoff rejoins it to the origin group.
    """
    results = []
    logger.info("Failing back %d member(s) of %s", len(members), what)
    for lvol in members:
        lvol_id = lvol.get_id()
        pin = pinned.get(lvol_id)
        if not pin:
            results.append({"lvol_id": lvol_id, "status": "failed",
                            "detail": "no snapshot of the group's fail-back generation"})
            continue
        try:
            ret = lvol_controller.replicate_lvol_on_target_cluster(
                lvol_id, pin_snapshot_id=pin)
        except Exception as e:                       # one member must not stop the group
            logger.error("Fail-back of %s failed: %s", lvol_id, e)
            results.append({"lvol_id": lvol_id, "status": "failed", "detail": str(e)})
            continue
        results.append(_clone_result(lvol_id, ret))
    return results


def set_cutover_proceed(lvol_id):
    """Signal that the operator has connected the NVMe paths.

    Finds the cutover_pending LVolReplication for *lvol_id* — either as the
    source (migration direction) or as the target (failback direction) — and
    sets cutover_proceed = True so the task runner advances past the wait.

    During failback the replication direction is reversed: the original source
    volume becomes the TARGET of the reverse replication, so _active_relationship
    (which searches by source) would miss it. The fallback search by target_lvol
    handles this case without changing the API surface.

    Returns the replication ID on success, raises KeyError when no matching
    cutover_pending record is found, SyncReplicationUnsupportedError on a
    sync-replication cluster.
    """
    try:
        lvol = db.get_lvol_by_id(lvol_id)
    except KeyError:
        lvol = None  # no volume record to judge; the relationship lookup below decides
    if lvol is not None:
        lvol_controller.reject_async_replication_on_sync(db, lvol, "Replication cutover-proceed")
    rep = _active_relationship(lvol_id)
    if rep is None or rep.state != LVolReplication.STATE_CUTOVER_PENDING:
        # Failback path: lvol_id is the target of the reverse replication.
        rep = None
        for r in reversed(db.get_lvol_replication_objects()):
            if (r.target_lvol and r.target_lvol.get_id() == lvol_id
                    and r.state == LVolReplication.STATE_CUTOVER_PENDING):
                rep = r
                break
    if rep is None:
        raise KeyError(
            f"No cutover_pending replication found for volume {lvol_id}")
    rep.cutover_proceed = True
    rep.write_to_db(db.kv_store)
    return rep.get_id()


def get_relationship(lvol_id):
    """The replication relationship of *lvol_id*, source or target side.

    This is the source->target mapping an upper layer needs and which no API
    exposed: the ids were only ever returned by the fail-over / commit call
    itself, so a caller that did not keep them could not find the target volume.
    """
    for rep in reversed(db.get_lvol_replication_objects()):
        source_id = rep.source_lvol.get_id() if rep.source_lvol else ""
        target_id = rep.target_lvol.get_id() if rep.target_lvol else ""
        if lvol_id not in (source_id, target_id):
            continue
        # Which side serves the client RIGHT NOW. Until the cutover completes
        # (or a fail-over happens) the source is live; from then on the target
        # is. This look-up works by SOURCE uuid even after the source volume
        # has been deleted (e.g. replication-commit --delete-source): the
        # relationship record embeds both volumes and is never removed with
        # them, so the mapping source->target and the active side stay
        # resolvable for as long as the relationship exists.
        active = ("target" if rep.state in (LVolReplication.STATE_CUTOVER_DONE,
                                            LVolReplication.STATE_FAILED_OVER)
                  else "source")
        return {
            "replication_id": rep.get_id(),
            "source_lvol_id": source_id,
            "target_lvol_id": target_id,
            "source_cluster_id": rep.source_cluster_id,
            "target_cluster_id": rep.target_cluster_id,
            # Pool where the target volume lives — needed by the CSI driver to
            # build the /connect URL when redirecting after delete_source.
            "target_pool_id": getattr(rep.target_lvol, "pool_uuid", "") if rep.target_lvol else "",
            "mode": rep.mode,
            "state": rep.state,
            "direction": rep.direction,
            "target_nqn": rep.target_nqn,
            "target_ns_id": rep.target_ns_id,
            "is_source": lvol_id == source_id,
            "active": active,
            # Chain-resolved: a volume can migrate onward (the target of one
            # relationship becomes the source of the next), so the volume
            # actually serving the data may be several hops away. Resolved
            # transitively; the per-relationship side stays in "active".
            "active_lvol_id": _resolve_active_lvol(
                target_id if active == "target" else source_id),
        }
    return None


def _resolve_active_lvol(lvol_id):
    """Follow completed handoffs to the volume actually serving the data.

    A completed cutover/fail-over hands the active role from its source to its
    target; a volume can hand it on again (chained migration) or hand it BACK
    (fail-back), so recency is GLOBAL: each hop must be strictly newer than
    the hop that led here, otherwise a stale earlier hand-off would be
    replayed for ever (S->T fail-over, then the newer T->S fail-back: from S
    the walk must not follow the old S->T again). Records come ordered oldest
    to newest; the index is the clock. Monotonic time also terminates cycles.
    """
    reps = db.get_lvol_replication_objects()    # sorted oldest -> newest
    current = lvol_id
    after = -1
    for _ in range(64):                          # defensive hop bound
        hop = None
        for i in range(len(reps) - 1, after, -1):
            rep = reps[i]
            src = rep.source_lvol.get_id() if rep.source_lvol else ""
            if src != current:
                continue
            if rep.state in (LVolReplication.STATE_CUTOVER_DONE,
                             LVolReplication.STATE_FAILED_OVER):
                hop = (i, rep.target_lvol.get_id() if rep.target_lvol else "")
            break                                # newest eligible decides
        if hop is None or not hop[1]:
            return current
        after, current = hop[0], hop[1]
    return current
