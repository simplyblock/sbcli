"""Consistency groups: group-wide crash-consistent snapshots for a policy.

A replication policy created with ``consistency_group=True`` owns exactly one
auto-managed :class:`ConsistencyGroup`. Its members are the volumes attached
to the policy; they all live on ONE node/LVS (the group pins placement on the
first attach and enforces it afterwards), because the group snapshot freezes
IO per member blob on that LVS and a cross-LVS "group" would only be as
consistent as its slowest freeze.

The group snapshot itself is ONE SPDK call (``bdev_lvol_snapshot_group``):
IO on every member is parked before the first snapshot and released after the
last, so the resulting set is a single point in time across the group. SPDK
garbage-collects on mid-sequence failure (unfreeze first, then delete the
snapshots already taken), so this controller never sees half a group from a
failed RPC. What this controller owns is everything around that call:
member resolution, the monotonically increasing ``group_seq``, replica
registration, snapshot records, chain linking and replication-task enqueue —
mirroring ``snapshot_controller.add`` step for step for each member.

Membership epochs: a volume attached after the group already ticked joins at
``last_group_seq + 1`` — the first group snapshot that actually contains it.
Earlier generations do not, and a volume detached at seq M is not in
generations after M. :func:`generation_membership_warnings` computes exactly
the two warnings the fail-over path must surface when an operator selects an
older generation.
"""
import contextlib
import time
import uuid as uuid_module
from datetime import datetime

from simplyblock_core import constants, utils
from simplyblock_core import db_controller as db_mod
from simplyblock_core.controllers import (
    activation_gate,
    snapshot_events,
    tasks_controller,
)
from simplyblock_core.controllers.snapshot_controller import (
    SNAPSHOT_DELETE_PENDING,
    _find_lvs_leader,
    _rollback_snapshot_bdev,
    _settle_failed_intent,
    _snapshots_in_creation,
    _wait_for_parent_snapshot_delete,
    lvstore_op_lock,
    object_mutation_lock,
)
from simplyblock_core.models.lvol_model import LVol
from simplyblock_core.models.replication import ConsistencyGroup
from simplyblock_core.models.snapshot import SnapShot
from simplyblock_core.models.storage_node import StorageNode
from simplyblock_core.rpc_client import RPCException, RPCRemoteError

logger = utils.get_logger(__name__)
db = db_mod.DBController()


class ConsistencyGroupError(Exception):
    pass


class IncompleteGenerationError(ConsistencyGroupError):
    """A generation lacks an online snapshot of a volume that was a member at
    that sequence."""


# --------------------------------------------------------------------------- #
# Group lifecycle (driven by the policy controller)
# --------------------------------------------------------------------------- #

def create_group_for_policy(policy):
    """Auto-create the group record when a consistency-group policy is made."""
    group = ConsistencyGroup()
    group.uuid = str(uuid_module.uuid4())
    group.cluster_id = policy.cluster_id
    group.policy_id = policy.get_id()
    group.members = {}
    group.write_to_db(db.kv_store)
    logger.info("Created consistency group %s for policy %s",
                group.get_id(), policy.policy_name)
    return group


def delete_group_for_policy(policy_id):
    """Auto-delete with the policy (which is only removable member-free)."""
    group = db.get_consistency_group_for_policy(policy_id)
    if group is not None:
        group.remove(db.kv_store)
        logger.info("Removed consistency group %s of policy %s",
                    group.get_id(), policy_id)


def delete_group(group):
    """Delete a consistency-group record, but ONLY when it has no current
    (open-epoch) member.

    A group with live members is refused: removing it would leave its members
    pointing at a group that no longer exists and orphan its generation history.
    Once a hand-off has emptied a group (fail-over / fail-back moves every member
    to the peer), it is safe to remove -- and removing it is what lets the NEXT
    hand-off mint a FRESH group, correctly node-pinned, instead of reusing a
    stale record whose node pin no longer matches where the clones landed. Live
    2026-09-27: a peer group left pinned to a departed node from an earlier cycle
    made reconstitute_group_after_handoff refuse every clone (single-LVS pin), so
    the clones stayed ungrouped, the demote shipped nothing home, and the group
    fail-back could resolve no members.

    Raises ConsistencyGroupError when the group still has an open member.

    An open member whose volume record no longer exists is dangling, not live:
    a volume that joined through :func:`add_member_to_group` alone carried no
    ``group_id``, so its deletion could not close its epoch, and the entry
    outlived the volume (restored members, live 2026-10-20: "still has 3
    member(s)" for three volumes long gone). Dangling entries do not hold the
    group; they are dropped with it.
    """
    open_members = [lid for lid, m in (group.members or {}).items()
                    if m.get("removed_seq", 0) == 0]
    live, dangling = [], []
    for lid in open_members:
        try:
            db.get_lvol_by_id(lid)
        except KeyError:
            dangling.append(lid)
        else:
            live.append(lid)
    if live:
        raise ConsistencyGroupError(
            f"consistency group {group.group_name or group.uuid[:8]} still has "
            f"{len(live)} member(s); detach or hand them off before "
            f"deleting it")
    if dangling:
        logger.warning("Consistency group %s (%s): %d open member(s) have no volume "
                       "record any more (%s); dropping them with the group",
                       group.uuid[:8], group.group_name or "-", len(dangling),
                       ", ".join(d[:8] for d in dangling))
    group.remove(db.kv_store)
    logger.info("Deleted consistency group %s (%s)", group.uuid[:8],
                group.group_name or "-")


def ensure_group(cluster_id, name):
    """Resolve the standalone group named ``name`` in ``cluster_id``, or create
    it. Idempotent by (cluster_id, name): concurrent first volumes that carry
    the same label converge on one group rather than racing two into being
    (design §4.1). The group is unpinned until its first member joins.
    """
    if not name:
        raise ConsistencyGroupError("a consistency group needs a name")
    group = db.get_consistency_group_by_name(cluster_id, name)
    if group is not None:
        return group
    group = ConsistencyGroup()
    group.uuid = str(uuid_module.uuid4())
    group.cluster_id = cluster_id
    group.group_name = name
    group.members = {}
    group.write_to_db(db.kv_store)
    logger.info("Created standalone consistency group %s (%s) in cluster %s",
                group.uuid[:8], name, cluster_id)
    return group


def add_member_to_group(group, lvol):
    """Pin placement and record the member's epoch (design §4.1, §4.2).

    The FIRST member pins the group to its node/LVS. Every later member must
    already live there — the join FAILS otherwise; membership becomes effective
    at the NEXT group snapshot (``joined_seq = last_group_seq + 1``), because no
    earlier group snapshot contains this volume.

    A re-attaching volume gets a fresh epoch: its old history window stays
    recorded under the closed epoch semantics (the entry is replaced, and the
    generation math treats the gap correctly because the new joined_seq
    excludes the detached window).

    A group is capped at ``MAX_CONSISTENCY_GROUP_MEMBERS`` open-epoch members
    (design §4.1): the whole set is frozen for one ``bdev_lvol_snapshot_group``
    call, so an unbounded group would freeze I/O across arbitrarily many volumes.
    """
    members = dict(group.members or {})
    entry = members.get(lvol.get_id())
    already_member = entry is not None and entry.get("removed_seq", 0) == 0
    open_count = sum(1 for m in members.values() if m.get("removed_seq", 0) == 0)
    if not already_member and open_count >= constants.MAX_CONSISTENCY_GROUP_MEMBERS:
        raise ConsistencyGroupError(
            f"consistency group {group.uuid[:8]} already has the maximum "
            f"{constants.MAX_CONSISTENCY_GROUP_MEMBERS} members; "
            f"volume {lvol.get_id()} cannot join")

    # A group with live members enforces its single-LVS pin; a group with NONE
    # (emptied by a hand-off, or brand new) has no live pin and takes this member's
    # node. A pin left over from a departed cycle must never block a hand-off's
    # clones -- they can land on a different node than the previous cycle's members
    # did, and refusing them leaves them ungrouped so reconstitute_group_after_handoff
    # regroups nothing, the demote ships nothing home, and the group fail-back
    # resolves no members (live 2026-09-27: a peer group left pinned to a departed
    # node broke the whole fail-back this way).
    pin_is_live = bool(group.lvs_name) and open_count > 0
    if pin_is_live and (lvol.lvs_name != group.lvs_name
                        or lvol.node_id != group.node_id):
        raise ConsistencyGroupError(
            f"Volume {lvol.get_id()} lives on {lvol.node_id[:8]}/{lvol.lvs_name} "
            f"but consistency group {group.uuid[:8]} is pinned to "
            f"{group.node_id[:8]}/{group.lvs_name}; all members of a "
            f"consistency group must share one LVS")

    repin = not pin_is_live and (group.node_id != lvol.node_id
                                 or group.lvs_name != lvol.lvs_name)
    if repin:
        if group.lvs_name:
            logger.info("Consistency group %s re-pinned from %s/%s to %s/%s "
                        "(no live members; stale pin reset)", group.uuid[:8],
                        (group.node_id or "-")[:8], group.lvs_name,
                        lvol.node_id[:8], lvol.lvs_name)
        else:
            logger.info("Consistency group %s pinned to node %s / %s by its "
                        "first member %s", group.uuid[:8], lvol.node_id[:8],
                        lvol.lvs_name, lvol.get_id())

    # Written onto the record as stored: the caller's copy may predate another
    # member's join (a fail-back reconstitutes the group one clone at a time)
    # or a generation, and a whole-record write of it drops what landed since.
    def _join(fresh):
        if repin:
            fresh.node_id = lvol.node_id
            fresh.lvs_name = lvol.lvs_name
        fresh_members = dict(fresh.members or {})
        fresh_members[lvol.get_id()] = {"joined_seq": fresh.last_group_seq + 1,
                                        "removed_seq": 0}
        fresh.members = fresh_members
        return True

    written = _update_group(group, _join)
    if written is None:
        raise ConsistencyGroupError(f"consistency group {group.uuid[:8]} no longer exists; "
                                    f"volume {lvol.get_id()} cannot join")
    logger.info("Volume %s joined consistency group %s at generation %d "
                "(effective from the next group snapshot)",
                lvol.get_id(), written.uuid[:8], written.last_group_seq + 1)
    return written


def join_new_volume(cluster_id, lvol, name):
    """Join a freshly created volume to the standalone group ``name``, creating
    the group when it does not exist (design §4.1, §7.2). The create and clone
    paths both funnel through here after the volume is usable: the placement
    pin and the member cap are enforced by :func:`add_member_to_group`, and a
    refused join raises :class:`ConsistencyGroupError` while leaving the volume
    itself intact for the caller to report.
    """
    group = ensure_group(cluster_id, name)
    add_member_to_group(group, lvol)
    lvol.group_id = group.get_id()
    lvol.write_to_db(db.kv_store)
    return group


def join_existing_volume(group, lvol):
    """Join an EXISTING volume to ``group`` (design §4.5, Phase 4 late join).

    The label path's late join: unlike :func:`join_new_volume`, which funnels
    freshly created volumes whose placement the create path just decided, the
    volume already exists somewhere, so the guards the create path gets for
    free are enforced here explicitly:

    - **Idempotent.** Joining a volume whose epoch in this group is already
      open returns the group unchanged, so a retried label reconcile converges.
    - **One-way (design §4.3).** A volume whose epoch in this group is CLOSED
      is refused: membership windows never reopen, and re-establishment is a
      labeled clone. (The legacy policy attach path replaces closed epochs;
      the label path deliberately does not — design Open Question 5.)
    - **Pool alignment (design §4.5).** Every open member must live in one
      storage pool. The group's subsystem-scoped operations (the frozen cut,
      the migration exclusion) reach every volume sharing a member's
      subsystem, and the control plane guarantees a subsystem never spans
      pools — so a single-pool group's operations can never touch another
      pool's volumes. A cross-pool join would break exactly that.
    - **Placement pin and member cap**, enforced by
      :func:`add_member_to_group` the same way the create path enforces them.
      A join never moves the volume: off the pinned node/LVS means refused.
    """
    entry = (group.members or {}).get(lvol.get_id())
    if entry is not None:
        if entry.get("removed_seq", 0) != 0:
            raise ConsistencyGroupError(
                f"volume {lvol.get_id()} left consistency group "
                f"{group.uuid[:8]} at generation {entry['removed_seq']} and "
                f"cannot rejoin: membership is one-way, re-establish it by "
                f"creating a labeled clone")
        return group

    for member_id, m in (group.members or {}).items():
        if m.get("removed_seq", 0) != 0:
            continue
        try:
            member = db.get_lvol_by_id(member_id)
        except KeyError:
            continue
        if member.pool_uuid != lvol.pool_uuid:
            raise ConsistencyGroupError(
                f"volume {lvol.get_id()} is in pool {lvol.pool_uuid[:8]} but "
                f"consistency group {group.uuid[:8]} members live in pool "
                f"{member.pool_uuid[:8]}; all members of a consistency group "
                f"must share one storage pool")

    group = add_member_to_group(group, lvol)
    lvol.group_id = group.get_id()
    lvol.write_to_db(db.kv_store)
    return group


def add_member(policy, lvol):
    """Policy path: resolve the policy's group, then join ``lvol`` to it."""
    group = db.get_consistency_group_for_policy(policy.get_id())
    if group is None:
        # Policies created before the flag existed, or records lost: fail
        # loudly rather than silently degrading to per-volume snapshots.
        raise ConsistencyGroupError(
            f"Policy {policy.policy_name} declares a consistency group but "
            f"has no group record")
    return add_member_to_group(group, lvol)


def reconstitute_group_after_handoff(source_lvol, dest_lvol, dest_cluster_id, group_name=""):
    """Re-form the consistency group on the destination cluster after a
    fail-over / fail-back / migration hand-off, so the group stays crash-
    consistent across it (design-csi-addons-replication.md §14.4).

    A hand-off clones each member on its own (replicate_lvol_on_target_cluster
    for fail-over, the cutover runner for fail-back/migration), leaving the
    clones ungrouped. The snapshot monitor keys group snapshots off ``group_id``
    and the driver resolves the backend group by membership, so ungrouped clones
    can be neither group-snapshotted nor promoted atomically, and the next
    hand-off degrades to per-volume. This puts each clone back into its group.

    Keyed by group NAME, not id: each cluster owns its own CG record, but both
    carry the same name (the ``storage.simplyblock.io/consistency-group`` label),
    so a fail-back RETURNS the volume to the SAME group it came from -- the
    destination cluster's existing record of that name is reused rather than a
    new one minted. ``add_member_to_group`` re-opens a closed epoch, so a volume
    whose fail-over closed its membership (its source was deleted) rejoins
    cleanly. Group members share one node/LVS (the hand-off co-locates them on
    one replication node, and delta fail-back lands on the original node), which
    satisfies ``add_member_to_group``'s single-LVS pin.

    *group_name* names the group when the source group's record is not readable
    here: on a split control plane it lives on the source cluster, and the
    replicated copy carries its name.

    No-op when the source is not a group member. The caller invokes this
    best-effort: a failure here must never undo the promote/cutover that already
    succeeded.
    """
    src_group_id = getattr(source_lvol, "group_id", "")
    if not src_group_id:
        return None
    try:
        group_name = db.get_consistency_group_by_id(src_group_id).group_name
    except KeyError:
        if not group_name:
            logger.warning(
                "Group reconstitution skipped: source group %s of %s not found",
                src_group_id, dest_lvol.get_id())
            return None
    group = ensure_group(dest_cluster_id, group_name)
    add_member_to_group(group, dest_lvol)
    dest_lvol.group_id = group.get_id()
    dest_lvol.write_to_db(db.kv_store)
    logger.info(
        "Consistency group %s (%s) reconstituted on cluster %s: %s rejoined so "
        "the group stays crash-consistent across the hand-off",
        group.uuid[:8], group_name, dest_cluster_id, dest_lvol.get_id())
    return group


def _reset_generation_if_emptied(group, members):
    """When the last live member leaves, clear the group's epoch history.

    A group with no open epoch is dormant, and ``add_member_to_group`` treats it
    as re-pinnable by the next member. The closed epochs go -- they describe a
    departed cycle -- but the generation COUNTER stays: the group's last
    generation is still its replicated recovery point on both sides (the
    snapshots of it survive the members' deletion), and the next cycle's
    generations must number after it. Resetting the counter to 0 made a later
    generation 1..14 rank below the departed cycle's generation 15 for every
    "newest generation" selection, and two cycles reused the same numbers
    (2026-10-04, WordPress relocate: the source member was deleted after its
    demote, emptying the group). With no epochs left there is nothing for
    ``included_in_seq`` to misread.

    Returns the members map to persist (emptied when no live member remains).
    """
    if any(m.get("removed_seq", 0) == 0 for m in members.values()):
        return members
    if members:
        logger.info("Consistency group %s has no live members; closed epochs cleared, "
                    "generation counter kept at %d", group.uuid[:8], group.last_group_seq)
    return {}


def _update_group(group, mutate):
    """Apply ``mutate`` to the group's record as one read-modify-write.

    Every writer of a group record used to ``read(); change; write_to_db()``,
    and the write is the WHOLE record, so two writers racing on one group lose
    one of the changes. A relocate's Disable (``detach_group_policy``) reads
    the group, then spends seconds stopping each member, while the fail-back
    promote on the peer deletes the demoted predecessors and ``delete_lvol``
    closes each one's epoch. The detach's stale write reopened the first
    deleted member's epoch, the second close then no longer emptied the group,
    and the next fail-over's resync failed the deleted member back for hours
    ("LVol … not found", run 20261020-1920-ebs, Gitea test 8).

    ``db.atomic_update`` re-reads the record inside the transaction and
    replays ``mutate`` on conflict, so ``mutate`` must only change the object
    it is handed: no I/O, no logging. Returns the record as written, or
    ``None`` when it no longer exists (nothing is written then: a deleted
    group has no membership to close and no policy to unlink). A ``db`` with
    no store or no ``atomic_update`` (the unit-tier fakes) takes the plain
    write, as before.
    """
    updater = getattr(db, "atomic_update", None)
    if updater is None or getattr(db, "kv_store", None) is None:
        mutate(group)
        group.write_to_db(db.kv_store)
        return group
    fresh = updater(group, mutate)
    if fresh is None:
        logger.warning("Consistency group %s no longer exists; its update is dropped",
                       group.uuid[:8])
    return fresh


def remove_member_from_group(group, lvol_id):
    """Close the member's epoch at the current generation (detach semantics).

    History-preserving: the member's snapshots in prior generations are
    untouched (design §8.2), only the epoch's ``removed_seq`` is set -- until the
    member is the last one out, at which point the group is reset to generation 0
    (see :func:`_reset_generation_if_emptied`).

    The close is computed on the record as stored, not on ``group`` as handed
    in (see :func:`_update_group`): the caller's copy may predate a concurrent
    policy detach or another member's close.
    """
    if group is None:
        return
    outcome: dict = {}

    def _close(fresh):
        outcome.clear()
        members = dict(fresh.members or {})
        entry = members.get(lvol_id)
        if not entry or entry.get("removed_seq", 0) != 0:
            return False
        if fresh.last_group_seq < entry.get("joined_seq", 1):
            # No generation ever contained this member, so there is no history
            # to preserve, and a closed-empty window is unrepresentable:
            # removed_seq == 0 is the open-epoch sentinel, so stamping
            # joined_seq - 1 for a first-generation member would read as still
            # open and the member would count as one forever (2026-09-11: a
            # restored group at generation 0 kept every deleted member).
            del members[lvol_id]
            outcome["dropped"] = True
        else:
            entry = dict(entry)
            entry["removed_seq"] = fresh.last_group_seq
            members[lvol_id] = entry
            outcome["removed_seq"] = entry["removed_seq"]
        if not any(m.get("removed_seq", 0) == 0 for m in members.values()):
            outcome["emptied"] = fresh.last_group_seq
            members = {}
        fresh.members = members
        return True

    if _update_group(group, _close) is None or not outcome:
        return
    if outcome.get("dropped"):
        logger.info("Volume %s left consistency group %s before any "
                    "generation contained it; membership entry dropped",
                    lvol_id, group.uuid[:8])
    else:
        logger.info("Volume %s left consistency group %s (included up to "
                    "generation %d)", lvol_id, group.uuid[:8], outcome["removed_seq"])
    if "emptied" in outcome:
        logger.info("Consistency group %s has no live members; closed epochs cleared, "
                    "generation counter kept at %d", group.uuid[:8], outcome["emptied"])


def remove_member(policy_id, lvol_id):
    """Policy path: resolve the policy's group, then close ``lvol_id``'s epoch."""
    remove_member_from_group(
        db.get_consistency_group_for_policy(policy_id), lvol_id)


def detach_existing_volume(group, lvol_id):
    """Detach a member AND clear the volume's denormalized group pointer.

    The label path's counterpart of :func:`join_existing_volume` (design
    §4.5): the epoch closes one-way via :func:`remove_member_from_group`
    (history-preserving, §8.2), and ``lvol.group_id`` is cleared so the volume
    reads as a non-member (the migration webhook, §9.5, keys off it). The
    group's members map keeps the closed epoch for generation history.
    Idempotent: detaching a non-member is a no-op, and a missing volume record
    only skips the pointer cleanup.
    """
    remove_member_from_group(group, lvol_id)
    try:
        volume = db.get_lvol_by_id(lvol_id)
    except KeyError:
        return
    if volume.group_id:
        volume.group_id = ""
        volume.write_to_db(db.kv_store)


def group_for_lvol(lvol_id):
    """The consistency group this lvol is an open-epoch member of, or None.

    Membership lives in the group's ``members`` map rather than on the lvol, so
    this scans the cluster's groups. Used by the volume delete and read paths
    (design §8.2, §9.5).
    """
    for g in db.get_consistency_groups():
        entry = (g.members or {}).get(lvol_id)
        if entry and entry.get("removed_seq", 0) == 0:
            return g
    return None


def pinned_node_for_group(group):
    """The node a NEW member of ``group`` must be created on, or None."""
    if group is not None and group.node_id:
        return group.node_id
    return None


def pinned_node_for_policy(policy):
    """The node a NEW volume under this policy must be created on, or None."""
    return pinned_node_for_group(
        db.get_consistency_group_for_policy(policy.get_id()))


# --------------------------------------------------------------------------- #
# Generation membership warnings (requirement 4) — pure logic
# --------------------------------------------------------------------------- #

def generation_membership_warnings(group, seq):
    """The two warnings an operator must see when failing over to ``seq``.

    Returns a list of strings:
      * one for current members NOT included in that generation (late
        joiners whose ``joined_seq`` is newer than ``seq``);
      * one for volumes included in that generation that are NO LONGER
        members (their epoch covers ``seq`` but ``removed_seq`` is set).
    Empty list when the generation matches current membership exactly.
    """
    if group is None or not seq:
        return []
    missing = []
    stale = []
    for lvol_id, m in (group.members or {}).items():
        joined = m.get("joined_seq", 1)
        removed = m.get("removed_seq", 0)
        is_current = removed == 0
        included = joined <= seq and (removed == 0 or seq <= removed)
        if is_current and not included:
            missing.append(lvol_id)
        if not is_current and included:
            stale.append(lvol_id)
    warnings = []
    if missing:
        warnings.append(
            "generation %d predates %d current group member(s); NOT included "
            "in this point-in-time: %s" % (seq, len(missing), ", ".join(sorted(missing))))
    if stale:
        warnings.append(
            "generation %d includes %d volume(s) that are no longer group "
            "members: %s" % (seq, len(stale), ", ".join(sorted(stale))))
    return warnings


def warnings_for_snapshot(lvol, snapshot):
    """Convenience for the fail-over path: warnings for the generation the
    chosen snapshot belongs to, [] for non-group snapshots/policies."""
    seq = getattr(snapshot, "group_seq", 0)
    group_id = getattr(snapshot, "group_id", "")
    if not seq or not group_id:
        return []
    try:
        group = db.get_consistency_group_by_id(group_id)
    except KeyError:
        return []
    return generation_membership_warnings(group, seq)


# --------------------------------------------------------------------------- #
# Group replication status roll-up (design-csi-addons-replication.md §14.4/§14.6)
# --------------------------------------------------------------------------- #

# Severity order for rolling a group's health up to its worst member: a group is
# only as healthy as its sickest member. An unknown state ranks worst (5), so a
# state the roll-up does not recognize is never silently treated as healthy.
_GROUP_STATE_SEVERITY = {
    "error": 5,
    "degraded": 4,
    "not_replicating": 3,
    "lagging": 2,
    "replicating": 1,
    "in_sync": 0,
}


def aggregate_group_replication_info(member_infos):
    """Roll a consistency group's per-member replication status up to one group
    verdict: the group's recovery point is its OLDEST member's, its lag and
    health are its WORST member's, and its backlog is the sum, because a group is
    only as protected as its slowest, sickest member. A member with no recovery
    point leaves the whole group without one. Roles report ``none`` unless every
    member agrees, since a healthy group's members share a role.

    Pure function over the dicts ``lvol_controller.get_replication_info`` returns
    (design-csi-addons-replication.md §14.4/§14.6).
    """
    if not member_infos:
        return {
            "member_count": 0,
            "role": "none",
            "state": "not_replicating",
            "last_replicated_at": None,
            "lag_seconds": None,
            "outstanding_count": 0,
            "outstanding_bytes": 0,
            "resyncing": False,
        }

    roles = {info.get("role", "none") for info in member_infos}
    role = roles.pop() if len(roles) == 1 else "none"

    state = max((info.get("state", "not_replicating") for info in member_infos),
                key=lambda s: _GROUP_STATE_SEVERITY.get(s, 5))

    lasts = [info.get("last_replicated_at") for info in member_infos]
    if any(value is None for value in lasts):
        last_replicated_at = None
        lag_seconds = None
    else:
        last_replicated_at = min(lasts)
        lags = [info.get("lag_seconds") for info in member_infos if info.get("lag_seconds") is not None]
        lag_seconds = max(lags) if lags else None

    return {
        "member_count": len(member_infos),
        "role": role,
        "state": state,
        "last_replicated_at": last_replicated_at,
        "lag_seconds": lag_seconds,
        "outstanding_count": sum(int(info.get("outstanding_count", 0) or 0) for info in member_infos),
        "outstanding_bytes": sum(int(info.get("outstanding_bytes", 0) or 0) for info in member_infos),
        "resyncing": any(bool(info.get("resyncing", False)) for info in member_infos),
    }


def attach_group_policy(group, policy_id, defer_peer_placement=False):
    """Attach a standalone consistency group to a group replication policy so the
    whole group replicates as one unit (design-csi-addons-replication.md §14.4).

    The members already belong to the group -- they joined at provisioning by the
    ``storage.simplyblock.io/consistency-group`` label -- so this links the group
    to the policy and starts each OPEN member replicating. It never re-adds a
    member: ``add_member_to_group`` stamps a fresh ``joined_seq``, which would
    tear the group's snapshot-generation history. Any replication policy works:
    membership is what makes the group crash-consistent, so the snapshot monitor
    ships one GROUP snapshot per interval for its members regardless of a policy
    flag.

    ``defer_peer_placement`` is passed to each member's replication_start.
    """
    from simplyblock_core.controllers import replication_policy_controller
    try:
        pol = db.get_replication_policy_by_id(policy_id)
    except KeyError:
        pol = None
    if pol is None:
        raise ConsistencyGroupError(f"replication policy {policy_id} not found")
    target = db.get_replication_target_by_id(pol.target_id)

    policy_id = pol.get_id()
    group = _update_group(group, lambda g: setattr(g, "policy_id", policy_id))
    if group is None:
        raise ConsistencyGroupError(f"consistency group {policy_id} no longer exists")

    open_members = [m for m in list_members(group) if not m.get("removed_seq")]
    for member in open_members:
        replication_policy_controller.start_member_replication(
            member["lvol_id"], pol, target, defer_peer_placement=defer_peer_placement)
    logger.info("Consistency group %s attached to replication policy %s "
                "(%d member(s) replicating)", group.uuid[:8], pol.policy_name,
                len(open_members))
    return group


def _policy_family(name):
    """The part of a policy name that is the same in both directions: the name
    before its final ``-to-<site>`` (dr-hub derives ``sb-dr-<plan>-<method>-to-
    <site>`` per direction), else the whole name."""
    head, sep, _ = (name or "").rpartition("-to-")
    return head if sep else (name or "")


def reverse_replication_policy(cluster_id, toward_cluster_id, former_policy_name=""):
    """The active replication policy on *cluster_id* whose target is
    *toward_cluster_id*: the policy a group promoted onto *cluster_id* must
    follow so its data replicates back to where it came from. Among several,
    the one of the same family as the group's former policy wins (the same plan
    and method, the other direction), then the oldest by name for a stable pick.
    None when the cluster has no such policy."""
    candidates = []
    for pol in db.get_replication_policies(cluster_id):
        if getattr(pol, "status", "active") != "active":
            continue
        try:
            target = db.get_replication_target_by_id(pol.target_id)
        except KeyError:
            continue
        if getattr(target, "status", "active") != "active":
            continue
        if target.target_cluster_id == toward_cluster_id:
            candidates.append(pol)
    if not candidates:
        return None
    family = _policy_family(former_policy_name)
    candidates.sort(key=lambda pol: (not family or _policy_family(pol.policy_name) != family,
                                     pol.policy_name))
    return candidates[0]


def attach_reverse_replication(group, toward_cluster_id, former_policy_name=""):
    """After *group* was promoted onto its cluster (a fail-over from the
    replicated copy, or a fail-back), attach it to that cluster's replication
    policy toward *toward_cluster_id*, so its members replicate back and the
    next group snapshot ships there. The per-volume fail-over sets up the same
    reverse replication; csi-addons does not call Enable again after a promote,
    so without this the promoted group replicated nowhere and Ramen waited for
    a first sync forever (2026-10-04, WordPress on site B).

    Idempotent: a group already following a policy keeps it, and only its open
    members that do not replicate under it are started. Never raises: the
    promote already succeeded, so a missing policy or a failure to start a
    member is logged, not propagated. Returns the policy attached or followed,
    or None."""
    try:
        group = db.get_consistency_group_by_id(group.get_id())
    except KeyError:
        return None
    if getattr(group, "policy_id", ""):
        return _start_unreplicated_members(group, toward_cluster_id)
    pol = reverse_replication_policy(group.cluster_id, toward_cluster_id, former_policy_name)
    if pol is None:
        logger.warning("Consistency group %s on %s promoted, but the cluster has no "
                       "active replication policy toward %s: it does not replicate back",
                       group.group_name, group.cluster_id, toward_cluster_id)
        return None
    try:
        # A promote does not wait on the peer, which after a fail-over is
        # likely still cut off: the members' replication tasks place them.
        attach_group_policy(group, pol.get_id(), defer_peer_placement=True)
    except Exception as e:                          # noqa: BLE001 -- the promote stands
        logger.error("Consistency group %s promoted, but attaching it to %s failed: %s",
                     group.group_name, pol.policy_name, e)
        return None
    logger.info("Consistency group %s replicates back toward %s under policy %s",
                group.group_name, toward_cluster_id, pol.policy_name)
    return pol


def _start_unreplicated_members(group, toward_cluster_id):
    """For *group*, already following a policy: start each open member that
    does not replicate under it, when that policy replicates toward
    *toward_cluster_id*. A member that joined after the policy was attached
    has nothing else to start it: csi-addons attaches the policy to the
    emptied group just before the fail-back's promote rejoins the clone (bed
    run 20261204-0408-ebs-splitdr, F3: WordPress home on site A, never
    replicated back). Returns the policy, or None when it points elsewhere."""
    from simplyblock_core.controllers import replication_policy_controller
    try:
        pol = db.get_replication_policy_by_id(group.policy_id)
        target = db.get_replication_target_by_id(pol.target_id)
    except KeyError:
        return None
    if target.target_cluster_id != toward_cluster_id:
        return None
    for member in list_members(group):
        if member.get("removed_seq"):
            continue
        try:
            lvol = db.get_lvol_by_id(member["lvol_id"])
        except KeyError:
            continue
        if lvol.do_replicate and lvol.replication_policy_id == pol.get_id():
            continue
        try:
            # As in attach_reverse_replication: the peer may still be cut off.
            replication_policy_controller.start_member_replication(
                lvol.get_id(), pol, target, defer_peer_placement=True)
        except Exception as e:                      # noqa: BLE001 -- the promote stands
            logger.error("Consistency group %s: member %s not started replicating "
                         "toward %s: %s", group.group_name, lvol.get_id(),
                         toward_cluster_id, e)
            continue
        logger.info("Consistency group %s: member %s replicates back toward %s under "
                    "policy %s", group.group_name, lvol.get_id(), toward_cluster_id,
                    pol.policy_name)
    return pol


def detach_group_policy(group):
    """Disable group replication: stop every member replicating and unlink the
    group from its policy, WITHOUT dissolving the group. The members stay grouped
    by their label (design-csi-addons-replication.md §14.4). Idempotent: a group
    following no policy still stops each member (a no-op per member) and clears
    the pointer.
    """
    from simplyblock_core.controllers import replication_policy_controller
    group = db.get_consistency_group_by_id(group.get_id())
    for member in list_members(group):
        if member.get("removed_seq"):
            continue
        replication_policy_controller.stop_member_replication(member["lvol_id"])
    # Stopping the members takes seconds, and a member may leave the group
    # meanwhile (a fail-back promote deleting it): unlink the policy on the
    # record as it is NOW, never by writing the copy read above back.
    group = _update_group(group, lambda g: setattr(g, "policy_id", "")) or group
    logger.info("Consistency group %s detached from its replication policy",
                group.uuid[:8])
    return group


def aggregate_group_demote(member_results):
    """Roll each member's demote result up to one group verdict (design
    §14.4). ``member_results`` is a list of ``(lvol_id, result)`` where result is
    ``demote_lvol``'s return: a dict ``{"demoted": bool, ...}`` or a
    ``(False, error)`` tuple. The group is demoted only when EVERY member is;
    a member that hard-errors makes the whole group's demote an error. Pure
    function.
    """
    members = []
    error = None
    all_demoted = True
    for lvol_id, result in member_results:
        if isinstance(result, tuple):        # (False, error)
            all_demoted = False
            error = error or f"{lvol_id}: {result[1]}"
            members.append({"lvol_id": lvol_id, "demoted": False, "error": str(result[1])})
            continue
        demoted = bool(result.get("demoted"))
        all_demoted = all_demoted and demoted
        members.append({"lvol_id": lvol_id, "demoted": demoted})
    return {"demoted": all_demoted and error is None, "members": members, "error": error}


def _members_are_superseded_source(members):
    """True when every member is the SOURCE side of a failed-over relationship --
    the recovered old primary after an unplanned failover. Such a source is
    superseded (the peer's clone already holds every post-failover write), so it
    demotes by fencing alone, with nothing to ship.

    The discriminator is the relationship state alone: being the SOURCE of a
    FAILED_OVER relationship. do_replicate is deliberately NOT required to be
    clear -- an UNPLANNED failover shuts the source's data plane down, so
    replication_stop never runs to clear it, and the recovered old primary comes
    back with do_replicate still True. Gating on do_replicate=False missed exactly
    that case, so demote_group fell to the ship-home path and never converged
    ("group demote is still converging" indefinitely, 2026-10-01). A
    planned-relocate source -- the live-pipe case that gate was protecting -- is
    never FAILED_OVER, so the state check already excludes it."""
    from simplyblock_core.controllers import lvol_controller
    from simplyblock_core.models.lvol_model import LVolReplication
    for m in members:
        rep = lvol_controller._replication_for_lvol(db, m.get_id())
        if rep is None or rep.state != LVolReplication.STATE_FAILED_OVER:
            return False
        if not (rep.source_lvol and rep.source_lvol.get_id() == m.get_id()):
            return False
    return True


def _peer_group_is_being_served(members):
    """True when any member's NVMe subsystem has a connected host controller --
    the workload is live on this (peer) side right now.

    This is the one signal that separates a relocate fail-back from a re-protect
    after an UNPLANNED failover, because the replication state is identical in
    both: either way the peer holds settled failed-over TARGET clones and this
    group's own members are superseded sources (#31).

      * Relocate back: Ramen has already stopped the workload on the peer (source
        cleanup deletes the pods before the demote), so the clones have no
        connected host -- the demote may safely resolve here and ship the cut
        home.
      * Re-protect: the peer is the serving primary with the app writing to it, so
        resolving the demote here would fence the live volumes and cut the
        survivor off the instant the recovered site rejoins.

    Fails safe: a member whose node cannot be reached, or whose connection state
    cannot be read, is treated as still being served. The worst case of that
    choice is a relocate that stalls and retries (recoverable); the worst case of
    the opposite default is fencing a live app (an outage).

    A member on a sync-replication cluster is probed on every instance of its
    LVS, the triplets of both sites: its ``node_id`` is the home owner, while a
    host only holds controllers on the triplet of the site the LVS is led from,
    which may be the remote one."""
    from simplyblock_core.storage_node_ops import _lvs_member_ids, _sync_site
    for m in members:
        try:
            owner = db.get_storage_node_by_id(m.node_id)
            node_ids = _lvs_member_ids(owner) if _sync_site(owner) else (owner.get_id(),)
            for node_id in node_ids:
                node = owner if node_id == owner.get_id() else db.get_storage_node_by_id(node_id)
                if node.rpc_client().nvmf_subsystem_get_controllers(m.nqn):
                    return True
        except Exception as e:
            logger.warning("Peer serving-check for %s could not reach its node "
                           "(%s); treating it as still served so a demote never "
                           "fences a live volume", m.get_id(), e)
            return True
    return False


def demote_group(group, superseded=False):
    """Demote the whole consistency group as ONE crash-consistent unit
    (design-csi-addons-replication.md §14.4).

    ``superseded``: the caller says this group was failed over elsewhere (the
    control-plane split's fence order, decided by the layer above). Every
    member of THIS group is demoted as superseded: fenced, its replication
    stopped, no group cut. No peer group is resolved: the order names this
    site's group, and the failover record is on the other site.

    The demote generation is a SINGLE ``bdev_lvol_snapshot_group`` -- one atomic
    cut across every member, carrying one ``group_seq`` -- NOT a per-member
    snapshot each. That is what lets the peer's promote clone the whole group
    from one common generation; per-member demote snapshots share no group_seq
    and the peer's group-generation resolution would find no common cut.

    Re-drivable, not queued:
      * First call, ship-home (the current primary demoting for a relocate):
        fence every member, configure each member's fail-back so the reverse pipe
        exists, then take ONE group snapshot and track each member's slice of it.
      * First call, superseded source (the recovered old primary): nothing to
        ship -- demote_lvol fences each and completes at once.
      * Later calls: report done once every member's slice of the demote
        generation has replicated to the peer. This path deliberately does NOT
        reuse demote_lvol's per-member wait, whose retrigger branch would take a
        fresh single-volume snapshot and break the group cut.
    """
    from simplyblock_core.controllers import (
        lvol_controller,
        replication_policy_controller,
    )
    from simplyblock_core.models.lvol_model import LVolReplication
    from simplyblock_core.services import replication_final_step

    group = db.get_consistency_group_by_id(group.get_id())
    members = []
    for m in list_members(group):
        try:
            members.append(db.get_lvol_by_id(m["lvol_id"]))
        except KeyError:
            continue

    if superseded:
        return aggregate_group_demote(
            [(m.get_id(), lvol_controller.demote_lvol(m.get_id(), superseded=True))
             for m in members])

    # Relocate fail-back: the demote is issued against THIS (origin) group via its
    # origin-pinned handle (cg:<origin>:<id>), but after a fail-over the current
    # primary -- the data that must actually be demoted and shipped home -- lives
    # in the PEER group. So when this group holds no shippable members of its own
    # (empty, or only superseded sources whose writes already moved to the peer),
    # resolve the peer group and demote ITS live clones instead: point each clone's
    # reverse pipe home and take the demote cut there. This is the demote analog of
    # _failback_group (the promote) and the per-volume resolveToLocalReplica the
    # driver runs -- DemoteGroup does neither, so without this the relocate demote
    # no-ops the origin and the fail-back promote loops on "the demote cut has not
    # finished shipping" (live 2026-09-28).
    if not members or _members_are_superseded_source(members):
        try:
            policy = (db.get_replication_policy_by_id(group.policy_id)
                      if group.policy_id else None)
        except KeyError:
            policy = None
        if policy is not None:
            peer = replication_policy_controller._resolve_active_peer_group(group, policy)
            if peer is not None:
                peer_members = []
                for m in list_members(peer):
                    try:
                        peer_members.append(db.get_lvol_by_id(m["lvol_id"]))
                    except KeyError:
                        continue
                if peer_members and not _members_are_superseded_source(peer_members):
                    # The peer holds settled failed-over clones in BOTH a relocate
                    # fail-back and a re-protect after an unplanned failover -- the
                    # replication state is the same. Resolve the demote here ONLY
                    # when the peer is no longer being served (relocate: Ramen has
                    # stopped the app first). If it is still the serving primary,
                    # this is a re-protect: leave it untouched and fall through to
                    # fence this group's own superseded sources, or fencing the
                    # peer would cut off the survivor (#31).
                    if _peer_group_is_being_served(peer_members):
                        logger.info("Group demote of %s left on the origin: peer "
                                    "group %s on cluster %s is the serving primary "
                                    "(host still attached), so this is a re-protect "
                                    "after an unplanned failover, not a relocate -- "
                                    "fencing the peer would cut off the survivor (#31)",
                                    group.group_name, peer.uuid[:8], peer.cluster_id)
                    else:
                        logger.info("Group demote of %s resolved to peer group %s on "
                                    "cluster %s: demoting its %d live member(s) so the "
                                    "demote cut ships home",
                                    group.group_name, peer.uuid[:8], peer.cluster_id,
                                    len(peer_members))
                        group, members = peer, peer_members

    if not members:
        return {"demoted": True, "members": []}

    started = any(m.replication_demote_state in
                  (LVol.REPLICATION_DEMOTE_PENDING, LVol.REPLICATION_DEMOTE_DONE)
                  for m in members)

    if not started:
        # Superseded source: nothing to ship, demote_lvol fences + marks done.
        if _members_are_superseded_source(members):
            results = [(m.get_id(), lvol_controller.demote_lvol(m.get_id()))
                       for m in members]
            return aggregate_group_demote(results)

        # Ship-home: fence every member and point its reverse pipe home BEFORE
        # the group snapshot, so the one generation we take actually replicates.
        for m in members:
            try:
                node = db.get_storage_node_by_id(m.node_id)
                replication_final_step.fence_source_paths(
                    node, node.lvstore, m.nqn, m.ns_id)
            except Exception as e:
                logger.warning("Demote fence of %s failed: %s", m.get_id(), e)
            if not m.do_replicate:
                rep = lvol_controller._replication_for_lvol(db, m.get_id())
                if (rep is not None and rep.state == LVolReplication.STATE_FAILED_OVER
                        and rep.target_lvol and rep.target_lvol.get_id() == m.get_id()):
                    lvol_controller.replication_failback(m.get_id())

        group = db.get_consistency_group_by_id(group.get_id())
        group_seq, err = create_group_snapshot_for_group(group)
        if err:
            return {"demoted": False, "error": err,
                    "members": [{"lvol_id": m.get_id(), "demoted": False, "error": err}
                                for m in members]}

        by_lvol = {s.lvol.get_id(): s.get_id()
                   for s in generation_snapshots(group, group_seq) if s.lvol}
        for m in members:
            sid = by_lvol.get(m.get_id())
            if not sid:
                continue
            m = db.get_lvol_by_id(m.get_id())
            m.replication_demote_snapshot_id = sid
            m.replication_demote_state = LVol.REPLICATION_DEMOTE_PENDING
            m.write_to_db(db.kv_store)
        return {"demoted": False,
                "members": [{"lvol_id": m.get_id(), "demoted": False} for m in members]}

    # Already taken: report done once every member's slice of the demote
    # generation has replicated. No retrigger -- the group cut is fixed.
    member_status = []
    all_done = True
    for m in members:
        if m.replication_demote_state == LVol.REPLICATION_DEMOTE_DONE:
            member_status.append({"lvol_id": m.get_id(), "demoted": True})
            continue
        replicated = False
        try:
            snap = db.get_snapshot_by_id(m.replication_demote_snapshot_id)
            replicated = bool(snap.target_replicated_snap_uuid)
        except KeyError:
            replicated = False
        if replicated:
            m.replication_demote_state = LVol.REPLICATION_DEMOTE_DONE
            m.write_to_db(db.kv_store)
            member_status.append({"lvol_id": m.get_id(), "demoted": True})
        else:
            all_done = False
            member_status.append({"lvol_id": m.get_id(), "demoted": False})
    return {"demoted": all_done, "members": member_status}


def failback_group(group, source_cluster_id=None):
    """Fail the whole group back: point every member's replication back at the
    source cluster (design-csi-addons-replication.md §14.4). The cutover itself is
    each member's own commit, as at the per-volume level. Returns ``configured:
    False`` with per-member detail if any member could not be configured.
    """
    from simplyblock_core.controllers import lvol_controller

    # A resync must land on the group that holds the live data. A group with no
    # live members -- empty, or holding only superseded failed-over sources whose
    # writes already moved to the peer -- is the retired end of a move. Failing it
    # back configures nothing, and reporting success there masks a mis-resolution
    # (the driver resolves a resync to the group's active end, so a retired group
    # arriving here means it resolved wrong) as a healthy re-protect -- which is
    # exactly how #33 stayed invisible: the survivor ran unprotected while Ramen
    # saw PeerReady. Refuse loudly instead. resolve_group no longer names a retired
    # group as active (#33), so this is defense in depth.
    member_lvols = []
    for member in list_members(group):
        try:
            member_lvols.append(db.get_lvol_by_id(member["lvol_id"]))
        except KeyError:
            continue
    if not member_lvols or _members_are_superseded_source(member_lvols):
        return {"configured": False, "members": [],
                "error": (f"consistency group {group.group_name} holds no live members "
                          "to fail back: the resync was addressed to the retired group, "
                          "resolve to the live peer group first")}

    # Only the members that exist as volumes: an open entry whose record is
    # gone (a stale epoch, run 20261020-1920-ebs) has nothing to fail back and
    # must not fail the live members' re-protect with it.
    members = []
    configured = True
    for lvol in member_lvols:
        lvol_id = lvol.get_id()
        result = lvol_controller.replication_failback(lvol_id, source_cluster_id=source_cluster_id)
        if isinstance(result, tuple) or not result:
            configured = False
            detail = str(result[1]) if isinstance(result, tuple) else "failed to configure fail-back"
            members.append({"lvol_id": lvol_id, "configured": False, "error": detail})
        else:
            members.append({"lvol_id": lvol_id, "configured": True})
    return {"configured": configured, "members": members}


# --------------------------------------------------------------------------- #
# The group snapshot tick
# --------------------------------------------------------------------------- #

def _precheck_members(group):
    """Health precheck before the freeze (design §5.1).

    Returns (members, None) when every current member is online and on the
    pinned store, or (None, error) naming the members at fault. Prechecking
    beats leaning on the all-or-nothing rollback: it avoids freezing I/O across
    the healthy members for a snapshot one unhealthy member had already doomed,
    and it produces a precise error rather than a mid-sequence RPC failure.
    """
    if getattr(group, "subsystem_move", None):
        # The members' namespaces are changing subsystem: a freeze now could
        # land between a namespace leaving its source and reaching the target.
        return None, ("consistency group snapshot refused — a subsystem move "
                      f"({group.subsystem_move.get('id', '')}) is active on the group")
    members = []
    offline = []
    off_store = []
    for lvol_id, m in (group.members or {}).items():
        if m.get("removed_seq", 0) != 0:
            continue
        try:
            lvol = db.get_lvol_by_id(lvol_id)
        except KeyError:
            offline.append(f"{lvol_id[:8]} (no record)")
            continue
        if lvol.status != LVol.STATUS_ONLINE:
            offline.append(f"{lvol_id[:8]} ({lvol.status})")
            continue
        if lvol.lvs_name != group.lvs_name or lvol.node_id != group.node_id:
            off_store.append(f"{lvol_id[:8]} on {lvol.node_id[:8]}/{lvol.lvs_name}")
            continue
        members.append(lvol)
    if offline or off_store:
        parts = []
        if offline:
            parts.append("unhealthy member(s): " + ", ".join(sorted(offline)))
        if off_store:
            parts.append(
                f"member(s) off the pinned store {group.node_id[:8]}/"
                f"{group.lvs_name}: " + ", ".join(sorted(off_store)))
        return None, ("consistency group snapshot refused — " + "; ".join(parts))
    return members, None


def create_group_snapshot(policy_id, snap_type=SnapShot.TYPE_INTERNAL, lock=True):
    """Policy path: resolve the policy's group and snapshot it as one generation."""
    policy = db.get_replication_policy_by_id(policy_id)
    group = db.get_consistency_group_for_policy(policy.get_id())
    if group is None:
        return None, f"Policy {policy_id} has no consistency group"
    return create_group_snapshot_for_group(group, snap_type=snap_type, lock=lock)


def generation_for_request(group, request_id):
    """The sequence of the generation taken with ``request_id``.

    None when no generation of this group carries the id, and always None for
    an empty id, so a take without an id never matches one.
    """
    if not request_id:
        return None
    return next((s.group_seq for s in _group_snapshots(group)
                 if s.group_request_id == request_id), None)


def _write_member_intent(group, pool, p, now_ts, snap_type):
    """The in_creation record of one member's snapshot in a take: what the
    reaper needs to find and roll back its blob. Returns its id."""
    lvol = p["lvol"]
    snap = SnapShot()
    snap.uuid = str(uuid_module.uuid4())
    snap.data_uuid = str(uuid_module.uuid4())
    snap.size = lvol.size
    snap.pool_uuid = pool.get_id()
    snap.cluster_id = pool.cluster_id
    snap.snap_name = p["snap_name"]
    snap.snap_bdev = f"{group.lvs_name}/{p['snap_bdev_name']}"
    snap.created_at = now_ts
    snap.lvol = lvol
    snap.fabric = lvol.fabric
    snap.vuid = p["vuid"]
    snap.status = SnapShot.STATUS_IN_CREATION
    snap.snap_type = snap_type
    snap.create_dt = str(datetime.now())
    snap.write_to_db(db.kv_store)
    return snap.get_id()


def create_group_snapshot_for_group(group, snap_type=SnapShot.TYPE_INTERNAL, lock=True,
                                    request_id="", delete_wait=None):
    """Take ONE crash-consistent snapshot of every group member.

    Returns (group_seq, None) or (None, error): the generation is what was
    taken, and generation_snapshots(group, group_seq) its member snapshots.
    All-or-nothing:
    a failure anywhere rolls back every snapshot bdev of this tick (SPDK
    already GC'd if the failure was inside the RPC; registration/record
    failures are rolled back here) and the generation counter does not move.

    ``request_id`` makes the take idempotent for a caller that may retry it
    after losing the answer: it is stamped on every member snapshot, and a take
    with an id some generation of this group already carries returns that
    generation without taking another.
    """
    taken = generation_for_request(group, request_id)
    if taken is not None:
        return taken, None

    members, precheck_err = _precheck_members(group)
    if precheck_err is not None:
        return None, precheck_err
    if not members:
        return None, "consistency group has no members"

    # A member whose newest snapshot is still being deleted would have its new
    # generation snapshot register on the peers before that delete reaches them
    # (snapshot_controller.parent_snapshot_delete_in_flight). One budget for all
    # members; the snapshot monitor passes 0 (it runs those deletes itself).
    wait_deadline = time.time() + (constants.LVOL_SYNC_DELETE_WAIT_SEC
                                   if delete_wait is None else delete_wait)
    for member in members:
        pending = _wait_for_parent_snapshot_delete(
            member.get_id(), max(0.0, wait_deadline - time.time()))
        if pending:
            return None, (f"{SNAPSHOT_DELETE_PENDING}: "
                          f"{', '.join(s.snap_bdev or s.get_id() for s in pending)} of member "
                          f"{member.get_id()}; retry once its delete has finished on every member")

    host_node = db.get_storage_node_by_id(group.node_id)
    pool = db.get_pool_by_id(members[0].pool_uuid)
    cluster = db.get_cluster_by_id(pool.cluster_id)
    site_activation = activation_gate.site_activation_blocks(cluster, host_node)
    if site_activation:
        return None, f"Cannot create group snapshot on LVS {group.lvs_name}: {site_activation}"

    # Leader + HA member set, same as the single-snapshot path.
    secondary_ids = [host_node.secondary_node_id]
    if host_node.tertiary_node_id:
        secondary_ids.append(host_node.tertiary_node_id)
    all_nodes = [host_node]
    for sid in secondary_ids:
        if not sid:
            continue
        try:
            all_nodes.append(db.get_storage_node_by_id(sid))
        except KeyError:
            pass
    primary_node = _find_lvs_leader(pool.cluster_id, group.lvs_name, all_nodes)
    if not primary_node:
        return None, (f"No leader available for LVS {group.lvs_name} — "
                      f"rejecting the group snapshot until leadership is "
                      f"re-established")
    from simplyblock_core.storage_node_ops import (
        check_non_leader_for_operation,
        member_absent_on_recorded_site,
    )
    secondary_nodes = []
    for n in all_nodes:
        if n.get_id() == primary_node.get_id() or n.status != StorageNode.STATUS_ONLINE:
            continue
        if not member_absent_on_recorded_site(cluster, n):
            secondary_nodes.append(n)
            continue
        # Sync replication: an ONLINE node of the recorded site holds its
        # instance only once the site activation has rebuilt it; one being
        # rebuilt refuses the generation instead of deferring its registration.
        action = check_non_leader_for_operation(n.get_id(), group.lvs_name, operation_type="create")
        if action == "proceed":
            secondary_nodes.append(n)
        elif action != "skip":
            return None, (f"Cannot create group snapshot on LVS {group.lvs_name}: member "
                          f"{n.get_id()[:8]} of site {n.site} is being rebuilt; retry")

    # Serialize concurrent takes on THIS group end to end. Without it, two
    # group snapshots taken with a near-zero gap both read the same
    # last_group_seq and stamp the same group_seq, so one generation number
    # holds two generations of member snapshots and the next is skipped
    # (observed live: seq 11 held 39 member snapshots, seq 12 never existed).
    # object_mutation_lock, keyed on the group, is the same outer lock the
    # single-volume path holds per object; the inner lvstore_op_lock below is
    # taken per single-node RPC inside it. Re-read the group inside the lock
    # so a take that just released it is seen.
    with object_mutation_lock(pool.cluster_id, group.get_id(), enabled=lock):
        group = db.get_consistency_group_by_id(group.get_id())
        # Checked again under the lock: a concurrent take with the same id may
        # have committed between the check above and acquiring it.
        taken = generation_for_request(group, request_id)
        if taken is not None:
            return taken, None
        group_seq = group.last_group_seq + 1
        now_ts = int(time.time())
        plan = []
        for lvol in members:
            snap_vuid = utils.get_random_snapshot_vuid()
            plan.append({
                "lvol": lvol,
                "vuid": snap_vuid,
                "snap_bdev_name": f"SNAP_{snap_vuid}",
                "snap_name": f"repl_cg_{group.uuid[:8]}_{group_seq}_{lvol.get_id()[:8]}_{now_ts}",
            })

        # A member with a snapshot still only an intent (a take cut off before
        # it knew its outcome) waits for the reaper: a generation on top of
        # that blob would put it in the member's chain for good.
        for p in plan:
            pending = _snapshots_in_creation(p["lvol"].get_id())
            if pending:
                return None, (f"Cannot create group snapshot: snapshot {pending[0].snap_bdev} "
                              f"of member {p['lvol'].get_id()} is still being created or "
                              f"resolved; retry")

        # Intent records first, as snapshot_controller.add writes one: a take
        # cut off after SPDK made the blobs and before the records (bed run
        # 20261205-2341: the leader's SPDK went down 2 min into the RPC) left
        # blobs no record knows about, and every later replication of those
        # members refused its chain for good. An intent left in_creation is
        # rolled back by reap_snapshot_intents. It carries no group fields
        # until the generation is whole, so no generation lookup sees it.
        for p in plan:
            p["snap_id"] = _write_member_intent(group, pool, p, now_ts, snap_type)

        def _settle_intents():
            # The intent goes where no member holds its blob; otherwise it
            # stays in_creation for the reaper.
            for p in plan:
                with contextlib.suppress(KeyError):  # already gone: nothing to settle
                    _settle_failed_intent(db.get_snapshot_by_id(p["snap_id"]), p["lvol"])

        rpc_client = primary_node.rpc_client()
        logger.info("Consistency group %s: taking generation %d over %d member(s) "
                    "on %s/%s", group.uuid[:8], group_seq, len(plan),
                    primary_node.get_id()[:8], group.lvs_name)

        # ONE lvstore mutation: the whole frozen window is a single RPC. A
        # failure other than SPDK's own answer (a dropped connection, a
        # timeout) leaves the outcome unknown: it propagates, and the intents
        # stay for the reaper.
        try:
            with lvstore_op_lock(pool.cluster_id, group.lvs_name,
                                 node_id=primary_node.get_id(), enabled=lock):
                ret = rpc_client.bdev_lvol_snapshot_group(
                    group.lvs_name,
                    [{"lvol_name": f"{p['lvol'].lvs_name}/{p['lvol'].lvol_bdev}",
                      "snapshot_name": p["snap_bdev_name"]} for p in plan])
        except RPCRemoteError as e:
            # SPDK unfroze first and garbage-collected the partial snapshots.
            _settle_intents()
            return None, (f"Group snapshot RPC failed on {primary_node.get_id()}: {e}; "
                          f"SPDK rolled the partial group back")
        if not ret:
            # SPDK unfroze first and garbage-collected the partial snapshots.
            _settle_intents()
            return None, (f"Group snapshot RPC failed on {primary_node.get_id()}; "
                          f"SPDK rolled the partial group back")

        # Bound outside the closure: mypy does not carry the ``group is None``
        # guard's narrowing into nested functions.
        group_lvs_name = group.lvs_name

        def _rollback_all():
            for p in plan:
                _rollback_snapshot_bdev(pool.cluster_id, group_lvs_name,
                                        primary_node, p["snap_bdev_name"],
                                        all_nodes, lock=lock)
            _settle_intents()

        # Everything below mirrors snapshot_controller.add's tail per member:
        # read back uuid/blobid and register on the HA peers for every member,
        # then turn the intents into the generation's records.
        for p in plan:
            lvol = p["lvol"]
            snap_bdev = rpc_client.bdev_get(f"{group.lvs_name}/{p['snap_bdev_name']}")
            if not snap_bdev:
                _rollback_all()
                return None, (f"group snapshot {p['snap_bdev_name']} not readable "
                              f"after creation")
            p["snap_uuid"] = snap_bdev["uuid"]
            p["blobid"] = snap_bdev["driver_specific"]["lvol"]["blobid"]
            num_allocated = snap_bdev["driver_specific"]["lvol"]["num_allocated_clusters"]
            p["used_size"] = int(num_allocated * cluster.page_size_in_blocks)

            for sec in secondary_nodes:
                from simplyblock_core.storage_node_ops import (
                    queue_for_restart_drain,
                    wait_or_delay_for_restart_gate,
                )
                gate = wait_or_delay_for_restart_gate(sec.get_id(), group.lvs_name)
                if gate == "delay":
                    queue_for_restart_drain(
                        sec.get_id(), group.lvs_name,
                        lambda s=sec, pp=p, lv=lvol: s.rpc_client().bdev_lvol_snapshot_register(
                            f"{group.lvs_name}/{lv.lvol_bdev}", pp["snap_bdev_name"],
                            pp["snap_uuid"], pp["blobid"]),
                        f"register group snapshot {p['snap_bdev_name']} on {sec.get_id()[:8]}")
                    continue
                with lvstore_op_lock(pool.cluster_id, group.lvs_name,
                                     node_id=sec.get_id(), enabled=lock):
                    try:
                        reg = sec.rpc_client().bdev_lvol_snapshot_register(
                            f"{group.lvs_name}/{lvol.lvol_bdev}", p["snap_bdev_name"],
                            p["snap_uuid"], p["blobid"])
                    except RPCException:
                        reg = None
                if not reg:
                    logger.error("Group snapshot register of %s failed on %s; "
                                 "rolling the WHOLE generation back",
                                 p["snap_bdev_name"], sec.get_id())
                    _rollback_all()
                    return None, f"Failed to register group snapshot on {sec.get_id()}"

        created_ids: list = []
        for p in plan:
            lvol = p["lvol"]
            snap = db.get_snapshot_by_id(p["snap_id"])
            snap.snap_uuid = p["snap_uuid"]
            snap.used_size = p["used_size"]
            snap.blobid = p["blobid"]
            snap.status = SnapShot.STATUS_ONLINE
            snap.group_id = group.get_id()
            snap.group_seq = group_seq
            snap.group_request_id = request_id
            snap.write_to_db(db.kv_store)

            prev = db.get_lvol_latest_snapshot(lvol.get_id(), exclude_uuid=snap.get_id())
            if prev is not None and not prev.next_snap_uuid:
                prev.next_snap_uuid = snap.get_id()
                snap.prev_snap_uuid = prev.get_id()
                prev.write_to_db()
                snap.write_to_db()

            snapshot_events.snapshot_create(snap)
            created_ids.append(snap.get_id())
            p["snap_id"] = snap.get_id()

        # The generation exists in full: bump the counter, then enqueue the
        # per-member replication tasks (transfer machinery is per-snapshot).
        # Only the counter is written, onto the record as stored: the copy read
        # under the lock predates any member that joined during the take, and
        # writing it back whole dropped that member, so it never replicated and
        # the next fail-over was refused (bed run 20261117-1534). A member that
        # joined during the take expects this generation but is not in it; its
        # epoch starts at the next one.
        planned = {p["lvol"].get_id() for p in plan}

        def _counted(fresh):
            fresh.last_group_seq = max(fresh.last_group_seq, group_seq)
            fresh_members = dict(fresh.members or {})
            for lvol_id, entry in fresh_members.items():
                if (lvol_id not in planned and entry.get("removed_seq", 0) == 0
                        and entry.get("joined_seq", 0) == group_seq):
                    fresh_members[lvol_id] = {**entry, "joined_seq": group_seq + 1}
            fresh.members = fresh_members
            return True

        _update_group(group, _counted)

        for p in plan:
            lvol = p["lvol"]
            if lvol.do_replicate:
                task = tasks_controller.add_snapshot_replication_task(
                    pool.cluster_id, lvol.node_id, p["snap_id"])
                if task:
                    snap = db.get_snapshot_by_id(p["snap_id"])
                    snapshot_events.replication_task_created(snap)

        logger.info("Consistency group %s: generation %d complete (%d snapshots)",
                    group.uuid[:8], group_seq, len(created_ids))
        return group_seq, None


# --------------------------------------------------------------------------- #
# Group-scoped listings, generation delete, and headless clone (design §6, §7)
# --------------------------------------------------------------------------- #

def _group_snapshots(group):
    """Every member snapshot that belongs to this group, any generation, on the
    group's own cluster. A replicated copy on the peer cluster carries the same
    group id and is not one of this group's snapshots."""
    return [s for s in db.get_group_snapshots(group.get_id())
            if s.group_seq and s.cluster_id == group.cluster_id]


def list_members(group):
    """Current members with epoch, placement, and online status (design §10).

    The live-membership counterpart of :func:`list_generations`: the volumes a
    NEW group snapshot would contain, versus which members a past one does.
    """
    rows = []
    for lvol_id, m in (group.members or {}).items():
        if m.get("removed_seq", 0) != 0:
            continue
        try:
            lvol = db.get_lvol_by_id(lvol_id)
            online, node_id, lvs_name = (
                lvol.status == LVol.STATUS_ONLINE, lvol.node_id, lvol.lvs_name)
        except KeyError:
            online, node_id, lvs_name = False, "", ""
        rows.append({
            "lvol_id": lvol_id,
            "joined_seq": m.get("joined_seq", 0),
            "removed_seq": m.get("removed_seq", 0),
            "node_id": node_id or group.node_id,
            "lvs_name": lvs_name or group.lvs_name,
            "online": online,
        })
    return rows


def generation_snapshots(group, seq):
    """The member snapshots of generation ``seq`` of ``group``, in any status.

    The one lookup of a generation's snapshots. It does not check that the
    generation is whole; :func:`resolve_complete_generation` does.
    """
    return [s for s in _group_snapshots(group) if s.group_seq == seq]


def resolve_complete_generation(group, seq):
    """Resolve generation ``seq`` of ``group`` to its member snapshots, requiring
    it whole: an ONLINE snapshot of every volume that was a member at ``seq``
    (the membership epochs, ``included_in_seq``). Returns those snapshots.

    Raises:
        ConsistencyGroupError: the generation has no member snapshots.
        IncompleteGenerationError: a member at ``seq`` has no online snapshot in
            it; the error names the missing volumes.
    """
    snaps = generation_snapshots(group, seq)
    if not snaps:
        raise ConsistencyGroupError(
            f"consistency group {group.get_id()} has no member snapshots at generation {seq}")
    online = [s for s in snaps if s.status == SnapShot.STATUS_ONLINE and s.lvol]
    present = {s.lvol.get_id() for s in online}
    expected = {lvol_id for lvol_id in (group.members or {}) if group.included_in_seq(lvol_id, seq)}
    missing = sorted(expected - present)
    if missing:
        raise IncompleteGenerationError(
            f"generation {seq} of consistency group {group.get_id()} has no online "
            f"snapshot of member(s) {', '.join(missing)}")
    return online


def list_generations(group):
    """Historical per-generation view (design §6.3): one row per ``group_seq``.

    ``expected`` is computed from the membership epochs (``included_in_seq``
    over the membership at that generation), ``present`` from the member
    snapshots that still exist online. A generation whose present count is below
    expected is incomplete (a member snapshot was pruned or hard-deleted, §8)
    and is reported as such rather than discovered at restore time.
    """
    by_seq: dict = {}
    for s in _group_snapshots(group):
        by_seq.setdefault(s.group_seq, []).append(s)
    rows = []
    for seq in sorted(by_seq):
        member_snaps = by_seq[seq]
        expected = sum(1 for lvol_id in (group.members or {})
                       if group.included_in_seq(lvol_id, seq))
        present = sum(1 for s in member_snaps
                      if s.status == SnapShot.STATUS_ONLINE)
        rows.append({
            "group_seq": seq,
            "created_at": min((s.created_at for s in member_snaps), default=0),
            "expected": expected,
            "present": present,
            "complete": expected > 0 and present >= expected,
            "members": [{
                "lvol_id": s.lvol.get_id() if s.lvol else "",
                "snapshot_id": s.get_id(),
                "ready": s.status == SnapShot.STATUS_ONLINE,
            } for s in member_snaps],
        })
    return rows


def delete_generation(group, seq):
    """Delete every member snapshot of generation ``seq`` atomically; never the
    group itself (design §10). Returns (deleted_ids, None) or (None, error).
    """
    from simplyblock_core.controllers import (
        replication_recovery_points,
        snapshot_controller,
    )
    targets = generation_snapshots(group, seq)
    if not targets:
        return None, f"generation {seq} of group {group.uuid[:8]} not found"
    newest_seq, _, _ = replication_recovery_points.newest_group_generation(group.get_id(), db=db)
    if newest_seq and seq == newest_seq:
        # The group's newest replicated generation is its restore point on both
        # sides: what a promote on the peer, or a relocate back after the demoted
        # sources were deleted, clones the group from (2026-10-04).
        return None, (f"generation {seq} is the newest replicated generation of group "
                      f"{group.uuid[:8]} -- its recovery point; it can be deleted once a "
                      f"newer generation has replicated")
    deleted: list = []
    for s in targets:
        if not snapshot_controller.delete(s.get_id()):
            return None, (f"failed to delete member snapshot {s.get_id()} of "
                          f"generation {seq}; {len(deleted)} already removed")
        deleted.append(s.get_id())
    logger.info("Consistency group %s: deleted generation %d (%d snapshots)",
                group.uuid[:8], seq, len(deleted))
    return deleted, None


def clone_generation(group, seq, into_name=None):
    """Headless group clone (design §7.3): clone every member snapshot of a
    generation into a new volume, optionally forming a new group from the
    clones. A group-forming clone must place every clone on one node/LVS
    (design §7.2), so an off-store clone fails loudly through
    :func:`add_member_to_group`. Returns (new_lvol_ids, None) or (None, error).
    """
    from simplyblock_core.controllers import snapshot_controller
    targets = generation_snapshots(group, seq)
    if not targets:
        return None, f"generation {seq} of group {group.uuid[:8]} not found"
    new_group = ensure_group(group.cluster_id, into_name) if into_name else None
    created: list = []
    for s in targets:
        src_lvol_id = s.lvol.get_id() if s.lvol else ""
        clone_name = (f"{into_name}_{src_lvol_id[:8]}" if into_name
                      else f"clone_{group.group_name or group.uuid[:8]}_{seq}_{src_lvol_id[:8]}")
        new_id, err = snapshot_controller.clone(s.get_id(), clone_name)
        if not new_id:
            return None, f"failed to clone member snapshot {s.get_id()}: {err}"
        created.append(new_id)
        if new_group is not None:
            add_member_to_group(new_group, db.get_lvol_by_id(new_id))
    logger.info("Consistency group %s: cloned generation %d into %d volume(s)%s",
                group.uuid[:8], seq, len(created),
                f" (new group {into_name})" if into_name else "")
    return created, None
