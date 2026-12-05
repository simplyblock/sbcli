"""Shapes of the peer API, shared by the serving and the calling control plane.

These are the wire contract rather than views of a core model, so they live here
and both ``simplyblock_web.api.v2.peer`` and ``simplyblock_core.peer.client`` use
them, instead of a DTO in ``_dtos.py`` that the client side could not import.
"""
from typing import Annotated, Literal
from uuid import UUID

from pydantic import BaseModel, Field, SecretStr, field_serializer

#: Bumped on an incompatible change to any peer endpoint. A caller refuses a
#: peer whose version it does not speak instead of guessing.
PEER_API_VERSION = 1

#: Peer endpoints this control plane serves, named so a caller can check for a
#: step before relying on it during a rolling upgrade of the two sites.
CAPABILITIES: frozenset[str] = frozenset({
    "info", "discard_landing", "describe", "prepare_landing", "ensure_hub", "chain", "finish",
    "delete_snapshot", "place",
    # finish records the source volume and group with each copy (step 3): what
    # a fail-over on this side, with the source cut off, clones the copy as.
    "copy_metadata",
})

#: Name prefix of a replication landing volume (``REP_<snapshot name>``). It is
#: the only mark a landing volume carries in the database, and the peer API acts
#: only on volumes that carry it.
LANDING_PREFIX = "REP_"


class PeerInfo(BaseModel):
    """What a peer control plane reports about one of its clusters."""

    cluster_id: UUID
    api_version: Annotated[int, Field(ge=1)]
    capabilities: list[str]


class ChainCheck(BaseModel):
    """Is the copy *successor_id* chained onto the copy *predecessor_id*?"""

    successor_id: str
    predecessor_id: str


class DescribeRequest(BaseModel):
    """Reads about the target side that the source needs mid-transfer and for retention.

    Every part is optional, so a caller asks only for what it needs: the transfer
    status check sends just ``landing_lvol_id`` and stays cheap.
    """

    #: Report which members of this landing volume's lvstore claim leadership.
    landing_lvol_id: str | None = None
    #: Replicated copies to report on.
    snapshot_ids: list[str] = Field(default_factory=list)
    #: Chain links to verify, by the database link or else by SPDK.
    chain_checks: list[ChainCheck] = Field(default_factory=list)


class SnapshotState(BaseModel):
    """One replicated copy as the target sees it."""

    snapshot_id: str
    exists: bool
    #: A live volume is cloned from the copy (e.g. a failed-over volume), so it
    #: must not be deleted.
    has_dependent_clone: bool = False
    #: Retention is deleting the copy: it is no recovery point any more.
    in_deletion: bool = False
    #: What a caller needs to address and clone the copy (the source's
    #: latest-snapshot read, for a test fail-over); empty when it does not exist.
    pool_id: str = ""
    lvol_id: str = ""
    size: int = 0
    used_size: int = 0
    created_at: int = 0
    group_id: str = ""
    group_seq: int = 0


class ChainState(ChainCheck):
    chained: bool


class DescribeResponse(BaseModel):
    #: Ids of the online members reporting leadership of the landing volume's
    #: lvstore; None when the landing volume is gone or none was asked for.
    landing_leaders: list[str] | None = None
    snapshots: list[SnapshotState] = Field(default_factory=list)
    chains: list[ChainState] = Field(default_factory=list)


class LandingRequest(BaseModel):
    """Make a replicated snapshot's landing volume ready on the target.

    Retry key: (``source_cluster_id``, ``snapshot_id``), with the landing
    volume named after the snapshot (``REP_<name>``). A repeated request adopts
    the volume the first one made instead of making a second.
    """

    source_cluster_id: str
    #: The source snapshot. Never itself a counterpart, which matters while both
    #: clusters share one database.
    snapshot_id: str
    landing_name: Annotated[str, Field(pattern=r"^REP_.+")]
    size: Annotated[int, Field(ge=0)]
    ha_type: str
    max_namespace_per_subsys: Annotated[int, Field(ge=0)] = 0
    #: The data identity copies share; empty skips the counterpart search.
    data_uuid: str = ""
    #: The member to create the volume on; empty lets the target pick one.
    node_hint: str = ""
    #: Pools to try in order. The target takes the first one of its own, else
    #: its first active pool.
    pool_hints: list[str] = Field(default_factory=list)
    #: A copy whose pool the landing volume should share (fail-back direction).
    counterpart_hint: str = ""
    #: Only create: report a volume already wearing the name as ``exists`` and
    #: leave it alone (pre-staging a cutover's next round).
    create_only: bool = False
    #: The source volume the snapshot is of. The target refuses a landing for a
    #: volume it failed over (it holds the failover record); empty skips that
    #: check, as from a source that predates the field.
    source_lvol_id: str = ""
    #: Why the source cannot call an in_creation landing volume abandoned -- a
    #: live task of the same snapshot may be creating it ("task <id> of the
    #: same snapshot is live"), or its task table could not be read. Empty
    #: when no other task of the snapshot is live. The target then also
    #: checks its own creates in flight and the volume's age (bed bf32).
    source_busy: str = ""


class LandingResponse(BaseModel):
    #: ready: ``lvol_id`` can receive (``adopted`` when it already existed).
    #: counterpart: the target already holds this data (``counterpart_snapshot_id``);
    #: nothing to transfer. retry: a leftover is being cleared (``reason``).
    #: exists: ``create_only`` found the name taken.
    state: Literal["ready", "counterpart", "retry", "exists"]
    lvol_id: str = ""
    adopted: bool = False
    counterpart_snapshot_id: str = ""
    lvs_name: str = ""
    #: Where the landing volume is (ready, exists): what later steps and their
    #: logs name it by, without reading the destination's records.
    top_bdev: str = ""
    node_id: str = ""
    pool_id: str = ""
    reason: str = ""
    #: With ``retry``: a landing volume under the name may still be under
    #: creation; the source waits without spending a retry.
    waiting: bool = False


class HubPath(BaseModel):
    """One address the source can attach the receiving hub over."""

    ip: str
    trtype: Literal["TCP", "RDMA"]


class HubAddress(BaseModel):
    """What the source needs to attach the target's receiving hub over NVMe-oF."""

    bdev_name: str
    remote_bdev_name: str
    nqn: str
    port: Annotated[int, Field(ge=0)]
    paths: list[HubPath] = Field(default_factory=list)


class EnsureHubRequest(BaseModel):
    """Get the target ready to receive a transfer into ``landing_lvol_id``."""

    landing_lvol_id: str
    #: The source has waited REPL_TARGET_LEADERLESS_RECOVER_SEC for a settled
    #: leader: when the lvstore is still leaderless, run the target's guarded
    #: leadership recovery (storage_node_ops.restore_healthy_lvs_leadership).
    #: The recovery itself decides whether a grant is safe; the source never
    #: grants or forces anything.
    recover_leadership: bool = False
    #: Why the source asks, for the target's log (the task and how long it waited).
    recover_reason: str = ""


class EnsureHubResponse(BaseModel):
    #: ready: transfer into ``map_id`` through ``hub``, sent to ``leader_node_id``.
    #: unsettled: leadership of the landing volume's lvstore is moving, or a
    #: tertiary leads, which cannot receive; wait. not_leader: the leader lost
    #: leadership just now; wait. converted: the landing volume is already a
    #: snapshot on ``converted_on``; discard it and start over. failed: the
    #: target could not get ready (``reason``; retry with ``backoff``).
    state: Literal["ready", "unsettled", "not_leader", "converted", "failed"]
    reason: str = ""
    backoff: bool = True
    leader_node_id: str = ""
    map_id: int | None = None
    hub: HubAddress | None = None
    #: Every other member of the leader's lvstore (secondary, tertiary) can be
    #: reached, or there is none: a delta can land on every member.
    pair_online: bool = False
    converted_on: list[str] = Field(default_factory=list)
    #: The destination cluster copies a partly covered cluster from the base
    #: by metadata on its first write (page copy): a delta may land merge-free.
    page_copy: bool = False
    #: With ``unsettled``: "<id8> <status>" of every member of the lvstore, in
    #: role order, for the source's message and REPLICATION_STALLED event.
    members: str = ""
    #: With ``ready``: the lvstore has no leader and its primary is down, so the
    #: receiver (``leader_node_id``) is the online SECONDARY, which leads only
    #: once the transfer's own IO promotes it (IO-driven, as for client IO).
    #: Send in full: pre-chaining needs a leader. ``reason`` says why.
    io_promotion: bool = False


class ChainRequest(BaseModel):
    """Chain the landing volume onto the copy of the snapshot before it, on the
    leader and its secondary, so the transfer can ship only the delta.

    Retry key: ``chained_on`` is what the source recorded from earlier answers;
    a member in it is not chained again (add_clone is not idempotent in SPDK).
    """

    landing_lvol_id: str
    leader_node_id: str
    #: The predecessor's copy on this cluster.
    predecessor_id: str
    chained_on: list[str] = Field(default_factory=list)


class ChainResponse(BaseModel):
    #: chained: on every online member of the pair. declined: not (fully)
    #: chained, a full transfer is needed (``reason``). unresolvable: the
    #: predecessor's copy cannot be used here.
    state: Literal["chained", "declined", "unresolvable"]
    #: Every member the landing volume is chained on now, including earlier ones.
    chained_on: list[str] = Field(default_factory=list)
    reason: str = ""


class SourceHostAccess(BaseModel):
    """A host allowed on the source volume's subsystem, with its keys."""

    nqn: str
    dhchap_key: SecretStr | None = None
    dhchap_ctrlr_key: SecretStr | None = None
    psk: SecretStr | None = None

    @field_serializer("dhchap_key", "dhchap_ctrlr_key", "psk", when_used="json")
    def _unwrap(self, value: SecretStr | None) -> str | None:
        # Unwrapped only for the wire; the Python dump keeps the mask.
        return value.get_secret_value() if value is not None else None

    def to_entry(self) -> dict:
        """The plain ``LVol.allowed_hosts`` entry, keys in clear."""
        entry = {"nqn": self.nqn}
        for key in ("dhchap_key", "dhchap_ctrlr_key", "psk"):
            value = getattr(self, key)
            if value is not None:
                entry[key] = value.get_secret_value()
        return entry


class SourceVolume(BaseModel):
    """The source volume as it was when the snapshot was taken: the template a
    fail-over on the copy's side clones the copy as, keeping its name, NQN,
    namespace and size. The host keys travel in ``allowed_hosts`` as secrets,
    never inside ``record``."""

    #: ``LVol.to_dict()`` of the snapshot's embedded volume, without ``allowed_hosts``.
    record: dict
    allowed_hosts: list[SourceHostAccess] = Field(default_factory=list)


class SourceGroup(BaseModel):
    """The consistency group a group snapshot belongs to, on the source."""

    group_name: str
    policy_id: str = ""
    #: The source volume ids in this generation: a fail-over on the copy's side
    #: takes a generation as complete only when it holds a copy of each.
    members: list[str]


class SourceOrigin(BaseModel):
    """The volume the source volume's lineage started from, when the source is
    itself a clone that came over by a fail-over or a relocate: the volume a
    PersistentVolume's handle still names. Its relationship to the source is in
    the source's control plane only, so a fail-back home records it again on
    the copy's side, or the home cluster cannot resolve that handle."""

    lvol_id: str
    #: The cluster the origin volume was on: the cluster of the handle.
    cluster_id: str
    pool_id: str = ""
    node_id: str = ""
    lvol_name: str = ""
    group_id: str = ""


class SourceSnapshot(BaseModel):
    """What the copy's record carries over from the source snapshot."""

    snapshot_id: str
    snap_name: str
    size: Annotated[int, Field(ge=0)]
    used_size: Annotated[int, Field(ge=0)] = 0
    data_uuid: str = ""
    group_id: str = ""
    group_seq: Annotated[int, Field(ge=0)] = 0
    #: Empty only from a caller that predates step 3; the copy is then not one
    #: a fail-over with the source cut off can use.
    volume: SourceVolume | None = None
    #: Set on a group snapshot (``group_seq`` > 0).
    group: SourceGroup | None = None
    #: Set when the source volume is a clone whose lineage started on another
    #: volume; None from a caller that predates it.
    origin: SourceOrigin | None = None


class FinishRequest(BaseModel):
    """Make the landing volume the copy of the source snapshot, after its transfer.

    Retry key: the copy's record id is derived from (``source_cluster_id``,
    ``snapshot.snapshot_id``, ``landing_lvol_id``); ``chained_on``,
    ``converted_on`` and ``merged`` are what earlier answers reported.
    """

    source_cluster_id: str
    landing_lvol_id: str
    snapshot: SourceSnapshot
    #: The member the transfer was sent to.
    sent_to: str = ""
    #: The predecessor's copy here, to chain onto; empty: this copy starts the chain.
    predecessor_id: str = ""
    #: The base blob of a delta transfer; non-zero means the volume must be
    #: merged with its base before the convert.
    partial_base: Annotated[int, Field(ge=0)] = 0
    chained_on: list[str] = Field(default_factory=list)
    converted_on: list[str] = Field(default_factory=list)
    merged: bool = False
    #: The delta landed merge-free (SPDK ``cow_landing``: partly covered
    #: clusters were copied from the base on their first write); there is
    #: nothing to merge, and no merge record a target restart could lose.
    cow_landing: bool = False
    #: Which field of the copy names the source snapshot: ``source`` for a
    #: forward copy, ``target`` for a fail-back, ``none`` for an instance copy
    #: (no links, no chain back-link).
    link: Literal["source", "target", "none"]


class FinishResponse(BaseModel):
    #: done: ``copy_id`` is the copy (``record`` its record). pending: wait (a
    #: merge running, or no settled leader: ``waiting_for_leader``). retry:
    #: failed this time (``reason``). restart: the landing volume lost its
    #: delta record; transfer again. gone: the landing volume is gone and no
    #: copy was recorded; start over.
    state: Literal["done", "pending", "retry", "restart", "gone"]
    reason: str = ""
    leader_node_id: str = ""
    waiting_for_leader: bool = False
    chained_on: list[str] = Field(default_factory=list)
    converted_on: list[str] = Field(default_factory=list)
    merged: bool = False
    #: With ``retry``: the merge job with the base failed (``merge_rc``); the
    #: source backs off before the next finish instead of relaunching it at once.
    merge_failed: bool = False
    merge_rc: int | None = None
    copy_id: str = ""
    record: dict = Field(default_factory=dict)


class DeleteSnapshotResponse(BaseModel):
    #: False when the copy stays: a live volume is cloned from it, or the delete
    #: itself was refused (``reason``); retention tries again on a later pass.
    deleted: bool
    reason: str = ""

#: The calls replication to a peer uses; a peer must serve every one before a
#: policy may replicate to it.
REPLICATION_CAPABILITIES: frozenset[str] = CAPABILITIES - {"info"}


class PlaceRequest(BaseModel):
    """Pick the member a volume's copies land on, when replication starts.

    The source applies its co-location rules from its own records and names
    the node a subsystem sibling or a consistency-group member already
    replicates to (``preferred_node``); the target keeps it when it is online,
    else takes the member holding the volume's chain, else the least loaded.
    """

    size: Annotated[int, Field(ge=0)]
    preferred_node: str = ""
    #: data_uuids of the volume's snapshot chain (copies share it).
    data_uuids: list[str] = Field(default_factory=list)
    #: A copy whose node must not be picked: the origin of the snapshot the
    #: volume was cloned from.
    exclude_copy_id: str = ""


class PlaceResponse(BaseModel):
    node_id: str
    #: Which rule chose it.
    rule: Literal["preferred", "chain", "capacity"]
