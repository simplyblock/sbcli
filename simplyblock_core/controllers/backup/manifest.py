"""The self-describing part of a backup: a JSON manifest stored alongside its data.

The data plane writes only opaque objects keyed ``{s3_id}/{mid}/{extent}``, and
nothing in them records which volume they came from, how they are encoded, or
which other backups they depend on. All of that used to live exclusively in the
originating cluster's FoundationDB, which is precisely what a disaster recovery
no longer has.

A manifest closes that gap. It is written to the same bucket as the data it
describes, under a ``manifests/`` prefix -- a leading non-numeric segment, so it
cannot collide with the data plane's decimal keyspace. Given a bucket and
credentials for it, every backup in it can be enumerated, understood and
restored with no other input.

How to reach the bucket is deliberately absent -- not just the credentials, but
the bucket name, region and endpoint too. A reader holds all of that already, or
it could not have fetched the manifest, and a stored copy can only disagree with
where the manifest was actually found: replicate a bucket and every manifest in
the copy still names the original. So a manifest describes the objects, and the
reader supplies the connection.

What survives is what reading the bucket cannot tell you: the key layout and
whether the bodies are compressed, both on ``dataplane``.

An *export* is the one document that does record a location, because it is not
stored in the bucket it describes: ``BackupExport`` carries manifests grouped by
where they were read from, so a file handed to another cluster says where its
backups live and the reader names nothing. The self-reference above does not
arise -- the file is not a copy of the thing it points at.

Each manifest describes exactly one backup and names only its immediate
predecessor. Chains are walked at read time, by ``chain.BackupChain``, not
stored: a stored chain would have to be rewritten in every descendant's manifest
each time a merge folded a backup away, so a single merge would cost a write per
descendant and could half-fail, leaving the bucket advertising keys the data
plane had already unmapped.

This document overlaps the ``Backup`` record in FoundationDB by design, and
substantially -- see the note on ``controller.build_manifest``
for where the two genuinely differ and where they should be collapsed.
"""
import json
import logging
from collections.abc import Iterable
from enum import StrEnum
from typing import Annotated, Literal, Union
from uuid import UUID

import boto3
from botocore.config import Config as BotoConfig
from botocore.exceptions import BotoCoreError, ClientError
from pydantic import (
    AwareDatetime,
    BaseModel,
    ConfigDict,
    Field,
    HttpUrl,
    SecretStr,
    TypeAdapter,
)

from simplyblock_core.exceptions import PreconditionError
from simplyblock_core.kms import KMS
from simplyblock_core.models.backup_config import BackupConfig, BackupLocation
from simplyblock_core.utils.secrets import unwrap_secret

logger = logging.getLogger()

MANIFEST_PREFIX = "manifests/"

#: Bumped when the manifest's meaning changes in a way an older reader would
#: misinterpret. A reader must refuse a version it does not know rather than
#: guess -- restoring from a misread manifest corrupts the volume silently.
MANIFEST_SCHEMA_VERSION = 1


def manifest_key(backup_id: UUID) -> str:
    return f"{MANIFEST_PREFIX}{backup_id}.json"


class ManifestSource(BaseModel):
    """Where this backup came from. Provenance for an operator reading a bucket.

    Nothing may resolve configuration or keys through these -- that dependency
    on the originating cluster is the whole problem being removed.
    """
    model_config = ConfigDict(extra="forbid")

    cluster_id: UUID
    node_id: UUID

    #: Absent when the cluster's own record of its name was no longer readable
    #: at the time the manifest was written.
    cluster_name: str | None = None


class ManifestVolume(BaseModel):
    """The shape of the volume this backup was taken from.

    Split in two by what is knowable. The identity and size come off the backup
    record and are always present. The settings below them come off the live
    volume, so they are absent together once that volume is deleted -- and
    absent is not the same answer as ``0``, which for a QoS cap means
    "unlimited" and for a priority class is a real class.

    Nothing reads the settings yet; restore still creates its volume with
    hardcoded defaults. They are recorded anyway because a manifest is read
    years after it is written, and a backup taken today cannot be given a shape
    retroactively once its volume is gone.

    The volume's allow-list is deliberately not among them. Who may attach is a
    property of the pool a volume lives in, not of the bytes a backup holds, and
    a restore lands in whichever pool it is given -- possibly in another cluster,
    where the source volume's NQNs mean nothing. So a restored volume takes the
    target pool's host configuration, and a stale allow-list from the source
    never overrides it.
    """
    model_config = ConfigDict(extra="forbid")

    lvol_id: UUID
    lvol_name: str
    snapshot_id: UUID
    snapshot_name: str
    size: int

    pool_name: str | None = None

    #: "default" is not among these: it is the request-time way of saying "the
    #: cluster's", which the volume no longer has once it exists. A volume whose
    #: record does not say is recorded as absent rather than as a guess.
    ha_type: Literal["single", "ha"] | None = None

    fabric: Literal["tcp", "rdma", "tcp,rdma"] | None = None
    #: The namespace cap of the subsystem the volume was created with: 1 is a
    #: subsystem of its own, more is a namespaced volume sharing one. Unlike the
    #: settings below it comes off the backup record, so it survives the volume
    #: and a restore -- including an imported one -- recreates the same sharing.
    #: Absent for a backup recorded before the field existed.
    max_namespace_per_subsys: int | None = None
    lvol_priority_class: int | None = None
    max_size: int | None = None
    rw_ios_per_sec: int | None = None
    rw_mbytes_per_sec: int | None = None
    r_mbytes_per_sec: int | None = None
    w_mbytes_per_sec: int | None = None


class _KeyDescriptor(BaseModel):
    """Where this backup's data encryption key lives. Never the key itself.

    Restoring an encrypted backup means reaching the KMS described here. The
    working assumption is that a KMS is recoverable independently of the cluster
    that used it -- a Vault deployment outlives one cluster, and the FoundationDB
    behind LocalKMS is itself backed up -- so recording the dependency is enough,
    and no key material has to travel with the ciphertext.

    One subclass per backend, discriminated on ``type``, because which fields
    mean anything depends entirely on which backend holds the key: a Vault
    descriptor needs the transit key that unwraps its DEK, and the local one has
    no such key to name. A reader years later gets the fields its backend
    defines and no others, rather than a flat record whose optional halves it has
    to know how to interpret.

    A future scheme -- keys wrapped under an operator-held secret, say -- is a
    third subclass and a third ``read_keys``, and touches nothing else.
    """
    model_config = ConfigDict(extra="forbid")

    #: Where the keys themselves are: the FoundationDB key under the local
    #: backend, the KV path under Vault. Every backend addresses its keys
    #: somehow, so this is the one field they share.
    dek_path: str

    def read_keys(self, kms: KMS) -> tuple[SecretStr, SecretStr]:
        """Read this backup's data encryption keys out of an open KMS.

        Here rather than at the call site because how a backend is addressed is
        exactly what distinguishes these types.

        Raises:
            KMSException: The KMS could not be reached, or holds no such key.
        """
        raise NotImplementedError


class FDBKeyDescriptor(_KeyDescriptor):
    """Keys held in the cluster's own FoundationDB, by ``LocalKMS``."""

    type: Literal["fdb"] = "fdb"

    def read_keys(self, kms: KMS) -> tuple[SecretStr, SecretStr]:
        # LocalKMS has no key-encryption key at all: it stores DEKs as they are,
        # its KEK operations are no-ops, and it ignores the name it is passed.
        return kms.get_data_encryption_keys(self.dek_path, "")


class HCPKeyDescriptor(_KeyDescriptor):
    """Keys held in HashiCorp Vault, wrapped under a named transit key."""

    type: Literal["hcp"] = "hcp"

    #: The transit key the DEKs are wrapped under. Required, because unwrapping
    #: them is not possible without naming it.
    kek_name: str

    #: Absent where the originating cluster's Vault settings did not record
    #: them; a reader then falls back on its own configuration.
    vault_base_url: HttpUrl | None = None
    transit_mount: str | None = None
    kv_mount: str | None = None

    def read_keys(self, kms: KMS) -> tuple[SecretStr, SecretStr]:
        return kms.get_data_encryption_keys(self.dek_path, self.kek_name)


class KMIPKeyDescriptor(_KeyDescriptor):
    """Keys held in a KMIP-speaking appliance, wrapped under a named key."""

    type: Literal["kmip"] = "kmip"

    #: The appliance key the DEKs are wrapped under. Required, same as
    #: HCPKeyDescriptor.kek_name -- unwrapping is not possible without it.
    kek_name: str

    #: Absent where the originating cluster's KMIP settings did not record it;
    #: a reader then falls back on its own configuration.
    server_url: str | None = None

    def read_keys(self, kms: KMS) -> tuple[SecretStr, SecretStr]:
        return kms.get_data_encryption_keys(self.dek_path, self.kek_name)


#: Tagged on ``type``, so a stored descriptor is read back as the backend that
#: wrote it rather than matched against each shape in turn.
KeyDescriptor = Annotated[
    Union[FDBKeyDescriptor, HCPKeyDescriptor, KMIPKeyDescriptor],
    Field(discriminator="type")]

_key_descriptor_adapter: TypeAdapter = TypeAdapter(KeyDescriptor)


def parse_key_descriptor(record: dict) -> KeyDescriptor:
    """Read a stored key descriptor, whichever backend wrote it.

    Raises:
        ValidationError: The record names no known backend, or is missing what
            that backend needs to find its keys.
    """
    return _key_descriptor_adapter.validate_python(record)


class ManifestDataPlane(BaseModel):
    """How the objects are encoded, so a later format change is detectable.

    Everything here has to be recorded because reading the bucket cannot
    recover it -- unlike the bucket's name, region and endpoint, which the
    reader necessarily supplied to get this far.
    """
    model_config = ConfigDict(extra="forbid")

    #: Object key template. ``mid=1`` is metadata (``/1/0`` is the data plane's
    #: own root record, ``/1/n`` the extent map); ``mid=0`` is a data cluster.
    key_format: str = "{s3_id}/{mid}/{extent}"

    #: Object body size for both data and metadata objects. Absent when the
    #: writing cluster's record was unreadable -- a reader then has to fall back
    #: on the data plane's own default, which is why it is not silently 0.
    cluster_size: int | None = None

    #: Whether the object bodies are ISA-L compressed. Not detectable by
    #: inspecting them, and reading them under the wrong answer yields garbage
    #: rather than an error, so it travels with the backup.
    with_compression: bool = False


class BackupManifestState(StrEnum):
    """Whether a backup manifest's objects can be relied on.

    A manifest is written (and stays) ``active`` for as long as its backup is
    restorable from its own objects. A delete marks it ``deleting`` before it
    touches any S3 object, and removes the manifest only once the data plane
    has confirmed those objects are gone -- the single-backup half of the same
    metadata-before-data ordering :class:`GroupManifestState` keeps for group
    backups. A reader that is not the one deleting it -- a disaster-recovery
    ``discover``/``import`` on another cluster -- must skip a manifest in this
    state rather than treat it as restorable, the same rule
    ``import_group_backup_from_bucket`` already applies to a non-``COMMITTED``
    group manifest. A manifest written before deletes marked it reads as
    ``active``, which is what it was.

    ``broken`` is the confirmed-gone state: the data plane (a merge) or the
    control plane (a direct delete) has removed this backup's objects, but the
    manifest/record cleanup that follows has not finished. Mirrors
    ``Backup.STATUS_BROKEN`` and :class:`GroupManifestState`'s own ``broken``.
    """
    ACTIVE = "active"
    DELETING = "deleting"
    BROKEN = "broken"


class BackupManifest(BaseModel):
    model_config = ConfigDict(extra="forbid")

    schema_version: int = MANIFEST_SCHEMA_VERSION
    backup_id: UUID
    s3_id: int
    created_at: int
    completed_at: int
    size: int

    #: The backup this one is a delta against, or absent when it is a full
    #: backup and therefore the root of its chain.
    #:
    #: The chain itself is deliberately NOT stored. It is derivable by following
    #: these links across the manifests in the bucket, and storing it would make
    #: every merge invalidate the manifest of every descendant of the merged-away
    #: backup -- so the write amplification of a merge would be the length of the
    #: chain, and a partial failure would leave the bucket advertising object keys
    #: the data plane had already unmapped.
    prev_backup_id: UUID | None = None

    #: Where this backup's key lives, or absent for a backup that is not
    #: encrypted at all. One optional document rather than a flag beside it: two
    #: fields for one fact can contradict each other, and a manifest is read
    #: exactly when nobody is left who could say which one was right.
    encryption: KeyDescriptor | None = None

    source: ManifestSource
    volume: ManifestVolume
    dataplane: ManifestDataPlane

    #: See BackupManifestState.
    state: BackupManifestState = BackupManifestState.ACTIVE


EXPORT_SCHEMA_VERSION = 1


class LocatedManifests(BaseModel):
    """Manifests that were read from one location, and that location."""
    model_config = ConfigDict(extra="forbid")

    location: BackupLocation
    manifests: list[BackupManifest]


class BackupExport(BaseModel):
    """Backups carried out of a cluster in a file, grouped by where they live.

    Grouped rather than one location for the whole document because a cluster
    can hold backups in several buckets at once -- its own, plus any it has
    imported -- and stamping all of them with a single bucket leaves the ones it
    does not describe unrestorable, which is discovered during the recovery they
    were meant to serve.

    A group's manifests are all in one bucket by construction: a chain cannot
    span buckets, so the only way to collect backups from several is to walk
    more than one chain.
    """
    model_config = ConfigDict(extra="forbid")

    schema_version: int = EXPORT_SCHEMA_VERSION
    groups: list[LocatedManifests]


class ManifestError(Exception):
    """A manifest could not be read, written, or understood."""


class ManifestConflictError(ManifestError):
    """A conditional manifest write lost a race: the object changed after it
    was read. The caller's copy is stale -- re-read and retry rather than
    overwrite blind."""


def s3_client(config: BackupConfig):
    """A boto3 client for a backup location.

    Credentials are passed only when configured; omitting them lets boto3 fall
    back to its default provider chain (instance IAM role, environment,
    profile), which is what an absent ``credentials`` means.

    """
    return boto3.client("s3",
        region_name=config.region,
        endpoint_url=config.endpoint_url,
        verify=config.verify_tls,
        config=BotoConfig(s3={"addressing_style": "path" if config.use_path_style else "auto"}),
        aws_access_key_id=(
            unwrap_secret(config.credentials.access_key_id)
            if config.credentials is not None else None),
        aws_secret_access_key=(
            unwrap_secret(config.credentials.secret_access_key)
            if config.credentials is not None else None),
    )


def write(config: BackupConfig, manifest: BackupManifest, *, if_match: str | None = None) -> None:
    """Store a manifest next to the data it describes.

    *if_match*, an ETag from a prior read, makes the write conditional on the
    object not having changed since. Pass it whenever *manifest* is a
    modified copy of one just read -- the mark_* functions below -- so a
    second writer racing the same read loses loudly instead of one of the
    two updates silently vanishing. Omit it for a first write, where there is
    nothing to have changed since.

    Raises:
        ManifestConflictError: *if_match* was given and the object has since
            changed. The caller's copy is stale; re-read and retry.
        ManifestError: The manifest could not be stored. Callers must treat this
            as a failed backup: data in the bucket with no manifest is data
            nobody can identify later.
    """
    kwargs = {"IfMatch": if_match} if if_match is not None else {}
    try:
        s3_client(config).put_object(
            Bucket=config.bucket_name,
            Key=manifest_key(manifest.backup_id),
            Body=manifest.model_dump_json().encode(),
            ContentType="application/json",
            **kwargs,
        )
    except ClientError as e:
        if e.response.get("Error", {}).get("Code") == "PreconditionFailed":
            raise ManifestConflictError(
                f"Manifest for backup {manifest.backup_id} changed since it "
                "was read") from e
        raise ManifestError(
            f"Failed to write manifest for backup {manifest.backup_id}") from e
    except BotoCoreError as e:
        raise ManifestError(
            f"Failed to write manifest for backup {manifest.backup_id}") from e

    logger.info("Wrote manifest for backup %s to %s",
                manifest.backup_id, config.bucket_name)


def read(config: BackupConfig, backup_id: UUID) -> BackupManifest:
    """Load one manifest by backup id.

    Raises:
        ManifestError: It is absent, unreadable, or a schema version this build
            does not understand.
    """
    try:
        body = s3_client(config).get_object(
            Bucket=config.bucket_name, Key=manifest_key(backup_id))["Body"].read()
    except (BotoCoreError, ClientError) as e:
        raise ManifestError(
            f"Failed to read manifest for backup {backup_id} "
            f"from {config.bucket_name}") from e

    return _parse(body, manifest_key(backup_id))


def list_all(config: BackupConfig) -> list[BackupManifest]:
    """Every manifest in the bucket, newest first.

    This is the disaster-recovery entry point: with a bucket and credentials it
    answers "what is in here" without reference to any cluster.

    Raises:
        ManifestError: The bucket could not be listed, or one of its manifests
            could not be parsed. Deliberately not best-effort -- silently
            omitting an unreadable backup from a recovery listing is how an
            operator concludes their data is gone.
    """
    client = s3_client(config)
    manifests = []

    try:
        pages = client.get_paginator("list_objects_v2").paginate(
            Bucket=config.bucket_name, Prefix=MANIFEST_PREFIX)
        for page in pages:
            for entry in page.get("Contents", []):
                key = entry["Key"]
                if not key.endswith(".json"):
                    continue
                body = client.get_object(Bucket=config.bucket_name, Key=key)["Body"].read()
                manifests.append(_parse(body, key))
    except (BotoCoreError, ClientError) as e:
        raise ManifestError(f"Failed to list manifests in {config.bucket_name}") from e

    manifests.sort(key=lambda m: (m.created_at, m.backup_id), reverse=True)
    return manifests


def delete(config: BackupConfig, backup_id: UUID) -> None:
    """Remove a manifest.

    Only for a backup whose data is genuinely gone -- a merge folding it into
    its successor, or a delete that has confirmed the data plane removed its
    objects. Deleting the manifest of a backup whose objects still exist turns
    them into weight nobody can identify or reclaim.
    """
    try:
        s3_client(config).delete_object(
            Bucket=config.bucket_name, Key=manifest_key(backup_id))
    except (BotoCoreError, ClientError) as e:
        raise ManifestError(f"Failed to delete manifest for backup {backup_id}") from e


def delete_data_objects(config: BackupConfig, s3_id: int) -> None:
    """Remove every object a backup's ``s3_id`` owns under ``key_format``
    (``{s3_id}/{mid}/{extent}``) -- its data clusters and its metadata object.

    Only for a backup whose deletion needs no data-plane involvement: a tip
    delete or a whole-chain delete, where nothing else names these objects.
    A backup something still chains against is folded into its successor by
    the data plane instead (``bdev_lvol_s3_merge``), which removes the old
    backup's objects itself as part of the merge -- this function is never
    called for that case.

    Idempotent: an ``s3_id`` prefix with nothing left under it lists empty and
    this is a no-op, so retrying after a partial failure costs one empty list
    call and nothing else.

    One ``delete_object`` per key rather than batching through
    ``delete_objects``: that call's multi-object delete requires a legacy
    Content-MD5 header botocore (1.36+) no longer computes by default, in
    favour of the newer flexible checksums -- confirmed live against MinIO
    (RELEASE.2024-01-16), which does not understand those and answers
    ``MissingContentMD5``, including with ``request_checksum_calculation``
    set back to ``"when_required"``. Single-object delete carries no such
    requirement and needs no workaround.

    Raises:
        ManifestError: the bucket could not be listed, or an object under this
            prefix could not be removed.
    """
    client = s3_client(config)
    prefix = f"{s3_id}/"
    try:
        pages = client.get_paginator("list_objects_v2").paginate(
            Bucket=config.bucket_name, Prefix=prefix)
        for page in pages:
            for entry in page.get("Contents", []):
                client.delete_object(Bucket=config.bucket_name, Key=entry["Key"])
    except (BotoCoreError, ClientError) as e:
        raise ManifestError(
            f"Failed to delete data objects under {prefix} in {config.bucket_name}") from e


def read_if_present(config: BackupConfig, backup_id: UUID) -> BackupManifest | None:
    """:func:`read`, but ``None`` for a manifest the bucket does not hold."""
    found = read_if_present_with_etag(config, backup_id)
    return found[0] if found is not None else None


def read_if_present_with_etag(
        config: BackupConfig, backup_id: UUID) -> tuple[BackupManifest, str] | None:
    """:func:`read_if_present`, but also the object's current ETag, for a
    caller that means to write a modified copy back with :func:`write`'s
    *if_match* -- see the mark_* functions below."""
    try:
        response = s3_client(config).get_object(
            Bucket=config.bucket_name, Key=manifest_key(backup_id))
        body = response["Body"].read()
        etag = response["ETag"]
    except ClientError as e:
        if e.response.get("Error", {}).get("Code") in ("NoSuchKey", "404"):
            return None
        raise ManifestError(
            f"Failed to read manifest for backup {backup_id} "
            f"from {config.bucket_name}") from e
    except BotoCoreError as e:
        raise ManifestError(
            f"Failed to read manifest for backup {backup_id} "
            f"from {config.bucket_name}") from e
    return _parse(body, manifest_key(backup_id)), etag


def mark_deleting(config: BackupConfig, backup_id: UUID) -> None:
    """Mark a backup's manifest DELETING, before any of its S3 objects are
    touched -- the single-backup half of the metadata-before-data ordering
    :func:`delete_group_backup <group_backup.delete_group_backup>` keeps for
    group backups.

    A no-op if the manifest already says so (a delete resuming after a
    restart or retry), or if it is already gone (a delete that got as far as
    removing the manifest before being abandoned -- :func:`delete`, not this,
    is the next step on retry, not this one again).

    Raises:
        ManifestConflictError: something else wrote this manifest between the
            read and the write here; retryable, same as the other errors below.
        ManifestError: the manifest could not be read or rewritten.
    """
    found = read_if_present_with_etag(config, backup_id)
    if found is None:
        return
    manifest, etag = found
    if manifest.state != BackupManifestState.DELETING:
        write(config, manifest.model_copy(update={"state": BackupManifestState.DELETING}),
              if_match=etag)


def mark_active(config: BackupConfig, backup_id: UUID) -> None:
    """Revert a backup's manifest to ACTIVE: a delete that did not finish.

    A no-op if the manifest is not DELETING -- already active (nothing to
    revert), already gone (the delete got as far as removing it before being
    abandoned -- there is nothing left to revert, and the FDB record it was
    abandoned alongside is reverted separately), or BROKEN (its S3 data is
    confirmed gone; reverting that to ACTIVE would claim data that is not
    there any more is still restorable -- F9 of
    docs/reviews/backup-deletion-review-round3.md).

    Raises:
        ManifestConflictError: something else wrote this manifest between the
            read and the write here; retryable, same as the other errors below.
        ManifestError: the manifest could not be read or rewritten.
    """
    found = read_if_present_with_etag(config, backup_id)
    if found is None:
        return
    manifest, etag = found
    if manifest.state == BackupManifestState.DELETING:
        write(config, manifest.model_copy(update={"state": BackupManifestState.ACTIVE}),
              if_match=etag)


def mark_broken(config: BackupConfig, backup_id: UUID) -> None:
    """Mark a backup's manifest BROKEN: its S3 data is confirmed gone, but the
    manifest/record cleanup that follows has not finished. See
    ``Backup.STATUS_BROKEN``.

    A no-op if the manifest already says so (a cleanup resuming after a
    restart or retry), or if it is already gone (cleanup got as far as
    removing the manifest before being abandoned).

    Raises:
        ManifestConflictError: something else wrote this manifest between the
            read and the write here; retryable, same as the other errors below.
        ManifestError: the manifest could not be read or rewritten.
    """
    found = read_if_present_with_etag(config, backup_id)
    if found is None:
        return
    manifest, etag = found
    if manifest.state != BackupManifestState.BROKEN:
        write(config, manifest.model_copy(update={"state": BackupManifestState.BROKEN}),
              if_match=etag)


def _parse(body: bytes, key: str) -> BackupManifest:
    try:
        data = json.loads(body)
    except ValueError as e:
        raise ManifestError(f"Manifest {key} is not valid JSON") from e

    version = data.get("schema_version")
    if version != MANIFEST_SCHEMA_VERSION:
        # Refuse rather than guess: a manifest written by a newer control plane
        # may mean something different by the same field names, and restoring
        # from a misread manifest corrupts the volume without an error.
        raise ManifestError(
            f"Manifest {key} has schema version {version}, "
            f"this build understands {MANIFEST_SCHEMA_VERSION}")

    try:
        return BackupManifest.model_validate(data)
    except ValueError as e:
        raise ManifestError(f"Manifest {key} is malformed: {e}") from e


def parse_export(body: bytes, source: str) -> BackupExport:
    """Read an export document, naming *source* in anything it rejects.

    Raises:
        ManifestError: It is not valid JSON, states a schema version this build
            does not understand, or is not shaped like an export.
    """
    try:
        data = json.loads(body)
    except ValueError as e:
        raise ManifestError(f"{source} is not valid JSON") from e

    version = data.get("schema_version") if isinstance(data, dict) else None
    if version != EXPORT_SCHEMA_VERSION:
        # Refused rather than guessed at, for the reason `_parse` refuses a
        # manifest: the field names may not mean the same thing.
        raise ManifestError(
            f"{source} has export schema version {version}, "
            f"this build understands {EXPORT_SCHEMA_VERSION}")

    try:
        return BackupExport.model_validate(data)
    except ValueError as e:
        raise ManifestError(f"{source} is malformed: {e}") from e


# ---------------------------------------------------------------------------
# Group backup manifest
#
# The self-describing part of a CONSISTENCY-GROUP backup: one JSON document per
# group backup, under a "groups/" prefix, naming the N member backups of one
# generation as a unit. It is written LAST, after every member manifest exists,
# so its presence is the group backup's all-or-nothing commit barrier. A reader
# resolves a group backup from this document, then reads each member's
# manifests/<backup_id>.json to assemble that member's chain. Like the
# per-backup manifest, it records identity and encoding, never the bucket,
# region, endpoint, or credentials.
# ---------------------------------------------------------------------------

GROUP_MANIFEST_PREFIX = "groups/"
GROUP_MANIFEST_SCHEMA_VERSION = 1


def group_manifest_key(group_backup_id: UUID) -> str:
    return f"{GROUP_MANIFEST_PREFIX}{group_backup_id}.json"


class GroupManifestSource(BaseModel):
    """Where a group backup's generation came from. Provenance for a reader."""
    model_config = ConfigDict(extra="forbid")

    cluster_id: UUID
    #: ``ConsistencyGroup.get_id()``: the composite "<cluster_id>/<uuid>".
    consistency_group_id: str
    consistency_group_name: str
    #: The generation (``group_seq``) this backup was taken from.
    generation: int
    #: Absent when the cluster's own record of its name was unreadable.
    cluster_name: str | None = None


class GroupManifestState(StrEnum):
    """Whether a group manifest's member backups can be relied on.

    A group manifest is written ``committed``, at the commit barrier. A delete
    marks it ``deleting`` before it touches any member, and removes it only once
    every member is retired. A delete that ended after retiring a member marks it
    ``broken``: some members are gone, so the group backup cannot restore, and
    the bucket says so rather than presenting it as whole. Only a ``committed``
    group backup is restorable or importable.
    """
    COMMITTED = "committed"
    DELETING = "deleting"
    BROKEN = "broken"


class GroupBackupManifest(BaseModel):
    """The self-describing document for one consistency-group backup."""
    model_config = ConfigDict(extra="forbid")

    schema_version: int = GROUP_MANIFEST_SCHEMA_VERSION
    group_backup_id: UUID
    created_at: AwareDatetime
    #: When the group backup committed. A group manifest is written only at
    #: commit, so this is always set.
    completed_at: AwareDatetime
    #: The sum of the member backups' sizes, in bytes.
    size: Annotated[int, Field(ge=0)]

    source: GroupManifestSource
    #: The member backups, one per member volume of the generation. Everything
    #: about a member -- its volume, s3 id, chain link, key -- is in its own
    #: manifest, ``manifests/<backup_id>.json``.
    member_backup_ids: list[UUID]

    #: Whether the member backups can be relied on; see GroupManifestState. A
    #: manifest written before deletes marked it reads as committed, which is
    #: what it was.
    state: GroupManifestState = GroupManifestState.COMMITTED

    #: Whether the members are encrypted. Homogeneous: every member
    #: shares this disposition. The actual per-member keys are NOT here -- each
    #: member has its own DEK, recorded in its own manifest
    #: (``manifests/<backup_id>.json``) -- so this is only the group-level
    #: statement that a reader must resolve per-member keys before a restore.
    encrypted: bool = False

    def is_complete(self, member_manifests: Iterable[BackupManifest]) -> bool:
        """Whether a bucket holding ``member_manifests`` holds this group backup
        whole: a manifest for every member it names.

        The group manifest is written only once every member completed, so a
        torn group backup is one whose member manifests have since gone missing,
        which the group manifest alone cannot show.
        """
        present = {m.backup_id for m in member_manifests}
        return all(backup_id in present for backup_id in self.member_backup_ids)


def write_group(
        config: BackupConfig, manifest: GroupBackupManifest, *, if_match: str | None = None,
) -> None:
    """Store a group manifest, next to the member backups it names.

    Written LAST, after every member manifest exists: its presence is the group
    backup's commit barrier.

    *if_match*, an ETag from a prior read, makes the write conditional on the
    object not having changed since -- see :func:`write`'s *if_match* for why.

    Raises:
        ManifestConflictError: *if_match* was given and the object has since
            changed. The caller's copy is stale; re-read and retry.
        ManifestError: it could not be stored. A group backup with member
            manifests but no group manifest is not a committed group backup.
    """
    kwargs = {"IfMatch": if_match} if if_match is not None else {}
    try:
        s3_client(config).put_object(
            Bucket=config.bucket_name,
            Key=group_manifest_key(manifest.group_backup_id),
            Body=manifest.model_dump_json().encode(),
            ContentType="application/json",
            **kwargs,
        )
    except ClientError as e:
        if e.response.get("Error", {}).get("Code") == "PreconditionFailed":
            raise ManifestConflictError(
                "Group manifest for group backup "
                f"{manifest.group_backup_id} changed since it was read") from e
        raise ManifestError(
            "Failed to write group manifest for group backup "
            f"{manifest.group_backup_id}") from e
    except BotoCoreError as e:
        raise ManifestError(
            "Failed to write group manifest for group backup "
            f"{manifest.group_backup_id}") from e

    logger.info("Wrote group manifest for group backup %s to %s",
                manifest.group_backup_id, config.bucket_name)


def read_group(config: BackupConfig, group_backup_id: UUID) -> GroupBackupManifest:
    """Load one group manifest by group backup id.

    Raises:
        ManifestError: it is absent, unreadable, or a schema version this build
            does not understand.
    """
    return read_group_with_etag(config, group_backup_id)[0]


def read_group_with_etag(
        config: BackupConfig, group_backup_id: UUID) -> tuple[GroupBackupManifest, str]:
    """:func:`read_group`, but also the object's current ETag, for a caller
    that means to write a modified copy back with :func:`write_group`'s
    *if_match* -- see ``group_backup._mark_manifest``.

    Raises:
        ManifestError: it is absent, unreadable, or a schema version this build
            does not understand.
    """
    try:
        response = s3_client(config).get_object(
            Bucket=config.bucket_name, Key=group_manifest_key(group_backup_id))
        body = response["Body"].read()
        etag = response["ETag"]
    except (BotoCoreError, ClientError) as e:
        raise ManifestError(
            f"Failed to read group manifest for group backup {group_backup_id} "
            f"from {config.bucket_name}") from e

    return _parse_group(body, group_manifest_key(group_backup_id)), etag


def list_all_groups(config: BackupConfig) -> list[GroupBackupManifest]:
    """Every group manifest in the bucket, newest first.

    The disaster-recovery entry point for group backups, parallel to
    :func:`list_all`.

    Raises:
        ManifestError: the bucket could not be listed, or one group manifest
            could not be parsed. Not best-effort, for :func:`list_all`'s reason.
    """
    client = s3_client(config)
    manifests = []

    try:
        pages = client.get_paginator("list_objects_v2").paginate(
            Bucket=config.bucket_name, Prefix=GROUP_MANIFEST_PREFIX)
        for page in pages:
            for entry in page.get("Contents", []):
                key = entry["Key"]
                if not key.endswith(".json"):
                    continue
                body = client.get_object(Bucket=config.bucket_name, Key=key)["Body"].read()
                manifests.append(_parse_group(body, key))
    except (BotoCoreError, ClientError) as e:
        raise ManifestError(
            f"Failed to list group manifests in {config.bucket_name}") from e

    manifests.sort(key=lambda m: (m.created_at, m.group_backup_id), reverse=True)
    return manifests


def delete_retired_group(config: BackupConfig, group_backup_id: UUID) -> None:
    """Remove the group manifest of a group backup whose delete has retired
    every member: the last bucket step of deleting a group backup.

    The group manifest is not a link in any backup chain. A member manifest
    names its own predecessor, never a group manifest, so removing one breaks
    no chain. What it does is un-commit the group backup: the bucket stops
    naming its members as one restorable generation, and that cannot be undone
    from the bucket. So only a manifest a delete has marked ``deleting``
    (``GroupManifestState.DELETING``) is removed. The delete marks it before it
    touches any member and calls this once every member is retired, which the
    control plane's records, not the bucket, can tell (a deleted member's
    manifest stays in the bucket as the only record of its objects). A
    committed or broken manifest is refused and left in place. An absent one
    is already removed, which is what a retried delete pass finds.

    Raises:
        PreconditionError: the manifest is not marked ``deleting``.
        ManifestError: the manifest could not be read, parsed, or removed.
    """
    manifest = _read_group_if_present(config, group_backup_id)
    if manifest is None:
        return
    if manifest.state != GroupManifestState.DELETING:
        raise PreconditionError(
            f"Group manifest of group backup {group_backup_id} is {manifest.state}, "
            f"not {GroupManifestState.DELETING}; only a group backup whose delete "
            f"has retired its members may lose its manifest")
    _delete_group_object(config, group_backup_id)


def _read_group_if_present(config: BackupConfig, group_backup_id: UUID) -> GroupBackupManifest | None:
    """:func:`read_group`, but None for a manifest the bucket does not hold."""
    try:
        body = s3_client(config).get_object(
            Bucket=config.bucket_name,
            Key=group_manifest_key(group_backup_id))["Body"].read()
    except ClientError as e:
        if e.response.get("Error", {}).get("Code") in ("NoSuchKey", "404"):
            return None
        raise ManifestError(
            f"Failed to read group manifest for group backup {group_backup_id} "
            f"from {config.bucket_name}") from e
    except BotoCoreError as e:
        raise ManifestError(
            f"Failed to read group manifest for group backup {group_backup_id} "
            f"from {config.bucket_name}") from e
    return _parse_group(body, group_manifest_key(group_backup_id))


def _delete_group_object(config: BackupConfig, group_backup_id: UUID) -> None:
    """Remove a group manifest object, unconditionally.

    Private: removing a group manifest un-commits its group backup, and nothing
    here checks that may happen. :func:`delete_retired_group` is the only
    caller, after it has.
    """
    try:
        s3_client(config).delete_object(
            Bucket=config.bucket_name,
            Key=group_manifest_key(group_backup_id))
    except (BotoCoreError, ClientError) as e:
        raise ManifestError(
            "Failed to delete group manifest for group backup "
            f"{group_backup_id}") from e


def _parse_group(body: bytes, key: str) -> GroupBackupManifest:
    try:
        data = json.loads(body)
    except ValueError as e:
        raise ManifestError(f"Group manifest {key} is not valid JSON") from e

    version = data.get("schema_version") if isinstance(data, dict) else None
    if version != GROUP_MANIFEST_SCHEMA_VERSION:
        # Refuse rather than guess, for the reason `_parse` refuses a manifest.
        raise ManifestError(
            f"Group manifest {key} has schema version {version}, "
            f"this build understands {GROUP_MANIFEST_SCHEMA_VERSION}")

    try:
        return GroupBackupManifest.model_validate(data)
    except ValueError as e:
        raise ManifestError(f"Group manifest {key} is malformed: {e}") from e


GROUP_EXPORT_SCHEMA_VERSION = 1


class GroupBackupExport(BaseModel):
    """A group backup carried out of a cluster in a file: the group manifest plus
    the member backup manifests it names, as one unit.

    This is to the group manifest what ``BackupExport`` is to a single-volume
    manifest -- the one document that does record a location, because it is not
    stored in the bucket it describes. The group manifest names the generation's
    members; ``members`` carries each member's whole restorable chain, grouped by
    the location it lives in exactly as a single-volume export groups its
    manifests. A group backup is homogeneous -- its members share one location
 -- so there is one group in practice, but reusing ``BackupExport`` keeps
    the member records on the single-volume import path and describes a member's
    chain the same way everywhere.
    """
    model_config = ConfigDict(extra="forbid")

    schema_version: int = GROUP_EXPORT_SCHEMA_VERSION
    group_manifest: GroupBackupManifest
    members: BackupExport


def parse_group_export(body: bytes, source: str) -> GroupBackupExport:
    """Read a group export document, naming *source* in anything it rejects.

    The group analog of :func:`parse_export`.

    Raises:
        ManifestError: It is not valid JSON, states a schema version this build
            does not understand, or is not shaped like a group export.
    """
    try:
        data = json.loads(body)
    except ValueError as e:
        raise ManifestError(f"{source} is not valid JSON") from e

    version = data.get("schema_version") if isinstance(data, dict) else None
    if version != GROUP_EXPORT_SCHEMA_VERSION:
        # Refused rather than guessed at, for the reason `_parse` refuses a
        # manifest: the field names may not mean the same thing.
        raise ManifestError(
            f"{source} has group export schema version {version}, "
            f"this build understands {GROUP_EXPORT_SCHEMA_VERSION}")

    try:
        return GroupBackupExport.model_validate(data)
    except ValueError as e:
        raise ManifestError(f"{source} is malformed: {e}") from e
