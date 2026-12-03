"""Marking a single-backup manifest DELETING/ACTIVE, ahead of actually
removing anything.

A delete marks a backup's manifest DELETING before any of its S3 objects are
touched, and reverts it to ACTIVE if the delete does not finish -- the
single-backup half of the metadata-before-data ordering the group manifest's
``GroupManifestState`` already keeps. Both functions are read-modify-write
over the bucket alone; no database is involved.

Each is also a conditional write: the fake bucket tracks an ETag per key and
refuses a ``put_object`` whose ``IfMatch`` no longer matches, the same way S3
does, so a write racing a read it was based on is caught rather than silently
overwriting whatever the other writer landed.

The S3 client is the one boundary faked, as an in-memory bucket, following
the same pattern as ``test_group_manifest_delete.py``.
"""
import io
import zlib
from uuid import UUID

import pytest
from botocore.exceptions import ClientError

from simplyblock_core.controllers.backup import manifest as backup_manifest
from simplyblock_core.controllers.backup.manifest import (
    BackupManifest,
    BackupManifestState,
    ManifestDataPlane,
    ManifestError,
    ManifestSource,
    ManifestVolume,
)
from simplyblock_core.models.backup_config import BackupConfig


def _id(name: str) -> UUID:
    return UUID(f"{zlib.crc32(name.encode()):08x}-0000-4000-8000-000000000000")


BACKUP = _id("b-1")
CONFIG = BackupConfig.model_validate({"bucket_name": "backups", "region": "eu-central-1"})
KEY = backup_manifest.manifest_key(BACKUP)


class _Bucket:
    """The three object calls mark_deleting/mark_active make.

    Tracks an ETag per key, incremented on every write, and honours
    ``IfMatch``/``IfNoneMatch`` on ``put_object`` the way S3 does: a mismatch
    (or an unexpected existing object, for ``IfNoneMatch``) is refused with
    ``PreconditionFailed`` rather than applied.
    """

    def __init__(self, fail=False):
        self.objects: dict = {}
        self.etags: dict = {}
        self.fail = fail
        self._next_etag = 1

    def _check(self, op):
        if self.fail:
            raise ClientError({"Error": {"Code": "InternalError"}}, op)

    def put_object(self, Bucket, Key, Body, IfMatch=None, IfNoneMatch=None, **_):
        self._check("PutObject")
        if IfMatch is not None and self.etags.get(Key) != IfMatch:
            raise ClientError({"Error": {"Code": "PreconditionFailed"}}, "PutObject")
        if IfNoneMatch == "*" and Key in self.objects:
            raise ClientError({"Error": {"Code": "PreconditionFailed"}}, "PutObject")
        self.objects[Key] = Body
        self.etags[Key] = str(self._next_etag)
        self._next_etag += 1

    def get_object(self, Bucket, Key):
        self._check("GetObject")
        if Key not in self.objects:
            raise ClientError({"Error": {"Code": "NoSuchKey"}}, "GetObject")
        return {"Body": io.BytesIO(self.objects[Key]), "ETag": self.etags[Key]}

    def delete_object(self, Bucket, Key):
        self._check("DeleteObject")
        self.objects.pop(Key, None)
        self.etags.pop(Key, None)


@pytest.fixture
def bucket(monkeypatch):
    b = _Bucket()
    monkeypatch.setattr(backup_manifest, "s3_client", lambda config: b)
    return b


def _store(state=BackupManifestState.ACTIVE):
    backup_manifest.write(CONFIG, BackupManifest(
        backup_id=BACKUP,
        s3_id=1,
        created_at=100,
        completed_at=200,
        size=4096,
        source=ManifestSource(cluster_id=_id("cluster"), node_id=_id("node")),
        volume=ManifestVolume(
            lvol_id=_id("lvol"), lvol_name="vol", snapshot_id=_id("snap"),
            snapshot_name="snap", size=4096),
        dataplane=ManifestDataPlane(),
        state=state,
    ))


def test_mark_deleting_rewrites_an_active_manifest(bucket):
    _store(BackupManifestState.ACTIVE)

    backup_manifest.mark_deleting(CONFIG, BACKUP)

    assert backup_manifest.read(CONFIG, BACKUP).state == BackupManifestState.DELETING


def test_mark_deleting_is_a_noop_if_already_deleting(bucket):
    _store(BackupManifestState.DELETING)

    backup_manifest.mark_deleting(CONFIG, BACKUP)

    assert backup_manifest.read(CONFIG, BACKUP).state == BackupManifestState.DELETING


def test_mark_deleting_is_a_noop_if_the_manifest_is_already_gone(bucket):
    backup_manifest.mark_deleting(CONFIG, BACKUP)

    assert bucket.objects == {}


def test_mark_active_reverts_a_deleting_manifest(bucket):
    _store(BackupManifestState.DELETING)

    backup_manifest.mark_active(CONFIG, BACKUP)

    assert backup_manifest.read(CONFIG, BACKUP).state == BackupManifestState.ACTIVE


def test_mark_active_is_a_noop_if_already_active(bucket):
    _store(BackupManifestState.ACTIVE)

    backup_manifest.mark_active(CONFIG, BACKUP)

    assert backup_manifest.read(CONFIG, BACKUP).state == BackupManifestState.ACTIVE


def test_mark_active_is_a_noop_if_the_manifest_is_already_gone(bucket):
    backup_manifest.mark_active(CONFIG, BACKUP)

    assert bucket.objects == {}


def test_mark_broken_rewrites_a_deleting_manifest(bucket):
    _store(BackupManifestState.DELETING)

    backup_manifest.mark_broken(CONFIG, BACKUP)

    assert backup_manifest.read(CONFIG, BACKUP).state == BackupManifestState.BROKEN


def test_mark_broken_is_a_noop_if_already_broken(bucket):
    _store(BackupManifestState.BROKEN)

    backup_manifest.mark_broken(CONFIG, BACKUP)

    assert backup_manifest.read(CONFIG, BACKUP).state == BackupManifestState.BROKEN


def test_mark_broken_is_a_noop_if_the_manifest_is_already_gone(bucket):
    backup_manifest.mark_broken(CONFIG, BACKUP)

    assert bucket.objects == {}


def test_a_bucket_that_cannot_be_read_is_a_manifest_error(monkeypatch):
    b = _Bucket(fail=True)
    monkeypatch.setattr(backup_manifest, "s3_client", lambda config: b)

    with pytest.raises(ManifestError):
        backup_manifest.mark_deleting(CONFIG, BACKUP)


def test_mark_deleting_raises_instead_of_clobbering_a_concurrent_write(bucket, monkeypatch):
    """A write landing between mark_deleting's read and its own write -- e.g.
    a concurrent mark_broken resuming an abandoned delete -- must be caught,
    not silently overwritten by mark_deleting's now-stale copy."""
    _store(BackupManifestState.ACTIVE)
    original_write = backup_manifest.write

    def racing_write(config, manifest, **kwargs):
        # Something else updates the manifest in the bucket right after
        # mark_deleting's own read, before its write lands.
        original_write(config, manifest.model_copy(update={"state": BackupManifestState.BROKEN}))
        return original_write(config, manifest, **kwargs)

    monkeypatch.setattr(backup_manifest, "write", racing_write)

    with pytest.raises(backup_manifest.ManifestConflictError):
        backup_manifest.mark_deleting(CONFIG, BACKUP)

    # The racing write's BROKEN state survives; mark_deleting's stale DELETING
    # overwrite never landed.
    assert backup_manifest.read(CONFIG, BACKUP).state == BackupManifestState.BROKEN


def test_write_is_unconditional_without_if_match(bucket):
    """omitting if_match (a first write, with nothing to race) is still a
    plain unconditional put, as before."""
    _store(BackupManifestState.ACTIVE)

    _store(BackupManifestState.DELETING)  # a second plain write, no if_match

    assert backup_manifest.read(CONFIG, BACKUP).state == BackupManifestState.DELETING


def test_write_if_match_raises_on_a_stale_etag(bucket):
    _store(BackupManifestState.ACTIVE)
    manifest, etag = backup_manifest.read_if_present_with_etag(CONFIG, BACKUP)
    # Someone else writes first, advancing the object's ETag.
    backup_manifest.write(CONFIG, manifest.model_copy(update={"state": BackupManifestState.BROKEN}))

    with pytest.raises(backup_manifest.ManifestConflictError):
        backup_manifest.write(
            CONFIG, manifest.model_copy(update={"state": BackupManifestState.DELETING}),
            if_match=etag)

    assert backup_manifest.read(CONFIG, BACKUP).state == BackupManifestState.BROKEN
