"""Rewriting a group manifest's state in place (``group_backup._mark_manifest``).

Like the single-backup ``mark_deleting``/``mark_active``/``mark_broken`` in
``test_manifest_delete_state.py``, this is a read-modify-write over the
bucket alone: read the group manifest, write back a copy with ``state``
changed. The write is conditional on the object not having changed since the
read, so a second writer racing the same read is caught rather than one of
the two updates silently vanishing.
"""
import io
import zlib
from datetime import UTC, datetime
from types import SimpleNamespace
from uuid import UUID

import pytest
from botocore.exceptions import ClientError

from simplyblock_core.controllers.backup import group_backup
from simplyblock_core.controllers.backup import manifest as backup_manifest
from simplyblock_core.controllers.backup.manifest import (
    GroupBackupManifest,
    GroupManifestSource,
    GroupManifestState,
)
from simplyblock_core.models.backup_config import BackupConfig


def _id(name: str) -> UUID:
    return UUID(f"{zlib.crc32(name.encode()):08x}-0000-4000-8000-000000000000")


GROUP_BACKUP = _id("gb-1")
CONFIG = BackupConfig.model_validate({"bucket_name": "backups", "region": "eu-central-1"})
KEY = backup_manifest.group_manifest_key(GROUP_BACKUP)
GROUP_BACKUP_STUB = SimpleNamespace(uuid=str(GROUP_BACKUP))


class _Bucket:
    """Same ETag-tracking fake as ``test_manifest_delete_state.py``, for the
    group manifest key instead."""

    def __init__(self):
        self.objects: dict = {}
        self.etags: dict = {}
        self._next_etag = 1

    def put_object(self, Bucket, Key, Body, IfMatch=None, IfNoneMatch=None, **_):
        if IfMatch is not None and self.etags.get(Key) != IfMatch:
            raise ClientError({"Error": {"Code": "PreconditionFailed"}}, "PutObject")
        if IfNoneMatch == "*" and Key in self.objects:
            raise ClientError({"Error": {"Code": "PreconditionFailed"}}, "PutObject")
        self.objects[Key] = Body
        self.etags[Key] = str(self._next_etag)
        self._next_etag += 1

    def get_object(self, Bucket, Key):
        if Key not in self.objects:
            raise ClientError({"Error": {"Code": "NoSuchKey"}}, "GetObject")
        return {"Body": io.BytesIO(self.objects[Key]), "ETag": self.etags[Key]}


@pytest.fixture
def bucket(monkeypatch):
    b = _Bucket()
    monkeypatch.setattr(backup_manifest, "s3_client", lambda config: b)
    return b


def _store(state):
    backup_manifest.write_group(CONFIG, GroupBackupManifest(
        group_backup_id=GROUP_BACKUP,
        created_at=datetime.fromtimestamp(100, tz=UTC),
        completed_at=datetime.fromtimestamp(200, tz=UTC),
        size=4096,
        source=GroupManifestSource(
            cluster_id=_id("cluster"), consistency_group_id=f"{_id('cluster')}/{_id('cg')}",
            consistency_group_name="gitea", generation=7),
        member_backup_ids=[_id("b-db")],
        state=state,
    ))


def test_mark_manifest_rewrites_the_state(bucket):
    _store(GroupManifestState.COMMITTED)

    group_backup._mark_manifest(GROUP_BACKUP_STUB, CONFIG, GroupManifestState.DELETING)

    assert backup_manifest.read_group(CONFIG, GROUP_BACKUP).state == GroupManifestState.DELETING


def test_mark_manifest_is_a_noop_if_already_in_state(bucket):
    _store(GroupManifestState.DELETING)
    etag_before = bucket.etags[KEY]

    group_backup._mark_manifest(GROUP_BACKUP_STUB, CONFIG, GroupManifestState.DELETING)

    assert bucket.etags[KEY] == etag_before, "no write when the state already matches"


def test_mark_manifest_raises_instead_of_clobbering_a_concurrent_write(bucket, monkeypatch):
    """A write landing between _mark_manifest's read and its own write must be
    caught, not silently overwritten by _mark_manifest's now-stale copy."""
    _store(GroupManifestState.COMMITTED)
    original_write_group = backup_manifest.write_group

    def racing_write_group(config, manifest, **kwargs):
        # Something else commits the manifest back to BROKEN right after
        # _mark_manifest's own read, before its write lands.
        original_write_group(
            config, manifest.model_copy(update={"state": GroupManifestState.BROKEN}))
        return original_write_group(config, manifest, **kwargs)

    monkeypatch.setattr(backup_manifest, "write_group", racing_write_group)

    with pytest.raises(backup_manifest.ManifestConflictError):
        group_backup._mark_manifest(GROUP_BACKUP_STUB, CONFIG, GroupManifestState.DELETING)

    # The racing write's BROKEN state survives; _mark_manifest's stale
    # DELETING overwrite never landed.
    assert backup_manifest.read_group(CONFIG, GROUP_BACKUP).state == GroupManifestState.BROKEN
