"""``cluster_ops.set_backup_config`` sets a cluster's backup location from
none; refused once the cluster already has one. The backup location is
create-once both at cluster creation and through this transition -- there is
no path that changes or clears an existing one.
"""
import uuid

import pytest

from simplyblock_core import cluster_ops
from simplyblock_core.db_controller import DBController
from simplyblock_core.exceptions import BackupAlreadyConfiguredError
from simplyblock_core.models.cluster import Cluster

BUCKET = "test-bucket"


def _seed_cluster(backup_config: dict | None = None) -> Cluster:
    db = DBController()
    cluster = Cluster()
    cluster.uuid = str(uuid.uuid4())
    if backup_config is not None:
        cluster.backup_config = backup_config
    cluster.write_to_db(db.kv_store)
    return cluster


def _stored(cluster: Cluster) -> Cluster:
    return DBController().get_cluster_by_id(cluster.uuid)


def test_sets_backup_config_from_none():
    cluster = _seed_cluster()

    cluster_ops.set_backup_config(cluster.uuid, {"bucket_name": BUCKET, "region": "eu-central-1"})

    stored = _stored(cluster)
    assert stored.backup_config["bucket_name"] == BUCKET
    assert stored.get_backup_config().bucket_name == BUCKET


def test_refuses_to_change_an_existing_backup_config():
    cluster = _seed_cluster(backup_config={"bucket_name": BUCKET})

    with pytest.raises(BackupAlreadyConfiguredError):
        cluster_ops.set_backup_config(cluster.uuid, {"bucket_name": "other-bucket"})

    assert _stored(cluster).backup_config["bucket_name"] == BUCKET


def test_rejects_an_invalid_configuration_without_storing_it():
    cluster = _seed_cluster()

    with pytest.raises(ValueError):
        cluster_ops.set_backup_config(cluster.uuid, {"bucket_name": ""})

    assert not _stored(cluster).backup_config
