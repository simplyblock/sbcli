import datetime
import itertools
import json
import logging
import os.path
import struct
import time
import uuid
from typing import Any, ClassVar

import fdb

from simplyblock_core import constants, fdb_client, index_ops, utils
from simplyblock_core.models import indices, watches
from simplyblock_core.models.arbitration import ArbitrationEvent, ClusterArbitration
from simplyblock_core.models.backup import (
    Backup,
    BackupChainLock,
    BackupPolicy,
    BackupPolicyAttachment,
    GroupBackup,
)
from simplyblock_core.models.base_model import BaseModel
from simplyblock_core.models.cluster import Cluster, DeployConfig, PortReservation
from simplyblock_core.models.control_plane_lease import ControlPlaneLease
from simplyblock_core.models.events import EventObj
from simplyblock_core.models.job_schedule import JobSchedule
from simplyblock_core.models.lvol_migration import LVolMigration
from simplyblock_core.models.lvol_migration_group import LVolMigrationGroup
from simplyblock_core.models.lvol_model import LVol, LVolMini, LVolReplication
from simplyblock_core.models.lvstore_lock import LVStoreMutationLock
from simplyblock_core.models.mgmt_node import MgmtNode
from simplyblock_core.models.nvme_device import JMDevice, NVMeDevice
from simplyblock_core.models.pool import Pool
from simplyblock_core.models.port_stat import PortStat
from simplyblock_core.models.qos import QOSClass
from simplyblock_core.models.replication import (
    ConsistencyGroup,
    ReplicationPolicy,
    ReplicationTarget,
)
from simplyblock_core.models.snapshot import SnapShot, SnapShotMini
from simplyblock_core.models.stats import (
    CachedLVolStatObject,
    ClusterStatObject,
    DeviceStatObject,
    LVolStatObject,
    NodeStatObject,
    PoolStatObject,
)
from simplyblock_core.models.storage_node import NodeLVolDelLock, StorageNode
from simplyblock_core.models.sync_replication import SyncReplicationEvent
from simplyblock_core.utils import ttl_cache
from simplyblock_core.utils.helpers import single_or_none

logger = logging.getLogger(__name__)


def restart_claim_active(node, claim_owner=""):
    """Return the owner of a FRESH per-node restart claim on ``node``, or
    ``None`` when there is no live conflicting claim.

    Fresh = ``restart_claim_ts`` younger than
    ``constants.RESTART_CLAIM_TTL_SEC``. The caller's own token is never a
    conflict (returns ``None`` when the claim is held by ``claim_owner``
    itself — re-acquisition by the same driver). An empty, unparseable or
    expired claim also returns ``None``: the claim only defends a LIVE
    driver; a dead one must be takeover-able (the transferable-ownership
    resume path), mirroring task-lease staleness semantics.
    """
    owner = getattr(node, "restart_claim_owner", "") or ""
    if not owner or owner == claim_owner:
        return None
    age = _restart_claim_age(node)
    if age is None or age > constants.RESTART_CLAIM_TTL_SEC:
        return None
    return owner


def restart_claim_expired(node):
    """Whether ``node`` carries a restart claim whose driver has stopped
    refreshing it: an owner, and a timestamp older than
    ``constants.RESTART_CLAIM_TTL_SEC``.

    This is not the negation of ``restart_claim_active``. No claim, and a
    claim whose timestamp cannot be read, are neither active nor expired:
    they say nothing about whether a driver is at work.
    """
    if not (getattr(node, "restart_claim_owner", "") or ""):
        return False
    age = _restart_claim_age(node)
    return age is not None and age > constants.RESTART_CLAIM_TTL_SEC


def _restart_claim_age(node):
    """Seconds since the node's restart claim was last refreshed, or ``None``
    when its timestamp is missing or unreadable."""
    ts = getattr(node, "restart_claim_ts", "") or ""
    try:
        claimed = datetime.datetime.fromisoformat(ts)
    except (ValueError, TypeError):
        return None
    if claimed.tzinfo is None:
        claimed = claimed.replace(tzinfo=datetime.UTC)
    return (datetime.datetime.now(datetime.UTC) - claimed).total_seconds()


class Singleton(type):
    _instances: ClassVar[dict] = {}
    def __call__(cls, *args, **kwargs):
        if cls in cls._instances:
            return cls._instances[cls]
        else:
            ins = super().__call__(*args, **kwargs)
            if ins is not None and ins.kv_store is not None:
                cls._instances[cls] = ins
            return ins


class SubsystemMoveConflictError(Exception):
    """A consistency group already has a subsystem move or a migration
    active, so a second one cannot start."""


class SubsystemCapacityError(Exception):
    """A namespace-slot claim would need a NEW subsystem but the node is
    already at its ``max_lvol`` subsystem cap. Raised inside the claim
    transaction before anything is written."""


class _NoTxnValue(bytes):
    """Duck-types an fdb Value (``present()``) for the transactionless
    fallback store."""
    _present = True

    def present(self):
        return self._present


class _NoTxnFuture:
    def __init__(self, value):
        self._value = value

    def wait(self):
        return self._value


class _NoTxnStore:
    """Duck-types the small Transaction surface the namespace-slot claim and
    release use (``get``/``set``/``clear``/``snapshot``/``add``) over a plain
    kv store. Used only when the store has no transactions (the unit-tier fdb
    stub and the fake stores in tests) — NOT atomic; production stores always
    go through ``fdb.transactional``."""

    def __init__(self, kv):
        self._kv = kv

    def get(self, key):
        raw = self._kv.get(key) if self._kv is not None and hasattr(self._kv, 'get') else None
        if raw is None:
            value = _NoTxnValue(b'')
            value._present = False
        else:
            value = _NoTxnValue(raw)
        return _NoTxnFuture(value)

    def set(self, key, value):
        self._kv.set(key, value)

    def __setitem__(self, key, value):
        self.set(key, value)

    def clear(self, key):
        self._kv.clear(key)

    def add(self, key, value):
        """Non-atomic stand-in for FDB's atomic ADD mutation: read-modify-write
        the little-endian counter, same encoding as ``watches.ONE_LE64``."""
        current = watches.unpack_counter(self._kv.get(key))
        delta = watches.unpack_counter(value)
        self._kv.set(key, struct.pack('<q', current + delta))

    @property
    def snapshot(self):
        return self._kv



class DBController(metaclass=Singleton):

    kv_store: Any = None

    def __init__(self):
        try:
            if not os.path.isfile(constants.KVD_DB_FILE_PATH):
                return
            fdb_client.select_api_version()
            self.kv_store = fdb.open(constants.KVD_DB_FILE_PATH)  # type: ignore[func-returns-value]
            self.kv_store.options.set_transaction_timeout(constants.KVD_DB_TIMEOUT_MS)
        except Exception:
            logger.exception("FDB initialization failed")

    def watch(self, model_cls, *, scope=(), entity_id=None, select=None, ancestors=(), tail=None):
        """Async stream of watch.ChangeEvent batches for a watched scope.

        Thin pass-through to :func:`simplyblock_core.watch.watch` so controllers
        reach the watch primitive the same way they reach every other DB op.
        """
        from simplyblock_core import watch as _watch
        return _watch.watch(
            model_cls, scope=scope, entity_id=entity_id, select=select, ancestors=ancestors,
            tail=tail)

    # ---- Secondary indices ----
    #
    # One read primitive over the declared indices (models/indices.py)
    # and the state that says whether an index may be trusted yet. Everything
    # below this class's `get_*_by_*` helpers is expressed in terms of `query`.

    def index_meta(self, model_cls, index) -> dict:
        """The raw state record of one index. ``{}`` when it has never been written."""
        if not self.kv_store:
            return {}
        raw = self.kv_store.get(indices.index_meta_key(model_cls, index))
        if raw is None:
            return {}
        return json.loads(bytes(raw))

    def index_state(self, model_cls, index) -> str:
        """Whether reads may trust this index, through a short-TTL cache.

        Absent state means ``building``: an index that has just been declared is
        maintained by every write from that moment on, but the records written
        before the declaration shipped are only covered once the backfill has
        walked them. With no DB connection there is nothing to consult and
        nothing to maintain, so the index counts as disabled.
        """
        if not self.kv_store:
            return indices.STATE_DISABLED
        index_name = index.name if isinstance(index, indices.Index) else index
        return str(ttl_cache.index_state_cache.get_or_compute(
            (model_cls.__name__, index_name), ttl_cache.INDEX_STATE_TTL_SEC,
            lambda: self.index_meta(model_cls, index_name).get(
                'state', indices.STATE_BUILDING),
            cache_none=True))

    def set_index_state(self, model_cls, index, state, *, cursor=None) -> None:
        """Persist an index's state (and backfill cursor) and drop the cache."""
        if state not in indices.STATES:
            raise ValueError(f'unknown index state {state!r}')
        index_name = index.name if isinstance(index, indices.Index) else index
        record = {
            'state': state,
            'cursor': cursor or '',
            'updated_at': str(datetime.datetime.now(datetime.UTC)),
        }
        self.kv_store[indices.index_meta_key(model_cls, index_name)] = \
            json.dumps(record).encode()
        ttl_cache.index_state_cache.invalidate((model_cls.__name__, index_name))

    def multi_get(self, model_cls, ids) -> list:
        """Point-read many entities by ``get_id()``.

        All the gets of a chunk are issued as FDB futures before any of them is
        waited on, so N reads cost one round trip rather than N. Chunking trades
        away single-snapshot isolation across the whole result for the same
        reason — and with the same consequence — as
        ``BaseModel._READ_CHUNK_SIZE``: callers whose invariants depend on
        concurrent mutations must enforce them at claim time, not at read time.

        An id with no record behind it is skipped: an entity removed between the
        index read and the point read is ordinary concurrency, not corruption.
        """
        if not ids:
            return []
        prototype = model_cls()
        keys = [prototype.get_db_id(entity_id).encode() for entity_id in ids]
        objects = []
        chunk = model_cls._READ_CHUNK_SIZE
        pipelined = hasattr(self.kv_store, 'create_transaction')
        for start in range(0, len(keys), chunk):
            batch = keys[start:start + chunk]
            if pipelined:
                tr = self.kv_store.create_transaction()
                raws = [future.wait() for future in [tr.snapshot.get(k) for k in batch]]
            else:
                raws = [self.kv_store.get(k) for k in batch]
            for raw in raws:
                if raw is None or (hasattr(raw, 'present') and not raw.present()):
                    continue
                objects.append(model_cls().from_dict(json.loads(bytes(raw))))
        return objects

    def _indexed_ids(self, model_cls, idx, values, limit, reverse) -> list[str]:
        """Read the ids straight out of the index. Only valid once it is ready."""
        if isinstance(idx, indices.Unique) and idx.arity == len(values):
            raw = self.kv_store.get(idx.point_key(model_cls, values))
            return [] if raw is None else [bytes(raw).decode()]
        return [
            idx.entry_id(model_cls, bytes(key), bytes(value))
            for key, value in self.kv_store.get_range_startswith(
                idx.prefix(model_cls, values), limit=limit, reverse=reverse)
        ]

    def query_ids(self, model_cls, index, *values, limit=0, reverse=False) -> list[str]:
        """Entity ids matching a (prefix of the) index values.

        Skips the entity reads when the index is usable — but still falls back
        through :meth:`query` when it is not, because reading a ``building``
        index directly would report a record the backfill has not reached yet as
        absent, which for a uniqueness pre-check means admitting a duplicate.
        """
        idx = indices.get_index(model_cls, index)
        if self.index_state(model_cls, idx) == indices.STATE_READY:
            return self._indexed_ids(model_cls, idx, values, limit, reverse)
        return [
            str(obj.get_id()) for obj
            in self.query(model_cls, idx, *values, limit=limit, reverse=reverse)
        ]

    def query(self, model_cls, index, *values, limit=0, reverse=False) -> list:
        """Entities whose ``index`` values start with ``values``.

        Falls back to a filtered table scan while the index is not ``ready``.
        The fallback's predicate and ordering come from the same declaration the
        index is built from — ``Index.match_paths`` — so the two paths cannot
        drift into answering differently, which is what makes the rollout
        switchable at all.

        ``limit`` and ``reverse`` order by the index key, so they are only
        meaningful on an ``ordered`` index.
        """
        idx = indices.get_index(model_cls, index)
        if self.index_state(model_cls, idx) == indices.STATE_READY:
            ids = self._indexed_ids(model_cls, idx, values, limit, reverse)
            return self.multi_get(model_cls, ids)

        index_ops.log_fallback(model_cls, idx, self.index_state(model_cls, idx))
        rows = []
        # id=" " is this codebase's spelling for "the whole class keyspace";
        # the default renders a composite-keyed class as `object/Class//`.
        for obj in model_cls().read_from_db(self.kv_store, id=" "):
            paths = idx.match_paths(obj, values)
            if not paths:
                continue
            path = max(paths) if reverse else min(paths)
            rows.append((path + '/' + str(obj.get_id()), obj))
        rows.sort(key=lambda row: row[0], reverse=reverse)
        if limit:
            rows = rows[:limit]
        return [obj for _path, obj in rows]

    def query_one(self, model_cls, index, *values):
        """The single entity matching ``values``, or ``None``.

        Raises ``ValueError`` when several match — the same contract as
        ``single_or_none``, which is what the scan-and-filter helpers used.
        """
        return single_or_none(self.query(model_cls, index, *values))

    def get_storage_nodes(self) -> list[StorageNode]:
        ret = StorageNode().read_from_db(self.kv_store)
        ret = sorted(ret, key=lambda x: x.create_dt)
        return ret

    def get_storage_nodes_by_cluster_id(self, cluster_id: str, *, source=None) -> list[StorageNode]:
        # `source` is not a query plan leaking into callers here: the watch
        # layer hands this an in-memory batch of already-read models to filter
        # (see watch.py `select=`), which no index can serve.
        nodes = ([n for n in source if n.cluster_id == cluster_id] if source is not None
                 else self.query(StorageNode, 'cluster_id', cluster_id))
        return sorted(nodes, key=lambda x: x.create_dt)

    def get_storage_nodes_by_system_id(self, system_id: str) -> list[StorageNode]:
        return self.query(StorageNode, 'system_uuid', system_id)

    def get_storage_nodes_by_hostname(self, hostname: str) -> list[StorageNode]:
        return self.query(StorageNode, 'hostname', hostname)

    def get_storage_node_by_id(self, id: str) -> StorageNode:
        if not id:
            raise KeyError('StorageNode lookup with a blank id')
        node = single_or_none(StorageNode().read_from_db(self.kv_store, id))
        if node is None:
            raise KeyError(f'StorageNode {id} not found')
        return node

    def get_storage_device_by_id(self, id: str) -> NVMeDevice:
        device = single_or_none(
            device
            for node in self.query(
                StorageNode, 'device_id', id, StorageNode.DEVICE_KIND_NVME)
            for device in node.nvme_devices
            if device.get_id() == id
        )
        if device is None:
            raise KeyError(f'Device {id} not found')
        return device

    def get_storage_node_by_device_id(self, id: str) -> StorageNode:
        """The node whose record holds this NVMe or JM device.

        Devices are not rows of their own — they live inside the StorageNode
        record — so the index is what says which record contains one. Callers
        that need the owning node rather than the device itself used to scan
        every node for it.

        Answers for either kind of device. A caller that means "the node whose
        *journal* this is" must say so — see
        :func:`device_controller.get_storage_node_by_jm_device` — because the
        two id spaces overlap.

        Raises ``ValueError`` if two nodes claim the device: that is a broken
        invariant, not a lookup miss, and is not something a caller can
        meaningfully recover from.
        """
        node = single_or_none(self.query(StorageNode, 'device_id', id))
        if node is None:
            raise KeyError(f'No storage node holds device {id}')
        return node

    def get_pools(self, cluster_id: str | None = None, *, source=None) -> list[Pool]:
        if source is not None:  # in-memory watch batch; see get_storage_nodes_by_cluster_id
            return [pool for pool in source if not cluster_id or pool.cluster_id == cluster_id]
        if cluster_id:
            return self.query(Pool, 'cluster_id', cluster_id)
        return Pool().read_from_db(self.kv_store)

    def get_pool_by_id(self, id: str) -> Pool:
        if not id:
            raise KeyError('Pool lookup with a blank id')
        pool = single_or_none(Pool().read_from_db(self.kv_store, id))
        if pool is None:
            raise KeyError(f'Pool {id} not found')
        return pool

    def get_pool_by_name(self, name: str, cluster_id: str | None = None) -> Pool:
        """Look a pool up by name, within one cluster when one is known.

        Pool names are unique per cluster, not globally, so the unscoped form
        raises ``ValueError('Multiple values present')`` the moment two clusters
        use the same name. Pass ``cluster_id`` wherever it is in scope: that
        turns the lookup into a point read on the uniqueness constraint itself
        and makes the ambiguity unrepresentable rather than merely unlikely.
        """
        pool = (self.query_one(Pool, 'cluster_id+pool_name', cluster_id, name)
                if cluster_id else self.query_one(Pool, 'pool_name', name))
        if pool is None:
            raise KeyError(f'Pool {name} not found')
        return pool

    def pool_name_taken(self, cluster_id: str, name: str) -> bool:
        """Whether this cluster already holds a pool by this name.

        The user-facing pre-check for the ``Unique(cluster_id, pool_name)``
        constraint, mirroring :meth:`lvol_name_taken` — the constraint itself
        only ever fires on an invariant breach.
        """
        return bool(self.query_ids(Pool, 'cluster_id+pool_name', cluster_id, name))

    def get_pool_by_id_or_name(self, id_or_name: str, cluster_id: str | None = None) -> Pool:
        """Look a pool up by UUID, falling back to its name.

        Every CLI/API surface that documents "pool ID or name" needs this; it
        used to be copied per call site, and the copies drifted (some resolved
        by ID only, so a valid name raised KeyError).
        """
        return (
            self.get_pool_by_id(id_or_name)
            if utils.UUID_PATTERN.match(id_or_name) is not None
            else self.get_pool_by_name(id_or_name, cluster_id)
        )

    def get_cluster_id_by_lvol(self, lvol) -> str:
        """The cluster ``lvol`` belongs to — the one owner of that relation.

        A volume's cluster is its POOL's cluster. ``pool_uuid`` has a single
        writer (:meth:`LVol.place_in_pool`) and a pool never moves between
        clusters, so the relation is stable for the life of the record;
        ``node_id`` is assigned from a dozen sites and is deliberately in flux
        for the length of every migration and fail-over, which made a volume's
        cluster change under readers that had asked for nothing to move.
        :meth:`get_lvols` reads the same relation in the other direction.
        """
        return self.get_pool_by_id(lvol.pool_uuid).cluster_id

    def get_lvols(self, cluster_id: str | None = None) -> list[LVol]:
        """Live volumes, optionally only those of ``cluster_id``.

        The bulk direction of :meth:`get_cluster_id_by_lvol`: the cluster's
        pools, then each pool's volumes. Both sides derive membership from
        ``pool_uuid``, so a volume can never be listed under a cluster whose
        id the per-volume accessor would not return for it.

        The index state is consulted once rather than per pool. Fanning
        ``query(LVol, 'pool_uuid', ...)`` out over the pools would, while the
        index is not ready, take that call's scan fallback once *per pool* —
        turning the single table scan this had before the index existed into
        one per pool of the cluster.
        """
        if not cluster_id:
            return self._live_lvols(self.get_all_lvols())

        pool_ids = {pool.get_id() for pool in self.get_pools(cluster_id)}
        state = self.index_state(LVol, 'pool_uuid')
        if state == indices.STATE_READY:
            return self._live_lvols(itertools.chain.from_iterable(
                self.query(LVol, 'pool_uuid', pool_id) for pool_id in pool_ids))

        index_ops.log_fallback(LVol, indices.get_index(LVol, 'pool_uuid'), state)
        return self._live_lvols(
            lvol for lvol in self.get_all_lvols() if lvol.pool_uuid in pool_ids)

    def get_all_lvols(self) -> list[LVol]:
        start_time = time.time()
        lvols = LVol().read_from_db(self.kv_store)
        ret = sorted(lvols, key=lambda x: x.create_dt)
        end_time = time.time()
        logger.debug(f"time taken to read all LVols: {round(end_time - start_time, 2)}s")
        return ret

    def get_lvols_by_node_id(self, node_id: str) -> list[LVol]:
        return self._live_lvols(self.query(LVol, 'node_id', node_id))

    def get_lvols_by_pool_id(self, pool_id: str, *, source=None) -> list[LVol]:
        # `source` is an in-memory watch batch; see get_storage_nodes_by_cluster_id.
        lvols = ([lvol for lvol in source if lvol.pool_uuid == pool_id] if source is not None
                 else self.query(LVol, 'pool_uuid', pool_id))
        return self._live_lvols(lvols)

    @staticmethod
    def _live_lvols(lvols) -> list[LVol]:
        return sorted(
            (lvol for lvol in lvols if lvol.status != LVol.STATUS_DELETED),
            key=lambda x: x.create_dt)

    def get_hostnames_by_pool_id(self, pool_id: str) -> list[str]:
        lvols = self.get_lvols_by_pool_id(pool_id)
        hostnames = []
        for lv in lvols:
            if lv.hostname and lv.hostname not in hostnames:
                hostnames.append(lv.hostname)
        return hostnames

    def get_group_snapshots(self, group_id: str, group_seq: int | None = None) -> list[SnapShot]:
        """A consistency group's member snapshots, of every generation or of
        ``group_seq`` only. A blank group id names no group, so it has none:
        return empty rather than querying the index, which rejects a blank
        component."""
        if not group_id:
            return []
        if group_seq is None:
            return self.query(SnapShot, 'group_id+group_seq', group_id)
        return self.query(SnapShot, 'group_id+group_seq', group_id, group_seq)

    def get_snapshots(self, cluster_id: str | None = None) -> list[SnapShot]:
        start_time = time.time()
        snaps = (self.query(SnapShot, 'cluster_id', cluster_id) if cluster_id
                 else SnapShot().read_from_db(self.kv_store))
        ret = sorted(snaps, key=lambda x: x.created_at)
        end_time = time.time()
        logger.debug(f"time taken to read all SnapShots: {round(end_time - start_time, 2)}s")
        return ret

    def get_mini_lvols(self) -> list[LVolMini]:
        start_time = time.time()
        lvols = LVolMini().read_from_db(self.kv_store)
        ret = sorted(lvols, key=lambda x: x.create_dt)
        end_time = time.time()
        logger.debug(f"time taken to read all mini lvols: {round(end_time - start_time, 2)}s")
        return ret

    def get_mini_snapshots(self) -> list[SnapShotMini]:
        start_time = time.time()
        snaps = SnapShotMini().read_from_db(self.kv_store)
        ret = sorted(snaps, key=lambda x: x.created_at)
        end_time = time.time()
        logger.debug(f"time taken to read all mini snapshots: {round(end_time - start_time, 2)}s")
        return ret

    def get_snapshot_by_id(self, id: str) -> SnapShot:
        if not id:
            raise KeyError('Snapshot lookup with a blank id')
        snap = single_or_none(SnapShot().read_from_db(self.kv_store, id))
        if snap is None:
            raise KeyError(f'Snapshot {id} not found')
        return snap

    def get_lvol_by_id(self, id: str) -> LVol:
        if not id:
            raise KeyError('LVol lookup with a blank id')
        lvol = single_or_none(LVol().read_from_db(self.kv_store, id=id))
        if lvol is None:
            raise KeyError(f'LVol {id} not found')
        return lvol

    def get_lvol_replication_objects(self) -> list[LVolReplication]:
        ret = LVolReplication().read_from_db(self.kv_store)
        return sorted(ret, key=lambda x: x.create_dt)

    def get_lvol_replication_by_id(self, uuid) -> LVolReplication:
        ret = LVolReplication().read_from_db(self.kv_store, uuid)
        if not ret:
            raise KeyError(f'LVolReplication {uuid} not found')
        return ret[0]

    def get_lvol_by_name(self, lvol_name: str, pool_uuid: str | None = None,
                         *, include_deleted: bool = False) -> LVol:
        """Look a volume up by name, within one pool when one is known.

        Volume names are unique per pool, not globally: the unscoped form
        raises ``ValueError('Multiple values present')`` when two pools use the
        same name, and pass ``pool_uuid`` wherever it is in scope to make that
        a point read on the uniqueness constraint instead.

        ``include_deleted`` also returns tombstones — ``status == deleted``
        records written by the pre-2026-05 force-delete path and never removed
        (a delete now removes the record outright). A tombstone still holds the
        pool+name uniqueness slot, so a caller about to create under that name
        has to see it; a caller resolving a name for a user does not.
        """
        candidates = [
            lvol for lvol
            in (self.query(LVol, 'pool_uuid+lvol_name', pool_uuid, lvol_name) if pool_uuid
                else self.query(LVol, 'lvol_name', lvol_name))
            if include_deleted or lvol.status != LVol.STATUS_DELETED
        ]
        lvol = single_or_none(candidates)
        if lvol is None:
            raise KeyError(f'LVol {lvol_name} not found')
        return lvol

    def get_mgmt_node_by_id(self, id: str) -> MgmtNode:
        if not id:
            raise KeyError('MgmtNode lookup with a blank id')
        node = single_or_none(MgmtNode().read_from_db(self.kv_store, id))
        if node is None:
            raise KeyError(f'ManagementNode {id} not found')
        return node

    def get_mgmt_nodes(self, cluster_id: str | None = None) -> list[MgmtNode]:
        nodes = MgmtNode().read_from_db(self.kv_store)
        if cluster_id:
            nodes = [n for n in nodes if n.cluster_id == cluster_id]
        return sorted(nodes, key=lambda x: x.create_dt)

    def get_mgmt_node_by_hostname(self, hostname: str) -> MgmtNode:
        node = self.query_one(MgmtNode, 'hostname', hostname)
        if node is None:
            raise KeyError(f'No management node found for hostname {hostname}')
        return node

    def get_control_plane_lease(self, cluster_id: str) -> ControlPlaneLease | None:
        """The stretched control plane's lease of ``cluster_id``, or None
        when no site has ever held it (docs/stretched-control-plane.md)."""
        if not cluster_id:
            raise KeyError('ControlPlaneLease lookup with a blank cluster id')
        return single_or_none(ControlPlaneLease().read_from_db(self.kv_store, cluster_id))

    def get_lvol_stats(self, lvol, limit=20) -> list[LVolStatObject]:
        if isinstance(lvol, str):
            lvol = self.get_lvol_by_id(lvol)
        stats = LVolStatObject().read_from_db(self.kv_store, id="%s/%s" % (lvol.pool_uuid, lvol.uuid), limit=limit,
                                              reverse=True)
        return stats

    def get_cached_lvol_stats(self, lvol_id, limit=20) -> list[CachedLVolStatObject]:
        stats = CachedLVolStatObject().read_from_db(self.kv_store, id="%s/%s" % (lvol_id, lvol_id), limit=limit,
                                                    reverse=True)
        return stats

    def get_pool_stats(self, pool, limit=20) -> list[PoolStatObject]:
        stats = PoolStatObject().read_from_db(self.kv_store, id="%s/%s" % (pool.get_id(), pool.get_id()), limit=limit,
                                              reverse=True)
        return stats

    @staticmethod
    def _clear_prefixes_tx(tr, prefixes):
        for prefix in prefixes:
            tr.clear_range_startswith(prefix)

    def _clear_prefixes(self, prefixes: list[bytes]) -> None:
        kv = self.kv_store
        if kv is not None and hasattr(kv, 'create_transaction'):
            fdb.transactional(DBController._clear_prefixes_tx)(kv, prefixes)
        elif kv is not None and hasattr(kv, 'clear_range_startswith'):
            # Transactionless store (unit-tier fdb stub): same clears, not atomic.
            DBController._clear_prefixes_tx(kv, prefixes)

    def delete_lvol_stats(self, lvol) -> None:
        """Clear every stats record of ``lvol``. Call it only once the lvol's
        record is gone for good: the stats are keyed by its uuid, so an id that
        lives on (the failback UUID swap) must keep them. The trailing ``/``
        keeps the prefix from matching another id that merely starts with this
        one."""
        self._clear_prefixes([
            LVolStatObject().get_db_id(f"{lvol.pool_uuid}/{lvol.get_id()}/").encode(),
            CachedLVolStatObject().get_db_id(f"{lvol.get_id()}/{lvol.get_id()}/").encode(),
        ])

    def delete_pool_stats(self, pool) -> None:
        """Clear every stats record of ``pool``; see ``delete_lvol_stats``."""
        self._clear_prefixes([
            PoolStatObject().get_db_id(f"{pool.get_id()}/{pool.get_id()}/").encode(),
        ])

    def get_cluster_stats(self, cluster, limit=20) -> list[ClusterStatObject]:
        return self.get_cluster_capacity(cluster, limit)

    def get_node_stats(self, node, limit=20) -> list[NodeStatObject]:
        return self.get_node_capacity(node, limit)

    def get_device_stats(self, device, limit=20) -> list[DeviceStatObject]:
        return self.get_device_capacity(device, limit)

    def get_cluster_capacity(self, cl, limit=1) -> list[ClusterStatObject]:
        stats = ClusterStatObject().read_from_db(
            self.kv_store, id="%s/%s" % (cl.get_id(), cl.get_id()), limit=limit, reverse=True)
        return stats

    def get_node_capacity(self, node, limit=1) -> list[NodeStatObject]:
        stats = NodeStatObject().read_from_db(
            self.kv_store, id="%s/%s" % (node.cluster_id, node.get_id()), limit=limit, reverse=True)
        return stats

    def get_device_capacity(self, device, limit=1) -> list[DeviceStatObject]:
        stats = DeviceStatObject().read_from_db(
            self.kv_store, id="%s/%s" % (device.cluster_id, device.get_id()), limit=limit, reverse=True)
        return stats

    def get_clusters(self) -> list[Cluster]:
        return Cluster().read_from_db(self.kv_store)

    def get_deploy_config(self) -> DeployConfig:
        ret = DeployConfig().read_from_db(self.kv_store)
        if not ret:
            raise KeyError("No deploy config found")
        return ret[0]

    def get_cluster_arbitration(self, cluster_id: str) -> ClusterArbitration | None:
        """The two-node arbitration record of a cluster, or None if never written."""
        if not cluster_id:
            return None
        return single_or_none(ClusterArbitration().read_from_db(self.kv_store, id=cluster_id))

    def get_arbitration_events(self, cluster_id: str, limit: int = 0) -> list[ArbitrationEvent]:
        """Queued HA events of a cluster, oldest first per node."""
        if not cluster_id:
            return []
        return ArbitrationEvent().read_from_db(self.kv_store, id="%s/" % cluster_id, limit=limit)

    def get_cluster_by_id(self, cluster_id: str) -> Cluster:
        if not cluster_id:
            raise KeyError('Cluster lookup with a blank id')
        cluster = single_or_none(Cluster().read_from_db(self.kv_store, id=cluster_id))
        if cluster is None:
            raise KeyError(f'Cluster {cluster_id} not found')
        return cluster

    def get_port_stats(self, node_id: str, port_id: str, limit: int = 20) -> list[PortStat]:
        stats = PortStat().read_from_db(self.kv_store, id="%s/%s" % (node_id, port_id), limit=limit, reverse=True)
        return stats

    def get_events(self, event_id: str = " ", limit: int = 0, reverse: bool = False) -> list[EventObj]:
        return EventObj().read_from_db(self.kv_store, id=event_id, limit=limit, reverse=reverse)

    def get_events_since(self, cluster_id: str, since_ms: int) -> list[EventObj]:
        """One cluster's events dated ``since_ms`` (epoch ms) or later, oldest
        first. The event key is ``<cluster>/<date_ms>/<uuid>`` and the date is
        a fixed 13 digits, so the window is a single range read from the date
        boundary to the end of the cluster's prefix -- the cluster's older
        events are never touched. Read in chunks like ``read_from_db`` so a
        wide window stays inside one transaction's limits per round trip."""
        model = EventObj()
        prefix = model.get_db_id(f"{cluster_id}/").encode()
        begin = model.get_db_id(f"{cluster_id}/{int(since_ms)}").encode()
        end = BaseModel._next_prefix(prefix)
        objects: list[EventObj] = []
        chunk = BaseModel._READ_CHUNK_SIZE
        while True:
            kvs = list(self.kv_store.get_range(begin, end, limit=chunk))
            objects.extend(EventObj().from_dict(json.loads(kv.value)) for kv in kvs)
            if len(kvs) < chunk:
                return objects
            begin = bytes(kvs[-1].key) + b'\x00'

    def get_sync_replication_events(self, cluster_id: str, lvs_name: str) -> list[SyncReplicationEvent]:
        """Every recorded sync-replication event of one LVS, in no particular order."""
        return self.query(SyncReplicationEvent, 'cluster_id+lvs_name+resolved', cluster_id, lvs_name)

    def get_unresolved_sync_replication_events(self, cluster_id: str, lvs_name: str) -> list[SyncReplicationEvent]:
        """The not-yet-resolved sync-replication events of one LVS, in no particular order.

        Judged by the LVS's watermarks as well as by the flags: an event they
        say is over is not returned even while its flag is still being brought
        in line (_resolve_covered_sync_events)."""
        events = self.query(SyncReplicationEvent, 'cluster_id+lvs_name+resolved', cluster_id, lvs_name, False)
        if not events:
            return events
        state = self.get_sync_state(cluster_id, lvs_name)
        return [event for event in events if not self.sync_event_covered(event, state)]

    #: One fixed-size key per LVS, outside the ``object/`` keyspace, that
    #: serializes everything that changes the LVS's sync-replication state:
    #:
    #: - ``seq`` - the last receive_seq given out (the LVS's receive order);
    #: - ``last_zone_seq`` - the receive_seq of its latest zone desync;
    #: - ``journal_restored_seq`` - of its latest ``remote_journal_restored``:
    #:   every drop received before it is over;
    #: - ``zone_synced_seq`` - up to which receive_seq a completed catch-up has
    #:   verified the zones equal: every zone desync up to it is over;
    #: - ``resync_task`` - db key of its FN_SYNC_RESYNC task;
    #: - ``promote_task`` - db key of its latest FN_SYNC_PROMOTE task
    #:   (ensure_sync_promote_task): the key also serializes promote-task
    #:   creation per LVS - a new one is refused while that task is in
    #:   progress (sync_promote_task_blocks). It is not a record of what a
    #:   caller's promote ended with: a later task replaces it (the outcome is
    #:   kept per volume, ``LVol.sync_promote_failures``).
    #:
    #: The watermarks, not the records' ``resolved`` flags, say what is over:
    #: the flags are brought in line afterwards in one small transaction per
    #: record (_resolve_covered_sync_events), so no transaction ever touches a
    #: number of records that grows with the length of an outage, and a flag
    #: left behind by a crash is still read as resolved
    #: (get_unresolved_sync_replication_events).
    _SYNC_STATE_PREFIX = "sync_replication_state/"
    _SYNC_STATE_DEFAULTS: ClassVar[dict] = {"seq": 0, "last_zone_seq": 0, "journal_restored_seq": 0,
                                            "zone_synced_seq": 0, "resync_task": "", "promote_task": ""}

    @staticmethod
    def _sync_state_key(cluster_id, lvs_name) -> bytes:
        return f"{DBController._SYNC_STATE_PREFIX}{cluster_id}/{lvs_name}".encode()

    @staticmethod
    def _parse_sync_state(raw) -> dict:
        return {**DBController._SYNC_STATE_DEFAULTS, **(json.loads(bytes(raw)) if raw else {})}

    @staticmethod
    def _read_sync_state_tx(tr, key) -> dict:
        raw = tr.get(key).wait()
        return DBController._parse_sync_state(bytes(raw) if raw.present() else None)

    def get_sync_state(self, cluster_id: str, lvs_name: str) -> dict:
        """The LVS's sync-replication state record (see _SYNC_STATE_PREFIX)."""
        return self._parse_sync_state(self.kv_store.get(self._sync_state_key(cluster_id, lvs_name)))

    @staticmethod
    def sync_event_covered(event: SyncReplicationEvent, state: dict) -> bool:
        """Whether the watermarks of ``state`` (the event's LVS) say ``event``
        is over. A record without a receive_seq (written before it existed) is
        judged by its own flag only."""
        seq = event.receive_seq
        if seq <= 0:
            return False
        if event.kind == SyncReplicationEvent.KIND_REMOTE_JOURNAL_DROPPED:
            return seq < state["journal_restored_seq"]
        if event.kind == SyncReplicationEvent.KIND_ZONE_UNAVAILABLE:
            return seq <= state["zone_synced_seq"]
        return True

    @staticmethod
    def _put_tx(tr, obj, index_list):
        """Write ``obj`` inside ``tr``, indices and watch keys included."""
        BaseModel._write_tx(tr, obj.get_db_id().encode(),
                            json.dumps(obj.to_dict(unwrap_secrets=True)).encode(),
                            type(obj), obj, index_list, *obj._watch_keys())

    def _record_sync_event_tx(self, tr, event, index_list, expect_seq):
        stored = BaseModel._read_record(tr, event.get_db_id().encode(), SyncReplicationEvent)
        if stored is not None:
            return stored, False
        state_key = self._sync_state_key(event.cluster_id, event.lvs_name)
        state = self._read_sync_state_tx(tr, state_key)
        if expect_seq is not None and state["seq"] != expect_seq:
            return event, False
        state["seq"] += 1
        event.receive_seq = state["seq"]
        if event.kind == SyncReplicationEvent.KIND_REMOTE_JOURNAL_RESTORED:
            # The latest remote-journal event is the state: every drop of the
            # LVS received before this one is over.
            state["journal_restored_seq"] = event.receive_seq
            event.resolved = True
        else:
            event.resolved = False
            if event.kind == SyncReplicationEvent.KIND_ZONE_UNAVAILABLE:
                state["last_zone_seq"] = event.receive_seq
        self._put_tx(tr, event, index_list)
        tr[state_key] = json.dumps(state).encode()
        return event, True

    def record_sync_replication_event(self, event: SyncReplicationEvent, *,
                                      expect_seq: int | None = None) -> tuple[SyncReplicationEvent, bool]:
        """Persist a sync-replication event with its ``receive_seq``, in ONE
        transaction with the LVS's state key (_SYNC_STATE_PREFIX): the next
        sequence number, the record and the watermarks. The only writer of
        these records besides the flag clean-up of _resolve_covered_sync_events.

        Per LVS the sequence is therefore the commit order: a reader always
        sees a prefix of it, and a drop committing after a restored gets the
        higher number (it is the later state) and stays open. A restored is
        stored resolved and ends every drop received before it; their flags
        follow right after.

        ``event.uuid`` must identify the producer's event (the collector may
        read an event again when its batch was not discarded): a record that
        already exists is a replay and is returned as stored, with False,
        without a new sequence number - a replayed old restored must not end
        a drop received since.

        With ``expect_seq`` the write is conditional: unless the LVS's last
        receive_seq is still ``expect_seq`` (no event received since the
        caller read it), nothing is written and ``(event, False)`` is returned
        unchanged. For a state the caller observed itself (a live status
        answer) that a concurrently received event may already contradict.
        """
        index_list = SyncReplicationEvent.active_indexes(self.kv_store)
        event, recorded = fdb.transactional(DBController._record_sync_event_tx)(
            self, self.kv_store, event, index_list, expect_seq)
        if event.kind == SyncReplicationEvent.KIND_REMOTE_JOURNAL_RESTORED:
            self._resolve_covered_sync_events(event.cluster_id, event.lvs_name)
        return event, recorded

    def _resolve_covered_sync_events(self, cluster_id: str, lvs_name: str) -> None:
        """Set the ``resolved`` flag of every open event of the LVS that its
        watermarks say is over, one small transaction per record (idempotent;
        a concurrent writer never un-resolves a record)."""
        state = self.get_sync_state(cluster_id, lvs_name)
        for event in self.query(SyncReplicationEvent, 'cluster_id+lvs_name+resolved',
                                cluster_id, lvs_name, False):
            if self.sync_event_covered(event, state):
                self.atomic_update(event, lambda e: setattr(e, "resolved", True))

    def _ensure_sync_resync_task_tx(self, tr, task, lvs_name, index_list):
        state_key = self._sync_state_key(task.cluster_id, lvs_name)
        state = self._read_sync_state_tx(tr, state_key)
        if state["resync_task"]:
            current = BaseModel._read_record(tr, state["resync_task"].encode(), JobSchedule)
            if (current is not None and current.status != JobSchedule.STATUS_DONE
                    and not current.canceled):
                return current.uuid, False
        task.updated_at = str(datetime.datetime.now(datetime.UTC))
        self._put_tx(tr, task, index_list)
        state["resync_task"] = task.get_db_id()
        tr[state_key] = json.dumps(state).encode()
        return task.uuid, True

    def ensure_sync_resync_task(self, task: JobSchedule, lvs_name: str) -> tuple[str, bool]:
        """Create ``task`` (an FN_SYNC_RESYNC task for ``lvs_name``) unless the
        LVS already has one that is neither done nor canceled - checked and
        written in ONE transaction with the LVS's state key, so concurrent
        callers never create two. Returns ``(uuid of the LVS's active task,
        whether it is ``task``)``."""
        return fdb.transactional(DBController._ensure_sync_resync_task_tx)(
            self, self.kv_store, task, lvs_name, JobSchedule.active_indexes(self.kv_store))

    # repl_snap_task/<cluster_id>/<snapshot_id> -> db key of the snapshot's
    # replication task. Read and written in the transaction that creates the
    # task, so two creators of the same snapshot's task conflict and the retry
    # finds the first one's (bed bf32 2026-11-21).
    REPL_SNAP_TASK_PREFIX = "repl_snap_task"

    def _repl_snap_task_key(self, cluster_id, snapshot_id):
        return f"{self.REPL_SNAP_TASK_PREFIX}/{cluster_id}/{snapshot_id}".encode()

    def _ensure_snapshot_replication_task_tx(self, tr, task, index_list):
        claim_key = self._repl_snap_task_key(
            task.cluster_id, task.function_params["snapshot_id"])
        raw = tr.get(claim_key).wait()
        if raw is not None and raw.present():
            current = BaseModel._read_record(tr, bytes(raw), JobSchedule)
            if (current is not None and current.status != JobSchedule.STATUS_DONE
                    and not current.canceled):
                return current.uuid, False
        task.updated_at = str(datetime.datetime.now(datetime.UTC))
        self._put_tx(tr, task, index_list)
        tr[claim_key] = task.get_db_id().encode()
        return task.uuid, True

    def ensure_snapshot_replication_task(self, task: JobSchedule) -> tuple[str, bool]:
        """Create ``task`` (an FN_SNAPSHOT_REPLICATION task) unless its
        snapshot already has one that is neither done nor canceled -- checked
        and written in ONE transaction with the snapshot's claim key, so
        concurrent callers never create two tasks for one snapshot.

        bed bf32 (2026-11-21): two replication workers enqueued the same chain
        ancestor 100 ms apart; each saw no task in its scan and each wrote
        one. The two tasks then ran side by side: one created the landing
        volume while the other deleted it as "half-created", leaving a stale
        registration on the secondaries that later crashed SPDK.

        Returns ``(uuid of the snapshot's active task, whether it is task)``.
        """
        return self._transact(DBController._ensure_snapshot_replication_task_tx,
                              task, JobSchedule.active_indexes(self.kv_store))

    def _finish_sync_resync_tx(self, tr, task_key, lvs_name, seq_limit, result, duration_sec,
                               task_indexes):
        task = BaseModel._read_record(tr, task_key, JobSchedule)
        if task is None:
            return False
        state_key = self._sync_state_key(task.cluster_id, lvs_name)
        state = self._read_sync_state_tx(tr, state_key)
        state["zone_synced_seq"] = max(state["zone_synced_seq"], seq_limit)
        newer = state["last_zone_seq"] > seq_limit
        task.function_params.pop("resync", None)
        task.function_params.pop("converged", None)
        if newer:
            task.status = JobSchedule.STATUS_SUSPENDED
            task.function_result = "a newer zone desync arrived during the catch-up, re-running"
        else:
            task.status = JobSchedule.STATUS_DONE
            task.function_result = result
            task.function_params["duration_sec"] = duration_sec
        task.updated_at = str(datetime.datetime.now(datetime.UTC))
        self._put_tx(tr, task, task_indexes)
        tr[state_key] = json.dumps(state).encode()
        return not newer

    def finish_sync_resync(self, task: JobSchedule, lvs_name: str, seq_limit: int,
                           result: str, duration_sec: float) -> bool:
        """Close a converged catch-up of ``lvs_name``, in ONE transaction with
        the LVS's state key: every zone desync received up to ``seq_limit`` is
        over (the ``synced`` answer was read after it), and ``task`` is DONE -
        unless a zone desync was received after ``seq_limit`` (one that answer
        does not cover): then the task goes back to SUSPENDED for a new run and
        False is returned.

        An event recorded before this commits is seen (its write conflicts
        with this read); one recorded after it finds the task DONE when its
        resync is ensured (ensure_sync_resync_task) and gets a new task.
        """
        done = fdb.transactional(DBController._finish_sync_resync_tx)(
            self, self.kv_store, task.get_db_id().encode(), lvs_name, seq_limit, result,
            duration_sec, JobSchedule.active_indexes(self.kv_store))
        self._resolve_covered_sync_events(task.cluster_id, lvs_name)
        return done

    def get_active_sync_resync_tasks(self, cluster_id: str) -> list[JobSchedule]:
        """Every non-done FN_SYNC_RESYNC task of the cluster, oldest first."""
        return self._active_tasks(cluster_id, JobSchedule.FN_SYNC_RESYNC)

    @staticmethod
    def sync_promote_task_blocks(task: JobSchedule | None) -> bool:
        """Whether ``task`` (the promote task recorded for an LVS) is still in
        progress for the API and for a new promote: neither done nor
        canceled. The runner also sees canceled ones until it has settled them
        (get_active_sync_promote_tasks)."""
        return task is not None and task.status != JobSchedule.STATUS_DONE and not task.canceled

    def _ensure_sync_promote_task_tx(self, tr, task, lvs_names, index_list):
        states = {}
        for lvs_name in lvs_names:
            state_key = self._sync_state_key(task.cluster_id, lvs_name)
            state = self._read_sync_state_tx(tr, state_key)
            if state["promote_task"]:
                current = BaseModel._read_record(tr, state["promote_task"].encode(), JobSchedule)
                if self.sync_promote_task_blocks(current):
                    return current.uuid, False
            states[state_key] = state
        task.updated_at = str(datetime.datetime.now(datetime.UTC))
        self._put_tx(tr, task, index_list)
        for state_key, state in states.items():
            state["promote_task"] = task.get_db_id()
            tr[state_key] = json.dumps(state).encode()
        return task.uuid, True

    def ensure_sync_promote_task(self, task: JobSchedule, lvs_names: list[str]) -> tuple[str, bool]:
        """Create ``task`` (an FN_SYNC_PROMOTE task over ``lvs_names``) unless
        one of those LVS already has a promote task in progress
        (sync_promote_task_blocks) - checked and written in ONE transaction
        with every LVS's state key, so two concurrent promotes never both
        start. Returns ``(uuid of the blocking or new task, whether it is
        ``task``)``."""
        return fdb.transactional(DBController._ensure_sync_promote_task_tx)(
            self, self.kv_store, task, list(lvs_names), JobSchedule.active_indexes(self.kv_store))

    #: ``outcome`` values of finish_sync_promote_task.
    PROMOTE_FAILED = "failed"
    PROMOTE_SUCCEEDED = "succeeded"

    def _finish_sync_promote_task_tx(self, tr, task_key, result, outcome, task_indexes, lvol_indexes):
        task = BaseModel._read_record(tr, task_key, JobSchedule)
        if task is None or task.status == JobSchedule.STATUS_DONE:
            return False
        params = task.function_params
        publish = outcome is not None and not task.canceled
        # Every state key is read (conflict ranges): a replacement task
        # created concurrently makes this retry and see it.
        pointers = [self._read_sync_state_tx(tr, self._sync_state_key(task.cluster_id, lvs_name))["promote_task"]
                    for lvs_name in sorted(params.get("owners") or {})]
        publish = publish and all(p == task.get_db_id() for p in pointers)
        if publish:
            site = params["site"]
            entry = {"task_id": task.uuid, "reason": result}

            def _outcome(v):
                if v.status == LVol.STATUS_DELETED:
                    return False
                failures = dict(v.sync_promote_failures or {})
                if outcome == self.PROMOTE_FAILED:
                    failures[site] = entry
                elif site in failures:
                    del failures[site]
                else:
                    return False
                v.sync_promote_failures = failures
                return True
            for lvol_id in params.get("lvol_ids") or []:
                self._atomic_update_tx(tr, LVol().get_db_id(lvol_id).encode(), LVol, _outcome, lvol_indexes)
        task.status = JobSchedule.STATUS_DONE
        task.function_result = result
        task.updated_at = str(datetime.datetime.now(datetime.UTC))
        self._put_tx(tr, task, task_indexes)
        return True

    def finish_sync_promote_task(self, task: JobSchedule, result: str, outcome: str | None) -> bool:
        """Record the end of promote task ``task`` - DONE with ``result`` - and
        its outcome for the caller, in ONE transaction that reads the task
        and every LVS state key of it fresh:

        - already DONE -> nothing (returns False; a repeat never publishes
          again, so an outcome a caller consumed is not resurrected);
        - ``outcome`` (PROMOTE_FAILED / PROMOTE_SUCCEEDED), the task not
          canceled and still the recorded promote task of each of its LVS ->
          each volume of its ``lvol_ids`` gets ``sync_promote_failures[site] =
          {task_id, reason: result}`` (failed) or loses that entry
          (succeeded; no newer task of that LVS exists, so it is older);
        - canceled, superseded or ``outcome`` None -> no volume is written;
        - the task -> DONE.

        No state shows DONE without the outcomes or the outcomes without DONE;
        an interrupted transaction commits nothing and a retry (the task is
        not DONE) judges everything again. Returns whether it ended the task."""
        return fdb.transactional(DBController._finish_sync_promote_task_tx)(
            self, self.kv_store, task.get_db_id().encode(), result, outcome,
            JobSchedule.active_indexes(self.kv_store), LVol.active_indexes(self.kv_store))

    def consume_sync_promote_failure(self, lvol: LVol, site: str) -> dict | None:
        """Take the unreported failed promote of ``lvol`` to ``site``
        (``{task_id, reason}``) off the FRESH volume record, or None when it
        has none. Field-scoped: of concurrent callers exactly one gets an
        entry."""
        taken: dict = {}

        def _take(v):
            taken.clear()    # atomic_update may replay this on a conflict
            entry = (v.sync_promote_failures or {}).get(site)
            if not entry:
                return False
            taken.update(entry)
            v.sync_promote_failures = {k: e for k, e in v.sync_promote_failures.items() if k != site}
            return True
        if self.atomic_update(lvol, _take) is None:
            return None
        return dict(taken) or None

    def get_sync_promote_task(self, cluster_id: str, lvs_name: str) -> JobSchedule | None:
        """The promote task last recorded for ``lvs_name``, or None."""
        key = self.get_sync_state(cluster_id, lvs_name)["promote_task"]
        if not key:
            return None
        raw = self.kv_store.get(key.encode())
        return JobSchedule().from_dict(json.loads(bytes(raw))) if raw is not None else None

    #: One key per (cluster, site), outside the ``object/`` keyspace, that
    #: serializes the site-level fence of that site (FN_SYNC_SITE_FENCE):
    #:
    #: - ``fence_task`` - db key of its latest fence task
    #:   (ensure_sync_site_fence_task): a new one is refused while that task
    #:   is in progress (sync_promote_task_blocks - neither done nor canceled);
    #: - ``reported`` - the uuid of the last failed fence task whose failure
    #:   a fence call was answered with (consume_sync_site_fence_failure), so
    #:   a failure is reported once.
    _SYNC_SITE_PREFIX = "sync_replication_site/"
    _SYNC_SITE_DEFAULTS: ClassVar[dict] = {"fence_task": "", "reported": ""}

    @staticmethod
    def _sync_site_key(cluster_id, site) -> bytes:
        return f"{DBController._SYNC_SITE_PREFIX}{cluster_id}/{site}".encode()

    @staticmethod
    def _read_sync_site_tx(tr, key) -> dict:
        raw = tr.get(key).wait()
        return {**DBController._SYNC_SITE_DEFAULTS, **(json.loads(bytes(raw)) if raw.present() else {})}

    def _ensure_sync_site_fence_task_tx(self, tr, task, site, index_list):
        key = self._sync_site_key(task.cluster_id, site)
        state = self._read_sync_site_tx(tr, key)
        if state["fence_task"]:
            current = BaseModel._read_record(tr, state["fence_task"].encode(), JobSchedule)
            if self.sync_promote_task_blocks(current):
                return current.uuid, False
        task.updated_at = str(datetime.datetime.now(datetime.UTC))
        self._put_tx(tr, task, index_list)
        state["fence_task"] = task.get_db_id()
        tr[key] = json.dumps(state).encode()
        return task.uuid, True

    def ensure_sync_site_fence_task(self, task: JobSchedule, site: str) -> tuple[str, bool]:
        """Create ``task`` (an FN_SYNC_SITE_FENCE task for ``site``) unless the
        site already has a fence task in progress - checked and written in
        ONE transaction with the site's key, so concurrent fence calls never
        create two. Returns ``(uuid of the in-progress or new task, whether it
        is ``task``)``."""
        return fdb.transactional(DBController._ensure_sync_site_fence_task_tx)(
            self, self.kv_store, task, site, JobSchedule.active_indexes(self.kv_store))

    def get_sync_site_fence_task(self, cluster_id: str, site: str) -> JobSchedule | None:
        """The fence task last recorded for ``site``, or None."""
        raw = self.kv_store.get(self._sync_site_key(cluster_id, site))
        key = {**self._SYNC_SITE_DEFAULTS, **(json.loads(bytes(raw)) if raw else {})}["fence_task"]
        if not key:
            return None
        raw = self.kv_store.get(key.encode())
        return JobSchedule().from_dict(json.loads(bytes(raw))) if raw is not None else None

    def _consume_sync_site_fence_failure_tx(self, tr, key):
        state = self._read_sync_site_tx(tr, key)
        if not state["fence_task"]:
            return None
        task = BaseModel._read_record(tr, state["fence_task"].encode(), JobSchedule)
        if (task is None or task.status != JobSchedule.STATUS_DONE
                or task.function_params.get("fenced") or state["reported"] == task.uuid):
            return None
        state["reported"] = task.uuid
        tr[key] = json.dumps(state).encode()
        return {"task_id": task.uuid, "reason": task.function_result}

    def consume_sync_site_fence_failure(self, cluster_id: str, site: str) -> dict | None:
        """Take the unreported failure of ``site``'s latest fence task
        (``{task_id, reason}``): the task ended without fencing the site
        (failed, canceled, given up) and no call was answered with it yet.
        None otherwise. One transaction on the site's key: of concurrent
        callers exactly one gets it."""
        return fdb.transactional(DBController._consume_sync_site_fence_failure_tx)(
            self, self.kv_store, self._sync_site_key(cluster_id, site))

    def get_active_sync_site_fence_tasks(self, cluster_id: str) -> list[JobSchedule]:
        """Every FN_SYNC_SITE_FENCE task of the cluster that is not done,
        oldest first - canceled ones included."""
        return self._active_tasks(cluster_id, JobSchedule.FN_SYNC_SITE_FENCE)

    def get_active_sync_promote_tasks(self, cluster_id: str) -> list[JobSchedule]:
        """Every FN_SYNC_PROMOTE task of the cluster that is not done, oldest
        first - canceled ones included: the runner still has to settle the
        leadership moves they own."""
        return self._active_tasks(cluster_id, JobSchedule.FN_SYNC_PROMOTE)

    def _lvols_of_node_tx(self, tr, node_id) -> list[LVol]:
        """The volumes whose ``node_id`` is ``node_id``, read in ``tr`` WITH
        conflict ranges: a volume written by a concurrent transaction (its
        index entry, or its record when the index is not ready) makes ``tr``
        retry."""
        idx = indices.get_index(LVol, 'node_id')
        if self.index_state(LVol, idx) == indices.STATE_READY:
            ids = [idx.entry_id(LVol, bytes(key), bytes(value))
                   for key, value in tr.get_range_startswith(idx.prefix(LVol, (node_id,)))]
            out = []
            for lvol_id in ids:
                lvol = BaseModel._read_record(tr, LVol().get_db_id(lvol_id).encode(), LVol)
                if lvol is not None:
                    out.append(lvol)
            return out
        return [lvol for lvol in LVol().read_from_db(tr, id=" ") if lvol.node_id == node_id]

    def _begin_sync_promote_moves_tx(self, tr, task_key, cluster_id, moves, target_site, check,
                                     node_indexes, task_indexes, now):
        from simplyblock_core import storage_node_ops
        task = BaseModel._read_record(tr, task_key, JobSchedule)
        if task is None or task.status == JobSchedule.STATUS_DONE or task.canceled:
            return ["the promote task is no longer active"]
        cluster = BaseModel._read_record(tr, Cluster().get_db_id(cluster_id).encode(), Cluster)
        if cluster is None:
            return [f"cluster {cluster_id} not found"]
        problems: list[str] = []
        owners = {}
        for lvs_name, (owner_id, expect) in sorted(moves.items()):
            holder = self._lvstore_lock_holder_tx(
                tr, cluster_id, storage_node_ops._grant_lock_name(lvs_name), now)
            if holder:
                problems.append(f"LVS {lvs_name}: a leadership grant is in progress ({holder})")
                continue
            owner = BaseModel._read_record(tr, StorageNode().get_db_id(owner_id).encode(), StorageNode)
            if owner is None:
                problems.append(f"LVS {lvs_name}: owner {owner_id} not found")
                continue
            problems += check(cluster, owner, self._lvols_of_node_tx(tr, owner_id), expect)
            owners[lvs_name] = owner
        if problems:
            return problems
        moving = storage_node_ops.lvs_moving_value(target_site)
        for owner in owners.values():
            self._atomic_update_tx(tr, owner.get_db_id().encode(), StorageNode,
                                   lambda n: setattr(n, "lvs_active_site", moving), node_indexes)
        # Merged: an LVS a resumed pass marked earlier (not re-marked now)
        # keeps its entry, so a failure still undoes its marker directly.
        task.function_params["moves"] = {**(task.function_params.get("moves") or {}),
                                         **{lvs_name: expect for lvs_name, (_, expect) in moves.items()}}
        task.updated_at = str(datetime.datetime.now(datetime.UTC))
        self._put_tx(tr, task, task_indexes)
        return []

    def begin_sync_promote_moves(self, task: JobSchedule, moves: dict[str, tuple[str, str]],
                                 target_site: str, check) -> list[str]:
        """The DB side of a sync promote, in ONE transaction and without any
        RPC: re-check what the promote requires and mark every LVS of
        ``moves`` (``{lvs: (owner id, lvs_active_site expected now)}``) as
        moving to ``target_site``.

        Read in the transaction: the task (still active), the cluster, each
        LVS's grant lock (a leadership grant holding it refuses the move, one
        acquiring it later sees the marker - storage_node_ops._lvs_grant_lock),
        each owner and each owner's volumes (with conflict ranges, so a
        concurrent volume create or clone makes this retry and be judged).
        ``check(cluster, owner, volumes, expect)`` returns the problems of one
        LVS (a pure function: it may run several times). With none at all,
        every owner's ``lvs_active_site`` becomes ``moving:<target_site>`` and
        the task records ``moves`` (``{lvs: expect}``, the journal its
        clean-up restores from; merged into the entries it already holds) - in
        the same transaction.
        Returns the problems; nothing is written when there are any."""
        return fdb.transactional(DBController._begin_sync_promote_moves_tx)(
            self, self.kv_store, task.get_db_id().encode(), task.cluster_id, dict(moves),
            target_site, check, StorageNode.active_indexes(self.kv_store),
            JobSchedule.active_indexes(self.kv_store), int(time.time()))

    def _clear_lost_site_tx(self, tr, cluster_id, lost_site, allowed_states, node_ids, check,
                            cluster_indexes):
        cluster_key = Cluster().get_db_id(cluster_id).encode()
        cluster = BaseModel._read_record(tr, cluster_key, Cluster)
        if cluster is None:
            return [f"cluster {cluster_id} not found"]
        if cluster.lost_site != lost_site or cluster.lost_site_state not in allowed_states:
            return [(f"lost site is {cluster.lost_site!r} ({cluster.lost_site_state!r}), expected "
                     f"{lost_site!r} in {sorted(allowed_states)}")]
        nodes = []
        for node_id in node_ids:
            node = BaseModel._read_record(tr, StorageNode().get_db_id(node_id).encode(), StorageNode)
            if node is not None:
                nodes.append(node)
        problems = check(cluster, nodes)
        if problems:
            return problems

        def _clear(c):
            c.lost_site = ""
            c.lost_site_state = ""
        self._atomic_update_tx(tr, cluster_key, Cluster, _clear, cluster_indexes)
        return []

    def clear_lost_site(self, cluster_id: str, lost_site: str, allowed_states, node_ids, check) -> list[str]:
        """The last step of a sync-replication site return, in ONE transaction:
        the cluster still records ``lost_site`` in one of ``allowed_states``,
        and ``check(cluster, nodes)`` - a pure function over the records of
        ``node_ids`` read in the same transaction - finds nothing; then
        ``lost_site`` / ``lost_site_state`` are cleared. A node or device that
        failed since the caller's own checks makes it refuse. Returns the
        problems; nothing is written when there are any."""
        return fdb.transactional(DBController._clear_lost_site_tx)(
            self, self.kv_store, cluster_id, lost_site, tuple(allowed_states), list(node_ids), check,
            Cluster.active_indexes(self.kv_store))

    def get_job_tasks(self, cluster_id: str, reverse: bool = True, limit: int = 0, *, source=None) -> list[JobSchedule]:
        if source is not None:
            ret = [t for t in source if t.cluster_id == cluster_id]
        else:
            ret = JobSchedule().read_from_db(self.kv_store, id=cluster_id, reverse=reverse, limit=limit)
        return sorted(ret, key=lambda x: x.date)

    def get_job_tasks_by_function(self, cluster_id: str, function_name: str) -> list[JobSchedule]:
        """One cluster's tasks of a single function, all statuses, date-ordered,
        through the (cluster_id, function_name, status) index -- a scoped range
        read rather than get_job_tasks' scan of the whole never-pruned task
        table. The replication-status reads only ever need snapshot_replication
        and replication_final tasks, so scanning every other function's history
        to find them was pure overhead (2026-10-03).
        """
        return sorted(
            self.query(JobSchedule, 'cluster_id+function_name+status',
                       cluster_id, function_name),
            key=lambda x: x.date)

    def get_replication_tasks_for_snapshot(self, snapshot_id: str) -> list[JobSchedule]:
        """The snapshot_replication task(s) that ship one snapshot, through the
        repl_snapshot_id index -- a point/range read instead of walking the
        cluster's never-pruned task table to find the one task per snapshot. The
        relationship is 1:1 in steady state; a list tolerates a re-queued retry
        reusing the snapshot_id.
        """
        return sorted(
            self.query(JobSchedule, 'repl_snapshot_id', snapshot_id),
            key=lambda x: x.date)


    def get_active_migration_tasks(self, cluster_id: str) -> list[JobSchedule]:
        """Return all non-done FN_LVOL_MIG tasks for the given cluster."""
        return self._active_tasks(cluster_id, JobSchedule.FN_LVOL_MIG)

    def get_active_device_migration_tasks(self, cluster_id: str) -> list[JobSchedule]:
        """Every non-done FN_DEV_MIG, FN_NEW_DEV_MIG and FN_FAILED_DEV_MIG task
        of the cluster, oldest first. Canceled tasks are included: a canceled
        started migration still holds its result on the node until its runner
        closes the task."""
        return sorted(
            (task for function_name in (JobSchedule.FN_DEV_MIG, JobSchedule.FN_NEW_DEV_MIG,
                                        JobSchedule.FN_FAILED_DEV_MIG)
             for task in self._active_tasks(cluster_id, function_name)),
            key=lambda x: x.date)

    def _active_tasks(self, cluster_id: str, function_name: str) -> list[JobSchedule]:
        """Tasks of one kind that have not finished.

        The index covers (cluster, function, status); "not done" is not an
        equality, so it stays an in-memory filter over the one function's tasks
        rather than over the whole (never-pruned) table.
        """
        return sorted(
            (task for task in self.query(JobSchedule, 'cluster_id+function_name+status',
                                         cluster_id, function_name)
             if task.status != JobSchedule.STATUS_DONE),
            key=lambda x: x.date)

    def get_task_by_id(self, task_id: str) -> JobSchedule:
        task = self.query_one(JobSchedule, 'uuid', task_id)
        if task is None:
            raise KeyError(f'Task {task_id} not found')
        return task

    def get_snapshots_by_node_id(self, node_id: str) -> list[SnapShot]:
        return sorted(self.query(SnapShot, 'lvol_node_id', node_id),
                      key=lambda x: x.create_dt)

    def get_snapshots_by_pool_id(self, pool_id: str, *, source=None) -> list[SnapShot]:
        # `source` is an in-memory watch batch; see get_storage_nodes_by_cluster_id.
        snaps = ([s for s in source if s.pool_uuid == pool_id] if source is not None
                 else self.query(SnapShot, 'pool_uuid', pool_id))
        return sorted(snaps, key=lambda x: x.create_dt)

    def get_snapshots_by_lvol_id(self, lvol_id: str) -> list[SnapShot]:
        return self.query(SnapShot, 'lvol_uuid', lvol_id)

    def get_snode_size(self, node_id: str) -> int:
        snode = self.get_storage_node_by_id(node_id)
        return sum(dev.size for dev in snode.nvme_devices)

    def get_jm_device_by_id(self, jm_id: str) -> JMDevice:
        device = single_or_none(
            node.jm_device
            for node in self.query(
                StorageNode, 'device_id', jm_id, StorageNode.DEVICE_KIND_JM)
            if node.jm_device
        )
        if device is None:
            raise KeyError(f'JMDevice {jm_id} not found')
        return device

    def get_primary_storage_nodes_by_cluster_id(self, cluster_id: str) -> list[StorageNode]:
        return sorted(
            (node for node in self.query(StorageNode, 'cluster_id', cluster_id)
             if not node.is_secondary_node),
            key=lambda x: x.create_dt)

    def get_primary_storage_nodes_by_secondary_node_id(self, node_id: str) -> list[StorageNode]:
        return sorted(
            (node for node in self.query(StorageNode, 'failover_for', node_id)
             if node.lvstore),
            key=lambda x: x.create_dt)

    def get_qos(self, cluster_id: str | None = None) -> list[QOSClass]:
        classes = (self.query(QOSClass, 'cluster_id', cluster_id) if cluster_id
                   else QOSClass().read_from_db(self.kv_store))
        return sorted(classes, key=lambda x: x.class_id)

    def get_migrations(self, cluster_id: str | None = None) -> list[LVolMigration]:
        """Return all LVolMigration records, optionally filtered by cluster."""
        prefix = cluster_id if cluster_id else " "
        return LVolMigration().read_from_db(self.kv_store, id=prefix)

    def get_migration_by_id(self, migration_id: str) -> LVolMigration:
        migration = self.query_one(LVolMigration, 'uuid', migration_id.split('/')[-1])
        if migration is None:
            raise KeyError(f'LVolMigration {migration_id} not found')
        return migration

    def get_migration_by_lvol_id(self, lvol_id: str) -> LVolMigration | None:
        return single_or_none(
            m for m in self.query(LVolMigration, 'lvol_id', lvol_id) if m.is_active()
        )

    def get_migration_groups(self, cluster_id: str | None = None) -> list[LVolMigrationGroup]:
        """Return all LVolMigrationGroup records, optionally filtered by cluster."""
        prefix = cluster_id if cluster_id else " "
        return LVolMigrationGroup().read_from_db(self.kv_store, id=prefix)

    def get_migration_group_by_id(self, group_id: str) -> LVolMigrationGroup:
        group = self.query_one(LVolMigrationGroup, 'uuid', group_id.split('/')[-1])
        if group is None:
            raise KeyError(f'LVolMigrationGroup {group_id} not found')
        return group

    def get_active_batch_migration_tasks(self, cluster_id: str) -> list[JobSchedule]:
        """Return all non-done FN_LVOL_BATCH_MIG tasks for the given cluster."""
        return self._active_tasks(cluster_id, JobSchedule.FN_LVOL_BATCH_MIG)

    def get_lvol_del_lock(self, node_id: str) -> NodeLVolDelLock | None:
        return single_or_none(NodeLVolDelLock().read_from_db(self.kv_store, id=node_id))

    def get_backup_chain_lock(self, snapshot_id: str) -> BackupChainLock | None:
        return single_or_none(BackupChainLock().read_from_db(self.kv_store, id=snapshot_id))

    def _acquire_backup_chain_locks_tx(self, tr, snapshot_ids, requested_snapshot_id, lvol_id):
        import time

        existing_lock = None
        keys = []
        for snapshot_id in snapshot_ids:
            lock = BackupChainLock()
            lock.uuid = snapshot_id
            lock.snapshot_id = snapshot_id
            key = lock.get_db_id().encode()
            keys.append((key, lock))
            raw = tr.get(key).wait()
            if raw.present():
                existing_lock = BackupChainLock().from_dict(json.loads(raw))
                break

        if existing_lock is not None:
            return False, existing_lock

        # The lock only protects the enqueue window; wall-clock time is sufficient here.
        now = int(time.time())

        for key, lock in keys:
            lock.requested_snapshot_id = requested_snapshot_id
            lock.lvol_id = lvol_id
            lock.created_at = now
            tr[key] = json.dumps(lock.to_dict(unwrap_secrets=True)).encode()

        return True, None

    def acquire_backup_chain_locks(self, snapshot_ids, requested_snapshot_id, lvol_id):
        if not self.kv_store or not snapshot_ids:
            return True, None
        ordered_snapshot_ids = sorted(set(snapshot_ids))
        transactional = fdb.transactional(DBController._acquire_backup_chain_locks_tx)
        return transactional(self, self.kv_store, ordered_snapshot_ids, requested_snapshot_id, lvol_id)

    def _release_backup_chain_locks_tx(self, tr, snapshot_ids):
        for snapshot_id in snapshot_ids:
            lock = BackupChainLock()
            lock.uuid = snapshot_id
            lock.snapshot_id = snapshot_id
            del tr[lock.get_db_id().encode()]

    def release_backup_chain_locks(self, snapshot_ids):
        if not self.kv_store or not snapshot_ids:
            return
        ordered_snapshot_ids = sorted(set(snapshot_ids))
        transactional = fdb.transactional(DBController._release_backup_chain_locks_tx)
        transactional(self, self.kv_store, ordered_snapshot_ids)

    # ---- Backup chain operation guard (Single FDB Transaction) ----
    #
    # Mutual exclusion between a delete, a merge and a restore on the same
    # volume's backup chain. Unlike acquire_backup_chain_locks above (which
    # only protects the creation-time enqueue window), this guards the whole
    # of a destructive operation -- but it does so WITHOUT holding anything
    # open: the chain is bounded (constants.BACKUP_MAX_CHAIN_LENGTH), so
    # reading every sibling and flipping the target(s) fits in one
    # transaction, and FDB's serializable isolation is what makes two
    # concurrent claims over the same chain mutually exclusive (see
    # simplyblock_core/AGENTS.md: a critical section that fits in one
    # transaction needs no separate lock, distributed or otherwise). The
    # status this writes -- MERGING or DELETING -- IS the lock for everything
    # after the claim: every other caller refuses to touch a chain holding
    # either, which is what makes a long-running merge/delete task safe
    # without this transaction, or anything else, staying open for its
    # duration.

    def _claim_backup_chain_op_tx(self, tr, lvol_id, target_ids, new_status):
        idx = indices.get_index(Backup, 'lvol_id')
        sibling_ids = [
            idx.entry_id(Backup, bytes(key), bytes(value))
            for key, value in tr.get_range_startswith(idx.prefix(Backup, (lvol_id,)))
        ]
        # Keyed by the bare uuid, not get_id(): every caller holds a Backup's
        # uuid, never its "<cluster_id>/<uuid>" composite id, and a chain
        # never spans clusters -- so the uuid alone is already unambiguous
        # within one lvol_id's siblings.
        siblings = {}
        for sibling_id in sibling_ids:
            rows = Backup().read_from_db(tr, id=sibling_id)
            if rows:
                siblings[rows[0].uuid] = rows[0]

        target_set = set(target_ids)
        # A sibling already MERGING/DELETING blocks the claim UNLESS it is one
        # of this call's own targets AND already sitting in new_status: that
        # is what makes resuming an interrupted delete/merge (the caller is
        # retrying, not racing itself) safe. A target held in the OTHER
        # status -- claimed by a genuinely different operation -- still
        # blocks, same as any other sibling.
        blocking = next((b for b in siblings.values()
                         if b.status in (Backup.STATUS_MERGING, Backup.STATUS_DELETING)
                         and not (b.uuid in target_set and b.status == new_status)), None)
        if blocking is not None:
            return False, f"backup {blocking.uuid} of this chain is already {blocking.status}"

        restore_idx = indices.get_index(JobSchedule, 'restore_chain_s3_id')
        for backup in siblings.values():
            restoring = any(True for _ in tr.get_range_startswith(
                restore_idx.prefix(JobSchedule, (backup.s3_id,)), limit=1))
            if restoring:
                return False, f"backup {backup.uuid} is being read by an active restore"

        missing = [t for t in target_ids if t not in siblings]
        if missing:
            return False, (f"backup(s) {', '.join(missing)} not found in volume "
                           f"{lvol_id}'s chain")

        # A direct delete (new_status DELETING) must have no live dependent,
        # checked here -- inside the same transaction that reads every
        # sibling and claims the target(s) -- rather than by a caller's
        # earlier, non-transactional read. Without this, a concurrent
        # backup_lvol can pick a target as its new prev_backup_id between
        # that earlier read and this claim committing, and the claim would
        # go on to delete data the new backup's chain now depends on. A
        # STATUS_MERGING claim is exempt: it WANTS a live dependent -- that
        # dependent is the backup the target is being folded into. Mirrors
        # chain.SuccessorIndex.live_successor_of's rule (a FAILED dependent
        # was never restorable and protects nothing) without importing the
        # controllers layer from here.
        if new_status == Backup.STATUS_DELETING:
            for target_id in target_ids:
                dependent = next(
                    (b for b in siblings.values()
                     if b.prev_backup_id == target_id
                     and b.uuid not in target_set
                     and b.status != Backup.STATUS_FAILED),
                    None)
                if dependent is not None:
                    return False, (
                        f"backup {target_id} now has a live dependent "
                        f"{dependent.uuid}; it cannot be deleted directly")

        index_list = Backup.active_indexes(tr)
        for target_id in target_ids:
            target = siblings[target_id]
            if target.status == Backup.STATUS_BROKEN:
                # Terminal: its data is already confirmed gone, and only the
                # retire step moves it out of BROKEN. Resetting it back to
                # new_status (DELETING) here would re-enter the S3-delete
                # branch for data that is not there any more -- harmless only
                # because delete_data_objects happens to be idempotent, which
                # this claim's own contract never relied on (F9 of
                # docs/reviews/backup-deletion-review-round3.md).
                continue
            old_keys = BaseModel.index_keys(Backup, index_list, target)
            target.status = new_status
            target.updated_at = str(datetime.datetime.now(datetime.UTC))
            if index_list:
                BaseModel._apply_index_diff(tr, Backup, index_list, old_keys, target)
            tr[target.get_db_id().encode()] = json.dumps(target.to_dict(unwrap_secrets=True)).encode()
            scope = target.watch_scope()
            tr.add(watches.watch_index_rollup_key(Backup, scope), watches.ONE_LE64)
            tr.add(watches.watch_index_version_key(Backup, scope, target.get_id()), watches.ONE_LE64)

        return True, None

    def claim_backup_chain_op(self, lvol_id, target_ids, new_status):
        """Atomically claim one or more backups of ``lvol_id``'s chain (named
        by their bare ``uuid``, not ``get_id()``) for a destructive operation
        (merge or delete).

        Refuses, as ``(False, reason)``, if any backup of the chain is already
        ``MERGING``/``DELETING`` under a status other than ``new_status`` --
        whether or not it is one of ``target_ids`` -- or if any backup in the
        chain (target or not) is named by an active restore's own chain
        (``JobSchedule.restore_chain_s3_id``). For ``new_status=STATUS_DELETING``
        (a direct delete, never a merge), also refuses if any target now has a
        live dependent outside ``target_ids`` -- checked fresh, in this same
        transaction, immediately before claiming, which is what closes the gap
        a caller's own earlier, non-transactional dependents check leaves open
        (a target claimed here, directly deleting its data, destroys a backup
        a concurrently-created dependent needs). A FAILED dependent does not
        count: it was never restorable. On success, every id in ``target_ids``
        is flipped to ``new_status`` and ``(True, None)`` is returned.

        Idempotent by design, not exclusive between identical claims: a target
        already in ``new_status`` -- this call resuming one that claimed it
        but did not finish queuing the task that follows -- does not block
        itself. Two callers racing to claim the very same ids at once can
        therefore BOTH succeed (one commits, the other retries on conflict,
        re-reads the now-already-``new_status`` targets, and finds nothing of
        its own to object to) -- what this guarantees is that no OTHER,
        genuinely different claim can interleave with either, not that only
        one of two identical ones wins. Callers rely on idempotency further
        downstream (``manifest.mark_deleting`` is a no-op if already marked)
        to make a repeat claim of the same ids harmless rather than merely
        admitted. Called from task execution, not admission
        (``tasks_runner_backup._run_backup_delete``/``_run_backup_delete_chain``;
        F2/F3 of docs/reviews/backup-deletion-review-round3.md) -- a task's own
        retry/resume cycle is exactly the repeat caller this idempotency is
        for, since ``ensure_backup_delete_task`` already guarantees only one
        task is ever open per chain.

        Assumes ``Backup``'s ``lvol_id`` index is ready, which it already is in
        any deployment old enough to run this: an index still ``building`` would
        make this read incomplete rather than merely slow, so this does not fall
        back to a scan the way a read through ``query()`` would.
        """
        if not self.kv_store or not target_ids:
            return False, "No DB connection" if not self.kv_store else "No targets given"
        transactional = fdb.transactional(DBController._claim_backup_chain_op_tx)
        return transactional(self, self.kv_store, lvol_id, list(target_ids), new_status)

    # backup_delete_task/<cluster_id>/<lvol_id> -> db key of the lvol's open
    # FN_BACKUP_DELETE/FN_BACKUP_DELETE_CHAIN task, whichever was admitted
    # first. Read and written in the transaction that creates the task, the
    # same shape _repl_snap_task_key/_ensure_snapshot_replication_task_tx uses
    # for a snapshot's replication task (bed bf32 2026-11-21) -- what makes
    # admission exclusive per chain instead of the scan-then-write race
    # add_backup_delete_task/add_backup_delete_chain_task used to run (F2/F3
    # of docs/reviews/backup-deletion-review-round3.md).
    BACKUP_DELETE_TASK_PREFIX = "backup_delete_task"

    def _backup_delete_task_key(self, cluster_id, lvol_id):
        return f"{self.BACKUP_DELETE_TASK_PREFIX}/{cluster_id}/{lvol_id}".encode()

    def _ensure_backup_delete_task_tx(self, tr, task, lvol_id, index_list):
        claim_key = self._backup_delete_task_key(task.cluster_id, lvol_id)
        raw = tr.get(claim_key).wait()
        if raw is not None and raw.present():
            current = BaseModel._read_record(tr, bytes(raw), JobSchedule)
            if (current is not None and current.status != JobSchedule.STATUS_DONE
                    and not current.canceled):
                return current.uuid, False
        task.updated_at = str(datetime.datetime.now(datetime.UTC))
        self._put_tx(tr, task, index_list)
        tr[claim_key] = task.get_db_id().encode()
        return task.uuid, True

    def ensure_backup_delete_task(self, task: JobSchedule, lvol_id: str) -> tuple[str, bool]:
        """Create ``task`` (an FN_BACKUP_DELETE or FN_BACKUP_DELETE_CHAIN task)
        unless ``lvol_id``'s chain already has one that is neither done nor
        canceled -- checked and written in ONE transaction with the chain's
        claim key, so admission is exclusive per chain: whichever of a
        single-backup delete and a whole-chain delete is requested first for a
        given ``lvol_id`` wins, and the other is refused ("chain busy") rather
        than racing it or preempting it the way
        ``add_backup_delete_chain_task`` used to (F2/F3 of
        docs/reviews/backup-deletion-review-round3.md). The two task types
        share one claim key per ``lvol_id``, not one each, which is what makes
        them mutually exclusive rather than independently deduped.

        Returns ``(uuid of the chain's active task, whether it is task)``.
        """
        return self._transact(DBController._ensure_backup_delete_task_tx,
                              task, lvol_id, JobSchedule.active_indexes(self.kv_store))

    def _create_backup_restore_task_tx(self, tr, source_lvol_id, cluster_id, node_id,
                                       function_params, max_retry, task_uuid, task_date):
        idx = indices.get_index(Backup, 'lvol_id')
        sibling_ids = [
            idx.entry_id(Backup, bytes(key), bytes(value))
            for key, value in tr.get_range_startswith(idx.prefix(Backup, (source_lvol_id,)))
        ]
        for sibling_id in sibling_ids:
            rows = Backup().read_from_db(tr, id=sibling_id)
            if rows and rows[0].status in (Backup.STATUS_MERGING, Backup.STATUS_DELETING):
                return None, f"backup {rows[0].uuid} of this chain is {rows[0].status}"

        task_obj = JobSchedule()
        task_obj.uuid = task_uuid
        task_obj.cluster_id = cluster_id
        task_obj.node_id = node_id
        task_obj.date = task_date
        task_obj.function_name = JobSchedule.FN_BACKUP_RESTORE
        task_obj.function_params = function_params
        task_obj.max_retry = max_retry
        task_obj.status = JobSchedule.STATUS_NEW

        index_list = JobSchedule.active_indexes(tr)
        if index_list:
            BaseModel._apply_index_diff(
                tr, JobSchedule, index_list, BaseModel.index_keys(JobSchedule, index_list, None),
                task_obj)
        tr[task_obj.get_db_id().encode()] = json.dumps(task_obj.to_dict(unwrap_secrets=True)).encode()
        scope = task_obj.watch_scope()
        tr.add(watches.watch_index_rollup_key(JobSchedule, scope), watches.ONE_LE64)
        tr.add(watches.watch_index_version_key(JobSchedule, scope, task_obj.get_id()), watches.ONE_LE64)

        return task_obj, None

    def create_backup_restore_task_if_chain_clear(self, source_lvol_id, cluster_id, node_id,
                                                   function_params, max_retry):
        """Create the FN_BACKUP_RESTORE task that drives a restore, atomically
        with checking that no backup of ``source_lvol_id``'s chain is already
        ``MERGING``/``DELETING``.

        Joining the check and the task's creation in one transaction is what
        closes the gap a plain ``chain.require_restorable()`` followed by a
        separate ``write_to_db()`` would leave open: without it, a delete or
        merge could claim the chain (``claim_backup_chain_op``) in between,
        and this task would start reading objects that operation is about to
        remove. The task itself, once created, is what ``claim_backup_chain_op``
        then sees (via the ``restore_chain_s3_id`` index) and refuses to let a
        later delete or merge touch -- see that method and the index's
        declaration on ``JobSchedule``.

        Returns ``(task, None)`` on success, or ``(None, reason)`` if refused.
        """
        if not self.kv_store:
            return None, "No DB connection"
        task_uuid = str(uuid.uuid4())
        task_date = int(time.time())
        transactional = fdb.transactional(DBController._create_backup_restore_task_tx)
        return transactional(self, self.kv_store, source_lvol_id, cluster_id, node_id,
                             function_params, max_retry, task_uuid, task_date)

    # ---- Per-lvstore snapshot-mutation lock (Single FDB Transaction) ----

    def _try_acquire_lvstore_lock_tx(self, tr, cluster_id, lvs_name, owner, now, ttl):
        lock = LVStoreMutationLock()
        lock.cluster_id = cluster_id
        lock.lvs_name = lvs_name
        key = lock.get_db_id().encode()
        raw = tr.get(key).wait()
        if raw.present():
            existing = LVStoreMutationLock().from_dict(json.loads(raw))
            fresh = (now - existing.heartbeat_at) <= ttl
            if existing.owner and existing.owner != owner and fresh:
                return False, existing.owner
            # Stale (holder presumed dead) or already ours: (re)take it.
            lock.acquired_at = existing.acquired_at if existing.owner == owner else now
        else:
            lock.acquired_at = now
        lock.owner = owner
        lock.heartbeat_at = now
        tr[key] = json.dumps(lock.to_dict()).encode()
        return True, None

    def acquire_lvstore_lock(self, cluster_id, lvs_name, owner):
        """Atomically acquire the per-lvstore snapshot-mutation lock.

        Returns (True, None) if ``owner`` now holds the lock (newly acquired,
        reclaimed from a dead holder whose heartbeat went stale, or already held
        by this owner), or (False, current_owner) if a live holder owns it."""
        if not self.kv_store:
            return False, "No DB connection"
        now = int(time.time())
        ttl = constants.LVSTORE_MUTATION_LOCK_TTL_SEC
        transactional = fdb.transactional(DBController._try_acquire_lvstore_lock_tx)
        return transactional(self, self.kv_store, cluster_id, lvs_name, owner, now, ttl)

    def _refresh_lvstore_lock_tx(self, tr, cluster_id, lvs_name, owner, now):
        lock = LVStoreMutationLock()
        lock.cluster_id = cluster_id
        lock.lvs_name = lvs_name
        key = lock.get_db_id().encode()
        raw = tr.get(key).wait()
        if not raw.present():
            return False
        existing = LVStoreMutationLock().from_dict(json.loads(raw))
        if existing.owner != owner:
            return False  # lost the lock (reclaimed by someone else)
        existing.heartbeat_at = now
        tr[key] = json.dumps(existing.to_dict()).encode()
        return True

    def refresh_lvstore_lock(self, cluster_id, lvs_name, owner):
        """Heartbeat the lock so a slow create→register section isn't reclaimed.
        Returns True if still held by ``owner``, False if it was lost."""
        if not self.kv_store:
            return False
        now = int(time.time())
        transactional = fdb.transactional(DBController._refresh_lvstore_lock_tx)
        return transactional(self, self.kv_store, cluster_id, lvs_name, owner, now)

    def _release_lvstore_lock_tx(self, tr, cluster_id, lvs_name, owner):
        lock = LVStoreMutationLock()
        lock.cluster_id = cluster_id
        lock.lvs_name = lvs_name
        key = lock.get_db_id().encode()
        raw = tr.get(key).wait()
        if not raw.present():
            return
        existing = LVStoreMutationLock().from_dict(json.loads(raw))
        if existing.owner == owner:
            del tr[key]

    def release_lvstore_lock(self, cluster_id, lvs_name, owner):
        """Release the lock only if still owned by ``owner`` (owner-scoped, so a
        late release never deletes a lock another holder has since reclaimed)."""
        if not self.kv_store:
            return
        transactional = fdb.transactional(DBController._release_lvstore_lock_tx)
        transactional(self, self.kv_store, cluster_id, lvs_name, owner)

    def _lvstore_lock_holder_tx(self, tr, cluster_id, lvs_name, now):
        """The live holder of the per-lvstore lock ``lvs_name`` read in ``tr``,
        or "" when it is free (absent, or its heartbeat went stale). Reading it
        inside a caller's transaction makes that transaction conflict with a
        concurrent acquire."""
        lock = LVStoreMutationLock()
        lock.cluster_id = cluster_id
        lock.lvs_name = lvs_name
        raw = tr.get(lock.get_db_id().encode()).wait()
        if not raw.present():
            return ""
        existing = LVStoreMutationLock().from_dict(json.loads(raw))
        if (now - existing.heartbeat_at) > constants.LVSTORE_MUTATION_LOCK_TTL_SEC:
            return ""
        return existing.owner

    def watch_lvstore_lock(self, cluster_id, lvs_name):
        """Return an FDB watch future that fires when the lock key changes
        (release, reclaim, heartbeat), or None when no DB connection exists.

        Lets lock waiters block on the actual release instead of sleeping a
        fixed poll interval: the future's ``is_ready()`` is a local check (no
        FDB round-trip), so waiters can spin on it cheaply and re-attempt the
        acquire the moment the holder releases."""
        if not self.kv_store:
            return None
        lock = LVStoreMutationLock()
        lock.cluster_id = cluster_id
        lock.lvs_name = lvs_name
        key = lock.get_db_id().encode()
        tr = self.kv_store.create_transaction()
        watch = tr.watch(key)
        tr.commit().wait()
        return watch

    # ---- Node-add port reservation (Single FDB Transaction) ----

    def _reserve_next_nvmf_port_tx(self, tr, cluster_id, base_port, node_used, owner, now, slot=""):
        used = set(node_used)
        held = None
        # Read this cluster's reservations transactionally so concurrent
        # reservers conflict-retry instead of picking the same port. Drop
        # stale ones (abandoned by a crashed add) in the same transaction.
        for res in PortReservation().read_from_db(tr, id=cluster_id):
            if res.cluster_id != cluster_id:
                continue
            if slot and res.slot == slot:
                if res.port in used:
                    # A node record took the port since: the reservation has
                    # done its work and this slot needs a new one.
                    del tr[res.get_db_id().encode()]
                elif held is None:
                    # An earlier attempt for this slot. The record still being
                    # here means nobody else was handed the port, however old
                    # it is, so it is not aged out.
                    held = res
                else:
                    # A second reservation for this slot. One slot holds one
                    # port, so this one frees its port instead of keeping it
                    # out of the pool under a name that will never ask for it.
                    del tr[res.get_db_id().encode()]
                continue
            if res.expired(now):
                del tr[res.get_db_id().encode()]
                continue
            used.add(res.port)
        if held is not None:
            port = held.port
        else:
            port = base_port
            while port in used:
                port += 1
        res = PortReservation()
        res.cluster_id = cluster_id
        res.port = port
        res.owner = owner
        res.created_at = now
        res.slot = slot
        tr[res.get_db_id().encode()] = json.dumps(res.to_dict()).encode()
        return port

    def reserve_cluster_nvmf_port(self, cluster_id, owner, slot=""):
        """Atomically allocate and reserve the next free NVMe-oF port for a
        node being added. The reservation makes the chosen port visible to
        concurrent allocators until the node record itself is persisted (after
        which the node's own port fields keep it reserved and the reservation
        ages out).

        ``slot`` names what the port is for. A reservation for a slot that
        already holds one returns that port again; see PortReservation.

        The two kinds age out differently: an unnamed reservation after
        ``PORT_RESERVATION_TTL_SEC``, a slot's after
        ``PORT_RESERVATION_SLOT_TTL_SEC``, and a slot's never by a reservation
        for the same slot."""
        from simplyblock_core import utils
        base_port = utils.get_nvmf_base_port(cluster_id)
        node_used = utils.get_node_nvmf_ports(cluster_id)
        now = int(time.time())
        transactional = fdb.transactional(DBController._reserve_next_nvmf_port_tx)
        return transactional(self, self.kv_store, cluster_id, base_port, node_used, owner, now, slot)

    # ---- Namespaced-subsystem slot claim/release (Single FDB Transaction) ----

    NS_SLOT_ALLOC_PREFIX = "ns_slot_alloc"

    def _claim_lvol_ns_slot_tx(self, tr, lvol, host_node, namespaced,
                               standalone_nqn, standalone_namespace,
                               standalone_max_ns, standalone_allowed_hosts,
                               exclude_nqns, internal=False, prefer_nqn=""):
        from simplyblock_core.controllers import lvol_controller

        # Read-then-write of the per-node allocator key gives every claim on
        # this node a read conflict with every other claim's commit: two
        # concurrent creates cannot both commit against the same occupancy
        # snapshot — the loser retries and recounts WITH the winner's record
        # present. Releases don't bump the key: a stale claimer at worst sees
        # a slot as still occupied, which is conservative.
        alloc_key = f"{self.NS_SLOT_ALLOC_PREFIX}/{host_node.get_id()}".encode()
        raw = tr.get(alloc_key).wait()
        seq = int(bytes(raw).decode()) if raw.present() else 0

        # Subsystems an active consistency-group subsystem move holds (its
        # sources and its target) take no new namespace, and the fresh
        # subsystems such moves will create count against the node's cap. A
        # plain (conflicting) read: a move reserved concurrently aborts this
        # claim, which then recounts with the reservation present.
        moving_nqns, moving_fresh = self._flatten_moving(
            self._read_moving_tx(tr, host_node.get_id()))
        if moving_nqns:
            exclude_nqns = sorted(set(exclude_nqns or ()) | moving_nqns)

        # Snapshot read: occupancy is recounted on every attempt, but without
        # laying a conflict range over the whole lvol table — any unrelated
        # lvol write cluster-wide would abort this transaction otherwise.
        minis = LVolMini().read_from_db(tr.snapshot)

        target = None
        if namespaced:
            # Subsystem/pool alignment: only a subsystem made up solely of
            # this lvol's pool is joinable, most-occupied first -- the pool
            # fills one subsystem completely before a new one is opened.
            target = lvol_controller.get_next_available_subsystem_on_node(
                host_node.get_id(), minis, exclude_nqns=exclude_nqns,
                pool_id=lvol.pool_uuid, prefer_nqn=prefer_nqn)
        if target is not None:
            lvol.nqn = target.nqn
            lvol.namespace = target.uuid
            lvol.max_namespace_per_subsys = target.max_namespace_per_subsys
            if standalone_allowed_hosts is not None:
                # A joined lvol inherits the subsystem root's host config.
                lvol.allowed_hosts = []
        else:
            node_max = lvol_controller.max_subsystems_for_node(host_node)
            # The cap is an admission limit on what a USER may place on a node.
            # Internally created volumes (the REP_* receiving copies a
            # replication transfer lands in) are not user placements: refusing
            # them does not protect the node, it just stops replication and
            # leaves the volumes that are already there to pile up. They are
            # still counted, so user creates continue to see true occupancy.
            if (not internal
                    and lvol_controller.count_lvol_subsystems(host_node, minis) + moving_fresh
                    >= node_max):
                raise SubsystemCapacityError(
                    f"Too many subsystems on node: {host_node.get_id()}, "
                    f"max subsystems reached: {node_max}")
            lvol.nqn = standalone_nqn
            lvol.namespace = standalone_namespace
            # Hard per-subsystem ceiling — a caller/legacy value above the
            # cap must not seed a new subsystem that would accept more joins.
            lvol.max_namespace_per_subsys = min(
                standalone_max_ns, constants.MAX_NAMESPACES_PER_SUBSYSTEM)
            if standalone_allowed_hosts is not None:
                lvol.allowed_hosts = standalone_allowed_hosts

        tr.set(alloc_key, str(seq + 1).encode())
        self._claim_sync_active_site_tx(tr, lvol, host_node)
        lvol.write_to_db(tr)
        return target is not None

    @staticmethod
    def _claim_sync_active_site_tx(tr, lvol, host_node):
        """Sync replication: a volume is created on the site its LVS is led
        from, read from the owner record IN the claim transaction - a promote
        marking the LVS ``moving:`` (begin_sync_promote_moves) conflicts with
        it - and refused while the move is in flight. The volume starts as
        never connected (``sync_never_connected``). No read outside sync
        replication."""
        from simplyblock_core import storage_node_ops
        from simplyblock_core.exceptions import SyncLeadershipMovingError
        if not storage_node_ops._sync_site(host_node):
            return
        owner = BaseModel._read_record(tr, StorageNode().get_db_id(lvol.node_id).encode(), StorageNode)
        if owner is None:
            raise KeyError(f"LVS owner {lvol.node_id} not found")
        if owner.lvs_active_site.startswith(storage_node_ops.LVS_MOVING_PREFIX):
            raise SyncLeadershipMovingError(
                f"the leadership of {owner.lvstore} is being moved ({owner.lvs_active_site}); "
                f"retry the volume creation once the move has completed")
        lvol.sync_active_site = storage_node_ops.lvs_active_site_of(owner)
        lvol.sync_never_connected = True

    def claim_lvol_ns_slot(self, lvol, host_node, namespaced, standalone_nqn,
                           standalone_namespace="", standalone_allowed_hosts=None,
                           exclude_nqns=None, internal=False, prefer_nqn=""):
        """Pick the namespace slot for ``lvol`` AND persist its record
        (STATUS_IN_CREATION) in ONE FDB transaction.

        The record itself is the slot claim: occupancy is counted from lvol
        records, so writing the record in the same transaction as the recount
        closes the pick->write race where two concurrent creates/clones both
        grabbed the last free namespace slot of a shared subsystem. Every
        pick-dependent lvol field (nqn / namespace / max_namespace_per_subsys
        / allowed_hosts) is (re)assigned inside the transaction so a conflict
        retry is deterministic.

        A namespaced lvol only ever joins a subsystem whose members all belong
        to its own pool (``lvol.pool_uuid`` must be set before the claim); a
        new subsystem is opened only once every subsystem of that pool on the
        node is full.

        Returns True when the lvol joined an existing namespaced subsystem,
        False when it owns a new standalone subsystem. Raises
        SubsystemCapacityError when a new subsystem would exceed the node's
        ``max_lvol`` cap (nothing is written in that case) -- unless
        ``internal`` is set, which exempts system-created volumes such as the
        REP_* replication receiving copies from the admission cap.

        ``prefer_nqn`` is the subsystem a consistency group's member should
        join (its group's, cg_colocation): taken when it has a free slot,
        otherwise the ordinary pick applies.

        ``exclude_nqns`` skips subsystems the DB believes have room but SPDK
        has rejected (-32602 re-claim in ``add_lvol_on_node``). The per-pool
        name index is maintained outside the transaction (as on every other
        write path) — idempotent, so a conflict retry rewrites the same entry.
        """
        standalone_max_ns = lvol.max_namespace_per_subsys
        kv = self.kv_store
        if kv is not None and hasattr(kv, 'create_transaction'):
            transactional = fdb.transactional(DBController._claim_lvol_ns_slot_tx)
            return transactional(self, kv, lvol, host_node, namespaced,
                                 standalone_nqn, standalone_namespace,
                                 standalone_max_ns, standalone_allowed_hosts,
                                 exclude_nqns, internal, prefer_nqn)
        # Transactionless store (unit-tier fdb stub / fake stores in tests):
        # same logic, not atomic.
        return self._claim_lvol_ns_slot_tx(
            _NoTxnStore(kv), lvol, host_node, namespaced, standalone_nqn,
            standalone_namespace, standalone_max_ns, standalone_allowed_hosts,
            exclude_nqns, internal, prefer_nqn)

    # ---- Consistency-group subsystem move reservations ----
    #
    # ns_slot_moving/<node_id> -> {move_id: {"nqns": [...], "fresh": 0|1}}:
    # the subsystems an active move on the node holds, and whether it will
    # create a fresh one. Written in the transaction that records the move on
    # its group and bumps the node's slot allocator key, so a claim racing the
    # reservation conflicts and recounts with it present.

    NS_SLOT_MOVING_PREFIX = "ns_slot_moving"

    def _moving_key(self, node_id):
        return f"{self.NS_SLOT_MOVING_PREFIX}/{node_id}".encode()

    def _read_moving_tx(self, tr, node_id):
        raw = tr.get(self._moving_key(node_id)).wait()
        if not raw.present():
            return {}
        return json.loads(bytes(raw).decode())

    @staticmethod
    def _flatten_moving(moving):
        nqns: set = set()
        fresh = 0
        for entry in moving.values():
            nqns.update(entry.get("nqns") or [])
            fresh += int(entry.get("fresh") or 0)
        return nqns, fresh

    def _transact(self, fn, *args):
        kv = self.kv_store
        if kv is not None and hasattr(kv, 'create_transaction'):
            return fdb.transactional(fn)(self, kv, *args)
        return fn(self, _NoTxnStore(kv), *args)

    def subsystem_move_reservations(self, node_id):
        """``(nqns, fresh)``: the subsystems active moves hold on ``node_id``
        and how many fresh subsystems they will create there."""
        return self._flatten_moving(self._transact(DBController._read_moving_tx, node_id))

    def _reserve_subsystem_move_tx(self, tr, group, node_id, record, nqns, fresh):
        from simplyblock_core.models.replication import ConsistencyGroup
        key = group.get_db_id().encode()
        outcome: dict = {}

        def mutate(g):
            current = g.subsystem_move or {}
            if current:
                if current.get("request_id") == record["request_id"]:
                    outcome["existing"] = current
                    return False
                raise SubsystemMoveConflictError(
                    f"consistency group {g.get_id()} already has subsystem move "
                    f"{current.get('id')} active")
            if g.migration:
                raise SubsystemMoveConflictError(
                    f"consistency group {g.get_id()} has an active migration")
            g.subsystem_move = record
            return None

        # Two creates can select one subsystem before either reserves it;
        # the read of the node's reservations here is what makes the second
        # one lose, since it conflicts with the first one's write.
        moving = self._read_moving_tx(tr, node_id)
        held = {n for m in moving.values() for n in m.get("nqns", ())} & set(nqns)
        if held:
            raise SubsystemMoveConflictError(
                f"subsystems {sorted(held)} are held by another active move on node {node_id}")
        if fresh:
            # The selection counted the node's subsystems outside this
            # transaction; two creates can both see the last free slot. Recount
            # here the way the namespace-slot claim does, with what other
            # moves reserved, so the second one loses.
            from simplyblock_core.controllers import lvol_controller
            node = StorageNode().read_from_db(tr, id=node_id)[0]
            node_max = lvol_controller.max_subsystems_for_node(node)
            minis = LVolMini().read_from_db(tr.snapshot)
            reserved = sum(int(m.get("fresh", 0)) for m in moving.values())
            if lvol_controller.count_lvol_subsystems(node, minis) + reserved + fresh > node_max:
                raise SubsystemCapacityError(
                    f"Too many subsystems on node: {node_id}, max subsystems reached: {node_max}")
        fresh_group = self._atomic_update_tx(
            tr, key, ConsistencyGroup, mutate, ConsistencyGroup.active_indexes(self.kv_store))
        if fresh_group is None:
            raise KeyError(f"consistency group {group.get_id()} not found")
        if "existing" in outcome:
            return outcome["existing"]
        moving[record["id"]] = {"nqns": sorted(nqns), "fresh": int(fresh)}
        tr.set(self._moving_key(node_id), json.dumps(moving).encode())
        alloc_key = f"{self.NS_SLOT_ALLOC_PREFIX}/{node_id}".encode()
        raw = tr.get(alloc_key).wait()
        seq = int(bytes(raw).decode()) if raw.present() else 0
        tr.set(alloc_key, str(seq + 1).encode())
        return record

    def reserve_subsystem_move(self, group, node_id, record, nqns, fresh):
        """Record ``record`` as ``group``'s active subsystem move and hold its
        subsystems (``nqns``, plus ``fresh`` new ones) against namespace-slot
        claims on ``node_id``, in ONE transaction.

        Idempotent on ``record["request_id"]``: a retry returns the move
        already recorded under that id. Raises SubsystemMoveConflictError when
        another move or a migration is active on the group, or another active
        move on the node holds one of ``nqns``; SubsystemCapacityError when the
        ``fresh`` subsystems would take the node past its limit, recounted in
        the transaction."""
        return self._transact(DBController._reserve_subsystem_move_tx,
                              group, node_id, record, nqns, fresh)

    def _release_subsystem_move_tx(self, tr, group, node_id, move_id, outcome, lvol_updates):
        from simplyblock_core.models.replication import ConsistencyGroup
        key = group.get_db_id().encode()
        raw = tr.get(key).wait()
        if not raw.present():
            return False
        current = ConsistencyGroup().from_dict(json.loads(raw)).subsystem_move or {}
        if current.get("id") != move_id:
            return False
        for lvol, fields in lvol_updates:
            lraw = tr.get(lvol.get_db_id().encode()).wait()
            if not lraw.present():
                continue
            fresh_lvol = type(lvol)().from_dict(json.loads(lraw))
            for name, value in fields.items():
                setattr(fresh_lvol, name, value)
            fresh_lvol.write_to_db(tr)

        def mutate(g):
            g.subsystem_move = {}
            g.last_subsystem_move = {"id": move_id, "outcome": outcome}

        self._atomic_update_tx(tr, key, ConsistencyGroup, mutate,
                               ConsistencyGroup.active_indexes(self.kv_store))
        moving = self._read_moving_tx(tr, node_id)
        moving.pop(move_id, None)
        if moving:
            tr.set(self._moving_key(node_id), json.dumps(moving).encode())
        else:
            tr.clear(self._moving_key(node_id))
        return True

    def release_subsystem_move(self, group, node_id, move_id, outcome, lvol_updates=()):
        """End ``group``'s subsystem move ``move_id``: apply ``lvol_updates``
        ((lvol, {field: value}) pairs, the commit's record switch), clear the
        move, remember its ``outcome``, and drop its slot reservation -- all in
        ONE transaction. A move that is no longer active is left alone, which
        makes a retried commit or rollback a no-op. Returns whether it acted."""
        return self._transact(DBController._release_subsystem_move_tx,
                              group, node_id, move_id, outcome, list(lvol_updates))

    def _release_lvol_ns_slot_tx(self, tr, lvol):
        lvol.remove(tr)

    def release_lvol_ns_slot(self, lvol):
        """Remove the lvol record (base + mini) in ONE FDB transaction. The
        record IS the namespace-slot claim, so this releases the slot
        atomically with the object removal — the rollback half of
        ``claim_lvol_ns_slot`` (and the final record removal on delete)."""
        kv = self.kv_store
        if kv is not None and hasattr(kv, 'create_transaction'):
            transactional = fdb.transactional(DBController._release_lvol_ns_slot_tx)
            return transactional(self, kv, lvol)
        return lvol.remove(kv)

    # ---- Multi-attach controller-ID block claim (Single FDB Transaction) ----

    CNTLID_BLOCK_ALLOC_PREFIX = "cntlid_block_alloc"

    def _claim_cntlid_block_tx(self, tr, node_key, alloc_key, node_id, live_node_ids,
                               max_blocks, index_list):
        # The per-cluster allocation map {node_id: block} is the authority:
        # every claim reads and rewrites it, so two concurrent claims in one
        # cluster conflict and the loser retries against the winner's entry.
        raw = tr.get(alloc_key).wait()
        alloc = json.loads(bytes(raw).decode()) if raw.present() else {}
        if node_id in alloc:
            block = int(alloc[node_id])
        else:
            # Entries of nodes whose record is gone are reclaimed; a REMOVED
            # node keeps its block (its record still exists).
            alloc = {nid: b for nid, b in alloc.items() if nid in live_node_ids}
            used = {int(b) for b in alloc.values()}
            free = next((i for i in range(max_blocks) if i not in used), None)
            if free is None:
                raise ValueError(
                    f"no free controller-ID block: a multi-attach cluster supports "
                    f"at most {max_blocks} storage nodes")
            block = free
            alloc[node_id] = block
            tr.set(alloc_key, json.dumps(alloc, sort_keys=True).encode())

        def _set(node):
            if node.cntlid_block == block:
                return False
            node.cntlid_block = block
            return True

        self._atomic_update_tx(tr, node_key, StorageNode, _set, index_list)
        return block

    def claim_cntlid_block(self, node, max_blocks):
        """Claim the smallest free controller-ID block of ``node``'s cluster
        for ``node`` (idempotent: a node that holds one gets it back) and
        persist it on the node record, in ONE FDB transaction. Returns the
        block index.

        Raises:
            ValueError: every block of the cluster is taken.
        """
        kv = self.kv_store
        alloc_key = f"{self.CNTLID_BLOCK_ALLOC_PREFIX}/{node.cluster_id}".encode()
        node_key = node.get_db_id().encode()
        live_node_ids = {n.get_id() for n in self.get_storage_nodes_by_cluster_id(node.cluster_id)}
        live_node_ids.add(node.get_id())
        index_list = StorageNode.active_indexes(kv)
        if kv is not None and hasattr(kv, 'create_transaction'):
            transactional = fdb.transactional(DBController._claim_cntlid_block_tx)
            return transactional(self, kv, node_key, alloc_key, node.get_id(),
                                 live_node_ids, max_blocks, index_list)
        return self._claim_cntlid_block_tx(
            _NoTxnStore(kv), node_key, alloc_key, node.get_id(), live_node_ids,
            max_blocks, index_list)

    # ---- Multi-attach LUN takeover lease (Single FDB Transaction) ----

    LUN_TAKEOVER_LOCK_PREFIX = "lun_takeover_lock"

    @staticmethod
    def _acquire_lun_takeover_lock_tx(tr, key, owner, now, ttl):
        raw = tr.get(key).wait()
        if raw.present():
            held = json.loads(bytes(raw).decode())
            if (held.get("owner") and held.get("owner") != owner
                    and now - float(held.get("at", 0)) <= ttl):
                return False, held.get("owner")
        tr.set(key, json.dumps({"owner": owner, "at": now}).encode())
        return True, None

    @staticmethod
    def _release_lun_takeover_lock_tx(tr, key, owner):
        raw = tr.get(key).wait()
        if raw.present() and json.loads(bytes(raw).decode()).get("owner") == owner:
            tr.clear(key)

    def acquire_lun_takeover_lock(self, device_id, owner, ttl):
        """Take the takeover lease of one multi-attach LUN for ``owner``, so
        two takeovers of the same LUN never run together, in this process or
        in another. A lease older than ``ttl`` seconds (its holder died) is
        taken over. Returns ``(True, None)`` or ``(False, holder)``."""
        key = f"{self.LUN_TAKEOVER_LOCK_PREFIX}/{device_id}".encode()
        now = time.time()
        kv = self.kv_store
        if kv is not None and hasattr(kv, 'create_transaction'):
            transactional = fdb.transactional(DBController._acquire_lun_takeover_lock_tx)
            return transactional(kv, key, owner, now, ttl)
        return DBController._acquire_lun_takeover_lock_tx(_NoTxnStore(kv), key, owner, now, ttl)

    def release_lun_takeover_lock(self, device_id, owner):
        """Release the lease only if ``owner`` still holds it."""
        key = f"{self.LUN_TAKEOVER_LOCK_PREFIX}/{device_id}".encode()
        kv = self.kv_store
        if kv is not None and hasattr(kv, 'create_transaction'):
            transactional = fdb.transactional(DBController._release_lun_takeover_lock_tx)
            transactional(kv, key, owner)
            return
        DBController._release_lun_takeover_lock_tx(_NoTxnStore(kv), key, owner)

    # ---- Generic atomic read-modify-write (Single FDB Transaction) ----

    def _atomic_update_tx(self, tr, key, model_cls, mutate_fn, index_list):
        raw = tr.get(key).wait()
        if not raw.present():
            return None
        obj = model_cls().from_dict(json.loads(raw))
        # Snapshot the index keys BEFORE the mutation: this is the only record
        # of the pre-mutation values, and re-reading would cost a second
        # deserialization of a record already in hand.
        old_keys = BaseModel.index_keys(model_cls, index_list, obj)
        if mutate_fn(obj) is False:
            return obj
        if index_list:
            BaseModel._apply_index_diff(tr, model_cls, index_list, old_keys, obj)
        tr[key] = json.dumps(obj.to_dict(unwrap_secrets=True)).encode()
        if getattr(model_cls, '_WATCHED', False):
            scope = obj.watch_scope()
            tr.add(watches.watch_index_rollup_key(model_cls, scope), watches.ONE_LE64)
            tr.add(watches.watch_index_version_key(model_cls, scope, obj.get_id()), watches.ONE_LE64)
        return obj

    def atomic_update(self, obj, mutate_fn):
        """Transactional read-modify-write of a single object.

        Re-reads ``obj`` fresh from FDB inside a transaction, applies
        ``mutate_fn(fresh)`` (which must mutate the object in place), and writes
        it back atomically. FoundationDB's serializable isolation plus the
        automatic conflict-retry of ``fdb.transactional`` make this a true
        compare-and-set: if another writer commits between this read and the
        write, the whole transaction (including ``mutate_fn``) is replayed on
        the new value. This avoids the lost-update that plain
        ``read(); obj.x = y; obj.write_to_db()`` suffers — the latter writes the
        entire serialized object and silently clobbers concurrent updates to
        other fields.

        IMPORTANT: ``mutate_fn`` may be invoked more than once (on conflict
        retry), so it MUST be free of side effects other than mutating the
        object passed to it — no RPCs, no DB writes, no event emission. Do that
        work after this returns. Return ``False`` from ``mutate_fn`` to abort
        the write (e.g. when a guard condition no longer holds on the fresh
        object).

        Returns the fresh, post-mutation object, or ``None`` if the object no
        longer exists in the DB.

        A store without transactions (the unit-tier fdb stub and the fake
        stores in tests) gets the same read-modify-write over ``_NoTxnStore``,
        not atomic, as ``claim_lvol_ns_slot`` does.
        """
        kv = self.kv_store
        if not kv:
            return None
        key = obj.get_db_id().encode()
        index_list = type(obj).active_indexes(kv)
        if hasattr(kv, 'create_transaction'):
            transactional = fdb.transactional(DBController._atomic_update_tx)
            return transactional(self, kv, key, type(obj), mutate_fn, index_list)
        return self._atomic_update_tx(_NoTxnStore(kv), key, type(obj), mutate_fn, index_list)

    # ---- vuid allocation (monotonic sequence) ----
    #
    # vuids (lvol / snapshot / clone bdev-name numbers, distrib vuid, JM jm_vuid)
    # share one numeric space — SPDK rejects a create whose bdev-name number
    # already exists. The old allocator picked a random number in a bounded range
    # and rejected collisions by scanning EVERY lvol + snapshot + node lvstore
    # stack on each create — O(N) per create, i.e. O(N^2) for a mass create
    # (incident mass_create_delete_docker-20260629: lvol create degraded 12x as
    # the count grew; snapshot create likewise). A single monotonic counter
    # removes the scan: every allocation is strictly larger than all earlier
    # ones, so a name collision is impossible by construction. vuids are plain
    # ints (formatted at most as 64-bit :016X), so the unbounded growth is fine.
    _VUID_SEQ_KEY = b"sequence/vuid"

    def _incr_vuid_tx(self, tr):
        raw = tr.get(DBController._VUID_SEQ_KEY).wait()
        if not raw.present():
            return None
        nxt = int(json.loads(raw)) + 1
        tr[DBController._VUID_SEQ_KEY] = json.dumps(nxt).encode()
        return nxt

    def _seed_vuid_tx(self, tr, seed):
        # Only-if-absent CAS: the first allocator (across all API workers / mgmt
        # nodes) seeds the counter; concurrent racers see it present and skip.
        raw = tr.get(DBController._VUID_SEQ_KEY).wait()
        if raw.present():
            return
        tr[DBController._VUID_SEQ_KEY] = json.dumps(int(seed)).encode()

    def _max_existing_vuid(self) -> int:
        """Highest vuid currently in use across every source the old allocator
        deduped against. Read once to seed the counter on an upgraded cluster so
        the sequence never reuses a pre-existing vuid; never read again."""
        mx = 0
        for lv in self.get_mini_lvols():
            mx = max(mx, lv.vuid or 0)
        for sn in self.get_mini_snapshots():
            mx = max(mx, sn.vuid or 0)
        for node in self.get_storage_nodes():
            for bdev in (node.lvstore_stack or []):
                if bdev.get("type") == "bdev_distr":
                    mx = max(mx, (bdev.get("params", {}) or {}).get("vuid", 0) or 0)
                elif bdev.get("type") == "bdev_raid" and "jm_vuid" in bdev:
                    mx = max(mx, bdev.get("jm_vuid", 0) or 0)
        return mx

    def next_vuid(self) -> int:
        """Allocate the next globally-unique vuid (monotonic, O(1))."""
        val = fdb.transactional(DBController._incr_vuid_tx)(self, self.kv_store)
        if val is not None:
            return val
        # Counter absent (first allocation ever / freshly upgraded cluster):
        # seed it above any pre-existing vuid (one-time scan, outside the txn),
        # then increment. The seed CAS is idempotent under concurrency.
        seed = self._max_existing_vuid()
        fdb.transactional(DBController._seed_vuid_tx)(self, self.kv_store, seed)
        return fdb.transactional(DBController._incr_vuid_tx)(self, self.kv_store)

    # ---- s3_id allocation (monotonic sequence) ----
    #
    # An s3_id names a backup's object keys in S3 ({s3_id}/{mid}/{extent}). The
    # old allocator was max-plus-one over the local cluster's Backup records,
    # which had three problems: it raced (two concurrent backups got the same
    # id), it recycled the id of a deleted backup whose objects may still exist
    # (deletion removes them, but not atomically with the record disappearing,
    # so a window exists where the old id's objects are still reachable), and
    # after an import it counted foreign backups it should not have. A
    # monotonic sequence makes reuse impossible by construction.
    #
    # Unlike vuid this space is NOT unbounded: the data plane packs s3_id into
    # 30 bits and masks rather than validates, so callers must check
    # BACKUP_MAX_S3_ID. 2^30 is ~1.07e9 backups per control plane.
    _S3_ID_SEQ_KEY = b"sequence/s3_id"

    def _incr_s3_id_tx(self, tr):
        raw = tr.get(DBController._S3_ID_SEQ_KEY).wait()
        if not raw.present():
            return None
        nxt = int(json.loads(raw)) + 1
        tr[DBController._S3_ID_SEQ_KEY] = json.dumps(nxt).encode()
        return nxt

    def _seed_s3_id_tx(self, tr, seed):
        # Only-if-absent CAS, as for vuid: the first allocator across all API
        # workers seeds it; concurrent racers see it present and skip.
        raw = tr.get(DBController._S3_ID_SEQ_KEY).wait()
        if raw.present():
            return
        tr[DBController._S3_ID_SEQ_KEY] = json.dumps(int(seed)).encode()

    def _max_existing_s3_id(self) -> int:
        """Highest s3_id in use across every backup this control plane knows of.

        Read once to seed the counter on an upgraded cluster so the sequence
        never reuses an id the old max-plus-one allocator handed out; never read
        again. Deliberately unscoped by cluster -- imported backups keep their
        originating cluster's ids, and seeding above those too costs nothing.
        """
        return max((b.s3_id or 0 for b in self.get_backups()), default=0)

    def next_s3_id(self) -> int:
        """Allocate the next globally-unique s3_id (monotonic, O(1))."""
        val = fdb.transactional(DBController._incr_s3_id_tx)(self, self.kv_store)
        if val is None:
            seed = self._max_existing_s3_id()
            fdb.transactional(DBController._seed_s3_id_tx)(self, self.kv_store, seed)
            val = fdb.transactional(DBController._incr_s3_id_tx)(self, self.kv_store)

        if val > constants.BACKUP_MAX_S3_ID:
            raise ValueError(
                f"s3_id space exhausted: {val} exceeds the data plane's "
                f"{constants.BACKUP_MAX_S3_ID} limit")
        return val

    # ---- name uniqueness and snapshot chaining (declared indices) ----
    #
    # These three lookups used to have hand-rolled key families of their own
    # (`name_index/snapshot/`, `name_index/lvol/`, `lvol_snaps/`), each
    # maintained from its own call sites AFTER the entity write and therefore
    # in a separate transaction — which is what made "verify on hit"
    # self-healing necessary, and what left a crash between the two admitting a
    # duplicate name. They are now ordinary declared indices, maintained inside
    # the entity's write transaction, so a hit is trustworthy.

    def snap_name_taken(self, cluster_id, name) -> bool:
        return bool(self.query_ids(SnapShot, 'cluster_id+snap_name', cluster_id, name))

    def get_lvol_latest_snapshot(self, lvol_uuid, exclude_uuid=None):
        """Newest snapshot of an lvol (chain tail) via a single reverse range
        read of the by-lvol index. Returns the SnapShot or None."""
        for snap in self.query(SnapShot, 'lvol_snaps', lvol_uuid, limit=2, reverse=True):
            if exclude_uuid and snap.get_id() == exclude_uuid:
                continue
            return snap
        return None

    def lvol_name_lookup(self, pool_uuid, name):
        """Return the LVol with this name in this pool, or None."""
        return self.query_one(LVol, 'pool_uuid+lvol_name', pool_uuid, name)

    def lvol_name_taken(self, pool_uuid, name) -> bool:
        return self.lvol_name_lookup(pool_uuid, name) is not None

    # ---- Pre-Restart Guard (Single FDB Transaction) ----

    def _try_set_node_restarting_tx(self, tr, cluster_id, node_id, allow_concurrent_peers=False,
                                    claim_owner=""):
        """Pre-restart check as a single FDB transaction.

        Opens transaction, queries status of all nodes in the cluster.
        If any node is in restart or shutdown, returns False.
        Otherwise sets this node to in_restart and commits.

        ``allow_concurrent_peers=True`` skips the peer-exclusion predicate
        (this node is still flipped to RESTARTING atomically). Used for
        suspended-cluster recovery, where every node is offline, no client
        IO flows, and restarts deliberately run in parallel. This is the
        ONLY sanctioned relaxation: the former ``same_fd_of`` carve-out
        (same-domain non-pair peers on a DEGRADED cluster) was removed —
        a degraded cluster still serves IO, and the operator contract
        allows concurrent restarts only on a drained SUSPENDED cluster
        (violation observed 2026-07-16).

        Returns (True, None) on success, or (False, reason) if blocked.
        """
        if allow_concurrent_peers:
            # Parallel suspended-recovery: the peer-exclusion predicate is
            # skipped, so a full-table read here would only create an
            # O(cluster) read-conflict range — with 20+ concurrent
            # acquisitions plus monitor status writes every commit collides
            # (FDB 1020 conflict storms / 1031 tx timeouts, whole-cluster
            # reboot 2026-07-13). Point-read just the target row: the write
            # set is that same single key, so acquisitions for different
            # nodes no longer conflict with each other.
            rows = StorageNode().read_from_db(tr, id=node_id)
            target = rows[0] if rows else None
        else:
            all_nodes = StorageNode().read_from_db(tr)
            target = None
            for n in all_nodes:
                if n.get_id() == node_id:
                    target = n
                    break
            for n in all_nodes:
                if n.cluster_id != cluster_id:
                    continue
                if n.get_id() == node_id:
                    continue
                if n.status in [StorageNode.STATUS_RESTARTING, StorageNode.STATUS_IN_SHUTDOWN]:
                    return False, f"Node {n.get_id()} is {n.status}"
        # Target-node mutual exclusion: the peer predicate above deliberately
        # skips the target, so before this check TWO ACTORS (manual CLI
        # restart and the restart task runner — which calls with force=True
        # and sails past every pre-tx status guard) could both "acquire" and
        # drive the same node's restart concurrently, replacing each other's
        # SPDK container mid-flight (2026-08-06 soak iter-50). A node already
        # mid-transition whose claim is FRESH belongs to a live driver —
        # refuse, in BOTH modes (allow_concurrent_peers relaxes peer
        # exclusion, never same-node exclusion). A stale or absent claim is
        # takeover-able: that is the transferable-ownership resume path for
        # a driver that died mid-restart (and the compatibility path for
        # rows written by pre-claim code).
        if target is not None and target.status in (
                StorageNode.STATUS_RESTARTING, StorageNode.STATUS_IN_SHUTDOWN):
            holder = restart_claim_active(target, claim_owner)
            if holder:
                return False, (f"Node {node_id} is {target.status} with a live "
                               f"restart claim held by {holder}")
        if target:
            # This path writes the record itself rather than going through
            # write_to_db/atomic_update, so it has to maintain the indices too.
            # None of the three fields below is indexed today, which makes the
            # diff a no-op — the call is here so that indexing one of them
            # later does not silently leave this writer behind.
            index_list = StorageNode.active_indexes(tr)
            old_keys = BaseModel.index_keys(StorageNode, index_list, target)
            target.status = StorageNode.STATUS_RESTARTING
            target.restart_claim_owner = claim_owner
            target.restart_claim_ts = str(datetime.datetime.now(datetime.UTC))
            if index_list:
                BaseModel._apply_index_diff(tr, StorageNode, index_list, old_keys, target)
            prefix = target.get_db_id()
            data = json.dumps(target.get_clean_dict(unwrap_secrets=True))
            tr[prefix.encode()] = data.encode()
            scope = target.watch_scope()
            tr.add(watches.watch_index_rollup_key(StorageNode, scope), watches.ONE_LE64)
            tr.add(watches.watch_index_version_key(StorageNode, scope, target.get_id()), watches.ONE_LE64)

        return True, None

    def try_set_node_restarting(self, cluster_id, node_id, allow_concurrent_peers=False,
                                claim_owner=""):
        """Pre-restart check: single FDB transaction.

        Opens FDB transaction, queries status of all nodes.
        If any node is in restart or shutdown, returns False.
        Sets node to in_restart and commits transaction.
        ``allow_concurrent_peers=True`` skips the peer-exclusion predicate
        (suspended-cluster parallel recovery) — the only sanctioned
        relaxation; see _try_set_node_restarting_tx.
        ``claim_owner`` is the caller's per-node restart-claim token: the tx
        refuses when the target itself is mid-transition under a FRESH claim
        held by anyone else, and records this token as the new claim holder
        on success (cross-actor mutual exclusion — CLI vs task runner).

        On successful acquisition the status-change event and peer
        notification are emitted AFTER the commit. The FDB tx itself
        writes directly via ``tr[...] = ...`` and so bypasses
        ``set_node_status``; without this post-commit emission every
        offline→in_restart transition via the guard would be invisible
        in the cluster event log and to peers, leaving DeviceMonitor
        and HealthCheck to observe the new state with no event trail.

        Returns (True, None) on success, or (False, reason) if blocked.
        """
        if not self.kv_store:
            return False, "No DB connection"

        # Snapshot old status before the tx so we can emit an accurate
        # change event after it commits. Best-effort: if the read fails,
        # we still emit with ``old_status="unknown"`` rather than skip
        # the event.
        old_status = None
        try:
            pre = self.get_storage_node_by_id(node_id)
            if pre is not None:
                old_status = pre.status
        except Exception:
            pass

        transactional = fdb.transactional(DBController._try_set_node_restarting_tx)
        try:
            acquired, reason = transactional(self, self.kv_store, cluster_id, node_id,
                                             allow_concurrent_peers, claim_owner)
        except fdb.FDBError as e:  # type: ignore[attr-defined]  # injected by fdb.api_version()
            # Residual contention (conflict retries exhausted / tx timeout)
            # is a transient lock-acquisition failure, not a restart failure:
            # surface it as "not acquired" so the restart task defers and
            # re-tries instead of burning an attempt on
            # "restart_storage_node raised unexpectedly".
            logger.warning(
                "try_set_node_restarting for %s hit FDB contention: %s",
                node_id, e)
            return False, f"FDB contention acquiring restart lock: {e}"

        if acquired:
            # Emit the status-change event and peer notification AFTER commit.
            # These side-effects must live outside the FDB transaction because
            # they don't compose with FDB retry semantics (a retried tx would
            # re-emit). Delayed imports avoid any dependency cycle between
            # db_controller and the controllers package.
            try:
                from simplyblock_core import distr_controller
                from simplyblock_core.controllers import storage_events
                snode = self.get_storage_node_by_id(node_id)
                if snode is not None and old_status != snode.status:
                    storage_events.snode_status_change(
                        snode, snode.status, old_status or "unknown",
                        caused_by="restart_guard",
                    )
                    distr_controller.send_node_status_event(snode, snode.status)
            except Exception as e:
                logger.warning(
                    "try_set_node_restarting committed but event emission "
                    "failed for %s: %s", node_id, e,
                )
        return acquired, reason

    def refresh_node_restart_claim(self, node_id, claim_owner):
        """Heartbeat the per-node restart claim: bump ``restart_claim_ts``
        iff the claim is currently held by ``claim_owner``. A no-op (False)
        otherwise — before acquisition, after release, or after a takeover
        by another actor (the takeover is authoritative, mirroring
        refresh_task_lease)."""
        if not claim_owner:
            return False
        refreshed = {"ok": False}
        now = str(datetime.datetime.now(datetime.UTC))

        def _mutate(n):
            if n.restart_claim_owner != claim_owner:
                return False
            n.restart_claim_ts = now
            refreshed["ok"] = True
            return True

        try:
            node = self.get_storage_node_by_id(node_id)
        except KeyError:
            return False
        if self.atomic_update(node, _mutate) is None:
            return False
        return refreshed["ok"]

    def replace_node_restart_claim(self, node_id, held, by):
        """Put the claim ``by`` in the place of the claim ``held``, each an
        (owner, timestamp) pair, iff ``held`` is what the node carries. One
        transaction: a claim refreshed, released or taken over since ``held``
        was read is left as it is, and False is returned.

        This is how the watchdog takes a dead driver's claim before it resets
        the node, and gives it back when it could not."""
        replaced = {"ok": False}

        def _mutate(n):
            replaced["ok"] = False
            if (n.restart_claim_owner, n.restart_claim_ts) != tuple(held):
                return False
            n.restart_claim_owner, n.restart_claim_ts = by
            replaced["ok"] = True
            return True

        try:
            node = self.get_storage_node_by_id(node_id)
        except KeyError:
            return False
        if self.atomic_update(node, _mutate) is None:
            return False
        return replaced["ok"]

    def release_node_restart_claim(self, node_id, claim_owner):
        """Clear the per-node restart claim iff held by ``claim_owner``.
        Owner-matched CAS: releasing someone else's claim is impossible, so
        every restart exit path may call this unconditionally."""
        if not claim_owner:
            return False
        released = {"ok": False}

        def _mutate(n):
            if n.restart_claim_owner != claim_owner:
                return False
            n.restart_claim_owner = ""
            n.restart_claim_ts = ""
            released["ok"] = True
            return True

        try:
            node = self.get_storage_node_by_id(node_id)
        except KeyError:
            return False
        if self.atomic_update(node, _mutate) is None:
            return False
        return released["ok"]

    # ---- S3 Backup ----

    def get_backups(self, cluster_id: str | None = None) -> list[Backup]:
        prefix = cluster_id if cluster_id else " "
        return Backup().read_from_db(self.kv_store, id=prefix)

    def get_backup_by_id(self, backup_id: str) -> Backup:
        backup = self.query_one(Backup, 'uuid', backup_id.split('/')[-1])
        if backup is None:
            raise KeyError(f'Backup {backup_id} not found')
        return backup

    def get_backups_by_lvol_id(self, lvol_id: str) -> list[Backup]:
        return self.query(Backup, 'lvol_id', lvol_id)

    def get_backups_by_snapshot_id(self, snapshot_id: str) -> list[Backup]:
        return self.query(Backup, 'snapshot_id', snapshot_id)

    def get_backups_by_group_backup_id(self, group_backup_id: str) -> list[Backup]:
        """The member backups of a group backup. A standalone backup's blank
        group_backup_id is dropped by the index, so only members are returned.

        A blank id names no group backup, so it has no members: return empty
        rather than querying the index, which rejects a blank component (a blank
        is never indexed, so it could only ever match nothing)."""
        if not group_backup_id:
            return []
        return self.query(Backup, 'group_backup_id', group_backup_id)

    def get_group_backups(self, cluster_id: str | None = None) -> list[GroupBackup]:
        prefix = cluster_id if cluster_id else " "
        return GroupBackup().read_from_db(self.kv_store, id=prefix)

    def get_group_backup_by_id(self, group_backup_id: str) -> GroupBackup:
        gb = self.query_one(GroupBackup, 'uuid', group_backup_id.split('/')[-1])
        if gb is None:
            raise KeyError(f'GroupBackup {group_backup_id} not found')
        return gb

    def get_group_backups_by_consistency_group(
            self, consistency_group_id: str) -> list[GroupBackup]:
        return self.query(GroupBackup, 'consistency_group_id', consistency_group_id)

    def get_replication_targets(self, cluster_id: str | None = None) -> list[ReplicationTarget]:
        prefix = cluster_id if cluster_id else " "
        return ReplicationTarget().read_from_db(self.kv_store, id=prefix)

    def get_replication_target_by_id(self, target_id: str) -> ReplicationTarget:
        if not target_id:
            raise KeyError('ReplicationTarget lookup with a blank id')
        # Accept the composite "cluster/uuid" as well as the bare uuid.
        target = self.query_one(ReplicationTarget, 'uuid', target_id.split('/')[-1])
        if target is None:
            raise KeyError(f'ReplicationTarget {target_id} not found')
        return target

    def get_replication_target_by_name(self, cluster_id: str, name: str) -> ReplicationTarget:
        if not cluster_id or not name:
            raise KeyError('ReplicationTarget lookup with a blank cluster id or name')
        target = self.query_one(ReplicationTarget, 'cluster_id+target_name', cluster_id, name)
        if target is None:
            raise KeyError(f'ReplicationTarget {name} not found on cluster {cluster_id}')
        return target

    def get_replication_policies(self, cluster_id: str | None = None) -> list[ReplicationPolicy]:
        prefix = cluster_id if cluster_id else " "
        return ReplicationPolicy().read_from_db(self.kv_store, id=prefix)

    def get_replication_policy_by_id(self, policy_id: str) -> ReplicationPolicy:
        if not policy_id:
            raise KeyError('ReplicationPolicy lookup with a blank id')
        policy = self.query_one(ReplicationPolicy, 'uuid', policy_id.split('/')[-1])
        if policy is None:
            raise KeyError(f'ReplicationPolicy {policy_id} not found')
        return policy

    def get_replication_policy_by_name(self, cluster_id: str, name: str) -> ReplicationPolicy:
        if not cluster_id or not name:
            raise KeyError('ReplicationPolicy lookup with a blank cluster id or name')
        policy = self.query_one(ReplicationPolicy, 'cluster_id+policy_name', cluster_id, name)
        if policy is None:
            raise KeyError(f'ReplicationPolicy {name} not found on cluster {cluster_id}')
        return policy

    def get_replication_policy_for_lvol(self, lvol) -> ReplicationPolicy | None:
        """The policy a volume follows, or None when it is not policy-managed."""
        if not getattr(lvol, 'replication_policy_id', ''):
            return None
        try:
            return self.get_replication_policy_by_id(lvol.replication_policy_id)
        except KeyError:
            return None

    def get_consistency_groups(self, cluster_id: str | None = None) -> list[ConsistencyGroup]:
        prefix = cluster_id if cluster_id else " "
        return ConsistencyGroup().read_from_db(self.kv_store, id=prefix)

    def get_consistency_group_by_id(self, group_id: str) -> ConsistencyGroup:
        if not group_id:
            raise KeyError('ConsistencyGroup lookup with a blank id')
        group = self.query_one(ConsistencyGroup, 'uuid', group_id.split('/')[-1])
        if group is None:
            raise KeyError(f'ConsistencyGroup {group_id} not found')
        return group

    def get_consistency_group_by_name(self, cluster_id: str, name: str) -> ConsistencyGroup | None:
        """Resolve a standalone group by its cluster-unique name, or None."""
        if not name:
            return None
        return self.query_one(ConsistencyGroup, 'cluster_id+group_name', cluster_id, name)

    def get_consistency_group_for_policy(self, policy_id: str) -> ConsistencyGroup | None:
        """The group a consistency-group policy owns (create_group_for_policy),
        or None.

        Only that group. A standalone group attached to a policy
        (attach_group_policy) carries the policy's id too, any policy takes
        them, and several can share one: after a fail-over on a split control
        plane, every group of the site follows its policy toward the peer.
        They are told apart by name: a standalone group always has one (a
        labeled volume joins it by name), the group a policy owns never does.
        """
        wanted = policy_id.split('/')[-1] if policy_id else ""
        if not wanted:
            return None
        owned = [g for g in self.query(ConsistencyGroup, 'policy_id', wanted) if not g.group_name]
        return single_or_none(owned)

    def get_lvols_by_replication_policy(self, policy_id: str) -> list[LVol]:
        wanted = policy_id.split('/')[-1] if policy_id else ""
        if not wanted:
            return []
        return self._live_lvols(self.query(LVol, 'replication_policy_id', wanted))

    def get_backup_policies(self, cluster_id: str | None = None) -> list[BackupPolicy]:
        prefix = cluster_id if cluster_id else " "
        return BackupPolicy().read_from_db(self.kv_store, id=prefix)

    def get_backup_policy_by_id(self, policy_id: str) -> BackupPolicy:
        policy = self.query_one(BackupPolicy, 'uuid', policy_id.split('/')[-1])
        if policy is None:
            raise KeyError(f'BackupPolicy {policy_id} not found')
        return policy

    def get_backup_policy_attachments(self, cluster_id: str | None = None) -> list[BackupPolicyAttachment]:
        prefix = cluster_id if cluster_id else " "
        return BackupPolicyAttachment().read_from_db(self.kv_store, id=prefix)

    def get_policy_for_lvol(self, lvol) -> BackupPolicy | None:
        """Get the effective backup policy for an lvol.
        LVol-level policy overrides pool-level policy."""
        lvol_policy_id = next(
            (att.policy_id for att in self.query(
                BackupPolicyAttachment, 'target_type+target_id', 'lvol', lvol.get_id())),
            None)
        pool_policy_id = next(
            (att.policy_id for att in self.query(
                BackupPolicyAttachment, 'target_type+target_id', 'pool', lvol.pool_uuid)),
            None)
        policy_id = lvol_policy_id or pool_policy_id
        if policy_id:
            try:
                return self.get_backup_policy_by_id(policy_id)
            except KeyError:
                return None
        return None

    def get_policy_for_group(self, group) -> BackupPolicy | None:
        """The backup policy attached to a consistency group, or None.

        A group is backed up as one unit, so its policy attaches to the group
        directly rather than to a pool or an lvol.
        """
        policy_id = next(
            (att.policy_id for att in self.query(
                BackupPolicyAttachment, 'target_type+target_id',
                'consistency_group', group.get_id())),
            None)
        if policy_id:
            try:
                return self.get_backup_policy_by_id(policy_id)
            except KeyError:
                return None
        return None
