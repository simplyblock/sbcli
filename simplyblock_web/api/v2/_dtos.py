import time
from datetime import UTC, datetime, timedelta
from ipaddress import IPv4Address
from typing import Annotated, Literal, cast
from uuid import UUID

from fastapi import Request
from pydantic import AwareDatetime, BaseModel, Field, SecretStr, field_serializer

from simplyblock_core import constants
from simplyblock_core.controllers import migration_controller
from simplyblock_core.controllers.backup.manifest import (
    BackupExport,
    BackupManifest,
    GroupBackupExport,
    GroupBackupManifest,
)
from simplyblock_core.controllers.health_controller import NodeReachability
from simplyblock_core.controllers.sync_replication_controller import (
    ROLE_PRIMARY,
    STATE_HEALTHY,
    GroupSyncStatus,
    SiteRecord,
    VolumeSyncStatus,
)
from simplyblock_core.db_controller import DBController
from simplyblock_core.kms import KMSSettings
from simplyblock_core.models.backup import Backup, BackupPolicy, GroupBackup
from simplyblock_core.models.backup_config import (
    BackupConfig,
    BackupLocation,
    UnresolvedBackupConfig,
)
from simplyblock_core.models.cluster import Cluster
from simplyblock_core.models.events import EventObj
from simplyblock_core.models.job_schedule import JobSchedule
from simplyblock_core.models.lvol_migration import LVolMigration
from simplyblock_core.models.lvol_migration_group import LVolMigrationGroup
from simplyblock_core.models.lvol_model import LVol
from simplyblock_core.models.mgmt_node import MgmtNode
from simplyblock_core.models.nvme_device import NVMeDevice
from simplyblock_core.models.pool import Pool
from simplyblock_core.models.replication import (
    ConsistencyGroup,
    ReplicationPolicy,
    ReplicationTarget,
)
from simplyblock_core.models.snapshot import SnapShot
from simplyblock_core.models.stats import StatsObject
from simplyblock_core.models.storage_node import StorageNode
from simplyblock_core.utils import hexa_to_cpu_list
from simplyblock_core.utils.nvme import NvmeConnectEntry

from . import util

AlertSeverity = Literal[
    "critical",
    "warning",
]


AlertStatus = Literal[
    "firing",
    "resolved",
]


ClusterStatus = Literal[
    "active",
    "read_only",
    "inactive",
    "suspended",
    "degraded",
    "unready",
    "in_activation",
    "in_expansion",
    "in_shrink",
]

StoragePoolStatus = Literal["active", "inactive"]

StorageNodeStatus = Literal[
    "online",
    "offline",
    "suspended",
    "in_shutdown",
    "removed",
    "in_restart",
    "in_creation",
    "unreachable",
    "schedulable",
    "down",
    "in_removal",
    "pending_removal",
    "migrating_devices",
    "migrating_lvols",
    "removed_failed",
]

TaskStatus = Literal["new", "running", "suspended", "done"]

ReplicationTargetStatus = Literal["active", "inactive"]

ReplicationPolicyStatus = Literal["active", "inactive"]

ReplicationMode = Literal["failover", "migration"]

FailoverStatus = Literal["failed_over", "skipped", "failed"]

ReplicationState = Literal["replicating", "cutover_pending", "cutover_done", "failed_over"]

ReplicationDirection = Literal["to_target", "to_source"]

#: Which end of the relationship this volume is, seen from its own cluster.
ReplicationRole = Literal["source", "secondary", "failed_over", "none"]

#: The steady-state health verdict ``get_replication_info`` derives.
ReplicationHealthState = Literal[
    "in_sync", "replicating", "lagging", "degraded", "error", "not_replicating",
]

#: Sync replication: the role of a volume / group on the site it is queried
#: from - ``primary`` where it is served.
SyncReplicationRole = Literal["primary", "secondary"]

#: Sync replication: the cluster-wide state, the worst over every LVS.
SyncReplicationState = Literal["healthy", "degraded", "resyncing"]

# Every value of JobSchedule's FN_* constants: the /tasks endpoints serialize a
# task of any type the scheduler can persist, so an omission here is not a
# narrower API -- it is a 500 (pydantic literal_error) the moment such a task
# exists. Keep in lockstep with simplyblock_core.models.job_schedule.JobSchedule;
# test_task_endpoints.test_serializes_every_task_function_name pins the two together.
TaskFunctionName = Literal[
    "device_restart",
    "node_restart",
    "device_migration",
    "failed_device_migration",
    "new_device_migration",
    "node_add",
    "node_removal",
    "port_allow",
    "balancing_on_restart",
    "balancing_on_dev_rem",
    "balancing_on_dev_add",
    "jc_comp_resume",
    "snapshot_replication",
    "lvol_sync_del",
    "lvol_sync_op",
    "lvol_migration",
    "lvol_batch_migration",
    "s3_backup",
    "s3_backup_restore",
    "s3_backup_delete",
    "s3_backup_delete_chain",
    "group_backup_commit",
    "group_backup_delete",
    "cluster_expand",
    "replication_final",
    "fdb_backup",
    "sync_promote",
    "sync_resync",
    "sync_site_fence",
    "jm_raid_reshape",
]


class CapacityStatDTO(BaseModel):
    date: int
    size_total: int
    size_prov: int
    size_used: int
    size_free: int
    size_util: int

    @staticmethod
    def from_model(model: StatsObject):
        return CapacityStatDTO(
            date=model.date,
            size_total=model.size_total,
            size_prov=model.size_prov,
            size_used=model.size_used,
            size_free=model.size_free,
            size_util=model.size_util,
        )


class FenceLoopDTO(BaseModel):
    """Client ports of one lvstore left fenced because SPDK re-fenced them
    after every release (controllers/port_release_budget)."""
    lvstore: str
    # The nodes whose path for the lvstore was released inside the window.
    node_ids: list[str]
    # When the loop is reported to end, unless it is reported again first.
    until: AwareDatetime

    @staticmethod
    def active_from_model(model: Cluster, now: float) -> list['FenceLoopDTO']:
        """The loops of ``model`` still going at ``now``, by lvstore. One whose
        end passed is over: nothing notices a loop stopping."""
        return [
            FenceLoopDTO(
                lvstore=lvstore,
                node_ids=list(loop.get('node_ids', [])),
                until=datetime.fromtimestamp(loop['until'], UTC),
            )
            for lvstore, loop in sorted((model.fence_loops or {}).items())
            if loop.get('until', 0) > now
        ]


class ClusterDTO(BaseModel):
    id: UUID
    name: str | None
    nqn: str
    status: ClusterStatus
    is_re_balancing: bool
    # Device/balancing tasks only; is_re_balancing also counts volume migrations.
    is_data_rebalancing: bool = False
    active_lvol_migrations: int = 0
    # A node removal is in progress; the status beside it is the calculated
    # one (in_shrink is no longer set as a status).
    is_shrinking: bool = False
    # The status is degraded only because of the node being removed.
    is_degraded_by_removal: bool = False
    block_size: util.Unsigned
    distr_ndcs: int
    distr_npcs: int
    ha: bool
    utilization_critical: util.Percent
    utilization_warning: util.Percent
    provisioned_capacity_critical: util.Unsigned
    provisioned_capacity_warning: util.Unsigned
    node_affinity: bool
    anti_affinity: bool
    enable_failure_domain: bool
    lvol_geometry_enabled: bool
    device_mode: str
    inline_checksum: bool
    atomic_4k: bool
    flex_geometry: bool = False
    page_copy: bool = False
    md_journal: bool = False
    raid_devices: bool = False
    multi_attach: bool = False
    multi_attach_warm_standby: bool = False
    secret: SecretStr
    tls_enabled: bool
    max_fault_tolerance: int
    backup_enabled: bool
    # Sync replication: whether the cluster spans two sites, and the site the
    # storage-node monitor records as out ("" = both in service) with how far
    # its drain or fence got. Read by the operators of a stretched cluster.
    sync_replication: bool = False
    lost_site: str = ""
    lost_site_state: str = ""
    # The site whose operator leads the stretched cluster ("" = unset); a
    # follower's adoption checks the role it was handed against it. With a
    # stretched control plane it is also the site whose control plane leads.
    leader_site: str = ""
    # A control plane on each of two sites over one FoundationDB
    # (docs/stretched-control-plane.md).
    stretched_control_plane: bool = False
    # Lasting problems, which the operator turns into conditions: the
    # resource floors the online resources are below (the reason the status
    # is degraded), and the fence loops still going.
    floor_violations: list[str] = []
    fence_loops: list[FenceLoopDTO] = []
    capacity: CapacityStatDTO
    snode_api_service: str
    spdk_proxy_service: str
    spdk_proxy_tls_secret: str
    node_label_suffix: str
    # Whether every distrib runs v2 write protection. An upgraded cluster stays
    # on v1 until POST /clusters/{id}/switch-write-protection succeeds.
    write_protection_v2: bool = False
    # The images a node is started with when its add or restart names none,
    # behind the cluster's image prefix.
    default_spdk_image: str = ""
    default_spdk_proxy_image: str = ""

    @field_serializer('secret', when_used='json')
    def _unwrap_secret_for_json(self, value: SecretStr) -> str:
        return value.get_secret_value()

    @staticmethod
    def from_model(model: Cluster, stat_obj: StatsObject | None = None):
        return ClusterDTO(
            id=UUID(model.get_id()),
            name=model.cluster_name,
            nqn=model.nqn,
            status=cast(ClusterStatus, model.status),
            is_re_balancing=model.is_re_balancing,
            is_data_rebalancing=model.is_data_rebalancing,
            active_lvol_migrations=model.active_lvol_migrations,
            is_shrinking=model.is_shrinking,
            is_degraded_by_removal=model.is_degraded_by_removal,
            block_size=model.blk_size,
            distr_ndcs=model.distr_ndcs,
            distr_npcs=model.distr_npcs,
            ha=model.ha_type == "ha",
            utilization_warning=model.cap_warn,
            utilization_critical=model.cap_crit,
            provisioned_capacity_warning=model.prov_cap_warn,
            provisioned_capacity_critical=model.prov_cap_crit,
            node_affinity=model.enable_node_affinity,
            anti_affinity=model.strict_node_anti_affinity,
            enable_failure_domain=model.enable_failure_domain,
            lvol_geometry_enabled=model.lvol_geometry_enabled,
            device_mode=model.device_mode,
            inline_checksum=model.inline_checksum,
            atomic_4k=model.atomic_4k,
            flex_geometry=model.flex_geometry,
            page_copy=model.page_copy,
            md_journal=model.md_journal,
            raid_devices=model.raid_devices,
            multi_attach=model.multi_attach,
            multi_attach_warm_standby=getattr(model, "multi_attach_warm_standby", False) is True,
            secret=model.secret,
            tls_enabled=model.tls,
            max_fault_tolerance=model.max_fault_tolerance,
            backup_enabled=bool(model.backup_config),
            sync_replication=model.sync_replication,
            lost_site=model.lost_site,
            lost_site_state=model.lost_site_state,
            leader_site=model.leader_site,
            stretched_control_plane=model.stretched_control_plane,
            floor_violations=list(model.floor_violations or []),
            fence_loops=FenceLoopDTO.active_from_model(model, time.time()),
            capacity=CapacityStatDTO.from_model(
                stat_obj if stat_obj else StatsObject()
            ),
            snode_api_service=model.snode_api_service,
            spdk_proxy_service=model.spdk_proxy_service,
            spdk_proxy_tls_secret=model.spdk_proxy_tls_secret,
            node_label_suffix=model.node_label_suffix,
            write_protection_v2=model.write_protection_v2,
            default_spdk_image=model.prefixed_image(constants.SIMPLY_BLOCK_SPDK_ULTRA_IMAGE),
            default_spdk_proxy_image=model.prefixed_image(constants.SIMPLY_BLOCK_DOCKER_IMAGE),
        )


class ClusterLogEntryDTO(BaseModel):
    id: UUID
    cluster_id: UUID
    date: datetime
    node_id: str
    event: str
    level: str
    message: str
    storage_id: util.OptionalIndex
    vuid: int | None
    status: str
    #: Where in the control plane the entry came from: cluster, management,
    #: storage, distr or jm.
    domain: str = ''
    #: Who caused it: cli, api or monitor.
    caused_by: str = ''
    #: How often the same occurrence repeated into this entry.
    count: int = 1
    #: The situation reported (EventObj.code), or None on older entries.
    code: str | None = None
    #: The object the entry is about, by its model name (StorageNode,
    #: NVMeDevice, LVol, SnapShot, Pool, Cluster, ...), and its id. None for an
    #: entry about no model, such as a distrib's own event.
    object_kind: str | None = None
    object_id: str | None = None
    #: The storage node the object is on, and the pool, where it has them.
    #: node_id above is not always a node: a device entry carries the device's
    #: own id there.
    object_node_id: str | None = None
    object_pool_id: str | None = None

    @staticmethod
    def from_model(model: EventObj):
        storage_id = (
            model.storage_id if model.storage_id >= 0
            else model.object_dict.get('cluster_device_order')
        )

        message = model.message
        if model.event in ("device_status", "node_status"):
            message = f"{message} ({model.count})"

        object_kind, object_id, object_node_id, object_pool_id = _log_entry_object(model)

        return ClusterLogEntryDTO(
            id=UUID(model.uuid),
            cluster_id=UUID(model.cluster_uuid),
            date=datetime.fromtimestamp(model.date / 1000, tz=UTC),
            node_id=model.node_id,
            event=model.event,
            level=model.event_level,
            message=message,
            storage_id=storage_id,
            vuid=model.vuid if model.vuid > 0 else None,
            status=model.status,
            domain=model.domain,
            caused_by=model.caused_by,
            count=model.count,
            code=model.code or None,
            object_kind=object_kind,
            object_id=object_id,
            object_node_id=object_node_id,
            object_pool_id=object_pool_id,
        )


def _log_entry_object(model: EventObj) -> tuple[str | None, str | None, str | None, str | None]:
    """The kind, id, storage node and pool of the object a log entry is about.

    The object is in ``object_dict``, the model's own dict, so each kind keeps
    its node and pool under its own field names. An entry written about no
    model (a distrib's event) names nothing.
    """
    kind = model.object_name or None
    obj = model.object_dict or {}
    object_id = obj.get('uuid') or None
    if kind is None or object_id is None:
        return None, None, None, None

    node_id = pool_id = None
    if kind == 'StorageNode':
        node_id = object_id
    elif kind == 'Pool':
        pool_id = object_id
    elif kind == 'SnapShot':
        lvol = obj.get('lvol') or {}
        node_id = lvol.get('node_id') or None
        pool_id = obj.get('pool_uuid') or None
    else:
        node_id = obj.get('node_id') or None
        pool_id = obj.get('pool_uuid') or None
    return kind, object_id, node_id, pool_id


class DeviceDTO(BaseModel):
    id: UUID
    cluster_id: UUID
    storage_node_id: UUID
    model: str
    serial_number: str
    nvme_controller: str
    pcie_address: str
    bdev_type: str = "nvme"
    device_path: str = ""
    status: str
    # None => health check not applicable (owning node not ONLINE/DOWN)
    health_check: bool | None
    retries_exhausted: bool
    size: int
    # None until the device joins the cluster map (i.e. while it is `new`)
    cluster_device_order: util.OptionalIndex
    io_error: bool
    is_partition: bool
    nvmf_ips: list[IPv4Address]
    nvmf_nqn: str = ""
    nvmf_port: int = 0
    capacity: CapacityStatDTO
    # The last DeviceHealthAssessmentDTO recorded for the device, verbatim;
    # None until one has been reported.
    health_assessment: dict | None = None

    @staticmethod
    def from_model(model: NVMeDevice, storage_node_id: str, stat_obj: StatsObject | None = None):
        return DeviceDTO(
            id=UUID(model.get_id()),
            cluster_id=UUID(model.cluster_id),
            storage_node_id=UUID(storage_node_id),
            model=model.model_id,
            serial_number=model.serial_number,
            nvme_controller=model.nvme_controller,
            pcie_address=model.pcie_address,
            bdev_type=model.bdev_type,
            device_path=model.device_path,
            status=model.status,
            health_check=model.health_check,
            retries_exhausted=model.retries_exhausted,
            size=model.size,
            cluster_device_order=model.cluster_device_order,
            io_error=model.io_error,
            is_partition=model.is_partition,
            # Empty until the device stack is created, so a `new` device has none
            nvmf_ips=[IPv4Address(ip) for ip in model.nvmf_ip.split(",") if ip],
            nvmf_nqn=model.nvmf_nqn,
            nvmf_port=model.nvmf_port,
            capacity=CapacityStatDTO.from_model(
                stat_obj if stat_obj else StatsObject()
            ),
            health_assessment=getattr(model, 'health_assessment', None) or None,
        )


class ManagementNodeDTO(BaseModel):
    id: UUID
    status: str
    hostname: str
    ip: IPv4Address
    #: The site of a stretched control plane ("" otherwise).
    site: str = ""

    @staticmethod
    def from_model(model: MgmtNode):
        return ManagementNodeDTO(
            id=UUID(model.get_id()),
            status=model.status,
            hostname=model.hostname,
            ip=IPv4Address(model.mgmt_ip),
            site=model.site,
        )


class ControlPlaneLeaseDTO(BaseModel):
    holder_site: str
    holder_host: str
    epoch: int
    state: str
    expires_at: str
    state_since: str
    released_by: str


class SiteReadinessDTO(BaseModel):
    site: str
    role: str
    holds_lease: bool
    mgmt_nodes_online: int
    mgmt_nodes_total: int
    storage_nodes_online: int
    storage_nodes_total: int
    fdb_lag_seconds: float | None
    fdb_data_state: str
    #: Every red readiness gate; empty = the site may take the lead.
    problems: list[str]
    failback_ready: bool

    @staticmethod
    def from_readiness(r):
        return SiteReadinessDTO(
            site=r.site, role=r.role, holds_lease=r.holds_lease,
            mgmt_nodes_online=r.mgmt_nodes_online, mgmt_nodes_total=r.mgmt_nodes_total,
            storage_nodes_online=r.storage_nodes_online, storage_nodes_total=r.storage_nodes_total,
            fdb_lag_seconds=r.fdb_lag_seconds, fdb_data_state=r.fdb_data_state,
            problems=list(r.problems), failback_ready=r.ready,
        )


class ControlPlaneStatusDTO(BaseModel):
    cluster_id: UUID
    stretched_control_plane: bool
    #: The site of the control plane that answered.
    local_site: str
    #: single | leader | standby | draining | disconnected
    mode: str
    mode_reason: str
    leader_site: str
    lease: ControlPlaneLeaseDTO | None
    fdb_region_lag_seconds: float | None
    fdb_data_state: str
    sites: list[SiteReadinessDTO]

    @staticmethod
    def from_status(s):
        lease = s.lease
        return ControlPlaneStatusDTO(
            cluster_id=UUID(s.cluster_id),
            stretched_control_plane=s.stretched,
            local_site=s.local_site,
            mode=s.mode,
            mode_reason=s.mode_reason,
            leader_site=s.leader_site,
            lease=ControlPlaneLeaseDTO(
                holder_site=lease.holder_site, holder_host=lease.holder_host, epoch=lease.epoch,
                state=lease.state, expires_at=lease.expires_at, state_since=lease.state_since,
                released_by=lease.released_by) if lease else None,
            fdb_region_lag_seconds=s.fdb_lag_seconds,
            fdb_data_state=s.fdb_data_state,
            sites=[SiteReadinessDTO.from_readiness(r) for r in s.sites],
        )


class StoragePoolDTO(BaseModel):
    id: UUID
    cluster_id: UUID
    name: str
    status: StoragePoolStatus
    max_size: util.Unsigned
    volume_max_size: util.Unsigned
    max_rw_iops: util.Unsigned
    max_rw_mbytes: util.Unsigned
    max_r_mbytes: util.Unsigned
    max_w_mbytes: util.Unsigned
    capacity: CapacityStatDTO | None
    dhchap: bool = False
    allowed_hosts: list[util.NQN] = []

    @staticmethod
    def from_model(model: Pool, stat_obj: StatsObject | None = None):
        return StoragePoolDTO(
            id=UUID(model.get_id()),
            cluster_id=UUID(model.cluster_id),
            name=model.pool_name,
            status=cast(StoragePoolStatus, model.status),
            max_size=model.pool_max_size,
            volume_max_size=model.lvol_max_size,
            max_rw_iops=model.max_rw_ios_per_sec,
            max_rw_mbytes=model.max_rw_mbytes_per_sec,
            max_r_mbytes=model.max_r_mbytes_per_sec,
            max_w_mbytes=model.max_w_mbytes_per_sec,
            dhchap=getattr(model, 'dhchap', False),
            allowed_hosts=list(getattr(model, 'allowed_hosts', [])),
            capacity=CapacityStatDTO.from_model(stat_obj) if stat_obj else None,
        )


class SnapshotDTO(BaseModel):
    id: UUID
    name: str
    status: str
    health_check: bool
    size: util.Unsigned
    used_size: util.Unsigned
    migrating: bool
    lvol: util.UrlPath | None
    created_at: datetime
    group_id: str
    group_seq: int


    @staticmethod
    def from_model(
        model: SnapShot, request: Request, cluster_id, pool_id
    ):
        is_migrating = False
        if model.lvol is not None:
            active_mig = migration_controller.get_active_migration_for_lvol(
                model.lvol.uuid
            )
            is_migrating = active_mig is not None

        return SnapshotDTO(
            id=model.get_id(),
            name=model.snap_name,
            status=model.status,
            health_check=model.health_check,
            size=model.size,
            used_size=model.used_size,
            migrating=is_migrating,
            created_at=datetime.fromtimestamp(model.created_at, tz=UTC),
            group_id=model.group_id,
            group_seq=model.group_seq,
            lvol=str(
                request.url_for(
                    #"clusters:pools:volumes:detail",
                    "clusters:storage-pools:volumes:detail",
                    cluster_id=cluster_id,
                    pool_id=pool_id,
                    volume_id=model.lvol.get_id(),
                )
            )
            if model.lvol is not None
            else None,
        )


class StorageNodeDTO(BaseModel):
    id: UUID
    cluster_id: UUID
    secondary_node_id: UUID | None
    # The node's second HA replica. A drain prefers migration targets whose
    # replica set does not include the node being removed.
    tertiary_node_id: UUID | None = None
    status: StorageNodeStatus
    uptime: timedelta | None
    hostname: str
    host_nqn: str
    cpu_total_count: util.Unsigned
    cpu_spdk_count: util.Unsigned
    cpu_poller_count: util.Unsigned
    memory: util.Unsigned
    hugepage_memory: util.Unsigned
    spdk_mem: int
    lvols: int
    lvols_max: util.Unsigned
    snapshots_max: util.Unsigned
    rpc_port: util.Port
    lvol_subsys_port: util.Port
    hublvol_port: util.Port
    nvmf_port: util.Port
    mgmt_ip: IPv4Address
    # None => health check not applicable (node not ONLINE/DOWN)
    health_check: bool | None
    device_count: int
    online_device_count: int
    failure_domain: int
    # Sync replication: the site the node was added to ("" off a sync cluster).
    site: str = ""
    # The NUMA socket the node runs on. A host running one node per socket
    # reports several nodes at one address, and this is what tells them apart.
    socket: util.Unsigned = 0
    # The images the control plane starts the node with: those of its last add
    # or restart, behind the cluster's image prefix.
    spdk_image: str = ""
    spdk_proxy_image: str = ""
    capacity: CapacityStatDTO

    @staticmethod
    def from_model(model: StorageNode, stat_obj: StatsObject | None = None):
        return StorageNodeDTO(
            id=UUID(model.get_id()),
            cluster_id=UUID(model.cluster_id),
            secondary_node_id=UUID(model.secondary_node_id) if model.secondary_node_id else None,
            tertiary_node_id=UUID(model.tertiary_node_id) if model.tertiary_node_id else None,
            status=cast(StorageNodeStatus, model.status),
            uptime=model.uptime(),
            hostname=model.hostname,
            host_nqn=model.host_nqn,
            cpu_total_count=model.cpu,
            cpu_spdk_count=len(hexa_to_cpu_list(model.spdk_cpu_mask)),
            cpu_poller_count=len(model.poller_cpu_cores),
            memory=model.memory,
            hugepage_memory=model.hugepages,
            spdk_mem=model.spdk_mem,
            lvols=model.lvols,
            lvols_max=model.max_lvol,
            snapshots_max=model.max_snap,
            rpc_port=model.rpc_port,
            lvol_subsys_port=model.lvol_subsys_port,
            hublvol_port=model.get_hublvol_port(),
            nvmf_port=model.nvmf_port,
            mgmt_ip=IPv4Address(model.mgmt_ip),
            health_check=model.health_check,
            device_count=len(model.nvme_devices),
            online_device_count=len([device for device in model.nvme_devices if device.status == "online" ]),
            failure_domain=model.failure_domain,
            site=model.site,
            socket=model.socket,
            spdk_image=model.spdk_image,
            spdk_proxy_image=model.spdk_proxy_image,
            capacity=CapacityStatDTO.from_model(
                stat_obj if stat_obj else StatsObject()
            ),
        )


class TaskDTO(BaseModel):
    id: UUID
    cluster_id: UUID
    device_id: UUID | None
    storage_node_id: UUID | None
    status: TaskStatus
    canceled: bool
    function_name: TaskFunctionName
    function_params: dict
    function_result: str
    max_retry: util.Unsigned | None
    retry: util.Unsigned

    @staticmethod
    def from_model(model: JobSchedule):
        return TaskDTO(
            id=UUID(model.uuid),
            cluster_id=UUID(model.cluster_id),
            device_id=UUID(model.device_id) if model.device_id != "" else None,
            storage_node_id=UUID(model.node_id)
            if model.node_id != ""
            else None,
            status=cast(TaskStatus, model.status),
            canceled=model.canceled,
            function_name=cast(TaskFunctionName, model.function_name),
            function_params=model.function_params,
            function_result=model.function_result,
            max_retry=model.max_retry if model.max_retry >= 0 else None,
            retry=model.retry,
        )


class VolumeDTO(BaseModel):
    id: UUID
    cluster_id: UUID
    storage_node_id: UUID
    name: str
    status: str
    health_check: bool
    io_error: bool
    migrating: bool
    nqn: str
    hostname: str
    priority_class: util.Unsigned
    namespace: str
    fabric: str
    nodes: list[util.UrlPath]
    port: util.Port
    size: util.Unsigned
    ndcs: int
    npcs: int
    pool_uuid: str
    pool_name: str
    pvc_name: str = ""
    snapshot_name: str = ""
    blobid: int
    ns_id: int
    cloned_from: util.UrlPath | None
    high_availability: bool
    do_replicate: bool = False
    max_namespace_per_subsys: int
    max_rw_iops: util.Unsigned
    max_rw_mbytes: util.Unsigned
    max_r_mbytes: util.Unsigned
    max_w_mbytes: util.Unsigned
    allowed_hosts: list[util.NQN]
    policy: str
    capacity: CapacityStatDTO
    rep_info: dict | None = None
    from_source: bool = True
    group_id: str = ""
    group_seq: int = 0

    @staticmethod
    def from_model(
        model: LVol,
        request: Request,
        cluster_id: str,
        stat_obj: StatsObject | None = None,
        rep_info=None,
    ):
        active_mig = migration_controller.get_active_migration_for_lvol(model.uuid)
        _db = DBController()
        eff_policy = _db.get_policy_for_lvol(model)
        # Surface consistency-group membership (design §10): the migration
        # webhook (§9.5) reads group_id to decide whether a volume is a member.
        # group_id is the denormalized field on the volume; group_seq is the
        # group's latest generation, resolved only for an actual member.
        _grp_seq = 0
        if model.group_id:
            try:
                _grp_seq = _db.get_consistency_group_by_id(model.group_id).last_group_seq
            except KeyError:
                # Missing/deleted consistency-group record is tolerated here;
                # keep default group_seq=0 for non-resolvable membership.
                _grp_seq = 0
        return VolumeDTO(
            id=UUID(model.get_id()),
            cluster_id=UUID(cluster_id),
            storage_node_id=UUID(model.node_id),
            name=model.lvol_name,
            status=model.status,
            health_check=model.health_check,
            io_error=model.io_error,
            migrating=active_mig is not None,
            nqn=model.nqn,
            hostname=model.hostname,
            priority_class=model.lvol_priority_class,
            namespace=model.namespace,
            fabric=model.fabric,
            nodes=[
                str(
                    request.url_for(
                        "clusters:storage-nodes:detail",
                        cluster_id=cluster_id,
                        storage_node_id=node_id,
                    )
                )
                for node_id in model.nodes
            ],
            port=model.subsys_port,
            size=model.size,
            cloned_from=str(
                request.url_for(
                    "clusters:storage-pools:snapshots:detail",
                    cluster_id=cluster_id,
                    pool_id=model.pool_uuid,
                    snapshot_id=model.cloned_from_snap,
                )
            )
            if model.cloned_from_snap
            else None,
            high_availability=model.ha_type == "ha",
            pool_uuid=model.pool_uuid,
            pool_name=model.pool_name,
            pvc_name=model.pvc_name,
            snapshot_name=model.snapshot_name,
            ndcs=model.ndcs,
            npcs=model.npcs,
            blobid=model.blobid,
            ns_id=model.ns_id,
            do_replicate=model.do_replicate,
            max_namespace_per_subsys=model.max_namespace_per_subsys,
            max_rw_iops=model.rw_ios_per_sec,
            max_rw_mbytes=model.rw_mbytes_per_sec,
            max_r_mbytes=model.r_mbytes_per_sec,
            max_w_mbytes=model.w_mbytes_per_sec,
            allowed_hosts=[h["nqn"] for h in (model.allowed_hosts or [])],
            policy=eff_policy.policy_name if eff_policy else "",
            capacity=CapacityStatDTO.from_model(
                stat_obj if stat_obj else StatsObject()
            ),
            rep_info=rep_info,
            from_source=model.from_source,
            group_id=model.group_id,
            group_seq=_grp_seq,
        )


#: A resolved backup configuration as the API exchanges it, in both directions:
#: the response body of the backup-config GET, and the request body of discover.
#: Both name a bucket -- one reads back what a cluster resolved, and the other
#: points at somebody else's bucket, which only the caller can name.
#:
#: An alias rather than a hand-copied duplicate, because the two shapes are
#: identical today and a copy would only drift. It is still a name of its own, so
#: the wire format can diverge from ``BackupConfig`` later by turning this into a
#: real class, without touching a single route signature.
BackupConfigDTO = BackupConfig

#: The same configuration as the cluster-create request body takes it, where the
#: bucket is the one field a caller cannot supply: it is derived from the id of
#: the cluster the request is asking to create. ``Cluster.set_backup_config``
#: resolves it, so this shape reaches nothing beyond that call.
UnresolvedBackupConfigDTO = UnresolvedBackupConfig

#: A cluster's external KMS configuration, as the cluster-create request body
#: takes it and as ``Cluster.set_kms_settings`` resolves it -- a discriminated
#: union over backends (``provider``), not exposed in any response (write-only,
#: like ``UnresolvedBackupConfigDTO``'s configuration is -- ``ClusterDTO`` only
#: ever surfaces a derived boolean, never the raw backup config either).
KMSSettingsDTO = KMSSettings

#: Where a set of backups lives, without the credentials to reach it. Carried
#: inside an export rather than named beside one: the manifests describe objects
#: and not where they are, so the document that collects them says instead.
BackupLocationDTO = BackupLocation

#: A backup's manifest as the API exchanges it: the response body of
#: export/discover and the entries of an inline import.
#:
#: An alias for the same reason ``BackupConfigDTO`` is one -- except that here the
#: shapes have a reason to stay locked together, since the wire form of a manifest
#: is also its form in the bucket. Naming it separately still lets the API grow a
#: field the stored document does not have.
BackupManifestDTO = BackupManifest

#: Backups as export and inline import exchange them: manifests grouped by the
#: bucket they live in. Grouped because one cluster can hold backups in several
#: -- its own and any it imported -- so a single location cannot describe them.
BackupExportDTO = BackupExport


class BackupDTO(BaseModel):
    id: UUID
    s3_id: int
    lvol_id: UUID
    lvol_name: str
    snapshot_id: UUID
    snapshot_name: str
    node_id: UUID
    status: str

    #: Absent for a full backup, which is the root of its chain. The record
    #: spells that "", as it does every unset id; the wire says null, the way
    #: ``DeviceDTO`` and ``LVolDTO`` already do for theirs.
    prev_backup_id: UUID | None = None

    size: int
    created_at: int
    completed_at: int
    encrypted: bool

    #: The group backup this copy is a member of, when it belongs to a
    #: consistency-group backup; null for a standalone single-volume backup. The
    #: id is the group backup's composite ``cluster_id/uuid``, and ``group_seq``
    #: is its generation. The operator mirrors these onto
    #: ``StorageBackup.status.source.group`` so the members of one generation are
    #: legible as a unit.
    group_backup_id: str | None = None
    group_seq: int = 0
    #: The namespace cap of the subsystem the source volume shared (1: its own
    #: subsystem); a restore recreates the same sharing. 0 for a record from
    #: before the field was kept.
    max_namespace_per_subsys: int = 0

    @staticmethod
    def from_model(model: Backup):
        return BackupDTO(
            id=UUID(model.uuid),
            s3_id=model.s3_id,
            lvol_id=UUID(model.lvol_id),
            lvol_name=model.lvol_name,
            snapshot_id=UUID(model.snapshot_id),
            snapshot_name=model.snapshot_name,
            node_id=UUID(model.node_id),
            status=model.status,
            prev_backup_id=UUID(model.prev_backup_id) if model.prev_backup_id else None,
            size=model.size,
            created_at=model.created_at,
            completed_at=model.completed_at,
            encrypted=model.encrypted,
            group_backup_id=model.group_backup_id or None,
            group_seq=model.group_seq,
            max_namespace_per_subsys=model.max_namespace_per_subsys,
        )


#: A group backup's self-describing document as the API exchanges it: the body of
#: the group-backups export GET and of an inline group-backups import. An alias
#: for the same reason ``BackupExportDTO`` is one -- the wire form and the stored
#: form are one shape, and naming it here still lets the API diverge later.
GroupBackupExportDTO = GroupBackupExport

#: A group backup's manifest as discover returns it, read from a bucket's
#: ``groups/`` prefix with no cluster reference. An alias like ``BackupManifestDTO``.
GroupBackupManifestDTO = GroupBackupManifest


def _bare_uuid(composite_id: str) -> UUID:
    """The UUID of a ``cluster_id/uuid`` record id. A DTO names the cluster once,
    in ``cluster_id``, and every other object by its bare UUID."""
    return UUID(composite_id.split('/')[-1])


class GroupBackupDTO(BaseModel):
    """A consistency-group backup: the member backups of one generation as one
    all-or-nothing unit."""
    id: UUID
    cluster_id: UUID
    #: The consistency group the generation was taken from.
    consistency_group_id: UUID
    consistency_group_name: str
    group_seq: int
    status: str
    #: The member backups, one per member volume of the generation. Each member
    #: backup carries its own volume; GET .../members/ returns the records.
    member_backup_ids: list[UUID]
    size: int
    created_at: datetime
    #: When the group backup committed: every member completed and the group
    #: manifest was published. None until then.
    completed_at: datetime | None = None
    #: Why the group backup failed. None unless it did.
    error_message: str | None = None

    @staticmethod
    def from_model(model: GroupBackup):
        return GroupBackupDTO(
            id=UUID(model.uuid),
            cluster_id=UUID(model.cluster_id),
            consistency_group_id=_bare_uuid(model.consistency_group_id),
            consistency_group_name=model.consistency_group_name,
            group_seq=model.group_seq,
            status=model.status,
            member_backup_ids=[_bare_uuid(b) for b in model.member_backup_ids],
            size=model.size,
            created_at=datetime.fromtimestamp(model.created_at, tz=UTC),
            completed_at=(datetime.fromtimestamp(model.completed_at, tz=UTC)
                          if model.completed_at else None),
            error_message=model.error_message or None,
        )


class BackupPolicyDTO(BaseModel):
    id: UUID
    name: str
    max_versions: int
    max_age: str
    backup_schedule: str
    status: str

    @staticmethod
    def from_model(model: BackupPolicy):
        return BackupPolicyDTO(
            id=UUID(model.uuid),
            name=model.policy_name,
            max_versions=model.max_versions,
            max_age=model.max_age_display,
            backup_schedule=model.backup_schedule or "",
            status=model.status,
        )


def _record_uuid(record_id: str) -> UUID:
    """Replication records carry a composite ``cluster_id/uuid`` id."""
    return UUID(record_id.split('/')[-1])


class ReplicationTargetDTO(BaseModel):
    id: UUID
    cluster_id: UUID
    target_name: str
    target_cluster_id: UUID
    target_pool_uuid: util.OptionalUUID
    timeout_sec: util.Unsigned
    status: ReplicationTargetStatus
    #: Root URL of the peer control plane that manages target_cluster_id; null
    #: when it is this control plane. The peer's credential is never returned.
    peer_endpoint: str | None = None

    @staticmethod
    def from_model(model: ReplicationTarget):
        return ReplicationTargetDTO(
            id=UUID(model.uuid),
            cluster_id=UUID(model.cluster_id),
            target_name=model.target_name,
            target_cluster_id=UUID(model.target_cluster_id),
            target_pool_uuid=UUID(model.target_pool_uuid) if model.target_pool_uuid else None,
            timeout_sec=model.timeout_sec,
            status=cast(ReplicationTargetStatus, model.status),
            peer_endpoint=model.peer_endpoint or None,
        )


class ReplicationPolicyDTO(BaseModel):
    id: UUID
    cluster_id: UUID
    policy_name: str
    target_id: UUID
    interval_min: util.Unsigned
    mode: ReplicationMode
    keep_replicated: int
    status: ReplicationPolicyStatus
    #: The declared RPO objective, in seconds; null when the operator
    #: declared none, in which case the derived lag budget applies.
    rpo_target_seconds: util.OptionalUnsigned = None
    consistency_group: bool = False
    #: Pinned placement of the policy's consistency group, set by its first
    #: member: every further member volume must be created on this node/LVS.
    #: The operator reads these to place new volumes; null until the first
    #: member joins (or for a policy without a consistency group).
    group_node_id: util.OptionalUUID = None
    group_lvs_name: str = ""
    group_last_seq: int = 0

    @staticmethod
    def from_model(model: ReplicationPolicy, group: ConsistencyGroup | None = None):
        return ReplicationPolicyDTO(
            id=UUID(model.uuid),
            cluster_id=UUID(model.cluster_id),
            policy_name=model.policy_name,
            target_id=_record_uuid(model.target_id),
            interval_min=model.interval_min,
            mode=cast(ReplicationMode, model.mode),
            keep_replicated=model.keep_replicated,
            status=cast(ReplicationPolicyStatus, model.status),
            rpo_target_seconds=getattr(model, 'rpo_target_seconds', 0) or None,
            consistency_group=bool(getattr(model, 'consistency_group', False)),
            group_node_id=UUID(group.node_id) if group is not None and group.node_id else None,
            group_lvs_name=group.lvs_name if group is not None else "",
            group_last_seq=group.last_group_seq if group is not None else 0,
        )


class ConsistencyGroupDTO(BaseModel):
    """A standalone consistency group summary (design §10)."""
    id: UUID
    cluster_id: UUID
    name: str
    node_id: util.OptionalUUID = None
    lvs_name: str = ""
    policy_id: util.OptionalUUID = None
    member_count: int
    last_group_seq: int

    @staticmethod
    def from_model(model: ConsistencyGroup):
        current = sum(1 for m in (model.members or {}).values()
                      if m.get("removed_seq", 0) == 0)
        return ConsistencyGroupDTO(
            id=UUID(model.uuid),
            cluster_id=UUID(model.cluster_id),
            name=model.group_name,
            node_id=UUID(model.node_id) if model.node_id else None,
            lvs_name=model.lvs_name,
            # The group carries its replication policy (attach_group_policy sets
            # group.policy_id); expose it so a client can find the group's policy
            # without the placement/flag heuristic, which a group-first attach
            # leaves empty.
            policy_id=UUID(model.policy_id.split('/')[-1]) if model.policy_id else None,
            member_count=current,
            last_group_seq=model.last_group_seq,
        )


class ConsistencyGroupMemberDTO(BaseModel):
    """One current member of a consistency group (design §10 /members)."""
    lvol_id: str
    joined_seq: int
    removed_seq: int
    node_id: str
    lvs_name: str
    online: bool


class ConsistencyGroupMemberJoinDTO(BaseModel):
    """Request body for the late join of an existing volume (design §4.5)."""
    lvol_id: str


class ConsistencyGroupColocationDTO(BaseModel):
    """The subsystem move a late join would end in, computed against the state
    the pinned node has once the join's migration landed. Nothing is reserved.
    ``target_nqn`` is empty for a fresh subsystem (``target_is_new``), and
    ``refusal`` names why the group could not be brought into one subsystem:
    ``SubsystemLimitReached: ...`` is final (the join would be refused for
    it); ``SubsystemBusy: ...`` is a subsystem held by an active migration or
    move, which ends, so the join is waited, not refused."""
    target_nqn: str = ""
    target_is_new: bool = False
    moving_lvol_ids: list[str] = []
    refusal: str = ""


class ConsistencyGroupJoinPlanDTO(BaseModel):
    """The steps a late join of an existing volume takes (co-location design
    §5): ``migrate`` (live-migrate ``migrate_lvol_ids`` to ``target_node_id``
    first), ``join``, ``colocate`` (move into ``target_nqn``). ``colocation``
    is absent when the group has no other member to share a subsystem with."""
    steps: list[str]
    target_node_id: str = ""
    migrate_lvol_ids: list[str] = []
    target_nqn: str = ""
    colocation: ConsistencyGroupColocationDTO | None = None


class ConsistencyGroupSubsystemMoveCreateDTO(BaseModel):
    """Request body for a subsystem move. With ``purpose`` ``join`` (the
    default), ``lvol_id`` is the member that just joined and the group is
    brought into one subsystem. With ``leave``, ``lvol_id`` is a member about
    to leave, and its namespace moves out of the subsystem it shares into a
    fresh one of its own. A retry with the same ``request_id`` answers with
    the same move."""
    lvol_id: str
    request_id: Annotated[str, Field(min_length=1, max_length=128)]
    purpose: Literal["join", "leave"] = "join"


class ConsistencyGroupSubsystemMoveVolumeDTO(BaseModel):
    """One volume whose namespace changes subsystem: where it is exported
    from and at which nsid, its wire identity, and its nsid in the target."""
    lvol_id: str
    source_nqn: str = ""
    source_nsid: int = 0
    ns_uuid: str = ""
    nguid: str = ""
    target_nsid: int = 0


class ConsistencyGroupSubsystemMoveDTO(BaseModel):
    """A consistency group's subsystem move. ``id`` is empty, and ``volumes``
    too, when nothing had to move. ``namespaces_at`` is ``source`` or
    ``target``; ``deadline`` is the hosts' suspend deadline in Unix seconds
    the move was started under (0 before it started)."""
    id: str
    request_id: str = ""
    target_nqn: str = ""
    target_is_new: bool = False
    namespaces_at: str = "source"
    deadline: int = 0
    status: str = ""
    purpose: str = "join"
    volumes: list[ConsistencyGroupSubsystemMoveVolumeDTO] = []

    @classmethod
    def from_record(cls, record: dict) -> "ConsistencyGroupSubsystemMoveDTO":
        fields = {k: record[k] for k in ("id", "request_id", "target_nqn", "target_is_new",
                                         "namespaces_at", "deadline", "status", "purpose")
                  if k in record}
        volumes = [ConsistencyGroupSubsystemMoveVolumeDTO(
            **{k: v[k] for k in ConsistencyGroupSubsystemMoveVolumeDTO.model_fields if k in v})
            for v in record.get("volumes") or []]
        return cls(**fields, volumes=volumes)


class ConsistencyGroupSubsystemMovePrepareDTO(BaseModel):
    """Request body for preparing a move: ``host_nqn`` asks for the target
    subsystem's connect entries for that host."""
    host_nqn: str | None = None


class ConsistencyGroupSubsystemMovePreparedDTO(BaseModel):
    """A prepared move, and the connect entries of its target subsystem for
    the requested host, shaped like the volume connect route's."""
    move: ConsistencyGroupSubsystemMoveDTO
    connect: list[dict] = []


class ConsistencyGroupSubsystemMoveStartDTO(BaseModel):
    """Request body for moving the namespaces: the hosts' suspend deadline in
    Unix seconds. The move refuses to begin once it has passed."""
    deadline: util.Unsigned


class ConsistencyGroupColocateDTO(BaseModel):
    """Request body for moving a member into its group's subsystem."""
    client_swap_ready: bool = False


class ConsistencyGroupMigrationCreateDTO(BaseModel):
    """Request body for a consistency-group migration: the group's scope (its
    members, every subsystem sibling, transitively) moves to the node."""
    target_node_id: str
    host_nqn: str | None = None


class ConsistencyGroupMigrationItemDTO(BaseModel):
    nqn: str
    kind: str
    id: str
    lvol_ids: list[str]
    connect_strings: list[dict] = []


class ConsistencyGroupMigrationDTO(BaseModel):
    target_node_id: str = ""
    status: str = "none"
    items: list[ConsistencyGroupMigrationItemDTO] = []


class ConsistencyGroupGenerationMemberDTO(BaseModel):
    lvol_id: str
    snapshot_id: str
    ready: bool


class ConsistencyGroupGenerationDTO(BaseModel):
    """One generation of a consistency group (design §6.3)."""
    group_seq: int
    created_at: int
    expected: int
    present: int
    complete: bool
    members: list[ConsistencyGroupGenerationMemberDTO]


class ReplicationRelationshipDTO(BaseModel):
    replication_id: UUID
    source_lvol_id: util.OptionalUUID
    target_lvol_id: util.OptionalUUID
    source_cluster_id: util.OptionalUUID
    target_cluster_id: util.OptionalUUID
    target_pool_id: util.OptionalUUID = None
    mode: ReplicationMode
    state: ReplicationState
    direction: ReplicationDirection
    target_nqn: str
    target_ns_id: int
    is_source: bool
    active: str | None = None
    active_lvol_id: util.OptionalUUID = None


class ReplicationStatusDTO(BaseModel):
    """The typed steady-state replication status of one volume.

    Serves what ``lvol_controller.get_replication_info`` computes, for the
    volume's WHOLE replicated life — unlike ``ReplicationRelationshipDTO``,
    which only exists once a cutover or fail-over has created a relationship
    record. ``state: not_replicating, role: none`` is a valid answer, never a
    404, because the csi-addons adapter polls this on every reconcile.
    """
    role: ReplicationRole
    state: ReplicationHealthState
    #: Creation time of the newest fully replicated snapshot; null until the
    #: first snapshot lands on the peer.
    last_replicated_at: datetime | None = None
    lag_seconds: util.OptionalUnsigned = None
    lag_budget_seconds: util.OptionalUnsigned = None
    outstanding_count: util.Unsigned = 0
    outstanding_bytes: util.Unsigned = 0
    #: Shipping tasks currently suspended on errors.
    failing_count: util.Unsigned = 0
    #: Whether any shipping task exhausted its retries and gave up.
    max_retry_reached: bool = False
    #: Size and duration of the last completed shipping cycle.
    last_cycle_bytes: util.OptionalUnsigned = None
    last_cycle_seconds: util.OptionalUnsigned = None
    #: A divergence catch-up (fail-back reversal or final cutover) in flight.
    resyncing: bool = False

    @staticmethod
    def from_info(info: dict) -> 'ReplicationStatusDTO':
        last_replicated_at = info.get('last_replicated_at')
        return ReplicationStatusDTO(
            role=info.get('role', 'none'),
            state=info.get('state', 'not_replicating'),
            last_replicated_at=(datetime.fromtimestamp(last_replicated_at, tz=UTC)
                                if last_replicated_at is not None else None),
            lag_seconds=info.get('lag_seconds'),
            lag_budget_seconds=info.get('lag_budget_seconds'),
            outstanding_count=info.get('outstanding_count', 0),
            outstanding_bytes=info.get('outstanding_bytes', 0),
            failing_count=info.get('failing_count', 0),
            max_retry_reached=bool(info.get('max_retry_reached', 0)),
            last_cycle_bytes=info.get('last_cycle_bytes'),
            last_cycle_seconds=info.get('last_cycle_seconds'),
            resyncing=bool(info.get('resyncing', False)),
        )

    @staticmethod
    def from_sync_status(status: VolumeSyncStatus) -> 'ReplicationStatusDTO':
        """A sync-replication volume's status in the async DTO (the
        csi-addons adapter's existing read)."""
        return ReplicationStatusDTO(**_sync_health(status))


class SyncReplicationStatusDTO(BaseModel):
    """The sync-replication status of a volume or consistency group seen from
    one site (``GET .../replication/sync-status?site=``).

    Everything but ``role`` is cluster-wide (the worst over every LVS), so
    every volume and group answers the same: csi-addons' GetReplicationStatus
    (``state``, ``last_replicated_at``, ``lag_seconds``, ``bytes_behind``,
    ``diverged``) and GetSecondaryReadiness (``peer_ready = completed and not
    degraded and not resyncing``).
    """
    site: str
    role: SyncReplicationRole
    state: SyncReplicationState
    #: Now while healthy; else the last known in-sync time (null: not known).
    last_replicated_at: datetime | None = None
    lag_seconds: util.OptionalUnsigned = None
    #: Upper bound: unsynced pages x page size.
    bytes_behind: util.Unsigned = 0
    diverged: bool
    #: Every distrib replicates in mode ``full``.
    completed: bool
    degraded: bool
    resyncing: bool
    peer_ready: bool

    @staticmethod
    def from_status(status: VolumeSyncStatus | GroupSyncStatus) -> 'SyncReplicationStatusDTO':
        cluster = status.cluster
        return SyncReplicationStatusDTO(
            site=status.site,
            role=cast(SyncReplicationRole, status.role),
            state=cast(SyncReplicationState, cluster.state),
            last_replicated_at=cluster.last_replicated_at,
            lag_seconds=cluster.lag_seconds,
            bytes_behind=cluster.bytes_behind,
            diverged=cluster.diverged,
            completed=cluster.completed,
            degraded=cluster.degraded,
            resyncing=cluster.resyncing,
            peer_ready=cluster.peer_ready,
        )


class SyncPromoteResultDTO(BaseModel):
    """A completed sync-replication promote of one volume: its connection
    entries on the promoted site (that site's triplet only)."""
    lvol_id: UUID
    connection_strings: list[NvmeConnectEntry]

    @staticmethod
    def from_result(connection_strings: dict) -> list['SyncPromoteResultDTO']:
        return [SyncPromoteResultDTO(lvol_id=UUID(lvol_id), connection_strings=entries)
                for lvol_id, entries in connection_strings.items()]


class SiteNodeDTO(BaseModel):
    """A node of a site, as the site record lists it. ``id`` is the storage
    node's id (``StorageNodeDTO.id``)."""
    id: str
    status: StorageNodeStatus
    mgmt_ip: str


class SiteRecordDTO(BaseModel):
    """What the control plane records about one site of a sync-replication
    cluster (``GET /clusters/{id}/sites/{site}/status``, and the 200 answers
    of ``fence`` / ``unfence``): ``lost`` when the cluster records it as its
    lost site, ``state`` that record's ``lost_site_state`` (``draining`` /
    ``down`` written by the storage-node monitor, ``fencing`` / ``done``
    by a fence), the latest site-level fence task, the site's nodes."""
    site: str
    lost: bool
    state: Literal["", "draining", "down", "fencing", "done"]
    fence_task_id: UUID | None = None
    nodes: list[SiteNodeDTO]

    @staticmethod
    def from_record(record: SiteRecord) -> 'SiteRecordDTO':
        return SiteRecordDTO(
            site=record.site,
            lost=record.lost,
            state=cast(Literal["", "draining", "down", "fencing", "done"], record.state),
            fence_task_id=UUID(record.fence_task_id) if record.fence_task_id else None,
            nodes=[SiteNodeDTO(id=n.node_id, status=cast(StorageNodeStatus, n.status), mgmt_ip=n.mgmt_ip)
                   for n in record.nodes],
        )


class SiteFenceTaskDTO(BaseModel):
    """A site fence in progress (the 202 answer of ``fence``): the fence task,
    also readable at ``/clusters/{id}/tasks/{task_id}/``."""
    task_id: UUID


class NodeReachabilityDTO(BaseModel):
    """One node's answer to the storage-node monitor's management-address
    probe, run once on demand (``GET /clusters/{id}/reachability``)."""
    id: str
    mgmt_ip: str
    site: str
    reachable: bool

    @staticmethod
    def from_model(model: NodeReachability) -> 'NodeReachabilityDTO':
        return NodeReachabilityDTO(id=model.node_id, mgmt_ip=model.mgmt_ip, site=model.site,
                                   reachable=model.reachable)


def _sync_health(status: VolumeSyncStatus | GroupSyncStatus) -> dict:
    """The async replication-status fields filled from a sync status: role
    ``source`` where served, state ``in_sync`` only while healthy (a catch-up
    in progress is ``degraded`` with ``resyncing`` set)."""
    cluster = status.cluster
    return {
        'role': 'source' if status.role == ROLE_PRIMARY else 'secondary',
        'state': 'in_sync' if cluster.state == STATE_HEALTHY else 'degraded',
        'last_replicated_at': cluster.last_replicated_at,
        'lag_seconds': cluster.lag_seconds,
        'outstanding_bytes': cluster.bytes_behind,
        'resyncing': cluster.resyncing,
    }


class ConsistencyGroupReplicationIntentDTO(BaseModel):
    """Request body to enable or disable group replication (design §14.4).

    A UUID attaches the whole consistency group to that group replication policy;
    an explicit ``null`` detaches it (the group and its members stay grouped by
    label, only replication stops). The field is required, so omitting it is a
    422 rather than an ambiguous no-op.
    """
    replication_policy_id: UUID | None


class ConsistencyGroupLineageMemberDTO(BaseModel):
    """One protected volume of a consistency group: the handle its
    PersistentVolume carries and the volume serving its data now."""
    origin_handle: str
    active_handle: str


class ConsistencyGroupResolutionDTO(BaseModel):
    """Where a consistency group's data lives now (replication_policy_controller.
    resolve_group). ``active_*`` are empty when no group holds a live member."""
    cluster_id: str
    group_id: str
    active_cluster_id: str = ""
    active_group_id: str = ""
    members: list[ConsistencyGroupLineageMemberDTO] = []


class ConsistencyGroupReplicationStatusDTO(BaseModel):
    """The replication status of a consistency group as one unit.

    A group's recovery point is its OLDEST member's, its lag and health its
    WORST member's, and its backlog the sum, because a group is only as
    protected as its slowest, sickest member. Never a 404, matching the
    per-volume ``ReplicationStatusDTO`` (design-csi-addons-replication.md
    §14.4/§14.6).
    """
    role: ReplicationRole
    state: ReplicationHealthState
    member_count: util.Unsigned = 0
    #: Oldest member's newest-replicated time; null until every member has a
    #: recovery point.
    last_replicated_at: datetime | None = None
    #: Worst (largest) member lag; null when the group has no recovery point.
    lag_seconds: util.OptionalUnsigned = None
    outstanding_count: util.Unsigned = 0
    outstanding_bytes: util.Unsigned = 0
    #: A divergence catch-up in flight on any member.
    resyncing: bool = False

    @staticmethod
    def from_info(info: dict) -> 'ConsistencyGroupReplicationStatusDTO':
        last_replicated_at = info.get('last_replicated_at')
        return ConsistencyGroupReplicationStatusDTO(
            role=info.get('role', 'none'),
            state=info.get('state', 'not_replicating'),
            member_count=info.get('member_count', 0),
            last_replicated_at=(datetime.fromtimestamp(last_replicated_at, tz=UTC)
                                if last_replicated_at is not None else None),
            lag_seconds=info.get('lag_seconds'),
            outstanding_count=info.get('outstanding_count', 0),
            outstanding_bytes=info.get('outstanding_bytes', 0),
            resyncing=bool(info.get('resyncing', False)),
        )

    @staticmethod
    def from_sync_status(status: GroupSyncStatus) -> 'ConsistencyGroupReplicationStatusDTO':
        return ConsistencyGroupReplicationStatusDTO(
            member_count=status.member_count, **_sync_health(status))


class ReplicatedSnapshotDTO(BaseModel):
    """A fully replicated snapshot on the secondary, addressed as a cloneable
    object. ``lvol_id`` is the volume the snapshot belongs to on the
    SECONDARY cluster, not the source volume the caller asked about, because
    that is the identity the ordinary CSI clone path resolves a
    ``dataSource`` against.
    """
    snapshot_id: UUID
    cluster_id: UUID
    pool_id: util.OptionalUUID = None
    lvol_id: util.OptionalUUID = None
    size: util.Unsigned
    used_size: util.Unsigned
    created_at: datetime
    group_id: str = ""
    group_seq: util.Unsigned = 0

    @staticmethod
    def from_model(model: SnapShot) -> 'ReplicatedSnapshotDTO':
        return ReplicatedSnapshotDTO(
            snapshot_id=UUID(model.uuid),
            cluster_id=UUID(model.cluster_id),
            pool_id=UUID(model.pool_uuid) if model.pool_uuid else None,
            lvol_id=UUID(model.lvol.get_id()) if model.lvol else None,
            size=model.size,
            used_size=model.used_size,
            created_at=datetime.fromtimestamp(model.created_at, tz=UTC),
            group_id=model.group_id,
            group_seq=model.group_seq,
        )


class ReplicatedGenerationDTO(BaseModel):
    """One complete, fully replicated consistency-group generation, every
    member addressed as a cloneable object on the secondary."""
    group_seq: util.Unsigned
    members: list[ReplicatedSnapshotDTO]


class FailoverResultDTO(BaseModel):
    lvol_id: UUID
    status: FailoverStatus
    detail: str | None = None
    target_lvol_id: util.OptionalUUID = None
    connection_strings: list[NvmeConnectEntry] = []


class MigrationDTO(BaseModel):
    id: UUID
    lvol_id: str
    source_node_id: str
    active_source_node_id: str
    target_node_id: str
    phase: str
    status: str
    snaps_total: int
    snaps_migrated: int
    intermediate_snap_rounds: int
    max_intermediate_snap_rounds: int
    retry_count: int
    max_retries: int
    error_message: str
    started_at: int
    completed_at: int
    connect_strings: list[NvmeConnectEntry] = []

    @staticmethod
    def from_model(model: LVolMigration, connect_strings: list[NvmeConnectEntry] | None = None):
        return MigrationDTO(
            id=UUID(model.uuid),
            lvol_id=model.lvol_id,
            source_node_id=model.source_node_id,
            active_source_node_id=model.active_source_node_id or model.source_node_id,
            target_node_id=model.target_node_id,
            phase=model.phase,
            status=model.status,
            snaps_total=len(model.snap_migration_plan),
            snaps_migrated=len(model.snaps_migrated),
            intermediate_snap_rounds=model.intermediate_snap_rounds,
            max_intermediate_snap_rounds=model.max_intermediate_snap_rounds,
            retry_count=model.retry_count,
            max_retries=model.max_retries,
            error_message=model.error_message or "",
            started_at=model.started_at,
            completed_at=model.completed_at,
            connect_strings=connect_strings or [],
        )


class BatchMigrationDTO(BaseModel):
    id: UUID
    cluster_id: str
    source_node_id: str
    active_source_node_id: str
    target_node_id: str
    target_nqn: str
    phase: str
    status: str
    member_count: int
    error_message: str
    connect_strings: list[NvmeConnectEntry] = []

    @staticmethod
    def from_model(model: LVolMigrationGroup, connect_strings: list[NvmeConnectEntry] | None = None):
        return BatchMigrationDTO(
            id=UUID(model.uuid),
            cluster_id=model.cluster_id,
            source_node_id=model.source_node_id,
            active_source_node_id=model.active_source_node_id or model.source_node_id,
            target_node_id=model.target_node_id,
            target_nqn=model.target_nqn,
            phase=model.phase,
            status=model.status,
            member_count=model.member_count(),
            error_message=model.error_message or "",
            connect_strings=connect_strings or [],
        )


class DeviceHealthInfoDTO(BaseModel):
    """A device's health log, in SPDK's field names whatever it was read with.

    Every metric is optional: an AIO device read through smartctl reports a
    different subset than an NVMe controller does, and a device with no
    health log at all (a virtio disk, a host without smartctl) is
    ``supported=false`` with every metric null -- a 200, not an error.
    """
    id: UUID
    supported: bool = True
    # "spdk" | "nvme-cli" | "smartctl" | "" (unsupported)
    source: str = ""
    model_number: str | None = None
    serial_number: str | None = None
    firmware_revision: str | None = None
    traddr: str | None = None
    critical_warning: int | None = None
    temperature_celsius: int | None = None
    available_spare_percentage: int | None = None
    available_spare_threshold_percentage: int | None = None
    percentage_used: int | None = None
    data_units_read: int | None = None
    data_units_written: int | None = None
    host_read_commands: int | None = None
    host_write_commands: int | None = None
    controller_busy_time: int | None = None
    power_cycles: int | None = None
    power_on_hours: int | None = None
    unsafe_shutdowns: int | None = None
    media_errors: int | None = None
    num_err_log_entries: int | None = None
    warning_temperature_time_minutes: int | None = None
    critical_composite_temperature_time_minutes: int | None = None
    # smartctl's overall smart_status.passed (ATA/SCSI). None for NVMe, whose
    # verdict is critical_warning.
    smart_passed: bool | None = None
    # ATA attributes 5 (Reallocated_Sector_Ct) and 197 (Current_Pending_Sector)
    reallocated_sectors: int | None = None
    pending_sectors: int | None = None

    @staticmethod
    def from_model(model: NVMeDevice, health_info: dict):
        fields = DeviceHealthInfoDTO.model_fields.keys() - {'id'}
        return DeviceHealthInfoDTO(
            id=UUID(model.get_id()),
            **{name: health_info[name] for name in fields if health_info.get(name) is not None},
        )


PerformanceVerdict = Literal["ok", "slow", "unknown"]
SmartVerdict = Literal["ok", "warning", "failing", "unsupported", "unknown"]
_NonNegative = Annotated[float | None, Field(ge=0)]


class DevicePerformanceAssessmentDTO(BaseModel):
    verdict: PerformanceVerdict
    reason: str = ""
    since: AwareDatetime | None = None
    latency_us: _NonNegative = None
    fleet_latency_us: _NonNegative = None
    latency_ratio: _NonNegative = None
    iops_per_tib: _NonNegative = None
    fleet_iops_per_tib: _NonNegative = None
    iops_ratio: _NonNegative = None


class DeviceSmartAssessmentDTO(BaseModel):
    verdict: SmartVerdict
    reason: str = ""
    checked_at: AwareDatetime | None = None


class DeviceHealthAssessmentDTO(BaseModel):
    """A device health verdict computed outside the control plane.

    The Kubernetes operator judges each device's performance against the
    fleet and its SMART log, and records the result here; the control plane
    stores it on the device and raises ``device_slow`` / ``device_unhealthy``
    from it while it is fresh (``reported_at`` + ``valid_seconds``). ``None``
    for ``performance`` or ``smart`` means that half was not assessed.
    """
    reporter: str = ""
    reported_at: AwareDatetime
    valid_seconds: Annotated[int, Field(gt=0)] = 900
    performance: DevicePerformanceAssessmentDTO | None = None
    smart: DeviceSmartAssessmentDTO | None = None


class AlertDTO(BaseModel):
    """One condition that currently needs an operator.

    Deliberately NOT an EventObj. An event is a journal entry -- it happened,
    it is kept forever, and nothing ever retracts it. An alert is a claim
    about the present that goes away by itself when it stops being true, so
    it carries the object it is about and the time the condition started
    rather than the time something was logged. ``id`` is derived from the
    kind and the object, so it is stable across polls and a consumer can
    dedupe on it without keeping state.
    """
    id: str
    kind: str
    severity: AlertSeverity
    status: AlertStatus
    message: str
    cluster_id: UUID
    node_id: UUID | None
    device_id: UUID | None
    since: str | None
    first_seen: str | None
    resolved_at: str | None
    details: dict

    @staticmethod
    def from_alert(alert: dict):
        # Not from_model: alerts are computed, not stored, so there is no core
        # model to convert -- alerts_controller yields these dicts directly.
        return AlertDTO(
            id=alert['id'],
            kind=alert['kind'],
            severity=cast(AlertSeverity, alert['severity']),
            status=cast(AlertStatus, alert.get('status', 'firing')),
            message=alert['message'],
            cluster_id=UUID(alert['cluster_id']),
            node_id=UUID(alert['node_id']) if alert.get('node_id') else None,
            device_id=UUID(alert['device_id']) if alert.get('device_id') else None,
            since=alert.get('since') or None,
            first_seen=alert.get('first_seen') or None,
            resolved_at=alert.get('resolved_at') or None,
            details=alert.get('details') or {},
        )


class MigrationPlanVolumeDTO(BaseModel):
    """One volume of a migration plan (docs/online-migration.md)."""
    lvol_id: str
    name: str = ""
    #: skipped | waiting | replicating | queued | converging | cutting_over | done | failed | canceled
    state: str
    target_node_id: str = ""
    error: str = ""
    bytes_total: util.Unsigned = 0
    bytes_remaining: util.Unsigned = 0
    eta_seconds: util.Unsigned = 0


class MigrationForecastDTO(BaseModel):
    bytes_remaining: util.Unsigned = 0
    eta_seconds: util.Unsigned = 0
    #: Epoch seconds.
    completes_at: util.Unsigned = 0
    throughput_bytes_per_sec: util.Unsigned = 0
    #: False while the forecast still runs on the default throughput.
    throughput_measured: bool = False
    #: False when some source lvstore's volumes are written at least about as
    #: fast as it replicates: their lag never closes, no cutover can start,
    #: and eta_seconds/completes_at are 0.
    converging: bool = True
    #: What the clients write to the volumes still being copied.
    dirty_bytes_per_sec: util.Unsigned = 0
    not_converging_lvs: list[str] = []


class MigrationPlanDTO(BaseModel):
    """A bulk online migration to another cluster. ``id`` is null for a dry run."""
    id: str | None
    name: str = ""
    status: str
    cluster_id: str
    target_cluster_id: str
    delete_source: bool
    created_at: util.Unsigned = 0
    finished_at: util.Unsigned = 0
    volumes: list[MigrationPlanVolumeDTO]
    forecast: MigrationForecastDTO
    #: Risks found at planning time that did not refuse the plan.
    warnings: list[str] = []

    @staticmethod
    def from_model(plan, forecast, dry_run=False):
        return MigrationPlanDTO(
            id=None if dry_run else plan.uuid,
            name=plan.plan_name,
            status=plan.status,
            cluster_id=plan.cluster_id,
            target_cluster_id=plan.target_cluster_id,
            delete_source=plan.delete_source,
            created_at=plan.created_at,
            finished_at=plan.finished_at,
            volumes=[MigrationPlanVolumeDTO(
                lvol_id=v["lvol_id"], name=v.get("name", ""), state=v["state"],
                target_node_id=v.get("target_node_id", ""), error=v.get("error", ""),
                bytes_total=v.get("used_bytes", 0),
                bytes_remaining=v.get("bytes_remaining", 0),
                eta_seconds=v.get("eta_seconds", 0)) for v in plan.volumes],
            forecast=MigrationForecastDTO(**forecast),
            warnings=list(plan.warnings),
        )
