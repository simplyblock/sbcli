import builtins
from typing import Annotated, Literal, Union
from uuid import UUID

from fastapi import APIRouter, HTTPException, Query, Request, Response
from pydantic import BaseModel, Field, computed_field, model_validator
from sse_starlette import EventSourceResponse

from simplyblock_core import cluster_ops, constants
from simplyblock_core import utils as core_utils
from simplyblock_core.cluster_ops import SUPPORTED_ERASURE_CODING_SCHEMES
from simplyblock_core.controllers import (
    device_controller,
    health_controller,
    sync_replication_controller,
)
from simplyblock_core.db_controller import DBController
from simplyblock_core.exceptions import (
    BackupAlreadyConfiguredError,
    ReachabilityAddressError,
)
from simplyblock_core.models.cluster import Cluster as ClusterModel
from simplyblock_web import operations

from .. import util as util
from .._dependencies import Cluster
from .._dtos import (
    BackupConfigDTO,
    ClusterDTO,
    ClusterLogEntryDTO,
    KMSSettingsDTO,
    NodeReachabilityDTO,
    UnresolvedBackupConfigDTO,
)
from .._sse import WATCH_RESPONSES, WatchParam, sse_response
from .alert import api as alert_api
from .arbitration import api as arbitration_api
from .array import api as array_api
from .backup import api as backup_api
from .consistency_group import api as consistency_group_api
from .control_plane import api as control_plane_api
from .group_backup import api as group_backup_api
from .migration_plan import api as migration_plan_api
from .qos import api as qos_api
from .replication import api as replication_api
from .site import api as site_api
from .storage_node import api as storage_node_api
from .storage_pool import api as pool_api
from .subsystem import api as subsystem_api
from .task import api as task_api

api = APIRouter()
db = DBController()


class _ReplicationParams(BaseModel):
    snapshot_replication_target_cluster: str
    snapshot_replication_timeout: int = 0
    target_pool: str | None = None

class _UpdateParams(BaseModel):
    management_image: str | None
    spdk_image: str | None
    restart: bool = Field(False)


class ClusterParams(BaseModel):
    name: str = ""
    blk_size: Literal[512, 4096] = 512
    page_size_in_blocks: Annotated[int, Field(gt=0)] = 2097152
    cap_warn: util.Percent = 0
    cap_crit: util.Percent = 0
    prov_cap_warn: util.Unsigned = 0
    prov_cap_crit: util.Unsigned = 0
    distr_ndcs: int = 1
    distr_npcs: int = 1
    distr_bs: int = 4096
    distr_chunk_bs: int = 4096
    ha_type: Literal['single', 'ha'] = 'ha'
    qpair_count: int = 256
    max_queue_size: int = 128
    inflight_io_threshold: int = 4
    enable_node_affinity: bool = False
    strict_node_anti_affinity: bool = False
    # Every data device is protected below simplyblock (hardware RAID LUN, md
    # or dm RAID): data-device floor n+k instead of n+2k. Immutable.
    raid_devices: bool = False
    # Multi-attach array LUN mode (1+0, FTT from LUN takeover). Requires
    # raid_devices, ha_type 'ha' and ftt. Immutable.
    multi_attach: bool = False
    #: Node failures to tolerate in multi-attach mode; only with multi_attach.
    ftt: Literal[1, 2] | None = None
    #: Multi-attach only: keep warm standby alcemls of every LUN on its
    #: attached non-serving nodes (fast takeover; costs page-map hugepages).
    multi_attach_warm_standby: bool = False
    is_single_node: bool = False
    fabric: str = "tcp"
    cr_name: str = ""
    cr_namespace: str = ""
    cr_plural: str = ""
    client_data_nic: str = ""
    nvmf_base_port: int = 4420
    rpc_base_port: int = 8080
    snode_api_port: int = 50001
    backup_config: UnresolvedBackupConfigDTO | None = None
    kms_settings: KMSSettingsDTO | None = None
    enable_failure_domain: bool = False
    lvol_geometry_enabled: bool = True
    sync_replication: bool = False
    #: Stretched sync replication: the site whose operator leads the cluster
    #: (Cluster.leader_site); only with sync_replication or a stretched
    #: control plane, "" = unset. Not checked against node sites - no node
    #: exists yet.
    leader_site: str = ""
    #: A control plane on each of two sites over one FoundationDB
    #: (docs/stretched-control-plane.md). Requires one of the three
    #: supported schemes (sync_replication; or enable_failure_domain with
    #: 1+1 / 1+2) and ``site``, the site of the control plane creating the
    #: cluster. ``site_api_endpoint`` is where the other site's standby
    #: control plane redirects the mutating calls it receives.
    stretched_control_plane: bool = False
    site: str = ""
    site_api_endpoint: str = ""
    # None (dropped by exclude_none below) inherits the prefix of a cluster
    # already on this control plane; "" opts the new cluster out.
    container_image_prefix: str | None = None
    # max_subsys and spdk_vcpu_count are capacity decisions with real
    # consequences if silently defaulted (max_subsys=0 means the product
    # ceiling; spdk_vcpu_count=0 means no cluster-wide core requirement at
    # all) -- callers must state them explicitly. hugepages_mem=0 is safe to
    # default: it is only ever a floor add_node applies on top of the figure
    # calculate_minimum_hp_memory computes from max_subsys/spdk_vcpu_count
    # themselves, per validate_spdk_sizing/cluster_ops ("0 = computed") --
    # never a replacement for that computation, so there is nothing to
    # silently under-specify by leaving it unstated.
    max_subsys: util.Unsigned
    hugepages_mem: util.Size = 0
    spdk_vcpu_count: util.Unsigned
    device_mode: Literal["nvme", "lblk"] = "nvme"
    inline_checksum: bool = False
    atomic_4k: bool = False
    #: lvstore cluster (and raid0 strip) of a fixed 8 MiB whatever the
    #: erasure-coding scheme, instead of one page per data chunk.
    flex_geometry: bool = False
    page_copy: bool = False
    md_journal: bool = True
    # The cluster's workload names: the Services its storage nodes are reached
    # through, the SPDK proxy's certificate Secret, and the suffix on a node's
    # hostname label in both Services. Omitted, they are the constant names a
    # namespace's first cluster uses.
    snode_api_service: core_utils.K8S_DNS_LABEL = constants.K8S_SNODE_API_SERVICE
    spdk_proxy_service: core_utils.K8S_DNS_LABEL = constants.K8S_SPDK_PROXY_SERVICE
    spdk_proxy_tls_secret: core_utils.K8S_DNS_SUBDOMAIN = constants.K8S_SPDK_PROXY_TLS_SECRET
    node_label_suffix: Annotated[str, Field(pattern=r'^(-[a-z0-9]{1,3})?$')] = ""

    @model_validator(mode="after")
    def validate_erasure_coding_scheme(self):
        if (self.distr_ndcs, self.distr_npcs) not in SUPPORTED_ERASURE_CODING_SCHEMES:
            raise ValueError("Invalid erasure coding scheme selected")
        return self

    @model_validator(mode="after")
    def validate_atomic_4k(self):
        if self.atomic_4k and not self.inline_checksum:
            raise ValueError("atomic_4k requires inline_checksum")
        return self

    @computed_field
    def max_fault_tolerance(self) -> int:
        return self.distr_npcs


def _cluster_dto(cluster: ClusterModel) -> ClusterDTO:
    ret = db.get_cluster_capacity(cluster, 1)
    return ClusterDTO.from_model(cluster, ret[0] if ret else None)


@api.get('/', name='clusters:list', response_model=builtins.list[ClusterDTO], responses=WATCH_RESPONSES)
def list(watch: WatchParam = False) -> Union[builtins.list[ClusterDTO], EventSourceResponse]:
    if watch:
        return sse_response(cluster_ops.watch_clusters(), _cluster_dto)
    data = []
    for cluster in db.get_clusters():
        stat_obj = None
        ret = db.get_cluster_capacity(cluster, 1)
        if ret:
            stat_obj = ret[0]
        data.append(ClusterDTO.from_model(cluster, stat_obj))
    return data


@api.post('/', name='clusters:create', status_code=201, responses={201: {"content": None}})
def add(request: Request, parameters: ClusterParams, response_format: util.CreationResponseFormatParameter = "full"):
    try:
        params = parameters.model_dump(exclude_none=True)
        if parameters.backup_config is not None:
            params["backup_config"] = parameters.backup_config.model_dump(exclude_none=True)
        if parameters.kms_settings is not None:
            params["kms_settings"] = parameters.kms_settings.model_dump(exclude_none=True)
        with util.sync_http_errors():
            cluster_id_or_false = cluster_ops.add_cluster(**params)
    except ValueError as e:
        raise HTTPException(status_code=409, detail=str(e))
    if not cluster_id_or_false:
        raise ValueError('Failed to create cluster')

    cluster = db.get_cluster_by_id(cluster_id_or_false)

    return util.creation_response(
        request, response_format,
        entity_id=UUID(cluster.get_id()),
        route_name='clusters:detail',
        route_kwargs={'cluster_id': UUID(cluster.get_id())},
        get_full=lambda _: ClusterDTO.from_model(cluster),
    )


instance_api = APIRouter(prefix='/{cluster_id}')


@instance_api.get('/', name='clusters:detail', response_model=ClusterDTO, responses=WATCH_RESPONSES)
def get(cluster: Cluster, watch: WatchParam = False) -> Union[ClusterDTO, EventSourceResponse]:
    if watch:
        return sse_response(
            cluster_ops.watch_cluster(cluster.get_id()),
            _cluster_dto,
            single=True,
        )
    stat_obj = None
    ret = db.get_cluster_capacity(cluster, 1)
    if ret:
        stat_obj = ret[0]
    return ClusterDTO.from_model(cluster, stat_obj)


class UpdatableClusterParameters(BaseModel):
    name: str | None = None
    #: Two-node arbitration (docs/design/two-node-arbitration.md); off by default.
    two_node_arbitration: bool | None = None
    #: Stretched sync replication: move the leader site (the hub's role swap,
    #: design-stretched-sync-replication-ramen §11.1). 400 on a cluster
    #: without sync replication, for "" and for a site no node of the cluster
    #: has; 409 for the site the cluster records as lost. Same value: no-op.
    leader_site: str | None = None
    #: docs/design/two-node-kubernetes-fencing.md: "witness" or "pacemaker".
    two_node_fencing_authority: Literal["witness", "pacemaker"] | None = None
    #: Host fencing + Kubernetes integration (mode witness).
    two_node_host_fencing: bool | None = None
    #: The cluster's backup location. Create-once: refused (400) once the
    #: cluster already has one -- there is no way to change or clear it
    #: through this endpoint, only to set it from none.
    backup_config: UnresolvedBackupConfigDTO | None = None


@instance_api.put('/', name='clusters:update',
                  responses={400: {"description": "A refused field (detail.message)"},
                             409: {"description": "leader_site names the lost site, or backup_config names a "
                                                   "cluster that already has one (detail.message)"}})
def update(cluster: Cluster, parameters: UpdatableClusterParameters):
    flag = parameters.two_node_arbitration
    leader_site = parameters.leader_site
    # Every field is validated before any is applied, so a refused request
    # changes nothing.
    with util.sync_http_errors():
        if leader_site is not None:
            sync_replication_controller.check_leader_site(cluster, leader_site)
        if flag is not None:
            cluster_ops.check_two_node_arbitration(cluster, flag)
    if parameters.backup_config is not None:
        try:
            cluster_ops.check_backup_config(cluster)
        except BackupAlreadyConfiguredError as e:
            raise util.sync_error(409, str(e)) from e
    if parameters.name is not None:
        cluster_ops.set_name(cluster.get_id(), parameters.name)
    with util.sync_http_errors():
        if flag is not None:
            cluster_ops.set_two_node_arbitration(cluster.get_id(), flag)
        if leader_site is not None:
            sync_replication_controller.set_leader_site(cluster.get_id(), leader_site)
    if parameters.backup_config is not None:
        try:
            cluster_ops.set_backup_config(
                cluster.get_id(),
                parameters.backup_config.model_dump(exclude_none=True),
            )
        except BackupAlreadyConfiguredError as e:
            raise util.sync_error(409, str(e)) from e
        except ValueError as e:
            raise util.sync_error(400, str(e)) from e
    if parameters.two_node_fencing_authority is not None:
        authority = parameters.two_node_fencing_authority
        db.atomic_update(cluster, lambda fresh: setattr(fresh, "two_node_fencing_authority", authority))
    if parameters.two_node_host_fencing is not None:
        host_fencing = parameters.two_node_host_fencing
        db.atomic_update(cluster, lambda fresh: setattr(fresh, "two_node_host_fencing", host_fencing))

    return Response(status_code=204)


@instance_api.get('/backup-config', name='clusters:backup-config:get')
def get_backup_config(cluster: Cluster) -> BackupConfigDTO:
    """The cluster's backup configuration, with credentials masked.

    The credentials are ``SecretStr``, which FastAPI's JSON serialization
    renders as ``**********``.
    """
    try:
        return cluster.get_backup_config()
    except ValueError as e:
        raise HTTPException(404, str(e)) from e


@instance_api.delete('/', name='clusters:delete', status_code=204, responses={204: {"content": None}})
def delete(cluster: Cluster, force: bool = False) -> Response:
    """Delete an empty cluster, or with force bring it down completely: every
    storage node shut down and deleted without migration, every pool deleted
    with its volumes, then the cluster."""
    try:
        cluster_ops.delete_cluster(cluster.get_id(), force=force)
    except ValueError as e:
        raise HTTPException(409, str(e)) from e
    return Response(status_code=204)


@instance_api.get('/capacity', name='clusters:capacity')
def capacity(cluster: Cluster, history: str | None = None):
    capacity_or_false = cluster_ops.get_capacity(
            cluster.get_id(), history)
    if not capacity_or_false:
        raise ValueError('Failed to compute capacity')

    return capacity_or_false


@instance_api.get('/iostats', name='clusters:iostats')
def iostats(cluster: Cluster, history: str | None = None):
    iostats_or_false = cluster_ops.get_iostats_history(
            cluster.get_id(), history, with_sizes=True)
    if not iostats_or_false:
        raise ValueError('Failed to compute capacity')

    return iostats_or_false


@instance_api.get('/logs', name='clusters:logs', response_model=builtins.list[ClusterLogEntryDTO], responses=WATCH_RESPONSES)
def logs(cluster: Cluster, limit: int = 50, watch: WatchParam = False) -> Union[builtins.list[ClusterLogEntryDTO], EventSourceResponse]:
    if watch:
        return sse_response(
            cluster_ops.watch_events(cluster.get_id()),
            ClusterLogEntryDTO.from_model,
        )
    return [ClusterLogEntryDTO.from_model(e) for e in cluster_ops.get_log_events(cluster.get_id(), limit)]


@instance_api.get('/reachability', name='clusters:reachability',
                  responses={400: {"description": "A bad site, site with address, a non-literal address, "
                                                  "or too many addresses (detail.message)"}})
def reachability(
        cluster: Cluster,
        site: Annotated[str | None, Query(description='Sync replication: only the nodes of this site')] = None,
        address: Annotated[builtins.list[str] | None, Query(
            description='Probe these management addresses (IP literals, repeatable, at most '
                        f'{health_controller.MAX_REACHABILITY_ADDRESSES}) instead of the nodes; '
                        'not with site')] = None,
) -> builtins.list[NodeReachabilityDTO]:
    """Run the storage-node monitor's management-address probe once, now,
    against the nodes of ``site`` (every node of the cluster without one;
    removed nodes excepted) and answer, per node, whether it answered. Reads
    nothing the monitor recorded and records nothing. 400 for a site the
    cluster does not have, and for any site on a cluster without sync
    replication.

    With ``address`` (repeatable), probe exactly those addresses instead -
    hosts that are not storage nodes yet, such as the workers a follower
    operator's preflight checks (design-stretched §5.4) - one row per
    address in request order, ``id`` and ``site`` empty. 400 together with
    ``site``, for an address that is not an IPv4/IPv6 literal (no name is
    ever resolved), and for more than MAX_REACHABILITY_ADDRESSES."""
    if address:
        if site:
            raise util.sync_error(400, 'site and address cannot be given together')
        try:
            rows = health_controller.address_reachability(address)
        except ReachabilityAddressError as e:
            raise util.sync_error(400, str(e)) from e
    else:
        with util.sync_http_errors():
            rows = health_controller.cluster_reachability(cluster.get_id(), site or None)
    return [NodeReachabilityDTO.from_model(row) for row in rows]


@instance_api.post('/start', name='clusters:start', status_code=202, responses={202: {"content": None}})
def start(cluster: Cluster) -> Response:
    operations.start(
        cluster_ops.cluster_grace_startup,
        args=(cluster.get_id(),),
        name=f"cluster_grace_startup of cluster {cluster.get_id()}",
    )
    return Response(status_code=202)  # FIXME: Provide URL for checking task status


@instance_api.post('/shutdown', name='clusters:shutdown', status_code=202, responses={202: {"content": None}})
def shutdown(cluster: Cluster) -> Response:
    operations.start(
        cluster_ops.cluster_grace_shutdown,
        args=(cluster.get_id(),),
        name=f"cluster_grace_shutdown of cluster {cluster.get_id()}",
    )
    return Response(status_code=202)  # FIXME: Provide URL for checking task status


@instance_api.post('/activate', name='clusters:activate', status_code=202, responses={202: {"content": None}})
def activate(cluster: Cluster) -> Response:
    operations.start(
        cluster_ops.cluster_activate,
        args=(cluster.get_id(),),
        name=f"cluster_activate of cluster {cluster.get_id()}",
    )
    return Response(status_code=202)  # FIXME: Provide URL for checking task status

@instance_api.post('/addreplication', name='clusters:addreplication', status_code=202, responses={202: {"content": None}})
def cluster_add_replication(cluster: Cluster, parameters: _ReplicationParams) -> Response:
    cluster_ops.add_replication(
        source_cl_id=cluster.get_id(),
        target_cl_id=parameters.snapshot_replication_target_cluster,
        timeout=parameters.snapshot_replication_timeout,
        target_pool=parameters.target_pool
    )
    return Response(status_code=202)

@instance_api.post('/expand', name='clusters:expand', status_code=202, responses={202: {"content": None}})
def expand(cluster: Cluster) -> Response:
    operations.start(
        cluster_ops.cluster_expand,
        args=(cluster.get_id(),),
        name=f"cluster_expand of cluster {cluster.get_id()}",
    )
    return Response(status_code=202)  # FIXME: Provide URL for checking task status

@instance_api.post('/update', name='clusters:upgrade', status_code=204, responses={204: {"content": None}})
def update_cluster( cluster: Cluster, parameters: _UpdateParams) -> Response:
    cluster_ops.update_cluster(
        cluster_id=cluster.get_id(),
        mgmt_image=parameters.management_image,
        mgmt_only=parameters.spdk_image is None and not parameters.restart,
        spdk_image=parameters.spdk_image,
        restart=parameters.restart
    )
    return Response(status_code=204)


@instance_api.post('/switch-write-protection', name='clusters:switch-write-protection', status_code=204, responses={
    204: {"content": None},
    409: {"description": "The switch did not complete: no node is online, or a node rejected it. "
                         "The cluster stays on v1 write protection; call again once the nodes are online"},
})
def switch_write_protection(cluster: Cluster) -> Response:
    """Move the cluster's distribs from v1 to v2 write protection.

    The runtime switch reaches every online node, and an offline node picks v2
    up from its stored parameters when it next restarts. A cluster already on v2
    succeeds without acting."""
    if not cluster_ops.switch_write_protection(cluster.get_id()):
        raise HTTPException(409, 'The write-protection switch did not complete; the cluster stays on v1')
    return Response(status_code=204)


@instance_api.post('/rebalance', name='clusters:rebalance', status_code=204, responses={204: {"content": None}})
def rebalance_cluster( cluster: Cluster) -> Response:
    cluster_ops.rebalance(cluster.get_id())
    return Response(status_code=204)


class DeviceGrowthEntryDTO(BaseModel):
    device_id: str
    old_size: int
    new_size: int
    backend_size: int
    unused_size: int
    placement_size: int


class DeviceGrowthDTO(BaseModel):
    grown: bool
    factor: float
    devices: builtins.list[DeviceGrowthEntryDTO]
    errors: dict[str, str]
    reason: str
    shrunk: builtins.list[str] = []
    luns: dict[str, dict] | None = None


@instance_api.post('/grow-devices', name='clusters:grow_devices', response_model=DeviceGrowthDTO)
def grow_devices(cluster: Cluster,
                 lun_factor: Annotated[float | None, Query(gt=1)] = None,
                 lun_size: Annotated[int | None, Query(gt=0)] = None) -> DeviceGrowthDTO:
    """Grow all lblk data devices of the cluster online by the same factor.

    Every block device is rescanned (for example, after its LUN was grown on
    the storage array), and every device grows by the smallest growth factor
    of all of them; the rest of a larger block device stays unused
    (`unused_size`). If one block device did not grow, nothing grows
    (`grown` false, `reason`). Device weights and data placement never change.
    A block device smaller than its device is refused, listed in `shrunk`
    and `errors`, and raises the device_shrunk alert.

    On a cluster whose array plugin creates its LUNs, every LUN is grown at
    the array first: by `lun_factor`, or to `lun_size` bytes (a LUN already
    that large is left alone, so the call can be repeated after a failure;
    nodes added later get LUNs of that size).
    """
    if cluster.device_mode != constants.DEVICE_MODE_LBLK:
        raise HTTPException(409, 'Online device growth needs a cluster in lblk device mode')
    if lun_factor is not None and lun_size is not None:
        raise HTTPException(400, 'Give lun_factor or lun_size, not both')
    extra: dict = {}
    if lun_factor is not None:
        extra["lun_factor"] = lun_factor
    if lun_size is not None:
        extra["lun_size"] = lun_size
    try:
        result = device_controller.grow_cluster_devices(cluster.get_id(), **extra)
    except ValueError as e:
        raise HTTPException(409, str(e))
    return DeviceGrowthDTO(**result)


instance_api.include_router(alert_api, prefix='/alerts')
instance_api.include_router(arbitration_api, prefix='/arbitration')
instance_api.include_router(array_api, prefix='/arrays')
instance_api.include_router(storage_node_api, prefix='/storage-nodes')
instance_api.include_router(task_api, prefix='/tasks')
instance_api.include_router(pool_api, prefix='/storage-pools')
# Ahead of the single-volume backups, whose /backups/{backup_id}/ would
# otherwise take "groups" for a backup id.
instance_api.include_router(group_backup_api, prefix='/backups/groups')
instance_api.include_router(backup_api, prefix='/backups')
instance_api.include_router(subsystem_api, prefix='/subsystems')
instance_api.include_router(replication_api, prefix='/replication')
instance_api.include_router(consistency_group_api, prefix='/consistency-groups')
instance_api.include_router(site_api, prefix='/sites')
instance_api.include_router(control_plane_api, prefix='/control-plane')
instance_api.include_router(migration_plan_api, prefix='/migration-plans')
instance_api.include_router(qos_api, prefix='/qos')
api.include_router(instance_api)
