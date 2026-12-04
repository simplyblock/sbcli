import logging

from simplyblock_core import constants, utils
from simplyblock_core.controllers import events_controller as ec
from simplyblock_core.db_controller import DBController
from simplyblock_core.models.events import EventObj

logger = logging.getLogger()
db_controller = DBController()


def cluster_create(cluster):
    ec.log_event_cluster(
        cluster_id=cluster.get_id(),
        domain=ec.DOMAIN_CLUSTER,
        event=ec.EVENT_OBJ_CREATED,
        db_object=cluster,
        caused_by=ec.CAUSED_BY_CLI,
        message=f"Cluster created {cluster.get_id()}",
        code="cluster_create")


def cluster_name_change(cluster, new_name, old_name):
    old_name = old_name if old_name is not None else "-"
    ec.log_event_cluster(
        cluster_id=cluster.get_id(),
        domain=ec.DOMAIN_CLUSTER,
        event=ec.EVENT_OBJ_CREATED,
        db_object=cluster,
        caused_by=ec.CAUSED_BY_CLI,
        message=f"Cluster name changed {cluster.get_id()}: {old_name} -> {new_name}",
        code="cluster_name_change")


def cluster_leader_site_change(cluster, new_site, old_site):
    ec.log_event_cluster(
        cluster_id=cluster.get_id(),
        domain=ec.DOMAIN_CLUSTER,
        event=ec.EVENT_STATUS_CHANGE,
        db_object=cluster,
        caused_by=ec.CAUSED_BY_API,
        message=f"Cluster leader site changed {cluster.get_id()}: {old_site or '-'} -> {new_site}",
        code="cluster_leader_site_change")


def control_plane_leader_change(cluster, new_site, old_site, how=""):
    """The stretched control plane's lease moved (docs/stretched-control-plane.md):
    ``new_site`` leads ("" = nobody, a release), ``old_site`` led before."""
    ec.log_event_cluster(
        cluster_id=cluster.get_id(),
        domain=ec.DOMAIN_MANAGEMENT,
        event=ec.EVENT_STATUS_CHANGE,
        db_object=cluster,
        caused_by=ec.CAUSED_BY_MONITOR,
        message=(f"Control plane leadership of cluster {cluster.get_id()}: "
                 f"{old_site or '-'} -> {new_site or '-'}" + (f" ({how})" if how else "")),
        code="control_plane_leader_change")


def cluster_status_change(cluster, new_state, old_status):
    ec.log_event_cluster(
        cluster_id=cluster.get_id(),
        domain=ec.DOMAIN_CLUSTER,
        event=ec.EVENT_STATUS_CHANGE,
        db_object=cluster,
        caused_by=ec.CAUSED_BY_CLI,
        message=f"Cluster status changed from {old_status} to {new_state}",
        code="cluster_status_change")

    if cluster.mode == "kubernetes":
        utils.patch_cr_status(
            group=constants.CR_GROUP,
            version=constants.CR_VERSION,
            plural=cluster.cr_plural,
            namespace=cluster.cr_namespace,
            name=cluster.cr_name,
            status_patch={"status": new_state})


def _cluster_cap_event(cluster, msg, event_level, code=None):
    return ec.log_event_cluster(
        cluster_id=cluster.get_id(),
        node_id=cluster.get_id(),
        domain=ec.DOMAIN_CLUSTER,
        event=ec.EVENT_CAPACITY,
        db_object=cluster,
        caused_by=ec.CAUSED_BY_MONITOR,
        message=msg,
        event_level=event_level,
        code=code)


def cluster_floor_violation(cluster, violations):
    """The monitor found the online resources below a floor (the cluster is
    DEGRADED for it); ``violations`` are the floor texts of
    simplyblock_core.floors.floor_violations. One event per change of the set."""
    msg = "Cluster below resource floor: " + "; ".join(violations)
    return ec.log_event_cluster(
        cluster_id=cluster.get_id(),
        node_id=cluster.get_id(),
        domain=ec.DOMAIN_CLUSTER,
        event=ec.EVENT_FLOOR,
        db_object=cluster,
        caused_by=ec.CAUSED_BY_MONITOR,
        message=msg,
        event_level=EventObj.LEVEL_WARN,
        code="cluster_floor_violation")


def cluster_floor_restored(cluster):
    return ec.log_event_cluster(
        cluster_id=cluster.get_id(),
        node_id=cluster.get_id(),
        domain=ec.DOMAIN_CLUSTER,
        event=ec.EVENT_FLOOR,
        db_object=cluster,
        caused_by=ec.CAUSED_BY_MONITOR,
        message="Cluster back at or above every resource floor",
        event_level=EventObj.LEVEL_INFO,
        code="cluster_floor_restored")


def cluster_cap_warn(cluster, util):
    msg = f"Cluster absolute capacity reached: {util}%"
    return _cluster_cap_event(cluster, msg, event_level=EventObj.LEVEL_WARN, code="cluster_cap_warn")


def cluster_cap_crit(cluster, util):
    msg = f"Cluster absolute capacity reached: {util}%"
    return _cluster_cap_event(cluster, msg, event_level=EventObj.LEVEL_CRITICAL, code="cluster_cap_crit")


def cluster_prov_cap_warn(cluster, util):
    msg = f"Cluster provisioned capacity reached: {util}%"
    return _cluster_cap_event(cluster, msg, event_level=EventObj.LEVEL_WARN, code="cluster_prov_cap_warn")


def cluster_prov_cap_crit(cluster, util):
    msg = f"Cluster provisioned capacity reached: {util}%"
    return _cluster_cap_event(cluster, msg, event_level=EventObj.LEVEL_CRITICAL, code="cluster_prov_cap_crit")


def cluster_delete(cluster):
    return ec.log_event_cluster(
        cluster_id=cluster.get_id(),
        domain=ec.DOMAIN_CLUSTER,
        event=ec.EVENT_OBJ_DELETED,
        db_object=cluster,
        caused_by=ec.CAUSED_BY_CLI,
        message=f"Cluster deleted {cluster.get_id()}",
        code="cluster_delete")


def cluster_object_ops_change(cluster, stopped):
    """Record that object lifecycle operations were stopped or started."""
    state = "stopped" if stopped else "started"
    ec.log_event_cluster(
        cluster_id=cluster.get_id(),
        domain=ec.DOMAIN_CLUSTER,
        event=ec.EVENT_STATUS_CHANGE,
        db_object=cluster,
        caused_by=ec.CAUSED_BY_CLI,
        message=f"Cluster object operations {state}",
        code="cluster_object_ops_change")


def cluster_rebalancing_change(cluster, new_state, old_status):
    ec.log_event_cluster(
        cluster_id=cluster.get_id(),
        domain=ec.DOMAIN_CLUSTER,
        event=ec.EVENT_STATUS_CHANGE,
        db_object=cluster,
        caused_by=ec.CAUSED_BY_CLI,
        message=f"Cluster rebalancing changed from {old_status} to {new_state}",
        code="cluster_rebalancing_change")
    if cluster.mode == "kubernetes":
        utils.patch_cr_status(
            group=constants.CR_GROUP,
            version=constants.CR_VERSION,
            plural=cluster.cr_plural,
            namespace=cluster.cr_namespace,
            name=cluster.cr_name,
            status_patch={"rebalancing": new_state})
