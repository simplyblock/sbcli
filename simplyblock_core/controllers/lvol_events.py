import logging

from simplyblock_core import constants, utils
from simplyblock_core.controllers import events_controller as ec
from simplyblock_core.db_controller import DBController

logger = logging.getLogger()


def _lvol_event(lvol, message, caused_by, event, code=None):
    db_controller = DBController()
    snode = None
    cluster = None
    try:
        snode = db_controller.get_storage_node_by_id(lvol.node_id)
        cluster = db_controller.get_cluster_by_id(snode.cluster_id)
    except Exception as e:
        logger.error(e)
        logger.error(f"Error fetching related objects for lvol event: {message}")

    try:
        cluster_id = db_controller.get_pool_by_id(lvol.pool_uuid).cluster_id
    except Exception as e:
        logger.error(
            f"No cluster could be resolved for lvol {lvol.get_id()}; "
            f"event not logged: {e}")
        return

    ec.log_event_cluster(
        cluster_id=cluster_id,
        domain=ec.DOMAIN_CLUSTER,
        event=event,
        db_object=lvol,
        caused_by=caused_by,
        message=message,
        node_id=lvol.get_id(),
        code=code)

    if snode is None or cluster is None:
        return  # the CR bookkeeping below needs both

    if cluster.mode == "kubernetes":
        pool = db_controller.get_pool_by_id(lvol.pool_uuid)
        
        if not pool.lvols_cr_name:
            return
        
        if event == ec.EVENT_OBJ_CREATED:
            crypto_key=(
                (lvol.crypto_key1, lvol.crypto_key2)
                if lvol.crypto_key1 and lvol.crypto_key2
                else None
            )

            node_urls = [
                f"{constants.WEBAPI_K8S_ENDPOINT}/clusters/{snode.cluster_id}/storage-nodes/{node_id}/"
                for node_id in lvol.nodes
            ]

            utils.patch_cr_lvol_status(
                group=constants.CR_GROUP,
                version=constants.CR_VERSION,
                plural=pool.lvols_cr_plural,
                namespace=pool.lvols_cr_namespace,
                name=pool.lvols_cr_name,
                add={
                    "uuid": lvol.get_id(),
                    "lvolName": lvol.lvol_name,
                    "status": lvol.status,
                    "nodeUUID": node_urls,
                    "size": utils.humanbytes(lvol.size),
                    "health": lvol.health_check,
                    "isCrypto": crypto_key is not None,
                    "nqn": lvol.nqn,
                    "subsysPort": lvol.subsys_port,
                    "hostname": lvol.hostname,
                    "fabric": lvol.fabric,
                    "ha": lvol.ha_type == 'ha',
                    "poolUUID": lvol.pool_uuid,
                    "poolName": lvol.pool_name,
                    "PvcName": lvol.pvc_name,
                    "snapName": lvol.snapshot_name,
                    "clonedFromSnap": lvol.cloned_from_snap,
                    "stripeWdata": lvol.ndcs,
                    "stripeWparity": lvol.npcs,
                    "blobID": lvol.blobid,
                    "namespaceID": lvol.ns_id,
                    "qosClass": lvol.lvol_priority_class,
                    "maxNamespacesPerSubsystem": lvol.max_namespace_per_subsys,
                    "qosIOPS": lvol.rw_ios_per_sec,
                    "qosRWTP": lvol.rw_mbytes_per_sec,
                    "qosRTP": lvol.r_mbytes_per_sec,
                    "qosWTP": lvol.w_mbytes_per_sec,
                },
            )

        elif event == ec.EVENT_STATUS_CHANGE:
            utils.patch_cr_lvol_status(
                group=constants.CR_GROUP,
                version=constants.CR_VERSION,
                plural=pool.lvols_cr_plural,
                namespace=pool.lvols_cr_namespace,
                name=pool.lvols_cr_name,
                lvol_uuid=lvol.get_id(),
                updates={"status": lvol.status, "health": lvol.health_check},
            )
        elif event == ec.EVENT_OBJ_DELETED:
            logger.info("Deleting lvol CR object")
            utils.patch_cr_lvol_status(
                group=constants.CR_GROUP,
                version=constants.CR_VERSION,
                plural=pool.lvols_cr_plural,
                namespace=pool.lvols_cr_namespace,
                name=pool.lvols_cr_name,
                lvol_uuid=lvol.get_id(),
                remove=True,
            )
        
        lvs = db_controller.get_lvols_by_node_id(snode.get_id()) or []
        utils.patch_cr_node_status(
            group=constants.CR_GROUP,
            version=constants.CR_VERSION,
            plural=snode.cr_plural,
            namespace=snode.cr_namespace,
            name=snode.cr_name,
            node_uuid=snode.get_id(),
            node_mgmt_ip=snode.mgmt_ip,
            updates={"volumes": len(lvs)},
        )

def lvol_create(lvol, caused_by=ec.CAUSED_BY_CLI):
    _lvol_event(lvol, f"LVol created, {lvol.lvol_bdev}", caused_by, ec.EVENT_OBJ_CREATED, code="lvol_create")


def lvol_delete(lvol, caused_by=ec.CAUSED_BY_CLI):
    _lvol_event(lvol, f"LVol deleted {lvol.lvol_bdev}", caused_by, ec.EVENT_OBJ_DELETED, code="lvol_delete")


def lvol_status_change(lvol, new_state, old_status, caused_by=ec.CAUSED_BY_CLI):
    _lvol_event(lvol, f"LVol status changed from: {old_status} to: {new_state}", caused_by, ec.EVENT_STATUS_CHANGE, code="lvol_status_change")


def lvol_migrate(lvol, old_node, new_node, caused_by=ec.CAUSED_BY_CLI):
    _lvol_event(lvol, f"LVol migrated from: {old_node} to: {new_node}", caused_by, ec.EVENT_STATUS_CHANGE, code="lvol_migrate")


def lvol_health_check_change(lvol, new_state, old_status, caused_by=ec.CAUSED_BY_CLI):
    _lvol_event(lvol, f"LVol health check changed from: {old_status} to: {new_state}", caused_by, ec.EVENT_STATUS_CHANGE, code="lvol_health_check_change")


def lvol_io_error_change(lvol, new_state, old_status, caused_by=ec.CAUSED_BY_CLI):
    _lvol_event(lvol, f"LVol IO Error changed from: {old_status} to: {new_state}", caused_by, ec.EVENT_STATUS_CHANGE, code="lvol_io_error_change")


def lvol_replicated(lvol, new_lvol, caused_by=ec.CAUSED_BY_CLI):
    _lvol_event(lvol, f"LVol Replicated, {lvol.get_id()}, new lvol: {new_lvol.get_id()}", caused_by, ec.EVENT_STATUS_CHANGE, code="lvol_replicated")


def replication_merge_failing(lvol, target_node_id, rc, fails, retry_in, caused_by=ec.CAUSED_BY_MONITOR):
    """The landing merge of *lvol*'s replication keeps failing on the target.

    An error-level event, without the CR bookkeeping of _lvol_event: it is
    raised from the replication runner, possibly every few minutes."""
    from simplyblock_core.models.events import EventObj
    try:
        cluster_id = DBController().get_pool_by_id(lvol.pool_uuid).cluster_id
    except Exception as e:
        logger.error(f"No cluster could be resolved for lvol {lvol.get_id()}; event not logged: {e}")
        return
    ec.log_event_cluster(
        cluster_id=cluster_id,
        domain=ec.DOMAIN_CLUSTER,
        event=ec.EVENT_REPLICATION_STALLED,
        db_object=lvol,
        caused_by=caused_by,
        message=(f"Replication of LVol {lvol.get_id()} is stalled: the landing merge on "
                 f"target node {target_node_id} failed {fails} times in a row (rc {rc}); "
                 f"retrying in {int(retry_in)}s"),
        node_id=lvol.get_id(),
        event_level=EventObj.LEVEL_ERROR,
        code="replication_merge_failing")


def replication_target_leaderless(lvol, lvs_name, waited_s, why, caused_by=ec.CAUSED_BY_MONITOR):
    """The replication of *lvol* has waited *waited_s* for its target lvstore
    *lvs_name* to have a leader. Error level, like replication_merge_failing,
    and raised from the replication runner the same way."""
    from simplyblock_core.models.events import EventObj
    try:
        cluster_id = DBController().get_pool_by_id(lvol.pool_uuid).cluster_id
    except Exception as e:
        logger.error(f"No cluster could be resolved for lvol {lvol.get_id()}; event not logged: {e}")
        return
    ec.log_event_cluster(
        cluster_id=cluster_id,
        domain=ec.DOMAIN_CLUSTER,
        event=ec.EVENT_REPLICATION_STALLED,
        db_object=lvol,
        caused_by=caused_by,
        message=(f"Replication of LVol {lvol.get_id()} is stalled: its target lvstore "
                 f"{lvs_name} has had no leader for {int(waited_s)}s ({why})"),
        node_id=lvol.get_id(),
        event_level=EventObj.LEVEL_ERROR,
        code="replication_target_leaderless")


def replication_full_send(lvol, what, partial_base, err, caused_by=ec.CAUSED_BY_MONITOR):
    """SPDK refused a delta of *lvol*'s replication (*what*: the transfer, the
    cutover round, the final step) against *partial_base*, and the control
    plane sends it in full instead.

    Warning level: the data is correct, but the volume crosses the wire whole.
    SPDK refuses only when it cannot reach the base from the source through
    snapshots open on the sending node (simplyblock/spdk#108): the base was
    deleted, a snapshot in between is not open there, or more than
    XFER_BRIDGE_MAX_HOPS snapshots lie in between. Each of these is a fault of
    its own; the event makes it visible instead of a silent full copy."""
    from simplyblock_core.models.events import EventObj
    try:
        cluster_id = DBController().get_pool_by_id(lvol.pool_uuid).cluster_id
    except Exception as e:
        logger.error(f"No cluster could be resolved for lvol {lvol.get_id()}; event not logged: {e}")
        return
    ec.log_event_cluster(
        cluster_id=cluster_id,
        domain=ec.DOMAIN_CLUSTER,
        event=ec.EVENT_REPLICATION_FULL_SEND,
        db_object=lvol,
        caused_by=caused_by,
        message=(f"Replication of LVol {lvol.get_id()}: SPDK refused the delta of {what} "
                 f"against base {int(partial_base):#x} (the base is not reachable from the "
                 f"source through open snapshots: {err}); sent in full instead"),
        node_id=lvol.get_id(),
        event_level=EventObj.LEVEL_WARN,
        code="replication_full_send")


def migration_space_low(lvol, reason, caused_by=ec.CAUSED_BY_MONITOR):
    """A migration snapshot of *lvol* waits for free space on its source
    cluster (simplyblock_core/migration_space.py). Warning level: client IO
    is not affected, only the migration's own snapshots wait. Raised once per
    wait, when it starts."""
    from simplyblock_core.models.events import EventObj
    try:
        cluster_id = DBController().get_pool_by_id(lvol.pool_uuid).cluster_id
    except Exception as e:
        logger.error(f"No cluster could be resolved for lvol {lvol.get_id()}; event not logged: {e}")
        return
    ec.log_event_cluster(
        cluster_id=cluster_id,
        domain=ec.DOMAIN_CLUSTER,
        event=ec.EVENT_REPLICATION_STALLED,
        db_object=lvol,
        caused_by=caused_by,
        message=(f"Migration of LVol {lvol.get_id()} is waiting for free space on its "
                 f"source cluster: {reason}"),
        node_id=lvol.get_id(),
        event_level=EventObj.LEVEL_WARN,
        code="migration_space_low")
