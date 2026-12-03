import logging

from simplyblock_core import constants, utils
from simplyblock_core.controllers import events_controller as ec
from simplyblock_core.db_controller import DBController
from simplyblock_core.models.events import EventObj

logger = logging.getLogger()


def snode_add(node):
    ec.log_event_cluster(
        cluster_id=node.cluster_id,
        domain=ec.DOMAIN_CLUSTER,
        event=ec.EVENT_OBJ_CREATED,
        db_object=node,
        caused_by=ec.CAUSED_BY_CLI,
        message=f"Storage node created {node.get_id()}",
        node_id=node.get_id(),
        code="snode_add")


def snode_delete(node):
    db_controller = DBController()
    cluster = db_controller.get_cluster_by_id(node.cluster_id)
    ec.log_event_cluster(
        cluster_id=node.cluster_id,
        domain=ec.DOMAIN_CLUSTER,
        event=ec.EVENT_OBJ_DELETED,
        db_object=node,
        caused_by=ec.CAUSED_BY_CLI,
        message=f"Storage node deleted {node.get_id()}",
        node_id=node.get_id(),
        code="snode_delete")
    if cluster.mode == "kubernetes":
        utils.patch_cr_node_status(
            group=constants.CR_GROUP,
            version=constants.CR_VERSION,
            plural=node.cr_plural,
            namespace=node.cr_namespace,
            name=node.cr_name,
            node_uuid=node.get_id(),
            node_mgmt_ip=node.mgmt_ip,
            remove=True,
        )

def snode_status_change(node, new_state, old_status, caused_by=ec.CAUSED_BY_CLI):
    db_controller = DBController()
    cluster = db_controller.get_cluster_by_id(node.cluster_id)
    ec.log_event_cluster(
        cluster_id=node.cluster_id,
        domain=ec.DOMAIN_CLUSTER,
        event=ec.EVENT_STATUS_CHANGE,
        db_object=node,
        caused_by=caused_by,
        message=f"Storage node status changed from: {old_status} to: {new_state}",
        node_id=node.get_id(),
        code="snode_status_change")
    if cluster.mode == "kubernetes":
        utils.patch_cr_node_status(
            group=constants.CR_GROUP,
            version=constants.CR_VERSION,
            plural=node.cr_plural,
            namespace=node.cr_namespace,
            name=node.cr_name,
            node_uuid=node.get_id(),
            node_mgmt_ip=node.mgmt_ip,
            updates={"status": new_state},
        )


def snode_health_check_change(node, new_state, old_status, caused_by=ec.CAUSED_BY_CLI):
    db_controller = DBController()
    cluster = db_controller.get_cluster_by_id(node.cluster_id)
    ec.log_event_cluster(
        cluster_id=node.cluster_id,
        domain=ec.DOMAIN_CLUSTER,
        event=ec.EVENT_STATUS_CHANGE,
        db_object=node,
        caused_by=caused_by,
        message=f"Storage node health check changed from: {old_status} to: {new_state}",
        node_id=node.get_id(),
        code="snode_health_check_change")
    if cluster.mode == "kubernetes":
        utils.patch_cr_node_status(
            group=constants.CR_GROUP,
            version=constants.CR_VERSION,
            plural=node.cr_plural,
            namespace=node.cr_namespace,
            name=node.cr_name,
            node_uuid=node.get_id(),
            node_mgmt_ip=node.mgmt_ip,
            updates={"health": new_state},
        )


def snode_restart_failed(node):
    ec.log_event_cluster(
        cluster_id=node.cluster_id,
        domain=ec.DOMAIN_CLUSTER,
        event=ec.EVENT_STATUS_CHANGE,
        db_object=node,
        caused_by=ec.CAUSED_BY_CLI,
        message="Storage node LVStore recovery failed",
        node_id=node.get_id(),
        code="snode_restart_failed")


def sync_site_returned(cluster, site, caused_by=ec.CAUSED_BY_MONITOR):
    """Sync replication: the site activation of ``site`` built its LVS, cleared
    its lost-site record and opened its paths."""
    ec.log_event_cluster(
        cluster_id=cluster.get_id(),
        domain=ec.DOMAIN_CLUSTER,
        event=ec.EVENT_STATUS_CHANGE,
        db_object=cluster,
        caused_by=caused_by,
        event_level=EventObj.LEVEL_WARN,
        message=f"Site {site} returned",
        code="sync_site_returned")


def snode_removal_aborted_fenced_secondary(node, secondary, port, caused_by=ec.CAUSED_BY_CLI):
    """The removal of ``node`` is refused for good: SPDK fenced ``port`` on its
    ``secondary`` after the node went down, and only the primary's return can
    release that fence. LEVEL_ERROR because the operator stops asking and the
    node stays offline until someone acts on this.
    """
    ec.log_event_cluster(
        cluster_id=node.cluster_id,
        domain=ec.DOMAIN_CLUSTER,
        event=ec.EVENT_STATUS_CHANGE,
        db_object=node,
        caused_by=caused_by,
        event_level=EventObj.LEVEL_ERROR,
        message=(f"Removal aborted: secondary {secondary.get_id()} has port {port} for "
                 f"{node.lvstore} fenced by SPDK; restart this node to release it"),
        node_id=node.get_id(),
        code="snode_removal_aborted_fenced_secondary")


def snode_rpc_timeout(node, timeout_seconds, caused_by=ec.CAUSED_BY_MONITOR):
    ec.log_event_cluster(
        cluster_id=node.cluster_id,
        domain=ec.DOMAIN_CLUSTER,
        event=ec.EVENT_STATUS_CHANGE,
        db_object=node,
        caused_by=caused_by,
        event_level=EventObj.LEVEL_WARN,
        message=f"Storage node RPC timeout detected after {timeout_seconds} seconds",
        node_id=node.get_id(),
        code="snode_rpc_timeout")


def snode_port_check_correlated(node, reason, caused_by=ec.CAUSED_BY_MONITOR):
    """Multi-attach clusters: more nodes than the cluster tolerates fail only
    their port check at once; none of them is set DOWN for it."""
    ec.log_event_cluster(
        cluster_id=node.cluster_id,
        domain=ec.DOMAIN_CLUSTER,
        event=ec.EVENT_STATUS_CHANGE,
        db_object=node,
        caused_by=caused_by,
        event_level=EventObj.LEVEL_ERROR,
        message=f"Port checks failing cluster-wide, nodes not set down: {reason}",
        node_id=node.get_id(),
        code="snode_port_check_correlated")


def snode_orphaned_objects(node, orphans, caused_by=ec.CAUSED_BY_MONITOR):
    """Raised by the lvol monitor's orphan sweep: lvstore objects exist on this
    node with no record in the database. Detect-only — see
    ``lvol_monitor.sweep_orphan_objects``. LEVEL_ERROR because the objects hold
    capacity indefinitely and nothing else will ever surface them.
    """
    names = ", ".join(str(o.get("name")) for o in orphans)
    ec.log_event_cluster(
        cluster_id=node.cluster_id,
        domain=ec.DOMAIN_CLUSTER,
        event=ec.EVENT_STATUS_CHANGE,
        db_object=node,
        caused_by=caused_by,
        event_level=EventObj.LEVEL_ERROR,
        message=(f"{len(orphans)} orphaned lvstore object(s) on {node.lvstore} "
                 f"have no database record: {names}"),
        node_id=node.get_id(),
        code="snode_orphaned_objects")


def snode_distrib_io_error(node, vuid, error, count, reported_by,
                           caused_by=ec.CAUSED_BY_MONITOR):
    """A distrib of ``node``'s lvstore reported an IO it could not serve.

    Raised by the distrib event collector, debounced per (distrib, error) --
    see ``constants.DISTR_ERROR_ALERT_DEBOUNCE_SEC``. LEVEL_ERROR because the
    condition is silent otherwise: the lvstore keeps working until one of the
    stripe's nodes goes down, and then every client IO on that stripe fails
    on every node (prod, 2026-11-01: the first such event came two weeks
    before the outage it predicted).
    """
    ec.log_event_cluster(
        cluster_id=node.cluster_id,
        domain=ec.DOMAIN_CLUSTER,
        event=ec.EVENT_DISTR_IO_ERROR,
        db_object=node,
        caused_by=caused_by,
        event_level=EventObj.LEVEL_ERROR,
        message=(f"Distrib {vuid} on {node.lvstore} reported {error} x{count} "
                 f"(seen by node {str(reported_by)[:8]}): an IO could not be "
                 f"served from the chunks currently reachable, so at least one "
                 f"stripe of {node.lvstore} has lost its redundancy. Volumes on "
                 f"this lvstore fail that IO whenever one of the stripe's nodes "
                 f"is down. Run 'sbctl cluster check' and involve support before "
                 f"the next node restart."),
        node_id=node.get_id(),
        code="snode_distrib_io_error")


def snode_lvs_member_register_failing(node, lvs_name, lvol_count, window_sec, last_error,
                                      caused_by=ec.CAUSED_BY_MONITOR):
    """``node``'s copy of ``lvs_name`` keeps failing to register volumes the
    leader created.

    LEVEL_ERROR: every volume created on the lvstore since lacks this replica,
    and replication into the lvstore cannot send deltas (a delta needs the
    landing volume on every member), so each cycle copies the volume in full.
    bf36 (2026-11-25): a tertiary that had been shut down read the leader's
    reused metadata pages as zero after it came back ("Metadata page is all
    zero", "Invalid blobid according to used_blobids") and failed every
    registration for 10 hours.
    """
    ec.log_event_cluster(
        cluster_id=node.cluster_id,
        domain=ec.DOMAIN_CLUSTER,
        event=ec.EVENT_LVS_MEMBER_REGISTER_FAILING,
        db_object=node,
        caused_by=caused_by,
        event_level=EventObj.LEVEL_ERROR,
        message=(f"{lvol_count} volumes created on {lvs_name} could not be registered on "
                 f"this node within {window_sec}s (last error: {last_error}). Its copy of "
                 f"{lvs_name} does not see metadata the leader wrote: those volumes lack "
                 f"this replica, and replication into {lvs_name} copies volumes in full "
                 f"instead of sending deltas. Restarting the node rebuilds its copy of "
                 f"the lvstore; check the SPDK log of this node for blobstore metadata "
                 f"errors first."),
        node_id=node.get_id(),
        code="snode_lvs_member_register_failing")


def snode_lvs_member_repair(node, lvs_name, stage, detail, previous_repair_at=None,
                            caused_by=ec.CAUSED_BY_MONITOR):
    """The control plane reloads ``node``'s copy of ``lvs_name`` because it keeps
    failing registrations (controllers/lvs_member_repair).

    ``stage``: "started", "done" or "failed". ``previous_repair_at``: when the
    previous reload of the same copy ran, if the failures came back after it --
    then the reload does not help and the event says so."""
    import time as _time
    if stage == "started":
        level = EventObj.LEVEL_WARN
        msg = (f"Reloading this node's copy of {lvs_name}: it keeps failing to register "
               f"volumes the leader created ({detail}).")
    elif stage == "done":
        level = EventObj.LEVEL_INFO
        msg = (f"This node's copy of {lvs_name} was reloaded ({detail}). Registrations "
               f"of the volumes it is missing are retried; LVS_MEMBER_REGISTER_FAILING "
               f"comes back if they still fail.")
    else:
        level = EventObj.LEVEL_ERROR
        msg = f"Reloading this node's copy of {lvs_name} failed: {detail}."
    if previous_repair_at:
        ago = int(_time.time() - previous_repair_at)
        msg += (f" A reload of the same copy {ago}s ago did not stop the failures: the "
                f"node's data layer does not see what the leader writes (e.g. its journal "
                f"copy is excluded), which a reload cannot fix. Restart this storage node "
                f"to rebuild its copy of {lvs_name}.")
        if level == EventObj.LEVEL_INFO:
            level = EventObj.LEVEL_WARN
    ec.log_event_cluster(
        cluster_id=node.cluster_id,
        domain=ec.DOMAIN_CLUSTER,
        event=ec.EVENT_LVS_MEMBER_REPAIR,
        db_object=node,
        caused_by=caused_by,
        event_level=level,
        message=msg,
        node_id=node.get_id(),
        code="snode_lvs_member_repair")


def snode_lvs_member_auto_restart(node, lvs_name, stage, detail,
                                  caused_by=ec.CAUSED_BY_MONITOR):
    """The automatic restart of ``node`` because its copy of ``lvs_name`` keeps
    failing registrations after a reload (controllers/lvs_member_repair).

    ``stage``:
      * "restarting": the gates passed; the node is shut down gracefully and its
        auto-restart queued (warning);
      * "queued": the shutdown finished and the restart task is queued (info);
      * "skipped": a safety gate held, ``detail`` says which; tried again at the
        next alert (warning);
      * "manual": no more automation for this node -- the limit of one automatic
        restart per interval is reached, or the failures persist after one, or
        the cluster type is never auto-restarted for this (error);
      * "failed": the shutdown or the queueing failed (error)."""
    if stage == "restarting":
        level = EventObj.LEVEL_WARN
        msg = (f"Restarting this node: its copy of {lvs_name} keeps failing to register "
               f"volumes after a reload, which a reload cannot repair. Graceful shutdown, "
               f"then the automatic restart rebuilds its copy of the lvstore ({detail}).")
    elif stage == "queued":
        level = EventObj.LEVEL_INFO
        msg = (f"This node was shut down to rebuild its copy of {lvs_name}; its automatic "
               f"restart is queued ({detail}).")
    elif stage == "skipped":
        level = EventObj.LEVEL_WARN
        msg = (f"Not restarting this node to rebuild its copy of {lvs_name} now: {detail}. "
               f"Tried again at the next alert while the registrations keep failing.")
    elif stage == "manual":
        level = EventObj.LEVEL_ERROR
        msg = (f"This node's copy of {lvs_name} keeps failing to register volumes and the "
               f"control plane will not restart it automatically: {detail}. Manual action "
               f"is needed: check the node's SPDK log, then restart the node.")
    else:
        level = EventObj.LEVEL_ERROR
        msg = (f"The automatic restart of this node to rebuild its copy of {lvs_name} "
               f"failed: {detail}. Manual action is needed.")
    ec.log_event_cluster(
        cluster_id=node.cluster_id,
        domain=ec.DOMAIN_CLUSTER,
        event=ec.EVENT_LVS_MEMBER_AUTO_RESTART,
        db_object=node,
        caused_by=caused_by,
        event_level=level,
        message=msg,
        node_id=node.get_id(),
        code="snode_lvs_member_auto_restart")


def snode_lvs_member_blocks_delta(node, lvs_name, transfers, since_sec, last_error,
                                  caused_by=ec.CAUSED_BY_MONITOR):
    """Replication into ``lvs_name`` sent ``transfers`` landing volumes in full
    in the last ``since_sec`` seconds because ``node`` (a member) could not be
    chained. Warning: correct, but each such transfer copies the whole volume."""
    ec.log_event_cluster(
        cluster_id=node.cluster_id,
        domain=ec.DOMAIN_CLUSTER,
        event=ec.EVENT_LVS_MEMBER_BLOCKS_DELTA,
        db_object=node,
        caused_by=caused_by,
        event_level=EventObj.LEVEL_WARN,
        message=(f"Replication into {lvs_name} sent {transfers} volume(s) in full within "
                 f"{since_sec}s instead of a delta: this member could not chain the landing "
                 f"volume ({last_error}). A delta is only correct with the landing volume "
                 f"chained on every member of the lvstore, so full copies continue until "
                 f"this member's copy of {lvs_name} is repaired."),
        node_id=node.get_id(),
        code="snode_lvs_member_blocks_delta")


def snode_fence_loop_detected(node, port, lvstore, releases, window_sec,
                              caused_by=ec.CAUSED_BY_MONITOR):
    """The control plane stopped reopening a client port SPDK keeps fencing.

    See ``models/fence_release.py``. LEVEL_ERROR: the port stays fenced until
    the window rolls past, so clients of ``lvstore`` have no path through this
    node meanwhile -- which they effectively did not have anyway, since SPDK
    closed it again on every IO.
    """
    ec.log_event_cluster(
        cluster_id=node.cluster_id,
        domain=ec.DOMAIN_CLUSTER,
        event=ec.EVENT_FENCE_LOOP,
        db_object=node,
        caused_by=caused_by,
        event_level=EventObj.LEVEL_ERROR,
        message=(f"Port {port} ({lvstore}) on this node was released {releases} "
                 f"times in {window_sec}s and SPDK fenced it again each time: an "
                 f"IO on {lvstore} fails on every node that takes leadership. "
                 f"Leaving the port blocked for up to {window_sec}s instead of "
                 f"feeding the loop. Check the 'distr error' events for the "
                 f"affected distrib."),
        node_id=node.get_id(),
        code="snode_fence_loop_detected")


def jm_repl_tasks_found(node, jm_vuid, caused_by=ec.CAUSED_BY_MONITOR):
    ec.log_event_cluster(
        cluster_id=node.cluster_id,
        domain=ec.DOMAIN_CLUSTER,
        event=ec.EVENT_STATUS_CHANGE,
        db_object=node,
        caused_by=caused_by,
        event_level=EventObj.LEVEL_WARN,
        message=f"JM replication task found for jm {jm_vuid}",
        node_id=node.get_id(),
        code="jm_repl_tasks_found")


def jm_wiped_after_corruption(node, failed_at, error, caused_by=ec.CAUSED_BY_MONITOR):
    """A restart found the node's JM corrupt and replaced it with a wiped one;
    JC resyncs it from the peer JMs."""
    ec.log_event_cluster(
        cluster_id=node.cluster_id,
        domain=ec.DOMAIN_CLUSTER,
        event=ec.EVENT_STATUS_CHANGE,
        db_object=node,
        caused_by=caused_by,
        event_level=EventObj.LEVEL_WARN,
        message=(f"JM of node {node.get_id()} was corrupt ({failed_at} failed: {error}); "
                 f"it was wiped and re-created, and is resynced from the peer JMs"),
        node_id=node.get_id(),
        code="jm_wiped_after_corruption")


def jm_corrupt_not_wiped(node, failed_at, error, reason, caused_by=ec.CAUSED_BY_MONITOR):
    """A restart found the node's JM corrupt but wiping it could lose the only
    copy of journal data: the restart keeps failing until an operator acts."""
    ec.log_event_cluster(
        cluster_id=node.cluster_id,
        domain=ec.DOMAIN_CLUSTER,
        event=ec.EVENT_STATUS_CHANGE,
        db_object=node,
        caused_by=caused_by,
        event_level=EventObj.LEVEL_CRITICAL,
        message=(f"JM of node {node.get_id()} is corrupt ({failed_at} failed: {error}) and was "
                 f"NOT wiped: {reason}. The node cannot restart until the journal is repaired "
                 f"or its peer JMs are online again"),
        node_id=node.get_id(),
        code="jm_corrupt_not_wiped")


def jm_raid_not_rebuilt(node, reason, caused_by=ec.CAUSED_BY_MONITOR):
    """The devices of a node changed and its JM raid was not rebuilt over
    them, because the JM holds the only copy of a journal."""
    ec.log_event_cluster(
        cluster_id=node.cluster_id,
        domain=ec.DOMAIN_CLUSTER,
        event=ec.EVENT_STATUS_CHANGE,
        db_object=node,
        caused_by=caused_by,
        event_level=EventObj.LEVEL_WARN,
        message=(f"JM raid of node {node.get_id()} was not rebuilt over the node's current "
                 f"devices: {reason}. It keeps the layout it has until the node is restarted"),
        node_id=node.get_id(),
        code="jm_raid_not_rebuilt")


def jm_raid_rebuild_failing(node, error, caused_by=ec.CAUSED_BY_MONITOR):
    """The rebuild of a node's JM raid took the old JM down and has not built
    the new one: the node runs without a journal copy of its own."""
    ec.log_event_cluster(
        cluster_id=node.cluster_id,
        domain=ec.DOMAIN_CLUSTER,
        event=ec.EVENT_STATUS_CHANGE,
        db_object=node,
        caused_by=caused_by,
        event_level=EventObj.LEVEL_CRITICAL,
        message=(f"JM raid rebuild of node {node.get_id()} is failing ({error}). The node has "
                 f"no JM of its own until it succeeds; the rebuild is repeated until it does"),
        node_id=node.get_id(),
        code="jm_raid_rebuild_failing")


def jm_raid_rebuild_kept(node, task_id, stage, ending, result, times, caused_by=ec.CAUSED_BY_MONITOR):
    """A JM raid rebuild task was canceled, aborted or out of retries with a
    stage still owed, and was kept instead of ended."""
    ec.log_event_cluster(
        cluster_id=node.cluster_id,
        domain=ec.DOMAIN_CLUSTER,
        event=ec.EVENT_STATUS_CHANGE,
        db_object=node,
        caused_by=caused_by,
        event_level=EventObj.LEVEL_CRITICAL if ending == "gave_up" else EventObj.LEVEL_WARN,
        message=(f"JM raid rebuild task {task_id} of node {node.get_id()} was not ended "
                 f"({ending}: {result}): it still owes its {stage} stage and was kept, for the "
                 f"{times}. time. It runs until the stage is done or the node is removed, and "
                 f"no other node's JM raid is rebuilt meanwhile"),
        node_id=node.get_id(),
        code="jm_raid_rebuild_kept")


def node_ports_changed(node, caused_by=ec.CAUSED_BY_MONITOR):
    db_controller = DBController()
    cluster = db_controller.get_cluster_by_id(node.cluster_id)
    ec.log_event_cluster(
        cluster_id=node.cluster_id,
        domain=ec.DOMAIN_CLUSTER,
        event=ec.EVENT_STATUS_CHANGE,
        db_object=node,
        caused_by=caused_by,
        event_level=EventObj.LEVEL_WARN,
        message=f"Storage node ports set, LVol:{node.lvol_subsys_port} RPC:{node.rpc_port} Internal:{node.nvmf_port}",
        node_id=node.get_id(),
        code="node_ports_changed")
    if cluster.mode == "kubernetes":
        utils.patch_cr_node_status(
            group=constants.CR_GROUP,
            version=constants.CR_VERSION,
            plural=node.cr_plural,
            namespace=node.cr_namespace,
            name=node.cr_name,
            node_uuid=node.get_id(),
            node_mgmt_ip=node.mgmt_ip,
            updates={"nvmf_port": node.nvmf_port, "rpc_port": node.rpc_port, "lvol_port": node.lvol_subsys_port},
        )
