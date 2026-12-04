import logging

from simplyblock_core.controllers import events_controller as ec

logger = logging.getLogger()


def mgmt_add(node):
    ec.log_event_cluster(
        cluster_id=node.cluster_id,
        domain=ec.DOMAIN_CLUSTER,
        event=ec.EVENT_OBJ_CREATED,
        db_object=node,
        caused_by=ec.CAUSED_BY_CLI,
        message=f"Management node added {node.hostname}",
        node_id=node.get_id(),
        code="mgmt_add")


def mgmt_remove(node):
    ec.log_event_cluster(
        cluster_id=node.cluster_id,
        domain=ec.DOMAIN_CLUSTER,
        event=ec.EVENT_OBJ_DELETED,
        db_object=node,
        caused_by=ec.CAUSED_BY_CLI,
        message=f"Management node removed {node.hostname}",
        node_id=node.get_id(),
        code="mgmt_remove")


def status_change(node, new_state, old_status, caused_by=ec.CAUSED_BY_CLI):
    ec.log_event_cluster(
        cluster_id=node.cluster_id,
        domain=ec.DOMAIN_CLUSTER,
        event=ec.EVENT_STATUS_CHANGE,
        db_object=node,
        caused_by=caused_by,
        message=f"Management node status changed from: {old_status} to: {new_state}",
        node_id=node.get_id(),
        code="status_change")


def dist_usage_warning(node, dist_usage, caused_by=ec.CAUSED_BY_MONITOR):
    ec.log_event_cluster(
        cluster_id=node.cluster_id,
        domain=ec.DOMAIN_CLUSTER,
        event=ec.EVENT_CAPACITY,
        db_object=node,
        caused_by=caused_by,
        event_level=ec.EventObj.LEVEL_WARN,
        message=f"Management node has high disk usage: {dist_usage}%",
        node_id=node.get_id(),
        code="dist_usage_warning")


def api_latency_warning(cluster_id, avg_api_req_duration, caused_by=ec.CAUSED_BY_MONITOR):
    ec.log_event_cluster(
        cluster_id=cluster_id,
        domain=ec.DOMAIN_CLUSTER,
        event=ec.EVENT_CAPACITY,
        caused_by=caused_by,
        db_object={},
        event_level=ec.EventObj.LEVEL_WARN,
        message=f"API endpoint has high latency {avg_api_req_duration}s",
        code="api_latency_warning")
