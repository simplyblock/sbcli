import logging

from simplyblock_core import constants, utils
from simplyblock_core.controllers import events_controller as ec
from simplyblock_core.db_controller import DBController
from simplyblock_core.models.events import EventObj
from simplyblock_core.models.nvme_device import NVMeDevice

logger = logging.getLogger()


def _device_event(device, message, caused_by, event, code=None):
    db_controller = DBController()
    snode = db_controller.get_storage_node_by_id(device.node_id)
    ec.log_event_cluster(
        cluster_id=snode.cluster_id,
        domain=ec.DOMAIN_CLUSTER,
        event=event,
        db_object=device,
        caused_by=caused_by,
        message=message,
        node_id=device.get_id(),
        storage_id=device.cluster_device_order,
        code=code)

    cluster = db_controller.get_cluster_by_id(snode.cluster_id)
    if cluster.mode == "kubernetes":
        total_devices = len(snode.nvme_devices)
        online_devices = 0
        for dev in snode.nvme_devices:
            if dev.status == NVMeDevice.STATUS_ONLINE:
                online_devices += 1
        utils.patch_cr_node_status(
            group=constants.CR_GROUP,
            version=constants.CR_VERSION,
            plural=snode.cr_plural,
            namespace=snode.cr_namespace,
            name=snode.cr_name,
            node_uuid=snode.get_id(),
            node_mgmt_ip=snode.mgmt_ip,
            updates={"devices": f"{total_devices}/{online_devices}"},
        )


def device_create(device, caused_by=ec.CAUSED_BY_CLI):
    _device_event(device, f"Device created: {device.get_id()}", caused_by, ec.EVENT_OBJ_CREATED, code="device_create")


def device_delete(device, caused_by=ec.CAUSED_BY_CLI):
    _device_event(device, f"Device deleted: {device.get_id()}", caused_by, ec.EVENT_OBJ_DELETED, code="device_delete")


def device_health_check_change(device, new_state, old_status, caused_by=ec.CAUSED_BY_CLI):
    _device_event(device, f"Device health changed from: {old_status} to: {new_state}", caused_by, ec.EVENT_STATUS_CHANGE, code="device_health_check_change")


def device_status_change(device, new_state, old_status, caused_by=ec.CAUSED_BY_CLI):
    _device_event(device, f"Device status changed from: {old_status} to: {new_state}", caused_by, ec.EVENT_STATUS_CHANGE, code="device_status_change")


def device_restarted(device, caused_by=ec.CAUSED_BY_CLI):
    _device_event(device, f"Device restarted, status: {device.status}", caused_by, ec.EVENT_STATUS_CHANGE, code="device_restarted")


def device_reset(device, caused_by=ec.CAUSED_BY_CLI):
    _device_event(device, "Device reset", caused_by, ec.EVENT_STATUS_CHANGE, code="device_reset")


def device_restart_teardown_warning(device, message, caused_by=ec.CAUSED_BY_MONITOR):
    """WARNING-level cluster-log entry when one or more teardown steps failed
    during a device restart (the restart still proceeds with the recreate)."""
    db_controller = DBController()
    snode = db_controller.get_storage_node_by_id(device.node_id)
    ec.log_event_cluster(
        cluster_id=snode.cluster_id,
        domain=ec.DOMAIN_CLUSTER,
        event=ec.EVENT_STATUS_CHANGE,
        db_object=device,
        caused_by=caused_by,
        message=message,
        node_id=device.get_id(),
        event_level=EventObj.LEVEL_WARN,
        storage_id=device.cluster_device_order,
        code="device_restart_teardown_warning")


def device_latency_outlier(device, message, caused_by=ec.CAUSED_BY_MONITOR):
    """WARNING-level cluster-log entry for a device whose IO latency deviates
    significantly from the cluster's other devices (gray-failure early warning)."""
    db_controller = DBController()
    snode = db_controller.get_storage_node_by_id(device.node_id)
    ec.log_event_cluster(
        cluster_id=snode.cluster_id,
        domain=ec.DOMAIN_CLUSTER,
        event=ec.EVENT_STATUS_CHANGE,
        db_object=device,
        caused_by=caused_by,
        message=message,
        node_id=device.get_id(),
        event_level=EventObj.LEVEL_WARN,
        storage_id=device.cluster_device_order,
        code="device_latency_outlier")


def device_resized(device, old_size, new_size, caused_by=ec.CAUSED_BY_CLI):
    _device_event(
        device,
        f"Device grown from {utils.humanbytes(old_size)} to {utils.humanbytes(new_size)}",
        caused_by, ec.EVENT_STATUS_CHANGE,
        code="device_resized")


def device_shrink_detected(device, backend_size, caused_by=ec.CAUSED_BY_CLI):
    """ERROR-level cluster-log entry for a block device found smaller than
    its storage device. The device_shrunk alert stands until a rescan sees
    the block device at its full size again."""
    db_controller = DBController()
    snode = db_controller.get_storage_node_by_id(device.node_id)
    ec.log_event_cluster(
        cluster_id=snode.cluster_id,
        domain=ec.DOMAIN_CLUSTER,
        event=ec.EVENT_STATUS_CHANGE,
        db_object=device,
        caused_by=caused_by,
        message=(f"Block device of the device shrank to {utils.humanbytes(backend_size)}, "
                 f"below the device size of {utils.humanbytes(device.size)}. Shrinking is not "
                 f"supported: restore the LUN to at least the device size"),
        node_id=device.get_id(),
        event_level=EventObj.LEVEL_ERROR,
        storage_id=device.cluster_device_order,
        code="device_shrink_detected")


def device_resize_failed(device, message, caused_by=ec.CAUSED_BY_CLI):
    """WARNING-level cluster-log entry for a device growth that could not
    complete. The message says whether the device is unchanged or was set
    unavailable."""
    db_controller = DBController()
    snode = db_controller.get_storage_node_by_id(device.node_id)
    ec.log_event_cluster(
        cluster_id=snode.cluster_id,
        domain=ec.DOMAIN_CLUSTER,
        event=ec.EVENT_STATUS_CHANGE,
        db_object=device,
        caused_by=caused_by,
        message=message,
        node_id=device.get_id(),
        event_level=EventObj.LEVEL_WARN,
        storage_id=device.cluster_device_order,
        code="device_resize_failed")
