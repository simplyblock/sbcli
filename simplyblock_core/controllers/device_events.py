import logging

from simplyblock_core import constants, utils
from simplyblock_core.controllers import events_controller as ec
from simplyblock_core.db_controller import DBController
from simplyblock_core.models.events import EventObj
from simplyblock_core.models.nvme_device import NVMeDevice

logger = logging.getLogger()


def _device_event(device, message, caused_by, event):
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
        storage_id=device.cluster_device_order)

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
    _device_event(device, f"Device created: {device.get_id()}", caused_by, ec.EVENT_OBJ_CREATED)
    if (device.by_id_path or "").startswith("/dev/disk/by-path/"):
        device_named_by_slot(device, caused_by)


def device_named_by_slot(device, caused_by=ec.CAUSED_BY_CLI):
    """WARNING-level cluster-log entry for a device recorded by its by-path link.

    The link names the slot and not the disk, so a disk replaced in that slot
    is opened as the one recorded. It is the only persistent name a virtio-blk
    disk without a serial has, which is why the device is accepted; the event
    is how an operator learns what the name rests on."""
    message = (f"Device {device.get_id()} is recorded by its slot ({device.by_id_path}), "
               f"which names whatever disk sits in that slot: a disk replaced there is "
               f"taken as this one. Give the disk a serial in the machine's definition, "
               f"which udev publishes as a by-id link")
    logger.warning(message)
    db_controller = DBController()
    snode = db_controller.get_storage_node_by_id(device.node_id)
    ec.log_event_cluster(
        cluster_id=snode.cluster_id,
        domain=ec.DOMAIN_CLUSTER,
        event=ec.EVENT_OBJ_CREATED,
        db_object=device,
        caused_by=caused_by,
        message=message,
        node_id=device.get_id(),
        event_level=EventObj.LEVEL_WARN,
        storage_id=device.cluster_device_order)


def device_delete(device, caused_by=ec.CAUSED_BY_CLI):
    _device_event(device, f"Device deleted: {device.get_id()}", caused_by, ec.EVENT_OBJ_DELETED)


def device_health_check_change(device, new_state, old_status, caused_by=ec.CAUSED_BY_CLI):
    _device_event(device, f"Device health changed from: {old_status} to: {new_state}", caused_by, ec.EVENT_STATUS_CHANGE)


def device_status_change(device, new_state, old_status, caused_by=ec.CAUSED_BY_CLI):
    _device_event(device, f"Device status changed from: {old_status} to: {new_state}", caused_by, ec.EVENT_STATUS_CHANGE)


def device_restarted(device, caused_by=ec.CAUSED_BY_CLI):
    _device_event(device, f"Device restarted, status: {device.status}", caused_by, ec.EVENT_STATUS_CHANGE)


def device_reset(device, caused_by=ec.CAUSED_BY_CLI):
    _device_event(device, "Device reset", caused_by, ec.EVENT_STATUS_CHANGE)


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
        storage_id=device.cluster_device_order)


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
        storage_id=device.cluster_device_order)


def device_resized(device, old_size, new_size, caused_by=ec.CAUSED_BY_CLI):
    _device_event(
        device,
        f"Device grown from {utils.humanbytes(old_size)} to {utils.humanbytes(new_size)}",
        caused_by, ec.EVENT_STATUS_CHANGE)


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
        storage_id=device.cluster_device_order)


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
        storage_id=device.cluster_device_order)
