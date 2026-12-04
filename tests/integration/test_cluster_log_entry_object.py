"""A log entry written by an event helper, read back through the cluster log,
says which object it is about and which situation it reports.

The operator records each relevant entry as a Kubernetes event on the object it
concerns (operator design-control-plane-event-bridge.md §4), so the code and
the object must survive the write to FoundationDB and come back on the same
path the API serves (cluster_ops.get_log_events -> ClusterLogEntryDTO).
The database is real; nothing here talks to a storage node.
"""
import uuid

from simplyblock_core import cluster_ops
from simplyblock_core.controllers import device_events, storage_events
from simplyblock_core.db_controller import DBController
from simplyblock_core.models.cluster import Cluster
from simplyblock_core.models.nvme_device import NVMeDevice
from simplyblock_core.models.storage_node import StorageNode
from simplyblock_web.api.v2._dtos import ClusterLogEntryDTO

db = DBController()


def _seed():
    cluster = Cluster()
    cluster.uuid = str(uuid.uuid4())
    cluster.status = Cluster.STATUS_ACTIVE
    cluster.write_to_db(db.kv_store)

    device = NVMeDevice()
    device.uuid = str(uuid.uuid4())
    device.cluster_device_order = 2

    node = StorageNode()
    node.uuid = str(uuid.uuid4())
    node.cluster_id = cluster.uuid
    node.status = StorageNode.STATUS_ONLINE
    device.node_id = node.uuid
    node.nvme_devices = [device]
    node.write_to_db(db.kv_store)
    return cluster, node, device


def _entries(cluster):
    return [ClusterLogEntryDTO.from_model(e) for e in cluster_ops.get_log_events(cluster.uuid)]


def test_a_node_entry_reads_back_with_its_code_and_node():
    cluster, node, _ = _seed()

    storage_events.snode_add(node)

    (entry,) = _entries(cluster)
    assert entry.code == 'snode_add'
    assert (entry.object_kind, entry.object_id, entry.object_node_id) == ('StorageNode', node.uuid, node.uuid)
    assert entry.domain == 'cluster'


def test_a_device_entry_reads_back_naming_the_node_the_device_is_on():
    cluster, node, device = _seed()

    device_events.device_reset(device)

    (entry,) = _entries(cluster)
    assert entry.code == 'device_reset'
    assert (entry.object_kind, entry.object_id) == ('NVMeDevice', device.uuid)
    # node_id is the device's own id on a device entry; object_node_id is the node.
    assert entry.node_id == device.uuid
    assert entry.object_node_id == node.uuid
    assert entry.storage_id == 2
