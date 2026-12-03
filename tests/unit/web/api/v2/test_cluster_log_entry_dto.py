"""What a cluster log entry says about the object it concerns.

The operator records each relevant log entry as a Kubernetes event on the
object it is about (operator design-control-plane-event-bridge.md §4, §7).
For that the entry has to say which object that is, its kind and id, the
storage node and pool it sits on, where in the control plane it came from,
how often it repeated, and which situation it reports. Each kind keeps those
in a different place: a device entry's node_id is the device itself, and a
snapshot's node is on the volume it was taken from.
"""

from simplyblock_core.models.events import EventObj
from simplyblock_web.api.v2._dtos import ClusterLogEntryDTO
from tests.unit.web.api.v2._factories import (
    DEVICE_ID,
    POOL_ID,
    SNAPSHOT_ID,
    STORAGE_NODE_ID,
    VOLUME_ID,
    make_event,
)


def dto(**attrs) -> ClusterLogEntryDTO:
    return ClusterLogEntryDTO.from_model(make_event(**attrs))


def test_an_entry_carries_where_it_came_from_and_how_often():
    entry = dto(domain='cluster', caused_by='monitor', count=3)

    assert (entry.domain, entry.caused_by, entry.count) == ('cluster', 'monitor', 3)


def test_a_storage_node_entry_names_the_node():
    entry = dto(object_name='StorageNode', object_dict={'uuid': STORAGE_NODE_ID})

    assert entry.object_kind == 'StorageNode'
    assert entry.object_id == STORAGE_NODE_ID
    assert entry.object_node_id == STORAGE_NODE_ID
    assert entry.object_pool_id is None


def test_a_device_entry_names_the_device_and_the_node_it_is_on():
    # device_events writes the device's own id into node_id.
    entry = dto(node_id=DEVICE_ID, object_name='NVMeDevice',
                object_dict={'uuid': DEVICE_ID, 'node_id': STORAGE_NODE_ID})

    assert entry.object_kind == 'NVMeDevice'
    assert entry.object_id == DEVICE_ID
    assert entry.object_node_id == STORAGE_NODE_ID


def test_a_volume_entry_names_its_node_and_pool():
    entry = dto(object_name='LVol',
                object_dict={'uuid': VOLUME_ID, 'node_id': STORAGE_NODE_ID, 'pool_uuid': POOL_ID})

    assert (entry.object_kind, entry.object_id) == ('LVol', VOLUME_ID)
    assert (entry.object_node_id, entry.object_pool_id) == (STORAGE_NODE_ID, POOL_ID)


def test_a_snapshot_entry_takes_its_node_from_the_volume_it_was_taken_from():
    entry = dto(object_name='SnapShot', object_dict={
        'uuid': SNAPSHOT_ID, 'pool_uuid': POOL_ID, 'lvol': {'uuid': VOLUME_ID, 'node_id': STORAGE_NODE_ID}})

    assert (entry.object_kind, entry.object_id) == ('SnapShot', SNAPSHOT_ID)
    assert (entry.object_node_id, entry.object_pool_id) == (STORAGE_NODE_ID, POOL_ID)


def test_a_pool_entry_names_the_pool():
    entry = dto(object_name='Pool', object_dict={'uuid': POOL_ID})

    assert (entry.object_kind, entry.object_id) == ('Pool', POOL_ID)
    assert entry.object_node_id is None
    assert entry.object_pool_id == POOL_ID


def test_an_entry_about_no_object_names_none():
    # A distrib event carries the distrib's own payload, not a model.
    entry = dto(object_name='', object_dict={'event_type': 'device_unavailable', 'storage_ID': 4})

    assert entry.object_kind is None
    assert entry.object_id is None
    assert entry.object_node_id is None
    assert entry.object_pool_id is None


def test_the_situation_code_is_passed_through_and_absent_when_unset():
    assert dto(code='snode_rpc_timeout').code == 'snode_rpc_timeout'
    assert dto().code is None


def test_an_event_records_no_code_unless_given_one():
    assert EventObj().code == ''
