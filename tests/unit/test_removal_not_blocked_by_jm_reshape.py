"""A node's removal does not wait for the JM raid rebuild it queued itself.

The removal migrates the node's devices out, and every device that reaches
failed_and_migrated queues a rebuild of the node's JM raid. That rebuild runs
only on an online node, so it waits on a node that is leaving, and counted as
an active task of the node it made the final DELETE refuse the removal after
the drain had finished.
"""

from types import SimpleNamespace
from unittest.mock import MagicMock, call, patch

import pytest

from simplyblock_core import storage_node_ops
from simplyblock_core.controllers import device_controller, tasks_controller
from simplyblock_core.models.job_schedule import JobSchedule
from simplyblock_core.models.nvme_device import JMDevice, NVMeDevice
from simplyblock_core.models.storage_node import StorageNode


def _task(function_name, params=None, status=JobSchedule.STATUS_SUSPENDED, canceled=False):
    task = JobSchedule()
    task.uuid = f"{function_name}-task"
    task.cluster_id = "cl"
    task.node_id = "n1"
    task.function_name = function_name
    task.function_params = params or {}
    task.status = status
    task.canceled = canceled
    return task


def _blocking(tasks):
    with patch.object(tasks_controller.db, "get_job_tasks", return_value=tasks):
        return tasks_controller.get_node_tasks_blocking_removal("cl", "n1")


def test_a_waiting_jm_raid_rebuild_does_not_block_the_removal():
    assert _blocking([_task(JobSchedule.FN_JM_RAID_RESHAPE)]) == []


def test_a_jm_raid_rebuild_that_was_checked_but_took_nothing_down_does_not_block():
    assert _blocking([_task(JobSchedule.FN_JM_RAID_RESHAPE, {"phase": "rebuild"})]) == []


@pytest.mark.parametrize("params", [
    {"phase": "rebuild", "taken_down": True},
    {"phase": "resync"},
])
def test_a_jm_raid_rebuild_that_took_the_journal_down_still_blocks(params):
    task = _task(JobSchedule.FN_JM_RAID_RESHAPE, params)
    assert _blocking([task]) == [task]


def test_other_work_on_the_node_still_blocks():
    restart = _task(JobSchedule.FN_NODE_RESTART)
    assert _blocking([restart, _task(JobSchedule.FN_JM_RAID_RESHAPE)]) == [restart]


def test_the_shutdown_guard_still_sees_the_rebuild():
    # get_active_node_tasks is unchanged: only the removal looks past the
    # rebuild, because only the removal ends the need for it.
    task = _task(JobSchedule.FN_JM_RAID_RESHAPE)
    with patch.object(tasks_controller.db, "get_job_tasks", return_value=[task]):
        assert tasks_controller.get_active_node_tasks("cl", "n1") == [task]


# The removal does not queue the rebuild in the first place: retiring a device
# of a node that is leaving asks for nothing.

def _node_with_a_retired_device(status):
    """A node whose first drive was migrated out after a failure, so its JM
    raid is built over a member its devices no longer call for."""
    snode = StorageNode()
    snode.uuid = "n1"
    snode.cluster_id = "cl"
    snode.status = status
    snode.num_partitions_per_dev = 1
    snode.jm_percent = 3
    snode.nvme_devices = []
    for index, dev_status in enumerate([NVMeDevice.STATUS_FAILED_AND_MIGRATED, NVMeDevice.STATUS_ONLINE]):
        dev = NVMeDevice()
        dev.uuid = f"dev{index}"
        dev.nvme_controller = f"nvme_{index}"
        dev.nvme_bdev = f"nvme_{index}n1p2"
        dev.is_partition = True
        dev.status = dev_status
        snode.nvme_devices.append(dev)
    jm = JMDevice()
    jm.uuid = "jm1"
    jm.jm_nvme_bdev_list = ["nvme_0n1p1", "nvme_1n1p1"]
    snode.jm_device = jm
    return snode


def _queued_for(snode):
    db = MagicMock()
    db.get_storage_node_by_id.return_value = snode
    with patch.object(device_controller, "DBController", return_value=db), \
            patch.object(device_controller.tasks_controller, "add_jm_raid_reshape_task") as add:
        device_controller.queue_jm_raid_reshape("n1")
    return add.call_args_list


@pytest.mark.parametrize("status", StorageNode.DEPARTING_STATUSES)
def test_a_node_that_is_leaving_gets_no_rebuild_queued(status):
    snode = _node_with_a_retired_device(status)
    assert device_controller.jm_raid_reshape_needed(snode)
    assert _queued_for(snode) == []


@pytest.mark.parametrize("status", [StorageNode.STATUS_ONLINE, StorageNode.STATUS_OFFLINE,
                                    StorageNode.STATUS_UNREACHABLE])
def test_a_node_that_stays_gets_its_rebuild_queued(status):
    # An offline node comes back; its rebuild waits for it in the task runner.
    assert _queued_for(_node_with_a_retired_device(status)) == [call("cl", "n1")]


# The delete of a removed node looks at its tasks the way the removal did.

class _PastTheTaskCheck(Exception):
    pass


def _delete(blocking, force=False):
    node = SimpleNamespace(uuid="n1", cluster_id="cl", status=StorageNode.STATUS_REMOVED,
                           pod_network=True, rpc_port=8080)
    node.get_id = lambda: "n1"
    db = MagicMock()
    db.get_storage_node_by_id.return_value = node
    with patch.object(storage_node_ops, "DBController", return_value=db), \
            patch.object(storage_node_ops.tasks_controller, "get_active_node_tasks",
                         return_value=[_task(JobSchedule.FN_JM_RAID_RESHAPE)]), \
            patch.object(storage_node_ops.tasks_controller, "get_node_tasks_blocking_removal",
                         return_value=blocking), \
            patch.object(storage_node_ops.tasks_controller, "cancel_task") as cancel, \
            patch.object(storage_node_ops.time, "sleep"), \
            patch.object(storage_node_ops, "_delete_spdk_service", side_effect=_PastTheTaskCheck):
        try:
            return storage_node_ops.delete_storage_node("n1", force=force), cancel
        except _PastTheTaskCheck:
            return "deleting", cancel


def test_a_removed_node_is_deleted_past_the_rebuild_its_removal_queued():
    assert _delete(blocking=[])[0] == "deleting"


def test_other_work_on_a_removed_node_still_refuses_the_delete():
    assert _delete(blocking=[_task(JobSchedule.FN_NODE_RESTART)])[0] is False


def test_a_forced_delete_cancels_the_work_that_refused_it():
    restart = _task(JobSchedule.FN_NODE_RESTART)
    result, cancel = _delete(blocking=[restart], force=True)
    assert result == "deleting"
    cancel.assert_called_once_with(restart.uuid)
