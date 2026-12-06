"""A removal takes over the migration work queued on the node it removes.

A failed-device migration runs on the node it is queued for, and only while
that node is online. One queued while the node was up stayed tied to it when the
node went down, and the removal's admission counted it as active work on the
node: the removal waited for a task that waited for the node to come back
("Can not remove node ...: 2 active task(s) on the node
(failed_device_migration)", Talos lab 2026-12-06 -- a device set failed, its
node shut down before the migration ran, then removed through the CRD).

The removal now moves such a task to the node's stand-in (its secondary, or its
tertiary), drops the re-balance work of a node that is leaving, and re-queues
the migration of a device that is failed with nothing migrating it.
"""

from unittest.mock import MagicMock, patch

import pytest

from simplyblock_core import storage_node_ops
from simplyblock_core.controllers import tasks_controller
from simplyblock_core.models.job_schedule import JobSchedule
from simplyblock_core.models.nvme_device import NVMeDevice
from simplyblock_core.models.storage_node import StorageNode
from simplyblock_core.services import (
    tasks_runner_failed_migration,
    tasks_runner_new_dev_migration,
)
from simplyblock_core.services.task_runner_base import TaskAbort


def _task(function_name, node_id="n1", device_id="dev1", distr_name="distr_a"):
    task = JobSchedule()
    task.uuid = f"{function_name}-{node_id}-{distr_name}"
    task.cluster_id = "cl"
    task.node_id = node_id
    task.device_id = device_id
    task.function_name = function_name
    task.function_params = {"distr_name": distr_name}
    task.status = JobSchedule.STATUS_SUSPENDED
    task.canceled = False
    return task


def _node(node_id, status, secondary="", tertiary=""):
    node = StorageNode()
    node.uuid = node_id
    node.cluster_id = "cl"
    node.status = status
    node.secondary_node_id = secondary
    node.tertiary_node_id = tertiary
    return node


# --- the admission ---------------------------------------------------------

def _blocking(tasks):
    with patch.object(tasks_controller.db, "get_job_tasks", return_value=tasks):
        return tasks_controller.get_node_tasks_blocking_removal("cl", "n1")


@pytest.mark.parametrize("function_name", [
    JobSchedule.FN_FAILED_DEV_MIG, JobSchedule.FN_DEV_MIG, JobSchedule.FN_NEW_DEV_MIG,
])
def test_the_nodes_device_migrations_do_not_block_its_removal(function_name):
    assert _blocking([_task(function_name)]) == []


@pytest.mark.parametrize("function_name", [
    JobSchedule.FN_LVOL_MIG, JobSchedule.FN_NODE_RESTART, JobSchedule.FN_NODE_ADD,
])
def test_other_work_on_the_node_still_blocks(function_name):
    task = _task(function_name)
    assert _blocking([task, _task(JobSchedule.FN_FAILED_DEV_MIG)]) == [task]


def test_device_migrations_of_other_nodes_are_not_the_removals_business():
    # get_active_node_tasks is scoped to the node; a peer's task never shows up.
    assert _blocking([_task(JobSchedule.FN_LVOL_MIG, node_id="n2")]) == []


# --- the take-over ---------------------------------------------------------

def _take_over(node, peers, tasks, sync=False):
    """Run take_over_departing_node_migrations; return (taken, ordered calls)."""
    calls = []
    by_id = {p.get_id(): p for p in peers}

    def get_node(node_id):
        return by_id[node_id]

    def add_task(function_name, cluster_id, node_id, device_id, **kwargs):
        calls.append(("add", function_name, node_id, device_id, kwargs["function_params"]["distr_name"]))
        return "new-task"

    def cancel(task, mutate):
        calls.append(("cancel", task.uuid))
        return task

    with patch.object(tasks_controller.db, "get_job_tasks", return_value=tasks), \
            patch.object(tasks_controller.db, "get_storage_node_by_id", side_effect=get_node), \
            patch.object(tasks_controller, "_add_task", side_effect=add_task), \
            patch.object(tasks_controller, "_cancel_atomically", side_effect=cancel), \
            patch.object(tasks_controller.tasks_events, "task_canceled"), \
            patch.object(tasks_controller.storage_node_ops, "_sync_site", return_value=sync):
        taken = tasks_controller.take_over_departing_node_migrations(node)
    return taken, calls


def test_a_failed_device_migration_moves_to_the_secondary_before_it_is_canceled():
    node = _node("n1", StorageNode.STATUS_MIGRATING_DEVICES, secondary="n2", tertiary="n3")
    peers = [_node("n2", StorageNode.STATUS_ONLINE), _node("n3", StorageNode.STATUS_ONLINE)]
    failed = _task(JobSchedule.FN_FAILED_DEV_MIG)

    taken, calls = _take_over(node, peers, [failed])

    assert taken == 1
    # Queued first: the device always has an open migration, so the canceled
    # task's on_finish finds one and does not tag the device migrated.
    assert calls == [
        ("add", JobSchedule.FN_FAILED_DEV_MIG, "n2", "dev1", "distr_a"),
        ("cancel", failed.uuid),
    ]


def test_the_tertiary_stands_in_when_the_secondary_is_leaving_too():
    node = _node("n1", StorageNode.STATUS_MIGRATING_DEVICES, secondary="n2", tertiary="n3")
    peers = [_node("n2", StorageNode.STATUS_PENDING_REMOVAL), _node("n3", StorageNode.STATUS_ONLINE)]

    _, calls = _take_over(node, peers, [_task(JobSchedule.FN_FAILED_DEV_MIG)])

    assert calls[0] == ("add", JobSchedule.FN_FAILED_DEV_MIG, "n3", "dev1", "distr_a")


def test_without_a_stand_in_the_failed_device_migration_stays():
    node = _node("n1", StorageNode.STATUS_MIGRATING_DEVICES, secondary="n2")
    peers = [_node("n2", StorageNode.STATUS_PENDING_REMOVAL)]
    rebalance = _task(JobSchedule.FN_DEV_MIG)

    taken, calls = _take_over(node, peers, [_task(JobSchedule.FN_FAILED_DEV_MIG), rebalance])

    # Canceling it with nowhere to go would lose the device's migration.
    assert calls == [("cancel", rebalance.uuid)]
    assert taken == 1


def test_re_balance_and_new_device_migrations_of_a_leaving_node_are_dropped():
    node = _node("n1", StorageNode.STATUS_MIGRATING_DEVICES, secondary="n2")
    peers = [_node("n2", StorageNode.STATUS_ONLINE)]
    rebalance = _task(JobSchedule.FN_DEV_MIG)
    new_dev = _task(JobSchedule.FN_NEW_DEV_MIG, distr_name="distr_b")

    taken, calls = _take_over(node, peers, [rebalance, new_dev])

    assert taken == 2
    assert calls == [("cancel", rebalance.uuid), ("cancel", new_dev.uuid)]


def test_other_work_on_the_node_is_left_alone():
    node = _node("n1", StorageNode.STATUS_MIGRATING_DEVICES, secondary="n2")
    peers = [_node("n2", StorageNode.STATUS_ONLINE)]

    taken, calls = _take_over(node, peers, [_task(JobSchedule.FN_LVOL_MIG), _task(JobSchedule.FN_NODE_RESTART)])

    assert (taken, calls) == (0, [])


@pytest.mark.parametrize("status", [StorageNode.STATUS_ONLINE, StorageNode.STATUS_OFFLINE])
def test_a_node_that_is_not_leaving_keeps_its_work(status):
    # An offline node comes back, and its migrations run then.
    node = _node("n1", status, secondary="n2")
    peers = [_node("n2", StorageNode.STATUS_ONLINE)]

    assert _take_over(node, peers, [_task(JobSchedule.FN_FAILED_DEV_MIG)]) == (0, [])


def test_a_sync_replication_node_is_left_to_place_on_role_node():
    node = _node("n1", StorageNode.STATUS_MIGRATING_DEVICES, secondary="n2")
    peers = [_node("n2", StorageNode.STATUS_ONLINE)]

    assert _take_over(node, peers, [_task(JobSchedule.FN_FAILED_DEV_MIG)], sync=True) == (0, [])


def test_the_existing_queue_time_hand_over_uses_the_same_stand_in():
    """add_device_failed_mig_task sends a departing device node's distribs to
    the same peer the take-over picks."""
    device = MagicMock(cluster_id="cl", node_id="n1")
    device.get_id.return_value = "dev1"
    node = _node("n1", StorageNode.STATUS_MIGRATING_DEVICES, secondary="n2", tertiary="n3")
    node.lvstore_stack = [{"type": "bdev_distr", "name": "distr_a"}]
    peers = {"n1": node, "n2": _node("n2", StorageNode.STATUS_PENDING_REMOVAL),
             "n3": _node("n3", StorageNode.STATUS_ONLINE)}
    added = []
    with patch.object(tasks_controller.db, "get_storage_device_by_id", return_value=device), \
            patch.object(tasks_controller.db, "get_storage_nodes_by_cluster_id", return_value=[node]), \
            patch.object(tasks_controller.db, "get_storage_node_by_id", side_effect=peers.__getitem__), \
            patch.object(tasks_controller.storage_node_ops, "_sync_site", return_value=False), \
            patch.object(tasks_controller, "_add_task",
                         side_effect=lambda fn, cl, node_id, dev, **k: added.append(node_id)):
        tasks_controller.add_device_failed_mig_task("dev1")
    assert added == ["n3"]


# --- the removal's device step ----------------------------------------------

def _device(status):
    dev = NVMeDevice()
    dev.uuid = "dev1"
    dev.cluster_id = "cl"
    dev.status = status
    return dev


def _fail_and_migrate(dev, open_task):
    node = _node("n1", StorageNode.STATUS_MIGRATING_DEVICES, secondary="n2")
    node.nvme_devices = [dev]
    db = MagicMock()
    db.get_storage_node_by_id.return_value = node
    db.get_storage_device_by_id.return_value = dev
    tc = storage_node_ops.tasks_controller
    with patch.object(storage_node_ops, "DBController", return_value=db), \
            patch.object(storage_node_ops, "device_controller") as dc, \
            patch.object(tc, "take_over_departing_node_migrations") as take_over, \
            patch.object(tc, "get_failed_device_mig_task", return_value=open_task), \
            patch.object(tc, "add_device_failed_mig_task") as requeue:
        done = storage_node_ops._fail_and_migrate_node_devices(node)
    return done, take_over, requeue, dc


def test_the_device_step_takes_the_nodes_migrations_over_first():
    _, take_over, _, _ = _fail_and_migrate(_device(NVMeDevice.STATUS_FAILED), open_task="t1")
    take_over.assert_called_once()


def test_a_failed_device_with_nothing_migrating_it_is_queued_again():
    """After a manual cancel or a force_remove: device_set_failed queues the
    migration only on removed -> failed, which this device is past."""
    done, _, requeue, dc = _fail_and_migrate(_device(NVMeDevice.STATUS_FAILED), open_task=False)
    requeue.assert_called_once_with("dev1")
    dc.device_set_failed.assert_not_called()
    assert done is False


def test_a_failed_device_still_migrating_is_not_queued_twice():
    done, _, requeue, _ = _fail_and_migrate(_device(NVMeDevice.STATUS_FAILED), open_task="t1")
    requeue.assert_not_called()
    assert done is False


def test_a_migrated_device_is_left_alone():
    done, _, requeue, _ = _fail_and_migrate(_device(NVMeDevice.STATUS_FAILED_AND_MIGRATED), open_task=False)
    requeue.assert_not_called()
    assert done is True


# --- the runners ------------------------------------------------------------

@pytest.mark.parametrize("runner", [tasks_runner_failed_migration, tasks_runner_new_dev_migration])
def test_a_migration_on_a_removed_node_ends(runner):
    node = _node("n1", StorageNode.STATUS_REMOVED)
    with patch.object(runner.mig, "require_node", return_value=node), \
            patch.object(runner.mig, "place_on_role_node"), \
            patch.object(runner.mig, "defer_for_sync_resync", create=True):
        with pytest.raises(TaskAbort, match="Node removed"):
            runner.task_runner(_task(JobSchedule.FN_FAILED_DEV_MIG))


def test_a_migration_on_an_offline_node_still_waits_for_it():
    from simplyblock_core.services.task_runner_base import TaskRetry

    node = _node("n1", StorageNode.STATUS_OFFLINE)
    runner = tasks_runner_failed_migration
    with patch.object(runner.mig, "require_node", return_value=node), \
            patch.object(runner.mig, "place_on_role_node"), \
            patch.object(runner.mig, "require_active_cluster"), \
            patch.object(runner.mig, "migration_started", return_value=True):
        with pytest.raises(TaskRetry, match="node is not online"):
            runner.task_runner(_task(JobSchedule.FN_FAILED_DEV_MIG))
