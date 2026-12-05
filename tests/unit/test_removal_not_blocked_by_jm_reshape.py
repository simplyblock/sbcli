"""A node's removal does not wait for the JM raid rebuild it queued itself.

The removal migrates the node's devices out, and every device that reaches
failed_and_migrated queues a rebuild of the node's JM raid. That rebuild runs
only on an online node, so it waits on a node that is leaving, and counted as
an active task of the node it made the final DELETE refuse the removal after
the drain had finished.
"""

from unittest.mock import patch

import pytest

from simplyblock_core.controllers import tasks_controller
from simplyblock_core.models.job_schedule import JobSchedule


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
