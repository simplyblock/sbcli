"""The task runner driver's own terminal commit, against the real
FoundationDB: a handler that returns ends the task DONE "completed", and the
spec's ``on_finish`` runs on the committed DONE row.
"""
from unittest.mock import MagicMock

import pytest

from simplyblock_core.models.cluster import Cluster
from simplyblock_core.models.job_schedule import JobSchedule
from simplyblock_core.services import task_runner_base as trb
from tests.integration.task_driver import drive

db = trb.db

CLUSTER = "cluster-1"
FN = "task_runner_driver_test"


@pytest.fixture(autouse=True)
def cluster():
    c = Cluster()
    c.uuid = CLUSTER
    c.nqn = f"nqn.test:{CLUSTER}"
    c.status = Cluster.STATUS_ACTIVE
    c.write_to_db(db.kv_store)
    return c


def _seed(status=JobSchedule.STATUS_NEW, retry=0, max_retry=3, canceled=False, result=""):
    task = JobSchedule()
    task.uuid = "6b8563cd-8237-4136-9b37-7b767c15bfb8"
    task.cluster_id = CLUSTER
    task.function_name = FN
    task.status = status
    task.retry = retry
    task.max_retry = max_retry
    task.canceled = canceled
    task.function_result = result
    task.write_to_db(db.kv_store)
    return task


def _returns(_task):
    return None


def test_driver_commits_done_itself():
    task = _seed()
    on_finish = MagicMock()

    stored = drive(trb.RunnerSpec(function_names=[FN], handler=_returns, on_finish=on_finish), task)

    assert stored.status == JobSchedule.STATUS_DONE
    assert stored.function_result == "completed"
    on_finish.assert_called_once()
    assert on_finish.call_args.args[0].status == JobSchedule.STATUS_DONE
