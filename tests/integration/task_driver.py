"""Driving a task runner's ``RunnerSpec`` the way ``serve()`` does, against the
real FoundationDB.

``drive`` is one pass of the driver over one task: eligibility, the lease claim,
the cancel / retry-ceiling checks, the move to RUNNING, the handler and the
outcome commit (``TaskRunner._process``). It does not go through ``_dispatch``,
so the in-flight, exclusion, concurrency and backoff gates are not exercised, and
a new driver per call means repeated calls model no backoff timing.
"""
import dataclasses
from unittest.mock import MagicMock

from simplyblock_core.models.job_schedule import JobSchedule
from simplyblock_core.services import task_runner_base as trb

db = trb.db


def drive(spec, task, cluster=None, handler=None) -> JobSchedule:
    """One driver pass over ``task``; the task as stored afterwards.

    ``task`` and ``cluster`` are re-read from the database, the cluster from the
    task's ``cluster_id`` unless given. ``handler`` replaces the spec's handler
    and nothing else, to see whether the driver reaches it.
    """
    fresh = db.get_task_by_id(task.uuid)
    assert fresh.function_name in spec.function_names, (fresh.function_name, spec.name)
    if cluster is None:
        cluster = db.get_cluster_by_id(fresh.cluster_id)
    if handler is not None:
        spec = dataclasses.replace(spec, handler=handler)
    runner = trb.TaskRunner(spec)
    try:
        runner._process(fresh, cluster, [])
    finally:
        runner._executor.shutdown(wait=True)
    return db.get_task_by_id(task.uuid)


def handler_reached(spec, task, cluster=None) -> bool:
    """Whether one driver pass over ``task`` reaches the spec's handler.

    The handler is replaced by a recorder, so a task that reaches it ends DONE.
    A task that does not is asserted untouched: not claimed, nothing written.
    """
    before = db.get_task_by_id(task.uuid)
    handler = MagicMock()
    after = drive(spec, task, cluster, handler=handler)
    if not handler.called:
        assert _row(after) == _row(before)
    return handler.called


def _row(task):
    return (task.status, task.function_result, task.retry, task.canceled, task.owner, task.updated_at)

