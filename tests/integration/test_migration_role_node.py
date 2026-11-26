"""The device-migration runners: the restart re-balance, the failed-device
migration and the new-device migration. The database is real FoundationDB.
The storage node RPCs are mocked, and they answer the leadership question for
each LVS name.

- On a cluster whose nodes carry a site, a task names its LVS and its owner
  (``lvs_name``, ``lvs_owner``). It runs on the primary of its LVS, the owner;
  the leadership check uses the LVS named in the task. A task that has not
  started is moved to the next member when the removal shuts its owner down,
  and a re-balance of a departing primary is skipped.
- On a cluster whose nodes have no site, the migration runs on the owner and
  the leadership check uses the owner's own LVS.
- A start answered EBUSY (the distrib's migration slot is busy) is a wait for
  a task that names its owner, and a failed attempt for any other task.
"""
import errno
import types
import uuid
from datetime import UTC, datetime, timedelta
from unittest.mock import patch

import pytest

from simplyblock_core.controllers import migration_controller, tasks_controller
from simplyblock_core.models.cluster import Cluster
from simplyblock_core.models.job_schedule import JobSchedule
from simplyblock_core.models.storage_node import StorageNode
from simplyblock_core.rpc_client import RPCConnectionError, RPCRemoteError
from simplyblock_core.services import migration_task_common as mig
from simplyblock_core.services import (
    storage_node_monitor,
    tasks_runner_failed_migration,
    tasks_runner_migration,
    tasks_runner_new_dev_migration,
)
from tests.integration import stretched_layout as layout
from tests.integration import test_migration_placement as placement
from tests.integration.task_driver import drive

db = layout.db
rpcs = layout.rpcs

DONE, SUSPENDED, RUNNING = JobSchedule.STATUS_DONE, JobSchedule.STATUS_SUSPENDED, JobSchedule.STATUS_RUNNING
COMPLETED = [{"status": "completed", "error": 0, "progress": 100}]

RUNNERS = {
    JobSchedule.FN_DEV_MIG: tasks_runner_migration,
    JobSchedule.FN_FAILED_DEV_MIG: tasks_runner_failed_migration,
    JobSchedule.FN_NEW_DEV_MIG: tasks_runner_new_dev_migration,
}
START_RPC = {
    JobSchedule.FN_DEV_MIG: "distr_migration_expansion_start",
    JobSchedule.FN_FAILED_DEV_MIG: "distr_migration_failure_start",
    JobSchedule.FN_NEW_DEV_MIG: "distr_migration_expansion_start",
}
_MIGRATION_RPCS = ("distr_migration_expansion_start", "distr_migration_failure_start", "distr_migration_status")


@pytest.fixture(autouse=True)
def _runners():
    """Make the runners' sleeps return at once, and record the calls that tag
    a device as migrated."""
    no_sleep = types.SimpleNamespace(sleep=lambda _seconds: None)
    with patch.object(tasks_runner_failed_migration, "time", no_sleep), \
            patch.object(tasks_runner_new_dev_migration, "time", no_sleep), \
            patch.object(tasks_runner_failed_migration.device_controller, "device_set_failed_and_migrated"):
        yield


# ---------------------------------------------------------------------------
# seeding and the mocked data plane
# ---------------------------------------------------------------------------

def _layout(db):
    """Nodes on two sites: a0 owns LVS_1 over a0 a1 a2, b0 owns LVS_2 over
    b0 b1 b2."""
    return layout._two_owner_layout(db)


def _plain(db):
    """The same two owners on a cluster whose nodes have no site."""
    cluster, a, b, _, _ = layout._two_owner_layout(db, sited=False)
    return cluster, [layout._fresh(db, n) for n in a], [layout._fresh(db, n) for n in b]


def _leads_lvs(rpcs, node, *lvs_names):
    """``node`` reports the leadership of ``lvs_names`` only."""
    names = set(lvs_names)
    rpcs[node.get_id()].get_lvstore.side_effect = lambda name, *a, **k: {"lvs leadership": name in names}


def _data_plane(rpcs, nodes, status=COMPLETED):
    """Every migration start on ``nodes`` succeeds; a poll answers ``status``."""
    for node in nodes:
        rpc = rpcs[node.get_id()]
        rpc.distr_migration_expansion_start.return_value = True
        rpc.distr_migration_failure_start.return_value = True
        rpc.distr_migration_status.return_value = status


def _started(rpcs, node, function_name):
    """The distribs whose migration ``node`` was asked to start."""
    return sorted(c.args[0] for c in getattr(rpcs[node.get_id()], START_RPC[function_name]).call_args_list)


def _no_migration_rpc(rpcs, *nodes):
    for node in nodes:
        for method in _MIGRATION_RPCS:
            getattr(rpcs[node.get_id()], method).assert_not_called()


def _open(db, cluster, function_name, owner=None):
    """The open ``function_name`` tasks, of ``owner``'s LVS only when given."""
    tasks = placement._tasks(db, cluster, function_name)
    if owner is not None:
        tasks = [t for t in tasks if t.function_params.get("lvs_owner") == owner.get_id()]
    return sorted(tasks, key=lambda t: t.function_params["distr_name"])


def _queue(db, cluster, function_name, node):
    """Queue ``function_name`` through its creation path: the restart of
    ``node`` for the re-balance, ``node``'s device for the others."""
    if function_name == JobSchedule.FN_DEV_MIG:
        assert tasks_controller.add_device_mig_task_for_node(node.get_id())
        return None
    dev_id = placement._device(db, cluster, node)
    if function_name == JobSchedule.FN_FAILED_DEV_MIG:
        tasks_controller.add_device_failed_mig_task(dev_id)
    else:
        tasks_controller.add_new_device_mig_task(dev_id)
    return dev_id


def _write_task(db, cluster, function_name, node_id, params, status=JobSchedule.STATUS_NEW, device_id=""):
    task = JobSchedule()
    task.uuid = str(uuid.uuid4())
    task.cluster_id = cluster.get_id()
    task.node_id = node_id
    task.device_id = device_id
    task.function_name = function_name
    task.function_params = params
    task.status = status
    task.max_retry = -1
    task.write_to_db(db.kv_store)
    return task


def _set(db, task, **fields):
    """Commit ``fields`` onto the stored ``task`` (another actor's write)."""
    def _apply(fresh):
        for key, value in fields.items():
            setattr(fresh, key, value)
        return True
    return db.atomic_update(db.get_task_by_id(task.uuid), _apply)


def _drive_all(db, tasks):
    return [drive(RUNNERS[t.function_name].SPEC, t) for t in tasks]


def _eligible(db, spec, task, cluster):
    return spec.is_eligible(db.get_task_by_id(task.uuid), cluster)


def _queued_on_owner(db, rpcs, function_name):
    """``function_name`` tasks queued through a1; a0 leads LVS_1 and b0 leads
    LVS_2, every start succeeds."""
    cluster, a, b, owner_a, owner_b = _layout(db)
    _leads_lvs(rpcs, a[0], "LVS_1")
    _leads_lvs(rpcs, b[0], "LVS_2")
    _data_plane(rpcs, (*a, *b))
    _queue(db, cluster, function_name, a[1])
    return cluster, a, b, owner_a, owner_b


# ---------------------------------------------------------------------------
# the owner runs the migrations of its LVS
# ---------------------------------------------------------------------------

class TestOwnerRuns:

    @pytest.mark.parametrize("function_name", list(RUNNERS))
    def test_home_led_runs_on_owner(self, db, rpcs, function_name):
        cluster, a, b, owner_a, _ = _layout(db)
        _leads_lvs(rpcs, a[0], "LVS_1")
        _data_plane(rpcs, (*a, *b))
        _queue(db, cluster, function_name, a[1])
        tasks = _open(db, cluster, function_name, owner_a)
        assert [t.node_id for t in tasks] == [a[0].get_id()] * 2

        assert [t.status for t in _drive_all(db, tasks)] == [DONE, DONE]
        assert _started(rpcs, a[0], function_name) == placement.LVS_1_DISTRIBS
        _no_migration_rpc(rpcs, *b)

    def test_plain_cluster_owner_runs_under_its_own_lvs(self, db, rpcs):
        cluster, a, b = _plain(db)
        _leads_lvs(rpcs, a[0], "LVS_1")
        _data_plane(rpcs, (*a, *b))
        _queue(db, cluster, JobSchedule.FN_DEV_MIG, a[1])
        tasks = [t for t in _open(db, cluster, JobSchedule.FN_DEV_MIG) if t.node_id == a[0].get_id()]
        assert [t.function_params for t in tasks] == [{"distr_name": d} for d in placement.LVS_1_DISTRIBS]

        assert [t.status for t in _drive_all(db, tasks)] == [DONE, DONE]
        assert _started(rpcs, a[0], JobSchedule.FN_DEV_MIG) == placement.LVS_1_DISTRIBS

    def test_plain_cluster_non_leader_owner_waits(self, db, rpcs):
        cluster, a, b = _plain(db)
        _leads_lvs(rpcs, a[0], "LVS_2")
        _data_plane(rpcs, (*a, *b))
        _queue(db, cluster, JobSchedule.FN_DEV_MIG, a[1])
        task = [t for t in _open(db, cluster, JobSchedule.FN_DEV_MIG) if t.node_id == a[0].get_id()][0]

        fresh = drive(tasks_runner_migration.SPEC, task)
        assert (fresh.status, fresh.retry) == (SUSPENDED, 1)
        assert fresh.function_result == f"Node {a[0].get_id()} is not the leader for LVS_1, deferring migration"
        _no_migration_rpc(rpcs, *a)


# ---------------------------------------------------------------------------
# boundaries
# ---------------------------------------------------------------------------

class TestBoundaries:

    @pytest.mark.parametrize("function_name", list(RUNNERS))
    def test_site_node_task_without_its_owner_is_aborted(self, db, rpcs, function_name):
        cluster, a, b, _, _ = _layout(db)
        dev_id = placement._device(db, cluster, a[1])
        task = _write_task(db, cluster, function_name, b[0].get_id(), {"distr_name": "distrib_11"},
                           device_id=dev_id)

        fresh = drive(RUNNERS[function_name].SPEC, task)
        assert fresh.status == DONE
        assert fresh.function_result.startswith(
            f"{function_name} of distrib_11 on {b[0].get_id()} has no lvs_owner")
        _no_migration_rpc(rpcs, *a, *b)

    @pytest.mark.parametrize("function_name", list(RUNNERS))
    def test_missing_owner_is_aborted(self, db, rpcs, function_name):
        cluster, a, b, _, _ = _layout(db)
        dev_id = placement._device(db, cluster, a[1])
        task = _write_task(db, cluster, function_name, a[0].get_id(),
                           {"distr_name": "distrib_11", "lvs_name": "LVS_1", "lvs_owner": "gone"},
                           device_id=dev_id)

        fresh = drive(RUNNERS[function_name].SPEC, task)
        assert (fresh.status, fresh.function_result) == (DONE, "Owner gone of LVS_1 not found")
        _no_migration_rpc(rpcs, *a, *b)

    @pytest.mark.parametrize("slot", placement.DANGLING_PEERS)
    @pytest.mark.parametrize("function_name", list(RUNNERS))
    def test_missing_peer_does_not_stop_queued_task(self, db, rpcs, function_name, slot):
        """The tasks of LVS_1 are queued on a0. Then the secondary or tertiary
        id of its owner names a node that does not exist. a0 is online and
        leads LVS_1, so it still starts and completes the tasks."""
        cluster, a, b, owner_a, _ = _queued_on_owner(db, rpcs, function_name)
        tasks = _open(db, cluster, function_name, owner_a)
        assert [t.node_id for t in tasks] == [a[0].get_id()] * 2
        layout._update(db, owner_a, **{slot: "no-such-node"})

        finished = _drive_all(db, tasks)
        assert [(t.status, t.node_id) for t in finished] == [(DONE, a[0].get_id())] * 2
        assert _started(rpcs, a[0], function_name) == placement.LVS_1_DISTRIBS
        _no_migration_rpc(rpcs, *b)

    @pytest.mark.parametrize("status", list(StorageNode.DEPARTING_STATUSES))
    @pytest.mark.parametrize("function_name", [JobSchedule.FN_DEV_MIG, JobSchedule.FN_NEW_DEV_MIG])
    def test_departing_primary_skips_rebalance(self, db, rpcs, function_name, status):
        """a0 and b0 are the primaries of LVS_1 and LVS_2, and their removal
        starts after the tasks are queued. Every sub-task ends DONE with
        "skipped" and sends no RPC. No open task is left that would block the
        cluster's volume drain."""
        cluster, a, b, owner_a, owner_b = _queued_on_owner(db, rpcs, function_name)
        tasks = _open(db, cluster, function_name)
        assert len(tasks) == 4
        placement._status(db, owner_a, status)
        placement._status(db, owner_b, status)
        primary = {"LVS_1": owner_a.get_id(), "LVS_2": owner_b.get_id()}

        for fresh in _drive_all(db, tasks):
            lvs = fresh.function_params["lvs_name"]
            assert (fresh.status, fresh.function_result) == (
                DONE, f"skipped: primary {primary[lvs]} of {lvs} is departing")
        _no_migration_rpc(rpcs, *a, *b)
        tasks_runner_migration.update_master_tasks(cluster.get_id())
        assert migration_controller._can_add_lvol_migration(cluster.get_id())

    @pytest.mark.parametrize("status", list(StorageNode.REMOVAL_SHUT_DOWN_STATUSES))
    def test_shut_down_primary_failed_mig_to_next_member(self, db, rpcs, status):
        cluster, a, b, owner_a, _ = _layout(db)
        _data_plane(rpcs, (*a, *b))
        _queue(db, cluster, JobSchedule.FN_FAILED_DEV_MIG, a[2])
        task = _open(db, cluster, JobSchedule.FN_FAILED_DEV_MIG, owner_a)[0]
        assert task.node_id == a[0].get_id()
        placement._status(db, a[0], status)

        moved = drive(tasks_runner_failed_migration.SPEC, task)
        assert (moved.status, moved.node_id) == (SUSPENDED, a[1].get_id())
        assert drive(tasks_runner_failed_migration.SPEC, task).status == DONE
        assert _started(rpcs, a[1], JobSchedule.FN_FAILED_DEV_MIG) == ["distrib_11"]
        _no_migration_rpc(rpcs, a[0], a[2], *b)

    def test_failed_mig_waits_while_every_member_departs(self, db, rpcs):
        cluster, a, b, owner_a, _ = _layout(db)
        _data_plane(rpcs, (*a, *b))
        _queue(db, cluster, JobSchedule.FN_FAILED_DEV_MIG, b[1])
        task = _open(db, cluster, JobSchedule.FN_FAILED_DEV_MIG, owner_a)[0]
        for node in a:
            placement._status(db, node, StorageNode.STATUS_IN_REMOVAL)

        fresh = drive(tasks_runner_failed_migration.SPEC, task)
        assert (fresh.status, fresh.retry, fresh.node_id) == (SUSPENDED, 0, a[0].get_id())
        members = ", ".join(n.get_id() for n in a)
        assert f"LVS_1 ({members}) is departing; waiting" in fresh.function_result
        _no_migration_rpc(rpcs, *a, *b)


# ---------------------------------------------------------------------------
# the move is one atomic update
# ---------------------------------------------------------------------------

def _unstarted_on_a1(db):
    """An open, unstarted re-balance task of LVS_1 that names its owner,
    stored on a1."""
    cluster, a, b, owner_a, _ = _layout(db)
    params = tasks_controller._sync_mig_params(owner_a, "distrib_11")
    return a, _write_task(db, cluster, JobSchedule.FN_DEV_MIG, a[1].get_id(), params)


class TestMove:

    def test_move_wins_on_unchanged_row(self, db):
        a, task = _unstarted_on_a1(db)
        assert mig.move_unstarted_task(task, a[0].get_id()) is True
        assert db.get_task_by_id(task.uuid).node_id == a[0].get_id()

    @pytest.mark.parametrize("change", ["started", "canceled", "done", "moved"])
    def test_move_loses_to_change_since_its_read(self, db, change):
        """The move uses an old copy of the task. If the stored task was
        started, canceled, finished or moved since then, that change stays, and
        the task stays on the node of the stored task."""
        a, stale = _unstarted_on_a1(db)
        node_id = a[1].get_id()
        if change == "started":
            _set(db, stale, function_params=dict(stale.function_params, migration={"name": "distrib_11"}))
        elif change == "canceled":
            _set(db, stale, canceled=True)
        elif change == "done":
            _set(db, stale, status=DONE)
        else:
            node_id = a[2].get_id()
            _set(db, stale, node_id=node_id)
        before = db.get_task_by_id(stale.uuid)

        assert mig.move_unstarted_task(stale, a[0].get_id()) is False
        after = db.get_task_by_id(stale.uuid)
        assert after.node_id == node_id
        assert after.to_dict() == before.to_dict()


# ---------------------------------------------------------------------------
# siblings of a distrib
# ---------------------------------------------------------------------------

#: Each entry is (the type of the waiting task, the type of the other task,
#: the status of the other task). In each case the other task, a migration of
#: the same distrib, stops the waiting task from starting.
SIBLINGS = [
    (JobSchedule.FN_DEV_MIG, JobSchedule.FN_FAILED_DEV_MIG, RUNNING),
    (JobSchedule.FN_DEV_MIG, JobSchedule.FN_NEW_DEV_MIG, SUSPENDED),
    (JobSchedule.FN_FAILED_DEV_MIG, JobSchedule.FN_DEV_MIG, RUNNING),
    (JobSchedule.FN_NEW_DEV_MIG, JobSchedule.FN_DEV_MIG, RUNNING),
]


class TestSiblings:

    @pytest.mark.parametrize("waiting_fn, sibling_fn, status", SIBLINGS)
    def test_sibling_on_another_node_holds_back_owner_task(self, db, waiting_fn, sibling_fn, status):
        """A task that names its owner is held back by a running or suspended
        sibling of its distrib on any node."""
        cluster, a, b, owner_a, _ = _layout(db)
        params = tasks_controller._sync_mig_params(owner_a, "distrib_11")
        task = _write_task(db, cluster, waiting_fn, a[0].get_id(), params)
        sibling = _write_task(db, cluster, sibling_fn, b[0].get_id(),
                              dict(params, migration={"name": "distrib_11"}), status=status)
        spec = RUNNERS[waiting_fn].SPEC

        assert not _eligible(db, spec, task, cluster)
        if status == RUNNING:
            assert tasks_controller.get_active_node_mig_task(cluster.get_id(), None, "distrib_11") == sibling.uuid
            assert not tasks_controller.get_active_node_mig_task(cluster.get_id(), a[0].get_id(), "distrib_11")

        _set(db, sibling, canceled=True)
        assert _eligible(db, spec, task, cluster)
        _set(db, sibling, canceled=False, status=DONE)
        assert _eligible(db, spec, task, cluster)

    @pytest.mark.parametrize("waiting_fn, sibling_fn, status", SIBLINGS)
    def test_plain_cluster_only_sibling_on_node_holds_back(self, db, waiting_fn, sibling_fn, status):
        cluster, a, b = _plain(db)
        task = _write_task(db, cluster, waiting_fn, a[0].get_id(), {"distr_name": "distrib_11"})
        params = {"distr_name": "distrib_11", "migration": {"name": "distrib_11"}}
        spec = RUNNERS[waiting_fn].SPEC

        elsewhere = _write_task(db, cluster, sibling_fn, b[0].get_id(), params, status=status)
        assert _eligible(db, spec, task, cluster)

        _set(db, elsewhere, node_id=a[0].get_id())
        assert not _eligible(db, spec, task, cluster)


def test_plain_cluster_status_count_keeps_to_executor(db):
    """On a cluster whose nodes have no site, a new-device task for a device
    and distrib of a0 removes a0 from the node status count only when the
    task is on a0."""
    cluster, a, b = _plain(db)
    dev_id = placement._device(db, cluster, a[0])
    task = _write_task(db, cluster, JobSchedule.FN_NEW_DEV_MIG, b[0].get_id(),
                       {"distr_name": "distrib_11"}, device_id=dev_id)
    assert not storage_node_monitor.is_new_migrated_node(cluster.get_id(), layout._fresh(db, a[0]))
    _set(db, task, node_id=a[0].get_id())
    assert storage_node_monitor.is_new_migrated_node(cluster.get_id(), layout._fresh(db, a[0]))


# ---------------------------------------------------------------------------
# a node whose restart left it without lvstores
# ---------------------------------------------------------------------------

def test_migration_on_empty_node_waits_on_suspended_cluster(db, rpcs):
    """A SUSPENDED cluster whose nodes have no site. a0 came back ONLINE
    without lvstores, and its restart queues the re-balance of its own LVS_1
    on a0 (tasks_controller.add_device_mig_task_for_node). The leadership
    check finds no lvstore, so the tasks wait on every runner pass: no
    migration RPC is sent, no task ends, the retries have no limit, and a0
    stays ONLINE."""
    cluster, a, b, _, _ = layout._two_owner_layout(
        db, sited=False, status=Cluster.STATUS_SUSPENDED, cluster_vip="10.0.0.1")
    since = (datetime.now(UTC) - timedelta(minutes=10)).isoformat()
    for node in (*a, *b):
        layout._update(db, node, online_since=since)
    for node in a:
        layout._update(db, node, lvstore_status="")
        rpcs[node.get_id()].get_lvstore.return_value = None
    assert tasks_controller.add_device_mig_task_for_node(a[0].get_id())

    def _on_a0():
        return [t for t in db.get_job_tasks(cluster.get_id())
                if t.function_name == JobSchedule.FN_DEV_MIG and t.node_id == a[0].get_id()]

    own = _on_a0()
    assert sorted(t.function_params["distr_name"] for t in own) == placement.LVS_1_DISTRIBS
    for _ in range(3):
        for task in own:
            assert drive(tasks_runner_migration.SPEC, task).status == SUSPENDED

    for task in _on_a0():
        assert task.status == SUSPENDED
        assert task.max_retry == -1
    for method in ("distr_migration_expansion_start", "distr_migration_status"):
        getattr(rpcs[a[0].get_id()], method).assert_not_called()
    assert layout._fresh(db, a[0]).status == StorageNode.STATUS_ONLINE


# ---------------------------------------------------------------------------
# a start answered EBUSY: the distrib's migration slot is busy
# ---------------------------------------------------------------------------

def _busy():
    return RPCRemoteError("Migration is already in progress", code=errno.EBUSY)


#: Start answers that are a failed attempt also for a task that names its owner.
OTHER_START_FAILURES = {
    "eagain": lambda start: setattr(start, "side_effect", RPCRemoteError("try again", code=errno.EAGAIN)),
    "negative_ebusy": lambda start: setattr(start, "side_effect", RPCRemoteError("busy", code=-errno.EBUSY)),
    "connection": lambda start: setattr(start, "side_effect", RPCConnectionError("Could not reach remote")),
    "false": lambda start: setattr(start, "return_value", False),
}


class TestBusySlot:

    @pytest.mark.parametrize("function_name", list(RUNNERS))
    def test_busy_slot_is_wait(self, db, rpcs, function_name):
        cluster, a, b, owner_a, _ = _queued_on_owner(db, rpcs, function_name)
        task = _open(db, cluster, function_name, owner_a)[0]
        start = getattr(rpcs[a[0].get_id()], START_RPC[function_name])
        start.side_effect = _busy()

        for _ in range(2):
            fresh = drive(RUNNERS[function_name].SPEC, task)
            assert (fresh.status, fresh.retry) == (SUSPENDED, 0)
            assert fresh.function_result == f"migration slot of distrib_11 busy on {a[0].get_id()}, waiting"
            assert "migration" not in fresh.function_params
            assert "migration_started" not in fresh.function_params

        start.side_effect = None
        assert drive(RUNNERS[function_name].SPEC, task).status == DONE
        assert start.call_count == 3
        assert _started(rpcs, a[0], function_name) == ["distrib_11"] * 3

    def test_plain_cluster_busy_slot_is_failed_attempt(self, db, rpcs):
        cluster, a, b = _plain(db)
        _leads_lvs(rpcs, a[0], "LVS_1")
        _data_plane(rpcs, (*a, *b))
        _queue(db, cluster, JobSchedule.FN_DEV_MIG, a[1])
        task = [t for t in _open(db, cluster, JobSchedule.FN_DEV_MIG) if t.node_id == a[0].get_id()][0]
        rpcs[a[0].get_id()].distr_migration_expansion_start.side_effect = _busy()

        fresh = drive(tasks_runner_migration.SPEC, task)
        assert (fresh.status, fresh.retry) == (SUSPENDED, 1)
        assert fresh.function_result == "Failed to start device migration task, retry later"
        assert "migration" not in fresh.function_params

    @pytest.mark.parametrize("answer", list(OTHER_START_FAILURES))
    @pytest.mark.parametrize("function_name", [JobSchedule.FN_DEV_MIG, JobSchedule.FN_FAILED_DEV_MIG])
    def test_any_other_start_failure_is_failed_attempt(self, db, rpcs, function_name, answer):
        cluster, a, b, owner_a, _ = _queued_on_owner(db, rpcs, function_name)
        task = _open(db, cluster, function_name, owner_a)[0]
        OTHER_START_FAILURES[answer](getattr(rpcs[a[0].get_id()], START_RPC[function_name]))

        fresh = drive(RUNNERS[function_name].SPEC, task)
        assert (fresh.status, fresh.retry) == (SUSPENDED, 1)
        assert fresh.function_result == "Failed to start device migration task, retry later"
        assert "migration" not in fresh.function_params
