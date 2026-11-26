"""The deferred lvol registration (FN_LVOL_SYNC_OP, tasks_runner_sync_lvol_del)
against the real FoundationDB: a register task for an ONLINE member of the
volume's LVS that has no path yet creates the volume's subsystem and
namespace there on the runner's first pass, on a plain cluster and on a
stretched one. Storage nodes are the stateful nvmf target of
stretched_layout; the database and the task queue never are.
"""
import pytest

from simplyblock_core.controllers import lvol_controller, tasks_controller
from simplyblock_core.models.job_schedule import JobSchedule
from simplyblock_core.services import tasks_runner_sync_lvol_del
from tests.integration import stretched_layout as layout
from tests.integration.task_driver import drive

db = layout.db
spdk = layout.spdk


def _register_task(db, cluster, node, vol):
    task_id = tasks_controller.add_lvol_sync_op_task(
        cluster.get_id(), node.get_id(), vol.get_id(), "register",
        secondary_index=lvol_controller._lvol_secondary_index(vol, node))
    assert task_id
    return task_id


@pytest.mark.parametrize("sited", [True, False], ids=["stretched", "plain"])
def test_register_task_creates_the_missing_path(db, spdk, sited):
    cluster, a, b, owner = layout._layout(db, sited=sited)
    target = a[2]
    vol = layout._volume(db, cluster, owner, layout._pool(db, cluster), ns_id=1)
    layout._register_everywhere(db, vol, owner, [a[0], a[1]])
    vol = db.get_lvol_by_id(vol.get_id())
    assert target.get_id() in vol.nodes
    assert vol.nqn not in spdk[target.get_id()].subsystems
    task_id = _register_task(db, cluster, target, vol)

    task = drive(tasks_runner_sync_lvol_del.SPEC, db.get_task_by_id(task_id))

    assert task.status == JobSchedule.STATUS_DONE
    registered = spdk[target.get_id()].subsystems[vol.nqn]
    assert [ns["nsid"] for ns in registered["namespaces"]] == [vol.ns_id]
