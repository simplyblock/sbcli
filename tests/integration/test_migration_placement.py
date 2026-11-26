"""The node that gets a device-migration task: the restart re-balance, the
failed-device migration and the new-device migration. The database is real
FoundationDB, and no storage node is called.

On a cluster whose nodes carry a site, the task goes to the primary of the
LVS (tasks_controller.migration_role_node): the owner. A failed-device
migration of an owner that is being removed goes to its secondary, or to its
tertiary when the secondary is departing too. There is at most one open task
per distrib, on any node, and every task names its LVS and its owner. A
cluster whose nodes have no site queues the tasks on the owner with the
distrib name only.
"""
import pytest

from simplyblock_core.controllers import tasks_controller
from simplyblock_core.models.job_schedule import JobSchedule
from simplyblock_core.models.storage_node import StorageNode
from tests.integration import stretched_layout as layout

db = layout.db

LVS_1_DISTRIBS = ["distrib_11", "distrib_12"]
LVS_2_DISTRIBS = ["distrib_21", "distrib_22"]
SHUT_DOWN = list(StorageNode.REMOVAL_SHUT_DOWN_STATUSES)
ALL_FAMILIES = [JobSchedule.FN_DEV_MIG, JobSchedule.FN_FAILED_DEV_MIG, JobSchedule.FN_NEW_DEV_MIG]
#: A peer slot of LVS_1's owner whose node does not exist.
DANGLING_PEERS = ["secondary_node_id", "tertiary_node_id"]


def _layout(db):
    """Nodes on two sites: a0 owns LVS_1 over a0 a1 a2, b0 owns LVS_2 over
    b0 b1 b2."""
    return layout._two_owner_layout(db)


def _status(db, node, status):
    return layout._update(db, node, status=status)


def _device(db, cluster, node):
    """``node``'s data device, registered with the cluster."""
    fresh = layout._fresh(db, node)
    fresh.nvme_devices[0].cluster_id = cluster.get_id()
    fresh.write_to_db(db.kv_store)
    return fresh.nvme_devices[0].get_id()


def _tasks(db, cluster, function_name):
    return [t for t in db.get_job_tasks(cluster.get_id())
            if t.function_name == function_name and t.status != JobSchedule.STATUS_DONE and not t.canceled]


def _placed(db, cluster, function_name):
    """{distr_name: node_id} of the open ``function_name`` tasks."""
    tasks = _tasks(db, cluster, function_name)
    placed = {t.function_params["distr_name"]: t.node_id for t in tasks}
    assert len(placed) == len(tasks), "two open tasks for one distrib"
    return placed


def _role(db, owner, function_name):
    return tasks_controller.migration_role_node(layout._fresh(db, owner), function_name)


def _create(db, cluster, fn, node):
    """Queue ``fn`` through its creation path: the restart of ``node`` for
    the re-balance, ``node``'s device for the others."""
    dev_id = _device(db, cluster, node)
    return {
        JobSchedule.FN_DEV_MIG: lambda: tasks_controller.add_device_mig_task_for_node(node.get_id()),
        JobSchedule.FN_FAILED_DEV_MIG: lambda: tasks_controller.add_device_failed_mig_task(dev_id),
        JobSchedule.FN_NEW_DEV_MIG: lambda: tasks_controller.add_new_device_mig_task(dev_id),
    }[fn]()


class TestMigrationRoleNode:

    @pytest.mark.parametrize("fn", ALL_FAMILIES)
    def test_home_led_is_owner(self, db, fn):
        _, _, _, owner_a, _ = _layout(db)
        placement = _role(db, owner_a, fn)
        assert placement.node.get_id() == owner_a.get_id()
        assert placement.reason == ""

    @pytest.mark.parametrize("status", SHUT_DOWN)
    def test_shut_down_home_primary_dev_goes_to_secondary(self, db, status):
        _, a, _, owner_a, _ = _layout(db)
        _status(db, owner_a, status)
        assert _role(db, owner_a, JobSchedule.FN_FAILED_DEV_MIG).node.get_id() == a[1].get_id()

    @pytest.mark.parametrize("down, expected", [
        ([0], 1),
        ([0, 1], 2),
        ([0, 1, 2], None),
    ])
    def test_failed_device_walks_the_members(self, db, down, expected):
        _, a, _, owner_a, _ = _layout(db)
        for i in down:
            _status(db, a[i], StorageNode.STATUS_IN_REMOVAL)
        placement = _role(db, owner_a, JobSchedule.FN_FAILED_DEV_MIG)
        if expected is None:
            assert placement == (None, tasks_controller.PLACEMENT_DEPARTING)
        else:
            assert placement.node.get_id() == a[expected].get_id()

    def test_failed_device_skips_pending_removal_secondary(self, db):
        _, a, _, owner_a, _ = _layout(db)
        _status(db, a[0], StorageNode.STATUS_IN_REMOVAL)
        _status(db, a[1], StorageNode.STATUS_PENDING_REMOVAL)
        assert _role(db, owner_a, JobSchedule.FN_FAILED_DEV_MIG).node.get_id() == a[2].get_id()

    def test_failed_device_with_no_tertiary_slot(self, db):
        _, a, _, owner_a, _ = _layout(db)
        owner_a = layout._update(db, owner_a, tertiary_node_id="")
        assert _role(db, owner_a, JobSchedule.FN_FAILED_DEV_MIG).node.get_id() == a[0].get_id()
        _status(db, a[0], StorageNode.STATUS_REMOVED)
        _status(db, a[1], StorageNode.STATUS_REMOVED)
        assert _role(db, owner_a, JobSchedule.FN_FAILED_DEV_MIG) == (None, tasks_controller.PLACEMENT_DEPARTING)

    @pytest.mark.parametrize("status", list(StorageNode.DEPARTING_STATUSES))
    @pytest.mark.parametrize("fn", [JobSchedule.FN_DEV_MIG, JobSchedule.FN_NEW_DEV_MIG])
    def test_departing_primary_runs_no_rebalance(self, db, fn, status):
        _, _, _, owner_a, _ = _layout(db)
        _status(db, owner_a, status)
        assert _role(db, owner_a, fn) == (None, tasks_controller.PLACEMENT_DEPARTING)

    @pytest.mark.parametrize("slot", DANGLING_PEERS)
    @pytest.mark.parametrize("fn", ALL_FAMILIES)
    def test_missing_peer_does_not_hide_primary(self, db, fn, slot):
        _, a, _, owner_a, _ = _layout(db)
        layout._update(db, owner_a, **{slot: "no-such-node"})
        assert _role(db, owner_a, fn).node.get_id() == a[0].get_id()

    @pytest.mark.parametrize("slot", DANGLING_PEERS)
    def test_pending_removal_keeps_dev_with_missing_peer(self, db, slot):
        _, a, _, owner_a, _ = _layout(db)
        layout._update(db, owner_a, **{slot: "no-such-node"})
        _status(db, a[0], StorageNode.STATUS_PENDING_REMOVAL)
        assert _role(db, owner_a, JobSchedule.FN_FAILED_DEV_MIG).node.get_id() == a[0].get_id()

    def test_removal_exception_missing_secondary_is_error(self, db):
        _, a, _, owner_a, _ = _layout(db)
        layout._update(db, owner_a, secondary_node_id="no-such-node")
        _status(db, a[0], StorageNode.STATUS_IN_REMOVAL)
        with pytest.raises(KeyError, match="no-such-node"):
            _role(db, owner_a, JobSchedule.FN_FAILED_DEV_MIG)

    def test_removal_exception_tertiary_after_secondary(self, db):
        _, a, _, owner_a, _ = _layout(db)
        layout._update(db, owner_a, tertiary_node_id="no-such-node")
        _status(db, a[0], StorageNode.STATUS_IN_REMOVAL)
        assert _role(db, owner_a, JobSchedule.FN_FAILED_DEV_MIG).node.get_id() == a[1].get_id()
        _status(db, a[1], StorageNode.STATUS_IN_REMOVAL)
        with pytest.raises(KeyError, match="no-such-node"):
            _role(db, owner_a, JobSchedule.FN_FAILED_DEV_MIG)


class TestRestartRebalance:

    def test_home_led_queues_on_owner(self, db):
        cluster, _, b, owner_a, _ = _layout(db)
        tasks_controller.add_device_mig_task_for_node(owner_a.get_id())
        assert _placed(db, cluster, JobSchedule.FN_DEV_MIG) == {
            **{d: owner_a.get_id() for d in LVS_1_DISTRIBS}, **{d: b[0].get_id() for d in LVS_2_DISTRIBS}}


@pytest.mark.parametrize("fn", ALL_FAMILIES)
def test_tasks_of_a_site_node_name_their_lvs_and_owner(db, fn):
    """Every migration task of both owners is queued on its owner and names
    its LVS and its owner. The restart re-balance puts its sub-tasks under one
    parent task."""
    cluster, a, _, owner_a, owner_b = _layout(db)
    assert _create(db, cluster, fn, a[1])

    assert _placed(db, cluster, fn) == {
        **{d: owner_a.get_id() for d in LVS_1_DISTRIBS}, **{d: owner_b.get_id() for d in LVS_2_DISTRIBS}}
    by_distr = {t.function_params["distr_name"]: t for t in _tasks(db, cluster, fn)}
    assert by_distr["distrib_11"].function_params == {
        "distr_name": "distrib_11", "lvs_name": "LVS_1", "lvs_owner": owner_a.get_id()}
    assert by_distr["distrib_21"].function_params == {
        "distr_name": "distrib_21", "lvs_name": "LVS_2", "lvs_owner": owner_b.get_id()}

    if fn == JobSchedule.FN_DEV_MIG:
        masters = _tasks(db, cluster, JobSchedule.FN_BALANCING_AFTER_NODE_RESTART)
        assert len(masters) == 1
        assert sorted(masters[0].sub_tasks) == sorted(t.uuid for t in by_distr.values())


class TestFailedDevice:

    def test_removal_of_home_led_owner_queues_on_secondary(self, db):
        cluster, a, b, owner_a, _ = _layout(db)
        dev_id = _device(db, cluster, owner_a)
        _status(db, owner_a, StorageNode.STATUS_MIGRATING_DEVICES)
        tasks_controller.add_device_failed_mig_task(dev_id)
        assert _placed(db, cluster, JobSchedule.FN_FAILED_DEV_MIG) == {
            **{d: a[1].get_id() for d in LVS_1_DISTRIBS}, **{d: b[0].get_id() for d in LVS_2_DISTRIBS}}

    def test_pending_removal_is_not_remapped(self, db):
        cluster, _, b, owner_a, _ = _layout(db)
        dev_id = _device(db, cluster, owner_a)
        _status(db, owner_a, StorageNode.STATUS_PENDING_REMOVAL)
        tasks_controller.add_device_failed_mig_task(dev_id)
        assert _placed(db, cluster, JobSchedule.FN_FAILED_DEV_MIG) == {
            **{d: owner_a.get_id() for d in LVS_1_DISTRIBS}, **{d: b[0].get_id() for d in LVS_2_DISTRIBS}}

    def test_other_device_of_same_distrib_gets_own_task(self, db):
        cluster, a, _, _, _ = _layout(db)
        first, second = _device(db, cluster, a[1]), _device(db, cluster, a[2])
        tasks_controller.add_device_failed_mig_task(first)
        tasks_controller.add_device_failed_mig_task(second)
        tasks = _tasks(db, cluster, JobSchedule.FN_FAILED_DEV_MIG)
        assert sorted((t.device_id, t.function_params["distr_name"]) for t in tasks) == sorted(
            (dev, d) for dev in (first, second) for d in LVS_1_DISTRIBS + LVS_2_DISTRIBS)


class TestNewDevice:

    @pytest.mark.parametrize("status", [StorageNode.STATUS_PENDING_REMOVAL, StorageNode.STATUS_IN_REMOVAL])
    def test_departing_primary_gets_no_task(self, db, status):
        cluster, a, b, owner_a, _ = _layout(db)
        _status(db, owner_a, status)
        tasks_controller.add_new_device_mig_task(_device(db, cluster, a[1]))
        assert _placed(db, cluster, JobSchedule.FN_NEW_DEV_MIG) == {d: b[0].get_id() for d in LVS_2_DISTRIBS}


class TestDanglingPeer:
    """A secondary or tertiary id of LVS_1's owner names no node. The owner
    a0 is online, so it still gets the tasks of LVS_1, and no owner is
    skipped."""

    @pytest.mark.parametrize("slot", DANGLING_PEERS)
    @pytest.mark.parametrize("fn", [JobSchedule.FN_FAILED_DEV_MIG, JobSchedule.FN_NEW_DEV_MIG])
    def test_missing_peer_queues_on_primary(self, db, caplog, fn, slot):
        cluster, a, b, owner_a, _ = _layout(db)
        layout._update(db, owner_a, **{slot: "no-such-node"})
        assert _create(db, cluster, fn, a[1])
        assert _placed(db, cluster, fn) == {
            **{d: owner_a.get_id() for d in LVS_1_DISTRIBS}, **{d: b[0].get_id() for d in LVS_2_DISTRIBS}}
        assert not [r for r in caplog.records if "cannot be resolved" in r.getMessage()]

    @pytest.mark.parametrize("slot", DANGLING_PEERS)
    def test_missing_peer_rebalances_on_primary(self, db, caplog, slot):
        cluster, a, b, owner_a, _ = _layout(db)
        layout._update(db, owner_a, **{slot: "no-such-node"})
        assert tasks_controller.add_device_mig_task_for_node(a[1].get_id())
        assert _placed(db, cluster, JobSchedule.FN_DEV_MIG) == {
            **{d: owner_a.get_id() for d in LVS_1_DISTRIBS}, **{d: b[0].get_id() for d in LVS_2_DISTRIBS}}
        [master] = _tasks(db, cluster, JobSchedule.FN_BALANCING_AFTER_NODE_RESTART)
        assert sorted(master.sub_tasks) == sorted(t.uuid for t in _tasks(db, cluster, JobSchedule.FN_DEV_MIG))
        assert not [r for r in caplog.records if "cannot be resolved" in r.getMessage()]


def _plain_layout(db):
    """A cluster whose nodes have no site: n0 owns LVS_1 (secondary n1,
    tertiary n2)."""
    cluster = layout._seed_cluster(db)
    n = [layout._seed_node(db, cluster, f"n{i}", "") for i in range(3)]
    owner = layout._update(db, n[0], secondary_node_id=n[1].get_id(), tertiary_node_id=n[2].get_id(),
                           lvstore="LVS_1", lvstore_stack=layout._stack(1))
    return cluster, n, owner


class TestPlainCluster:

    @pytest.mark.parametrize("fn", ALL_FAMILIES)
    def test_queued_on_owner_with_distrib_only(self, db, fn):
        cluster, n, owner = _plain_layout(db)
        _create(db, cluster, fn, n[1])
        tasks = _tasks(db, cluster, fn)
        assert {t.node_id for t in tasks} == {owner.get_id()}
        assert sorted((t.function_params for t in tasks), key=lambda p: p["distr_name"]) == [
            {"distr_name": d} for d in LVS_1_DISTRIBS]

    def test_removal_queues_on_departing_nodes_secondary(self, db):
        cluster, n, owner = _plain_layout(db)
        dev_id = _device(db, cluster, owner)
        _status(db, owner, StorageNode.STATUS_MIGRATING_DEVICES)
        tasks_controller.add_device_failed_mig_task(dev_id)
        assert _placed(db, cluster, JobSchedule.FN_FAILED_DEV_MIG) == {d: n[1].get_id() for d in LVS_1_DISTRIBS}

    def test_device_migration_lookups_stay_per_node(self, db):
        cluster, n, owner = _plain_layout(db)
        tasks_controller.add_device_mig_task_for_node(owner.get_id())
        cid = cluster.get_id()
        assert tasks_controller.get_device_mig_task(cid, owner.get_id(), "", "distrib_11")
        assert not tasks_controller.get_device_mig_task(cid, n[1].get_id(), "", "distrib_11")
        assert tasks_controller.get_device_mig_task(cid, None, "", "distrib_11")
