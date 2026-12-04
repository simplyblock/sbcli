"""The JM raid of a node is rebuilt when the node's devices change.

A device that fails and is migrated out takes its journal partition with it
for good. The raid over the node's journal partitions cannot give a member up
in place, so a ``jm_raid_reshape`` task builds it anew, empty, over the
members the node's devices call for, has every journal it is a copy of
synchronised to it and waits until they are in sync.

These tests run the flow against the real FoundationDB: the device change
queues the task, the restart runner's spec drives it, and the node record is
read back from the database. Only what sits above the database is replaced:
the SPDK RPC client of each node, the leadership probe and the device-status
fan-out to the cluster's distribs.
"""
from contextlib import ExitStack, contextmanager
from unittest.mock import MagicMock, patch

import pytest

from simplyblock_core import jm_raid, storage_node_ops, utils
from simplyblock_core.controllers import (
    device_controller,
    lvol_controller,
    tasks_controller,
)
from simplyblock_core.db_controller import DBController
from simplyblock_core.models.cluster import Cluster
from simplyblock_core.models.job_schedule import JobSchedule
from simplyblock_core.models.lock import DbLock
from simplyblock_core.models.nvme_device import JMDevice, NVMeDevice
from simplyblock_core.models.storage_node import StorageNode
from simplyblock_core.rpc_client import RPCException, RPCRemoteError
from simplyblock_core.services import tasks_runner_restart
from tests.integration.task_driver import drive

CLUSTER = "7d2c1a4e-0000-4000-8000-000000000001"
NODES = [f"7d2c1a4e-0000-4000-8000-00000000010{i}" for i in (1, 2, 3)]
# Every node leads its own LVS, whose journal group is its index + 1.
ALL_SYNCED = sorted((node_id, index + 1) for index, node_id in enumerate(NODES))
ONLINE = NVMeDevice.STATUS_ONLINE
MIGRATED = NVMeDevice.STATUS_FAILED_AND_MIGRATED


def _device_id(node_index, device_index):
    return f"7d2c1a4e-0000-4000-8000-00000000{node_index}0{device_index:02d}"


def _members(count):
    return [f"nvme_{i}n1p1" for i in range(count)]


class Rpc:
    """The SPDK side of one node: what the control plane asked of it, and the
    answers a healthy node gives. bdev_jm_get_status, the JM's debugging
    status, is not part of the flow: asking for it fails the test."""

    def __init__(self, env, node_id):
        self.env, self.node_id = env, node_id
        self.mock = MagicMock()
        self.mock.bdev_get.side_effect = self._bdev_get
        self.mock.bdev_list.side_effect = lambda: list(env.bdevs)
        self.mock.bdev_raid_create.side_effect = self._raid_create
        self.mock.bdev_raid_get_bdevs.side_effect = lambda category="online": [
            {"name": name} for name in env.raids[node_id]]
        self.mock.bdev_raid_delete.side_effect = lambda name: env.raids[node_id].remove(name)
        self.mock.bdev_jm_create.return_value = True
        self.mock.bdev_jm_delete.side_effect = self._jm_taken_down
        self.mock.subsystem_get.return_value = None
        self.mock.jc_get_jm_status.side_effect = self._jc_status
        self.mock.bdev_jm_get_status.side_effect = AssertionError("bdev_jm_get_status is a debugging call")
        self.mock.jc_explicit_synchronization.side_effect = self._explicit_sync

    def _bdev_get(self, name):
        key = (self.node_id, name)
        if name.startswith("remote_jm_") and key in self.env.connected:
            # This node's connection to another node's JM. Once that JM is
            # taken down (_jm_taken_down) the old connection stays for a
            # number of polls, and then there is none until the node connects.
            if self.env.connected[key]:
                return {"name": name}
            if self.env.held_polls.get(key, 0) > 0:
                self.env.held_polls[key] -= 1
                return {"name": name}
            return None
        if name in self.env.absent:
            return None
        if name in self.env.failing_reads:
            # Answers that many times, then fails.
            if self.env.failing_reads[name] == 0:
                raise RPCException(f"bdev_get {name} failed")
            self.env.failing_reads[name] -= 1
        return {"name": name, "block_size": 4096, "num_blocks": 1000, "aliases": [f"uuid-of-{name}"]}

    def _jm_taken_down(self, *args, **kwargs):
        for key in self.env.connected:
            if key[1] == f"remote_jm_{self.node_id}n1":
                self.env.connected[key] = False
        return True

    def _raid_create(self, name, members, level, *args, **kwargs):
        if name in self.env.failing_raids:
            return False
        if self.env.held_at_build is None:
            self.env.held_at_build = dict(self.env.held_polls)
        self.env.raids[self.node_id].append(name)
        self.env.created.append((self.node_id, name, list(members), level))
        return True

    def _jc_status(self, jm_vuid):
        if jm_vuid in self.env.unreachable:
            raise RPCException("leader does not answer")
        return {"jm_local": jm_vuid not in self.env.replicating, "remote_jm_n1": True}

    def _explicit_sync(self, jm_vuid):
        if jm_vuid in self.env.failing_syncs:
            raise RPCException("synchronisation call failed")
        self.env.synced.append((self.node_id, jm_vuid))
        return {"res": 1}


class Env:
    def __init__(self, db):
        self.db = db
        self.absent: set = set()
        self.failing_raids: set = set()
        self.replicating: set = set()
        self.unreachable: set = set()
        self.created: list = []
        self.bdevs: list = []
        self.held_polls: dict = {}
        self.connected: dict = {}
        self.cannot_connect: set = set()
        self.held_at_build = None
        self.synced: list = []
        self.raids = {node_id: [] for node_id in NODES}
        self.leaders: dict = {}
        # Why the JM must not be emptied, and whether waiting changes that
        # (device_controller.jm_raid_reshape_unsafe). The nodes here are
        # seeded without HA JM, which the cases about the other nodes'
        # connections turn on one at a time (_ha_jm); that every journal has
        # another online copy is taken as given unless a case says otherwise.
        self.unsafe: tuple = ("", False)
        self.failing_syncs: set = set()
        self.failing_reads: dict = {}
        self.rpcs = {node_id: Rpc(self, node_id) for node_id in NODES}

    def node(self, index=0) -> StorageNode:
        return self.db.get_storage_node_by_id(NODES[index])

    def task(self, task_id) -> JobSchedule:
        return self.db.get_task_by_id(task_id)

    def reshape_tasks(self, node_index=None):
        return [t for t in self.db.get_job_tasks(CLUSTER)
                if t.function_name == JobSchedule.FN_JM_RAID_RESHAPE
                and (node_index is None or t.node_id == NODES[node_index])]

    def set_device(self, node_index, device_index, status):
        def _mut(node):
            node.nvme_devices[device_index].status = status
        self.db.atomic_update(self.node(node_index), _mut)

    def set_node(self, node_index, **fields):
        def _mut(node):
            for name, value in fields.items():
                setattr(node, name, value)
        self.db.atomic_update(self.node(node_index), _mut)

    def set_cluster(self, **fields):
        def _mut(cluster):
            for name, value in fields.items():
                setattr(cluster, name, value)
        self.db.atomic_update(self.db.get_cluster_by_id(CLUSTER), _mut)

    def queue(self, node_index=0) -> str:
        task_id = tasks_controller.add_jm_raid_reshape_task(CLUSTER, NODES[node_index])
        assert task_id
        return task_id

    def drive(self, task_id) -> JobSchedule:
        return drive(tasks_runner_restart.SPEC, self.task(task_id))

    def run_to_done(self, task_id, cycles=12) -> JobSchedule:
        """Drive the task until it is done; fails when it is not after ``cycles``."""
        for _ in range(cycles):
            task = self.drive(task_id)
            if task.status == JobSchedule.STATUS_DONE:
                return task
        raise AssertionError(f"task not done after {cycles} cycles: {task.status} "
                             f"{task.function_params} {task.function_result}")


def _seed_node(db, index, devices=4, legacy=False):
    """A node whose drives are each cut into a journal partition (p1) and a
    data partition (p2), with the JM raid over all the journal partitions. Its
    JM is also a copy of the next node's journal, as in a three-node cluster
    where every node keeps two remote journal copies."""
    node = StorageNode()
    node.uuid = NODES[index]
    node.cluster_id = CLUSTER
    node.status = StorageNode.STATUS_ONLINE
    node.hostname = f"worker-{index + 1}"
    node.lvstore = f"LVS_{index + 1}"
    node.jm_vuid = index + 1
    node.enable_ha_jm = False
    node.num_partitions_per_dev = 1
    node.jm_percent = 3
    node.secondary_node_id = NODES[(index + 1) % len(NODES)]
    node.jm_ids = [n for n in NODES if n != NODES[index]]
    node.nvme_devices = []
    for i in range(devices):
        dev = NVMeDevice()
        dev.uuid = _device_id(index + 1, i)
        dev.cluster_id = CLUSTER
        dev.node_id = node.uuid
        dev.nvme_controller = f"nvme_{i}"
        dev.nvme_bdev = f"nvme_{i}n1p2"
        dev.is_partition = True
        dev.status = ONLINE
        dev.cluster_device_order = index * 16 + i
        node.nvme_devices.append(dev)
    members = _members(devices)
    legs = [] if legacy or devices < 2 else jm_raid.split_groups(members)
    jm = JMDevice()
    jm.uuid = node.uuid
    jm.node_id = node.uuid
    jm.status = JMDevice.STATUS_ONLINE
    jm.jm_nvme_bdev_list = members
    jm.jm_bdev = f"jm_{node.uuid}"
    jm.alceml_bdev = f"alceml_jm_{node.uuid}"
    jm.raid_bdev = f"raid_jm_{node.uuid}" if devices > 1 else members[0]
    jm.jm_leg_members = legs
    jm.jm_leg_bdevs = [leg[0] if len(leg) == 1 else f"raid_jm_{node.uuid}_l{i}"
                       for i, leg in enumerate(legs)]
    node.jm_device = jm
    node.write_to_db(db.kv_store)
    return node


@pytest.fixture()
def env():
    db = DBController()
    if db.kv_store is None:
        pytest.skip("FoundationDB is not available")
    cluster = Cluster()
    cluster.uuid = CLUSTER
    cluster.status = Cluster.STATUS_ACTIVE
    cluster.write_to_db(db.kv_store)
    for index in range(len(NODES)):
        _seed_node(db, index)
    environment = Env(db)
    for index, node_id in enumerate(NODES):
        environment.raids[node_id] = [f"raid_jm_{node_id}_l0", f"raid_jm_{node_id}_l1",
                                      f"raid_jm_{node_id}"]
        environment.leaders[f"LVS_{index + 1}"] = node_id
    with patch.object(StorageNode, "rpc_client", autospec=True,
                      side_effect=lambda self, **kw: environment.rpcs[self.get_id()].mock), \
            patch.object(lvol_controller, "is_node_leader",
                         side_effect=lambda node, lvs: environment.leaders.get(lvs) == node.get_id()), \
            patch("simplyblock_core.distr_controller.send_dev_status_event"), \
            patch.object(device_controller, "jm_raid_reshape_unsafe",
                         side_effect=lambda node: environment.unsafe), \
            patch.object(tasks_runner_restart.storage_events, "jm_raid_not_rebuilt") as not_rebuilt, \
            patch.object(tasks_runner_restart.storage_events, "jm_raid_rebuild_failing") as failing, \
            patch.object(tasks_runner_restart.storage_events, "jm_raid_rebuild_kept") as kept, \
            patch.object(tasks_runner_restart.time, "sleep"):
        environment.not_rebuilt_event, environment.failing_event = not_rebuilt, failing
        environment.kept_event = kept
        yield environment


def _raids_built(env, node_index=0):
    return [(name, members, level) for node_id, name, members, level in env.created
            if node_id == NODES[node_index]]


# -- the device change queues the task ---------------------------------------

def test_a_device_migrated_out_queues_the_rebuild_of_its_node(env):
    env.set_device(0, 1, NVMeDevice.STATUS_FAILED)

    assert device_controller.device_set_failed_and_migrated(_device_id(1, 1))

    assert env.node().nvme_devices[1].status == MIGRATED
    tasks = env.reshape_tasks()
    assert [t.node_id for t in tasks] == [NODES[0]]
    assert tasks[0].status == JobSchedule.STATUS_NEW


def test_a_second_device_of_the_node_does_not_queue_a_second_task(env):
    env.set_device(0, 1, NVMeDevice.STATUS_FAILED)
    env.set_device(0, 2, NVMeDevice.STATUS_FAILED)

    device_controller.device_set_failed_and_migrated(_device_id(1, 1))
    device_controller.device_set_failed_and_migrated(_device_id(1, 2))

    assert len(env.reshape_tasks()) == 1


def test_each_node_gets_its_own_task(env):
    env.set_device(0, 1, NVMeDevice.STATUS_FAILED)
    env.set_device(1, 0, NVMeDevice.STATUS_FAILED)

    device_controller.device_set_failed_and_migrated(_device_id(1, 1))
    device_controller.device_set_failed_and_migrated(_device_id(2, 0))

    assert sorted(t.node_id for t in env.reshape_tasks()) == sorted(NODES[:2])


def test_nothing_is_queued_for_a_journal_on_a_dedicated_device(env):
    def _mut(node):
        node.jm_device.jm_nvme_bdev_list = []
    env.db.atomic_update(env.node(), _mut)
    env.set_device(0, 1, NVMeDevice.STATUS_FAILED)

    device_controller.device_set_failed_and_migrated(_device_id(1, 1))

    assert env.reshape_tasks() == []


def test_a_finished_task_does_not_stand_in_for_the_next_change(env):
    env.set_device(0, 1, MIGRATED)
    first = env.queue()
    env.run_to_done(first)

    env.set_device(0, 2, NVMeDevice.STATUS_FAILED)
    device_controller.device_set_failed_and_migrated(_device_id(1, 2))

    assert len([t for t in env.reshape_tasks() if t.status != JobSchedule.STATUS_DONE]) == 1


# -- the rebuild -------------------------------------------------------------

def test_the_raid_is_rebuilt_over_the_remaining_devices_and_the_task_ends_in_sync(env):
    env.set_device(0, 1, MIGRATED)
    task_id = env.queue()

    task = env.drive(task_id)

    node = env.node()
    remaining = ["nvme_0n1p1", "nvme_2n1p1", "nvme_3n1p1"]
    assert node.jm_device.jm_nvme_bdev_list == remaining
    assert node.jm_device.jm_leg_members == [remaining[:2], remaining[2:]]
    assert node.jm_device.status == JMDevice.STATUS_ONLINE
    assert node.jm_device.stale_jm_legs == []
    # The old raid1 and both of its legs are gone before the new ones are made.
    assert _raids_built(env) == [
        (f"raid_jm_{NODES[0]}_l0", remaining[:2], "0"),
        (f"raid_jm_{NODES[0]}", [f"raid_jm_{NODES[0]}_l0", "nvme_3n1p1"], "1"),
    ]
    assert sorted(env.raids[NODES[0]]) == sorted([f"raid_jm_{NODES[0]}_l0", f"raid_jm_{NODES[0]}"])
    # Formatted, not read back.
    assert env.rpcs[NODES[0]].mock.bdev_alceml_create.call_args.kwargs["pba_init_mode"] == 3
    assert task.status == JobSchedule.STATUS_RUNNING
    assert task.function_params["phase"] == "resync"
    assert task.function_params["members"] == remaining
    # Every journal the new JM is a copy of was synchronised on its leader,
    # although every status said it was there already.
    assert sorted(env.synced) == ALL_SYNCED
    assert task.function_params["synced"] == ["LVS_1", "LVS_2", "LVS_3"]

    for _ in range(tasks_runner_restart.JM_RESHAPE_READY_POLLS - 1):
        assert env.drive(task_id).status == JobSchedule.STATUS_RUNNING
    task = env.drive(task_id)
    assert task.status == JobSchedule.STATUS_DONE
    assert "journals in sync" in task.function_result
    assert sorted(env.synced) == ALL_SYNCED            # each once
    assert len(_raids_built(env)) == 2                 # built once


def test_nothing_to_do_ends_the_task_without_touching_the_node(env):
    task = env.drive(env.queue())

    assert task.status == JobSchedule.STATUS_DONE
    assert "already matches" in task.function_result
    assert env.created == []
    assert env.node().jm_device.jm_nvme_bdev_list == _members(4)


def test_shrinking_to_two_devices_is_a_plain_mirror_and_to_one_no_raid(env):
    env.set_device(0, 0, MIGRATED)
    env.set_device(0, 1, MIGRATED)
    task_id = env.queue()
    env.run_to_done(task_id)
    node = env.node()
    assert node.jm_device.jm_nvme_bdev_list == ["nvme_2n1p1", "nvme_3n1p1"]
    assert node.jm_device.jm_leg_bdevs == ["nvme_2n1p1", "nvme_3n1p1"]
    assert _raids_built(env) == [(f"raid_jm_{NODES[0]}", ["nvme_2n1p1", "nvme_3n1p1"], "1")]

    env.created.clear()
    env.set_device(0, 2, MIGRATED)
    task_id = env.queue()
    task = env.run_to_done(task_id)
    node = env.node()
    assert task.status == JobSchedule.STATUS_DONE
    assert node.jm_device.jm_nvme_bdev_list == ["nvme_3n1p1"]
    assert node.jm_device.raid_bdev == "nvme_3n1p1"
    assert node.jm_device.jm_leg_bdevs == []
    assert env.created == []
    assert env.raids[NODES[0]] == []                   # no raid left behind


def test_a_single_device_jm_grows_into_a_mirror_not_into_the_legacy_layout(env):
    """A device that brings a journal partition joins the raid. Its record of
    one member looks like a legacy mirror (a raid_bdev and no legs)."""
    def _mut(node):
        jm = node.jm_device
        jm.jm_nvme_bdev_list = ["nvme_0n1p1"]
        jm.raid_bdev = "nvme_0n1p1"
        jm.jm_leg_bdevs = []
        jm.jm_leg_members = []
    env.db.atomic_update(env.node(), _mut)
    env.raids[NODES[0]] = []
    for index in (2, 3):
        env.set_device(0, index, NVMeDevice.STATUS_NEW)

    env.drive(env.queue())

    node = env.node()
    assert node.jm_device.jm_nvme_bdev_list == ["nvme_0n1p1", "nvme_1n1p1"]
    assert node.jm_device.jm_leg_bdevs == ["nvme_0n1p1", "nvme_1n1p1"]
    assert _raids_built(env) == [(f"raid_jm_{NODES[0]}", ["nvme_0n1p1", "nvme_1n1p1"], "1")]


def test_a_legacy_mirror_is_rebuilt_as_a_legacy_mirror(env):
    """A cluster pinned to the mirror over all members keeps that layout."""
    env.set_cluster(jm_raid_layout=jm_raid.LAYOUT_LEGACY)

    def _mut(node):
        node.jm_device.jm_leg_bdevs = []
        node.jm_device.jm_leg_members = []
    env.db.atomic_update(env.node(), _mut)
    env.raids[NODES[0]] = [f"raid_jm_{NODES[0]}"]
    env.set_device(0, 1, MIGRATED)

    env.drive(env.queue())

    node = env.node()
    remaining = ["nvme_0n1p1", "nvme_2n1p1", "nvme_3n1p1"]
    assert _raids_built(env) == [(f"raid_jm_{NODES[0]}", remaining, "1")]
    assert node.jm_device.jm_nvme_bdev_list == remaining
    assert node.jm_device.jm_leg_bdevs == []


# -- the resync --------------------------------------------------------------

def test_every_journal_is_synchronised_although_its_leader_reports_the_jm_ready(env):
    """Lab, 2026-11-24: the JM was away for five seconds during the rebuild,
    under the 15 the journal coordinator needs to replicate by itself. The
    leader reported the empty JM ready, nothing was replicated to it in 24
    minutes of client IO, and a restart of the node found the journal not on
    its disks."""
    env.set_device(0, 1, MIGRATED)

    task = env.run_to_done(env.queue())

    assert sorted(env.synced) == ALL_SYNCED
    assert task.function_params["sync_calls"] == 1


def test_the_sync_goes_to_the_node_that_leads_the_lvs(env):
    env.set_device(0, 1, MIGRATED)
    env.leaders["LVS_1"] = NODES[1]                     # failed over to its secondary

    env.drive(env.queue())

    assert (NODES[1], 1) in env.synced
    assert (NODES[0], 1) not in env.synced


def test_no_sync_without_a_confirmed_leader(env):
    """On a follower an explicit synchronisation takes the leadership away."""
    env.set_device(0, 1, MIGRATED)
    task_id = env.queue()
    original = device_controller.reshape_jm_raid

    def _reshape_then_lose_the_leader(node_id, **kwargs):
        members = original(node_id, **kwargs)
        del env.leaders["LVS_1"]
        return members

    with patch.object(device_controller, "reshape_jm_raid", side_effect=_reshape_then_lose_the_leader):
        env.drive(task_id)
    task = env.drive(task_id)

    assert sorted(env.synced) == [(NODES[1], 2), (NODES[2], 3)]
    assert task.status == JobSchedule.STATUS_RUNNING
    assert "no leader found" in task.function_result

    env.leaders["LVS_1"] = NODES[0]
    env.run_to_done(task_id)
    assert sorted(env.synced) == ALL_SYNCED


def test_a_journal_being_replicated_is_synchronised_once_that_is_over(env):
    """A JM reached over the network is brought up to date by the journal
    coordinator when it reconnects; a second writer is not started on top."""
    env.set_device(0, 1, MIGRATED)
    task_id = env.queue()
    original = device_controller.reshape_jm_raid

    def _reshape_then_replicate(node_id, **kwargs):
        members = original(node_id, **kwargs)
        env.replicating.add(2)                          # starts as the new JM connects
        return members

    with patch.object(device_controller, "reshape_jm_raid", side_effect=_reshape_then_replicate):
        env.drive(task_id)

    assert sorted(env.synced) == [(NODES[0], 1), (NODES[2], 3)]
    task = env.drive(task_id)
    assert sorted(env.synced) == [(NODES[0], 1), (NODES[2], 3)]
    assert task.status == JobSchedule.STATUS_RUNNING
    assert "LVS_2" in task.function_result

    env.replicating.clear()
    env.run_to_done(task_id)
    assert sorted(env.synced) == ALL_SYNCED


# -- when the rebuild must not start -----------------------------------------

def _assert_untouched(env, task, reason):
    assert task.status == JobSchedule.STATUS_SUSPENDED
    assert task.retry == 0
    assert reason in task.function_result
    assert "phase" not in task.function_params
    assert env.created == []
    assert env.node().jm_device.jm_nvme_bdev_list == _members(4)
    assert env.node().jm_device.status == JMDevice.STATUS_ONLINE


def test_it_waits_for_an_active_cluster(env):
    env.set_device(0, 1, MIGRATED)
    env.set_cluster(status=Cluster.STATUS_DEGRADED)
    _assert_untouched(env, env.drive(env.queue()), "cluster is degraded")


def test_it_waits_while_another_node_is_not_online(env):
    env.set_device(0, 1, MIGRATED)
    env.set_node(2, status=StorageNode.STATUS_OFFLINE)
    _assert_untouched(env, env.drive(env.queue()), f"node {NODES[2]} is offline")


def test_a_removed_node_does_not_hold_it_up(env):
    env.set_device(0, 1, MIGRATED)
    env.set_node(2, status=StorageNode.STATUS_REMOVED)

    task = env.drive(env.queue())

    assert task.function_params["phase"] == "resync"


def test_it_waits_for_data_movement_to_end(env):
    env.set_device(0, 1, MIGRATED)
    migration = JobSchedule()
    migration.uuid = "7d2c1a4e-0000-4000-8000-000000000a01"
    migration.cluster_id = CLUSTER
    migration.node_id = NODES[1]
    migration.function_name = JobSchedule.FN_NEW_DEV_MIG
    migration.status = JobSchedule.STATUS_RUNNING
    migration.write_to_db(env.db.kv_store)

    _assert_untouched(env, env.drive(env.queue()), "new_device_migration")


def test_it_waits_while_a_journal_is_being_replicated(env):
    env.set_device(0, 1, MIGRATED)
    env.replicating.add(2)                              # a journal this JM is a remote copy of
    _assert_untouched(env, env.drive(env.queue()), "journal not in sync")


def test_it_waits_while_a_leader_cannot_be_asked(env):
    env.set_device(0, 1, MIGRATED)
    env.unreachable.add(1)
    _assert_untouched(env, env.drive(env.queue()), "leader does not answer")


def test_it_waits_while_a_member_it_needs_is_absent(env):
    """A device that is only missing keeps its member; the raid is not built
    over a list with a hole in it."""
    env.set_device(0, 1, MIGRATED)
    env.set_device(0, 3, NVMeDevice.STATUS_REMOVED)
    env.absent.add("nvme_3n1p1")
    task_id = env.queue()

    task = env.drive(task_id)

    assert task.status == JobSchedule.STATUS_SUSPENDED
    assert task.retry == 0
    assert "phase" not in task.function_params
    assert "nvme_3n1p1" in task.function_result
    assert env.created == []
    node = env.node()
    assert node.jm_device.jm_nvme_bdev_list == _members(4)
    assert node.jm_device.status == JMDevice.STATUS_ONLINE     # the old stack was not taken down
    assert sorted(env.raids[NODES[0]]) == sorted(
        [f"raid_jm_{NODES[0]}_l0", f"raid_jm_{NODES[0]}_l1", f"raid_jm_{NODES[0]}"])

    env.absent.clear()
    env.set_device(0, 3, ONLINE)
    task = env.drive(task_id)
    assert task.function_params["phase"] == "resync"
    assert env.node().jm_device.jm_nvme_bdev_list == ["nvme_0n1p1", "nvme_2n1p1", "nvme_3n1p1"]


def test_one_node_at_a_time(env):
    env.set_device(0, 1, MIGRATED)
    env.set_device(1, 1, MIGRATED)
    first, second = env.queue(0), env.queue(1)

    assert env.drive(first).function_params["phase"] == "resync"
    waiting = env.drive(second)

    assert waiting.status == JobSchedule.STATUS_SUSPENDED
    assert f"node {NODES[0]} is being rebuilt" in waiting.function_result
    assert env.node(1).jm_device.jm_nvme_bdev_list == _members(4)
    assert _raids_built(env, 1) == []

    env.run_to_done(first)

    assert env.drive(second).function_params["phase"] == "resync"
    assert env.node(1).jm_device.jm_nvme_bdev_list == ["nvme_0n1p1", "nvme_2n1p1", "nvme_3n1p1"]


def test_a_queued_task_that_has_not_started_does_not_hold_up_another(env):
    env.set_device(0, 1, MIGRATED)
    env.set_device(1, 1, MIGRATED)
    env.queue(0)
    second = env.queue(1)

    assert env.drive(second).function_params["phase"] == "resync"


# -- failures ----------------------------------------------------------------

def test_a_failed_build_is_retried_until_the_node_has_a_jm_again(env):
    env.set_device(0, 1, MIGRATED)
    env.failing_raids.add(f"raid_jm_{NODES[0]}")
    task_id = env.queue()

    task = env.drive(task_id)

    # Not a retry that counts toward a ceiling: the node has no JM, and the
    # build is repeated for as long as that is so.
    assert task.status == JobSchedule.STATUS_RUNNING
    assert task.retry == 0
    assert task.function_params["phase"] == "rebuild"
    assert "no JM until it succeeds" in task.function_result
    env.failing_event.assert_called_once()
    task = env.drive(task_id)
    assert (task.status, task.retry) == (JobSchedule.STATUS_RUNNING, 0)
    env.failing_event.assert_called_once()
    node = env.node()
    # The record still names the old members: the raid still does not match.
    assert node.jm_device.jm_nvme_bdev_list == _members(4)
    assert node.jm_device.status == JMDevice.STATUS_UNAVAILABLE

    # The stack is down: the retry builds whatever the cluster looks like now.
    env.failing_raids.clear()
    env.set_cluster(status=Cluster.STATUS_DEGRADED)
    task = env.drive(task_id)

    node = env.node()
    assert task.function_params["phase"] == "resync"
    assert node.jm_device.jm_nvme_bdev_list == ["nvme_0n1p1", "nvme_2n1p1", "nvme_3n1p1"]
    assert node.jm_device.status == JMDevice.STATUS_ONLINE
    # The legs the failed attempts left behind were deleted, not reused.
    assert [name for name, _, _ in _raids_built(env)].count(f"raid_jm_{NODES[0]}_l0") == 3


# -- the JM is emptied only when every journal on it has another copy ---------

def test_a_node_without_another_journal_copy_is_not_rebuilt(env):
    """Review, 2026-11-30: a single-node cluster, or one without HA JM, has
    its journal on this JM alone. The rebuild formatted it."""
    env.set_device(0, 1, MIGRATED)
    env.unsafe = ("HA JM is not enabled on this node (single journal copy)", True)

    task = env.drive(env.queue())

    assert task.status == JobSchedule.STATUS_DONE
    assert "not rebuilt" in task.function_result
    assert "phase" not in task.function_params
    assert env.created == []
    assert env.node().jm_device.jm_nvme_bdev_list == _members(4)
    assert env.node().jm_device.status == JMDevice.STATUS_ONLINE
    env.not_rebuilt_event.assert_called_once()


def test_it_waits_while_no_other_copy_of_a_journal_is_online(env):
    env.set_device(0, 1, MIGRATED)
    env.unsafe = ("no remote JM of this node's journal is online", False)
    task_id = env.queue()

    _assert_untouched(env, env.drive(task_id), "no remote JM")

    env.unsafe = ("", False)
    env.run_to_done(task_id)
    assert len(_raids_built(env)) == 2


@pytest.mark.parametrize("error", [
    device_controller.JMReshapeNotReady("a member went away"),
    # Review, 2026-12-01: these two kept the task in the rebuild stage with
    # the old JM still up, and reported that the node had no JM.
    RPCException("a member went away"),
    device_controller.JMReshapeError("a member went away"),
], ids=lambda e: type(e).__name__)
def test_a_rebuild_that_fails_before_it_took_anything_down_starts_from_the_checks_again(env, error):
    """A precondition that fails between the checks and the rebuild, or a call
    that fails before the JM is taken down, left the task in the rebuild
    stage, where the checks are not made again."""
    env.set_device(0, 1, MIGRATED)
    task_id = env.queue()
    original = device_controller.reshape_jm_raid

    def _refused(node_id, **kwargs):
        raise error

    with patch.object(device_controller, "reshape_jm_raid", side_effect=_refused):
        task = env.drive(task_id)

    _assert_untouched(env, task, "a member went away")
    env.failing_event.assert_not_called()

    # The next attempt runs the checks, and they hold the rebuild up.
    env.set_cluster(status=Cluster.STATUS_DEGRADED)
    _assert_untouched(env, env.drive(task_id), "cluster is")
    env.set_cluster(status=Cluster.STATUS_ACTIVE)
    with patch.object(device_controller, "reshape_jm_raid", side_effect=original):
        env.run_to_done(task_id)
    assert len(_raids_built(env)) == 2


def test_a_jm_that_was_already_built_is_not_built_again(env):
    """A runner that died after the build and before it recorded the stage
    ran the rebuild again, on a JM that was being resynchronised."""
    env.set_device(0, 1, MIGRATED)
    members = device_controller.reshape_jm_raid(NODES[0])
    built = len(env.created)

    assert device_controller.reshape_jm_raid(NODES[0]) == members
    assert len(env.created) == built
    assert env.node().jm_device.status == JMDevice.STATUS_ONLINE


def test_the_task_does_not_end_before_every_journal_was_synchronised(env):
    """The leader reports an empty JM ready. A synchronisation call that
    failed left the journal out, and three polls later the task was done."""
    env.set_device(0, 1, MIGRATED)
    env.failing_syncs.add(2)
    task_id = env.queue()

    for _ in range(6):
        task = env.drive(task_id)

    assert task.status == JobSchedule.STATUS_RUNNING
    assert "LVS_2" in task.function_result
    assert sorted(env.synced) == [(NODES[0], 1), (NODES[2], 3)]

    env.failing_syncs.clear()
    env.run_to_done(task_id)
    assert sorted(env.synced) == ALL_SYNCED


def test_a_task_found_in_the_rebuild_stage_with_the_old_jm_up_makes_every_check_again(env):
    """Review, 2026-12-01: the stage says the old JM may be down, not that it
    is. A task left in it with the JM untouched skipped every cluster-level
    check on its next attempt and formatted the JM."""
    env.set_device(0, 1, MIGRATED)
    task_id = env.queue()
    tasks_runner_restart.checkpoint(env.task(task_id), phase="rebuild", from_members=_members(4),
                                    down_reported=True)

    env.set_cluster(status=Cluster.STATUS_DEGRADED)
    task = env.drive(task_id)

    _assert_untouched(env, task, "cluster is degraded")
    assert "down_reported" not in task.function_params
    env.set_cluster(status=Cluster.STATUS_ACTIVE)
    env.run_to_done(task_id)
    assert len(_raids_built(env)) == 2


def test_a_read_that_fails_before_the_first_delete_leaves_the_jm_up_and_the_stage_dropped(env):
    """Review, 2026-12-01 (second pass): the rebuild recorded the JM as down
    before its first call to the node. A call that only reads and failed left
    a JM that was up recorded as down, and the next attempt took it down with
    no cluster-level check."""
    env.set_device(0, 1, MIGRATED)

    # The first thing the teardown asks the node for.
    def _pt(node):
        node.jm_device.pt_bdev = "jm_pt"
    env.db.atomic_update(env.node(), _pt)
    env.failing_reads["jm_pt"] = 0
    task_id = env.queue()

    task = env.drive(task_id)

    _assert_untouched(env, task, "bdev_get")
    assert "from_members" not in task.function_params and "taken_down" not in task.function_params
    env.rpcs[NODES[0]].mock.bdev_jm_delete.assert_not_called()
    env.failing_event.assert_not_called()

    env.failing_reads.clear()
    env.set_cluster(status=Cluster.STATUS_DEGRADED)
    _assert_untouched(env, env.drive(task_id), "cluster is degraded")


@pytest.mark.parametrize("canceled_meanwhile", [False, True], ids=["", "canceled meanwhile"])
def test_a_first_delete_the_node_refuses_leaves_the_jm_up(env, canceled_meanwhile):
    """Review, 2026-12-01 (third pass): the task had recorded the JM as taken
    down when the first delete was sent. The node refused it, the JM was up,
    and later attempts took it down with no cluster-level check. Canceled
    while the delete was on its way, the task could not take its record back
    and was kept for a rebuild it had not begun."""
    env.set_device(0, 1, MIGRATED)
    rpc = env.rpcs[NODES[0]].mock
    task_id = env.queue()

    def _refuse(*args, **kwargs):
        if canceled_meanwhile:
            _cancel(env, task_id)
        raise RPCRemoteError("busy", -1)

    rpc.bdev_jm_delete.side_effect = _refuse

    task = env.drive(task_id)

    assert "phase" not in task.function_params and "taken_down" not in task.function_params
    assert env.created == []
    assert env.node().jm_device.jm_nvme_bdev_list == _members(4)
    assert env.node().jm_device.status == JMDevice.STATUS_ONLINE
    env.failing_event.assert_not_called()
    if canceled_meanwhile:
        # Nothing is owed: the cancellation holds.
        assert env.drive(task_id).status == JobSchedule.STATUS_DONE
        return
    _assert_untouched(env, task, "busy")

    rpc.bdev_jm_delete.side_effect = env.rpcs[NODES[0]]._jm_taken_down
    env.set_cluster(status=Cluster.STATUS_DEGRADED)
    _assert_untouched(env, env.drive(task_id), "cluster is degraded")


def test_a_migrated_out_device_queues_the_rebuild_before_the_nodes_are_told(env):
    """Review, 2026-12-02: the rebuild was queued after the other nodes were
    told about the device, from a hook that runs once. A node that did not
    answer left the device migrated out and the raid never rebuilt."""
    env.set_device(0, 1, NVMeDevice.STATUS_FAILED)
    for rpc in env.rpcs.values():
        rpc.mock.distr_replace_id_in_map_prob.side_effect = RPCException("timed out")

    with pytest.raises(RPCException):
        device_controller.device_set_failed_and_migrated(_device_id(1, 1))

    assert len(env.reshape_tasks(0)) == 1


def test_a_node_that_does_not_answer_the_checks_makes_the_task_wait(env):
    """Review, 2026-12-02: a read that failed in the checks counted as a
    failed attempt, and at the retry ceiling the task ended with nothing
    rebuilt and nothing that would queue it again."""
    env.set_device(0, 1, MIGRATED)
    task_id = env.queue()

    with patch.object(device_controller, "jm_raid_reshape_not_ready",
                      side_effect=RPCException("timed out")):
        task = env.drive(task_id)

    _assert_untouched(env, task, "did not answer the checks")
    assert task.retry == 0

    env.run_to_done(task_id)
    assert env.node().jm_device.jm_nvme_bdev_list == ["nvme_0n1p1", "nvme_2n1p1", "nvme_3n1p1"]


def test_a_rebuilt_jm_forgets_what_was_synchronised_to_the_one_before(env):
    """Review, 2026-12-02: the record of the resync stage kept the journals an
    earlier pass had synchronised, so a JM built a second time was not
    synchronised again."""
    env.set_device(0, 1, MIGRATED)
    task_id = env.queue()
    tasks_runner_restart.checkpoint(env.task(task_id), synced=["LVS_1", "LVS_2", "LVS_3"], sync_calls=7)

    env.run_to_done(task_id)

    assert sorted(set(env.synced)) == ALL_SYNCED


def test_a_refused_first_delete_does_not_put_back_a_status_another_writer_changed(env):
    """Review, 2026-12-02: the status from before the attempt was written
    back whatever the record held by then."""
    env.set_device(0, 1, MIGRATED)
    task_id = env.queue()

    def _refuse(*args, **kwargs):
        def _read_only(node):
            node.jm_device.status = JMDevice.STATUS_READONLY
        env.db.atomic_update(env.node(), _read_only)
        raise RPCRemoteError("busy", -1)

    env.rpcs[NODES[0]].mock.bdev_jm_delete.side_effect = _refuse

    task = env.drive(task_id)

    assert "phase" not in task.function_params and "taken_down" not in task.function_params
    assert env.node().jm_device.status == JMDevice.STATUS_READONLY


def test_the_task_records_that_it_took_the_jm_down(env):
    """What tells a JM that is down from one that is up is what the task
    recorded in the moment before the first delete. The JM's status does
    not: other code writes that too."""
    env.set_device(0, 1, MIGRATED)
    env.failing_raids.add(f"raid_jm_{NODES[0]}")
    task_id = env.queue()

    task = env.drive(task_id)

    assert task.function_params["phase"] == "rebuild"
    assert task.function_params["taken_down"] is True
    assert task.function_params["from_members"] == _members(4)
    env.failing_event.assert_called_once()

    # A device restart on the node sets the JM online when it finds its raid.
    def _online(node):
        node.jm_device.status = JMDevice.STATUS_ONLINE
    env.db.atomic_update(env.node(), _online)
    _cancel(env, task_id)
    _assert_kept(env, task_id, env.drive(task_id), "rebuild")

    env.failing_raids.clear()
    env.run_to_done(task_id)
    assert env.node().jm_device.jm_nvme_bdev_list == ["nvme_0n1p1", "nvme_2n1p1", "nvme_3n1p1"]


def test_a_jm_rebuilt_over_the_members_it_began_with_is_still_owed_its_resync(env):
    """Review, 2026-12-01 (third pass): the JM is down, the build fails, and
    the device whose loss started the rebuild is back. The members the
    rebuild ends on are the ones it began with, and a record that is compared
    with them says nothing was done."""
    env.set_device(0, 1, MIGRATED)
    env.failing_raids.add(f"raid_jm_{NODES[0]}")
    task_id = env.queue()
    env.drive(task_id)
    env.set_device(0, 1, ONLINE)
    env.failing_raids.clear()
    built = len(env.created)
    _cancel(env, task_id)

    _assert_kept(env, task_id, env.drive(task_id), "rebuild")

    env.run_to_done(task_id)
    assert len(env.created) > built
    assert env.node().jm_device.jm_nvme_bdev_list == _members(4)
    assert env.node().jm_device.status == JMDevice.STATUS_ONLINE
    assert sorted(set(env.synced)) == ALL_SYNCED


def test_the_checks_and_the_record_of_the_stage_are_one_step_for_the_cluster(env):
    """Two runner hosts, each with the task of another node: neither task is
    in a stage the other's check could see, and both found the cluster
    quiet."""
    env.set_device(0, 1, MIGRATED)
    task_id = env.queue()

    with DbLock(f"jm_raid_reshape/{CLUSTER}"), \
            patch.object(tasks_runner_restart.constants, "JM_RESHAPE_START_LOCK_WAIT_SEC", 0):
        task = env.drive(task_id)

    _assert_untouched(env, task, "the start of a rebuild is not free")
    env.run_to_done(task_id)


def test_a_canceled_task_that_took_nothing_down_does_not_swallow_a_new_request(env):
    env.set_device(0, 1, MIGRATED)
    task_id = env.queue()
    tasks_runner_restart.checkpoint(env.task(task_id), phase="rebuild", from_members=_members(4))
    _cancel(env, task_id)

    assert tasks_controller.add_jm_raid_reshape_task(CLUSTER, NODES[0])


def test_a_second_device_change_does_not_make_a_rebuilt_jm_look_untouched(env):
    """The JM is built anew and the stage of the resync is not recorded yet,
    when another device of the node is migrated out. The members the devices
    call for no longer match the record, as before the rebuild; the JM is
    empty all the same."""
    env.set_device(0, 1, MIGRATED)
    task_id = env.queue()
    tasks_runner_restart.checkpoint(env.task(task_id), phase="rebuild", from_members=_members(4),
                                    taken_down=True)
    device_controller.reshape_jm_raid(NODES[0])
    env.set_device(0, 2, MIGRATED)
    _cancel(env, task_id)

    _assert_kept(env, task_id, env.drive(task_id), "rebuild")

    env.run_to_done(task_id, cycles=30)
    assert env.node().jm_device.jm_nvme_bdev_list == ["nvme_0n1p1", "nvme_3n1p1"]
    assert sorted(set(env.synced)) == ALL_SYNCED


def test_a_device_change_during_the_resync_is_rebuilt_by_the_same_task(env):
    """The task a device change queues is folded into the open one. A task
    already in the resync ended with the raid over the members of the first
    change, and nothing queued another."""
    env.set_device(0, 1, MIGRATED)
    task_id = env.queue()
    env.drive(task_id)
    assert env.task(task_id).function_params["phase"] == "resync"

    env.set_device(0, 2, MIGRATED)
    assert not tasks_controller.add_jm_raid_reshape_task(CLUSTER, NODES[0])
    env.run_to_done(task_id, cycles=30)

    assert env.node().jm_device.jm_nvme_bdev_list == ["nvme_0n1p1", "nvme_3n1p1"]


def test_a_canceled_task_that_is_kept_still_holds_up_the_other_nodes(env):
    """Review, 2026-12-01 (second pass): until its runner gets to it, a
    canceled task is canceled and not DONE. Counted as gone, it let another
    node start its rebuild while this node's JM was empty, and let a second
    task be queued for this node."""
    env.set_device(0, 1, MIGRATED)
    env.set_device(1, 1, MIGRATED)
    first, second = env.queue(0), env.queue(1)
    env.drive(first)
    assert env.task(first).function_params["phase"] == "resync"
    _cancel(env, first)

    task = env.drive(second)

    assert task.status == JobSchedule.STATUS_SUSPENDED
    assert f"the JM raid of node {NODES[0]} is being rebuilt" in task.function_result
    assert _raids_built(env, 1) == []
    assert not tasks_controller.add_jm_raid_reshape_task(CLUSTER, NODES[0])


def _cancel(env, task_id):
    def _mut(task):
        task.canceled = True
    env.db.atomic_update(env.task(task_id), _mut)


def _out_of_retries(env, task_id):
    def _mut(task):
        task.retry = task.max_retry
    env.db.atomic_update(env.task(task_id), _mut)


def _assert_kept(env, task_id, task, stage):
    assert task.status == JobSchedule.STATUS_NEW
    assert (task.canceled, task.retry) == (False, 0)
    assert task.function_params["phase"] == stage
    assert f"still owes its {stage} stage" in task.function_result
    # The same task carries on: no second one is queued.
    assert [t.uuid for t in env.reshape_tasks(0)] == [task_id]


@pytest.mark.parametrize("end", [_cancel, _out_of_retries], ids=["canceled", "out of retries"])
def test_a_task_that_would_end_with_the_jm_down_is_kept_in_the_rebuild_stage(env, end):
    """Canceled or out of retries with the JM down, the task left a node
    online without a JM and nothing that would build one. The task is kept by
    the commit that would have ended it (review, 2026-12-01: a second task
    queued after that commit is lost with the runner that dies in between)."""
    env.set_device(0, 1, MIGRATED)
    env.failing_raids.add(f"raid_jm_{NODES[0]}")
    task_id = env.queue()
    env.drive(task_id)
    assert env.node().jm_device.status == JMDevice.STATUS_UNAVAILABLE

    end(env, task_id)
    task = env.drive(task_id)
    _assert_kept(env, task_id, task, "rebuild")
    # Review, 2026-12-02: the retry count starts over with every keep, and a
    # log line was all that said so. The count of keeps is on the row and in
    # an event.
    assert task.function_params["kept"] == 1
    env.kept_event.assert_called_once()
    assert env.kept_event.call_args.args[1:3] == (task_id, "rebuild")
    assert env.kept_event.call_args.args[-1] == 1

    end(env, task_id)
    assert env.drive(task_id).function_params["kept"] == 2
    assert env.kept_event.call_args.args[-1] == 2

    env.failing_raids.clear()
    env.run_to_done(task_id)
    assert env.node().jm_device.status == JMDevice.STATUS_ONLINE
    assert env.node().jm_device.jm_nvme_bdev_list == ["nvme_0n1p1", "nvme_2n1p1", "nvme_3n1p1"]
    assert sorted(set(env.synced)) == ALL_SYNCED


@pytest.mark.parametrize("end", [_cancel, _out_of_retries], ids=["canceled", "out of retries"])
def test_a_task_that_would_end_in_the_resync_stage_is_kept_and_synchronises_again(env, end):
    """Review, 2026-12-01: only the rebuild stage was kept. A task canceled
    during the resync left the JM that was built empty without its
    synchronisation, which nothing else starts."""
    env.set_device(0, 1, MIGRATED)
    env.failing_syncs.add(2)
    task_id = env.queue()
    for _ in range(3):
        task = env.drive(task_id)
    assert task.function_params["phase"] == "resync"
    assert sorted(env.synced) == [(NODES[0], 1), (NODES[2], 3)]

    end(env, task_id)
    task = env.drive(task_id)

    _assert_kept(env, task_id, task, "resync")
    assert "synced" not in task.function_params and "ready_polls" not in task.function_params
    assert task.function_params["members"] == ["nvme_0n1p1", "nvme_2n1p1", "nvme_3n1p1"]

    env.failing_syncs.clear()
    built = len(env.created)
    env.run_to_done(task_id)
    # Nothing is built again, and every journal is synchronised again.
    assert len(env.created) == built
    assert sorted(env.synced) == sorted([(NODES[0], 1), (NODES[2], 3)] + ALL_SYNCED)


def test_a_task_canceled_while_the_jm_was_being_rebuilt_goes_on_to_the_resync(env):
    """The cancellation lands between the build and the record of the resync
    stage: the stored stage is still "rebuild", over a JM that is new and
    empty."""
    env.set_device(0, 1, MIGRATED)
    task_id = env.queue()
    tasks_runner_restart.checkpoint(env.task(task_id), phase="rebuild", from_members=_members(4),
                                    taken_down=True)
    device_controller.reshape_jm_raid(NODES[0])
    built = len(env.created)
    _cancel(env, task_id)

    _assert_kept(env, task_id, env.drive(task_id), "rebuild")

    env.run_to_done(task_id)
    assert len(env.created) == built
    assert sorted(env.synced) == ALL_SYNCED


def test_a_task_canceled_in_the_rebuild_stage_with_the_old_jm_up_ends(env):
    """Nothing was taken down, so nothing is owed: the cancellation holds."""
    env.set_device(0, 1, MIGRATED)
    task_id = env.queue()
    tasks_runner_restart.checkpoint(env.task(task_id), phase="rebuild", from_members=_members(4))
    _cancel(env, task_id)

    task = env.drive(task_id)

    assert task.status == JobSchedule.STATUS_DONE
    assert env.created == []
    assert env.node().jm_device.jm_nvme_bdev_list == _members(4)
    assert env.node().jm_device.status == JMDevice.STATUS_ONLINE


def test_a_task_of_a_removed_node_ends_whatever_its_stage(env):
    env.set_device(0, 1, MIGRATED)
    task_id = env.queue()
    for _ in range(2):
        task = env.drive(task_id)
    assert task.function_params["phase"] == "resync"
    env.set_node(0, status=StorageNode.STATUS_REMOVED)

    assert env.drive(task_id).status == JobSchedule.STATUS_DONE


def test_a_task_that_ends_before_the_rebuild_is_not_kept(env):
    env.set_device(0, 1, MIGRATED)
    task_id = env.queue()
    _cancel(env, task_id)

    task = env.drive(task_id)

    assert task.status == JobSchedule.STATUS_DONE
    assert [t.uuid for t in env.reshape_tasks(0)] == [task_id]


def test_a_canceled_task_does_not_start_the_rebuild(env):
    env.set_device(0, 1, MIGRATED)
    task_id = env.queue()

    def _cancel(task):
        task.canceled = True
    env.db.atomic_update(env.task(task_id), _cancel)

    task = env.drive(task_id)

    assert task.status == JobSchedule.STATUS_DONE
    assert env.created == []
    assert env.node().jm_device.jm_nvme_bdev_list == _members(4)


def test_a_node_that_is_not_online_waits_and_a_removed_one_ends_the_task(env):
    env.set_device(0, 1, MIGRATED)
    task_id = env.queue()
    env.set_node(0, status=StorageNode.STATUS_OFFLINE)

    task = env.drive(task_id)
    assert task.status == JobSchedule.STATUS_SUSPENDED
    assert task.retry == 0

    env.set_node(0, status=StorageNode.STATUS_REMOVED)
    task = env.drive(task_id)
    assert task.status == JobSchedule.STATUS_DONE
    assert env.created == []


# -- a JM that holds a journal keeps its legs --------------------------------

def _twelve_member_node(db, legs):
    node = _seed_node(db, 0, devices=12)

    def _mut(fresh):
        fresh.jm_device.jm_leg_members = legs
        fresh.jm_device.jm_leg_bdevs = [f"raid_jm_{NODES[0]}_l{i}" for i in range(len(legs))]
    db.atomic_update(node, _mut)
    return db.get_storage_node_by_id(NODES[0])


def test_a_restart_rebuilds_a_twelve_device_jm_from_the_two_halves_it_was_built_in(env):
    """Built before the legs were capped at four devices. Re-planned into
    three legs, every stripe would be read from the wrong drives."""
    members = _members(12)
    node = _twelve_member_node(env.db, [members[:6], members[6:]])
    env.raids[NODES[0]] = []

    jm = storage_node_ops._create_jm_stack_on_raid(
        env.rpcs[NODES[0]].mock, members, node, after_restart=True)

    assert _raids_built(env) == [
        (f"raid_jm_{NODES[0]}_l0", members[:6], "0"),
        (f"raid_jm_{NODES[0]}_l1", members[6:], "0"),
        (f"raid_jm_{NODES[0]}", [f"raid_jm_{NODES[0]}_l0", f"raid_jm_{NODES[0]}_l1"], "1"),
    ]
    assert jm.jm_leg_members == [members[:6], members[6:]]
    assert env.rpcs[NODES[0]].mock.bdev_alceml_create.call_args.kwargs["pba_init_mode"] == 1


def test_a_new_twelve_device_jm_is_three_legs_of_four(env):
    members = _members(12)
    node = _twelve_member_node(env.db, [members[:6], members[6:]])
    env.raids[NODES[0]] = []

    jm = storage_node_ops._create_jm_stack_on_raid(
        env.rpcs[NODES[0]].mock, members, node, after_restart=False)

    assert [(name, level) for name, _, level in _raids_built(env)] == [
        (f"raid_jm_{NODES[0]}_l0", "0"), (f"raid_jm_{NODES[0]}_l1", "0"),
        (f"raid_jm_{NODES[0]}_l2", "0"), (f"raid_jm_{NODES[0]}", "1")]
    assert jm.jm_leg_members == [members[:4], members[4:8], members[8:]]


def test_a_restart_with_a_member_of_one_of_three_legs_missing_runs_on_the_other_two(env):
    members = _members(12)
    legs = [members[:4], members[4:8], members[8:]]
    node = _twelve_member_node(env.db, legs)
    env.raids[NODES[0]] = []

    jm = storage_node_ops._create_jm_stack_on_raid(
        env.rpcs[NODES[0]].mock, members, node, after_restart=True, missing=[members[5]])

    assert _raids_built(env) == [
        (f"raid_jm_{NODES[0]}_l0", legs[0], "0"),
        (f"raid_jm_{NODES[0]}_l2", legs[2], "0"),
        (f"raid_jm_{NODES[0]}", [f"raid_jm_{NODES[0]}_l0", f"raid_jm_{NODES[0]}_l2"], "1"),
    ]
    assert jm.raid_bdev == f"raid_jm_{NODES[0]}"
    assert jm.jm_leg_members == legs                    # the full geometry stays on record
    assert jm.stale_jm_legs == [f"raid_jm_{NODES[0]}_l1"]


# -- removing the journal device ----------------------------------------------

def test_removing_the_jm_device_takes_the_raid0_legs_down_with_the_raid(env):
    """The legs used to stay: only the top raid was deleted, and the next
    build of the node's JM was handed the old legs with their old members."""
    jm_id = env.node().jm_device.get_id()
    assert len(env.raids[NODES[0]]) == 3

    assert device_controller.remove_jm_device(jm_id)

    assert env.raids[NODES[0]] == []
    assert env.raids[NODES[1]] == [f"raid_jm_{NODES[1]}_l0", f"raid_jm_{NODES[1]}_l1",
                                   f"raid_jm_{NODES[1]}"]
    assert env.node().jm_device.status == JMDevice.STATUS_REMOVED
    mock = env.rpcs[NODES[0]].mock
    mock.bdev_jm_delete.assert_called_once()
    mock.bdev_alceml_delete.assert_called_once()


def test_a_teardown_that_fails_leaves_the_jm_unavailable_unless_forced(env):
    jm_id = env.node().jm_device.get_id()
    env.rpcs[NODES[0]].mock.bdev_raid_delete.side_effect = RPCException("raid is busy")

    assert device_controller.remove_jm_device(jm_id) is False
    assert env.node().jm_device.status == JMDevice.STATUS_UNAVAILABLE

    assert device_controller.remove_jm_device(jm_id, force=True)
    assert env.node().jm_device.status == JMDevice.STATUS_REMOVED


def test_a_node_that_is_not_online_has_its_jm_record_removed_without_a_teardown(env):
    jm_id = env.node().jm_device.get_id()
    env.set_node(0, status=StorageNode.STATUS_OFFLINE)

    assert device_controller.remove_jm_device(jm_id)

    assert env.node().jm_device.status == JMDevice.STATUS_REMOVED
    env.rpcs[NODES[0]].mock.bdev_raid_delete.assert_not_called()


# -- a device added to the node ------------------------------------------------

def _new_whole_drive(env, index=4):
    """A drive the node found on a restart: one record for the whole drive,
    not yet in the cluster."""
    dev = NVMeDevice()
    dev.uuid = _device_id(1, index)
    dev.cluster_id = CLUSTER
    dev.node_id = NODES[0]
    dev.nvme_controller = f"nvme_{index}"
    dev.nvme_bdev = f"nvme_{index}n1"
    dev.device_name = dev.nvme_bdev
    dev.size = 100 * 1024 ** 3
    dev.status = NVMeDevice.STATUS_NEW
    dev.cluster_device_order = -1
    env.db.atomic_update(env.node(), lambda n, d=dev: n.nvme_devices.append(d))
    return dev.uuid


def _adding(env, cut_works=True, check_stack=False):
    """add_device with the data plane replaced: the drive is cut into a
    journal partition and one data partition when the node is asked to.
    The check that the built stack is on the node is skipped unless
    check_stack: the fake data plane holds no subsystems."""
    def _cut(rpc_client, nvme, snode, num_partitions, jm_percent, partition_size, nbd_index):
        if cut_works:
            env.bdevs.extend({"name": f"{nvme.nvme_bdev}p{i}", "block_size": 4096,
                              "num_blocks": 1000 * i} for i in range(1, num_partitions + 2))
        return cut_works

    stack = ExitStack()
    stack.enter_context(patch.object(storage_node_ops, "_create_device_partitions", side_effect=_cut))
    stack.enter_context(patch.object(device_controller, "_def_create_device_stack", return_value=True))
    stack.enter_context(patch.object(storage_node_ops, "_connect_to_remote_devs", return_value=[]))
    stack.enter_context(patch("simplyblock_core.distr_controller.send_cluster_map_add_device"))
    stack.enter_context(patch.object(tasks_controller, "add_new_device_mig_task"))
    if not check_stack:
        stack.enter_context(patch.object(device_controller, "_missing_stack_layers", return_value=[]))
    return stack


def _device(env, device_id):
    return next(d for d in env.node().nvme_devices if d.get_id() == device_id)


def test_a_new_whole_drive_is_cut_like_the_others_and_extends_the_jm_raid(env):
    """A drive added later used to be taken whole: it had no journal
    partition, and the node's JM raid could never grow onto it."""
    device_id = _new_whole_drive(env)

    with _adding(env):
        assert device_controller.add_device(device_id) == device_id

    dev = _device(env, device_id)
    assert (dev.nvme_bdev, dev.is_partition, dev.status) == ("nvme_4n1p2", True, ONLINE)
    assert device_controller.jm_raid_target_members(env.node()) == _members(5)
    tasks = env.reshape_tasks()
    assert len(tasks) == 1

    env.run_to_done(tasks[0].uuid)

    assert env.node().jm_device.jm_nvme_bdev_list == _members(5)


def test_a_drive_that_cannot_be_cut_is_not_added(env):
    device_id = _new_whole_drive(env)

    with _adding(env, cut_works=False):
        assert device_controller.add_device(device_id) is False

    dev = _device(env, device_id)
    assert (dev.nvme_bdev, dev.is_partition, dev.status) == ("nvme_4n1", False, NVMeDevice.STATUS_NEW)
    assert env.reshape_tasks() == []


def test_a_new_data_partition_of_a_drive_already_cut_is_added_as_it_is(env):
    device_id = _new_whole_drive(env)

    def _as_partition(node):
        for dev in node.nvme_devices:
            if dev.get_id() == device_id:
                dev.nvme_bdev = "nvme_4n1p2"
                dev.is_partition = True

    env.db.atomic_update(env.node(), _as_partition)

    with _adding(env) as stack:
        cut = stack.enter_context(patch.object(device_controller, "_cut_new_drive"))
        assert device_controller.add_device(device_id) == device_id

    cut.assert_not_called()
    assert device_controller.jm_raid_target_members(env.node()) == _members(5)


def _returned_drive(env, index=4):
    """A device made by new_device_from_failed on a node that cuts its drives:
    a copy of the failed record, so it names the failed drive's data partition.
    The drive is attached again (its namespace answers) and carries no
    partition: nvme_<index>n1p2 is not on the node."""
    device_id = _new_whole_drive(env, index)

    def _as_copied_partition(node):
        for dev in node.nvme_devices:
            if dev.get_id() == device_id:
                dev.nvme_bdev = dev.device_name = f"nvme_{index}n1p2"
                dev.is_partition = True

    env.db.atomic_update(env.node(), _as_copied_partition)
    env.absent.add(f"nvme_{index}n1p2")
    return device_id


def _built_stack(device_obj, snode, force=False, clear_data=False):
    """_def_create_device_stack as it reports itself: the names are set, and
    True is returned whatever was built (force forgives a failed layer)."""
    device_obj.alceml_bdev = device_obj.alceml_name = f"alceml_{device_obj.get_id()}"
    device_obj.pt_bdev = f"alceml_{device_obj.get_id()}_PT"
    device_obj.nvmf_nqn = f"nqn.2023-02.io.simplyblock:n:dev:{device_obj.get_id()}"
    return True


def test_a_returned_drive_with_no_partitions_is_cut_like_a_new_one(env):
    """Talos lab, 2026-12-04, NVMe: a drive brought back with
    new-device-from-failed came back bare, and its record (a copy of the
    failed one) named the data partition nvme_5n1p2. add_device took the
    record for a partition, did not cut the drive, and built the stack on a
    bdev that was not there."""
    device_id = _returned_drive(env)

    with _adding(env) as stack:
        # The name is taken at the call: the record is the first data
        # partition once the drive is cut.
        fake_cut, cut = storage_node_ops._create_device_partitions, []
        stack.enter_context(patch.object(
            storage_node_ops, "_create_device_partitions",
            side_effect=lambda rpc, nvme, *rest: cut.append(nvme.nvme_bdev) or fake_cut(rpc, nvme, *rest)))
        assert device_controller.add_device(device_id) == device_id

    assert cut == ["nvme_4n1"]
    dev = _device(env, device_id)
    assert (dev.nvme_bdev, dev.is_partition, dev.status) == ("nvme_4n1p2", True, ONLINE)
    assert device_controller.jm_raid_target_members(env.node()) == _members(5)
    assert len(env.reshape_tasks()) == 1


def test_a_partition_record_whose_drive_carries_another_table_is_not_cut(env):
    """The partition the record names is missing but the drive has others: a
    table that is not this node's is not cut over, and nothing is built."""
    device_id = _returned_drive(env)
    env.bdevs.append({"name": "nvme_4n1p1", "block_size": 4096, "num_blocks": 10})

    with _adding(env, check_stack=True) as stack:
        cut = stack.enter_context(patch.object(device_controller, "_cut_new_drive"))
        assert device_controller.add_device(device_id) is False

    cut.assert_not_called()
    dev = _device(env, device_id)
    assert (dev.nvme_bdev, dev.status) == ("nvme_4n1p2", NVMeDevice.STATUS_NEW)
    assert env.reshape_tasks() == []


def test_a_device_whose_stack_was_not_built_is_not_set_online(env):
    """Talos lab, 2026-12-04: the alceml could not be created ("Bad address"),
    _def_create_device_stack reported success anyway (force=True), and the
    device was set online with nothing under it: every other node failed to
    connect to it and the node's health stayed false."""
    device_id = _new_whole_drive(env)
    env.absent.add(f"alceml_{device_id}")

    with _adding(env, check_stack=True) as stack:
        stack.enter_context(patch.object(device_controller, "_def_create_device_stack",
                                         side_effect=_built_stack))
        connect = stack.enter_context(patch.object(storage_node_ops, "_connect_to_remote_devs",
                                                   return_value=[]))
        assert device_controller.add_device(device_id) is False

    assert _device(env, device_id).status == NVMeDevice.STATUS_NEW
    connect.assert_not_called()
    assert env.reshape_tasks() == []


def test_a_device_whose_stack_is_on_the_node_is_set_online(env):
    """The check passes a stack that is there: the alceml, its passthrough,
    and the subsystem that holds the passthrough."""
    device_id = _new_whole_drive(env)
    for rpc in env.rpcs.values():
        rpc.mock.subsystem_get.side_effect = lambda nqn: {
            "nqn": nqn, "namespaces": [{"name": f"alceml_{nqn.rsplit(':', 1)[1]}_PT"}]}

    with _adding(env, check_stack=True) as stack:
        stack.enter_context(patch.object(device_controller, "_def_create_device_stack",
                                         side_effect=_built_stack))
        assert device_controller.add_device(device_id) == device_id

    assert _device(env, device_id).status == ONLINE


@pytest.mark.parametrize("kind", ["aio", "nvme"])
def test_an_added_device_records_the_stack_that_was_built_for_it(env, kind):
    """Talos lab, 2026-12-02: a device made by new-device-from-failed is a
    copy of the failed one. add_device built its stack under the new id and
    wrote back the status alone, so the record named the failed device's
    alceml and subsystem: the other nodes could not connect to it and every
    node's health check failed for minutes. Seen with block devices; the
    path is the same one for an NVMe device."""
    device_id = _device_id(1, 8)
    old = "7ca2ff8f"

    def _mut(node):
        dev = NVMeDevice()
        dev.uuid = device_id
        dev.cluster_id = CLUSTER
        dev.node_id = NODES[0]
        dev.serial_number = "D8"
        if kind == "aio":
            dev.bdev_type = "aio"
            dev.nvme_bdev = utils.aio_bdev_name_for_serial("D8")
        else:
            # The data partition of an NVMe drive that is already cut.
            dev.nvme_controller, dev.nvme_bdev, dev.is_partition = "nvme_8", "nvme_8n1p2", True
        dev.status = NVMeDevice.STATUS_NEW
        dev.cluster_device_order = -1
        dev.alceml_bdev = dev.alceml_name = f"alceml_{old}"
        dev.pt_bdev = f"alceml_{old}_PT"
        dev.nvmf_nqn = f"nqn.2023-02.io.simplyblock:n:dev:{old}"
        node.nvme_devices.append(dev)

    env.db.atomic_update(env.node(), _mut)

    def _build(device_obj, snode, force=False, clear_data=False):
        device_obj.alceml_bdev = device_obj.alceml_name = f"alceml_{device_obj.get_id()}"
        device_obj.pt_bdev = f"alceml_{device_obj.get_id()}_PT"
        device_obj.nvmf_nqn = f"nqn.2023-02.io.simplyblock:n:dev:{device_obj.get_id()}"
        device_obj.nvmf_ip, device_obj.nvmf_port = "10.0.0.1", 4421
        return True

    with _adding(env) as stack:
        stack.enter_context(patch.object(device_controller, "_def_create_device_stack",
                                         side_effect=_build))
        seen = []
        stack.enter_context(patch.object(
            storage_node_ops, "_connect_to_remote_devs",
            side_effect=lambda node, **kw: seen.append(_device(env, device_id).nvmf_nqn) or []))
        assert device_controller.add_device(device_id) == device_id

    dev = _device(env, device_id)
    assert dev.status == ONLINE
    assert (dev.alceml_bdev, dev.alceml_name, dev.pt_bdev) == (
        f"alceml_{device_id}", f"alceml_{device_id}", f"alceml_{device_id}_PT")
    assert dev.nvmf_nqn.endswith(f":dev:{device_id}")
    assert (dev.nvmf_ip, dev.nvmf_port) == ("10.0.0.1", 4421)
    # What the other nodes read when they are told to connect.
    assert seen and all(nqn.endswith(f":dev:{device_id}") for nqn in seen)


def test_every_field_the_stack_creation_sets_is_one_add_device_writes():
    """A field _def_create_device_stack sets on the device and
    DEVICE_STACK_FIELDS does not name is lost by add_device."""
    import inspect
    import re
    source = inspect.getsource(device_controller._def_create_device_stack)
    assert set(re.findall(r"device_obj\.(\w+) = ", source)) == set(device_controller.DEVICE_STACK_FIELDS)


def test_an_lblk_device_added_back_has_its_journal_partition_opened_again(env):
    """Its bdev was dropped when the device went away; the rebuild waits for
    every member to be present."""
    device_id = _device_id(1, 9)
    member = utils.aio_bdev_name_for_serial("J9")

    def _mut(node):
        node.lblk_devices = [
            {"name": "sdx1", "serial": "J9", "journal": True, "journal_raid": True, "data_serial": "D9"},
            {"name": "sdx2", "serial": "D9"}]
        dev = NVMeDevice()
        dev.uuid = device_id
        dev.cluster_id = CLUSTER
        dev.node_id = NODES[0]
        dev.bdev_type = "aio"
        dev.serial_number = "D9"
        dev.nvme_bdev = utils.aio_bdev_name_for_serial("D9")
        dev.status = NVMeDevice.STATUS_NEW
        dev.cluster_device_order = -1
        node.nvme_devices.append(dev)

    env.db.atomic_update(env.node(), _mut)

    with _adding(env) as stack:
        ensure = stack.enter_context(
            patch.object(device_controller, "_ensure_aio_jm_member", return_value=True))
        assert device_controller.add_device(device_id) == device_id

    assert ensure.call_args.args[2] == member
    assert device_controller.jm_raid_target_members(env.node()) == _members(4) + [member]
    assert len(env.reshape_tasks()) == 1


# -- the other nodes and the rebuilt JM ----------------------------------------

@contextmanager
def _ha_jm(env, held=None):
    """Node 0 serves its JM to the other nodes. ``held`` is for how many polls
    a node's connection to the JM that was taken down is still there."""
    env.set_node(0, enable_ha_jm=True)
    bdev = f"remote_jm_{NODES[0]}n1"
    for node_id in NODES[1:]:
        env.connected[(node_id, bdev)] = True
        env.held_polls[(node_id, bdev)] = (held or {}).get(node_id, 0)

    def _connect(node, *args, **kwargs):
        if node.get_id() != NODES[0] and node.get_id() not in env.cannot_connect:
            env.connected[(node.get_id(), bdev)] = True
        return []

    with patch.object(storage_node_ops, "_connect_to_remote_jm_devs", side_effect=_connect):
        yield bdev


def test_the_new_jm_is_built_only_once_the_other_nodes_let_go_of_the_old_one(env):
    """Lab, 2026-11-25: a node told to connect 0.7 s after the old JM was
    taken down still had its old connection, did nothing, lost it a moment
    later and never reached the new JM. The journal it leads was not on the
    JM's disks at the next restart."""
    env.set_device(0, 1, MIGRATED)
    with _ha_jm(env, held={NODES[1]: 2}) as bdev:
        env.run_to_done(env.queue())

    assert env.held_at_build[(NODES[1], bdev)] == 0
    assert env.connected == {(NODES[1], bdev): True, (NODES[2], bdev): True}
    assert sorted(env.synced) == ALL_SYNCED


def test_a_node_that_does_not_let_go_holds_the_build_up_and_nothing_is_built_meanwhile(env):
    env.set_device(0, 1, MIGRATED)
    task_id = env.queue()
    with _ha_jm(env, held={NODES[1]: 10 ** 6}) as bdev,             patch.object(device_controller, "JM_PEER_RELEASE_TIMEOUT_SEC", 0):
        task = env.drive(task_id)

        assert task.status == JobSchedule.STATUS_RUNNING
        assert task.retry == 0
        assert "still hold a connection" in task.function_result
        assert env.created == []

        env.held_polls[(NODES[1], bdev)] = 0
        env.run_to_done(task_id)

    assert len(_raids_built(env)) == 2
    assert sorted(env.synced) == ALL_SYNCED


def test_a_journal_whose_leader_is_not_connected_is_not_in_sync_until_it_is(env):
    """Its leader reports nothing as not ready: it does not know the JM."""
    env.set_device(0, 1, MIGRATED)
    task_id = env.queue()
    with _ha_jm(env):
        env.cannot_connect.add(NODES[1])
        env.drive(task_id)
        task = env.drive(task_id)

        assert sorted(env.synced) == [(NODES[0], 1), (NODES[2], 3)]
        assert task.status == JobSchedule.STATUS_RUNNING
        assert "no connection" in task.function_result

        env.cannot_connect.clear()
        env.run_to_done(task_id)

    assert sorted(env.synced) == ALL_SYNCED
