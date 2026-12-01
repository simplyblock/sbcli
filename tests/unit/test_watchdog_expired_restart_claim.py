"""The watchdog for orphaned restarts reads the restart claim.

A restart's driver heartbeats a claim on the node while it runs. A driver that
dies mid-restart, an API pod replaced by a rollout of its Deployment, leaves
the node in_restart under a claim nobody refreshes. The watchdog waited a
flat 20 minutes for such a node when its SPDK pod existed, because a driver it
could not see might still be at work. The claim is how a driver is seen: once
it has expired there is none, and while it is fresh there is one, however long
the restart takes.

Seen on a MachineConfig rollout: the operator rolled the API Deployment after
a worker hosting FoundationDB rebooted, the pod restarting a storage node went
with it, and the rollout stood still for 20 minutes with the node's claim
17 minutes past a 3-minute lifetime.
"""
import datetime
from unittest.mock import MagicMock

import pytest

import simplyblock_core.services.tasks_runner_restart as restart_runner
from simplyblock_core import constants
from simplyblock_core import db_controller as db_module
from simplyblock_core.models.storage_node import StorageNode

EXPIRED = constants.RESTART_CLAIM_TTL_SEC + 60
FRESH = 5


def _node(status=StorageNode.STATUS_RESTARTING, claim_owner="", claim_age_sec=None, claim_ts=None):
    node = StorageNode()
    node.uuid = "node-1"
    node.cluster_id = "cl-1"
    node.status = status
    node.restart_claim_owner = claim_owner
    if claim_age_sec is not None:
        node.restart_claim_ts = str(
            datetime.datetime.now(datetime.UTC) - datetime.timedelta(seconds=claim_age_sec))
    if claim_ts is not None:
        node.restart_claim_ts = claim_ts
    return node


@pytest.fixture
def watchdog(monkeypatch):
    """Run the watchdog over one node; returns (run, reset)."""
    reset = MagicMock()
    state = {}

    def run(node, *, seen_for=None, pod=True, task_owns=False):
        db = MagicMock()
        db.get_storage_nodes_by_cluster_id.return_value = [node]
        db.get_storage_node_by_id.return_value = node
        monkeypatch.setattr(restart_runner, "db", db)
        monkeypatch.setattr(restart_runner, "_validate_no_task_node_restart",
                            lambda cluster_id, node_id: not task_owns)
        monkeypatch.setattr(restart_runner, "_spdk_pod_exists", lambda n: pod)
        monkeypatch.setattr(restart_runner, "_reset_if_transient", reset)
        monkeypatch.setattr(restart_runner.tasks_controller, "add_node_to_auto_restart", MagicMock())
        state.clear()
        if seen_for is not None:
            state[node.get_id()] = restart_runner.time.time() - seen_for
        monkeypatch.setattr(restart_runner, "_transitional_first_seen", state)
        restart_runner._watchdog_orphaned_transitional_nodes("cl-1")

    return run, reset


def test_a_restart_whose_driver_is_gone_is_reset_when_it_is_seen(watchdog):
    run, reset = watchdog
    run(_node(claim_owner="webappapi-76nzl:1:90c70d3c", claim_age_sec=EXPIRED))
    reset.assert_called_once_with("node-1")


def test_a_restart_whose_driver_is_alive_is_left_alone_however_long_it_takes(watchdog):
    """The flat grace reset a restart that was still being driven once it had
    run for 20 minutes."""
    run, reset = watchdog
    run(_node(claim_owner="webappapi-abcde:1:11111111", claim_age_sec=FRESH),
        seen_for=restart_runner.ORPHANED_STATE_GRACE_SEC + 60)
    reset.assert_not_called()


def test_a_restart_under_no_claim_keeps_the_grace_it_had(watchdog):
    """A node put in_restart by something that claims nothing is not known to
    be orphaned, so it waits as before."""
    run, reset = watchdog
    run(_node())
    reset.assert_not_called()
    run(_node(), seen_for=restart_runner.ORPHANED_STATE_GRACE_SEC + 60)
    reset.assert_called_once_with("node-1")


def test_a_claim_that_cannot_be_read_is_not_an_expired_one(watchdog):
    run, reset = watchdog
    run(_node(claim_owner="webappapi-76nzl:1:90c70d3c", claim_ts="not a time"))
    reset.assert_not_called()


def test_a_shutdown_keeps_the_grace_it_had(watchdog):
    """A shutdown takes no claim; one left on the node by an earlier restart
    says nothing about it."""
    run, reset = watchdog
    run(_node(status=StorageNode.STATUS_IN_SHUTDOWN,
              claim_owner="webappapi-76nzl:1:90c70d3c", claim_age_sec=EXPIRED))
    reset.assert_not_called()


def test_a_restart_a_task_owns_is_the_tasks(watchdog):
    run, reset = watchdog
    run(_node(claim_owner="webappapi-76nzl:1:90c70d3c", claim_age_sec=EXPIRED), task_owns=True)
    reset.assert_not_called()


def test_an_expired_claim_is_one_with_an_owner_past_its_lifetime():
    assert db_module.restart_claim_expired(_node(claim_owner="a:1:aa", claim_age_sec=EXPIRED))
    assert not db_module.restart_claim_expired(_node(claim_owner="a:1:aa", claim_age_sec=FRESH))
    assert not db_module.restart_claim_expired(_node())
    assert not db_module.restart_claim_expired(_node(claim_owner="a:1:aa", claim_ts="not a time"))
    assert not db_module.restart_claim_expired(_node(claim_owner="a:1:aa"))
