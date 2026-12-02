"""The watchdog for orphaned restarts reads the restart claim.

A restart's driver heartbeats a claim on the node while it runs. A driver that
dies mid-restart, an API pod replaced by a rollout of its Deployment, leaves
the node in_restart under a claim nobody refreshes. The watchdog waited a
flat 20 minutes for such a node when its SPDK pod existed, because a driver it
could not see might still be at work. The claim is how a driver is seen: once
it has expired there is none, and while it is fresh there is one.

Two things make a claim look expired while its driver is alive, and neither
may cost a running restart its SPDK. The restart wrote the node back whole,
from the copy it read when it began, and put the claim's timestamp back to
that moment with every such write. And a driver whose heartbeat was held up,
by a FoundationDB stall that held up the watchdog too, is one heartbeat late
when the watchdog reads again. So the claim's fields are the stored ones on a
whole-node write, and an expired claim is acted on once it has stayed expired
for longer than a heartbeat takes to arrive.

Seen on a MachineConfig rollout: the operator rolled the API Deployment after
a worker hosting FoundationDB rebooted, the pod restarting a storage node went
with it, and the rollout stood still for 20 minutes with the node's claim
17 minutes past a 3-minute lifetime.
"""
import datetime
import json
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

    def run(node, *, seen_for=None, expired_for=None, pod=True, task_owns=False):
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
        expired = {}
        if expired_for is not None:
            expired[node.get_id()] = restart_runner.time.time() - expired_for
        monkeypatch.setattr(restart_runner, "_claim_expired_first_seen", expired)
        restart_runner._watchdog_orphaned_transitional_nodes("cl-1")

    return run, reset


def test_a_restart_whose_driver_is_gone_is_reset_once_its_claim_has_stayed_expired(watchdog):
    run, reset = watchdog
    orphan = _node(claim_owner="webappapi-76nzl:1:90c70d3c", claim_age_sec=EXPIRED)
    run(orphan)
    reset.assert_not_called()
    run(orphan, expired_for=restart_runner.EXPIRED_CLAIM_CONFIRM_SEC + 1)
    reset.assert_called_once_with("node-1", only_if_claim_expired=True)


def test_a_claim_refreshed_after_it_was_seen_expired_starts_over(watchdog):
    """A heartbeat that was late, not a driver that is gone."""
    run, reset = watchdog
    run(_node(claim_owner="webappapi-abcde:1:11111111", claim_age_sec=FRESH),
        expired_for=restart_runner.EXPIRED_CLAIM_CONFIRM_SEC + 1)
    reset.assert_not_called()
    assert restart_runner._claim_expired_first_seen == {}


def test_a_restart_whose_driver_is_alive_is_left_alone_past_the_flat_grace(watchdog):
    """The flat grace reset a restart that was still being driven once it had
    run for 20 minutes."""
    run, reset = watchdog
    run(_node(claim_owner="webappapi-abcde:1:11111111", claim_age_sec=FRESH),
        seen_for=restart_runner.ORPHANED_STATE_GRACE_SEC + 60)
    reset.assert_not_called()


def test_a_restart_whose_driver_never_finishes_is_reset_in_the_end(watchdog):
    """The heartbeat is a thread of its own: a driver that hangs keeps its
    claim fresh for as long as its process lives."""
    run, reset = watchdog
    run(_node(claim_owner="webappapi-abcde:1:11111111", claim_age_sec=FRESH),
        seen_for=restart_runner.CLAIMED_STATE_GRACE_SEC + 60)
    reset.assert_called_once_with("node-1")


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
    run(_node(claim_owner="webappapi-76nzl:1:90c70d3c", claim_ts="not a time"),
        expired_for=restart_runner.EXPIRED_CLAIM_CONFIRM_SEC + 1)
    reset.assert_not_called()


def test_a_shutdown_keeps_the_grace_it_had(watchdog):
    """A shutdown takes no claim; one left on the node by an earlier restart
    says nothing about it."""
    run, reset = watchdog
    run(_node(status=StorageNode.STATUS_IN_SHUTDOWN,
              claim_owner="webappapi-76nzl:1:90c70d3c", claim_age_sec=EXPIRED),
        expired_for=restart_runner.EXPIRED_CLAIM_CONFIRM_SEC + 1)
    reset.assert_not_called()


def test_a_restart_a_task_owns_is_the_tasks(watchdog):
    run, reset = watchdog
    run(_node(claim_owner="webappapi-76nzl:1:90c70d3c", claim_age_sec=EXPIRED), task_owns=True,
        expired_for=restart_runner.EXPIRED_CLAIM_CONFIRM_SEC + 1)
    reset.assert_not_called()


def test_an_expired_claim_is_one_with_an_owner_past_its_lifetime():
    assert db_module.restart_claim_expired(_node(claim_owner="a:1:aa", claim_age_sec=EXPIRED))
    assert not db_module.restart_claim_expired(_node(claim_owner="a:1:aa", claim_age_sec=FRESH))
    assert not db_module.restart_claim_expired(_node())
    assert not db_module.restart_claim_expired(_node(claim_owner="a:1:aa", claim_ts="not a time"))
    assert not db_module.restart_claim_expired(_node(claim_owner="a:1:aa"))


def _reset(monkeypatch, node):
    db = MagicMock()
    db.get_storage_node_by_id.return_value = node
    killed = MagicMock(return_value=True)
    set_status = MagicMock()
    monkeypatch.setattr(restart_runner, "db", db)
    monkeypatch.setattr(restart_runner, "_ensure_spdk_killed", killed)
    monkeypatch.setattr(restart_runner.storage_node_ops, "set_node_status", set_status)
    return killed, set_status


def test_a_claim_taken_over_before_the_reset_keeps_its_spdk(monkeypatch):
    """The watchdog read an expired claim; a restart was asked for again and
    took the claim over before the watchdog got to the node."""
    killed, set_status = _reset(
        monkeypatch, _node(claim_owner="webappapi-new:1:22222222", claim_age_sec=FRESH))
    restart_runner._reset_if_transient("node-1", only_if_claim_expired=True)
    killed.assert_not_called()
    set_status.assert_not_called()


def test_a_claim_still_expired_at_the_reset_is_reset(monkeypatch):
    killed, set_status = _reset(
        monkeypatch, _node(claim_owner="webappapi-76nzl:1:90c70d3c", claim_age_sec=EXPIRED))
    restart_runner._reset_if_transient("node-1", only_if_claim_expired=True)
    killed.assert_called_once()
    set_status.assert_called_once()


def _stored(owner, ts):
    return {"uuid": "node-1", "restart_claim_owner": owner, "restart_claim_ts": ts, "nvme_devices": []}


def test_a_whole_node_write_keeps_the_claim_that_is_stored():
    """The restart writes the node back from the copy it read when it began."""
    stale = json.dumps(_stored("webappapi-abcde:1:11111111", "2026-12-01 18:00:00+00:00")).encode()
    merged = json.loads(StorageNode.merge_on_full_write(
        _stored("webappapi-abcde:1:11111111", "2026-12-01 18:04:30+00:00"), stale))
    assert merged["restart_claim_ts"] == "2026-12-01 18:04:30+00:00"


def test_a_whole_node_write_does_not_bring_back_a_released_claim():
    stale = json.dumps(_stored("webappapi-abcde:1:11111111", "2026-12-01 18:00:00+00:00")).encode()
    merged = json.loads(StorageNode.merge_on_full_write(_stored("", ""), stale))
    assert (merged["restart_claim_owner"], merged["restart_claim_ts"]) == ("", "")


def test_every_storage_node_is_written_against_its_stored_claim():
    assert _node().needs_full_write_merge()


@pytest.mark.parametrize("stored", [b"", b"not a record", b"[1, 2]", b"\0"])
def test_a_stored_value_that_is_not_a_record_does_not_stop_the_write(stored):
    from simplyblock_core.models.base_model import BaseModel

    class _Tr(dict):
        def set(self, key, value):
            self[key] = value

    tr = _Tr({b"k": stored})
    node = _node(claim_owner="webappapi-abcde:1:11111111", claim_age_sec=FRESH)
    value = json.dumps(node.to_dict(unwrap_secrets=True)).encode()
    BaseModel._write_tx(tr, b"k", value, StorageNode, node, [], None, None)
    assert tr[b"k"] == value
