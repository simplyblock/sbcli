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

Three more things may not cost a running restart its SPDK or its status. The
claim's age is the driver host's clock read against the watchdog host's, so
two clocks apart by more than the claim's lifetime make every claim read
expired: a claim is acted on once its timestamp has stopped advancing, which
no clock difference makes a live driver's do. A restart asked for again takes
an expired claim over, and the reset takes tens of seconds to confirm the SPDK
down: the watchdog takes the claim itself first, in the one transaction that
finds it unchanged, so the restart that comes meanwhile is refused as it is by
any live driver. And a claim that is refreshed is a process that is alive: a
restart that runs for long under one is reported and left to its driver.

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

    def run(node, *, seen_for=None, expired_for=None, expired_claim=None, pod=True, task_owns=False):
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
            expired[node.get_id()] = (
                expired_claim or (node.restart_claim_owner, node.restart_claim_ts),
                restart_runner.time.time() - expired_for)
        monkeypatch.setattr(restart_runner, "_claim_expired_first_seen", expired)
        restart_runner._watchdog_orphaned_transitional_nodes("cl-1")

    return run, reset


def test_a_restart_whose_driver_is_gone_is_reset_once_its_claim_has_stayed_expired(watchdog):
    run, reset = watchdog
    orphan = _node(claim_owner="webappapi-76nzl:1:90c70d3c", claim_age_sec=EXPIRED)
    run(orphan)
    reset.assert_not_called()
    run(orphan, expired_for=restart_runner.EXPIRED_CLAIM_CONFIRM_SEC - 1)
    reset.assert_not_called()
    run(orphan, expired_for=restart_runner.EXPIRED_CLAIM_CONFIRM_SEC + 1)
    reset.assert_called_once_with(
        "node-1", expired_claim=(orphan.restart_claim_owner, orphan.restart_claim_ts))


def test_a_claim_that_reads_expired_but_advances_is_a_live_drivers(watchdog):
    """The driver's host and the watchdog's are more than the claim's lifetime
    apart: every claim reads expired, and a live driver's still moves on with
    every heartbeat."""
    run, reset = watchdog
    owner = "webappapi-abcde:1:11111111"
    refreshed = _node(claim_owner=owner, claim_age_sec=EXPIRED)
    run(refreshed, expired_for=restart_runner.EXPIRED_CLAIM_CONFIRM_SEC + 1,
        expired_claim=(owner, "2026-12-01 18:00:00+00:00"))
    reset.assert_not_called()
    claim, _since = restart_runner._claim_expired_first_seen["node-1"]
    assert claim == (owner, refreshed.restart_claim_ts)


def test_a_claim_taken_over_while_it_read_expired_starts_over(watchdog):
    run, reset = watchdog
    taken_over = _node(claim_owner="webappapi-new:1:22222222", claim_age_sec=EXPIRED)
    run(taken_over, expired_for=restart_runner.EXPIRED_CLAIM_CONFIRM_SEC + 1,
        expired_claim=("webappapi-76nzl:1:90c70d3c", taken_over.restart_claim_ts))
    reset.assert_not_called()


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


def test_a_long_restart_whose_driver_is_alive_is_reported_and_left_to_it(watchdog, caplog):
    """A claim that is refreshed is a process that is alive. An lvstore that
    loads slowly takes a restart past an hour, and resetting it there killed
    the SPDK of a driver that then wrote its failure over the watchdog's new
    restart."""
    run, reset = watchdog
    with caplog.at_level("ERROR", logger=restart_runner.logger.name):
        run(_node(claim_owner="webappapi-abcde:1:11111111", claim_age_sec=FRESH),
            seen_for=restart_runner.CLAIMED_STATE_GRACE_SEC + 60)
    reset.assert_not_called()
    assert "still refreshes" in caplog.text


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


class _Claims:
    """The node's claim as the database holds it: replaced only by the caller
    that names the claim it replaces, as the transaction does."""

    def __init__(self, node):
        self.node = node
        self.history = [(node.restart_claim_owner, node.restart_claim_ts)]

    def get_storage_node_by_id(self, _node_id):
        return self.node

    def replace_node_restart_claim(self, _node_id, held, by):
        if (self.node.restart_claim_owner, self.node.restart_claim_ts) != tuple(held):
            return False
        self.node.restart_claim_owner, self.node.restart_claim_ts = by
        self.history.append(tuple(by))
        return True

    def release_node_restart_claim(self, _node_id, owner):
        if self.node.restart_claim_owner != owner:
            return False
        self.node.restart_claim_owner, self.node.restart_claim_ts = "", ""
        self.history.append(("", ""))
        return True


def _reset(monkeypatch, node, killed=True):
    claims = _Claims(node)
    kill = MagicMock(return_value=killed)
    set_status = MagicMock()
    monkeypatch.setattr(restart_runner, "db", claims)
    monkeypatch.setattr(restart_runner, "_ensure_spdk_killed", kill)
    monkeypatch.setattr(restart_runner.storage_node_ops, "set_node_status", set_status)
    return kill, set_status, claims


OLD = ("webappapi-76nzl:1:90c70d3c", "2026-12-01 18:00:00+00:00")


def test_a_claim_taken_over_before_the_reset_keeps_its_spdk(monkeypatch):
    """The watchdog read an expired claim; a restart was asked for again and
    took the claim over before the watchdog got to the node."""
    kill, set_status, claims = _reset(
        monkeypatch, _node(claim_owner="webappapi-new:1:22222222", claim_age_sec=FRESH))
    restart_runner._reset_if_transient("node-1", expired_claim=OLD)
    kill.assert_not_called()
    set_status.assert_not_called()
    assert len(claims.history) == 1, "the watchdog touched a claim that was not the one it read"


def test_a_claim_refreshed_before_the_reset_keeps_its_spdk(monkeypatch):
    kill, set_status, _claims = _reset(
        monkeypatch, _node(claim_owner=OLD[0], claim_ts="2026-12-01 18:04:30+00:00"))
    restart_runner._reset_if_transient("node-1", expired_claim=OLD)
    kill.assert_not_called()
    set_status.assert_not_called()


def test_the_reset_holds_the_claim_while_it_takes_the_spdk_down(monkeypatch):
    """Confirming the SPDK down takes tens of seconds. A restart asked for in
    that time took the expired claim over and lost its SPDK, or its status, to
    the reset. It now finds a live claim, as under any driver."""
    node = _node(claim_owner=OLD[0], claim_ts=OLD[1])
    kill, set_status, claims = _reset(monkeypatch, node)
    during = []
    kill.side_effect = lambda _node: during.append(
        (node.restart_claim_owner, db_module.restart_claim_active(node))) or True

    restart_runner._reset_if_transient("node-1", expired_claim=OLD)

    (held_by, active), = during
    assert held_by != OLD[0] and active == held_by, "the SPDK was taken down under no live claim"
    set_status.assert_called_once_with(
        "node-1", StorageNode.STATUS_OFFLINE, caused_by="restart_cleanup", claim_owner=held_by)
    assert claims.history[-1] == ("", ""), "the node was left under the watchdog's claim"


def test_a_reset_that_cannot_confirm_the_spdk_down_gives_the_claim_back(monkeypatch):
    """The node stays as it was found, to be tried again on the next pass."""
    node = _node(claim_owner=OLD[0], claim_ts=OLD[1])
    _kill, set_status, _claims = _reset(monkeypatch, node, killed=False)
    restart_runner._reset_if_transient("node-1", expired_claim=OLD)
    set_status.assert_not_called()
    assert (node.restart_claim_owner, node.restart_claim_ts) == OLD


def test_a_reset_under_no_claim_takes_none(monkeypatch):
    kill, set_status, claims = _reset(monkeypatch, _node(status=StorageNode.STATUS_IN_SHUTDOWN))
    restart_runner._reset_if_transient("node-1")
    kill.assert_called_once()
    set_status.assert_called_once_with("node-1", StorageNode.STATUS_OFFLINE, caused_by="restart_cleanup")
    assert len(claims.history) == 1


def _status_write(monkeypatch, node, **kwargs):
    from simplyblock_core import storage_node_ops

    db = MagicMock()
    db.get_storage_node_by_id.return_value = node
    db.atomic_update.side_effect = lambda stored, mutate: (mutate(stored), stored)[1]
    monkeypatch.setattr(storage_node_ops, "DBController", lambda: db)
    monkeypatch.setattr(storage_node_ops, "storage_events", MagicMock())
    monkeypatch.setattr(storage_node_ops, "distr_controller", MagicMock())
    return storage_node_ops.set_node_status(
        "node-1", StorageNode.STATUS_OFFLINE, caused_by="restart_cleanup", **kwargs)


def test_a_status_written_for_a_claim_is_refused_once_the_claim_is_anothers(monkeypatch):
    """Read and written in one transaction: a claim taken over since does not
    lose the status its driver works under."""
    node = _node(claim_owner="webappapi-new:1:22222222", claim_age_sec=FRESH)
    assert _status_write(monkeypatch, node, claim_owner="tasks-runner:1:33333333") is False
    assert node.status == StorageNode.STATUS_RESTARTING


def test_a_status_written_for_the_claim_that_is_held_is_written(monkeypatch):
    node = _node(claim_owner="tasks-runner:1:33333333", claim_age_sec=FRESH)
    assert _status_write(monkeypatch, node, claim_owner="tasks-runner:1:33333333")
    assert node.status == StorageNode.STATUS_OFFLINE


def test_a_claim_is_replaced_only_where_it_is_the_one_named():
    controller = db_module.DBController.__new__(db_module.DBController)
    node = _node(claim_owner=OLD[0], claim_ts=OLD[1])
    controller.get_storage_node_by_id = lambda _node_id: node
    controller.atomic_update = lambda stored, mutate: (mutate(stored), stored)[1]

    assert not controller.replace_node_restart_claim("node-1", ("another:1:aa", OLD[1]), ("w:1:bb", "now"))
    assert not controller.replace_node_restart_claim("node-1", (OLD[0], "later"), ("w:1:bb", "now"))
    assert (node.restart_claim_owner, node.restart_claim_ts) == OLD
    assert controller.replace_node_restart_claim("node-1", OLD, ("w:1:bb", "now"))
    assert (node.restart_claim_owner, node.restart_claim_ts) == ("w:1:bb", "now")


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
