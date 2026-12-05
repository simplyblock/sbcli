"""A control plane that has no site remembers that for a while.

``local_site`` kept the site it found and nothing else, so the answer "none"
was looked up again on every call. On Kubernetes without a stretched control
plane that is the answer every time: no site is handed in, and a MgmtNode
record named after a pod does not exist. Every task runner asks on every cycle,
which was a FoundationDB read and a DEBUG line "no MgmtNode record for host
simplyblock-tasks-..." each time, enough to bury the rest of a runner's log.
"""
import logging
from unittest.mock import MagicMock

import pytest

from simplyblock_core import constants
from simplyblock_core.controllers import control_plane_controller as cpc


@pytest.fixture
def lookups(monkeypatch):
    """A database with no MgmtNode record until ``db.site`` is set, and a
    clock the test moves. Returns (db, clock)."""
    monkeypatch.delenv(constants.CONTROL_PLANE_SITE_ENV, raising=False)
    monkeypatch.delenv(constants.CONTROL_PLANE_NODE_HOSTNAME_ENV, raising=False)
    monkeypatch.setattr(cpc, "local_host", lambda: "simplyblock-tasks-55bdc9cffb-jqdxv")
    db = MagicMock()
    db.site = None

    def by_hostname(name):
        if db.site is None:
            raise KeyError(f"No management node found for hostname {name}")
        node = MagicMock()
        node.site = db.site
        return node

    db.get_mgmt_node_by_hostname.side_effect = by_hostname
    monkeypatch.setattr(cpc, "DBController", lambda: db)
    clock = {"now": 1000.0}
    monkeypatch.setattr(cpc.time, "monotonic", lambda: clock["now"])
    cpc.reset_identity_cache()
    yield db, clock
    cpc.reset_identity_cache()


def test_no_site_is_looked_up_once_and_not_on_every_call(lookups):
    db, _ = lookups
    for _ in range(50):
        assert cpc.local_site() == ""
    assert db.get_mgmt_node_by_hostname.call_count == 1


def test_no_site_is_looked_up_again_after_a_while(lookups):
    """A Docker management node can be given its site after it started."""
    db, clock = lookups
    assert cpc.local_site() == ""
    db.site = "site-a"
    assert cpc.local_site() == "", "the answer changed inside the time it is remembered for"
    clock["now"] += cpc.NO_SITE_CACHE_SEC + 1
    assert cpc.local_site() == "site-a"


def test_a_site_that_was_found_is_kept(lookups):
    db, clock = lookups
    db.site = "site-a"
    assert cpc.local_site() == "site-a"
    clock["now"] += 10 * cpc.NO_SITE_CACHE_SEC
    db.site = None
    assert cpc.local_site() == "site-a"
    assert db.get_mgmt_node_by_hostname.call_count == 1


def test_the_site_handed_in_is_not_looked_up(lookups, monkeypatch):
    db, _ = lookups
    monkeypatch.setenv(constants.CONTROL_PLANE_SITE_ENV, "site-b")
    assert cpc.local_site() == "site-b"
    db.get_mgmt_node_by_hostname.assert_not_called()


def test_a_lookup_that_failed_is_not_remembered_as_no_site(lookups):
    """A FoundationDB error is not the answer "there is no such record". On a
    stretched control plane "no site" means "never leads", so an outage of one
    read must not be kept as that for a minute: the next call asks again."""
    db, _ = lookups
    db.site = "site-a"
    answers = db.get_mgmt_node_by_hostname.side_effect
    db.get_mgmt_node_by_hostname.side_effect = RuntimeError("FoundationDB: transaction timed out")
    assert cpc.local_site() == ""
    db.get_mgmt_node_by_hostname.side_effect = answers
    assert cpc.local_site() == "site-a"


def test_one_failed_lookup_among_the_candidates_is_not_remembered(lookups, monkeypatch):
    """Two names are tried. One answering "no record" does not make the other
    one's error an answer."""
    db, _ = lookups
    monkeypatch.setenv(constants.CONTROL_PLANE_NODE_HOSTNAME_ENV, "mgmt-1")
    db.site = "site-a"
    answers = db.get_mgmt_node_by_hostname.side_effect

    def no_record_then_error(name):
        if name == "mgmt-1":
            raise RuntimeError("FoundationDB: transaction timed out")
        raise KeyError(f"No management node found for hostname {name}")

    db.get_mgmt_node_by_hostname.side_effect = no_record_then_error
    assert cpc.local_site() == ""
    db.get_mgmt_node_by_hostname.side_effect = answers
    assert cpc.local_site() == "site-a"


def _failures_logged(caplog, level):
    return [r for r in caplog.records
            if r.levelno == level and "MgmtNode lookup for host" in r.getMessage()]


def test_a_lookup_that_keeps_failing_warns_once_and_not_on_every_call(lookups, caplog):
    """Two MgmtNode records under one hostname fail every lookup, and a failed
    lookup is asked again on every call: about once a second in every process.
    The fault is warned of, and then said at DEBUG until a while has passed."""
    db, clock = lookups
    db.get_mgmt_node_by_hostname.side_effect = ValueError("Expected at most one item, got 2")
    with caplog.at_level(logging.DEBUG):
        for _ in range(50):
            assert cpc.local_site() == ""
            clock["now"] += 1
    assert db.get_mgmt_node_by_hostname.call_count == 50, "a failed lookup is still not remembered"
    assert len(_failures_logged(caplog, logging.WARNING)) == 1
    assert len(_failures_logged(caplog, logging.DEBUG)) == 49
    assert "Expected at most one item, got 2" in _failures_logged(caplog, logging.DEBUG)[-1].getMessage()


def test_a_lookup_that_still_fails_after_a_while_warns_again(lookups, caplog):
    db, clock = lookups
    db.get_mgmt_node_by_hostname.side_effect = ValueError("Expected at most one item, got 2")
    with caplog.at_level(logging.DEBUG):
        assert cpc.local_site() == ""
        clock["now"] += cpc.LOOKUP_FAILURE_WARN_SEC - 1
        assert cpc.local_site() == ""
        assert len(_failures_logged(caplog, logging.WARNING)) == 1
        clock["now"] += 1
        assert cpc.local_site() == ""
    assert len(_failures_logged(caplog, logging.WARNING)) == 2


def test_another_kind_of_failure_warns_at_once(lookups, caplog):
    """The warning of one fault does not quieten the first sight of another."""
    db, clock = lookups
    db.get_mgmt_node_by_hostname.side_effect = ValueError("Expected at most one item, got 2")
    with caplog.at_level(logging.DEBUG):
        assert cpc.local_site() == ""
        clock["now"] += 1
        db.get_mgmt_node_by_hostname.side_effect = RuntimeError("FoundationDB: transaction timed out")
        assert cpc.local_site() == ""
    warnings = _failures_logged(caplog, logging.WARNING)
    assert len(warnings) == 2
    assert "transaction timed out" in warnings[-1].getMessage()


def test_a_record_without_a_site_is_remembered_as_no_site(lookups):
    """The record exists and names no site: that is an answer too."""
    db, _ = lookups
    db.site = ""
    db.get_mgmt_node_by_hostname.side_effect = None
    db.get_mgmt_node_by_hostname.return_value = MagicMock(site="")
    for _ in range(5):
        assert cpc.local_site() == ""
    assert db.get_mgmt_node_by_hostname.call_count == 1
