"""A control plane that has no site remembers that for a while.

``local_site`` kept the site it found and nothing else, so the answer "none"
was looked up again on every call. On Kubernetes without a stretched control
plane that is the answer every time: no site is handed in, and a MgmtNode
record named after a pod does not exist. Every task runner asks on every cycle,
which was a FoundationDB read and a DEBUG line "no MgmtNode record for host
simplyblock-tasks-..." each time, enough to bury the rest of a runner's log.
"""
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


def test_a_record_without_a_site_is_remembered_as_no_site(lookups):
    """The record exists and names no site: that is an answer too."""
    db, _ = lookups
    db.site = ""
    db.get_mgmt_node_by_hostname.side_effect = None
    db.get_mgmt_node_by_hostname.return_value = MagicMock(site="")
    for _ in range(5):
        assert cpc.local_site() == ""
    assert db.get_mgmt_node_by_hostname.call_count == 1
