"""The cluster-status runner tells a failed sbctl run from sbctl's own log.

sbctl writes its log to stderr, so a node check that passed every probe still
leaves INFO lines there. Logging any stderr as an error put an empty-looking
"Error for node <id>:" in the log for every node every five minutes (realbed
2026-11-30, both sites), and made the list fetches give up on output that was
only a log line.
"""
import logging
import subprocess

from simplyblock_core.services import tasks_cluster_status as status


def _run(returncode=0, stdout="", stderr=""):
    return subprocess.CompletedProcess(args="sbctl", returncode=returncode,
                                       stdout=stdout, stderr=stderr)


def test_info_lines_on_stderr_are_not_an_error(caplog):
    result = _run(stderr="INFO: Check: ping mgmt ip 10.70.3.21 ... True\n"
                         "INFO: Check: node API 10.70.3.21:5000 ... True\n")

    with caplog.at_level(logging.DEBUG):
        assert status.succeeded(result, "Check of node n1") is True

    assert not [r for r in caplog.records if r.levelno >= logging.ERROR]


def test_an_error_line_fails_the_run_and_is_reported_alone(caplog):
    result = _run(stderr="INFO: Check: ping mgmt ip 10.70.3.21 ... True\n"
                         "ERROR: Check: node RPC 10.70.3.21:4420 ... False\n")

    assert status.succeeded(result, "Check of node n1") is False

    errors = [r.getMessage() for r in caplog.records if r.levelno >= logging.ERROR]
    assert len(errors) == 1
    assert "node RPC" in errors[0]
    assert "ping mgmt ip" not in errors[0]


def test_a_non_zero_exit_fails_the_run(caplog):
    result = _run(returncode=1, stderr="Traceback (most recent call last): ...")

    assert status.succeeded(result, "Fetching the cluster list") is False

    assert any("exit 1" in r.getMessage() for r in caplog.records if r.levelno >= logging.ERROR)


def test_the_node_list_survives_a_log_line_on_stderr(monkeypatch):
    monkeypatch.setattr(status, "execute_command", lambda command: _run(
        stdout='[{"UUID": "n1"}, {"UUID": "n2"}]',
        stderr="INFO: listing storage nodes\n"))

    assert status.get_storage_node_ids("c1") == ["n1", "n2"]
