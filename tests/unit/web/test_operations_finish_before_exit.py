"""An operation the API started is finished before the API exits.

A storage node's shutdown and restart, and a cluster's start, shutdown,
activation and expansion, answer 202 and run on a thread of the API process.
The server re-raises SIGTERM once it has closed its connections, which ends
the process and the thread with it, so an API pod that was replaced left the
operation where it stood: a node in_restart under a restart claim nobody
refreshed, and its peers unable to restart beside it.

A pod is replaced whenever its Deployment rolls, and the operator rolls the
management API when the FoundationDB coordinators move, which a worker
hosting FoundationDB does to them when it reboots. The storage node of that
worker is restarted a few seconds later (2026-12-01, a MachineConfig rollout:
the claim of the node being restarted was last refreshed 8 seconds after the
roll began, on every such worker).
"""
import ast
import threading
import time
from pathlib import Path

import pytest
from fastapi import FastAPI
from fastapi.testclient import TestClient

from simplyblock_web import operations

API = Path(operations.__file__).parent / "api"


@pytest.fixture(autouse=True)
def nothing_in_flight():
    assert operations.wait(5) == [], "an operation of an earlier test is still running"
    yield
    assert operations.wait(5) == []


def test_an_operation_runs_with_what_it_was_given():
    seen = []
    operations.start(lambda a, b=None: seen.append((a, b)), args=("node-1",), kwargs={"b": True})
    assert operations.wait(5) == []
    assert seen == [("node-1", True)]


def test_waiting_returns_when_the_operation_has_finished():
    release, finished = threading.Event(), threading.Event()

    def restart():
        release.wait(5)
        finished.set()

    operations.start(restart, name="restart node-1")
    threading.Timer(0.2, release.set).start()
    began = time.monotonic()
    assert operations.wait(5) == []
    assert finished.is_set(), "the wait returned with the operation still running"
    assert time.monotonic() - began < 4, "the wait lasted its whole time for an operation that had finished"


def test_an_operation_that_outlasts_the_wait_is_named():
    release = threading.Event()
    operations.start(lambda: release.wait(5), name="restart node-1")
    try:
        assert operations.wait(0.1) == ["restart node-1"]
    finally:
        release.set()


def test_an_operation_that_has_finished_is_forgotten():
    for _ in range(20):
        operations.start(lambda: None)
    assert operations.wait(5) == []
    assert operations.in_flight() == []


def test_an_operation_that_raises_is_over_and_does_not_end_the_api():
    def fails():
        raise RuntimeError("the node did not answer")

    operations.start(fails, name="restart node-1")
    assert operations.wait(5) == []


def test_the_api_waits_for_its_operations_when_it_stops():
    """The lifespan's shutdown runs before the server re-raises the signal."""
    app = FastAPI(lifespan=operations.lifespan(wait_seconds=5))
    release, finished = threading.Event(), threading.Event()

    def restart():
        release.wait(5)
        finished.set()

    with TestClient(app):
        operations.start(restart, name="restart node-1")
        threading.Timer(0.2, release.set).start()
    assert finished.is_set(), "the API stopped with a node's restart still running"


def test_the_application_is_built_with_that_lifespan():
    source = (API.parent / "app.py").read_text(encoding="utf-8")
    assert "lifespan=operations.lifespan(" in source


def test_every_operation_the_api_answers_202_for_is_started_through_it():
    """A thread started beside it is one the exit does not wait for."""
    bare = []
    for path in sorted(API.rglob("*.py")):
        if "internal" in path.parts:
            continue  # the node agent's own threads, which belong to its host
        tree = ast.parse(path.read_text(encoding="utf-8"))
        for node in ast.walk(tree):
            if isinstance(node, ast.Call):
                name = getattr(node.func, "attr", getattr(node.func, "id", ""))
                if name == "Thread":
                    bare.append(f"{path.relative_to(API)}:{node.lineno}")
    assert bare == []
