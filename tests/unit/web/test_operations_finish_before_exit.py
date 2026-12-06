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
import logging
import re
import threading
import time
from pathlib import Path
from unittest.mock import MagicMock, patch

import pytest
from fastapi import FastAPI
from fastapi.testclient import TestClient

from simplyblock_web import operations
from simplyblock_web.settings import Settings as WebSettings

API = Path(operations.__file__).parent / "api"


@pytest.fixture(autouse=True)
def nothing_in_flight():
    assert operations.wait(5) == [], "an operation of an earlier test is still running"
    # A test that stopped an application leaves the process stopping, as the
    # real one is from then on.
    operations._stopping.clear()
    yield
    assert operations.wait(5) == []
    operations._stopping.clear()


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


def test_an_operation_that_raises_is_logged_with_its_name(caplog):
    """The request was answered 202 long ago. Left to the interpreter, the
    failure is a traceback under the thread's name on stderr, in no log."""
    def fails():
        raise RuntimeError("the node did not answer")

    with caplog.at_level(logging.ERROR, logger=operations.logger.name):
        operations.start(fails, name="restart node-1")
        assert operations.wait(5) == []
    failures = [r for r in caplog.records if r.name == operations.logger.name and r.levelno == logging.ERROR]
    assert len(failures) == 1
    assert "restart node-1" in failures[0].getMessage()
    assert failures[0].exc_info is not None and failures[0].exc_info[0] is RuntimeError
    assert "the node did not answer" in str(failures[0].exc_info[1])


def test_an_operation_that_raises_is_not_reported_a_second_time_by_the_interpreter(monkeypatch):
    unhandled = []
    monkeypatch.setattr(threading, "excepthook", unhandled.append)

    def fails():
        raise RuntimeError("the node did not answer")

    operations.start(fails, name="restart node-1")
    assert operations.wait(5) == []
    assert unhandled == []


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


def _api_sources() -> list[Path]:
    # internal: the node agent's own threads, which belong to its host
    return [path for path in sorted(API.rglob("*.py")) if "internal" not in path.parts]


def _is_operations_start(node: ast.AST) -> bool:
    return (isinstance(node, ast.Attribute) and node.attr == "start"
            and isinstance(node.value, ast.Name) and node.value.id == "operations")


def _answers_202(route: ast.FunctionDef) -> bool:
    """A v2 route declares or builds ``status_code=202``; a v1 route returns
    ``(body, 202)``."""
    for node in ast.walk(route):
        if isinstance(node, ast.keyword) and node.arg == "status_code" \
                and isinstance(node.value, ast.Constant) and node.value.value == 202:
            return True
        if isinstance(node, ast.Return) and isinstance(node.value, ast.Tuple) \
                and isinstance(node.value.elts[-1], ast.Constant) and node.value.elts[-1].value == 202:
            return True
    return False


def _starts_through_operations(route: ast.FunctionDef) -> bool:
    """The route starts its operation with ``operations.start(...)``, or hands
    ``start=operations.start`` to the core function that starts it."""
    for node in ast.walk(route):
        if not isinstance(node, ast.Call):
            continue
        if _is_operations_start(node.func):
            return True
        if any(kw.arg == "start" and _is_operations_start(kw.value) for kw in node.keywords):
            return True
    return False


#: The routes that answer 202 and leave nothing running in this process: what
#: they accepted is in the database when they answer, as a status, a record or
#: a task a runner picks up. A route that is not here starts its operation
#: through ``operations``. Read the core function a route calls, down to where
#: it returns, before adding the route.
NOTHING_LEFT_RUNNING = {
    "v1/cluster.py:cluster_add_replication": "a write of the cluster record",
    "v2/cluster/__init__.py:cluster_add_replication": "a write of the cluster record",
    "v2/cluster/arbitration.py:override": "a write of the arbitration record",
    "v2/cluster/arbitration.py:release_host_fence": "a write of the arbitration record",
    "v2/cluster/backup.py:delete_backup": "the delete is a task",
    "v2/cluster/backup.py:delete_backups": "the delete is a task",
    "v2/cluster/backup.py:restore_backup": "the restore is a task",
    "v2/cluster/consistency_group.py:replication_demote": "re-driven by the caller, one pass a call",
    "v2/cluster/group_backup.py:delete_group_backup": "the delete is a task",
    "v2/cluster/group_backup.py:restore_group_backup": "each member's restore is a task",
    "v2/cluster/site.py:fence": "the fence is a task",
    "v2/cluster/storage_node/__init__.py:mark_migrating_lvols": "a write of the node status",
    "v2/cluster/storage_pool/volume/__init__.py:delete_backups": "the delete is a task",
    "v2/cluster/storage_pool/volume/replication.py:commit": "the cutover is a task",
    "v2/cluster/storage_pool/volume/replication.py:demote": "re-driven by the caller, one pass a call",
}


def test_the_api_starts_no_thread_of_its_own():
    """A thread started beside ``operations`` is one the exit does not wait for."""
    bare = []
    for path in _api_sources():
        for node in ast.walk(ast.parse(path.read_text(encoding="utf-8"))):
            if isinstance(node, ast.Call):
                name = getattr(node.func, "attr", getattr(node.func, "id", ""))
                if name == "Thread":
                    bare.append(f"{path.relative_to(API).as_posix()}:{node.lineno}")
    assert bare == []


def test_every_operation_the_api_answers_202_for_is_started_through_it():
    """Also when the thread is started in core: ``prepare-removal`` and
    ``migrate-devices`` answered 202 for a device rebuild that
    ``node_drain_steps`` ran on a daemon thread of its own, which no scan of
    the API for ``Thread(`` could see."""
    unaccounted, accounted = [], set()
    for path in _api_sources():
        for node in ast.walk(ast.parse(path.read_text(encoding="utf-8"))):
            if not isinstance(node, ast.FunctionDef) or not _answers_202(node):
                continue
            route = f"{path.relative_to(API).as_posix()}:{node.name}"
            if _starts_through_operations(node):
                continue
            if route in NOTHING_LEFT_RUNNING:
                accounted.add(route)
            else:
                unaccounted.append(route)
    assert unaccounted == [], "these routes answer 202 for work nothing waits for at exit"
    assert accounted == set(NOTHING_LEFT_RUNNING), "a route listed here is gone or starts an operation now"


@pytest.mark.parametrize("route", ["prepare_removal", "migrate_devices"])
def test_a_device_rebuild_the_api_started_is_finished_before_it_exits(route):
    """The rebuild runs in core, on a thread the route never sees. Every
    thread the request leaves behind has to be one the exit waits for."""
    from simplyblock_core import storage_node_ops
    from simplyblock_core.controllers import activation_gate, node_drain_steps
    from simplyblock_core.models.storage_node import StorageNode
    from simplyblock_web.api.v2.cluster import storage_node as routes

    node = MagicMock(spec=StorageNode)
    node.get_id.return_value = "node-1"
    node.status = StorageNode.STATUS_ONLINE
    node.nvme_devices = []
    db = MagicMock()
    db.get_storage_node_by_id.return_value = node
    release, finished = threading.Event(), threading.Event()

    def rebuild(_node):
        release.wait(5)
        finished.set()
        return True

    node_drain_steps._reset_for_test()
    before = set(threading.enumerate())
    with patch.object(node_drain_steps, "DBController", MagicMock(return_value=db)), \
            patch.object(activation_gate, "site_activation_blocks", return_value=None), \
            patch.multiple(storage_node_ops,
                           check_removal_admission=MagicMock(return_value=(True, "")),
                           set_node_status=MagicMock(),
                           shutdown_storage_node=MagicMock(return_value=True),
                           _fail_and_migrate_node_devices=rebuild):
        try:
            response = getattr(routes, route)(MagicMock(), node)
            assert response.status_code == 202
            left_behind = sorted(t.name for t in set(threading.enumerate()) - before if t.is_alive())
            assert left_behind, "the rebuild is not running; nothing was tested"
            assert left_behind == operations.in_flight(), \
                "the request left a thread behind that the exit does not wait for"
            threading.Timer(0.2, release.set).start()
            assert operations.wait(5) == []
            assert finished.is_set(), "the API stopped with a device rebuild still running"
        finally:
            release.set()
            for thread in set(threading.enumerate()) - before:
                thread.join(5)
            node_drain_steps._reset_for_test()


def test_open_connections_are_drained_for_a_bounded_time():
    """The server waits for its open connections before it runs the lifespan
    shutdown, for ever unless told otherwise. A request still open then
    delays the wait for the operations past the end of the pod."""
    from simplyblock_web import app as web_app

    settings = WebSettings()
    assert web_app.server_config().timeout_graceful_shutdown == settings.connection_drain_seconds


def test_the_drain_is_set_from_the_environment(monkeypatch):
    monkeypatch.setenv("SB_CONNECTION_DRAIN_SECONDS", "3")
    assert WebSettings().connection_drain_seconds == 3


#: What Kubernetes gives the pod (the operator sets it): a preStop sleep of
#: 10 s before SIGTERM, then the drain and the wait, inside 300 s.
POD_GRACE_SECONDS, PRE_STOP_SECONDS, MARGIN_SECONDS = 300, 10, 10


def test_the_drain_and_the_wait_end_before_the_pod_does():
    settings = WebSettings()
    ends = PRE_STOP_SECONDS + settings.connection_drain_seconds + settings.operation_wait_seconds
    assert ends <= POD_GRACE_SECONDS - MARGIN_SECONDS


def test_the_wait_for_the_operations_starts_when_the_drain_is_over():
    """A request still open when the drain ends is cancelled, and the lifespan
    shutdown runs after it: the operation is waited for, not the request."""
    import asyncio
    import socket

    import uvicorn

    app = FastAPI(lifespan=operations.lifespan(wait_seconds=5))
    request_open = threading.Event()

    @app.get("/slow")
    async def slow():
        request_open.set()
        await asyncio.sleep(30)

    with socket.socket() as probe:
        probe.bind(("127.0.0.1", 0))
        port = probe.getsockname()[1]
    server = uvicorn.Server(uvicorn.Config(
        app, host="127.0.0.1", port=port, log_level="error", timeout_graceful_shutdown=1))
    serving = threading.Thread(target=server.run)
    serving.start()
    release, finished = threading.Event(), threading.Event()

    def restart():
        release.wait(10)
        finished.set()

    try:
        for _ in range(100):
            if server.started:
                break
            time.sleep(0.05)
        assert server.started
        with socket.create_connection(("127.0.0.1", port), timeout=5) as client:
            client.sendall(b"GET /slow HTTP/1.1\r\nHost: test\r\n\r\n")
            assert request_open.wait(5)
            operations.start(restart, name="restart node-1")
            began = time.monotonic()
            server.should_exit = True
            threading.Timer(2, release.set).start()
            serving.join(15)
            assert not serving.is_alive(), "the server is still draining a request that does not end"
            assert finished.is_set(), "the server stopped with a node's restart still running"
            assert time.monotonic() - began < 10
    finally:
        release.set()
        server.should_exit = True
        serving.join(15)


def _seconds(duration: str) -> float:
    return float(duration[:-1]) * {"s": 1, "m": 60, "h": 3600}[duration[-1]]


def test_docker_swarm_gives_the_api_the_time_it_waits():
    """Swarm sends SIGKILL 10 s after SIGTERM unless the service says
    otherwise, which ends the wait long before the operations do."""
    import yaml

    from simplyblock_core import scripts

    stack = yaml.safe_load((Path(scripts.__file__).parent / "docker-compose-swarm.yml").read_text(encoding="utf-8"))
    settings = WebSettings()
    grace = _seconds(stack["services"]["WebAppAPI"].get("stop_grace_period", "10s"))
    assert grace >= settings.connection_drain_seconds + settings.operation_wait_seconds + MARGIN_SECONDS


def test_the_api_services_added_to_a_swarm_later_are_given_it_too():
    script = (API.parents[1] / "scripts" / "add_missing_wep_services.sh").read_text(encoding="utf-8")
    grace = re.search(r"--stop-grace-period[ =](\S+)", script)
    assert grace, "app_WebAppAPI2..5 are created with Swarm's 10 s"
    settings = WebSettings()
    assert _seconds(grace.group(1)) >= \
        settings.connection_drain_seconds + settings.operation_wait_seconds + MARGIN_SECONDS


def test_the_api_says_it_is_stopping_from_the_start_of_its_wait():
    app = FastAPI(lifespan=operations.lifespan(wait_seconds=5))
    seen = []
    release = threading.Event()

    def rebuild():
        release.wait(5)
        seen.append(operations.stopping())

    with TestClient(app):
        assert not operations.stopping()
        operations.start(rebuild, name="rebuild node-1")
        threading.Timer(0.2, release.set).start()
    assert seen == [True], "an operation in flight could not tell the API was stopping"


def test_an_api_that_starts_again_is_not_stopping():
    app = FastAPI(lifespan=operations.lifespan(wait_seconds=5))
    with TestClient(app):
        pass
    with TestClient(app):
        assert not operations.stopping()


def test_the_rebuild_routes_tell_the_step_when_the_api_is_stopping():
    source = (API / "v2" / "cluster" / "storage_node" / "__init__.py").read_text(encoding="utf-8")
    assert source.count("stopping=operations.stopping") == 2


def test_an_operation_asked_for_after_the_api_began_to_stop_is_refused():
    """A route whose checks outlast the drain reaches ``start`` when the wait
    for the operations is already over. Started then, the operation would end
    with the process, part way: it is not started."""
    app = FastAPI(lifespan=operations.lifespan(wait_seconds=5))
    ran = threading.Event()
    with TestClient(app):
        pass
    with pytest.raises(operations.ApiStopping):
        operations.start(ran.set, name="shutdown node-1")
    assert not ran.is_set()
    assert operations.in_flight() == []


def test_the_api_is_stopping_also_when_its_server_ended_with_an_error():
    """A loop of passes asks ``stopping`` to leave. A server that ends its
    lifespan with an error has to answer it too, or the loop keeps the
    process."""
    import asyncio

    async def end_with_an_error():
        context = operations.lifespan(wait_seconds=1)(None)
        await context.__aenter__()
        error = RuntimeError("server failed")
        # False: the error is not swallowed, the server still ends with it.
        assert await context.__aexit__(RuntimeError, error, None) is False

    asyncio.run(end_with_an_error())
    assert operations.stopping()


def test_the_api_is_stopping_also_when_its_server_never_ran_the_shutdown():
    """The server skips the lifespan shutdown when it is told twice to stop
    (uvicorn's force_exit). A loop of passes still has to be told, or its
    thread keeps the interpreter after the server has returned."""
    from unittest.mock import patch

    from simplyblock_web import app as web_app

    operations._stopping.clear()
    with patch.object(web_app.uvicorn, "Server") as server, patch.object(web_app, "server_config"):
        web_app.main()
    server.return_value.run.assert_called_once_with()
    assert operations.stopping()

    operations._stopping.clear()
    with patch.object(web_app.uvicorn, "Server") as server, patch.object(web_app, "server_config"):
        server.return_value.run.side_effect = RuntimeError("server failed")
        with pytest.raises(RuntimeError):
            web_app.main()
    assert operations.stopping()


@pytest.mark.parametrize("version", ["v1", "v2"])
def test_a_request_for_an_operation_while_stopping_is_answered_503(version):
    """The client is told to ask again, which reaches a replica that stays."""
    from simplyblock_web import app as web_app

    if version == "v2":
        handlers = web_app.app.exception_handlers
        assert operations.ApiStopping in handlers
        import asyncio
        response = asyncio.run(handlers[operations.ApiStopping](MagicMock(), operations.ApiStopping("stopping")))
        assert response.status_code == 503
    else:
        from simplyblock_web.api import v1
        handler = v1.api.error_handler_spec[None][None][operations.ApiStopping]
        with v1.api.app_context():
            _body, status = handler(operations.ApiStopping("stopping"))
        assert status == 503
