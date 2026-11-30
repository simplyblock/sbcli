"""The FoundationDB client waits on thread semaphores.

Taken from ``multiprocessing``, the semaphore the client blocks on is a file in
``/dev/shm`` and a helper process under the ``forkserver`` start method, which
is the default on Linux since Python 3.14. The files of a pod that runs
``sbctl`` every few minutes filled its ``/dev/shm`` in four and a half days,
and every database read in it failed with ``No space left on device``
(OpenShift, 2026-11-30).
"""

import ast
import multiprocessing
import threading
from importlib import metadata
from pathlib import Path
from types import SimpleNamespace

import pytest

from simplyblock_core import constants, fdb_client

REPO = Path(__file__).resolve().parents[2]


def _client(**impl_attrs):
    selected = []
    client = SimpleNamespace(api_version=selected.append)
    if impl_attrs is not None:
        client.impl = SimpleNamespace(**impl_attrs)
    return client, selected


@pytest.fixture
def client(monkeypatch):
    fake, selected = _client(multiprocessing=multiprocessing)
    monkeypatch.setattr(fdb_client, "fdb", fake)
    return fake, selected


def test_selecting_the_version_selects_the_configured_one(client):
    _fake, selected = client
    fdb_client.select_api_version()
    assert selected == [constants.KVD_DB_VERSION]


def test_the_client_blocks_on_a_thread_semaphore(client):
    fake, _selected = client
    fdb_client.select_api_version()

    semaphore = fake.impl.multiprocessing.Semaphore(0)
    assert isinstance(semaphore, threading.Semaphore)
    # It does what the client needs of it: released from another thread, as the
    # client's callback does, it wakes the thread that waits.
    threading.Timer(0.01, semaphore.release).start()
    assert semaphore.acquire(timeout=5)


def test_selecting_the_version_twice_changes_nothing(client):
    fake, selected = client
    fdb_client.select_api_version()
    installed = fake.impl.multiprocessing
    fdb_client.select_api_version()
    assert fake.impl.multiprocessing is installed
    assert selected == [constants.KVD_DB_VERSION] * 2


def test_nothing_but_the_semaphore_is_offered(client):
    """Anything else the client reached for would be a change in the client,
    and has to fail where it happens and not fall back to a file."""
    fake, _selected = client
    fdb_client.select_api_version()
    assert not hasattr(fake.impl.multiprocessing, "Lock")


def test_a_client_that_imports_no_multiprocessing_is_reported(monkeypatch):
    fake, _selected = _client()
    monkeypatch.setattr(fdb_client, "fdb", fake)
    with pytest.raises(fdb_client.FdbClientChanged):
        fdb_client.select_api_version()


def test_the_unit_tiers_stub_is_left_alone(monkeypatch):
    """The stub has no ``impl``: it selects no version and waits on nothing."""
    selected = []
    monkeypatch.setattr(fdb_client, "fdb", SimpleNamespace(api_version=selected.append))
    fdb_client.select_api_version()
    assert selected == [constants.KVD_DB_VERSION]


def _installed_client_source() -> str:
    for file in metadata.files("foundationdb") or []:
        if file.parts[-2:] == ("fdb", "impl.py"):
            return Path(str(file.locate())).read_text(encoding="utf-8")
    raise AssertionError("the foundationdb distribution ships no fdb/impl.py")


def test_the_installed_client_takes_only_its_semaphore_from_multiprocessing():
    """The replacement stands in for the whole module inside ``fdb.impl``, so
    it is right only while ``Semaphore`` is all the client reads from it. A
    client release that reads more fails here, before it fails in a pod."""
    tree = ast.parse(_installed_client_source())
    assert any(isinstance(node, ast.Import) and any(a.name == "multiprocessing" for a in node.names)
               for node in ast.walk(tree)), "fdb.impl no longer imports multiprocessing"
    used = {node.attr for node in ast.walk(tree)
            if isinstance(node, ast.Attribute)
            and isinstance(node.value, ast.Name) and node.value.id == "multiprocessing"}
    assert used == {"Semaphore"}


def test_the_api_version_is_selected_in_one_place():
    """A process that selected it with ``fdb.api_version()`` directly would
    wait on file-backed semaphores again."""
    offenders = []
    for root in ("simplyblock_core", "simplyblock_web", "simplyblock_cli", "scripts"):
        for path in (REPO / root).rglob("*.py"):
            if path == REPO / "simplyblock_core" / "fdb_client.py":
                continue
            for node in ast.walk(ast.parse(path.read_text(encoding="utf-8"))):
                if (isinstance(node, ast.Call) and isinstance(node.func, ast.Attribute)
                        and node.func.attr == "api_version"
                        and isinstance(node.func.value, ast.Name) and node.func.value.id == "fdb"):
                    offenders.append(f"{path.relative_to(REPO).as_posix()}:{node.lineno}")
    assert offenders == [], f"use fdb_client.select_api_version() instead: {offenders}"
