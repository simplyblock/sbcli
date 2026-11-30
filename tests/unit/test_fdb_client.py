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
# Python files only: a version selected in a shell script's inline Python is
# not seen (tests/perf/ft2_soak_test_local.sh has one, through fdb_client).
SOURCE_ROOTS = ("simplyblock_core", "simplyblock_web", "simplyblock_cli", "scripts", "tests")


def _client(impl=None):
    """A stand-in for the ``fdb`` module: it records the versions selected and
    carries the ``impl`` it is given, or none, as the unit tier's stub does."""
    selected = []
    client = SimpleNamespace(api_version=selected.append)
    if impl is not None:
        client.impl = impl
    return client, selected


@pytest.fixture
def client(monkeypatch):
    fake, selected = _client(SimpleNamespace(multiprocessing=multiprocessing))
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
    and has to say so where it happens and not fall back to a file."""
    fake, _selected = client
    fdb_client.select_api_version()
    with pytest.raises(fdb_client.FdbClientChangedError, match="multiprocessing.Lock"):
        fake.impl.multiprocessing.Lock()


def test_a_client_that_imports_no_multiprocessing_is_reported(monkeypatch):
    fake, _selected = _client(SimpleNamespace())
    monkeypatch.setattr(fdb_client, "fdb", fake)
    with pytest.raises(fdb_client.FdbClientChangedError):
        fdb_client.select_api_version()


def test_the_unit_tiers_stub_is_left_alone(monkeypatch):
    """The stub has no ``impl``: it selects no version and waits on nothing.
    It is a module made in memory, which is how it is told from a client."""
    fake, selected = _client()
    monkeypatch.setattr(fdb_client, "fdb", fake)
    fdb_client.select_api_version()
    assert selected == [constants.KVD_DB_VERSION]
    assert not hasattr(fake, "impl")


def test_the_stub_this_tier_runs_under_is_one_the_setup_leaves_alone():
    """The real stub, not a stand-in for it: were it to gain a ``__file__`` it
    would be taken for a client whose layout changed, and every unit test that
    imports the package would stop at import."""
    import fdb
    if hasattr(fdb, "impl"):
        pytest.skip("the real client is installed and loaded here, not the stub")
    assert getattr(fdb, "__file__", None) is None


def test_an_installed_client_without_impl_is_reported(monkeypatch):
    """A client release that moved ``fdb.impl`` would otherwise be set up as
    the stub is: nothing replaced, and files again."""
    fake, _selected = _client()
    fake.__file__ = "/site-packages/fdb/__init__.py"
    monkeypatch.setattr(fdb_client, "fdb", fake)
    with pytest.raises(fdb_client.FdbClientChangedError, match="no fdb.impl"):
        fdb_client.select_api_version()


def _installed_client_sources() -> dict[str, str]:
    """Every Python file of the installed ``fdb`` package, by its path in it."""
    sources = {}
    for file in metadata.files("foundationdb") or []:
        if file.parts[0] == "fdb" and file.suffix == ".py":
            sources["/".join(file.parts)] = Path(str(file.locate())).read_text(encoding="utf-8")
    assert "fdb/impl.py" in sources, f"the foundationdb distribution ships no fdb/impl.py: {sorted(sources)}"
    return sources


def _multiprocessing_imports(tree: ast.AST) -> list[str]:
    found = []
    for node in ast.walk(tree):
        if isinstance(node, ast.Import):
            found += [alias.name for alias in node.names if alias.name.split(".")[0] == "multiprocessing"]
        elif isinstance(node, ast.ImportFrom) and (node.module or "").split(".")[0] == "multiprocessing":
            found.append(f"from {node.module}")
    return found


def test_the_installed_client_takes_only_its_semaphore_from_multiprocessing():
    """The replacement stands in for the whole module inside ``fdb.impl``, so
    it is right only while ``impl`` is the one module of the client that uses
    ``multiprocessing`` and ``Semaphore`` is all it reads from it. A client
    release that does otherwise fails here, before it fails in a pod."""
    sources = _installed_client_sources()
    importers = {path: _multiprocessing_imports(ast.parse(source)) for path, source in sources.items()}
    assert {path: found for path, found in importers.items() if found} == {"fdb/impl.py": ["multiprocessing"]}

    used = {node.attr for node in ast.walk(ast.parse(sources["fdb/impl.py"]))
            if isinstance(node, ast.Attribute)
            and isinstance(node.value, ast.Name) and node.value.id == "multiprocessing"}
    assert used == {"Semaphore"}


def _selects_api_version_directly(tree: ast.AST) -> list[int]:
    """Lines that select the API version on the ``fdb`` module itself, under
    whatever name the module or the function was imported."""
    modules, functions = {"fdb"}, set()
    for node in ast.walk(tree):
        if isinstance(node, ast.Import):
            modules |= {alias.asname for alias in node.names if alias.name == "fdb" and alias.asname}
        elif isinstance(node, ast.ImportFrom) and node.module == "fdb":
            functions |= {alias.asname or alias.name for alias in node.names if alias.name == "api_version"}
    lines = []
    for node in ast.walk(tree):
        if not isinstance(node, ast.Call):
            continue
        func = node.func
        if isinstance(func, ast.Attribute) and func.attr == "api_version" \
                and isinstance(func.value, ast.Name) and func.value.id in modules:
            lines.append(node.lineno)
        elif isinstance(func, ast.Name) and func.id in functions:
            lines.append(node.lineno)
    return lines


@pytest.mark.parametrize("source", [
    "import fdb\nfdb.api_version(730)\n",
    "import fdb as client\nclient.api_version(730)\n",
    "from fdb import api_version\napi_version(730)\n",
    "from fdb import api_version as select\nselect(730)\n",
])
def test_a_direct_selection_is_recognised_however_it_is_spelled(source):
    assert _selects_api_version_directly(ast.parse(source)) == [2]


def test_selecting_through_the_one_place_is_not_a_direct_selection():
    source = "from simplyblock_core import fdb_client\nfdb_client.select_api_version()\nself.api_version(1)\n"
    assert _selects_api_version_directly(ast.parse(source)) == []


def test_the_api_version_is_selected_in_one_place():
    """A process that selected it with ``fdb.api_version()`` directly would
    wait on file-backed semaphores again."""
    the_one_place = REPO / "simplyblock_core" / "fdb_client.py"
    visited, offenders = set(), []
    for root in SOURCE_ROOTS:
        for path in (REPO / root).rglob("*.py"):
            visited.add(path)
            if path == the_one_place:
                continue
            for line in _selects_api_version_directly(ast.parse(path.read_text(encoding="utf-8"))):
                offenders.append(f"{path.relative_to(REPO).as_posix()}:{line}")
    # A wrong REPO would find no files and nothing to object to.
    assert the_one_place in visited
    assert _selects_api_version_directly(ast.parse(the_one_place.read_text(encoding="utf-8")))
    assert offenders == [], f"use fdb_client.select_api_version() instead: {offenders}"
