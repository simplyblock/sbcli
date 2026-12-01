"""The FoundationDB client's semaphores are not files.

The semaphore the client blocks on is a ``multiprocessing`` one. Under the
``forkserver`` start method, the default on Linux since Python 3.14, each is a
file in ``/dev/shm`` and a helper process; under ``fork`` it is unlinked as it
is created. The files of a pod that runs ``sbctl`` every few minutes filled its
``/dev/shm`` in four and a half days, and every database read in it failed with
``No space left on device`` (OpenShift, 2026-11-30). Selecting the API version
sets the start method to ``fork``.
"""

import ast
import multiprocessing
from pathlib import Path
from types import SimpleNamespace

import pytest

from simplyblock_core import constants, fdb_client

REPO = Path(__file__).resolve().parents[2]
# Python files only: a version selected in a shell script's inline Python is
# not seen (tests/perf/ft2_soak_test_local.sh has one, through fdb_client).
SOURCE_ROOTS = ("simplyblock_core", "simplyblock_web", "simplyblock_cli", "scripts", "tests")

HAS_FORK = "fork" in multiprocessing.get_all_start_methods()
needs_fork = pytest.mark.skipif(not HAS_FORK, reason="this platform has no fork start method")


@pytest.fixture
def selected(monkeypatch):
    """The versions selected on a stand-in for the ``fdb`` module."""
    versions: list[int] = []
    monkeypatch.setattr(fdb_client, "fdb", SimpleNamespace(api_version=versions.append))
    return versions


@pytest.fixture
def start_method():
    """Leaves the start method of the test process as it found it."""
    before = multiprocessing.get_start_method(allow_none=True)
    yield
    multiprocessing.set_start_method(before, force=True)


def test_selecting_the_version_selects_the_configured_one(selected, start_method):
    fdb_client.select_api_version()
    assert selected == [constants.KVD_DB_VERSION]


def test_the_start_method_is_set_before_the_version_is_selected(monkeypatch):
    """On any platform that has ``fork``, and forced: a start method somebody
    set before must not keep the files."""
    calls: list[object] = []
    monkeypatch.setattr(multiprocessing, "get_all_start_methods", lambda: ["fork", "spawn", "forkserver"])
    monkeypatch.setattr(multiprocessing, "set_start_method",
                        lambda method, force=False: calls.append((method, force)))
    monkeypatch.setattr(fdb_client, "fdb", SimpleNamespace(api_version=calls.append))

    fdb_client.select_api_version()

    assert calls == [("fork", True), constants.KVD_DB_VERSION]


def test_a_platform_without_fork_keeps_its_start_method(monkeypatch, selected):
    def refuse(method, force=False):
        raise AssertionError(f"start method set to {method!r}")

    monkeypatch.setattr(multiprocessing, "get_all_start_methods", lambda: ["spawn"])
    monkeypatch.setattr(multiprocessing, "set_start_method", refuse)

    fdb_client.select_api_version()

    assert selected == [constants.KVD_DB_VERSION]


@needs_fork
@pytest.mark.parametrize("before", ["forkserver", "spawn"])
def test_a_semaphore_made_after_selecting_has_no_name_on_disk(before, selected, start_method):
    """What the client does next, with the real ``multiprocessing``: a
    semaphore whose name was unlinked as it was created has none
    (``SemLock._semlock.name``), and is not registered with a tracker."""
    multiprocessing.set_start_method(before, force=True)

    fdb_client.select_api_version()

    assert multiprocessing.get_start_method() == "fork"
    semaphore = multiprocessing.Semaphore(0)
    assert semaphore._semlock.name is None  # type: ignore[attr-defined]


@needs_fork
def test_selecting_the_version_twice_changes_nothing(selected, start_method):
    fdb_client.select_api_version()
    fdb_client.select_api_version()
    assert multiprocessing.get_start_method() == "fork"
    assert selected == [constants.KVD_DB_VERSION] * 2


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
    keep its default start method, and wait on file-backed semaphores again."""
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
