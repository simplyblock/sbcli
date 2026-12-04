"""Every event helper names the situation it records.

An entry's ``event`` is coarse: STATUS_CHANGE covers a node's status, an RPC
timeout and a device shrink alike, so a reader of the log -- and the operator,
which records log entries as Kubernetes events -- cannot tell them apart by it.
Each helper in ``controllers/*_events.py`` is one situation, so the helper's
name is recorded on the entry as ``code`` (operator
design-control-plane-event-bridge.md §4).

This is read from the source rather than by calling the helpers: most of them
read the database before they write, which a unit test may not stand in for,
and what is asserted is a property of every helper, present and future, not
of one flow.
"""

import ast
import pathlib

import pytest

CONTROLLERS = pathlib.Path(__file__).resolve().parents[2] / 'simplyblock_core' / 'controllers'
EVENT_MODULES = sorted(CONTROLLERS.glob('*_events.py'))
WRITER = 'log_event_cluster'


def _called(call: ast.Call) -> str:
    if isinstance(call.func, ast.Attribute):
        return call.func.attr
    if isinstance(call.func, ast.Name):
        return call.func.id
    return ''


def _calls(fn: ast.FunctionDef):
    return [n for n in ast.walk(fn) if isinstance(n, ast.Call)]


def _code_argument(call: ast.Call):
    for kw in call.keywords:
        if kw.arg == 'code':
            return kw.value
    return None


def _helpers(module: pathlib.Path):
    tree = ast.parse(module.read_text())
    functions = {n.name: n for n in tree.body if isinstance(n, ast.FunctionDef)}
    wrappers = {name for name, fn in functions.items()
                if name.startswith('_') and any(_called(c) == WRITER for c in _calls(fn))}
    return functions, wrappers


def test_there_are_event_modules_to_check():
    assert len(EVENT_MODULES) >= 10


@pytest.mark.parametrize('module', EVENT_MODULES, ids=lambda p: p.name)
def test_every_helper_records_its_own_name_as_the_code(module):
    functions, wrappers = _helpers(module)
    missing = []
    for name, fn in functions.items():
        if name.startswith('_'):
            continue
        writes = [c for c in _calls(fn) if _called(c) in wrappers | {WRITER}]
        for call in writes:
            code = _code_argument(call)
            if not (isinstance(code, ast.Constant) and code.value == name):
                missing.append(f'{name} (line {call.lineno})')
    assert not missing, f'{module.name}: helpers not passing code="<their name>": {missing}'


@pytest.mark.parametrize('module', EVENT_MODULES, ids=lambda p: p.name)
def test_every_wrapper_passes_the_code_through(module):
    functions, wrappers = _helpers(module)
    dropped = []
    for name in wrappers:
        for call in _calls(functions[name]):
            if _called(call) != WRITER:
                continue
            code = _code_argument(call)
            if not (isinstance(code, ast.Name) and code.id == 'code'):
                dropped.append(f'{name} (line {call.lineno})')
    assert not dropped, f'{module.name}: wrappers not passing code=code: {dropped}'


# Beyond the helper modules: the arbiter, LUN takeover, alerts, the array, the
# task runners and the API write entries of their own. Their code names the
# situation rather than the function, so any value is accepted, but none may
# be missing: an entry without one cannot be told apart from others of its
# coarse event.
ROOT = pathlib.Path(__file__).resolve().parents[2]
SOURCES = sorted(
    p for package in ('simplyblock_core', 'simplyblock_web') for p in (ROOT / package).rglob('*.py')
    if '/test/' not in p.as_posix()
)


def _forwarding_wrappers(tree):
    """Functions that hand their own ``code`` parameter to the writer."""
    names = set()
    for fn in ast.walk(tree):
        if isinstance(fn, ast.FunctionDef) and fn.name != WRITER:
            for call in _calls(fn):
                code = _code_argument(call)
                if _called(call) == WRITER and isinstance(code, ast.Name) and code.id == 'code':
                    names.add(fn.name)
    return names


def test_every_entry_written_anywhere_carries_a_code():
    trees = {path: ast.parse(path.read_text()) for path in SOURCES}
    own = {path: _forwarding_wrappers(tree) for path, tree in trees.items()}
    # A wrapper is also called from other modules, as module.wrapper(...).
    by_module: dict[str, set[str]] = {}
    for path, names in own.items():
        by_module.setdefault(path.stem, set()).update(names)
    missing = []
    for path, tree in trees.items():
        for call in (n for n in ast.walk(tree) if isinstance(n, ast.Call)):
            func = call.func
            via_module = (isinstance(func, ast.Attribute) and isinstance(func.value, ast.Name)
                          and func.attr in by_module.get(func.value.id, set()))
            local = isinstance(func, ast.Name) and func.id in own[path]
            if (via_module or local or _called(call) == WRITER) and _code_argument(call) is None:
                missing.append(f'{path.relative_to(ROOT)}:{call.lineno}')
    assert not missing, f'entries written without a code: {missing}'
