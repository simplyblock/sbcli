"""Reading FoundationDB leaves nothing in /dev/shm.

Against the real client: the semaphore a thread blocks on while it waits for a
result is a ``threading`` one, so a process that reads the database creates no
``sem.mp-*`` file and starts no multiprocessing resource tracker (see
simplyblock_core/fdb_client.py).
"""

import os
import threading
from concurrent.futures import ThreadPoolExecutor
from multiprocessing import resource_tracker

import fdb
import pytest

from simplyblock_core import fdb_client
from simplyblock_core.db_controller import DBController, Singleton
from simplyblock_core.models.cluster import Cluster

SHM = "/dev/shm"

# A result that is already there when the client asks is returned without
# waiting, so one read does not have to block. A thread reads until it has
# blocked once, and a client that never blocks in this many reads is not one
# this test can say anything about.
READS_UNTIL_BLOCKED = 200


def _semaphore_files():
    return {name for name in os.listdir(SHM) if name.startswith("sem.mp-")}


def _blocked_on():
    """The semaphore this thread blocked on, or None if it has not blocked."""
    return getattr(fdb.impl._thread_local_storage, "future_block_semaphore", None)


def _seed(db):
    cluster = Cluster()
    cluster.uuid = "c1"
    cluster.write_to_db(db.kv_store)


def _read_until_blocked(db):
    for _ in range(READS_UNTIL_BLOCKED):
        assert len(db.get_clusters()) == 1
        if _blocked_on() is not None:
            break
    return _blocked_on()


def test_a_thread_that_waits_for_a_result_waits_on_a_thread_semaphore():
    """On every interpreter, whatever its start method: the wait path ran, and
    what it created is the threading kind."""
    db = DBController()
    _seed(db)

    with ThreadPoolExecutor(max_workers=8) as pool:
        blocked_on = [future.result() for future in [pool.submit(_read_until_blocked, db) for _ in range(8)]]

    assert all(isinstance(semaphore, threading.Semaphore) for semaphore in blocked_on), blocked_on


@pytest.mark.skipif(not os.path.isdir(SHM), reason="no /dev/shm on this platform")
def test_waiting_for_a_result_leaves_no_file_and_starts_no_tracker():
    """Where the files came from: the forkserver start method, the default on
    Linux since Python 3.14. Under fork a multiprocessing semaphore is unlinked
    as it is created, so on an interpreter that defaults to fork this passes
    with or without the fix; it is the 3.14 job that it guards, and the test
    above that holds on every interpreter.

    /dev/shm is the host's, not this process's, and a semaphore file does not
    name its owner. Another Python 3.14 process on the same host that makes a
    multiprocessing lock while this runs fails it for no fault of the client:
    run one integration env at a time on a shared machine.

    The tracker assertion says something only where none was running when the
    test began, which the skip below makes the only case it runs in; the files
    are judged either way."""
    db = DBController()
    _seed(db)
    files_before = _semaphore_files()
    tracker_before = resource_tracker._resource_tracker._pid

    def read():
        blocked_on = _read_until_blocked(db)
        # While the thread is alive its semaphore is too, which is when a
        # file-backed one would be on disk.
        return blocked_on, _semaphore_files() - files_before

    with ThreadPoolExecutor(max_workers=16) as pool:
        results = [future.result() for future in [pool.submit(read) for _ in range(16)]]

    assert all(blocked_on is not None for blocked_on, _new in results)
    assert [new for _blocked_on, new in results] == [set()] * 16
    if tracker_before is None:
        assert resource_tracker._resource_tracker._pid is None, "reading the database started a resource tracker"


def _forget_the_open_database(monkeypatch):
    """DBController is a singleton, and by the time a test runs the tier's own
    fixtures have opened the database through it. The next ``DBController()``
    in this test opens it again, and the one the tier holds is back after."""
    monkeypatch.setattr(Singleton, "_instances", {})


def test_a_client_that_changed_stops_the_process_at_the_database(monkeypatch):
    """DBController records a database it could not open as no kv_store and
    carries on. A client that would wait on files again is not that: it would
    work, and fail every read days later."""
    def changed():
        raise fdb_client.FdbClientChangedError("fdb.impl no longer imports multiprocessing")

    monkeypatch.setattr(fdb_client, "select_api_version", changed)
    _forget_the_open_database(monkeypatch)
    with pytest.raises(fdb_client.FdbClientChangedError):
        DBController()


def test_a_database_that_cannot_be_opened_is_still_recorded_as_none(monkeypatch):
    def unreachable():
        raise RuntimeError("no cluster file")

    monkeypatch.setattr(fdb_client, "select_api_version", unreachable)
    _forget_the_open_database(monkeypatch)
    assert DBController().kv_store is None
