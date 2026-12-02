"""Reading FoundationDB leaves nothing in /dev/shm.

Against the real client: the semaphore a thread blocks on while it waits for a
result was unlinked as it was created, so a process that reads the database
creates no ``sem.mp-*`` file and starts no multiprocessing resource tracker
(see simplyblock_core/fdb_client.py).
"""

import multiprocessing.resource_tracker
import os
import threading
from concurrent.futures import ThreadPoolExecutor

import fdb
import pytest

from simplyblock_core.db_controller import DBController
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


def test_a_thread_that_waits_for_a_result_waits_on_a_semaphore_with_no_name():
    """On every interpreter, whatever its default start method: the wait path
    ran, and what it created kept no name (``SemLock._semlock.name`` is None
    for a semaphore unlinked as it was created)."""
    db = DBController()
    _seed(db)
    assert multiprocessing.get_start_method() == "fork"

    with ThreadPoolExecutor(max_workers=8) as pool:
        blocked_on = [future.result() for future in [pool.submit(_read_until_blocked, db) for _ in range(8)]]

    assert all(semaphore is not None for semaphore in blocked_on), blocked_on
    assert [semaphore._semlock.name for semaphore in blocked_on] == [None] * 8


@pytest.mark.skipif(not os.path.isdir(SHM), reason="no /dev/shm on this platform")
def test_waiting_for_a_result_leaves_no_file_and_starts_no_tracker():
    """Where the files came from: the forkserver start method, the default on
    Linux since Python 3.14. On an interpreter that defaults to fork this
    passes with or without the fix; it is the 3.14 job that it guards.

    /dev/shm is the host's, not this process's, and a semaphore file does not
    name its owner. Another Python 3.14 process on the same host that makes a
    multiprocessing lock while this runs fails it for no fault of the client:
    run one integration env at a time on a shared machine.

    The files are listed once every thread has its semaphore. A semaphore
    exists under a name for the moment between its creation and its unlink,
    and a thread that listed the directory in that moment of another thread
    found a file that was gone an instant later (two CI runs of 2026-12-02).

    The tracker assertion says something only where none was running when the
    test began, which the skip below makes the only case it runs in; the files
    are judged either way."""
    db = DBController()
    _seed(db)
    files_before = _semaphore_files()
    tracker_before = multiprocessing.resource_tracker._resource_tracker._pid

    threads = 16
    all_have_read = threading.Barrier(threads, timeout=120)

    def read():
        blocked_on = _read_until_blocked(db)
        # A semaphore is made once for a thread, so past this point none is
        # being created. While the thread is alive its semaphore is too, which
        # is when a file-backed one would be on disk.
        all_have_read.wait()
        return blocked_on, _semaphore_files() - files_before

    with ThreadPoolExecutor(max_workers=threads) as pool:
        results = [future.result() for future in [pool.submit(read) for _ in range(threads)]]

    assert all(blocked_on is not None for blocked_on, _new in results)
    assert [new for _blocked_on, new in results] == [set()] * threads
    if tracker_before is None:
        assert multiprocessing.resource_tracker._resource_tracker._pid is None, "reading the database started a resource tracker"
