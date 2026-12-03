"""Reading FoundationDB leaves nothing in /dev/shm.

Against the real client: the semaphore a thread blocks on while it waits for a
result was unlinked as it was created, so a process that reads the database
creates no ``sem.mp-*`` file and starts no multiprocessing resource tracker
(see simplyblock_core/fdb_client.py).
"""

import contextlib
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


def _mapped_shm_inodes():
    """Inodes of the /dev/shm files this process has mapped. A named semaphore
    is a file there that its process maps for as long as it holds it."""
    inodes = set()
    with open("/proc/self/maps", encoding="utf-8") as maps:
        for line in maps:
            fields = line.split(None, 5)
            if len(fields) == 6 and fields[5].startswith(SHM + "/"):
                inodes.add(int(fields[4]))
    return inodes


def _semaphore_files():
    """The ``sem.mp-*`` files of this process.

    /dev/shm is the host's, and a semaphore file does not name its owner, so
    every file there was once taken for this process's. Another interpreter
    on the host that made a multiprocessing lock while the test ran failed it
    for no fault of the client (the free-threaded job, repeatedly, on branches
    that touch nothing near the client). The owner is told by the mapping: the
    C library maps the file under the temporary name it created it with, so
    the names differ and the inode is what matches.
    """
    mapped = _mapped_shm_inodes()
    own = set()
    for name in os.listdir(SHM):
        if not name.startswith("sem.mp-"):
            continue
        # Another process's file can go between the listing and the stat.
        with contextlib.suppress(FileNotFoundError):
            if os.stat(os.path.join(SHM, name)).st_ino in mapped:
                own.add(name)
    return own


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


@pytest.mark.skipif(not (os.path.isdir(SHM) and os.path.exists("/proc/self/maps")),
                    reason="no /dev/shm or no /proc on this platform")
def test_waiting_for_a_result_leaves_no_file_and_starts_no_tracker():
    """Where the files came from: the forkserver start method, the default on
    Linux since Python 3.14. On an interpreter that defaults to fork this
    passes with or without the fix; it is the 3.14 job that it guards.

    /dev/shm is the host's, not this process's. Only the files this process
    maps are judged, so another interpreter on the same host that makes a
    multiprocessing lock while this runs does not fail it.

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
        # is when a file-backed one would be on disk and mapped here.
        all_have_read.wait()
        return blocked_on, _semaphore_files() - files_before

    with ThreadPoolExecutor(max_workers=threads) as pool:
        results = [future.result() for future in [pool.submit(read) for _ in range(threads)]]

    assert all(blocked_on is not None for blocked_on, _new in results)
    assert [new for _blocked_on, new in results] == [set()] * threads
    if tracker_before is None:
        assert multiprocessing.resource_tracker._resource_tracker._pid is None, "reading the database started a resource tracker"


@pytest.mark.skipif(not (os.path.isdir(SHM) and os.path.exists("/proc/self/maps")),
                    reason="no /dev/shm or no /proc on this platform")
def test_a_semaphore_file_is_counted_for_the_process_that_holds_it():
    """What the test above rests on: a named semaphore made here is seen, and
    one another process holds is not."""
    import subprocess
    import sys

    before = _semaphore_files()
    hold_a_lock = (
        "import multiprocessing, sys\n"
        "lock = multiprocessing.get_context('forkserver').Lock()\n"
        "print(lock._semlock.name, flush=True)\n"
        "sys.stdin.read()\n"
    )
    holder = subprocess.Popen(
        [sys.executable, "-c", hold_a_lock],
        stdin=subprocess.PIPE, stdout=subprocess.PIPE, text=True)
    try:
        theirs = "sem." + holder.stdout.readline().strip().lstrip("/")
        assert theirs in os.listdir(SHM), "the other process holds no named semaphore to tell apart"
        assert _semaphore_files() == before

        mine = multiprocessing.get_context("forkserver").Lock()
        assert _semaphore_files() - before == {"sem." + mine._semlock.name.lstrip("/")}
    finally:
        holder.stdin.close()
        holder.wait(10)
