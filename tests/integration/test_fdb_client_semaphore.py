"""Reading FoundationDB leaves nothing in /dev/shm.

Against the real client: the semaphore it blocks on is a ``threading`` one, so
a process that reads the database creates no ``sem.mp-*`` file and starts no
multiprocessing resource tracker (see simplyblock_core/fdb_client.py).
"""

import os
import threading
from concurrent.futures import ThreadPoolExecutor

import fdb
import pytest

from simplyblock_core.db_controller import DBController
from simplyblock_core.models.cluster import Cluster

SHM = "/dev/shm"


def _semaphore_files():
    return {name for name in os.listdir(SHM) if name.startswith("sem.")}


def test_the_real_client_blocks_on_a_thread_semaphore():
    DBController()
    assert isinstance(fdb.impl.multiprocessing.Semaphore(0), type(threading.Semaphore(0)))


@pytest.mark.skipif(not os.path.isdir(SHM), reason="no /dev/shm on this platform")
def test_reads_from_many_threads_create_no_semaphore_file():
    db = DBController()
    cluster = Cluster()
    cluster.uuid = "c1"
    cluster.write_to_db(db.kv_store)
    before = _semaphore_files()

    def read():
        clusters = len(db.get_clusters())
        # While the thread is alive its semaphore is too, which is when a
        # file-backed one would be on disk.
        return clusters, _semaphore_files() - before

    with ThreadPoolExecutor(max_workers=16) as pool:
        results = [future.result() for future in [pool.submit(read) for _ in range(16)]]

    assert [clusters for clusters, _new in results] == [1] * 16
    assert [new for _clusters, new in results] == [set()] * 16
