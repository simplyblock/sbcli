"""Setting up the FoundationDB client: the one place the API version is selected.

The client blocks a thread on a semaphore while it waits for a result, one
semaphore per thread, and it takes that semaphore from ``multiprocessing``
(``fdb/impl.py``, ``block_until_ready``). What such a semaphore costs depends on
the start method of the process:

- under ``fork`` it is a named semaphore unlinked as it is created
  (``multiprocessing.synchronize.SemLock``), so nothing of it is left on disk
  and nothing has to clean up after it;
- under ``forkserver``, the default on Linux since Python 3.14, the name is
  kept: a file in ``/dev/shm`` that stays until the semaphore is finalized, and
  a resource-tracker helper process started to remove it.

A process that reads the database therefore created a file and a helper for
nothing: the semaphore is never shared with another process. And the cleanup
does not always happen. Where the helper cannot be started (a pod at its
process limit), the semaphore's constructor fails after the file exists and
before anything is registered to remove it, and the file stays.
``tasks_cluster_status`` runs ``sbctl`` about a dozen times every five minutes;
over four and a half days its pod's 64 MiB ``/dev/shm`` filled with 16384
``sem.mp-*`` files, and every database read in the pod then failed with
``[Errno 28] No space left on device`` (OpenShift, 2026-11-30: a storage node
restart task crashed on every attempt in the middle of a worker rollout).

So the start method is set to ``fork`` here, where the version is selected.

That setting is the process's, not the client's: it is also what a
``multiprocessing.Process`` or a ``ProcessPoolExecutor`` of this process would
start with by default. Nothing in this package starts one. Code that comes to
need one must not take the default, because a process that has selected an API
version runs the client's network thread, and forking a process with threads is
what the 3.14 default was changed to avoid: pass an explicit context,
``multiprocessing.get_context("forkserver")``.
"""

import multiprocessing

import fdb

from simplyblock_core import constants

_START_METHOD = "fork"


def select_api_version() -> None:
    """Select the API version and keep the client's semaphores off the disk.

    Every process that uses FoundationDB calls this before anything else, in
    place of ``fdb.api_version()``. Calling it again is a no-op, as selecting
    the same version again is in the client.
    """
    unlink_semaphores_as_they_are_created()
    fdb.api_version(constants.KVD_DB_VERSION)


def unlink_semaphores_as_they_are_created() -> None:
    """Set the start method of this process to ``fork``.

    A platform without ``fork`` (Windows) keeps its own: its semaphores are not
    files, and no process of the control plane runs there.
    """
    if _START_METHOD in multiprocessing.get_all_start_methods():
        # Why fork, and why forced: the FoundationDB client waits on a
        # multiprocessing.Semaphore per thread. Under forkserver (the default
        # on Linux since Python 3.14) each one is a file in /dev/shm plus a
        # resource-tracker process, and the file is leaked whenever the tracker
        # cannot be started. Under fork the semaphore is unlinked as it is
        # created. Nothing is forked here; only that is wanted of the setting.
        # Measured on python:3.14-slim, one Semaphore(0):
        #   forkserver: name /mp-…, one sem.mp-* file, a tracker process
        #   fork:       name None,  no file,           no tracker
        multiprocessing.set_start_method(_START_METHOD, force=True)
