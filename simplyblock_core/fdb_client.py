"""Setting up the FoundationDB client: the one place the API version is selected.

The client blocks a thread on a semaphore while it waits for a result, one
semaphore per thread, and it takes that semaphore from ``multiprocessing``. Under
the ``fork`` start method that is a named semaphore unlinked as it is created,
so nothing of it is left on disk. Under ``forkserver``, the default on Linux
since Python 3.14, the name is kept: a file in ``/dev/shm`` that stays until the
semaphore is finalized, and a resource-tracker helper process started to clean
up after it.

A process that reads the database therefore created a file and a helper for
nothing: the semaphore is never shared with another process. And the cleanup
does not always happen. ``tasks_cluster_status`` runs ``sbctl`` about a dozen
times every five minutes; over four and a half days its pod's 64 MiB
``/dev/shm`` filled with 16384 ``sem.mp-*`` files, every database read in the
pod then failed with ``[Errno 28] No space left on device``, and the helper
processes, orphaned onto a service that does not reap them, piled up as zombies
until the pod could not fork (OpenShift, 2026-11-30: a storage node restart
task crashed on every attempt in the middle of a worker rollout).

A ``threading.Semaphore`` does the same job with no file and no helper. The
client's reason for a semaphore at all is that blocking in the native library
from the main thread keeps Python from handling signals; an acquire on a
threading semaphore is interruptible by a signal just the same.

The replacement is made on the client module of this process, and that is all
it needs to be. What it replaces is how this process's own threads wait for
this process's own client; no other process reads it or has to agree with it.
"""

import threading

import fdb

from simplyblock_core import constants


class _ThreadSemaphores:
    """What ``fdb.impl`` finds under the name ``multiprocessing``.

    The client reads exactly one thing from that module, ``Semaphore``. Anything
    else it might reach for in a later release is not here, on purpose: an
    ``AttributeError`` says the client changed, where a silent fall-back would
    bring the files back.
    """

    Semaphore = threading.Semaphore


class FdbClientChangedError(RuntimeError):
    """The FoundationDB client no longer takes its semaphore from where it did.

    Raised while the client is being set up, and meant to stop the process: a
    client that waits on file-backed semaphores again works for days and then
    fails every read at once.
    """


def select_api_version() -> None:
    """Select the API version and make the client wait on thread semaphores.

    Every process that uses FoundationDB calls this before anything else, in
    place of ``fdb.api_version()``. Selecting the version again is a no-op, as
    it is in the client.
    """
    fdb.api_version(constants.KVD_DB_VERSION)
    wait_on_thread_semaphores()


def wait_on_thread_semaphores() -> None:
    """Replace the semaphore the client blocks on with a ``threading`` one.

    ``fdb.impl`` is imported by ``fdb.api_version()``, so it exists once a
    version has been selected. A client without it has selected no version and
    waits on nothing, which is the unit tier's stub.
    """
    impl = getattr(fdb, "impl", None)
    if impl is None:
        return
    if getattr(impl, "multiprocessing", None) is _ThreadSemaphores:
        return
    if not hasattr(impl, "multiprocessing"):
        raise FdbClientChangedError(
            "fdb.impl no longer imports multiprocessing, so the semaphore it blocks on "
            "cannot be replaced here; see simplyblock_core/fdb_client.py")
    impl.multiprocessing = _ThreadSemaphores
