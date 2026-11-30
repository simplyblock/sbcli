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
from the main thread keeps Python from handling signals; on POSIX, which is
where every process of this package runs, an acquire on a threading semaphore
is interruptible by a signal just the same.

The replacement is made on the client module of this process, and that is all
it needs to be. What it replaces is how this process's own threads wait for
this process's own client; no other process reads it or has to agree with it.

It is a replacement inside a third-party module, and it is right only for a
client that takes ``Semaphore``, and nothing else, from ``multiprocessing`` in
``fdb.impl``. A client that does otherwise is refused with
``FdbClientChangedError``, and since the version is selected where the package
is imported (models/lock/store.py), that stops everything that imports the
package: the CLI, the web API, and every service, at start. That is the trade
made here on purpose. A control plane that does not start is found the day the
client is bumped, by the tests that read the client's source before that; one
that leaks a file per read is found days later, when every read fails at once.
"""

import threading

import fdb

from simplyblock_core import constants


class FdbClientChangedError(RuntimeError):
    """The FoundationDB client no longer takes its semaphore from where it did.

    Raised while the client is being set up, or where the client reaches for
    something it did not use to, and meant to stop the process: a client that
    waits on file-backed semaphores again works for days and then fails every
    read at once.
    """


class _ThreadSemaphoresOnly:
    """What ``fdb.impl`` finds under the name ``multiprocessing``.

    The client reads exactly one thing from that module, ``Semaphore``. Anything
    else it might reach for in a later release is not here, on purpose, and
    asking for it says the client changed, where a silent fall-back to the real
    module would bring the files back.
    """

    Semaphore = threading.Semaphore

    def __getattr__(self, name: str):
        raise FdbClientChangedError(
            f"fdb.impl reads multiprocessing.{name}, and only its Semaphore is replaced; "
            "see simplyblock_core/fdb_client.py")


_ThreadSemaphores = _ThreadSemaphoresOnly()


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
    version has been selected. The unit tier's stub has none: it selects no
    version and waits on nothing, and it is a module made in memory, with no
    file. An installed client without ``impl`` is one whose layout changed.
    """
    impl = getattr(fdb, "impl", None)
    if impl is None:
        if getattr(fdb, "__file__", None):
            raise FdbClientChangedError(
                "the installed fdb client has no fdb.impl after its API version was selected, so the "
                "semaphore it blocks on cannot be replaced here; see simplyblock_core/fdb_client.py")
        return
    if getattr(impl, "multiprocessing", None) is _ThreadSemaphores:
        return
    if not hasattr(impl, "multiprocessing"):
        raise FdbClientChangedError(
            "fdb.impl no longer imports multiprocessing, so the semaphore it blocks on "
            "cannot be replaced here; see simplyblock_core/fdb_client.py")
    impl.multiprocessing = _ThreadSemaphores
