"""The operations the API answers 202 for and runs on a thread of its own.

A storage node's shutdown or restart, and a cluster's start, shutdown,
activation or expansion, outlast the request that asked for them. They run in
this process, so they end when it does, and on SIGTERM the server waits only
for its connections, not for a thread: whatever still runs ends with the
process, at the latest when what stops the process for good stops it. A
restart cut off there leaves the node in_restart under a restart claim nobody
refreshes.

Operations started through ``start`` are known here, and ``lifespan`` makes the
application wait for them before it stops, for as long as the pod is given
(``SB_OPERATION_WAIT_SECONDS``). From the moment it stops, ``start`` refuses:
a request still at its checks when the server cut its connection would start
an operation nobody waits for, and its client, which saw the connection go,
asks the next replica for the same one. The wait starts when the server has finished
with its open requests, which it is given ``SB_CONNECTION_DRAIN_SECONDS`` for.
What stops the process for good has to leave room for both, or it ends the
wait: the pod's termination grace period on Kubernetes (a preStop sleep of
10 s, the drain of 10 s and the wait of 270 s end 290 s into its 300 s), the
service's ``stop_grace_period`` on Docker Swarm.

A core function that starts a thread for a route which answers 202 takes the
way to start it from the route (``start=operations.start``, as
``node_drain_steps`` does), so that thread is known here as well.

The set is this process's own threads. Nothing about it has to agree with
another replica: an operation is driven by the process that started it, and
the per-node restart claim is what tells the other processes about it.
"""
import asyncio
import contextlib
import logging
import threading
import time
from collections.abc import AsyncIterator, Callable
from typing import Any

logger = logging.getLogger(__name__)

_in_flight: set[threading.Thread] = set()
_lock = threading.Lock()
# Set while the application is stopping. This process's own state, like the
# set above: it is how an operation of this process learns that this process
# is on its way out.
_stopping = threading.Event()


class ApiStopping(Exception):
    """An operation was asked for while the API is stopping. It was not
    started; the request is to be sent again, to a replica that stays."""


def stopping() -> bool:
    """Whether the API is stopping. An operation that is a loop of passes (a
    device rebuild) asks between them and leaves, so the exit waits for the
    pass it is in and not for the hours the loop may run."""
    return _stopping.is_set()


def stop() -> None:
    """Say that the API is stopping: ``start`` refuses from here on, and a loop
    of passes leaves after the pass it is in.

    Under the lock ``start`` adds a thread under, so that none is added once
    the wait has looked at what is running."""
    with _lock:
        _stopping.set()


def start(target: Callable[..., Any], *, args: tuple = (), kwargs: dict[str, Any] | None = None,
          name: str | None = None) -> threading.Thread:
    """Run ``target`` on a thread the API waits for when it stops.

    Raises ``ApiStopping`` once the API is stopping. Whether it is, and the
    thread becoming known, are one step under the lock ``lifespan`` begins the
    stop under: a thread is either waited for or not started.

    An exception ``target`` raises ends the operation and is logged with the
    operation's name."""
    def run() -> None:
        try:
            target(*args, **(kwargs or {}))
        # The top of the thread, and its request was answered long ago:
        # whatever escaped the operation is logged here under the operation's
        # name, or it is only a traceback on stderr. Nothing is above this to
        # raise it to.
        except Exception:  # noqa: BLE001
            logger.exception("operation %s failed", threading.current_thread().name)
        finally:
            with _lock:
                _in_flight.discard(threading.current_thread())

    thread = threading.Thread(target=run, name=name or getattr(target, "__name__", "operation"))
    with _lock:
        if _stopping.is_set():
            raise ApiStopping(f"the API is stopping; {thread.name} was not started")
        _in_flight.add(thread)
    try:
        thread.start()
    except BaseException:
        with _lock:
            _in_flight.discard(thread)
        raise
    return thread


def in_flight() -> list[str]:
    """Names of the operations still running."""
    with _lock:
        return sorted(t.name for t in _in_flight if t.is_alive())


def wait(seconds: float) -> list[str]:
    """Wait for the operations in flight, ``seconds`` at most in all. Returns
    the names of those still running, which is empty when all have finished."""
    deadline = time.monotonic() + seconds
    while True:
        with _lock:
            running = [t for t in _in_flight if t.is_alive()]
        if not running:
            return []
        left = deadline - time.monotonic()
        if left <= 0:
            return sorted(t.name for t in running)
        running[0].join(left)


def lifespan(wait_seconds: float) -> Callable[[Any], contextlib.AbstractAsyncContextManager[None]]:
    """A FastAPI lifespan whose shutdown waits for the operations in flight.

    The server runs the shutdown after it has stopped taking requests and
    before it returns, so this is the last point at which the process can
    still decide to stay. It does not run it when it is told twice to stop;
    ``main`` calls ``stop`` for that case."""
    @contextlib.asynccontextmanager
    async def _lifespan(_app: Any) -> AsyncIterator[None]:
        _stopping.clear()
        try:
            yield
        finally:
            # Also when the server ends with an error: a loop of passes asks
            # ``stopping`` to leave.
            stop()
        running = in_flight()
        if running:
            logger.warning("stopping: waiting up to %ss for %s to finish", wait_seconds, running)
        left = await asyncio.to_thread(wait, wait_seconds)
        if left:
            logger.error("stopping with %s still running after %ss; they end with the process",
                         left, wait_seconds)
        elif running:
            logger.info("stopping: every operation has finished")

    return _lifespan
