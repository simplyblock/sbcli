"""Shared driver for the task runners.

A task runner is a long-lived service that polls FoundationDB for `JobSchedule`
tasks of one or more function names and advances each one. Historically every
runner hand-rolled its own ``while True`` loop, lease handling, retry ceiling and
error plumbing, which drifted apart. This module centralizes that skeleton so a
runner is reduced to a :class:`RunnerSpec` — most importantly a *handler* that
does only the domain work.

Handler contract
----------------
The handler is a callable ``handler(task) -> None``. It performs its domain work
(including mutating its own domain models — Backup, LVol, migration, … — and
writing those) but it MUST NOT touch task lifecycle state (``status`` /
``retry``) or call ``task.write_to_db`` for the task: the driver owns all of
that. The handler signals its outcome purely through ordinary Python control
flow:

- **return** (``None``) — the task is terminally complete → ``STATUS_DONE``,
  unless the spec's ``finish`` re-arms it (see *Terminal commit*).
- **raise** :class:`TaskDefer` — cannot proceed yet, blocked on external state.
  Suspend and re-poll next cycle; **no retry consumed**; no backoff.
- **raise** :class:`TaskProgress` — the work is under way and this poll found it
  unfinished. As TaskDefer, but the task stays RUNNING; runners that gate
  mutual exclusion on a RUNNING sibling depend on that.
- **raise** :class:`TaskRetry` (or any other, unexpected ``Exception``) — a
  retryable failure. Suspend, **consume a retry**, and back off before the next
  attempt. A failure whose message differs from the previous attempt's also
  fires the spec's ``on_failure`` alert.
- **raise** :class:`TaskAbort` — a permanent, non-retryable stop (missing param,
  object gone, "not needed"). Finish the task (``STATUS_DONE``) with the reason,
  unless the spec's ``finish`` re-arms it.

The task the handler receives is a frozen view: writing to it, or to its
``function_params``, raises :class:`~simplyblock_core.models.job_schedule.FrozenTaskError`.
The driver re-reads the row once the handler hands control back, so an in-memory
write there would be dropped — and silently dropping it is exactly what stalled
a migration indefinitely (2026-09-22). Two fields remain the handler's to set,
but it persists them itself:

- ``function_params`` — multi-cycle progress (``recovery_started``,
  ``merge_started``) — through :func:`checkpoint`.
- ``function_result`` — only when a message must survive a *successful* return,
  through :func:`set_result`. Every other outcome carries its message in the
  signal raised, which the driver records.

:func:`checkpoint` doubles as the cancellation probe a destructive handler
needs: it returns None when the task was canceled or finished underneath it. The
driver's pre-run re-fetch is authoritative for the *lifecycle* decisions it
makes, but it happens before the handler starts, and by the time a long handler
reaches its point of no return the task may have been canceled.

Terminal commit
---------------
Every terminal transition ends in one commit of the task row: DONE with the
result. A runner whose final step must land domain state in the SAME
transaction as that DONE supplies :attr:`RunnerSpec.finish`, which replaces the
driver's own commit and is told why the task ends (:class:`Ending`):
``SUCCEEDED`` (the handler returned), ``ABORTED`` (:class:`TaskAbort`),
``CANCELED`` (canceled before the handler ran) or ``GAVE_UP`` (retry ceiling).
It commits onto the row as it stands now and returns it, or None when it
committed nothing. It may also *re-arm* the task — commit it non-DONE — and the
driver then forgets it, so the next cycle dispatches it again with no backoff.
``on_finish`` runs only after a commit that left the row DONE. An exception from
``finish`` propagates exactly like one from the default commit: the worker logs
it, the row is not DONE, and the next cycle handles the task again. A hook falls
back to :func:`finish_done`, the driver's own commit, for the endings it does
not specialise.

DB errors are deliberately NOT caught: an unhandled ``get_clusters`` /
``get_job_tasks`` failure propagates out of :func:`serve`, exits the process
non-zero, and lets the orchestrator restart it with a fresh FDB connection.

Task writes are compare-and-set, never full-object writes: see
:meth:`TaskRunner._cas`.
"""
import datetime
import enum
import threading
import time
from collections.abc import Callable, Sequence
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass
from typing import Any

from simplyblock_core import constants, db_controller, utils
from simplyblock_core.controllers import control_plane_controller, tasks_controller
from simplyblock_core.models.job_schedule import JobSchedule

logger = utils.get_logger(__name__)

db = db_controller.DBController()

# Cap the per-task exponential backoff so a permanently-failing task can't grow
# its retry delay without bound.
_BACKOFF_CAP_SEC = constants.RESTART_TASK_EXEC_INTERVAL_MAX_SEC


class TaskDefer(Exception):
    """Handler signal: the task cannot proceed yet — blocked on external state.
    Suspend and re-poll next cycle without consuming a retry."""


class TaskProgress(Exception):
    """Handler signal: the work is under way and this poll found it unfinished.

    Like :class:`TaskDefer` it consumes no retry, but the task stays RUNNING
    rather than being suspended. That distinction is load-bearing: the
    migration family gates mutual exclusion on a sibling task being RUNNING
    (tasks_controller.get_active_node_mig_task), so suspending a migration
    between polls would let a second one start on the same node."""


class TaskRetry(Exception):
    """Handler signal: a retryable failure. Suspend, consume a retry, back off.

    Any other unexpected ``Exception`` from a handler is treated identically."""


class TaskAbort(Exception):
    """Handler signal: a permanent, non-retryable stop. Finish the task."""


class Ending(enum.Enum):
    """Why a task reaches its terminal commit; see :attr:`RunnerSpec.finish`."""

    SUCCEEDED = "succeeded"   # the handler returned
    ABORTED = "aborted"       # the handler raised TaskAbort
    CANCELED = "canceled"     # canceled before the handler ran
    GAVE_UP = "gave_up"       # the retry ceiling was reached


def _default_eligible(task: JobSchedule, cluster: Any) -> bool:
    return True


def _give_up_reason(task: JobSchedule) -> str:
    """Why a task stopped, not merely that it did.

    ``_fail`` leaves each attempt's reason in ``function_result``, so the row
    still carries it when the ceiling is finally reached. "max retry reached"
    on its own names a symptom and hides the cause: 160 failed cutover attempts
    once ended as "max retry reached (8/8)" with the cause overwritten and
    nothing logged, and three separate investigations could not name the
    failing branch (run 20260827_194551).
    """
    last = task.function_result
    return (f"max retry reached ({task.max_retry}) after: {last}"
            if last else "max retry reached")


def _commit(task: JobSchedule, apply: Callable[[JobSchedule], None],
            terminal: bool = False, context: str = "task-runner") -> JobSchedule | None:
    """Commit a change onto the task row as it exists NOW.

    Never a full-object ``write_to_db`` of ``task``: that copy was read before
    the handler ran, and a handler runs for minutes (node add, restart,
    migration). Writing it back reinstates every field another actor changed
    meanwhile — it un-cancels a task that ``cancel_pending_node_restart_tasks``
    canceled when the node came back ONLINE, and reclaims a lease another host
    has since taken. That pair of lost updates is what re-ran a restart against
    an already-recovered node (2026-07-29 double restart).

    Only the driver's own fields are written: ``status``, ``retry``, ``owner``
    and ``updated_at``. The handler's fields — ``function_result`` and
    ``function_params`` — are never copied from ``task``, because that copy was
    read before the handler ran. Carrying them over is what erased a migration's
    start marker and stalled it indefinitely (2026-09-22); handlers persist
    their own state through :func:`checkpoint` and :func:`set_result`.

    A terminal commit may finish a canceled task — that IS the cancellation
    being carried out; a non-terminal one would be reviving it.

    Returns the committed task, or None if another actor already owns the
    outcome — the caller must stop driving it.
    """
    now = str(datetime.datetime.now(datetime.UTC))
    won = {"ok": False}

    def _mutate(fresh: JobSchedule):
        if fresh.status == JobSchedule.STATUS_DONE:
            return False
        if not terminal and fresh.canceled:
            return False
        apply(fresh)
        fresh.updated_at = now
        won["ok"] = True
        return True

    committed = db.atomic_update(task, _mutate)
    if committed is None or not won["ok"]:
        logger.info(f"{context}: task {task.uuid} was finished or canceled "
                    f"concurrently; another actor owns the outcome")
        return None
    return committed


def _frozen_or_none(task: JobSchedule | None) -> JobSchedule | None:
    """Freeze what a handler-facing helper hands back.

    A handler carries on with the task these return, so they must reject writes
    for the same reason the driver's own hand-off does.
    """
    return None if task is None else task.frozen_view()


def checkpoint(task: JobSchedule, **params) -> JobSchedule | None:
    """Record handler progress on the task, mid-handler.

    For a long handler with a step that must not be repeated — a cleanup
    shutdown, an issued transfer — mark it done the moment it succeeds rather
    than when the handler returns, where a crash in between would lose the fact
    and repeat the step on the next attempt.

    Doubles as the cancellation probe such a handler needs anyway: returns the
    fresh task to carry on with, or None if the task was canceled or finished
    underneath it, in which case the handler must stop rather than proceed to
    the next destructive step.
    """
    def _apply(fresh: JobSchedule) -> None:
        fresh.function_params = dict(fresh.function_params, **params)

    return _frozen_or_none(_commit(task, _apply))


def drop_params(task: JobSchedule, *names: str, on_canceled: bool = False) -> JobSchedule | None:
    """Remove keys from the task's ``function_params``, atomically.

    The counterpart to :func:`checkpoint`, for a marker whose absence is what
    the next attempt reads — a migration start marker dropped so the attempt
    starts a fresh migration rather than polling the one that just errored.

    Like every handler write it is refused on a task canceled meanwhile, and
    returns None. ``on_canceled`` drops the keys from a canceled row as well,
    for a marker the task's terminal commit reads (:attr:`RunnerSpec.finish`):
    left behind by a refused write, it would be read as still true. The row
    stays canceled, and a DONE row is refused all the same.
    """
    def _apply(fresh: JobSchedule) -> None:
        fresh.function_params = {k: v for k, v in fresh.function_params.items()
                                 if k not in names}

    return _frozen_or_none(_commit(task, _apply, terminal=on_canceled))


def set_result(task: JobSchedule, message: str) -> JobSchedule | None:
    """Record the handler's outcome message on the task row.

    Only needed for a message that must survive a handler's *successful*
    return. Every other outcome carries its message in the signal it raises
    (``TaskDefer("…")``), which the driver records for you.

    Returns the fresh task, or None if the task was canceled or finished
    underneath the handler.
    """
    def _apply(fresh: JobSchedule) -> None:
        fresh.function_result = message

    return _frozen_or_none(_commit(task, _apply))


def finish_done(task: JobSchedule, result: str,
                context: str = "task-runner") -> JobSchedule | None:
    """The driver's own terminal commit: DONE with ``result``.

    A spec's ``finish`` hook calls it for the endings it does not specialise.
    Finishes a canceled task (that is the cancellation being carried out) and
    refuses one already DONE. Returns the committed task, or None if another
    actor already owns the outcome.
    """
    def _apply(fresh: JobSchedule) -> None:
        fresh.status = JobSchedule.STATUS_DONE
        fresh.function_result = result

    return _commit(task, _apply, terminal=True, context=context)


def rearm(task: JobSchedule, result: str, context: str = "task-runner",
          drop_params: Sequence[str] = (), count_param: str = "") -> JobSchedule | None:
    """A spec's ``finish`` hook keeps the task instead of ending it.

    For a task whose handler has taken something down that only the handler
    puts back: ending it, by a cancellation or at the retry ceiling, would
    leave that state for good. The row is committed NEW with ``result``, the
    cancellation cleared and the retry count back at zero, so the next cycle
    dispatches it again; both would otherwise end it again before the handler
    runs. ``drop_params`` names the ``function_params`` keys the next attempt
    must not find. ``count_param`` names a key that counts how often the task
    was kept: the retry count starts over each time, so it is the only number
    that tells a task that is stuck from one that is slow. Refuses a row
    already DONE. Returns the committed task, or None if another actor already
    owns the outcome.
    """
    def _apply(fresh: JobSchedule) -> None:
        fresh.status = JobSchedule.STATUS_NEW
        fresh.canceled = False
        fresh.retry = 0
        fresh.function_result = result
        if drop_params or count_param:
            params = {k: v for k, v in fresh.function_params.items() if k not in drop_params}
            if count_param:
                params[count_param] = int(params.get(count_param) or 0) + 1
            fresh.function_params = params

    return _commit(task, _apply, terminal=True, context=context)


@dataclass
class RunnerSpec:
    """Describes one task runner. ``function_names`` and ``handler`` are the only
    required fields; the rest default to a simple serial runner."""

    function_names: Sequence[str]
    handler: Callable[..., None]
    name: str = "task-runner"
    # Pure, side-effect-free "can I run this task right now?" predicate. The
    # default always-eligible keeps simple runners trivial. A task judged
    # ineligible is skipped this cycle without a lease claim or a write, exactly
    # like the ad-hoc IN_ACTIVATION / same-node-sibling gates it replaces.
    is_eligible: Callable[[JobSchedule, Any], bool] = _default_eligible
    interval: float = constants.TASK_EXEC_INTERVAL_SEC
    # Serial by default. > 1 runs tasks on a thread pool of this size.
    concurrency: int = 1
    # Optional per-key mutual exclusion for concurrent mode: two tasks whose
    # exclusion_key() is equal never run at the same time (e.g. one restart per
    # node). Ignored when concurrency == 1.
    exclusion_key: Callable[[JobSchedule], Any] | None = None
    # Optional cleanup, called once the task has reached STATUS_DONE and been
    # written — whichever way it got there (handler success, TaskAbort, cancel
    # or retry ceiling). For releasing state the task held, which would
    # otherwise leak on the terminal paths the handler never sees. Runs only
    # for the caller that won the terminal transition, and not when ``finish``
    # re-arms the task instead.
    on_finish: Callable[[JobSchedule], None] | None = None
    # Optional terminal commit, called with (task, ending, result) in place of
    # the driver's own DONE write on every terminal transition. For a runner
    # whose final step must commit domain state in the same transaction as
    # DONE, which ``on_finish`` cannot do: it runs after the commit, at most
    # once. The hook commits onto the row as it stands now (``task`` is a
    # frozen copy, read before the call) and returns the row as committed, or
    # None when it committed nothing. A returned row that is not DONE re-arms
    # the task: no ``on_finish``, no backoff, the next cycle dispatches it
    # again. Endings it does not specialise go to ``finish_done``.
    finish: Callable[[JobSchedule, Ending, str], JobSchedule | None] | None = None
    # Optional alert, called with (task, reason) when a task fails with a
    # message DIFFERENT from the one its previous attempt recorded. For a
    # failure an operator must see in the cluster event log rather than only in
    # `sbctl task list` — a repeat of the same message is not re-reported, so a
    # cause that persists for hours writes one event, not one per attempt.
    # Never called for a TaskDefer: waiting on external state is not failing.
    on_failure: Callable[[JobSchedule, str], None] | None = None
    # Optional per-task, per-cycle "must this one run to completion before the
    # loop moves on?". Defaults to serializing exactly when the pool has a
    # single worker. A runner whose mode depends on live cluster state (node
    # restart fans out only for a drained suspension or a fully-dead failure
    # domain) supplies a predicate instead of a fixed concurrency.
    serialize: Callable[[JobSchedule, Any], bool] | None = None
    # Optional per-cluster work, run once each cycle after that cluster's tasks
    # are dispatched. For upkeep a runner owns that is not attached to any task
    # — the restart runner's watchdog for nodes left in a transitional state
    # with no task owning them. Failures are logged, never fatal.
    on_cycle: Callable[[Any], None] | None = None
    # Optional delay-before-next-attempt for a task that consumed a retry,
    # given the new retry count. Defaults to interval * 2**(retry-1), capped.
    # A runner whose recovery curve is tuned to its own workload (node restart
    # holds a steady lead-in cadence before backing off) supplies its own.
    backoff: Callable[[int], float] | None = None
    # Hand the cycle's task list to the handler as a second argument.
    #
    # A handler should reason about its own task, not its siblings. The cutover
    # runner is the exception that forces this: its lvstore claim has to know
    # which other tasks hold the same lvstore, and answering that from inside
    # the handler costs a full task-table scan per unclaimed task per pass —
    # over 30 days of history, since ``get_job_tasks`` returns DONE rows too and
    # nothing prunes them sooner (``TASKS_RETENTION_PERIOD_SEC``). The driver
    # has just read exactly that list, so handing it over removes the rescan for
    # nothing.
    #
    # This is deliberately the interim shape. The claim is really a cross-host
    # mutual exclusion, and it belongs here as a generalization of
    # ``exclusion_key`` — one *cohort* per resource rather than one task, so a
    # consistency group cuts over together — which would drop the coupling
    # entirely and also subsume the per-task node scans in the jc-comp and
    # migration runners. Until that exists, this flag keeps the cost off the DB
    # and keeps the coupling in one declared place instead of spreading it.
    wants_cycle_tasks: bool = False
    # Poll interval for the next pass, computed from the tasks seen in this one.
    # For a runner whose useful cadence depends on what is in flight: the cutover
    # runner polls fast only while a cutover is converging, and at the ordinary
    # cadence otherwise. ``interval`` stays the fallback and the unit of retry
    # backoff.
    dynamic_interval: Callable[[Sequence[JobSchedule]], float] | None = None
    # Optional per-cluster "has the state my tasks wait on changed?" key,
    # computed once per cycle. When it differs from the previous cycle's, the
    # in-memory retry backoff of every task of that cluster is dropped, so a
    # task that failed on e.g. "not the leader" is retried at once when
    # leadership or a node status changes instead of after up to
    # RESTART_TASK_EXEC_INTERVAL_MAX_SEC (two-node campaign c1, B6: rebuilds
    # resumed only after a forced service restart). A failing key is logged
    # and ignored.
    backoff_reset_key: Callable[[Any], Any] | None = None

    def __post_init__(self) -> None:
        if self.concurrency < 1:
            raise ValueError("concurrency must be >= 1")


class TaskRunner:
    """Drives the tasks matched by a :class:`RunnerSpec`. See module docstring
    for the handler contract."""

    def __init__(self, spec: RunnerSpec):
        self.spec = spec
        self._executor = ThreadPoolExecutor(max_workers=spec.concurrency,
                                            thread_name_prefix=spec.name)
        self._lock = threading.Lock()
        # task uuid -> Future-in-flight guard (this host), so the dispatch loop
        # never hands the same task to two workers. Cross-host duplicate
        # execution is prevented separately by the per-task lease.
        self._inflight: set = set()
        self._inflight_keys: dict = {}   # exclusion key -> task uuid
        self._next_attempt: dict = {}     # task uuid -> earliest retry timestamp
        self._reset_keys: dict = {}       # cluster id -> last backoff_reset_key

    # -- public entrypoint --------------------------------------------------

    def run(self) -> None:
        logger.info(f"Starting {self.spec.name}...")
        while True:
            # A control plane that does not lead its stretched cluster runs no
            # tasks (docs/stretched-control-plane.md); a non-stretched
            # deployment passes straight through.
            control_plane_controller.wait_until_services_enabled(self.spec.name)
            # DB errors are intentionally uncaught: they propagate out, exit the
            # process, and the orchestrator restarts us with a fresh FDB client.
            clusters = db.get_clusters()
            seen: list = []
            if not clusters:
                logger.error("No clusters found!")
            else:
                for cl in clusters:
                    cluster_tasks = db.get_job_tasks(cl.get_id(), reverse=False)
                    seen.extend(cluster_tasks)
                    self._maybe_reset_backoff(cl, cluster_tasks)
                    for task in cluster_tasks:
                        if task.function_name not in self.spec.function_names:
                            continue
                        if task.status == JobSchedule.STATUS_DONE:
                            self._forget(task.uuid)
                            continue
                        self._dispatch(task, cl, cluster_tasks)
                    self._run_cycle_hook(cl)
            time.sleep(self._interval_for(seen))

    def _maybe_reset_backoff(self, cluster: Any, tasks: Sequence[JobSchedule]) -> None:
        if self.spec.backoff_reset_key is None:
            return
        try:
            key = self.spec.backoff_reset_key(cluster)
        except Exception as e:  # noqa: BLE001 - a reset is an optimisation
            logger.warning(f"{self.spec.name}: backoff reset key for cluster "
                           f"{cluster.get_id()} failed: {e}")
            return
        cid = cluster.get_id()
        previous = self._reset_keys.get(cid)
        self._reset_keys[cid] = key
        if previous is None or previous == key:
            return
        with self._lock:
            dropped = [t.uuid for t in tasks if self._next_attempt.pop(t.uuid, None) is not None]
        if dropped:
            logger.info(f"{self.spec.name}: cluster {cid} state changed (leadership or "
                        f"node status); retrying {len(dropped)} backed-off task(s) now")

    def _interval_for(self, tasks: Sequence[JobSchedule]) -> float:
        if self.spec.dynamic_interval is None:
            return self.spec.interval
        return self.spec.dynamic_interval(tasks)

    def _run_cycle_hook(self, cluster: Any) -> None:
        if self.spec.on_cycle is None:
            return
        # Upkeep failing must not stop the loop from serving tasks — but a DB
        # error still propagates, since that means the process should exit.
        try:
            self.spec.on_cycle(cluster)
        except Exception as e:  # noqa: BLE001 - upkeep failure is not fatal
            logger.error(f"{self.spec.name}: cycle hook failed for "
                         f"cluster {cluster.get_id()}: {e}")
            logger.exception(e)

    # -- dispatch -----------------------------------------------------------

    def _dispatch(self, task: JobSchedule, cluster: Any,
                  cycle_tasks: Sequence[JobSchedule]) -> None:
        uuid = task.uuid
        # Backoff gate: a task not yet due is skipped so a waiting task does not
        # block the others behind it (the loop revisits every task each cycle).
        # Not a canceled one: the backoff paces retries of the handler, and a
        # canceled task runs no handler -- _process just finishes it. Gated
        # here, a cancel waited out the retry delay, up to an hour at the cap,
        # with the row showing as an open task the whole time (Talos lab
        # 2026-12-06: `sbctl cluster cancel-task` on a suspended node_add, and
        # the two migrations a removal took over at retry 13). `task` is this
        # cycle's read of the row, so a cancel is seen on the next cycle.
        if not task.canceled and time.time() < self._next_attempt.get(uuid, 0):
            return

        with self._lock:
            if uuid in self._inflight:
                return
            key = self.spec.exclusion_key(task) if self.spec.exclusion_key else None
            if key is not None and key in self._inflight_keys:
                return
            self._inflight.add(uuid)
            if key is not None:
                self._inflight_keys[key] = uuid

        # Single dispatch path: serialized execution submits to the pool and
        # waits, rather than running inline. A split — one branch registering
        # in-flight and another not — is what let a dispatch-mode flip
        # mid-restart re-enter a task that was still running, and force-shut an
        # already-recovered node (2026-07-29 double restart). Going through the
        # registry either way makes a flip harmless in both directions.
        future = self._executor.submit(self._process_worker, task, cluster,
                                       cycle_tasks)
        if self._serialized(task, cluster):
            future.result()

    def _serialized(self, task: JobSchedule, cluster: Any) -> bool:
        if self.spec.serialize is not None:
            return self.spec.serialize(task, cluster)
        return self.spec.concurrency == 1

    def _process_worker(self, task: JobSchedule, cluster: Any,
                        cycle_tasks: Sequence[JobSchedule]) -> None:
        # A worker crash must be contained to this task, never kill the service
        # loop or leave the task wedged in the in-flight set.
        try:
            self._process(task, cluster, cycle_tasks)
        except Exception as e:  # noqa: BLE001 - contain crash to this worker
            logger.error(f"{self.spec.name}: task {task.uuid} crashed in worker: {e}")
            logger.exception(e)
        finally:
            self._release_inflight(task.uuid)

    # -- per-task lifecycle -------------------------------------------------

    def _process(self, task: JobSchedule, cluster: Any,
                 cycle_tasks: Sequence[JobSchedule]) -> None:
        uuid = task.uuid

        # Pre-run skip-gate 1 — eligibility (pure, no write): not ready yet.
        if not self.spec.is_eligible(task, cluster):
            return

        # Pre-run skip-gate 2 — lease: another live host owns this task.
        if not tasks_controller.claim_task(task):
            logger.info(f"{self.spec.name}: task {uuid} owned by another runner host; skipping")
            return

        # Authoritative re-fetch AFTER the claim: claim_task mutated the DB row
        # (owner / updated_at) but not this local object, and the lifecycle
        # decisions below — canceled, retry ceiling — must be made on the row as
        # it stands, not on whatever the dispatch loop happened to read.
        task = db.get_task_by_id(uuid)
        if task is None or task.status == JobSchedule.STATUS_DONE:
            self._forget(uuid)
            return

        if task.canceled:
            self._finish(task, "canceled", Ending.CANCELED)
            return
        if 0 <= task.max_retry <= task.retry:
            reason = _give_up_reason(task)
            logger.error(f"{self.spec.name}: task {uuid} gave up: {reason}")
            self._finish(task, reason, Ending.GAVE_UP)
            return

        if task.status != JobSchedule.STATUS_RUNNING:
            running = self._cas(task, self._to(JobSchedule.STATUS_RUNNING))
            if running is None:
                self._forget(uuid)
                return
            task = running

        # What the row said before this attempt. Used twice below: to tell a
        # repeated failure from a new one, and to tell a result this attempt
        # produced from one left behind by an earlier attempt.
        previous_result = task.function_result

        # The handler's signal, held while the row is re-read: the outcome is
        # decided before the re-read and recorded after it. None == returned.
        signal: Exception | None = None
        try:
            # Heartbeat the lease for the duration of the handler: TASK_LEASE_TTL
            # is far shorter than a node-add / restart / migration, so a lease
            # refreshed only on task writes would go stale mid-handler and let a
            # second host claim and double-drive the task.
            with tasks_controller.task_lease_heartbeat(task):
                # A frozen view, never the driver's own object: the handler
                # persists its state itself, and a write to what it was handed
                # would be dropped by the re-read below. Frozen, that write
                # raises instead of vanishing.
                if self.spec.wants_cycle_tasks:
                    self.spec.handler(task.frozen_view(), cycle_tasks)
                else:
                    self.spec.handler(task.frozen_view())
        except Exception as e:  # noqa: BLE001 - contain any handler failure
            signal = e
            if not isinstance(e, (TaskProgress, TaskDefer, TaskAbort, TaskRetry)):
                logger.error(f"{self.spec.name}: task {uuid} handler raised: {e}")
                logger.exception(e)

        # Re-read before recording the outcome. The handler may have committed
        # to the row (checkpoint / set_result) and the copy above predates that,
        # so every decision and write from here on is made against what the
        # handler actually persisted.
        task = db.get_task_by_id(uuid)
        if task is None:
            self._forget(uuid)
            return

        if isinstance(signal, TaskProgress):
            self._progress(task, str(signal))
        elif isinstance(signal, TaskDefer):
            self._defer(task, str(signal))
        elif isinstance(signal, TaskAbort):
            self._finish(task, str(signal) or "aborted", Ending.ABORTED)
        elif isinstance(signal, TaskRetry):
            self._fail(task, str(signal) or "retry", previous_result)
        elif signal is not None:
            self._fail(task, f"unhandled error: {signal}", previous_result)
        else:
            self._succeed(task, previous_result)

    # -- outcome transitions (with RunnerSpec.finish, the only task writes) --

    def _cas(self, task: JobSchedule, apply: Callable[[JobSchedule], None],
             terminal: bool = False) -> JobSchedule | None:
        return _commit(task, apply, terminal=terminal, context=self.spec.name)

    @staticmethod
    def _to(status: str, result: str | None = None) -> Callable[[JobSchedule], None]:
        def _apply(task: JobSchedule) -> None:
            task.status = status
            if result is not None:
                task.function_result = result
        return _apply

    def _succeed(self, task: JobSchedule, previous_result: str = "") -> None:
        # "completed" unless the handler recorded something itself this attempt.
        # A result equal to what the row already held before the handler ran was
        # left by an earlier attempt — a failure message, or the last progress
        # report — and must not become this task's final word.
        result = task.function_result
        if not result or result == previous_result:
            result = "completed"
        self._write_terminal(task, result, Ending.SUCCEEDED)

    def _finish(self, task: JobSchedule, result: str, ending: Ending) -> None:
        """Terminal DONE for a non-handler-success reason (canceled, max retry,
        abort), unless the spec's ``finish`` re-arms the task."""
        self._write_terminal(task, result, ending)

    def _write_terminal(self, task: JobSchedule, result: str, ending: Ending) -> None:
        if self.spec.finish is None:
            committed = finish_done(task, result, context=self.spec.name)
        else:
            committed = self.spec.finish(task.frozen_view(), ending, result)
        self._forget(task.uuid)
        if committed is not None and committed.status != JobSchedule.STATUS_DONE:
            logger.info(f"{self.spec.name}: task {task.uuid} re-armed as "
                        f"{committed.status} by the spec's finish ({ending.name})")
            return
        if committed is None or self.spec.on_finish is None:
            # Losing the transition means someone else finished the task and
            # owns its cleanup too; running it here would release the resource
            # twice.
            return
        # Cleanup runs after the terminal write, so a hook that inspects the
        # task's own state (a lock held until no active task remains) sees it
        # as finished. A failing hook must not take the loop down with it.
        try:
            self.spec.on_finish(committed)
        except Exception as e:  # noqa: BLE001 - cleanup failure is not fatal
            logger.error(f"{self.spec.name}: task {task.uuid} on_finish failed: {e}")
            logger.exception(e)

    def _progress(self, task: JobSchedule, reason: str) -> None:
        # Status stays RUNNING — see TaskProgress. The commit still happens, to
        # record the progress message and refresh the lease.
        if self._cas(task, self._to(JobSchedule.STATUS_RUNNING, reason or None)) is None:
            self._forget(task.uuid)
            return
        self._clear_backoff(task.uuid)

    def _alert(self, task: JobSchedule, reason: str) -> None:
        if self.spec.on_failure is None:
            return
        # As on_finish: a hook that cannot record its alert must not turn a
        # retryable task failure into a dead runner.
        try:
            self.spec.on_failure(task, reason)
        except Exception as e:  # noqa: BLE001 - alerting failure is not fatal
            logger.error(f"{self.spec.name}: task {task.uuid} on_failure failed: {e}")
            logger.exception(e)

    def _defer(self, task: JobSchedule, reason: str) -> None:
        if self._cas(task, self._to(JobSchedule.STATUS_SUSPENDED, reason or None)) is None:
            self._forget(task.uuid)
            return
        self._clear_backoff(task.uuid)

    def _fail(self, task: JobSchedule, reason: str, previous_result: str = "") -> None:
        """Record a failed attempt: message, retry count, suspension, backoff.

        This is the only place a failure message is written, which is what lets
        a later successful attempt tell one apart from its own result — see
        :meth:`_succeed`. The message therefore has to land on the row here
        rather than being left on a copy for someone else to carry over.
        """
        logger.error(f"{self.spec.name}: task {task.uuid} failed: {reason}")

        def _apply(fresh: JobSchedule) -> None:
            fresh.retry += 1
            fresh.status = JobSchedule.STATUS_SUSPENDED
            fresh.function_result = reason

        committed = self._cas(task, _apply)
        if committed is None:
            self._forget(task.uuid)
            return
        # As on_finish: alert only for the caller that recorded the outcome, and
        # only once per distinct message — a cause that persists for hours must
        # not write one event per attempt.
        if reason != previous_result:
            self._alert(committed, reason)
        # Back off on the committed retry count, not the stale local one.
        with self._lock:
            self._next_attempt[task.uuid] = time.time() + self._backoff_delay(committed.retry)

    # -- bookkeeping --------------------------------------------------------

    def _backoff_delay(self, retry: int) -> float:
        if retry <= 0:
            return 0.0
        if self.spec.backoff is not None:
            return self.spec.backoff(retry)
        exp = min(retry - 1, 16)  # guard the shift against absurd retry counts
        return min(self.spec.interval * (2 ** exp), _BACKOFF_CAP_SEC)

    def _clear_backoff(self, uuid: str) -> None:
        with self._lock:
            self._next_attempt.pop(uuid, None)

    def _release_inflight(self, uuid: str) -> None:
        with self._lock:
            self._inflight.discard(uuid)
            for key, owner_uuid in list(self._inflight_keys.items()):
                if owner_uuid == uuid:
                    del self._inflight_keys[key]

    def _forget(self, uuid: str) -> None:
        with self._lock:
            self._next_attempt.pop(uuid, None)
            self._inflight.discard(uuid)
            for key, owner_uuid in list(self._inflight_keys.items()):
                if owner_uuid == uuid:
                    del self._inflight_keys[key]


def serve(spec: RunnerSpec) -> None:
    """Instantiate and run the driver for ``spec`` (a runner's ``main``)."""
    TaskRunner(spec).run()
