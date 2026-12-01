"""log_foundry — consistent, structured logs per decorated function call."""

from importlib.metadata import PackageNotFoundError
from importlib.metadata import version as _dist_version

from log_foundry import _fork, _lifecycle
from log_foundry.api import critical, debug, error, info, set_baggage, warning
from log_foundry.config import Config, configure, get_config
from log_foundry.context import (
    current_baggage_header,
    current_trace_context,
    current_traceparent,
    get_baggage,
    reset_context,
)
from log_foundry.decorator import continue_trace, trace
from log_foundry.results import ContinueResult, FlushResult
from log_foundry.sinks.base import (
    Sink,
    SinkDeliveryError,
    SinkLosses,
    flush_sink,
    read_losses,
)
from log_foundry.sinks.verdict import (
    Outcome,
    SinkCounters,
    Verdict,
    emit_via_deliver,
    read_deliver,
)
from log_foundry.worker import DEFAULT_SHUTDOWN_TIMEOUT, DEFAULT_SWAP_TIMEOUT, EventLedger, Health

try:
    __version__ = _dist_version("log-foundry")
except PackageNotFoundError:
    __version__ = "0.0.0"

_fork.install()


@_lifecycle.runs_held
def flush(timeout: float | None = 5.0) -> FlushResult:
    """Drains buffered events through the sink without closing it.

    This is the drain for a process that is frozen rather than exited — an AWS Lambda handler
    must drain before it returns, but will be invoked again on the same warm container. Call it
    in a ``finally``: the invocation worth logging is the one that failed. It raises only at
    entry, and only for a bad ``timeout`` argument, before anything is drained. Unlike
    :func:`shutdown` the background worker stays alive and the sink stays open, so logging
    continues normally afterwards.

    **It sweeps every open span first** (SPEC-091). The caller's own spans ship whole, their
    ``span.start`` included, as the call's context sees them; every other thread's and task's
    open span hands over what it has buffered past its ``span.start``, which stays on the span
    until it closes. So the events a call carries are those submitted before it and those its
    sweeps took from open spans. The worker also sweeps every open span about once a flush
    interval on its own.

    Called from inside a ``sink_factory``, while the factory runs, an emit on another thread
    that would wait for that build refuses instead, for the length of this call: the wait here can
    be on a drain thread that is itself waiting for the factory (``_lifecycle.yielding``).

    Args:
      timeout: Seconds to wait for the drain. ``None`` waits indefinitely, which is unsafe in
        any environment with an execution deadline — it converts "some logs were lost" into
        "the invocation timed out". ``inf``, or any value above ``threading.TIMEOUT_MAX``, waits
        as ``None`` does (SPEC-066 FR-004); zero or a negative does not wait. A ``bool`` or a
        number subclass is read as the exact ``int`` or ``float`` it holds.

    Returns:
      A :class:`FlushResult`. Truthy when the drain that carried the events submitted before this
      call, and those its sweeps took from open spans, finished and abandoned no batch while the
      call was outstanding, not merely that a drain took place. A truthy result can still carry
      loss: a sink that settles a run having dropped events does not make it falsy, and the
      result's ``lost`` and its five counts say what the process lost while the call ran
      (SPEC-089). The counts are process-wide and so
      over-count, and a zero count covers only the terms the event ledger counts; a loss a sink
      takes inside an ``emit`` that returned stays in :func:`health`'s ``sink``. A call whose
      drain dies under it waits, within its ``timeout``, until that drain has debited what it
      held, which is before the drain writes its stderr line, so the wait never includes that
      write. The counts are read as :func:`health` reads the ledger, under the ledger's
      registration lock, so a call made while another thread holds it for a first credit or a
      fold waits for that brief section first.
      Falsy carries a ``reason`` naming which outcome occurred: ``"timed-out"``, ``"retired"``,
      ``"thread-died"``, ``"queue-full"``, ``"abandoned"``, ``"sink-flush"`` or
      ``"re-entrant"``. ``"sink-flush"`` means the queue drained but the sink could not empty its
      own client buffer (SPEC-036 FR-002). ``"re-entrant"`` means the call was made where it
      would wait on itself and returned at once having done nothing: on the background drain
      thread, from a sink's ``emit`` (SPEC-097 FR-003), or from a signal handler or finalizer
      that interrupted the library inside one of its lock sections (FR-004). It is falsy rather
      than ``False``:
      ``if flush():`` is unchanged, but ``flush() is True`` can no longer hold, which is why the
      type had to change before ``1.0.0`` rather than after (SPEC-034 FR-007). Events submitted
      concurrently by another thread may or may not be included, since the caller cannot have
      meant those, and a batch lost before the call belongs to :func:`health`.

    Raises:
      TypeError: If ``timeout`` is not an ``int``, a ``float`` or ``None``.
      ValueError: If ``timeout`` is NaN.
      BaseException: A ``KeyboardInterrupt`` or ``SystemExit`` raised by a sink's own
        ``log_foundry_stop_signal`` setter when this call is the first to hand that sink its
        signal; an ``Exception`` from the setter is absorbed and announced.
    """
    from log_foundry._lifecycle import _flush_worker, yielding
    from log_foundry.sinks._retry import wait_budget

    timeout = wait_budget(timeout, "timeout")
    with yielding():
        return _flush_worker(timeout)


@_lifecycle.runs_held
def health() -> Health:
    """Snapshots the background worker's delivery counters (SPEC-017 FR-005).

    A non-zero ``dropped`` means the queue filled and submissions were discarded to keep your
    code non-blocking, and a non-zero ``failed_batches`` means a sink stayed broken through the
    whole retry budget — both are losses the library absorbs on purpose, and this is how you
    notice them. A non-``None`` ``stopped_reason`` is worse than either: the background thread
    died on that exception type, so nothing further will be delivered at all (SPEC-019). A
    ``retired`` worker still being handed events is the same total loss arrived at from the
    other direction — someone called :func:`shutdown` in a process that logs again (SPEC-030)::

        h = log_foundry.health()
        if h.dropped or h.failed_batches or h.stopped_reason or h.incomplete_swaps or (
            h.sink and (h.sink.dropped or h.sink.failed)
        ) or (h.retired and h.submitted_after_shutdown) or h.orphan_lost or h.in_span_lost:
            ...  # raise an alert; logs were silently lost

    ``orphan_lost`` and ``in_span_lost`` are the two terms that do **not** describe the worker
    (SPEC-036 FR-003). A level call made with no active span emits on the caller's own thread, and
    an event that cannot be *built* never reaches a queue at all — so every other field here
    describes machinery those two losses never touched, and a process that only logs outside a
    span read all zeros over total loss until they existed. They stay separate because one can
    mean the destination or the data and the other never the destination — the data, or no drain
    thread at all (SPEC-050 FR-003); their sum is a number nobody can act on.

    ``retired`` alone is not a fault — a process that shuts down and then stops logging is
    doing the right thing, which is why it is paired with the count rather than alerted on.
    ``closing_sinks`` is deliberately absent for the same kind of reason: it is briefly non-zero
    during a perfectly healthy sink swap, so alerting on a single reading would fire on correct
    use. It is a gauge to watch over time, not a term in this test.

    Args:
      None.

    Returns:
      The snapshot: ``queued``, ``dropped``, ``failed_batches``, ``stopped_reason``, ``sink``,
      ``retired``, ``submitted_after_shutdown``, ``incomplete_swaps``, ``closing_sinks``,
      ``inherited_sink``, ``orphan_lost``, ``in_span_lost`` and ``events`` — every field, since a
      counter documented nowhere is a loss nobody looks for. ``retired`` says
      :func:`shutdown` was called, and ``submitted_after_shutdown`` counts events accepted
      afterwards, which are queued where nothing will drain them — non-zero together, that is
      the ``shutdown()``-per-invocation mistake, and the remedy is :func:`flush`.
      ``incomplete_swaps`` counts late ``configure(sink=...)`` calls whose drain of the
      previous sink could not be confirmed, leaving that sink open. ``closing_sinks`` is the
      odd one out — a live gauge rather than a counter, reporting how many swapped-out sinks
      are inside ``close()`` right now, so a destination stuck there is visible at all; it
      falls back to zero on its own, and only a *persistently* non-zero reading is a fault.
      ``sink`` is the configured sink's own
      :class:`~log_foundry.sinks.base.SinkLosses` — loss the sink absorbed rather than the
      worker (SPEC-026) — and is ``None`` when no worker exists or the sink reports nothing.
      Note ``sink`` describes whichever sink is live now, so a swap takes the previous sink's
      absorbed losses out of the snapshot with it.
      Its ``dropped`` is not the worker's: the worker's is backpressure at the queue, the
      sink's is an event that never reached the wire, and the stderr line names which. Its
      ``failed`` is an upper bound on loss rather than a count of it, since a sink that raises
      on total failure counts the attempt and hands the batch back for the worker to retry.
      ``inherited_sink`` is a state and not a fault: it says **whether** the sink this process
      last installed for delivery is one it inherited across a ``fork`` and may not release,
      which is what explains a handle still open after :func:`shutdown` (SPEC-042). ``orphan_lost`` and ``in_span_lost``
      are the two terms above that describe no worker at all, and the alert idiom ends on them. A
      process that has never logged has no worker, and asking does not create one — the
      snapshot is simply zeroed, except for ``retired``, which stays truthful even for a
      process that only ever logged outside a span and so built no worker at all (SPEC-031
      FR-006). Valid after :func:`shutdown`.
      ``events`` is the :class:`EventLedger` (SPEC-088): every accepted event in the one term it
      is in now, counted in events — ``accepted``; the gauges ``open_spans``, ``queued`` and
      ``in_flight``; the exits ``delivered`` and ``skipped``; and the losses ``in_span_lost``,
      ``orphan_lost``, ``overflow_lost``, ``batch_lost``, ``sink_lost``, ``drain_lost`` and
      ``stranded`` — with ``unaccounted``, the events the terms cannot place, which is zero in a
      correct library. A process with no worker reports one too.

    Raises:
      None.
    """
    from log_foundry._lifecycle import _worker_health

    return _worker_health()


@_lifecycle.runs_held
def shutdown(timeout: float | None = DEFAULT_SHUTDOWN_TIMEOUT) -> None:
    """Flushes buffered events and closes the sink, blocking until drained.

    It retires the background worker it stops — that worker never comes back. A later call closes
    what was written since and stops a worker started since. Do not call it per-invocation in a
    serverless handler: after the first invocation on a warm container, every span on that
    container is counted rather than delivered; use :func:`flush` there. The exit runs the same
    drain through ``atexit``, so call it explicitly only when you want to be certain the tail of
    the queue reached the sink before a fast process exit (SPEC-004 FR-005).

    **It does not close a sink handed to** :func:`configure` **that nothing was written to**
    (SPEC-112 FR-002, Andrew's rulings Q2 and Q16): a ``shutdown()`` that found no worker is not
    terminal, so a later log can still reach that sink. The exit closes it, once, when it is the
    package's own; a sink of your own class you close yourself.

    **Logging afterwards takes one of two shapes**, depending on whether this call stopped a
    worker (SPEC-078 FR-004). After a ``shutdown()`` that **stopped a background worker**, a span
    is accepted and undeliverable: it is queued on the retired worker, nothing drains it, and it
    is not silent — :func:`health` reports ``retired`` with a non-zero
    ``submitted_after_shutdown``, and the first such submission writes one stderr line (SPEC-030).
    That pair is the reading that catches the mistake above. After a ``shutdown()`` that **found
    no worker** — a process that only logged outside spans — the next span starts a fresh worker
    and is delivered (SPEC-044 FR-001), and ``retired`` stays true. In both shapes a level call
    outside a span reaches the configured sink, as the paragraph below says.

    A process that only ever logged **outside** a span built no worker, and this used to be a
    no-op there, leaving the sink open forever: every event lost on a sink whose ``close()`` is
    what delivers them, the flush and the resource on a synchronous one. It now closes that
    sink — exactly once, and without creating a worker to do it — and ``health().retired``
    reads ``True`` afterwards rather than staying vacuously ``False`` (SPEC-031 FR-006). A
    later level call reaches a closed sink, so a sink that guards its own post-close state
    refuses it and one stderr line is written; a stateless one such as ``StdoutSink`` still
    accepts it (SPEC-032).

    Called from inside a ``sink_factory``, while the factory runs, an emit on another thread
    that would wait for that build refuses instead, for the length of this call: the wait here can
    be on a drain thread that is itself waiting for the factory (``_lifecycle.yielding``).

    **Called from a sink's own code, it never waits on the call it is inside** (SPEC-097). During
    a ``shutdown()`` — from a sink's ``close()``, say — it returns at once: the running stop is
    its effect. During ``configure(sink=...)`` it returns at once and the stop runs when that
    ``configure()`` finishes, before it returns, within its swap budget; a close that stop starts
    and that outlives the budget goes on in the background, counted in
    ``health().closing_sinks``. **Called from a signal handler or finalizer that interrupted the
    library inside one of its lock sections**, it returns at once and runs when the interrupted
    call returns, before any later stop; a handler that then calls ``os._exit()`` drains nothing.

    Args:
      timeout: Seconds bounding the wait for the background thread and, carved from the same
        budget, a short grace for any sink still closing after a late ``configure(sink=...)``
        (SPEC-027 FR-004, SPEC-030 FR-003). The same grace, spent once, also bounds a wait for a
        ``configure(sink=...)`` still in flight on another thread to take effect, so the sink it
        installs is closed by this call rather than left open. It does **not** bound the live sink's own
        ``close()``, which runs inline on either delivery path and is unbounded — so a sink
        blocked in a network call inside ``close()`` holds this call, and the process, open for
        as long as it blocks, whatever ``timeout`` says (measured 6.01 s against
        ``timeout=2.0``; ``architecture.md`` §13). Bounding it needs ``Sink.close`` to be
        interruptible, which the sink contract does not require. **A destination that refuses
        every send can hold this call for the whole of** ``timeout`` (SPEC-120): an exit batch of
        a shipped engine sink configured bare (not one built by ``sink_factory=`` or placed under
        ``MultiSink``, not a sink of your own) keeps retrying past its retry budget, with spaced
        waits, until the deadline, so a destination back in time takes the backlog and one that
        is dead costs the timeout once; the interpreter's exit pays its 30 s default, and in AWS
        Lambda a handler or extension that calls this pays its own ``timeout``. ``KafkaSink`` and
        ``GooglePubSubSink`` settle a batch a down broker leaves unconfirmed as unknown in one
        round, which gains no wait, but retry a full local queue until the deadline like any
        refusal. ``None`` keeps the 1.x exit. ``None`` waits indefinitely for the parts that are
        bounded, which is what this did unconditionally before and is still available on
        request. An expired shutdown reports a ``stopped_reason`` of
        ``"ShutdownTimeout"`` and leaves the sink open, since the drain thread may still be
        inside ``emit``. ``inf``, or any value above ``threading.TIMEOUT_MAX``, waits as ``None``
        does (SPEC-066 FR-004); zero or a negative does not wait. A bad ``timeout`` is refused at
        entry, before the process is retired or anything is drained, so a retry with a good
        value works — from inside a sink's ``emit`` as anywhere, where it raises into that
        ``emit`` and nothing is claimed. Called from inside a sink's ``emit`` with a valid
        ``timeout``, it never
        waits on the worker thread and never raises: it stops the worker without joining it, the
        drain ends once that ``emit`` returns, and the next ``shutdown()`` from another thread
        joins the worker — and announces the timeout if that ``emit`` never returns (SPEC-068
        FR-006). It may still spend its budget's closer grace waiting on a swapped-out sink's
        close, as any ``shutdown()`` does.

    Returns:
      None.

    Raises:
      TypeError: If ``timeout`` is not an ``int``, a ``float`` or ``None``.
      ValueError: If ``timeout`` is NaN.
    """
    from log_foundry._lifecycle import _shutdown_worker, yielding
    from log_foundry.sinks._retry import wait_budget

    timeout = wait_budget(timeout, "timeout")
    with yielding():
        _shutdown_worker(timeout)


__all__ = [
    "DEFAULT_SHUTDOWN_TIMEOUT",
    "DEFAULT_SWAP_TIMEOUT",
    "Config",
    "ContinueResult",
    "EventLedger",
    "FlushResult",
    "Health",
    "Outcome",
    "Sink",
    "SinkCounters",
    "SinkDeliveryError",
    "SinkLosses",
    "Verdict",
    "__version__",
    "configure",
    "continue_trace",
    "critical",
    "current_baggage_header",
    "current_trace_context",
    "current_traceparent",
    "debug",
    "emit_via_deliver",
    "error",
    "flush",
    "flush_sink",
    "get_baggage",
    "get_config",
    "health",
    "info",
    "read_deliver",
    "read_losses",
    "reset_context",
    "set_baggage",
    "shutdown",
    "trace",
    "warning",
]
