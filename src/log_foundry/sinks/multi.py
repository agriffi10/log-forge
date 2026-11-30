"""MultiSink — fan one batch out to several sinks (arch §8, SPEC-006 FR-002)."""

from __future__ import annotations

import threading
from typing import TYPE_CHECKING

from log_foundry import _diag, _lifecycle
from log_foundry._sink_arg import require_sink
from log_foundry.sinks._deferral import Deferral
from log_foundry.sinks._refusal import is_final_refusal
from log_foundry.sinks.base import SinkLosses, flush_sink, read_losses

if TYPE_CHECKING:
    from log_foundry.sinks.base import Sink

__all__ = ["MultiSink"]


class MultiSink:
    """A :class:`~log_foundry.sinks.base.Sink` that forwards each batch to every child sink.

    One ``configure(sink=...)`` can echo to stdout and ship to SQS by wrapping both here.
    Children receive the batch sequentially in construction order, and a single child whose
    ``emit`` or ``close`` raises is isolated, so one broken destination never fails the whole
    fan-out or the worker's retry — mirroring the worker's own survive-a-sink-failure boundary
    (arch §9).

    Attributes:
      failed: Count of child ``emit``/``close`` calls that raised. This counts calls, not
        batches: since total failure re-raises (SPEC-017 FR-004) the worker retries the same
        batch, so one batch against an all-down fan-out of *n* children increments this by *n*
        per attempt, with a stderr line each. That is the visible cost of the loss no longer
        being silent.

    It takes **no** transport lock (SPEC-028 FR-002) — it holds no transport, and a lock spanning
    a child's ``emit`` would serialize every destination behind the slowest one. And it
    **adds no post-close guard** (SPEC-032 FR-003), because the post-close rule is each child's:
    ``close()`` here only forwards, so a guard added at this level would refuse batches the
    children would have taken, while a child that must refuse already does and is counted here
    like any other failure.


    It holds **no** client buffer of its own, but it **forwards** ``flush()`` to what it wraps
    (SPEC-036 FR-002). Holding nothing is not the same as having nothing to do: a wrapper that
    did not forward would leave a buffering child unreachable through ``log_foundry.flush()``
    while looking fine — the SPEC-027 lesson about ``log_foundry_stop_signal``, that a signal
    stopped at a wrapper reaches nothing and moves the defect rather than fixing it.
    """

    def __init__(self, *sinks: Sink) -> None:
        """Binds the fan-out to its children, in the order they will be called.

        Args:
          *sinks: The child sinks.

        Returns:
          None.

        Raises:
          TypeError: If a child is an unpatchable builtin value that can never be a sink, named
            ``MultiSink sinks[i]`` (``_sink_arg.require_sink``, SPEC-079 FR-005), before anything
            is stored.
          ValueError: If a child leads back to this ``MultiSink`` through the package wrappers —
            itself, a wrapper holding it, ``super`` bound to it — or holds a wrapper that leads
            back to itself, so every call into it would recurse (``_sink_arg.require_sink``).
            Refused before anything is stored, so a re-run ``__init__`` leaves the children it
            had.
        """
        for index, child in enumerate(sinks):
            require_sink(child, f"MultiSink sinks[{index}]", owner=self)
        self._sinks = sinks
        self.failed = 0
        self._absorbed = 0
        self._counter_lock = threading.Lock()
        self._stop_signal: threading.Event | None = None

    def emit(self, batch: list[dict[str, object]]) -> None:
        """Forwards the batch to every child in construction order, isolating failures (FR-002).

        ~~A failing child that reports **nothing** of its own is counted here, in events, because
        otherwise it is invisible: ``losses()`` sums only children with a ``losses()``, so a
        destination that has delivered nothing since the process started reported zero loss
        forever (SPEC-036 FR-005). Which children are silent is decided by ``read_losses`` per
        call, the same probe the aggregate uses, so a child that gains a ``losses()`` later moves
        categories on its own — at the cost that the aggregate can then *fall*, which is why the
        counter is per child rather than a single total.~~ — superseded by SPEC-058 FR-007.

        **Every child raise this call swallows is counted here, in events, whatever the child
        reports** (SPEC-058 FR-007): ``len(batch)`` per raising child, through the deferral
        helper, so the count lands only when this call returns normally. This fan-out is the
        third catcher of SPEC-058's principle — a raising ``emit`` counts nothing, and whoever
        catches the raise owns the batch's count — and a deferring child raises having counted
        nothing, so trusting a reporting child to have counted its own loss left its events in no
        term. A fan-out that goes on to re-raise counts nothing, because the catcher above it
        owns the batch; the old rule counted a silent child at catch time even then, so the
        worker's retries counted the same batch once per attempt. Three costs are accepted, all
        in ``losses().failed``, the upper-bound term: a reporting child that had already counted
        its own failures before raising is counted twice — an engine child among them (SPEC-075
        FR-004), whose ``emit`` is SPEC-072's adapter and commits a failed run's events into its
        own ``failed`` before it raises, as 1.x ``HTTPSink`` did; a third-party sink that counts a drop
        before raising is counted once in its own ``dropped`` and once here — no shipped sink
        does, since SPEC-059 deferred the last of them; and a raising wrapper child is charged
        its whole batch, including the events it chose not to forward.

        **An engine child's rounds run inside this one call** (SPEC-075 FR-004). This class offers
        no ``deliver`` — it cannot give one verdict for an event one child took and another
        refused — so the worker calls this ``emit``, and this calls each child's ``emit``, never a
        child's ``deliver``, even a wrapper child's that offers one. An engine child's ``emit``
        runs its engine inline, with its own budget and the stop signal forwarded to it, and to
        the worker's shutdown prediction the whole fan-out is still one attempt. A child whose run
        settled — a partial, ``UNKNOWN`` or malformed outcome included — returns and is counted
        nothing here; its drops are its own, committed once per run however many rounds it made.

        Partial success stays isolated: a retry there would re-deliver the batch to the children
        that already took it, and duplicates are worse than the one failure already counted on
        ``failed`` and written to stderr. Total failure delivered nothing, so it has no
        duplicates to create and is the one case worth retrying. A child's class name goes in
        the diagnostic's detail rather than in the ``where``, because only the detail is bounded
        and a class name is a runtime value (SPEC-029 FR-002).

        **A refusal no retry can cure is re-raised only when every child's raise was one.** The
        worker abandons a batch at once when the error it catches is a shipped sink's final
        refusal (:func:`~log_foundry.sinks._refusal.is_final_refusal`: closed, closing, or a
        forked child that acquired nothing). Re-raising the first child's error unconditionally
        would let one closed child stop the worker's resend for a sibling whose failure was
        transient, so the first error that is **not** a final refusal is re-raised instead, and
        the first child's only when all of them were final.

        Args:
          batch: The events to forward.

        Returns:
          None.

        Raises:
          Exception: The first child's exception that is not a final refusal, or the first
            child's when every one is, when every child failed, so the worker's bounded retry
            sees the total loss (SPEC-017 FR-004). It is raised outside any
            ``except`` block, so ``__context__`` is untouched and it propagates by identity with
            its original traceback. An empty ``MultiSink`` stays a no-op rather than raising,
            which is what stops a misconfigured fan-out retrying every batch to exhaustion.
        """
        first_error: Exception | None = None
        first_curable: Exception | None = None
        delivered = 0
        with Deferral(self) as pending:
            for sink in self._sinks:
                try:
                    sink.emit(batch)
                except Exception as err:
                    with self._counter_lock:
                        self.failed += 1
                    pending.count("_absorbed", len(batch))
                    if first_error is None:
                        first_error = err
                    if first_curable is None and not is_final_refusal(err, sink):
                        first_curable = err
                    _diag.absorbed(
                        "emitting to a MultiSink child", err, f"{_diag.type_name(sink)} skipped"
                    )
                else:
                    delivered += 1
            if delivered == 0 and first_error is not None:
                raise first_curable if first_curable is not None else first_error

    @property
    def log_foundry_stop_signal(self) -> threading.Event | None:
        """This wrapper's own stop signal, forwarded to whatever actually holds the retry loop.

        The library sets this on the configured sink (SPEC-027 FR-002), and since SPEC-098 it is
        the wrapper's own event, not the worker's: every stop sets it, and a ``configure()``
        that installs the wrapper again clears it. A wrapper is not
        where the waiting happens. Without the forward the attribute is set on an object that
        never waits, and the backoff one level down stays uninterruptible — which is the whole
        defect, moved rather than fixed.

        Args:
          None.

        Returns:
          The stop signal, or ``None`` if none was offered.

        Raises:
          None.
        """
        return self._stop_signal

    @log_foundry_stop_signal.setter
    def log_foundry_stop_signal(self, signal: threading.Event | None) -> None:
        """Forwards the stop signal to every child.

        Children are not probed with ``hasattr`` first: setting it on a child that never reads
        it is harmless, and a child that refuses must not stop its siblings from getting theirs.

        Args:
          signal: The wrapper's own stop signal, which it forwards (SPEC-098): set when a
            shutdown starts, staying set for a delivery after it, and cleared when
            ``configure()`` installs the sink again; or ``None``.

        Returns:
          None.

        Raises:
          None.
        """
        self._stop_signal = signal
        for sink in self._sinks:
            try:
                sink.log_foundry_stop_signal = signal  # type: ignore[attr-defined]
            except Exception as err:
                _diag.absorbed(
                    "handing a MultiSink child its stop signal",
                    err,
                    f"{_diag.type_name(sink)} stays uninterruptible",
                )

    def flush(self) -> None:
        """Forwards the flush to every child, so a buffering one is actually reached.

        SPEC-036 FR-002. Without this a ``MultiSink(StdoutSink(), KafkaSink(...))`` — the
        composition the README itself shows — left every Kafka message in librdkafka's buffer
        while ``log_foundry.flush()`` reported success: measured, 0 on the wire and 3 in the
        client. That is the SPEC-027 shape exactly, where a stop signal set on a wrapper reached
        nothing.

        Every child is attempted before anything is raised, so one failing child cannot stop a
        healthy sibling being drained — the isolation :meth:`emit` applies, for the same reason.
        The raise rule is **different** from ``emit``'s, and deliberately: ``emit`` raises only on
        total failure because the worker retries a raised batch and a partial retry duplicates.
        Nothing retries a flush, and the caller asked whether everything is out, so **any** child
        that could not be drained makes the answer no.

        Args:
          None.

        Returns:
          None.

        Raises:
          Exception: The first child's exception, when any child could not be flushed.
        """
        first_error: Exception | None = None
        for sink in self._sinks:
            try:
                flush_sink(sink)
            except Exception as err:
                if first_error is None:
                    first_error = err
                _diag.absorbed(
                    "flushing a MultiSink child", err, f"{_diag.type_name(sink)} still holds events"
                )
        if first_error is not None:
            raise first_error

    def losses(self) -> SinkLosses | None:
        """Sums the children's losses so a fan-out reports the whole tree (SPEC-026 FR-002).

        Nesting is handled for free, since a child ``MultiSink`` is just another sink with a
        ``losses()``. ~~``MultiSink.failed`` is deliberately absent from the total: it counts
        child calls that raised, not events, so adding it to a per-event figure would produce a
        number with no unit, and the children already report their own loss in events.~~ —
        superseded in part by SPEC-036 FR-005. ``failed`` is still absent, and still for that
        reason. What was wrong was concluding that the fan-out therefore reports nothing: a child
        with no ``losses()`` contributed nothing to the total, so a permanently dead destination
        was invisible with ``health()`` reading all zeros. ~~``_silent_failed`` is the same loss
        in the **right unit** — events from failing children that report nothing — so a reporting
        child is still left to report itself and nothing is counted twice.~~ — superseded by
        SPEC-058 FR-007. ``_absorbed`` is that loss in the same unit, events, for **every** child
        raise this fan-out swallowed, a reporting child's included: a child that defers its own
        count raises having counted nothing, so leaving it to report itself counted its events
        nowhere. The cost is that ``failed`` can now count an event twice, once as the child's
        own and once here — an upper bound, as ``SinkLosses`` documents it; ``dropped`` never
        counts one twice.

        The figure is a **total**, not a breakdown: it cannot say which child is failing. The
        per-batch stderr line names the class (:meth:`emit`), which is where that lives.

        ``close()`` deliberately does not move ``_absorbed``. Its failure path has no batch,
        so there is no event count to add, and a ``+1`` there would mix units in exactly the way
        that keeps ``failed`` out of this sum. A client buffer lost to a failed close is of
        unknown size, and an invented number is worse than an absent one.

        Args:
          None.

        Returns:
          The summed losses, or ``None`` when no child reported anything **and** ~~no silent
          child has lost a batch~~ — superseded by SPEC-058 FR-007 — this fan-out has absorbed
          nothing. FR-003 separates "reports nothing" from "reports no loss", and a tree of silent
          children that has lost nothing has still not given a clean bill of health — but one
          that *has* lost something now says so, which is the whole of FR-005.

        Raises:
          None. A child without ``losses()`` contributes zero, and a child whose accessor raises
            or returns the wrong shape is skipped rather than allowed to take the aggregate —
            and ``health()`` with it — down.
        """
        children = [read_losses(sink) for sink in self._sinks]
        reported = [child for child in children if child is not None]
        with self._counter_lock:
            absorbed = self._absorbed
        if not reported and not absorbed:
            return None
        return SinkLosses(
            dropped=sum(child.dropped for child in reported),
            failed=sum(child.failed for child in reported) + absorbed,
            resent=sum(child.resent for child in reported),
        )

    def close(self) -> None:
        """Closes every child, isolating a failing one so the rest still close (FR-002).

        Unlike :meth:`emit` this keeps the unconditional isolate-and-continue behaviour even on
        total failure, because a failed close has nothing to retry. Each child goes through
        ``_lifecycle.release`` rather than being closed here, so a child this process may not
        release is refused by the same guard the lifecycle's own closers consult (SPEC-042
        FR-002) — the wrapper route is how a forked child reached a parent's sink with all three
        lifecycle sites already guarded.

        Args:
          None.

        Returns:
          None.

        Raises:
          None.
        """
        closed: set[int] = set()
        for sink in self._sinks:
            if id(sink) in closed:
                continue
            closed.add(id(sink))
            try:
                _lifecycle.release(sink, owner=self)
            except Exception as err:
                with self._counter_lock:
                    self.failed += 1
                _diag.absorbed(
                    "closing a MultiSink child",
                    err,
                    f"{_diag._STR_STR(_diag._STORED_NAME(type(sink)))} skipped",
                )
