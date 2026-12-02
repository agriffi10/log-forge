"""A ``shutdown()`` or the exit drain landing mid-swap closes each sink once and leaves none open.

``configure(sink=B)`` with a live worker on A retargets the worker and then, in a second critical
section, arms B and releases A. A shutdown landing between the two found A owed and unheld, took
it and closed it inline; the swap's decision then popped A from the record with a default and
released it a second time on ``log-foundry-sink-close``. B, the worker's sink but not yet owed,
was drained into and never closed, so ``shutdown()`` returned with it open. Measured at
``624d817f`` in a fresh process per run: A closed twice in 20 of 20 forced runs, for
``shutdown()`` and the exit drain alike, and B left open in 5 of 5.

Two parts hold it. The swap releases its displaced sink only while the record still owes it
(``_CloseRegistry.owes``), which keeps A once on every path, and a shutdown waits for each swap in
flight to take its decision, within its closer grace, which closes B. The tests below hold each
part with a test of its own, and guard what the wait must not cost: a re-entrant shutdown that
would wait on itself, the drain charged to the grace, more than one grace per call, a backoff the
stop signal should cut short, and ``_shutdown_running`` left raised by an interrupt. Serves
invariants 5 and 3.
"""

from __future__ import annotations

import io
import json
import os
import pathlib
import re
import subprocess
import sys
import textwrap
import threading
import time
from typing import Any

import pytest

import log_foundry
from log_foundry import _lifecycle
from log_foundry import worker as worker_mod
from log_foundry.worker import Worker
from test_fork_lifecycle import run_in_child

pytestmark = pytest.mark.usefixtures("no_close_left_in_flight")

GATE_WAIT = 10.0
"""Seconds a test waits for a parked thread to arrive, or to leave once released."""

NOT_DECIDED = "shutdown() could not wait for a sink change in flight to take effect"
"""The "could not wait for a sink change" prefix both not-decided lines share (SPEC-111 FR-002).

Its absence means neither line was written. A test asserting that one line WAS written asserts its
full text, :data:`TODAYS_LINE` or :data:`TAKEN_FIRST_LINE`, since the prefix matches both.
"""

TODAYS_LINE = (
    "shutdown() could not wait for a sink change in flight to take effect; the sink it "
    "installs may be left open until the process exits"
)
"""The line for every swap given up on that does not get :data:`TAKEN_FIRST_LINE`."""

TAKEN_FIRST_LINE = (
    "shutdown() could not wait for a sink change in flight to take effect; the sink that change "
    "installs was taken for closing; a sink the change keeps from the one it replaces may be left "
    "open until exit"
)
"""The line for a withheld swap whose take saw the worker retired, its sink no longer owed."""


class Sink:
    """Counts events and records each close with the event count and the thread that ran it.

    Two closes at the same event count are a double close: nothing was written between them, so
    the second had nothing to flush.
    """

    log_foundry_stop_signal: threading.Event | None = None

    def __init__(self, name: str) -> None:
        self.name = name
        self.events = 0
        self.at_close: list[tuple[int, str]] = []
        self.lock = threading.Lock()
        self.close_seen = threading.Event()

    def emit(self, batch: list[dict[str, object]]) -> None:
        """Counts the batch."""
        with self.lock:
            self.events += len(batch)

    def close(self) -> None:
        """Records the close, the event count it saw and the closing thread."""
        with self.lock:
            self.at_close.append((self.events, threading.current_thread().name))
        self.close_seen.set()

    @property
    def closes(self) -> int:
        """How many times it was closed."""
        return len(self.at_close)

    def __repr__(self) -> str:
        """Names the sink and its closes, so a failure reads without a debugger."""
        return f"<{self.name} events={self.events} closes={self.at_close}>"


@log_foundry.trace
def _traced() -> None:
    log_foundry.info("span")


def _worker_on(sink: Any) -> Worker:
    """Configures ``sink`` and builds a live worker on it through one span."""
    log_foundry.configure(service="shutdown-mid-swap", sink=sink)
    _traced()
    log_foundry.flush(timeout=5.0)
    worker = _lifecycle._state.live_worker()
    assert worker is not None and worker.sink is sink
    return worker


class _ParkAfterRetarget:
    """Parks the swap to ``target`` after its retarget returns, before it decides.

    That is the window: the worker already delivers to ``target``, and the swap has neither armed
    it nor released the sink it displaced.
    """

    def __init__(self, monkeypatch: pytest.MonkeyPatch, target: object) -> None:
        self.parked = threading.Event()
        self.release = threading.Event()
        real = Worker.retarget

        def parked_after(self_: Worker, new_sink: Any, deadline: float | None = None) -> Any:
            outcome = real(self_, new_sink, deadline)
            if new_sink is target and not self.parked.is_set():
                self.parked.set()
                self.release.wait(GATE_WAIT * 3)
            return outcome

        monkeypatch.setattr(Worker, "retarget", parked_after)


def _start(work: Any) -> threading.Thread:
    thread = threading.Thread(target=work, daemon=True)
    thread.start()
    return thread


def _finish(thread: threading.Thread) -> None:
    thread.join(GATE_WAIT)
    assert not thread.is_alive(), "a call did not return once released"


def _once(sink: Sink) -> bool:
    """Closed exactly once, so never twice at one event count."""
    return sink.closes == 1


def _record_published(monkeypatch: pytest.MonkeyPatch, target: object) -> list[Any]:
    """Records each sink change's ``_Operation`` that ``open_command_swap`` publishes for ``target``."""
    published: list[Any] = []
    real_open = _lifecycle.open_command_swap

    def recording(budget: float | None, installing: Any, change: Any) -> _lifecycle._Operation:
        op = real_open(budget, installing, change)
        if installing is target:
            published.append(op)
        return op

    monkeypatch.setattr(_lifecycle, "open_command_swap", recording)
    return published


def _record_announce(
    monkeypatch: pytest.MonkeyPatch, published: list[Any]
) -> list[dict[str, object]]:
    """Records, as each not-decided announce begins, what it reads of every unsettled swap.

    SPEC-111 FR-002's premises. ``_shutdown_worker`` calls ``_announce_unsettled`` through the
    module global, so wrapping the attribute sees every call. One row per swap in
    ``op.unsettled``, read under ``_state._lock`` as the announce reads it: whether it is a change
    in ``published``, its ``withheld`` mark, whether ``withheld_saw`` is the process's worker, and
    whether the record owes the sink it installs (``None`` once the change has ended).
    """
    rows: list[dict[str, object]] = []
    real = _lifecycle._announce_unsettled

    def recording(op: Any) -> None:
        with _lifecycle._state._lock:
            worker = _lifecycle._state.worker_exists()
            for swap in op.unsettled:
                installing = swap.installing
                rows.append(
                    {
                        "the change": any(swap is mine for mine in published),
                        "withheld": swap.withheld,
                        "saw the worker": swap.withheld_saw is not None
                        and swap.withheld_saw is worker,
                        "installing owed": None
                        if installing is None
                        else _lifecycle._state._closes.owes(installing),
                    }
                )
        real(op)

    monkeypatch.setattr(_lifecycle, "_announce_unsettled", recording)
    return rows


# -- 1. the wait passes ---------------------------------------------------------------------------


def test_a_shutdown_in_the_window_waits_for_the_decision_and_closes_each_sink_once(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    """Invariant 5: the shutdown waits for the swap's decision, so B is owed when it takes.

    At ``624d817f`` the shutdown closed A inline and returned with B open, and the swap then
    released A again: ``A`` closed at ``[(3, MainThread), (3, log-foundry-sink-close)]``. Here the
    shutdown is still inside after 0.3 s, waiting; released, the swap arms B and releases A, and
    the shutdown closes B and waits for A's close as a bystander.
    """
    a, b = Sink("A"), Sink("B")
    _worker_on(a)
    _traced()
    gate = _ParkAfterRetarget(monkeypatch, b)
    swap = _start(lambda: log_foundry.configure(sink=b))
    assert gate.parked.wait(GATE_WAIT), "the swap reached its window"
    capsys.readouterr()
    returned: dict[str, object] = {}

    def stop() -> None:
        log_foundry.shutdown(timeout=5.0)
        returned["b_closes"] = b.closes

    shutdown = _start(stop)
    time.sleep(0.3)
    waiting = shutdown.is_alive()
    gate.release.set()
    _finish(swap)
    _finish(shutdown)
    err = capsys.readouterr().err
    assert _once(a), f"A was not closed exactly once: {a}"
    assert returned["b_closes"] == 1, f"shutdown() returned with B open: {b}"
    assert _once(b), f"B was not closed exactly once: {b}"
    assert waiting, "the shutdown did not wait for the swap in flight to decide"
    assert NOT_DECIDED not in err, err


# -- 2. the wait runs out: Part 1 alone keeps A once ----------------------------------------------


def test_a_shutdown_whose_wait_runs_out_still_closes_the_displaced_sink_once(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    """Invariant 5 on the fallback: the swap releases A only while the record still owes it.

    The closer grace is patched to 0.3 s and the swap stays parked past it, so the shutdown
    proceeds without the decision, closes A inline, announces what it could not settle, and
    returns having waited about the grace rather than its 5 s budget. The swap's decision then
    finds A no longer owed and leaves it to the closer that took it. At ``624d817f`` it took A
    anyway and released it a second time. B, armed by that late decision, is closed exactly once,
    by the next shutdown.

    SPEC-111 FR-002's not-withheld twin: no take took B, so the change is not withheld and the
    announce writes today's line in full and not the taken-for-closing one. A condition that wrote
    the new line for every unsettled swap fails here on today's line.
    """
    monkeypatch.setattr(_lifecycle, "DEFAULT_CLOSER_GRACE", 0.3)
    a, b = Sink("A"), Sink("B")
    _worker_on(a)
    published = _record_published(monkeypatch, b)
    announced = _record_announce(monkeypatch, published)
    gate = _ParkAfterRetarget(monkeypatch, b)
    swap = _start(lambda: log_foundry.configure(sink=b))
    assert gate.parked.wait(GATE_WAIT), "the swap reached its window"
    capsys.readouterr()
    start = time.monotonic()
    log_foundry.shutdown(timeout=5.0)
    elapsed = time.monotonic() - start
    still_parked = swap.is_alive()
    gate.release.set()
    _finish(swap)
    _lifecycle._state._closes.wait_graced(_lifecycle._Operation(_lifecycle._Op.STOP, 5.0), None)
    err = capsys.readouterr().err
    assert _once(a), f"A was not closed exactly once: {a}"
    assert still_parked, "the premise: the shutdown returned while the swap was still parked"
    assert 0.25 <= elapsed < 2.5, f"the wait spent {elapsed:.2f}s, not about the 0.3 s grace"
    assert TODAYS_LINE in err, err
    assert TAKEN_FIRST_LINE not in err, err
    assert [row["withheld"] for row in announced if row["the change"]] == [False], announced
    assert "shutdown timed out" not in err, f"the drain lost its budget to the wait: {err}"
    log_foundry.shutdown(timeout=5.0)
    assert _once(b), f"B was not closed exactly once by the next shutdown: {b}"


# -- 2b. the wait runs out, but the swap decides during the drain ---------------------------------


class _SlowEmit(Sink):
    """A sink whose ``emit`` holds the drain thread for ``seconds`` once armed."""

    def __init__(self, name: str, seconds: float) -> None:
        super().__init__(name)
        self.seconds = seconds
        self.armed = False
        self.entered = threading.Event()

    def emit(self, batch: list[dict[str, object]]) -> None:
        """Sleeps once if armed, then counts."""
        if self.armed:
            self.armed = False
            self.entered.set()
            time.sleep(self.seconds)
        super().emit(batch)


def test_a_swap_that_decides_during_the_drain_is_not_announced_as_left_open(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    """Invariant 5 and its line agree: a swap that decides before the take is closed, unannounced.

    A's ``emit`` holds the drain for 1.5 s, and the swap to B is stuck in its first flush behind
    it. The closer grace is 0.3 s, so the shutdown gives up waiting; but the drain then ends, the
    retarget declines, and the swap arms B before the call takes. The swap thread is joined at the
    take's entry so that order is forced rather than raced. B is then closed by this very call, so
    the line saying it may be left open must not be written. Measured on the frame-2 review's
    reproduction, the line was written at the wait, before the drain, and was false.
    """
    monkeypatch.setattr(_lifecycle, "DEFAULT_CLOSER_GRACE", 0.3)
    a, b = _SlowEmit("A", 1.5), Sink("B")
    _worker_on(a)
    swap_thread: list[threading.Thread] = []
    real_close_owed = _lifecycle._close_owed

    def after_the_swap(op: Any = None, **kwargs: Any) -> bool:
        if swap_thread:
            swap_thread[0].join(GATE_WAIT)
        return real_close_owed(op, **kwargs)

    monkeypatch.setattr(_lifecycle, "_close_owed", after_the_swap)
    a.armed = True
    _traced()
    swap = _start(lambda: log_foundry.configure(sink=b))
    assert a.entered.wait(GATE_WAIT), "the drain is inside A's slow emit"
    deadline = time.monotonic() + GATE_WAIT
    while not _lifecycle._state._swaps_running and time.monotonic() < deadline:
        time.sleep(0.01)
    assert _lifecycle._state._swaps_running, "the premise: the swap is in flight"
    capsys.readouterr()
    swap_thread.append(swap)
    log_foundry.shutdown(timeout=6.0)
    b_at_return = b.closes
    _finish(swap)
    err = capsys.readouterr().err
    assert b_at_return == 1, f"the call did not close the B the swap armed during its drain: {b}"
    assert NOT_DECIDED not in err, f"a false not-decided line: {err}"
    assert _once(a), f"A was not closed exactly once: {a}"
    log_foundry.shutdown(timeout=2.0)
    assert _once(b), f"B was not closed exactly once: {b}"


# -- 3. a re-entrant shutdown never waits on itself -----------------------------------------------


class _ShutdownFromSetter(Sink):
    """Calls ``shutdown(None)`` once from its stop-signal setter, which the retarget runs."""

    def __init__(self, name: str) -> None:
        super().__init__(name)
        self.fired = False

    @property
    def log_foundry_stop_signal(self) -> threading.Event | None:  # type: ignore[override]
        """Holds nothing; the setter is the hook."""
        return None

    @log_foundry_stop_signal.setter
    def log_foundry_stop_signal(self, value: threading.Event | None) -> None:
        if value is not None and not self.fired and _lifecycle._state._swaps_running:
            self.fired = True
            log_foundry.shutdown(timeout=None)


class _ShutdownFromEmit(Sink):
    """Calls ``shutdown(None)`` once from ``emit`` on the drain thread, while a swap is in flight."""

    def __init__(self, name: str) -> None:
        super().__init__(name)
        self.fired = False

    def emit(self, batch: list[dict[str, object]]) -> None:
        """Counts, then shuts down once if a swap is in flight."""
        super().emit(batch)
        if not self.fired and _lifecycle._state._swaps_running:
            self.fired = True
            log_foundry.shutdown(timeout=None)


@pytest.mark.parametrize("where", ["setter", "emit"])
def test_a_reentrant_shutdown_during_a_swap_does_not_wait_on_it(
    where: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Invariant 3: a shutdown the swap is itself waiting on skips that swap.

    ``setter``: B's stop-signal setter, run by the retarget on the swap's own thread, calls
    ``shutdown(None)``; the shutdown skips its own thread's token. ``emit``: A's ``emit``, on the
    drain thread a retarget's flush is waiting for, calls ``shutdown(None)``; a shutdown on a
    ``log-foundry-`` thread waits on no swap. Either wait would last the whole closer grace, which
    is patched far past the child's bound, so a regression is a child killed rather than a slow
    pass; the swap budget is unbounded for the same reason. Run in a forked child because the
    regression is a hang.
    """
    monkeypatch.setattr(_lifecycle, "DEFAULT_CLOSER_GRACE", 120.0)
    monkeypatch.setattr(worker_mod, "DEFAULT_SWAP_TIMEOUT", None)

    def scenario() -> str:
        sys.stderr = io.StringIO()
        a = _ShutdownFromEmit("A") if where == "emit" else Sink("A")
        b = _ShutdownFromSetter("B") if where == "setter" else Sink("B")
        _worker_on(a)
        if where == "emit":
            real = Worker.retarget

            def with_a_span(self_: Worker, new_sink: Any, deadline: float | None = None) -> Any:
                _traced()
                return real(self_, new_sink, deadline)

            Worker.retarget = with_a_span  # type: ignore[method-assign]
        start = time.monotonic()
        log_foundry.configure(sink=b)
        elapsed = time.monotonic() - start
        fired = a.fired if isinstance(a, _ShutdownFromEmit) else b.fired  # type: ignore[union-attr]
        log_foundry.shutdown(timeout=2.0)
        return f"{elapsed:.3f}|{fired}|{a.at_close}|{b.closes}"

    child = run_in_child(scenario)
    assert child.finished, f"the child hung: it {child.ending}, {child.output!r}"
    elapsed, fired, a_closes, b_closes = child.output.split("|")
    assert fired == "True", "the premise: the re-entrant shutdown ran during the swap"
    assert float(elapsed) < 1.0, f"configure() stalled {elapsed}s on its own shutdown"
    assert a_closes.count("(") == 1, f"A was not closed exactly once: {a_closes}"
    assert b_closes == "1", f"B was not closed exactly once: {b_closes}"


# -- 4. the exit drain ----------------------------------------------------------------------------


def test_the_exit_drain_in_the_window_closes_each_sink_once() -> None:
    """Invariant 5 at exit: the library's ``atexit`` handler waits for the swap's decision.

    The swap is parked after its retarget on a daemon thread and released by a daemon timer
    about 0.3 s later; the main thread falls off the end, so the library's handler runs while the
    swap is parked. A probe handler registered before ``import log_foundry`` runs after it, and
    prints what each sink had seen by then. At ``624d817f`` A was closed twice, the second time
    on ``log-foundry-sink-close``, in 20 of 20 runs.
    """
    program = textwrap.dedent(
        """
        import atexit
        import threading

        a_closes = []
        b_closes = []
        atexit.register(lambda: print(f"PROBE A={a_closes} B={b_closes}", flush=True))

        import log_foundry
        from log_foundry.worker import Worker


        class Sink:
            log_foundry_stop_signal = None

            def __init__(self, closes):
                self.events = 0
                self.closes = closes

            def emit(self, batch):
                self.events += len(batch)

            def close(self):
                self.closes.append((self.events, threading.current_thread().name))


        a, b = Sink(a_closes), Sink(b_closes)
        parked, go = threading.Event(), threading.Event()
        real = Worker.retarget


        def parked_after(self, new_sink, deadline=None):
            outcome = real(self, new_sink, deadline)
            if new_sink is b:
                parked.set()
                go.wait(10)
            return outcome


        Worker.retarget = parked_after
        log_foundry.configure(service="exit-mid-swap", sink=a)


        @log_foundry.trace
        def traced():
            log_foundry.info("x")


        traced()
        threading.Thread(target=lambda: log_foundry.configure(sink=b), daemon=True).start()
        assert parked.wait(10)
        timer = threading.Timer(0.3, go.set)
        timer.daemon = True
        timer.start()
        print("EXITING", flush=True)
        """
    )
    result = subprocess.run(  # noqa: S603
        [sys.executable, "-c", program], capture_output=True, text=True, timeout=90
    )
    assert "EXITING" in result.stdout, f"the child never got there: {result.stderr[-800:]}"
    probe = re.search(r"PROBE A=(\[.*?\]) B=(\[.*?\])", result.stdout)
    assert probe is not None, f"the probe handler did not run:\n{result.stdout}"
    a_closes, b_closes = probe.group(1), probe.group(2)
    assert a_closes.count("(") == 1, f"A was not closed exactly once at exit: {a_closes}"
    assert b_closes.count("(") == 1, f"B was not closed exactly once at exit: {b_closes}"
    assert NOT_DECIDED not in result.stderr, result.stderr[-800:]


# -- 6. the wait does not charge the drain to the grace, and spends one grace at most -------------


class _SlowFirstEmit(Sink):
    """A sink whose first ``emit`` holds the drain thread for ``seconds``."""

    def __init__(self, name: str, seconds: float) -> None:
        super().__init__(name)
        self.seconds = seconds
        self.slowed = False

    def emit(self, batch: list[dict[str, object]]) -> None:
        """Sleeps the first time, then counts."""
        if not self.slowed:
            self.slowed = True
            time.sleep(self.seconds)
        super().emit(batch)


class _SlowCloseAfter(_SlowFirstEmit):
    """A slow-first-emit sink whose close also takes ``close_seconds``, recorded when it ends."""

    def __init__(self, name: str, seconds: float, close_seconds: float) -> None:
        super().__init__(name, seconds)
        self.close_seconds = close_seconds

    def close(self) -> None:
        """Takes its time, then records."""
        time.sleep(self.close_seconds)
        super().close()


def _strand_unfenced(monkeypatch: pytest.MonkeyPatch, y: _SlowFirstEmit, a: Sink) -> Worker:
    """Builds a worker on ``y``, then swaps to ``a`` with a budget ``y``'s first emit outlasts.

    The swap's drain is never confirmed, so ``y`` stays owed and among the sinks the worker may be
    inside: a later shutdown that finds the drain thread ended takes it as a graced close.
    """
    log_foundry.configure(service="shutdown-mid-swap", sink=y)
    _traced()
    monkeypatch.setattr(worker_mod, "DEFAULT_SWAP_TIMEOUT", 0.1)
    log_foundry.configure(sink=a)
    monkeypatch.setattr(worker_mod, "DEFAULT_SWAP_TIMEOUT", 5.0)
    worker = _lifecycle._state.live_worker()
    assert worker is not None and worker.sink is a
    assert worker.holds_unfenced(y), "the premise: y was swapped out without a confirmed fence"
    assert worker.health().incomplete_swaps == 1
    return worker


class _ParkFor:
    """Holds the swap to ``target`` for ``seconds`` after its retarget returns."""

    def __init__(self, monkeypatch: pytest.MonkeyPatch, target: object, seconds: float) -> None:
        self.parked = threading.Event()
        self.until = 0.0
        real = Worker.retarget

        def parked_after(self_: Worker, new_sink: Any, deadline: float | None = None) -> Any:
            outcome = real(self_, new_sink, deadline)
            if new_sink is target and not self.parked.is_set():
                self.until = time.monotonic() + seconds
                self.parked.set()
                time.sleep(seconds)
            return outcome

        monkeypatch.setattr(Worker, "retarget", parked_after)


def test_the_wait_does_not_charge_the_drain_to_the_grace(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Invariant 3: the grace left after the wait is fixed after the drain, not before it.

    The shutdown waits 0.15 s for a swap's decision, then drains for 2.5 s into B, and only then
    takes the unfenced Y, whose detached close takes 0.5 s. The graced wait at the end must still
    cover Y: a grace opened at the wait would have ended during the drain, and the shutdown would
    have returned with Y's close still running (plan-review round 2, measured on the barrier it
    replaced).
    """
    y = _SlowCloseAfter("Y", 0.6, 0.5)
    a, b = Sink("A"), _SlowFirstEmit("B", 2.5)
    _strand_unfenced(monkeypatch, y, a)
    time.sleep(0.7)
    park = _ParkFor(monkeypatch, b, 0.15)
    swap = _start(lambda: log_foundry.configure(sink=b))
    assert park.parked.wait(GATE_WAIT), "the swap reached its window"
    _traced()
    log_foundry.shutdown(timeout=10.0)
    y_at_return = y.closes
    _finish(swap)
    _lifecycle._state._closes.wait_graced(_lifecycle._Operation(_lifecycle._Op.STOP, 5.0), None)
    assert b.events >= 1, "the premise: the drain delivered into B"
    assert y_at_return == 1, f"shutdown() returned before Y's graced close finished: {y}"


def test_a_shutdown_with_no_swap_in_flight_spends_nothing_on_the_wait(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Invariant 3: an uncontended shutdown waits on nothing and charges nothing to its grace."""
    seen: list[float] = []
    real = _lifecycle._close_owed

    def recording(op: Any = None, **kwargs: Any) -> bool:
        if op is not None:
            seen.append(getattr(op, "grace_spent", 0.0))
        return real(op, **kwargs)

    monkeypatch.setattr(_lifecycle, "_close_owed", recording)
    _worker_on(Sink("A"))
    log_foundry.shutdown(timeout=5.0)
    assert seen, "the premise: the shutdown ran its closer"
    assert seen == [0.0] * len(seen), f"an uncontended shutdown recorded a wait: {seen}"


class _StuckClose(Sink):
    """A sink whose close parks until released, so its graced close is never done in time."""

    def __init__(self, name: str) -> None:
        super().__init__(name)
        self.release = threading.Event()

    def close(self) -> None:
        """Parks, then records."""
        self.release.wait(GATE_WAIT * 3)
        super().close()


def test_the_wait_and_the_graced_closes_share_one_grace(monkeypatch: pytest.MonkeyPatch) -> None:
    """Invariant 3, SPEC-078 FR-002: what the wait spent comes out of the call's one grace.

    The swap decides 1.5 s into a 2 s grace, and a detached close the shutdown then waits on never
    finishes. The call spends about the one grace in all, where a grace that ignored the wait
    would spend 1.5 s and then 2 s more.
    """
    y = _StuckClose("Y")
    a, b = Sink("A"), Sink("B")
    log_foundry.configure(service="shutdown-mid-swap", sink=y)
    _traced()
    log_foundry.flush(timeout=5.0)
    monkeypatch.setattr(worker_mod, "DEFAULT_SWAP_TIMEOUT", 0.2)
    log_foundry.configure(sink=a)
    monkeypatch.setattr(worker_mod, "DEFAULT_SWAP_TIMEOUT", 5.0)
    try:
        park = _ParkFor(monkeypatch, b, 1.5)
        swap = _start(lambda: log_foundry.configure(sink=b))
        assert park.parked.wait(GATE_WAIT), "the swap reached its window"
        assert _lifecycle._state._closes.graced_alive() == 1, "the premise: y's close is stuck"
        start = time.monotonic()
        log_foundry.shutdown(timeout=30.0)
        returned = time.monotonic()
        _finish(swap)
    finally:
        y.release.set()
    _lifecycle._state._closes.wait_graced(_lifecycle._Operation(_lifecycle._Op.STOP, 5.0), None)
    grace = _lifecycle.DEFAULT_CLOSER_GRACE
    elapsed = returned - start
    assert returned >= park.until, (
        f"the premise: the shutdown returned {park.until - returned:.2f}s before the swap decided"
    )
    assert elapsed < grace + 0.9, f"spent {elapsed:.2f}s, more than one {grace}s grace"


class _GatedSlowClose(Sink):
    """A sink whose close parks on an event, for up to ``seconds``, then records."""

    def __init__(self, name: str, seconds: float) -> None:
        super().__init__(name)
        self.seconds = seconds
        self.release = threading.Event()

    def close(self) -> None:
        """Parks, then records."""
        self.release.wait(self.seconds)
        super().close()


def test_a_swaps_slow_displaced_close_is_not_waited_out_before_the_drain(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    """Invariant 3: a swap publishes its decision before it joins the close it started.

    A's close takes longer than the 2 s grace. The swap decides 0.2 s after the shutdown starts
    waiting and releases A detached; had it set ``decided`` only after joining that close, the
    shutdown would spend its whole grace before the drain and write a false line saying the change
    had not taken effect. Here the wait records about 0.2 s and nothing is announced; A's close is
    then a bystander the rest of the grace covers.
    """
    spent: list[float] = []
    real_close_owed = _lifecycle._close_owed

    def recording(op: Any = None, **kwargs: Any) -> bool:
        if op is not None and kwargs.get("bystander_wait", True):
            spent.append(getattr(op, "grace_spent", 0.0))
        return real_close_owed(op, **kwargs)

    monkeypatch.setattr(_lifecycle, "_close_owed", recording)
    a, b = _GatedSlowClose("A", 4.0), Sink("B")
    _worker_on(a)
    gate = _ParkAfterRetarget(monkeypatch, b)
    swap = _start(lambda: log_foundry.configure(sink=b))
    try:
        assert gate.parked.wait(GATE_WAIT), "the swap reached its window"
        capsys.readouterr()
        shutdown = _start(lambda: log_foundry.shutdown(timeout=10.0))
        time.sleep(0.2)
        gate.release.set()
        _finish(shutdown)
        err = capsys.readouterr().err
    finally:
        gate.release.set()
        a.release.set()
    _finish(swap)
    _lifecycle._state._closes.wait_graced(_lifecycle._Operation(_lifecycle._Op.STOP, 5.0), None)
    grace = _lifecycle.DEFAULT_CLOSER_GRACE
    assert NOT_DECIDED not in err, f"a false not-decided line: {err}"
    assert spent and spent[0] < grace / 2, (
        f"the shutdown spent {spent} of its {grace}s grace waiting before the drain"
    )
    assert _once(a), f"A was not closed exactly once: {a}"
    assert _once(b), f"B was not closed exactly once: {b}"


def test_the_exit_closes_a_sink_the_swap_installed_after_a_shutdown_ran_out() -> None:
    """Invariant 5 on the fallback, at exit: what a late decision armed is closed by ``atexit``.

    The subprocess variant of the wait-runs-out test. The grace is 0.3 s and the swap stays parked
    past it, so the explicit ``shutdown()`` returns with B not yet owed; the swap is then released
    and arms B, and the main thread falls off the end. The library's ``atexit`` handler is the only
    thing left to close B, and the probe handler, registered before ``import log_foundry`` so it
    runs last, reports that it did, exactly once. This is the path the not-decided ``pending``
    line promises ("left open until the process exits").
    """
    program = textwrap.dedent(
        """
        import atexit
        import threading

        a_closes = []
        b_closes = []
        at_return = []
        atexit.register(
            lambda: print(f"PROBE A={a_closes} B={b_closes} AT_RETURN={at_return}", flush=True)
        )

        import log_foundry
        from log_foundry import _lifecycle
        from log_foundry.worker import Worker

        _lifecycle.DEFAULT_CLOSER_GRACE = 0.3


        class Sink:
            log_foundry_stop_signal = None

            def __init__(self, closes):
                self.events = 0
                self.closes = closes

            def emit(self, batch):
                self.events += len(batch)

            def close(self):
                self.closes.append((self.events, threading.current_thread().name))


        a, b = Sink(a_closes), Sink(b_closes)
        parked, go = threading.Event(), threading.Event()
        real = Worker.retarget


        def parked_after(self, new_sink, deadline=None):
            outcome = real(self, new_sink, deadline)
            if new_sink is b:
                parked.set()
                go.wait(10)
            return outcome


        Worker.retarget = parked_after
        log_foundry.configure(service="exit-after-fallback", sink=a)


        @log_foundry.trace
        def traced():
            log_foundry.info("x")


        traced()
        swapper = threading.Thread(target=lambda: log_foundry.configure(sink=b), daemon=True)
        swapper.start()
        assert parked.wait(10)
        log_foundry.shutdown(timeout=5.0)
        at_return.append(len(b_closes))
        go.set()
        swapper.join(10)
        print("EXITING", flush=True)
        """
    )
    result = subprocess.run(  # noqa: S603
        [sys.executable, "-c", program], capture_output=True, text=True, timeout=90
    )
    assert "EXITING" in result.stdout, f"the child never got there: {result.stderr[-800:]}"
    probe = re.search(r"PROBE A=(\[.*?\]) B=(\[.*?\]) AT_RETURN=(\[.*?\])", result.stdout)
    assert probe is not None, f"the probe handler did not run:\n{result.stdout}"
    a_closes, b_closes, at_return = probe.group(1), probe.group(2), probe.group(3)
    assert at_return == "[0]", f"the premise: shutdown() returned with B already closed: {b_closes}"
    assert TODAYS_LINE in result.stderr, result.stderr[-800:]
    assert a_closes.count("(") == 1, f"A was not closed exactly once: {a_closes}"
    assert b_closes.count("(") == 1, f"B was not closed exactly once, by the exit: {b_closes}"


# -- 7. a backoff the stop signal cuts short is not held up ---------------------------------------


class _BackingOff(Sink):
    """A sink whose ``emit`` backs off on its stop signal for 4 s once armed."""

    def __init__(self, name: str) -> None:
        super().__init__(name)
        self.armed = False
        self.entered = threading.Event()
        self.signal: threading.Event | None = None

    @property
    def log_foundry_stop_signal(self) -> threading.Event | None:  # type: ignore[override]
        """The stop signal the library handed it."""
        return self.signal

    @log_foundry_stop_signal.setter
    def log_foundry_stop_signal(self, value: threading.Event | None) -> None:
        self.signal = value

    def emit(self, batch: list[dict[str, object]]) -> None:
        """Backs off once, cut short by the stop signal, then counts."""
        if self.armed:
            self.armed = False
            self.entered.set()
            if self.signal is not None:
                self.signal.wait(4.0)
        super().emit(batch)


def test_a_shutdown_during_a_swap_held_by_a_backoff_cuts_it_short() -> None:
    """Invariant 3: the stop signal still reaches the backoff the swap's drain is waiting on.

    A backs off 4 s on its stop signal while ``configure(sink=B)``'s retarget waits on that
    drain. ``shutdown(2)`` sets the signal in its entry, before it waits for the swap, so the
    backoff ends at once, the swap's retarget declines, and the call returns well inside a second
    with A and B closed once each. The barrier this replaced measured 3.80 s and an expiry here.
    """
    a, b = _BackingOff("A"), Sink("B")
    _worker_on(a)
    a.armed = True
    _traced()
    swap = _start(lambda: log_foundry.configure(sink=b))
    assert a.entered.wait(GATE_WAIT), "the drain is inside A's backoff"
    time.sleep(0.1)
    start = time.monotonic()
    log_foundry.shutdown(timeout=2.0)
    elapsed = time.monotonic() - start
    _finish(swap)
    log_foundry.shutdown(timeout=2.0)
    assert elapsed < 1.0, f"shutdown(2) took {elapsed:.2f}s behind a backoff it should cut short"
    assert _once(a), f"A was not closed exactly once: {a}"
    assert _once(b), f"B was not closed exactly once: {b}"


# -- 9. an interrupt during the wait --------------------------------------------------------------


class _Interrupting:
    """An event stand-in whose ``wait`` raises ``KeyboardInterrupt``, as a signal handler would."""

    def wait(self, timeout: float | None = None) -> bool:
        """Raises."""
        raise KeyboardInterrupt

    def is_set(self) -> bool:
        """Never set."""
        return False

    def set(self) -> None:
        """Does nothing."""


def test_an_interrupt_during_the_wait_still_lowers_the_shutdown_count() -> None:
    """The no-worker branch's wait sits inside its ``try``, so its ``finally`` still runs.

    A no-worker swap decides in its first critical section, so a token undecided here cannot be
    produced by the library; one is planted, owned by another thread, whose wait raises.
    """
    token = _lifecycle._Operation(_lifecycle._Op.SWAP, 5.0)
    token.thread = -1
    token.decided = _Interrupting()  # type: ignore[assignment]
    _lifecycle._state._swaps_running.add(token)
    try:
        with pytest.raises(KeyboardInterrupt):
            _lifecycle._shutdown_worker(timeout=5.0)
    finally:
        _lifecycle._state._swaps_running.discard(token)
    assert _lifecycle._state._shutdown_running == 0, "an interrupted wait left the count raised"
    assert not _lifecycle._state._stops_running, "and its draining token in place"


# -- 10. a swap's stop-signal hand neither holds a shutdown nor mislabels its verdict -------------


class _ParkedSetter(Sink):
    """A sink whose stop-signal setter parks until ``release`` is set, recording what it stored."""

    def __init__(self, name: str) -> None:
        super().__init__(name)
        self.handing = threading.Event()
        self.release = threading.Event()
        self.stored: threading.Event | None = None

    @property
    def log_foundry_stop_signal(self) -> threading.Event | None:  # type: ignore[override]
        """The signal the setter last stored."""
        return self.stored

    @log_foundry_stop_signal.setter
    def log_foundry_stop_signal(self, value: threading.Event | None) -> None:
        self.handing.set()
        self.release.wait(GATE_WAIT)
        self.stored = value


def test_a_shutdown_does_not_wait_out_a_no_worker_swaps_slow_setter() -> None:
    """Invariant 3: a no-worker swap has decided before it hands its sink the signal.

    A sink P is owed through an orphan log, then ``configure(sink=S)`` runs a no-worker swap whose
    first section arms S and whose hand then parks in S's setter. A ``shutdown()`` on the main
    thread snapshots that swap; it must find it decided and go on, closing S while the setter is
    still parked, and the setter then stores the very event that shutdown set: since SPEC-098,
    S's own event, created by the hand and set by the shutdown's entry. At ``9f4d4dfd``
    the swap published ``decided`` only after the hand, so the shutdown waited out its whole
    2.00 s closer grace and wrote the not-decided ``pending`` line for a decision taken long
    before. Run in a forked child, so the parked setter cannot outlive the test.
    """

    def scenario() -> str:
        err = io.StringIO()
        sys.stderr = err
        p, s = Sink("P"), _ParkedSetter("S")
        log_foundry.configure(service="shutdown-mid-swap", sink=p)
        log_foundry.info("owes P")
        swap = _start(lambda: log_foundry.configure(sink=s))
        if not s.handing.wait(GATE_WAIT):
            return "the swap never reached the hand"
        start = time.monotonic()
        log_foundry.shutdown(timeout=5.0)
        elapsed = time.monotonic() - start
        closed_while_parked = s.closes
        s.release.set()
        swap.join(GATE_WAIT)
        stored = s.stored
        own = _lifecycle._state._signals[id(s)][1]
        current = stored is own and stored is not None and stored.is_set()
        return (
            f"line={NOT_DECIDED in err.getvalue()} quick={elapsed < 1.0} "
            f"closed_while_parked={closed_while_parked} stored_the_set_signal={current}"
        )

    child = run_in_child(scenario)
    assert child.output == (
        "line=False quick=True closed_while_parked=1 stored_the_set_signal=True"
    ), child.output


UNFENCED = "could not be confirmed drained"
"""The fixed part of the line a swap writes when it counts an unconfirmed drain."""


def test_a_setter_shutdown_after_the_reassign_is_declined_not_unfenced() -> None:
    """A setter's ``shutdown()`` during a swap counts nothing and closes the displaced sink once.

    The live worker on P is retargeted at A, and A's setter, run by the retarget after the
    reassign, calls ``shutdown()``. At ``9f4d4dfd`` the retarget read the stopped worker as an
    unconfirmed drain: ``incomplete_swaps`` went to 1 and a line said P "could not be confirmed
    drained" and was "left open", though nothing timed out and P was closed. Until SPEC-097 that
    shutdown ran inline under the change, so the retarget declined and A stayed owed for the exit.
    The setter runs on the changing thread, so since SPEC-097 FR-002 its ``shutdown()`` is
    deferred to the change's end: the swap completes, and the deferred stop closes P once and
    takes A too, so nothing is left owed (invariant 5).
    """

    def scenario() -> str:
        err = io.StringIO()
        sys.stderr = err
        p, a = Sink("P"), _ShutdownFromSetter("A")
        worker = _worker_on(p)
        log_foundry.configure(sink=a)
        return (
            f"fired={a.fired} incomplete={worker.incomplete_swaps} "
            f"line={UNFENCED in err.getvalue()} a_owed={_lifecycle.owes_close(a)} "
            f"p_closes={p.closes}"
        )

    child = run_in_child(scenario)
    assert child.output == ("fired=True incomplete=0 line=False a_owed=False p_closes=1"), (
        child.output
    )


def test_a_shutdown_racing_the_fence_flush_with_the_drain_alive_stays_unfenced() -> None:
    """A ``shutdown()`` on another thread retires the worker before the fence flush, drain alive.

    The fence flush is wrapped: before it runs, a ``shutdown()`` is started on another thread
    and the wrapper waits until the retirement count has moved past the worker's epoch — the
    token alone is not enough, since the shutdown adds it before it moves the count. The real
    flush then answers ``retired``, but that shutdown is waiting for this swap's decision and
    has not stopped the drain thread, which is still alive. So the verdict stays ``unfenced``,
    with its count and line, as at ``9f4d4dfd``: only a drain thread that has ended says nothing
    of the drain can still be inside the displaced sink. The shutdown then closes P and A once
    each after the swap decides.
    """

    def scenario() -> str:
        err = io.StringIO()
        sys.stderr = err
        p, a = Sink("P"), Sink("A")
        worker = _worker_on(p)
        real = Worker.flush
        calls: list[int] = []
        stopping: list[threading.Thread] = []
        retired_in_time: list[bool] = []

        def fenced_late(self_: Worker, timeout: float | None = 5.0) -> Any:
            calls.append(1)
            if len(calls) == 2:
                stopping.append(_start(lambda: log_foundry.shutdown(timeout=5.0)))
                deadline = time.monotonic() + GATE_WAIT
                while _lifecycle._state.retirements <= self_._epoch:
                    if time.monotonic() > deadline:
                        break
                    time.sleep(0.001)
                retired_in_time.append(_lifecycle._state.retirements > self_._epoch)
            return real(self_, timeout)

        Worker.flush = fenced_late  # type: ignore[method-assign]
        log_foundry.configure(sink=a)
        Worker.flush = real  # type: ignore[method-assign]
        for thread in stopping:
            thread.join(GATE_WAIT)
        return (
            f"raced={retired_in_time} incomplete={worker.incomplete_swaps} "
            f"line={UNFENCED in err.getvalue()} p_closes={p.closes} a_closes={a.closes}"
        )

    child = run_in_child(scenario)
    assert child.output == ("raced=[True] incomplete=1 line=True p_closes=1 a_closes=1"), (
        child.output
    )


def test_a_retiring_shutdown_that_expires_inside_the_old_sink_leaves_the_swap_unfenced() -> None:
    """A fence flush that finds the worker retired, by a shutdown that expired, counts and says so.

    After the retarget's first flush the drain thread is sent into a 2 s ``emit`` on A. B's
    setter, run after the reassign, starts a ``shutdown(timeout=0.3)`` on another thread and
    waits until it has retired the worker, so the fence flush answers ``retired``; that shutdown
    then expires with the thread still inside A, and leaves A open. The swap is an unconfirmed
    one, and its line — A is "left open until a shutdown() finds the drain thread ended" — is
    true: the verdict must be ``unfenced``, counting one incomplete swap. Reading ``retired`` alone
    as ``declined`` wrote nothing and counted nothing here, for a sink really left open.
    """

    def scenario() -> str:
        err = io.StringIO()
        sys.stderr = err
        inside = threading.Event()

        class SlowA(Sink):
            slow = False

            def emit(self, batch: list[dict[str, object]]) -> None:
                if self.slow:
                    inside.set()
                    time.sleep(2.0)
                super().emit(batch)

        class StopsOthers(Sink):
            fired = False
            stopper: threading.Thread | None = None

            @property
            def log_foundry_stop_signal(self) -> threading.Event | None:  # type: ignore[override]
                return None

            @log_foundry_stop_signal.setter
            def log_foundry_stop_signal(self, value: threading.Event | None) -> None:
                if self.fired or threading.current_thread() is not threading.main_thread():
                    return
                self.fired = True
                live = _lifecycle._state.worker_exists()
                self.stopper = _start(lambda: log_foundry.shutdown(timeout=0.3))
                deadline = time.monotonic() + GATE_WAIT
                while live is not None and _lifecycle._state.retirements <= live._epoch:
                    if time.monotonic() > deadline:
                        break
                    time.sleep(0.001)

        a, b = SlowA("A"), StopsOthers("B")
        worker = _worker_on(a)
        real = Worker.flush
        calls: list[int] = []

        def slow_after_first(self_: Worker, timeout: float | None = 5.0) -> Any:
            calls.append(1)
            result = real(self_, timeout)
            if len(calls) == 1:
                a.slow = True
                _traced()
                inside.wait(GATE_WAIT)
            return result

        Worker.flush = slow_after_first  # type: ignore[method-assign]
        log_foundry.configure(sink=b)
        Worker.flush = real  # type: ignore[method-assign]
        if b.stopper is not None:
            b.stopper.join(GATE_WAIT)
        return (
            f"incomplete={worker.incomplete_swaps} line={UNFENCED in err.getvalue()} "
            f"a_closes={a.closes} a_held={_lifecycle._state.held(a)} "
            f"b_owed={_lifecycle.owes_close(b)}"
        )

    child = run_in_child(scenario)
    assert child.output == ("incomplete=1 line=True a_closes=0 a_held=True b_owed=True"), (
        child.output
    )


def test_a_setter_shutdown_that_expires_before_the_drain_leaves_stays_unfenced() -> None:
    """A setter's expiring ``shutdown()`` is deferred, so the swap completes and A is closed once.

    The drain thread is inside a 0.6 s ``emit`` on A when B's setter, run after the reassign,
    calls ``shutdown(timeout=0.3)`` itself and then works on for 0.5 s. Until SPEC-097 that
    shutdown ran inline, expired with the thread inside A and left A owed and open, and the
    verdict, which reads the owed record rather than the drain thread's liveness after the
    setter, was ``unfenced`` with one incomplete swap and its line. The setter runs on the changing
    thread, so since SPEC-097 FR-002 its ``shutdown()`` is deferred to the change's end: the swap
    completes, counting nothing, and the deferred stop closes A once (invariant 5).

    ``drain_ended`` is reported and not asserted. The deferred stop's deadline, the setter's
    0.3 s, has passed by the time the change ends, so it runs with no time to wait, and whether
    the drain thread has ended by the read just after ``configure()`` returns is the scheduler's:
    the spec measured ``False`` on its prototype, and this tree reads ``True``.
    """

    def scenario() -> str:
        err = io.StringIO()
        sys.stderr = err
        inside = threading.Event()

        class SlowA(Sink):
            slow = False

            def emit(self, batch: list[dict[str, object]]) -> None:
                if self.slow:
                    inside.set()
                    time.sleep(0.6)
                super().emit(batch)

        class ShutsDownThenWorks(Sink):
            fired = False

            @property
            def log_foundry_stop_signal(self) -> threading.Event | None:  # type: ignore[override]
                return None

            @log_foundry_stop_signal.setter
            def log_foundry_stop_signal(self, value: threading.Event | None) -> None:
                if self.fired or threading.current_thread() is not threading.main_thread():
                    return
                self.fired = True
                log_foundry.shutdown(timeout=0.3)
                time.sleep(0.5)

        a, b = SlowA("A"), ShutsDownThenWorks("B")
        worker = _worker_on(a)
        real = Worker.flush
        calls: list[int] = []

        def slow_after_first(self_: Worker, timeout: float | None = 5.0) -> Any:
            calls.append(1)
            result = real(self_, timeout)
            if len(calls) == 1:
                a.slow = True
                _traced()
                inside.wait(GATE_WAIT)
            return result

        Worker.flush = slow_after_first  # type: ignore[method-assign]
        log_foundry.configure(sink=b)
        Worker.flush = real  # type: ignore[method-assign]
        return (
            f"fired={b.fired} drain_ended={not worker._thread.is_alive()} "
            f"incomplete={worker.incomplete_swaps} line={UNFENCED in err.getvalue()} "
            f"a_owed={_lifecycle.owes_close(a)} a_closes={a.closes}"
        )

    child = run_in_child(scenario)
    output = re.sub(r" drain_ended=(True|False)", "", child.output or "")
    assert output == ("fired=True incomplete=0 line=False a_owed=False a_closes=1"), child.output


# -- SPEC-097 FR-001: the change is in flight from before its config write -----------------------


class _ParkAtSwapEntry:
    """Parks the change to ``target`` on its way into ``_swap_sink``: after its config write.

    ``config._swap_live_sink`` imports ``_swap_sink`` from ``_lifecycle`` at call time, so a patch
    of the module attribute intercepts the change after ``_rebind`` and before any section of the
    swap, which is the window SPEC-097 FR-001 publishes the change across.
    """

    def __init__(self, monkeypatch: pytest.MonkeyPatch, target: object, nested: Any = None) -> None:
        self.parked = threading.Event()
        self.release = threading.Event()
        real = _lifecycle._swap_sink

        def parked(new_sink: Any, timeout: float | None = 5.0) -> None:
            if new_sink is target and not self.parked.is_set():
                self.parked.set()
                self.release.wait(GATE_WAIT * 3)
                if nested is not None:
                    nested()
            real(new_sink, timeout)

        monkeypatch.setattr(_lifecycle, "_swap_sink", parked)


class _ParkStaleOrphan:
    """Parks one orphan log to ``target`` on the thread named ``thread`` at its owed check.

    The orphan log resolved ``target`` before the config write, so once released after a
    ``shutdown()`` it writes to ``target`` and arms it again: the one other sink owed when the
    swap decides, without which a no-worker swap returns early and arms nothing (p11's
    ``forced``).
    """

    def __init__(
        self, monkeypatch: pytest.MonkeyPatch, target: object, thread: str = "stale"
    ) -> None:
        from log_foundry import api

        self.parked = threading.Event()
        self.release = threading.Event()
        real = api._note_orphan_emit

        def note(sink: Any) -> None:
            if sink is target and threading.current_thread().name == thread:
                self.parked.set()
                self.release.wait(GATE_WAIT * 3)
            real(sink)

        monkeypatch.setattr(api, "_note_orphan_emit", note)


def test_a_no_worker_swap_does_not_arm_a_sink_a_concurrent_shutdown_closed_since_the_write(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """FR-001, the no-worker branch: the installed sink is closed once, not twice at one count.

    ``lifecycle/p11_swap_arms_a_sink_a_shutdown_closed.py``'s ``forced`` variant in process. The
    change to S is parked after its config write; an orphan log arms S and writes once; a
    ``shutdown()`` on this thread takes S and closes it; the change is then released and, with
    something owed, reaches its no-worker arm. At ``c9068a46`` that arm made S owed again and the
    last ``shutdown()`` closed it a second time at write count 1. The change was published before
    its write, so the first ``shutdown()``'s take marked it withheld and the arm is skipped.

    A is closed once, after the parked log's late write, where it used to be closed at 1 and again
    at 2: since SPEC-116 that log marks A before its owed check, so the first ``shutdown()``
    passes A over and leaves it owed, which is still the one other sink owed when the swap decides.
    """
    a, s = Sink("A"), Sink("S")
    log_foundry.configure(service="fr001", sink=a)
    log_foundry.info("a")
    stale_gate = _ParkStaleOrphan(monkeypatch, a)
    stale = threading.Thread(target=log_foundry.info, args=("late",), name="stale", daemon=True)
    stale.start()
    assert stale_gate.parked.wait(GATE_WAIT), "the stale orphan log reached its owed check"
    gate = _ParkAtSwapEntry(monkeypatch, s)
    changer = _start(lambda: log_foundry.configure(service="fr001", sink=s))
    assert gate.parked.wait(GATE_WAIT), "the change reached the window after its config write"
    log_foundry.info("s")
    log_foundry.shutdown(timeout=0.5)
    assert s.at_close == [(1, "MainThread")], f"the premise: the shutdown closed S once: {s}"
    stale_gate.release.set()
    _finish(stale)
    gate.release.set()
    _finish(changer)
    log_foundry.shutdown(timeout=2.0)
    assert s.at_close == [(1, "MainThread")], f"S was closed again with nothing written: {s}"
    assert [count for count, _ in a.at_close] == [2], f"A is closed once, after its write: {a}"


def test_a_nested_change_on_the_changing_thread_leaves_the_outer_change_its_operation(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """FR-001, frame-2 review m1: a nested ``configure(sink=X)`` does not take the outer change's op.

    The no-worker window above, with one more step: between its config write and its swap, the
    changing thread makes a nested ``configure(sink=X)``, as a signal handler there would. The
    nested swap used to read and clear the thread's published operation although it installs
    another sink, so the outer swap decided with a fresh operation the stop's take never marked,
    armed S again, and the last ``shutdown()`` closed it a second time at write count 1 (the
    frame-2 reviewer's ``p_steal.py nested-sink``, 5 of 5). The nested swap now leaves an operation
    that is not its own, and S is closed once.
    """
    a, s, x = Sink("A"), Sink("S"), Sink("X")
    log_foundry.configure(service="fr001", sink=a)
    log_foundry.info("a")
    stale_gate = _ParkStaleOrphan(monkeypatch, a)
    stale = threading.Thread(target=log_foundry.info, args=("late",), name="stale", daemon=True)
    stale.start()
    assert stale_gate.parked.wait(GATE_WAIT), "the stale orphan log reached its owed check"
    gate = _ParkAtSwapEntry(monkeypatch, s, nested=lambda: log_foundry.configure(sink=x))
    changer = _start(lambda: log_foundry.configure(service="fr001", sink=s))
    assert gate.parked.wait(GATE_WAIT), "the change reached the window after its config write"
    log_foundry.info("s")
    log_foundry.shutdown(timeout=0.5)
    stale_gate.release.set()
    _finish(stale)
    gate.release.set()
    _finish(changer)
    log_foundry.shutdown(timeout=2.0)
    assert [count for count, _ in s.at_close] == [1], (
        f"S was closed again with nothing written: {s}"
    )


def test_a_retarget_answering_declined_does_not_arm_a_sink_a_concurrent_shutdown_closed(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """FR-001, the ``declined`` branch: the installed sink is closed once.

    The change to B is inside its retarget's fence flush when an orphan log arms B and a
    ``shutdown()`` on another thread, whose wait for the change's decision runs out, stops the
    worker and takes B. The retarget then answers ``declined``; at ``c9068a46`` the change armed B
    anyway and the exit closed it a second time at one write count (SPEC-054's trade, reversed).
    """
    a, b = Sink("A"), Sink("B")
    _worker_on(a)
    verdicts: list[str] = []
    real_retarget = Worker.retarget
    real_flush = Worker.flush
    fired: list[bool] = []
    changing: list[bool] = []

    def flush_then_race(self_: Worker, timeout: float | None = 5.0) -> Any:
        result = real_flush(self_, timeout)
        if changing and not fired:
            fired.append(True)
            log_foundry.info("to b")
            stop = _start(lambda: log_foundry.shutdown(timeout=0.3))
            _finish(stop)
        return result

    def recording(self_: Worker, new_sink: Any, deadline: float | None = None) -> Any:
        outcome = real_retarget(self_, new_sink, deadline)
        if new_sink is b:
            verdicts.append(outcome.verdict)
        return outcome

    monkeypatch.setattr(Worker, "flush", flush_then_race)
    monkeypatch.setattr(Worker, "retarget", recording)
    changing.append(True)
    log_foundry.configure(sink=b)
    assert fired, "the premise: the race ran inside the retarget's first flush"
    assert verdicts == ["declined"], f"the premise: the retarget declined, read {verdicts}"
    _lifecycle._close_owed()
    assert _once(b), f"B was not closed exactly once: {b}"


def _force_fenced(monkeypatch: pytest.MonkeyPatch, a: Sink, b: Sink) -> list[str]:
    """Forces the ``fenced`` choreography: a stop whose wait runs out takes B mid-change.

    A live worker on A; the change to B is parked after its retarget answered; an orphan log
    writes to B and arms it; a ``shutdown()`` on another thread waits out its closer grace for the
    change, stops the worker, takes B and closes it; the change is then released. Shared with
    SPEC-099's ``tests/test_soak_known.py``, which records B's events under the model soak's
    wrappers and holds them to the fixed ``fenced`` record.

    Returns:
      Each verdict the retarget to B answered.
    """
    _worker_on(a)
    verdicts: list[str] = []
    real = Worker.retarget
    release = threading.Event()
    parked = threading.Event()

    def parked_after(self_: Worker, new_sink: Any, deadline: float | None = None) -> Any:
        outcome = real(self_, new_sink, deadline)
        if new_sink is b:
            verdicts.append(outcome.verdict)
            parked.set()
            release.wait(GATE_WAIT * 3)
        return outcome

    monkeypatch.setattr(Worker, "retarget", parked_after)
    swap = _start(lambda: log_foundry.configure(sink=b))
    assert parked.wait(GATE_WAIT), "the swap reached its window"
    log_foundry.info("to b")
    stop = _start(lambda: log_foundry.shutdown(timeout=6.0))
    _finish(stop)
    release.set()
    _finish(swap)
    return verdicts


def test_a_retarget_answering_fenced_after_an_expired_wait_closes_the_sink_once(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """SPEC-108 FR-002, the first window: a withheld change arms nothing, so B is closed once.

    The change to B is parked after its retarget answered ``fenced``: the worker already delivers
    to B. An orphan log writes to B and arms it, and a concurrent ``shutdown()`` whose wait for the
    change's decision runs out after its two-second closer grace retires and stops the worker,
    takes B and closes it, which marks the change withheld. That take comes after the drain thread
    ended, so it saw the worker the change retargets already retired, and that worker can never
    write B again. The change is released and arms nothing (SPEC-108's keyed withhold), so B is
    not owed when ``configure()`` returns, and the exit drain does not close it a second time at
    the same write count, which SPEC-097 FR-001's kept ``fenced`` arm used to do.
    """
    published: list[tuple[object, _lifecycle._Operation]] = []
    real_open = _lifecycle.open_command_swap

    def recording(budget: float | None, installing: Any, change: Any) -> _lifecycle._Operation:
        op = real_open(budget, installing, change)
        published.append((installing, op))
        return op

    monkeypatch.setattr(_lifecycle, "open_command_swap", recording)
    a, b = Sink("A"), Sink("B")
    verdicts = _force_fenced(monkeypatch, a, b)
    assert b.close_seen.wait(GATE_WAIT), f"the stop never closed B: {b}"
    premises = {
        "verdicts": verdicts,
        "closed by the stop": b.closes,
        "owed when configure() returned": _lifecycle.owes_close(b),
        "withheld": [op.withheld for installing, op in published if installing is b],
        "the take saw the worker retired": [
            getattr(op, "withheld_saw", None) is _lifecycle._state.worker_exists()
            for installing, op in published
            if installing is b
        ],
    }
    _lifecycle._close_owed()
    closes = [count for count, _ in b.at_close]
    assert closes == [b.events], f"B's closes {b.at_close}; premises {premises}"
    assert premises == {
        "verdicts": ["fenced"],
        "closed by the stop": 1,
        "owed when configure() returned": False,
        "withheld": [True],
        "the take saw the worker retired": [True],
    }, premises


def test_a_stale_take_by_a_second_change_does_not_withhold_the_first_changes_arm(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """FR-001's first bound: only a ``_close_owed`` take withholds, never a swap's stale take.

    Two sink changes run unserialized on the worker path. The first, to B, is parked after its
    config write, holding ``config._sink_lock``, and an orphan log writes to B and arms it. The
    second, to C, gives up waiting for the lock and proceeds alongside: its stale loop takes B and
    closes it, then retargets the worker to C. The first change is released and retargets the
    worker to B. That take was a swap's, not a stop's, so the first change is not withheld and arms
    B; a traced call writes to B again and the exit closes it after that write, so B's closes
    enter at ``[1, 2]``. A withhold keyed on any take marked the change here: on ``fenced`` its arm
    stays regardless, so the mark itself is read, which is what fails for that mutant.
    """
    from log_foundry import worker as worker_module

    a, b, c = Sink("A"), Sink("B"), Sink("C")
    _worker_on(a)
    published: list[_lifecycle._Operation] = []
    real_open = _lifecycle.open_command_swap

    def recording(budget: float | None, installing: Any, change: Any) -> _lifecycle._Operation:
        op = real_open(budget, installing, change)
        if installing is b:
            published.append(op)
        return op

    monkeypatch.setattr(_lifecycle, "open_command_swap", recording)
    gate = _ParkAtSwapEntry(monkeypatch, b)
    first = _start(lambda: log_foundry.configure(sink=b))
    assert gate.parked.wait(GATE_WAIT), "the first change reached its window"
    log_foundry.info("b once")
    assert _lifecycle.owes_close(b), "the premise: the orphan log armed B"
    monkeypatch.setattr(worker_module, "DEFAULT_SWAP_TIMEOUT", 0.2)
    log_foundry.configure(sink=c)
    deadline = time.monotonic() + GATE_WAIT
    while not b.at_close and time.monotonic() < deadline:
        time.sleep(0.01)
    assert [count for count, _ in b.at_close] == [1], f"the premise: a stale take closed B: {b}"
    assert published and not published[0].withheld, "a swap's stale take withheld the change"
    gate.release.set()
    _finish(first)
    _traced()
    log_foundry.shutdown(timeout=5.0)
    assert b.events > 1, f"the premise: B was written again after its close: {b}"
    assert [count for count, _ in b.at_close] == [1, b.events], f"B's closes: {b}"


def test_a_shutdown_merged_into_a_running_stop_moves_no_counter() -> None:
    """SPEC-097 FR-002: a ``shutdown()`` from a sink's ``close()`` during a stop is merged.

    It returns at once and does nothing else: the running stop has already moved the retirement
    count, set the stop signal and will close what is owed. So ``retirements`` and every term of
    the event ledger read the same just after the inner call as just before it, which a merged
    call that re-ran any part of a stop would move (invariant 2).
    """

    def scenario() -> str:
        class ShutsDownInClose(Sink):
            reading: str = ""

            def close(self) -> None:
                before = (_lifecycle._state.retirements, repr(_lifecycle._ledger_snapshot()))
                started = time.monotonic()
                log_foundry.shutdown(timeout=None)
                took = time.monotonic() - started
                after = (_lifecycle._state.retirements, repr(_lifecycle._ledger_snapshot()))
                self.reading = f"same={before == after} quick={took < 0.5}"
                super().close()

        s = ShutsDownInClose("S")
        log_foundry.configure(service="merged", sink=s)
        log_foundry.info("one")
        log_foundry.shutdown(timeout=5.0)
        return f"{s.reading} closes={s.closes} retirements={_lifecycle._state.retirements}"

    child = run_in_child(scenario)
    assert child.output == "same=True quick=True closes=1 retirements=1", child.output


def test_every_published_change_drops_its_sink_once_its_configure_returns(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """FR-001: a change published before its write references no sink once ``configure()`` returns.

    A published operation that kept ``installing`` would hold every superseded sink alive past its
    change, which SPEC-081's bounded ownership record refuses; ``close_command_swap`` clears it.
    Every operation ``configure(sink=...)`` publishes is recorded, on both paths and across a
    re-entrant-free sequence of changes, and read once each call has returned.
    """
    published: list[_lifecycle._Operation] = []
    real = _lifecycle.open_command_swap

    def recording(budget: float | None, installing: Any, change: Any) -> _lifecycle._Operation:
        op = real(budget, installing, change)
        published.append(op)
        return op

    monkeypatch.setattr(_lifecycle, "open_command_swap", recording)
    first = Sink("first")
    log_foundry.configure(service="published", sink=first)
    log_foundry.info("orphan")
    log_foundry.configure(sink=Sink("second"))
    _traced()
    log_foundry.flush(timeout=5.0)
    log_foundry.configure(sink=Sink("third"))
    log_foundry.configure(sink=Sink("fourth"))
    assert len(published) == 4, published
    kept = [op for op in published if op.installing is not None]
    assert not kept, f"{len(kept)} published change(s) still reference a sink after returning"
    assert all(op.decided.is_set() for op in published)
    assert not _lifecycle._state._swaps_running


# -- SPEC-108: a withheld sink change arms nothing where the shutdown saw its worker retired


NEGATIVE_WAIT = 1.0
"""Seconds a test waits for a close that, on a tree that passes the sink over, never starts."""


class _Watched(Sink):
    """A counting sink that reports the worker's writes and can hold a close open.

    ``gate``, when set, holds the drain thread inside ``emit`` until it is opened.
    ``hold_close``, while true, holds each ``close()`` open until a write lands inside it or
    ``GATE_WAIT`` passes, so a close that overlaps a live write is seen; ``overlaps`` records each
    write entered during a close and each close entered during another. ``progress``, when given,
    is set as a close enters, so one wait can end on "a close entered or something else happened".
    """

    def __init__(self, name: str) -> None:
        super().__init__(name)
        self.worker_wrote = threading.Event()
        self.worker_inside = threading.Event()
        self.gate: threading.Event | None = None
        self.hold_close = False
        self.close_entered = threading.Event()
        self.written_in_close = threading.Event()
        self.progress: threading.Event | None = None
        self.overlaps: list[str] = []
        self.closing = 0

    def emit(self, batch: list[dict[str, object]]) -> None:
        """Counts the batch, records an overlap with a close, and holds the worker at the gate."""
        name = threading.current_thread().name
        with self.lock:
            self.events += len(batch)
            if self.closing:
                self.overlaps.append(f"a write by {name} inside a close")
                self.written_in_close.set()
        if name.startswith("log-foundry-worker"):
            self.worker_wrote.set()
            if self.gate is not None:
                self.worker_inside.set()
                self.gate.wait(GATE_WAIT * 3)

    def close(self) -> None:
        """Records the close, and holds it open while ``hold_close`` is true."""
        name = threading.current_thread().name
        with self.lock:
            if self.closing:
                self.overlaps.append(f"a close by {name} while another close ran")
            self.closing += 1
            self.at_close.append((self.events, name))
        self.close_entered.set()
        if self.progress is not None:
            self.progress.set()
        try:
            if self.hold_close:
                self.written_in_close.wait(GATE_WAIT)
        finally:
            with self.lock:
                self.closing -= 1
            self.close_seen.set()


class _Wrap(_Watched):
    """A caller's wrapper over one inner sink; its ``close()`` forwards only when ``forward``."""

    def __init__(self, name: str, inner: Sink, *, forward: bool) -> None:
        super().__init__(name)
        self.inner = inner
        self.forward = forward

    def emit(self, batch: list[dict[str, object]]) -> None:
        """Counts the batch, then hands it to the inner sink."""
        super().emit(batch)
        self.inner.emit(batch)

    def close(self) -> None:
        """Records the close, then closes the inner sink when it forwards."""
        super().close()
        if self.forward:
            self.inner.close()


def _named(work: Any, name: str) -> threading.Thread:
    thread = threading.Thread(target=work, name=name, daemon=True)
    thread.start()
    return thread


def _last_close_after_last_write(sink: Sink) -> bool:
    """The last close entered at the sink's last count; false for a sink never closed."""
    return [count for count, _ in sink.at_close][-1:] == [sink.events]


class _Choreo:
    """The hold points SPEC-108's forced tests share, each keyed on a named thread.

    A park records its arrival and waits, bounded, for its release; ``release_all`` frees every
    park, and each test calls it in a ``finally`` so a failed premise leaves no thread parked.
    """

    def __init__(self, monkeypatch: pytest.MonkeyPatch) -> None:
        self.mp = monkeypatch
        self._parks: dict[str, tuple[threading.Event, threading.Event]] = {}
        self.snapshot: list[int] = []
        self.ops: dict[str, tuple[object, _lifecycle._Operation]] = {}
        self.verdicts: list[tuple[str, str, object]] = []
        self.first_take_saw: list[object] = []
        self.ceded: list[object] = []

    def _pair(self, key: str) -> tuple[threading.Event, threading.Event]:
        return self._parks.setdefault(key, (threading.Event(), threading.Event()))

    def park(self, key: str) -> None:
        arrived, release = self._pair(key)
        arrived.set()
        release.wait(GATE_WAIT * 3)

    def arrive(self, key: str, what: str) -> None:
        assert self._pair(key)[0].wait(GATE_WAIT), what

    def arrived(self, key: str) -> bool:
        return self._pair(key)[0].is_set()

    def go(self, key: str) -> None:
        self._pair(key)[1].set()

    def release_all(self) -> None:
        for _arrived, release in list(self._parks.values()):
            release.set()

    def op(self, thread: str) -> _lifecycle._Operation | None:
        entry = self.ops.get(thread)
        return None if entry is None else entry[1]

    def saw(self, thread: str) -> object:
        """The change's ``withheld_saw``, or ``None`` on a tree without the attribute."""
        return getattr(self.op(thread), "withheld_saw", None)

    def hold_stop_entry(self, thread: str = "stop-A") -> None:
        real = _lifecycle._await_swap_decisions

        def await_swaps(op: Any, swaps: Any) -> Any:
            if threading.current_thread().name == thread and not self.snapshot:
                self.snapshot.append(len(swaps))
                self.park("stop-entry")
            return real(op, swaps)

        self.mp.setattr(_lifecycle, "_await_swap_decisions", await_swaps)

    def record_ops(self, park: str | None = None) -> None:
        real = _lifecycle.open_command_swap

        def open_swap(budget: float | None, installing: Any, change: Any) -> Any:
            op = real(budget, installing, change)
            name = threading.current_thread().name
            if name not in self.ops:
                self.ops[name] = (installing, op)
                if name == park:
                    self.park("published")
            return op

        self.mp.setattr(_lifecycle, "open_command_swap", open_swap)

    def hold_after_first_take(self, thread: str = "stop-A") -> None:
        real = _lifecycle._close_owed

        def close_owed(op: Any = None, *, bystander_wait: bool = True, only: Any = None) -> Any:
            result = real(op, bystander_wait=bystander_wait, only=only)
            if threading.current_thread().name == thread and not self.first_take_saw:
                self.first_take_saw.append(_lifecycle._state.worker_exists())
                self.park("first-take")
            return result

        self.mp.setattr(_lifecycle, "_close_owed", close_owed)

    def record_retargets(
        self, *, park_before: str | None = None, park_after: str | None = None
    ) -> None:
        real = Worker.retarget

        def retarget(self_: Worker, new_sink: Any, deadline: float | None = None) -> Any:
            name = threading.current_thread().name
            if name == park_before:
                self.park("in-retarget")
            outcome = real(self_, new_sink, deadline)
            self.verdicts.append((name, outcome.verdict, outcome.previous))
            if name == park_after:
                self.park("in-retarget")
            return outcome

        self.mp.setattr(Worker, "retarget", retarget)

    def record_cedes(self) -> None:
        real = _lifecycle._CloseRegistry.cede

        def cede(self_: Any, sink: Any, folded: Any) -> Any:
            self.ceded.append(sink)
            return real(self_, sink, folded)

        self.mp.setattr(_lifecycle._CloseRegistry, "cede", cede)

    def hold_worker_before_batch(self) -> dict[str, bool]:
        """Parks the drain thread once, at its batch's first offer, before it writes."""
        real = _lifecycle.offer_once
        armed = {"on": False}

        def offer_once(sink: Any, *rest: Any) -> Any:
            if armed["on"] and threading.current_thread().name.startswith("log-foundry-worker"):
                armed["on"] = False
                self.park("worker-before-batch")
            return real(sink, *rest)

        self.mp.setattr(_lifecycle, "offer_once", offer_once)
        return armed


def _force_retarget(
    monkeypatch: pytest.MonkeyPatch, choreo: _Choreo, *, change_first: bool, same_sink: bool
) -> tuple[_Watched, _Watched, dict[str, object]]:
    """Forces SPEC-108's retarget order (``spec108_forced_retarget.py``) or its same-sink sub-path.

    Retarget: a no-worker ``shutdown()`` A is held at its entry; a traced call builds a late
    worker W on S0; ``configure(sink=S1)`` C reassigns W and is held at the new sink's offer; a log
    with no span writes S1; a second traced call's batch holds W inside S1's ``emit``; C is released
    into its fence flush and the test waits until its fence marker is queued. Same-sink (no log
    outside a span, ``spec108_forced_same_sink.py``): C is held after its config write, a traced
    call builds W on S1 itself, and C, released, is held at the offer its same-sink retarget
    makes. Then the stop decides first (A retires and stops W, takes S1 seeing W retired, closes
    it) or the change does (``change_first``, the control). S1's closes are read at the decide
    point, as the change is released into its decision: that premise is what orders the stop's
    last take before the decision, since ``withheld`` alone also holds when the take lands just
    after a decision the change has made while still in ``_swaps_running``.

    Returns:
      S0, S1 and the premises the run recorded.
    """
    s0, s1 = _Watched("S0"), _Watched("S1")
    gate = threading.Event()
    if not same_sink:
        s1.gate = gate
    choreo.hold_stop_entry()
    choreo.record_ops()
    in_retarget = threading.local()
    fence_queued = threading.Event()
    owed_at_return: list[bool] = []
    closed_at_decide: list[int] = []
    fence_behind_write: list[bool] = []
    real_retarget, real_offer = Worker.retarget, _lifecycle.offer_once
    real_put, real_stop, real_swap = Worker._put_marker, Worker.stop, _lifecycle._swap_sink

    def retarget(self_: Worker, new_sink: Any, deadline: float | None = None) -> Any:
        in_retarget.on = True
        try:
            outcome = real_retarget(self_, new_sink, deadline)
        finally:
            in_retarget.on = False
        if threading.current_thread().name == "change-C":
            choreo.verdicts.append(("change-C", outcome.verdict, outcome.previous))
            choreo.park("decide")
            closed_at_decide.append(len(s1.at_close))
        return outcome

    def offer_once(sink: Any, *rest: Any) -> Any:
        result = real_offer(sink, *rest)
        if getattr(in_retarget, "on", False) and threading.current_thread().name == "change-C":
            choreo.park("reassigned")
        return result

    def put_marker(self_: Worker, marker: Any, deadline: float | None) -> bool:
        result = real_put(self_, marker, deadline)
        if threading.current_thread().name == "change-C" and choreo.arrived("reassigned"):
            if not fence_queued.is_set():
                fence_behind_write.append(s1.worker_inside.is_set())
            fence_queued.set()
        return result

    def stop(self_: Worker, *args: Any, **kwargs: Any) -> Any:
        if threading.current_thread().name == "stop-A":
            gate.set()
        return real_stop(self_, *args, **kwargs)

    def swap_sink(new_sink: Any, timeout: float | None = 5.0) -> None:
        if same_sink and threading.current_thread().name == "change-C":
            choreo.park("before-swap")
        real_swap(new_sink, timeout)

    monkeypatch.setattr(Worker, "retarget", retarget)
    monkeypatch.setattr(_lifecycle, "offer_once", offer_once)
    monkeypatch.setattr(Worker, "_put_marker", put_marker)
    monkeypatch.setattr(Worker, "stop", stop)
    monkeypatch.setattr(_lifecycle, "_swap_sink", swap_sink)

    def change() -> None:
        log_foundry.configure(service="spec108", sink=s1)
        owed_at_return.append(_lifecycle.owes_close(s1))

    log_foundry.configure(service="spec108", sink=s0)
    stop_a = _named(lambda: log_foundry.shutdown(timeout=5.0), "stop-A")
    choreo.arrive("stop-entry", "stop-A never reached its wait")
    if same_sink:
        change_c = _named(change, "change-C")
        choreo.arrive("before-swap", "change-C never reached its swap")
        _named(_traced, "span-T").join(GATE_WAIT)
        assert s1.worker_wrote.wait(GATE_WAIT), "no worker built during stop-A wrote S1"
        choreo.go("before-swap")
        choreo.arrive("reassigned", "change-C never reached its same-sink offer")
        choreo.go("reassigned")
    else:
        _named(_traced, "span-1").join(GATE_WAIT)
        assert s0.worker_wrote.wait(GATE_WAIT), "no worker built during stop-A wrote S0"
        change_c = _named(change, "change-C")
        choreo.arrive("reassigned", "change-C never reassigned the worker")
        _named(lambda: log_foundry.info("orphan"), "orphan-O").join(GATE_WAIT)
        _named(_traced, "span-2").join(GATE_WAIT)
        assert s1.worker_inside.wait(GATE_WAIT), "the worker never entered S1"
        choreo.go("reassigned")
        assert fence_queued.wait(GATE_WAIT), "change-C's fence marker was never queued"
    if change_first:
        gate.set()
        choreo.arrive("decide", "change-C's retarget never returned")
        choreo.go("decide")
        _finish(change_c)
        choreo.go("stop-entry")
        _finish(stop_a)
    else:
        choreo.go("stop-entry")
        _finish(stop_a)
        choreo.arrive("decide", "change-C's retarget never returned")
        choreo.go("decide")
        _finish(change_c)
    worker = _lifecycle._state.worker_exists()
    op = choreo.op("change-C")
    premises: dict[str, object] = {
        "snapshot": choreo.snapshot,
        "verdicts": [(v, p is (s1 if same_sink else s0)) for _, v, p in choreo.verdicts],
        "withheld": getattr(op, "withheld", None),
        "the take saw the worker retired": choreo.saw("change-C") is worker,
        "owed when configure() returned": owed_at_return,
        "S1's closes when the change went on to decide": closed_at_decide,
        "S1's first close was stop-A's": bool(s1.at_close) and s1.at_close[0][1] == "stop-A",
    }
    if not same_sink:
        premises["the fence was queued behind the worker's write"] = fence_behind_write
    return s0, s1, premises


def _retarget_test(monkeypatch: pytest.MonkeyPatch, *, change_first: bool, same_sink: bool) -> None:
    choreo = _Choreo(monkeypatch)
    try:
        _s0, s1, premises = _force_retarget(
            monkeypatch, choreo, change_first=change_first, same_sink=same_sink
        )
        _lifecycle._close_owed()
    finally:
        choreo.release_all()
    closes = [count for count, _ in s1.at_close]
    assert closes == [s1.events], f"S1's closes {s1.at_close}; premises {premises}"
    expected: dict[str, object] = {
        "snapshot": [0],
        "verdicts": [("fenced", True)],
        "withheld": not change_first,
        "the take saw the worker retired": not change_first,
        "owed when configure() returned": [change_first],
        "S1's closes when the change went on to decide": [0 if change_first else 1],
        "S1's first close was stop-A's": True,
    }
    if not same_sink:
        expected["the fence was queued behind the worker's write"] = [True]
    assert premises == expected, premises


def test_a_withheld_change_whose_retarget_reassigned_and_fenced_arms_nothing(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """SPEC-108 FR-001: the soak's order, a reassign answering ``fenced``, closes S1 once.

    ``spec108_forced_retarget.py`` in process. The no-worker stop A's last take comes after it
    retired and stopped the late worker W, so it takes S1, marks the change withheld and records W,
    already retired, as what it saw. W can never write S1 again, so the change arms nothing and the
    exit drain does not close S1 a second time at one count, which ``6430b618`` did.
    """
    _retarget_test(monkeypatch, change_first=False, same_sink=False)


def test_a_change_that_decides_before_the_stop_on_the_retarget_path_closes_the_sink_once(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """SPEC-108 FR-001's control: the change decides first, is not withheld, and S1 closes once."""
    _retarget_test(monkeypatch, change_first=True, same_sink=False)


def test_a_withheld_change_fenced_at_once_on_the_sink_the_worker_holds_arms_nothing(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """SPEC-108 FR-001: the same-sink sub-path, with no log outside a span, closes S1 once.

    ``spec108_forced_same_sink.py`` in process: the late worker is built on S1 itself, so the
    change's retarget answers ``fenced`` at once with ``previous is S1``, and the stop's take, after
    it retired and stopped that worker, marks the change and records the worker it saw retired.
    """
    _retarget_test(monkeypatch, change_first=False, same_sink=True)


def test_a_change_that_decides_before_the_stop_on_the_same_sink_closes_it_once(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """SPEC-108 FR-001's control for the same-sink sub-path."""
    _retarget_test(monkeypatch, change_first=True, same_sink=True)


@pytest.mark.parametrize("forward", [True, False], ids=["forward", "noforward"])
def test_a_withheld_change_that_cedes_still_arms_the_holder(
    monkeypatch: pytest.MonkeyPatch, forward: bool
) -> None:
    """SPEC-108 FR-001, the cede exception on the worker branch (``cede_wrap.py``).

    W is a caller's wrapper over K. A no-worker stop's first take, with no worker yet, closes W and
    marks the change to W withheld, seeing no worker; a late worker built on K arms K and writes it;
    the change retargets that worker from K to W, ``fenced``, and its section cedes K. The take saw
    no worker, so the change records a withheld arm of W with K (SPEC-119 FR-001), and the exit's
    take settles it: K is closed after its last write and W, which the stop already closed, is not
    closed again. Before SPEC-119 the change armed W and W was closed a second time in sequence at
    one count, the cede cost. On the universal withhold the change cedes K and arms nothing, so K
    is written after its last close.
    """
    choreo = _Choreo(monkeypatch)
    k = _Watched("K")
    w = _Wrap("W", k, forward=forward)
    stale_gate = _ParkStaleOrphan(monkeypatch, w)
    try:
        log_foundry.configure(service="spec108", sink=w)
        stale = _named(lambda: log_foundry.info("stale"), "stale")
        assert stale_gate.parked.wait(GATE_WAIT), "the stale log never reached its owed check"
        log_foundry.configure(service="spec108", sink=k)
        stale_gate.release.set()
        _finish(stale)
        choreo.hold_stop_entry()
        choreo.record_ops(park="change-C")
        choreo.hold_after_first_take()
        choreo.record_retargets()
        choreo.record_cedes()
        stop_a = _named(lambda: log_foundry.shutdown(timeout=5.0), "stop-A")
        choreo.arrive("stop-entry", "stop-A never reached its wait")
        change_c = _named(lambda: log_foundry.configure(service="spec108", sink=w), "change-C")
        choreo.arrive("published", "change-C never published its change")
        choreo.go("stop-entry")
        choreo.arrive("first-take", "stop-A never finished its first take")
        _named(_traced, "span-1").join(GATE_WAIT)
        assert k.worker_wrote.wait(GATE_WAIT), "no late worker wrote K"
        choreo.go("published")
        _finish(change_c)
        choreo.go("first-take")
        _finish(stop_a)
        _lifecycle._close_owed()
    finally:
        stale_gate.release.set()
        choreo.release_all()
    premises = {
        "first take saw a worker": choreo.first_take_saw,
        "verdicts": [(v, p is k) for name, v, p in choreo.verdicts if name == "change-C"],
        "withheld": getattr(choreo.op("change-C"), "withheld", None),
        "withheld_saw": choreo.saw("change-C"),
        "ceded K": any(s is k for s in choreo.ceded),
        "K owed after the exit take": _lifecycle.owes_close(k),
    }
    w_counts = [count for count, _ in w.at_close]
    assert _last_close_after_last_write(k), f"K {k.at_close} at {k.events}; premises {premises}"
    assert len(w_counts) == 1, f"W {w.at_close}; {premises}"
    assert premises == {
        "first take saw a worker": [None],
        "verdicts": [("fenced", True)],
        "withheld": True,
        "withheld_saw": None,
        "ceded K": True,
        "K owed after the exit take": False,
    }, premises


@pytest.mark.parametrize("forward", [True, False], ids=["forward", "noforward"])
def test_a_withheld_no_worker_change_that_cedes_arms_the_holder(
    monkeypatch: pytest.MonkeyPatch, forward: bool
) -> None:
    """SPEC-108 FR-001, the no-worker twin of the cede exception, a gap on ``6430b618``.

    ``configure(sink=W)``, a log with no span resolves W and is held; ``configure(sink=K)`` returns
    at once and the held log arms and writes W. A no-worker stop A is held at its entry; the change
    C to W publishes and is held before its config write; A's first take closes W and marks C. A
    returns; a log with no span arms and writes K; C, released with no worker, finds K owed and
    kept by W's graph, so K is in ``joining``. ``6430b618`` cedes K and arms nothing, leaving K
    written after its last close and owed by nothing; SPEC-108 armed W because its section cedes,
    closing W a second time at one count, and since SPEC-119 the change records a withheld arm of
    W with K, which the exit's take settles: K closed after its last write, W closed once.

    The log to K came while A was still running until SPEC-116: A now closes a sink an orphan log
    first reached during its closes (FR-005), so that log comes after A returns, which leaves K owed
    when C decides, the state this test is about.
    """
    choreo = _Choreo(monkeypatch)
    k = _Watched("K")
    w = _Wrap("W", k, forward=forward)
    stale_gate = _ParkStaleOrphan(monkeypatch, w)
    try:
        log_foundry.configure(service="spec108", sink=w)
        stale = _named(lambda: log_foundry.info("stale"), "stale")
        assert stale_gate.parked.wait(GATE_WAIT), "the stale log never reached its owed check"
        log_foundry.configure(service="spec108", sink=k)
        stale_gate.release.set()
        _finish(stale)
        choreo.hold_stop_entry()
        choreo.record_ops(park="change-C")
        choreo.hold_after_first_take()
        choreo.record_cedes()
        stop_a = _named(lambda: log_foundry.shutdown(timeout=5.0), "stop-A")
        choreo.arrive("stop-entry", "stop-A never reached its wait")
        change_c = _named(lambda: log_foundry.configure(service="spec108", sink=w), "change-C")
        choreo.arrive("published", "change-C never published its change")
        choreo.go("stop-entry")
        choreo.arrive("first-take", "stop-A never finished its first take")
        choreo.go("first-take")
        _finish(stop_a)
        log_foundry.info("k")
        no_worker = _lifecycle._state.worker_exists() is None
        choreo.go("published")
        _finish(change_c)
        _lifecycle._close_owed()
    finally:
        stale_gate.release.set()
        choreo.release_all()
    premises = {
        "no worker": no_worker,
        "withheld": getattr(choreo.op("change-C"), "withheld", None),
        "ceded K": any(s is k for s in choreo.ceded),
        "K owed after the exit take": _lifecycle.owes_close(k),
    }
    w_counts = [count for count, _ in w.at_close]
    assert _last_close_after_last_write(k), f"K {k.at_close} at {k.events}; premises {premises}"
    assert len(w_counts) == 1, f"W {w.at_close}; {premises}"
    assert premises == {
        "no worker": True,
        "withheld": True,
        "ceded K": True,
        "K owed after the exit take": False,
    }, premises


@pytest.mark.parametrize("verdict", ["declined", "fenced"])
def test_a_withheld_change_whose_take_saw_the_worker_retired_arms_when_it_cedes(
    monkeypatch: pytest.MonkeyPatch, verdict: str, forward: bool = True
) -> None:
    """SPEC-108 FR-001, the ``joins or`` term (the execution review's ``p_joins.py``).

    K is configured and a log with no span resolves it and is held before its arm; the worker is
    built on P. The change to R, a caller's wrapper over K, is held inside ``Worker.retarget``,
    before it for ``declined`` and after it for ``fenced``. A log with no span writes R and arms
    it; a ``shutdown(timeout=0.5)`` B gives up waiting for the change, retires and stops the worker,
    and its take, once the drain thread has ended, takes P and R and marks the change, seeing the
    worker retired. The held log arms K and writes it. The change, released, finds K kept and owed,
    so ``joins = [K]``: it arms R though the key alone would withhold it, and K is closed after its
    last write. ``6430b618``'s ``declined`` change cedes K and arms nothing, and without the
    ``joins or`` term so does the ``fenced`` one. Under SPEC-108 R was closed twice in sequence at
    one count, the cede cost; since SPEC-119 the change records a withheld arm of R with K, so R is
    closed once and K after its last write. ``forward`` is the wrapper's; the default is this
    test's own, and :func:`test_a_withheld_cede_attaches_a_member_beneath_a_non_forwarding_wrapper`
    runs the same order with a wrapper that does not forward.
    """
    choreo = _Choreo(monkeypatch)
    k, p = _Watched("K"), _Watched("P")
    r = _Wrap("R", k, forward=forward)
    stale_gate = _ParkStaleOrphan(monkeypatch, k, thread="stale-L")
    real_close_owed = _lifecycle._close_owed

    def close_owed(op: Any = None, *, bystander_wait: bool = True, only: Any = None) -> Any:
        if threading.current_thread().name == "stop-B":
            worker = _lifecycle._state.worker_exists()
            if worker is not None:
                worker._thread.join(GATE_WAIT)
        return real_close_owed(op, bystander_wait=bystander_wait, only=only)

    try:
        log_foundry.configure(service="spec108", sink=k)
        stale = _named(lambda: log_foundry.info("stale"), "stale-L")
        assert stale_gate.parked.wait(GATE_WAIT), "the stale log never reached its owed check"
        log_foundry.configure(service="spec108", sink=p)
        _named(_traced, "span-1").join(GATE_WAIT)
        assert p.worker_wrote.wait(GATE_WAIT), "the worker never wrote P"
        choreo.record_ops()
        if verdict == "declined":
            choreo.record_retargets(park_before="change-C")
        else:
            choreo.record_retargets(park_after="change-C")
        monkeypatch.setattr(_lifecycle, "_close_owed", close_owed)
        change_c = _named(lambda: log_foundry.configure(service="spec108", sink=r), "change-C")
        choreo.arrive("in-retarget", "change-C was never held in its retarget")
        _named(lambda: log_foundry.info("orphan"), "orphan-O").join(GATE_WAIT)
        owed_r = _lifecycle.owes_close(r)
        stop_b = _named(lambda: log_foundry.shutdown(timeout=0.5), "stop-B")
        _finish(stop_b)
        closed_r = list(r.at_close)
        stale_gate.release.set()
        _finish(stale)
        owed_k = _lifecycle.owes_close(k)
        choreo.go("in-retarget")
        _finish(change_c)
        log_foundry.shutdown(timeout=5.0)
        _lifecycle._close_owed()
    finally:
        stale_gate.release.set()
        choreo.release_all()
    worker = _lifecycle._state.worker_exists()
    premises = {
        "R owed before B": owed_r,
        "B closed R": len(closed_r) == 1,
        "K owed before the change decided": owed_k,
        "verdicts": [v for name, v, _ in choreo.verdicts if name == "change-C"],
        "withheld": getattr(choreo.op("change-C"), "withheld", None),
        "the take saw the worker retired": choreo.saw("change-C") is worker,
    }
    r_counts = [count for count, _ in r.at_close]
    assert _last_close_after_last_write(k), f"K {k.at_close} at {k.events}; premises {premises}"
    assert not _lifecycle.owes_close(k), f"K is still owed; premises {premises}"
    if not forward:
        assert [count for count, _ in k.at_close] == [k.events], f"K {k.at_close}; {premises}"
    assert len(r_counts) == 1, f"R {r.at_close}; {premises}"
    assert premises == {
        "R owed before B": True,
        "B closed R": True,
        "K owed before the change decided": True,
        "verdicts": [verdict],
        "withheld": True,
        "the take saw the worker retired": True,
    }, premises


@pytest.mark.parametrize("verdict", ["declined", "fenced"])
def test_a_withheld_cede_attaches_a_member_beneath_a_non_forwarding_wrapper(
    monkeypatch: pytest.MonkeyPatch, verdict: str
) -> None:
    """SPEC-119 FR-004 (§12 #38): the ``joins`` order above, with R a wrapper that does not forward.

    K is armed after the change read R's graph, so SPEC-101's attach at the swap's start never saw
    it; the cede into R's withheld arm attaches it (FR-004), and the next take settles R by closing
    K in its place. K is closed exactly once, after its last write. Before SPEC-119 K was written
    and never closed.
    """
    test_a_withheld_change_whose_take_saw_the_worker_retired_arms_when_it_cedes(
        monkeypatch, verdict, forward=False
    )


def test_a_log_with_no_span_after_a_withheld_change_arms_the_sink_it_writes(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """SPEC-108 FR-002: an orphan log after a withheld change arms S1 on its owed miss.

    The retarget order of the first FR-001 test leaves S1 closed once and owed by nothing when the
    change returns. A level call made outside any span then writes S1, which arms it, so the exit
    drain closes it again after that write.
    """
    choreo = _Choreo(monkeypatch)
    try:
        _s0, s1, premises = _force_retarget(
            monkeypatch, choreo, change_first=False, same_sink=False
        )
        log_foundry.info("after")
        owed_after_the_log = _lifecycle.owes_close(s1)
        _lifecycle._close_owed()
    finally:
        choreo.release_all()
    closes = [count for count, _ in s1.at_close]
    assert len(closes) == 2 and closes[-1] == s1.events and closes[0] < closes[1], (
        f"S1's closes {s1.at_close} at {s1.events}; premises {premises}"
    )
    assert owed_after_the_log, f"the log did not arm S1; premises {premises}"
    assert premises["owed when configure() returned"] == [False], premises
    assert premises["withheld"] is True, premises


def test_a_traced_call_after_a_withheld_no_worker_change_builds_a_worker_that_arms_the_sink(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """SPEC-108 FR-002: on the no-worker withheld order, a traced call builds the first worker.

    The no-worker order of ``test_a_no_worker_swap_does_not_arm_a_sink_a_concurrent_shutdown_closed_since_the_write``,
    copied here so that test's body is unchanged: S is withheld, closed once by the first
    ``shutdown()`` and not armed by the change, and no worker exists. A traced call then builds the
    process's first worker on S, which arms S at its build and writes it, so the next
    ``shutdown()`` closes S after that write. (The worker case cannot arise: after a ``shutdown()``
    the process's one worker stays retired, and a traced call writes nothing.)
    """
    a, s = _Watched("A"), _Watched("S")
    log_foundry.configure(service="spec108", sink=a)
    log_foundry.info("a")
    stale_gate = _ParkStaleOrphan(monkeypatch, a)
    gate = _ParkAtSwapEntry(monkeypatch, s)
    try:
        stale = _named(lambda: log_foundry.info("late"), "stale")
        assert stale_gate.parked.wait(GATE_WAIT), "the stale orphan log reached its owed check"
        changer = _start(lambda: log_foundry.configure(service="spec108", sink=s))
        assert gate.parked.wait(GATE_WAIT), "the change reached the window after its config write"
        log_foundry.info("s")
        log_foundry.shutdown(timeout=0.5)
        stale_gate.release.set()
        _finish(stale)
        gate.release.set()
        _finish(changer)
        owed_at_return = _lifecycle.owes_close(s)
        no_worker = _lifecycle._state.worker_exists() is None
        _traced()
        owed_once_built = _lifecycle.owes_close(s)
        log_foundry.shutdown(timeout=5.0)
        _lifecycle._close_owed()
    finally:
        stale_gate.release.set()
        gate.release.set()
    premises = {
        "owed when configure() returned": owed_at_return,
        "no worker before the traced call": no_worker,
        "owed once the worker was built": owed_once_built,
        "the worker wrote S": s.worker_wrote.is_set(),
    }
    closes = [count for count, _ in s.at_close]
    assert closes == [1, s.events] and s.events > 1, f"S's closes {s.at_close}; premises {premises}"
    assert premises == {
        "owed when configure() returned": False,
        "no worker before the traced call": True,
        "owed once the worker was built": True,
        "the worker wrote S": True,
    }, premises


def _withheld_reassign_after_first_take(
    monkeypatch: pytest.MonkeyPatch,
    choreo: _Choreo,
    s0: _Watched,
    s1: Sink,
    *,
    sequential: bool = False,
    stale_root: _Watched | None = None,
    stop_timeout: float = 5.0,
    on_stop_return: threading.Event | None = None,
) -> tuple[threading.Thread, dict[str, object]]:
    """The late-worker order: a worker built after a no-worker stop's first take is retargeted to S1.

    ``probe_built_after_first_take.py`` (default) or ``probe_sequential.py`` (``sequential``):
    S1 is written and owed while the config names S0; a no-worker stop A is held at its entry; the
    change C to S1 publishes and is held; A's first take, with no worker, takes S1, marks C and
    closes S1, and A is held after it; a traced call builds a late worker W on S0; C is released
    and retargets W to S1, ``fenced``. With ``stale_root`` (the sweep's rows 3a and 3c), that sink
    is configured first and a log with no span on ``stale-K`` resolves it and is held, then
    released once C has returned, so it is owed as a root beneath S1. A stays held after its first
    take; the caller releases it with ``choreo.go("first-take")``.

    Returns:
      A's thread and the premises recorded.
    """
    if stale_root is not None:
        log_foundry.configure(service="spec108", sink=stale_root)
        root_gate = _ParkStaleOrphan(monkeypatch, stale_root, thread="stale-K")
        root_log = _named(lambda: log_foundry.info("root"), "stale-K")
        assert root_gate.parked.wait(GATE_WAIT), "the log on the stale root never parked"
    log_foundry.configure(service="spec108", sink=s1)
    if sequential:
        log_foundry.info("s1")
    else:
        stale_gate = _ParkStaleOrphan(monkeypatch, s1)
        stale = _named(lambda: log_foundry.info("stale"), "stale")
        assert stale_gate.parked.wait(GATE_WAIT), "the stale log never reached its owed check"
    choreo.hold_stop_entry()
    choreo.record_ops(park="change-C")
    choreo.hold_after_first_take()
    choreo.record_retargets()

    def stop() -> None:
        log_foundry.shutdown(timeout=stop_timeout)
        if on_stop_return is not None:
            on_stop_return.set()

    if sequential:
        stop_a = _named(stop, "stop-A")
        choreo.arrive("stop-entry", "stop-A never reached its wait")
        log_foundry.configure(service="spec108", sink=s0)
    else:
        log_foundry.configure(service="spec108", sink=s0)
        stale_gate.release.set()
        _finish(stale)
        stop_a = _named(stop, "stop-A")
        choreo.arrive("stop-entry", "stop-A never reached its wait")
    owed_before = _lifecycle.owes_close(s1)
    change_c = _named(lambda: log_foundry.configure(service="spec108", sink=s1), "change-C")
    choreo.arrive("published", "change-C never published its change")
    choreo.go("stop-entry")
    choreo.arrive("first-take", "stop-A never finished its first take")
    closed_at_first_take = list(s1.at_close)
    _named(_traced, "span-1").join(GATE_WAIT)
    assert s0.worker_wrote.wait(GATE_WAIT), "no worker built after the first take wrote S0"
    choreo.go("published")
    _finish(change_c)
    owed_at_return = _lifecycle.owes_close(s1)
    if stale_root is not None:
        root_gate.release.set()
        _finish(root_log)
    premises: dict[str, object] = {
        "S1 owed before A": owed_before,
        "the first take saw a worker": choreo.first_take_saw,
        "the first take closed S1": len(closed_at_first_take) == 1,
        "verdicts": [(v, p is s0) for name, v, p in choreo.verdicts if name == "change-C"],
        "withheld": getattr(choreo.op("change-C"), "withheld", None),
        "withheld_saw": choreo.saw("change-C"),
        "S1 owed when configure() returned": owed_at_return,
    }
    if stale_root is not None:
        premises["the stale root owed"] = _lifecycle.owes_close(stale_root)
    return stop_a, premises


_LATE_WORKER_PREMISES: dict[str, object] = {
    "S1 owed before A": True,
    "the first take saw a worker": [None],
    "the first take closed S1": True,
    "verdicts": [("fenced", True)],
    "withheld": True,
    "withheld_saw": None,
    "S1 owed when configure() returned": True,
}


@pytest.mark.parametrize("sequential", [False, True], ids=["built-after-the-take", "sequential"])
def test_a_worker_built_after_a_no_worker_stops_first_take_keeps_the_changes_arm(
    monkeypatch: pytest.MonkeyPatch, sequential: bool
) -> None:
    """SPEC-108 FR-002: the late worker writes S1 after its close, and S1 is closed after it.

    ``probe_built_after_first_take.py`` and ``probe_sequential.py``: the marking take ran before
    any worker existed, so it saw no worker and the change keeps an arm, withheld since SPEC-119;
    the late worker then writes S1, which turns that arm ordinary before the write (SPEC-119
    FR-002), and the stop's final take closes S1 after that write. On the universal withhold the
    change arms nothing, and S1 is written after its last close and owed by nothing.
    """
    choreo = _Choreo(monkeypatch)
    s0, s1 = _Watched("S0"), _Watched("S1")
    try:
        stop_a, premises = _withheld_reassign_after_first_take(
            monkeypatch, choreo, s0, s1, sequential=sequential
        )
        _named(_traced, "span-2").join(GATE_WAIT)
        assert s1.worker_wrote.wait(GATE_WAIT), "the late worker never wrote S1"
        choreo.go("first-take")
        _finish(stop_a)
        _lifecycle._close_owed()
    finally:
        choreo.release_all()
    owed = _lifecycle.owes_close(s1)
    assert _last_close_after_last_write(s1), f"S1 {s1.at_close} at {s1.events}; premises {premises}"
    assert not owed, f"S1 is still owed; premises {premises}"
    assert premises == _LATE_WORKER_PREMISES, premises


@pytest.mark.parametrize("row", ["3a", "3c"])
def test_no_close_of_a_sink_beneath_a_withheld_changes_sink_overlaps_the_workers_write(
    monkeypatch: pytest.MonkeyPatch, row: str
) -> None:
    """SPEC-108 FR-002's second angle: the sweep's rows 3a and 3c find the worker's sink owed.

    ``r3/rows.py``: the late-worker order, with B, a caller's wrapper over K that does not forward
    its close (so K is closed only by the library), as the installed sink, and K owed as a root
    beneath it, armed after the change returned by a log with no span that resolved K earlier. The
    worker is held before its next batch. Row 3a: a second change to Y runs its stale loop. Row 3c:
    the stop's wait has run out, so its stop of the held worker expires and its final take runs
    while the worker's thread is alive. The worker is then released and writes B, and through it K.
    In row 3c the test waits for that thread to end before the next ``shutdown()``: while it lives,
    a take passes K over as beneath a sink the thread may be inside, by design, so K's close after
    its last write is owed to the first take after the thread has ended.
    B is owed (the marking take saw no worker), under a withheld arm since SPEC-119, which keeps
    it owed for exactly this reason, so both the stale loop's ``in_use`` and the closer's pass-over
    count it and leave K owed: no close of K overlaps that write. On the
    universal withhold B is owed by nothing, and K is closed under the worker's write.
    """
    choreo = _Choreo(monkeypatch)
    s0, k = _Watched("S0"), _Watched("K")
    b = _Wrap("B", k, forward=False)
    progress = threading.Event()
    try:
        stop_a, premises = _withheld_reassign_after_first_take(
            monkeypatch,
            choreo,
            s0,
            b,
            stale_root=k,
            stop_timeout=1.0 if row == "3c" else 5.0,
            on_stop_return=progress,
        )
        k.hold_close = True
        k.progress = progress
        armed = choreo.hold_worker_before_batch()
        armed["on"] = True
        _named(_traced, "span-2").join(GATE_WAIT)
        choreo.arrive("worker-before-batch", "the worker never reached its next batch")
        premises["B owed with the worker held"] = _lifecycle.owes_close(b)
        if row == "3a":
            change_c2 = _named(
                lambda: log_foundry.configure(service="spec108", sink=_Watched("Y")), "change-C2"
            )
            premises["K's close entered while the worker was held"] = k.close_entered.wait(
                NEGATIVE_WAIT
            )
            choreo.go("worker-before-batch")
            _finish(change_c2)
            k.hold_close = False
            choreo.go("first-take")
            _finish(stop_a)
        else:
            choreo.go("first-take")
            assert progress.wait(GATE_WAIT * 2), "neither K's close nor stop-A's return happened"
            premises["K's close entered while the worker was held"] = k.close_entered.is_set()
            choreo.go("worker-before-batch")
            _finish(stop_a)
            k.hold_close = False
            worker = _lifecycle._state.worker_exists()
            assert worker is not None
            worker._thread.join(GATE_WAIT)
            assert not worker._thread.is_alive(), "the released worker's thread never ended"
        log_foundry.shutdown(timeout=5.0)
        _lifecycle._close_owed()
    finally:
        k.hold_close = False
        choreo.release_all()
    assert not k.overlaps and _last_close_after_last_write(k), (
        f"K {k.at_close} at {k.events}, overlaps {k.overlaps}; premises {premises}"
    )
    expected = dict(_LATE_WORKER_PREMISES)
    expected["the stale root owed"] = True
    expected["B owed with the worker held"] = True
    expected["K's close entered while the worker was held"] = False
    assert premises == expected, premises


def test_the_last_marking_take_decides_what_a_withheld_change_saw(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """SPEC-108 FR-001: each marking take overwrites ``withheld_saw``, so the last one decides.

    The frame-2 diff review's ``lastmark.py``. S1 is written and owed while the config names S0; a
    no-worker stop A is held at its entry; the change C to S1 publishes and is held; A's first
    take, with no worker, takes S1, marks C and records no worker, and closes S1 at 1. C writes its
    config and is held at its swap's entry; a traced call builds the process's worker on S1, which
    arms S1 at its build and writes it. C's retarget answers ``fenced`` at once (same sink) and C
    is held before its decision. A's final pass, once it has retired and stopped that worker, takes
    S1 again, marks C again and records the retired worker, and closes S1 at 2. C decides last.

    The last mark saw the worker retired, so C arms nothing and S1 is closed once at each count.
    Under a first-mark-wins key the first take's "no worker" would stand, C would keep its arm,
    and the exit would close S1 a second time at 2, as ``0e96628a`` does with no key at all; since
    SPEC-119 that arm would be withheld and settled, which this test does not rely on.
    """
    choreo = _Choreo(monkeypatch)
    s0, s1 = _Watched("S0"), _Watched("S1")
    stale_gate = _ParkStaleOrphan(monkeypatch, s1)
    swap_gate: _ParkAtSwapEntry | None = None
    closes_at_decide: list[int] = []
    verdicts: list[tuple[str, bool]] = []
    real_retarget = Worker.retarget

    def retarget(self_: Worker, new_sink: Any, deadline: float | None = None) -> Any:
        outcome = real_retarget(self_, new_sink, deadline)
        if threading.current_thread().name == "change-C":
            verdicts.append((outcome.verdict, outcome.previous is new_sink))
            choreo.park("decide")
            closes_at_decide.append(len(s1.at_close))
        return outcome

    try:
        log_foundry.configure(service="spec108", sink=s1)
        stale = _named(lambda: log_foundry.info("stale"), "stale")
        assert stale_gate.parked.wait(GATE_WAIT), "the stale log never reached its owed check"
        log_foundry.configure(service="spec108", sink=s0)
        stale_gate.release.set()
        _finish(stale)
        choreo.hold_stop_entry()
        choreo.record_ops(park="change-C")
        choreo.hold_after_first_take()
        monkeypatch.setattr(Worker, "retarget", retarget)
        swap_gate = _ParkAtSwapEntry(monkeypatch, s1)
        stop_a = _named(lambda: log_foundry.shutdown(timeout=5.0), "stop-A")
        choreo.arrive("stop-entry", "stop-A never reached its wait")
        change_c = _named(lambda: log_foundry.configure(service="spec108", sink=s1), "change-C")
        choreo.arrive("published", "change-C never published its change")
        choreo.go("stop-entry")
        choreo.arrive("first-take", "stop-A never finished its first take")
        closed_by_first_take = list(s1.at_close)
        choreo.go("published")
        assert swap_gate.parked.wait(GATE_WAIT), "change-C never reached its swap"
        _named(_traced, "span-1").join(GATE_WAIT)
        assert s1.worker_wrote.wait(GATE_WAIT), "no worker built during stop-A wrote S1"
        owed_once_built = _lifecycle.owes_close(s1)
        swap_gate.release.set()
        choreo.arrive("decide", "change-C's retarget never returned")
        choreo.go("first-take")
        _finish(stop_a)
        choreo.go("decide")
        _finish(change_c)
        owed_at_return = _lifecycle.owes_close(s1)
        log_foundry.shutdown(timeout=5.0)
        _lifecycle._close_owed()
    finally:
        stale_gate.release.set()
        if swap_gate is not None:
            swap_gate.release.set()
        choreo.release_all()
    worker = _lifecycle._state.worker_exists()
    premises = {
        "the first take saw a worker": choreo.first_take_saw,
        "the first take closed S1": [count for count, _ in closed_by_first_take],
        "S1 owed once the worker was built": owed_once_built,
        "verdicts": verdicts,
        "S1's closes when the change went on to decide": closes_at_decide,
        "withheld": getattr(choreo.op("change-C"), "withheld", None),
        "the last mark saw the worker retired": choreo.saw("change-C") is worker,
        "S1 owed when configure() returned": owed_at_return,
    }
    closes = [count for count, _ in s1.at_close]
    assert closes == [1, s1.events] and s1.events > 1, (
        f"S1's closes {s1.at_close} at {s1.events}; premises {premises}"
    )
    assert premises == {
        "the first take saw a worker": [None],
        "the first take closed S1": [1],
        "S1 owed once the worker was built": True,
        "verdicts": [("fenced", True)],
        "S1's closes when the change went on to decide": [2],
        "withheld": True,
        "the last mark saw the worker retired": True,
        "S1 owed when configure() returned": False,
    }, premises


CHILD = pathlib.Path(__file__).with_name("_spec108_fork_child.py")
"""SPEC-108 FR-002's forked-child order, run in a fresh interpreter so its child exits normally."""


def test_a_stop_continuing_in_a_forked_child_keeps_the_changes_arm(tmp_path: pathlib.Path) -> None:
    """SPEC-108 FR-002: a take that saw the worker unretired, in a forked child, keeps an arm.

    The execution review's ``p_fork.py``, through ``tests/_spec108_fork_child.py``: a no-worker
    ``shutdown()`` A forks after a late worker W was built; in the child, where ``_stops_running``
    is empty, A's first take does not decline, takes S1 while W is unretired and marks the change to
    S1, which then reassigns W, and W writes S1. The take saw W unretired, so ``withheld_saw`` is
    ``None`` and the change keeps an arm, withheld since SPEC-119, which W's write turns ordinary:
    the child's exit drain closes S1 after W's write, once. A key on the worker's mere existence
    drops the arm there, and S1 is written after its last close.
    The child runs with ``PYTHONPATH`` set to the tree this process imported, so a watch against
    another tree runs that tree in the child too.
    """
    result = tmp_path / "fork-result.json"
    tree = str(pathlib.Path(log_foundry.__file__).resolve().parents[1])
    env = {**os.environ, "PYTHONPATH": tree}
    completed = subprocess.run(  # noqa: S603
        [sys.executable, str(CHILD), str(result)],
        capture_output=True,
        text=True,
        timeout=120,
        check=False,
        env=env,
    )
    assert result.exists(), f"the child wrote no result: {completed.stdout} {completed.stderr}"
    report = json.loads(result.read_text(encoding="utf-8"))
    closes, writes = report["S1 closes"], report["S1 writes"]
    assert closes[-1:] == [writes] and not report["S1 owed"], report
    assert report["file"].startswith(tree), report
    assert report["premises"] == {
        "verdicts": ["fenced"],
        "withheld": True,
        "the take saw the worker unretired": [True],
        "withheld_saw is None": True,
        "the worker wrote S1": True,
    }, report


# -- SPEC-111 FR-002: which not-decided line a swap given up on gets ------------------------------


def test_a_withheld_change_whose_sink_the_stop_took_for_closing_gets_the_taken_first_line(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    """SPEC-111 FR-002, the §12 order: the line says B was taken for closing.

    The order of ``test_a_retarget_answering_fenced_after_an_expired_wait_closes_the_sink_once``:
    the change to B is parked after its retarget answered ``fenced``, an orphan log arms B, and a
    ``shutdown()`` whose wait for the change runs out stops the worker, takes B, marks the change
    withheld with the retired worker seen, and closes B. The change then arms nothing, so up to
    1.3.1 the line saying B "may be left open until the process exits" described what did not
    happen. The text is asserted before the premises, so a tree that still writes today's line
    fails on the text.
    """
    a, b = Sink("A"), Sink("B")
    published = _record_published(monkeypatch, b)
    announced = _record_announce(monkeypatch, published)
    verdicts = _force_fenced(monkeypatch, a, b)
    err = capsys.readouterr().err
    assert TAKEN_FIRST_LINE in err, err
    assert TODAYS_LINE not in err, err
    assert b.close_seen.wait(GATE_WAIT), f"the stop never closed B: {b}"
    _lifecycle._close_owed()
    assert [count for count, _ in b.at_close] == [b.events], f"B's closes: {b}"
    assert verdicts == ["fenced"], verdicts
    assert [row for row in announced if row["the change"]] == [
        {"the change": True, "withheld": True, "saw the worker": True, "installing owed": False}
    ], announced


def test_a_withheld_change_whose_sink_was_put_back_keeps_todays_line(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    """SPEC-111 FR-002, the put-back twin: a withheld change whose sink is still owed keeps it.

    The spec review's order. W, a caller's wrapper over K that does not forward its close, is the
    worker's sink, and the drain is held inside ``W.emit``. ``configure(sink=K)`` is parked after
    its config write, an orphan log arms K, and a ``shutdown(timeout=0.5)`` with a 0.3 s closer
    grace gives up on the change and on the drain. Its take takes K, marks the change withheld with
    the retired worker seen, and then passes K over, since K lies beneath W, which the drain is
    still inside and the take left in the record; the ``finally`` puts K back. K is owed and never
    closed, so "may be left open" is true. A condition without the owed term says K was taken for
    closing.
    """
    k = _Watched("K")
    w = _Wrap("W", k, forward=False)
    _worker_on(w)
    published = _record_published(monkeypatch, k)
    announced = _record_announce(monkeypatch, published)
    w.gate = threading.Event()
    gate = _ParkAtSwapEntry(monkeypatch, k)
    change: threading.Thread | None = None
    try:
        _traced()
        assert w.worker_inside.wait(GATE_WAIT), "the drain never entered W"
        change = _start(lambda: log_foundry.configure(sink=k))
        assert gate.parked.wait(GATE_WAIT), "the change never reached its window"
        log_foundry.info("to k")
        armed = _lifecycle.owes_close(k)
        monkeypatch.setattr(_lifecycle, "DEFAULT_CLOSER_GRACE", 0.3)
        capsys.readouterr()
        log_foundry.shutdown(timeout=0.5)
        closed_by_the_call = k.closes
        err = capsys.readouterr().err
    finally:
        w.gate.set()
        gate.release.set()
        if change is not None:
            _finish(change)
    log_foundry.shutdown(timeout=5.0)
    _lifecycle._close_owed()
    assert TODAYS_LINE in err, err
    assert TAKEN_FIRST_LINE not in err, err
    assert armed, "the premise: the orphan log armed K"
    assert closed_by_the_call == 0, f"the premise: the call closed K: {k}"
    assert [row for row in announced if row["the change"]][:1] == [
        {"the change": True, "withheld": True, "saw the worker": True, "installing owed": True}
    ], announced


def test_a_second_stop_that_took_nothing_still_writes_the_taken_line(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    """SPEC-111 FR-002: the marks outlive the take that made them, so the line names no actor.

    The frame-2 diff review's sequential order. A live worker on A, the change to B parked after
    its retarget, and an orphan log arms B. A first ``shutdown()`` gives up on the change, stops
    the worker, and takes A and B, marking the change withheld with the retired worker seen. A
    second ``shutdown()`` gives up on the same still-parked change and takes nothing, yet reads the
    same marks and B not owed, so it writes the taken-for-closing line too. Worded "it took", that
    line named an actor it was not; the passive "was taken for closing" clause states only what the
    condition reads.
    """
    monkeypatch.setattr(_lifecycle, "DEFAULT_CLOSER_GRACE", 0.3)
    a, b = Sink("A"), Sink("B")
    _worker_on(a)
    published = _record_published(monkeypatch, b)
    announced = _record_announce(monkeypatch, published)
    takes: list[tuple[int, str]] = []
    stop_number = [0]
    real_take = _lifecycle._CloseRegistry.take

    def recording_take(self_: Any, sink: Any, rule: Any) -> Any:
        takes.append((stop_number[0], getattr(sink, "name", repr(sink))))
        return real_take(self_, sink, rule)

    monkeypatch.setattr(_lifecycle._CloseRegistry, "take", recording_take)
    gate = _ParkAfterRetarget(monkeypatch, b)
    swap = _start(lambda: log_foundry.configure(sink=b))
    errs: list[str] = []
    try:
        assert gate.parked.wait(GATE_WAIT), "the swap reached its window"
        log_foundry.info("to b")
        for number in (1, 2):
            stop_number[0] = number
            capsys.readouterr()
            log_foundry.shutdown(timeout=2.0)
            errs.append(capsys.readouterr().err)
        still_parked = swap.is_alive()
    finally:
        gate.release.set()
        _finish(swap)
    _lifecycle._close_owed()
    assert TAKEN_FIRST_LINE in errs[1] and TODAYS_LINE not in errs[1], errs[1]
    assert TAKEN_FIRST_LINE in errs[0] and TODAYS_LINE not in errs[0], errs[0]
    assert takes == [(1, "A"), (1, "B")], f"the premise: the second stop took nothing: {takes}"
    assert still_parked, "the premise: both stops returned while the change was still parked"
    assert [row for row in announced if row["the change"]] == [
        {"the change": True, "withheld": True, "saw the worker": True, "installing owed": False}
    ] * 2, announced
    assert _once(a) and _once(b), f"A {a}, B {b}"


_SAW = object()
"""A stand-in for the retired worker a marking take recorded; only ``is not None`` is read."""


def _swap(*, withheld: bool, saw: object, installing: Sink | None, owed: bool) -> Any:
    """Builds a ``SWAP`` operation as a stop's take left it, arming ``installing`` when ``owed``."""
    swap = _lifecycle._Operation(_lifecycle._Op.SWAP, None)
    swap.installing = installing
    swap.withheld = withheld
    swap.withheld_saw = saw
    if owed and installing is not None:
        with _lifecycle._state._lock:
            _lifecycle._state._closes.arm(installing)
    return swap


@pytest.mark.parametrize(
    ("withheld", "saw", "installing", "owed", "expected"),
    [
        (True, _SAW, True, False, "taken"),
        (True, _SAW, True, True, "today"),
        (True, None, True, False, "today"),
        (True, _SAW, False, False, "today"),
        (False, None, True, False, "today"),
    ],
    ids=[
        "withheld-saw-not-owed",
        "withheld-saw-owed",
        "withheld-saw-none",
        "withheld-saw-installing-none",
        "not-withheld",
    ],
)
def test_the_announce_chooses_one_line_per_swap(
    capsys: pytest.CaptureFixture[str],
    withheld: bool,
    saw: object,
    installing: bool,
    owed: bool,
    expected: str,
) -> None:
    """SPEC-111 FR-002's unit cases: only a withheld, seen, not-owed swap gets the new line.

    ``withheld-saw-none`` is the case a condition without ``withheld_saw is not None`` writes the
    new line for; ``withheld-saw-installing-none`` is a change that has already ended.
    """
    sink = Sink("S") if installing else None
    stop = _lifecycle._Operation(_lifecycle._Op.STOP, None)
    stop.unsettled = [_swap(withheld=withheld, saw=saw, installing=sink, owed=owed)]
    capsys.readouterr()
    try:
        _lifecycle._announce_unsettled(stop)
        lines = capsys.readouterr().err.splitlines()
    finally:
        _lifecycle._close_owed()
    text = TAKEN_FIRST_LINE if expected == "taken" else TODAYS_LINE
    assert lines == [f"log-foundry: {text}"], lines


def test_the_announce_writes_todays_line_then_the_taken_line_once_each(
    capsys: pytest.CaptureFixture[str],
) -> None:
    """SPEC-111 FR-002: a swap of each kind writes both lines, today's first, each once.

    The swap that gets the new line comes first in the list, so the order asserted is the
    function's, not the list's.
    """
    stop = _lifecycle._Operation(_lifecycle._Op.STOP, None)
    stop.unsettled = [
        _swap(withheld=True, saw=_SAW, installing=Sink("S1"), owed=False),
        _swap(withheld=False, saw=None, installing=Sink("S2"), owed=False),
    ]
    capsys.readouterr()
    _lifecycle._announce_unsettled(stop)
    assert capsys.readouterr().err.splitlines() == [
        f"log-foundry: {TODAYS_LINE}",
        f"log-foundry: {TAKEN_FIRST_LINE}",
    ]


@pytest.mark.parametrize("kind", ["taken", "today"])
def test_two_swaps_of_one_kind_write_that_line_once(
    capsys: pytest.CaptureFixture[str], kind: str
) -> None:
    """SPEC-111 FR-002: one call writes each line at most once, however many swaps choose it.

    A condition that wrote a line per swap passes every case with one swap of each kind; two of
    the same kind tell it apart.
    """
    taken = kind == "taken"
    stop = _lifecycle._Operation(_lifecycle._Op.STOP, None)
    stop.unsettled = [
        _swap(withheld=taken, saw=_SAW if taken else None, installing=Sink("S1"), owed=False),
        _swap(withheld=taken, saw=_SAW if taken else None, installing=Sink("S2"), owed=False),
    ]
    capsys.readouterr()
    _lifecycle._announce_unsettled(stop)
    text = TAKEN_FIRST_LINE if taken else TODAYS_LINE
    assert capsys.readouterr().err.splitlines() == [f"log-foundry: {text}"]


def test_the_announce_writes_no_line_under_the_state_lock(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    """SPEC-111 FR-002: both ``_diag.pending`` calls come after the ``_state._lock`` section.

    A stderr write can block on a wedged stream, and a lock held through it would hold every
    lifecycle call behind it. The recorder reads the owner the ``RLock`` itself records, through
    ``_is_owned``, as ``decorator._sweep_held_here`` does for its lock.
    """
    from log_foundry import _diag

    held: list[bool] = []
    real = _diag.pending

    def recording(detail: str) -> None:
        held.append(bool(_lifecycle._state._lock._is_owned()))  # type: ignore[attr-defined]
        real(detail)

    monkeypatch.setattr(_diag, "pending", recording)
    stop = _lifecycle._Operation(_lifecycle._Op.STOP, None)
    stop.unsettled = [
        _swap(withheld=True, saw=_SAW, installing=Sink("S1"), owed=False),
        _swap(withheld=False, saw=None, installing=Sink("S2"), owed=False),
    ]
    capsys.readouterr()
    _lifecycle._announce_unsettled(stop)
    assert len(capsys.readouterr().err.splitlines()) == 2, "the premise: both lines were written"
    assert held == [False, False], held


def test_the_announce_writes_nothing_for_no_unsettled_swap(
    capsys: pytest.CaptureFixture[str],
) -> None:
    """SPEC-111 FR-002: an empty list writes no line."""
    capsys.readouterr()
    _lifecycle._announce_unsettled(_lifecycle._Operation(_lifecycle._Op.STOP, None))
    assert capsys.readouterr().err == ""


def test_the_taken_first_line_is_written_whole() -> None:
    """SPEC-111 FR-002: the new line fits ``_diag._MAX_DETAIL``, so ``pending`` never cuts it.

    Compared against the constant, not a literal, so a rewording past the cap fails here first,
    and through ``_diag._bounded``, the escape-then-cut every ``pending`` line goes through, so
    what is checked is what is written. Both lines must open with :data:`NOT_DECIDED`, or the
    end-to-end tests asserting that prefix absent would stop covering one of them. The module's
    two texts are held to this file's hand-written copies, which the other tests match in full.
    """
    from log_foundry import _diag

    assert len(_lifecycle._TAKEN_FIRST) <= _diag._MAX_DETAIL, len(_lifecycle._TAKEN_FIRST)
    assert _diag._bounded(_lifecycle._TAKEN_FIRST) == _lifecycle._TAKEN_FIRST
    assert _lifecycle._TAKEN_FIRST.startswith(NOT_DECIDED), _lifecycle._TAKEN_FIRST
    assert _lifecycle._NOT_DECIDED.startswith(NOT_DECIDED), _lifecycle._NOT_DECIDED
    assert _lifecycle._TAKEN_FIRST == TAKEN_FIRST_LINE
    assert _lifecycle._NOT_DECIDED == TODAYS_LINE
