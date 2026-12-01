"""SPEC-117: what ``shutdown()`` reports about its own moment, made true.

FR-001: the claim that wins a worker's stop queues the ``_SHUTDOWN`` sentinel, so the final drain's
bound always includes it and ``health().queued`` reads 0 after ``shutdown()``. FR-002: the
after-shutdown line is written only for a late put past the final drain's bound, which nothing will
take. FR-003: a sink a ``sink_factory`` builds again after a ``shutdown()`` has its stop signal
cleared when no stop has begun since the factory was configured.

Every interleaving is forced with events and bounded waits; none is raced for.
"""

from __future__ import annotations

import io
import re
import sys
import threading
import time
from typing import Any

import pytest

import log_foundry
from conftest import install_worker
from log_foundry import _diag, _lifecycle
from log_foundry import worker as worker_mod
from log_foundry.sinks import _engine
from log_foundry.sinks.multi import MultiSink
from log_foundry.worker import Worker
from test_fork_lifecycle import run_in_child
from test_open_span_sweep import Parked
from test_shutdown_expiry_bookkeeping import _FinalDrainGateSink

GATE = 5.0
_LATE = "logged after shutdown()"
_LOST = re.compile(r"lost (\d+) submission\(s\); logged after shutdown\(\)")


def _span(message: str) -> list[dict[str, object]]:
    """One submission of one event, as ``Worker.submit`` receives it."""
    return [{"message": message}]


def _messages(batches: list[dict[str, object]]) -> list[str]:
    """The messages of the events a sink was handed, in order."""
    return [str(event.get("message")) for event in batches]


class _Die(BaseException):
    """What a sink raises to end the drain thread, as a ``SystemExit`` would."""


class _StagedSink:
    """A sink whose first emit parks or fails, and whose exit emit can park too.

    ``first="park"`` parks the first emit on ``steady_go``; ``first="raise"`` raises
    ``RuntimeError`` from it, so the worker backs off; ``first="die"`` parks it, then raises
    ``_Die``. ``exit_at`` is the call number of the final drain's exit emit, which parks on
    ``exit_go``, or ``None`` for an exit that does not park.
    """

    def __init__(self, *, first: str = "park", exit_at: int | None = None) -> None:
        self.first = first
        self.exit_at = exit_at
        self.calls = 0
        self.in_steady = threading.Event()
        self.steady_go = threading.Event()
        self.in_exit = threading.Event()
        self.exit_go = threading.Event()
        self.events: list[dict[str, object]] = []

    def emit(self, batch: list[dict[str, object]]) -> None:
        """Parks, fails or delivers, by call number."""
        self.calls += 1
        if self.calls == 1:
            self.in_steady.set()
            if self.first == "raise":
                raise RuntimeError("the first attempt fails")
            assert self.steady_go.wait(GATE * 3)
            if self.first == "die":
                raise _Die
        elif self.calls == self.exit_at:
            self.in_exit.set()
            assert self.exit_go.wait(GATE * 3)
        self.events.extend(batch)

    def close(self) -> None:
        """Nothing to close."""


class _Recorder:
    """A sink that records every event and never fails."""

    def __init__(self) -> None:
        self.events: list[dict[str, object]] = []

    def emit(self, batch: list[dict[str, object]]) -> None:
        """Records the batch."""
        self.events.extend(batch)

    def close(self) -> None:
        """Nothing to close."""


class _Signalled:
    """A sink that declares a stop signal, so the library hands it one, and records its reads."""

    def __init__(self) -> None:
        self.log_foundry_stop_signal: threading.Event | None = None
        self.set_at_emit: list[bool] = []

    def emit(self, batch: list[dict[str, object]]) -> None:
        """Records whether its event was set when the batch arrived."""
        event = self.log_foundry_stop_signal
        self.set_at_emit.append(event is not None and event.is_set())

    def close(self) -> None:
        """Nothing to close."""


def _stopper(timeout: float = GATE * 2) -> threading.Thread:
    """Starts ``shutdown(timeout)`` on a daemon thread named ``stopper``."""
    thread = threading.Thread(
        target=lambda: log_foundry.shutdown(timeout=timeout), name="stopper", daemon=True
    )
    thread.start()
    return thread


def _traced(message: str = "late") -> None:
    """Runs one traced call that logs one event, so its close submits three events."""

    @log_foundry.trace(name="late")
    def late() -> None:
        log_foundry.info(message)

    late()


def _lines(err: str) -> list[int]:
    """The running totals of every after-shutdown line in ``err``, in order."""
    return [int(n) for n in _LOST.findall(err)]


class _Window:
    """A worker parked across a ``shutdown()``, opened first inside the bound, then past it.

    The process worker is hand-built, with no ``sweep=``, and its first emit parks: span 0 is in
    it and span 1 queued behind it. ``shutdown()`` runs on a thread, and its
    ``_await_swap_decisions`` is wrapped so that once its entry section has claimed, queued the
    sentinel and set the stop event, it waits for :meth:`past`. Until then the drain is parked in
    its steady emit with ``past_bound`` clear: a late put is inside the bound. :meth:`past`
    releases the steady emit and waits until the drain is parked in the final drain's exit emit,
    which carries span 1, after the bound is fixed: a late put is past it. :meth:`finish` releases
    the exit emit and joins the stop.
    """

    def __init__(self, monkeypatch: pytest.MonkeyPatch, *, first: str = "park") -> None:
        self.sink = _StagedSink(first=first, exit_at=2)
        self.worker = Worker(self.sink, batch_size=1, flush_interval=60.0)  # type: ignore[arg-type]
        install_worker(self.worker)
        self.worker.submit(_span("0"))
        assert self.sink.in_steady.wait(GATE), "the premise: the drain is in its steady emit"
        self.worker.submit(_span("1"))
        self.entered, self.proceed = threading.Event(), threading.Event()
        real = _lifecycle._await_swap_decisions

        def await_swaps(*args: Any, **kwargs: Any) -> None:
            real(*args, **kwargs)
            self.entered.set()
            self.proceed.wait(GATE * 2)
            self.sink.steady_go.set()
            self.sink.in_exit.wait(GATE)

        monkeypatch.setattr(_lifecycle, "_await_swap_decisions", await_swaps)
        self.stopper = _stopper(GATE * 4)
        assert self.entered.wait(GATE), "the stop never reached its swap wait"
        assert _lifecycle._state.retirements > self.worker._epoch, "the premise: retired"
        assert not getattr(self.worker._queue, "past_bound", False), "the premise: inside the bound"

    def past(self) -> None:
        """Moves the drain into the final drain's exit emit, past the bound."""
        self.proceed.set()
        assert self.sink.in_exit.wait(GATE), "the drain never reached its exit emit"
        assert getattr(self.worker._queue, "past_bound", True), "the premise: past the bound"

    def finish(self) -> None:
        """Releases every gate and joins the stop."""
        self.proceed.set()
        self.sink.steady_go.set()
        self.sink.exit_go.set()
        self.stopper.join(GATE * 4)
        assert not self.stopper.is_alive(), "shutdown() did not return"


# ----------------------------------------------------------------------------- FR-001


def _counting_sentinels(worker: Worker) -> tuple[list[object], threading.Event]:
    """Wraps the worker queue's ``put_nowait`` to count sentinels; returns them and an event."""
    puts: list[object] = []
    queued = threading.Event()
    real = worker._queue.put_nowait

    def put_nowait(item: object) -> None:
        if item is worker_mod._SHUTDOWN:
            puts.append(item)
            queued.set()
        real(item)

    worker._queue.put_nowait = put_nowait  # type: ignore[method-assign]
    return puts, queued


def _race_the_final_drain(monkeypatch: pytest.MonkeyPatch, sink: _StagedSink) -> Worker:
    """Runs ``shutdown()`` with the drain reaching its final drain before the stop's wait returns.

    ``_await_swap_decisions`` is wrapped to release the steady emit (a no-op for a sink that
    failed and is backing off) and to wait until the drain is inside the final drain's exit emit,
    so the bound is fixed before the stop's wait returns. A watcher releases that emit once a
    sentinel has been put, wherever it is put from.
    """
    worker = Worker(sink, batch_size=1, flush_interval=60.0)  # type: ignore[arg-type]
    install_worker(worker)
    _, queued = _counting_sentinels(worker)
    worker.submit(_span("0"))
    assert sink.in_steady.wait(GATE), "the premise: the drain is in its first emit"
    worker.submit(_span("1"))
    real = _lifecycle._await_swap_decisions

    def await_swaps(*args: Any, **kwargs: Any) -> None:
        real(*args, **kwargs)
        sink.steady_go.set()
        assert sink.in_exit.wait(GATE), "the drain never reached the final drain's exit emit"

    monkeypatch.setattr(_lifecycle, "_await_swap_decisions", await_swaps)

    def watch() -> None:
        queued.wait(GATE * 2)
        sink.exit_go.set()

    watcher = threading.Thread(target=watch, daemon=True)
    watcher.start()
    log_foundry.shutdown(timeout=GATE * 2)
    watcher.join(GATE * 3)
    return worker


def test_the_sentinel_is_in_the_final_drains_bound_after_an_emit(monkeypatch) -> None:
    """FR-001: a drain woken at the end of an emit fixes a bound that holds the sentinel.

    The stop's entry section claims and sets the worker's event; the drain, released from its
    steady emit, sees the event, leaves for the final drain and fixes its bound, all before the
    stop's swap wait returns. Queued by ``stop()`` after that wait, as at ``a92095fc``, the
    sentinel lands past the bound and ``health().queued`` reads 1 for good.
    """
    sink = _StagedSink(first="park", exit_at=2)
    worker = _race_the_final_drain(monkeypatch, sink)
    assert not worker._thread.is_alive()
    queued = log_foundry.health().queued
    assert queued == 0, f"the sentinel was stranded behind the final drain: queued={queued}"
    assert not any(item is worker_mod._SHUTDOWN for item in worker._queue.queue)
    assert _messages(sink.events) == ["0", "1"]


def test_the_sentinel_is_in_the_final_drains_bound_after_a_backoff(monkeypatch) -> None:
    """FR-001: a drain woken from its retry backoff fixes a bound that holds the sentinel.

    The first attempt fails and the worker waits on its stop event for a 30 s backoff, which the
    stop's set cuts short; the retry succeeds and the drain leaves for the final drain before the
    stop's swap wait returns.
    """
    in_backoff = threading.Event()

    def backoff(_attempt: int) -> float:
        in_backoff.set()
        return 30.0

    monkeypatch.setattr(_engine, "cycle_backoff", backoff)
    sink = _StagedSink(first="raise", exit_at=3)
    worker = _race_the_final_drain(monkeypatch, sink)
    assert in_backoff.is_set(), "the premise: the drain backed off on its stop event"
    assert not worker._thread.is_alive()
    queued = log_foundry.health().queued
    assert queued == 0, f"the sentinel was stranded behind the final drain: queued={queued}"
    assert not any(item is worker_mod._SHUTDOWN for item in worker._queue.queue)
    assert _messages(sink.events) == ["0", "1"]


@pytest.mark.parametrize("route", ["direct", "shutdown", "takeover", "late-worker", "losing"])
def test_each_route_queues_exactly_one_sentinel(route: str, monkeypatch) -> None:
    """FR-001: every winning claim queues one sentinel; a takeover and a losing claim queue none."""
    if route == "direct":
        worker = Worker(_Recorder(), batch_size=1, flush_interval=0.01)  # type: ignore[arg-type]
        puts, _ = _counting_sentinels(worker)
        worker.stop(GATE)
        assert len(puts) == 1, puts
        return
    if route == "losing":
        worker = Worker(_Recorder(), batch_size=1, flush_interval=60.0)  # type: ignore[arg-type]
        assert worker.claim_stop(None)
        puts, _ = _counting_sentinels(worker)
        assert worker.claim_stop(None) is False
        assert puts == [], "a losing claim queued a sentinel"
        worker._stop.set()
        worker._thread.join(GATE)
        return
    if route == "shutdown":
        worker = Worker(_Recorder(), batch_size=1, flush_interval=60.0)  # type: ignore[arg-type]
        install_worker(worker)
        puts, _ = _counting_sentinels(worker)
        log_foundry.shutdown(timeout=GATE)
        assert len(puts) == 1, puts
        assert log_foundry.health().queued == 0
        return
    if route == "takeover":
        sink = _FinalDrainGateSink()
        worker = Worker(sink, batch_size=1, flush_interval=60.0)  # type: ignore[arg-type]
        install_worker(worker)
        puts, _ = _counting_sentinels(worker)
        taken = threading.Event()
        real_claim = Worker.claim_stop

        def noting_claim(self: Worker, deadline: float | None) -> bool:
            won = real_claim(self, deadline)
            if won and threading.current_thread().name == "main-stop":
                taken.set()
            return won

        monkeypatch.setattr(Worker, "claim_stop", noting_claim)
        try:
            worker.submit(_span("0"))
            assert sink.in_first.wait(GATE)
            worker.submit(_span("1"))
            sink.go.set()
            assert sink.in_final.wait(GATE), "the premise: the drain is in the final drain's emit"
            assert worker._join_owed, "the premise: the drain thread won and owes the join"
            main = threading.Thread(
                target=lambda: _lifecycle._shutdown_worker(3.0), name="main-stop", daemon=True
            )
            main.start()
            assert taken.wait(GATE), "the main call took the owed join over"
            sink.gate.set()
            main.join(GATE)
        finally:
            sink.go.set()
            sink.gate.set()
        worker._thread.join(GATE)
        assert len(puts) == 1, f"the takeover queued a second sentinel: {len(puts)}"
        assert log_foundry.health().queued == 0
        return
    log_foundry.configure(service="late", sink=_Recorder())
    entered, go = threading.Event(), threading.Event()
    real = _lifecycle._await_swap_decisions

    def await_swaps(*args: Any, **kwargs: Any) -> None:
        real(*args, **kwargs)
        entered.set()
        go.wait(GATE)

    monkeypatch.setattr(_lifecycle, "_await_swap_decisions", await_swaps)
    assert _lifecycle._state.worker_exists() is None, "the premise: no worker before the stop"
    stopper = _stopper(GATE)
    try:
        assert entered.wait(GATE), "the stop never parked"
        _traced()
        late = _lifecycle._state._late_worker
        assert late is not None, "the premise: the traced call built a late worker"
        puts, _ = _counting_sentinels(late)
    finally:
        go.set()
        stopper.join(GATE * 2)
    assert len(puts) == 1, puts
    assert late.health().queued == 0


def test_a_direct_stop_that_wins_holds_off_a_losing_shutdown_until_its_put(monkeypatch) -> None:
    """FR-001: no losing claim returns, and sets a stop event, before the winner's put lands.

    A direct ``Worker.stop()`` wins the claim and is parked inside its sentinel put; a
    ``shutdown()`` then claims and loses. The put is inside ``claim_stop``'s ``_lock`` section, so
    the loser waits for it and cannot set the worker's event first. With the put after that
    section, the loser returned at once and set the event, the drain left on it and fixed its
    final bound without the sentinel, and ``health().queued`` read 1 (SPEC-117's diff review,
    frame 2).
    """
    sink = _StagedSink(first="park")
    worker = Worker(sink, batch_size=1, flush_interval=60.0)  # type: ignore[arg-type]
    install_worker(worker)
    worker.submit(_span("0"))
    assert sink.in_steady.wait(GATE)
    parked, go = threading.Event(), threading.Event()
    real_put = worker._queue.put_nowait

    def put_nowait(item: object) -> None:
        if item is worker_mod._SHUTDOWN and threading.current_thread().name == "direct":
            parked.set()
            go.wait(GATE * 2)
        real_put(item)

    worker._queue.put_nowait = put_nowait  # type: ignore[method-assign]
    claiming = threading.Event()
    real_claim = Worker.claim_stop

    def noting_claim(self: Worker, deadline: float | None) -> bool:
        if threading.current_thread().name == "stopper":
            claiming.set()
        return real_claim(self, deadline)

    monkeypatch.setattr(Worker, "claim_stop", noting_claim)
    direct = threading.Thread(target=lambda: worker.stop(GATE * 3), name="direct", daemon=True)
    direct.start()
    try:
        assert parked.wait(GATE), "the direct stop never reached its put"
        stopper = _stopper(GATE * 3)
        assert claiming.wait(GATE), "the shutdown() never reached its claim"
        set_before_the_put = worker._stop.wait(0.5)
        sink.steady_go.set()
        worker._drain_finished.wait(0.5)
    finally:
        go.set()
        sink.steady_go.set()
    direct.join(GATE * 3)
    stopper.join(GATE * 3)
    assert not worker._thread.is_alive()
    queued = log_foundry.health().queued
    assert queued == 0, f"the sentinel was stranded behind the final drain: queued={queued}"
    assert set_before_the_put is False, "the losing shutdown() set the event before the put"


def test_a_full_queue_at_the_claim_does_not_stop_the_shutdown() -> None:
    """FR-001: the claim's put meets a full queue, swallows ``queue.Full``, and the drain leaves.

    With the drain parked and one span queued, ``max_queue=1`` leaves no room for the sentinel, so
    the drain leaves on the stop event once a timer releases its emit.
    """
    sink = _StagedSink(first="park")
    worker = Worker(sink, batch_size=1, flush_interval=60.0, max_queue=1)  # type: ignore[arg-type]
    install_worker(worker)
    refused: list[bool] = []
    real = worker._queue.put_nowait

    def put_nowait(item: object) -> None:
        try:
            real(item)
        except Exception:
            refused.append(item is worker_mod._SHUTDOWN)
            raise

    worker._queue.put_nowait = put_nowait  # type: ignore[method-assign]
    worker.submit(_span("0"))
    assert sink.in_steady.wait(GATE)
    worker.submit(_span("1"))
    assert worker._queue.full(), "the premise: the queue is full"
    timer = threading.Timer(0.3, sink.steady_go.set)
    timer.start()
    started = time.monotonic()
    try:
        log_foundry.shutdown(timeout=2.0)
    finally:
        timer.cancel()
        sink.steady_go.set()
    assert time.monotonic() - started < 2.0
    assert refused == [True], "the premise: the sentinel's put met a full queue"
    assert log_foundry.health().stopped_reason is None
    assert _messages(sink.events) == ["0", "1"]


class _Watched:
    """Stands in for a lifecycle lock; records an acquisition by a holder of the queue's mutex."""

    def __init__(self, lock: Any, name: str, hits: list[str]) -> None:
        self._lock = lock
        self._name = name
        self._hits = hits

    def _note(self) -> None:
        worker = _lifecycle._state.worker_exists()
        if worker is not None and worker._queue.mutex._is_owned():  # type: ignore[attr-defined]
            self._hits.append(f"{self._name} on {threading.current_thread().name}")

    def acquire(self, *args: Any, **kwargs: Any) -> bool:
        """Records, then acquires."""
        self._note()
        return bool(self._lock.acquire(*args, **kwargs))

    def release(self) -> None:
        """Releases."""
        self._lock.release()

    def __enter__(self) -> bool:
        self._note()
        return bool(self._lock.__enter__())

    def __exit__(self, *exc: object) -> None:
        self._lock.__exit__(*exc)

    def __getattr__(self, name: str) -> Any:
        return getattr(self._lock, name)


def test_no_thread_holding_the_queue_mutex_takes_the_lifecycle_locks(monkeypatch) -> None:
    """FR-001's census: the queue's mutex is a leaf under ``_state._lock`` and ``Worker._lock``.

    ``_state._lock`` and the worker's ``_lock`` are watched: an acquisition by a thread that holds
    the worker queue's mutex is recorded. Reading the mutex's ownership at each acquisition records
    the same nesting a wrapped mutex would, without rebuilding the queue's three conditions. It
    drives a span's submit, a ``flush()`` whose registry sweep takes another context's span, a sink
    swap with a span queued, and ``shutdown()``.
    """
    log_foundry.configure(service="census", sink=_Recorder())
    _traced("warm")
    worker = _lifecycle._state.worker_exists()
    assert worker is not None
    hits: list[str] = []
    monkeypatch.setattr(
        _lifecycle._state, "_lock", _Watched(_lifecycle._state._lock, "_state._lock", hits)
    )
    monkeypatch.setattr(worker, "_lock", _Watched(worker._lock, "Worker._lock", hits))
    _traced("submit")
    parked = Parked("a", "b")
    log_foundry.flush(GATE)
    _traced("before-swap")
    log_foundry.configure(sink=_Recorder())
    parked.finish()
    log_foundry.shutdown(timeout=GATE)
    assert hits == [], hits


# ----------------------------------------------------------------------------- FR-002


def test_a_late_put_inside_the_bound_writes_no_line(monkeypatch, capfd) -> None:
    """FR-002: a span closed while the drain is parked in its steady emit is taken, not lost.

    At ``a92095fc`` every late put wrote the line, this one included, and the final drain then
    delivered it.
    """
    window = _Window(monkeypatch)
    capfd.readouterr()
    try:
        _traced("inside")
        err = capfd.readouterr().err
    finally:
        window.finish()
    assert _LATE not in err, err
    assert "inside" in _messages(window.sink.events), "the final drain delivered it"
    assert log_foundry.health().submitted_after_shutdown == 1


def test_a_late_put_past_the_bound_writes_one_line_before_its_close_returns(
    monkeypatch, capfd
) -> None:
    """FR-002: a span closed while the drain is in the final drain's exit emit is never taken."""
    window = _Window(monkeypatch)
    try:
        window.past()
        capfd.readouterr()
        _traced("past")
        err = capfd.readouterr().err
    finally:
        window.finish()
    assert _lines(err) == [1], err
    assert "past" not in _messages(window.sink.events)
    health = log_foundry.health()
    assert health.submitted_after_shutdown == 1
    assert health.events.stranded == 3, "the span's three events are stranded, and counted"


def test_the_line_carries_the_running_total_of_untaken_puts_only(monkeypatch, capfd) -> None:
    """FR-002: two late spans inside the bound, then three past it, write lines 1, 2 and 3.

    At ``a92095fc`` five lines were written, reading 1 to 5.
    """
    monkeypatch.setattr(_diag, "WARN_EVERY", 1)
    window = _Window(monkeypatch)
    capfd.readouterr()
    try:
        _traced("in-1")
        _traced("in-2")
        window.past()
        for index in range(3):
            _traced(f"past-{index}")
        err = capfd.readouterr().err
    finally:
        window.finish()
    assert _lines(err) == [1, 2, 3], err
    assert log_foundry.health().submitted_after_shutdown == 5


def test_after_the_drain_ended_every_late_put_is_announced_as_before(monkeypatch, capfd) -> None:
    """FR-002: after an ordinary ``shutdown()``, the throttle writes at 1, 5 and 10, as before."""
    monkeypatch.setattr(_diag, "WARN_EVERY", 5)
    worker = Worker(_Recorder(), batch_size=1, flush_interval=60.0)  # type: ignore[arg-type]
    install_worker(worker)
    log_foundry.shutdown(timeout=GATE)
    capfd.readouterr()
    for index in range(12):
        _traced(f"after-{index}")
    assert _lines(capfd.readouterr().err) == [1, 5, 10]
    assert log_foundry.health().submitted_after_shutdown == 12


def _sweep(caller: str, capfd: pytest.CaptureFixture[str]) -> tuple[str, Parked | None]:
    """Runs one ``flush()`` whose sweep hands in two logs of an open span; returns stderr.

    ``own``: a traced call on this thread logs twice and flushes inside its span, so
    ``decorator``'s own-thread sweep hands them in; the stderr read is made inside the span, before
    its close submits ``span.end``. ``registry``: a span parked in another context holds the logs,
    and a ``flush()`` from this thread hands them in through
    ``_lifecycle._sweep_every_registered_span``; the span is returned, still open.
    """
    if caller == "own":
        seen: list[str] = []

        @log_foundry.trace(name="own")
        def own() -> None:
            log_foundry.info("swept-a")
            log_foundry.info("swept-b")
            capfd.readouterr()
            log_foundry.flush(0.3)
            seen.append(capfd.readouterr().err)

        own()
        return seen[0], None
    parked = Parked("swept-a", "swept-b")
    capfd.readouterr()
    log_foundry.flush(0.3)
    return capfd.readouterr().err, parked


@pytest.mark.parametrize("caller", ["own", "registry"])
def test_a_sweep_inside_the_bound_writes_no_line(caller: str, monkeypatch, capfd) -> None:
    """FR-002: a ``flush()`` sweep made inside the bound is taken; both sweep callers.

    At ``a92095fc`` the sweep's late put wrote the line though the final drain delivered it.
    """
    window = _Window(monkeypatch)
    parked = None
    try:
        err, parked = _sweep(caller, capfd)
    finally:
        window.finish()
        if parked is not None:
            parked.finish()
    assert _LATE not in err, err
    got = _messages(window.sink.events)
    assert "swept-a" in got and "swept-b" in got, got
    late = log_foundry.health().submitted_after_shutdown
    assert late == 2, f"the sweep's put and the close's put, each counted once: {late}"


@pytest.mark.parametrize("caller", ["own", "registry"])
def test_a_sweep_past_the_bound_writes_one_line(caller: str, monkeypatch, capfd) -> None:
    """FR-002: a ``flush()`` sweep made past the bound writes exactly one line; both callers."""
    window = _Window(monkeypatch)
    parked = None
    try:
        window.past()
        err, parked = _sweep(caller, capfd)
    finally:
        window.finish()
        if parked is not None:
            parked.finish()
    assert _lines(err) == [1], err
    assert "swept-a" not in _messages(window.sink.events)
    late = log_foundry.health().submitted_after_shutdown
    assert late == 2, f"the sweep's put and the close's put, each counted once: {late}"


def test_a_late_put_queued_before_a_drain_dies_is_in_the_terminal_figure(capfd) -> None:
    """FR-002: a late put inside the bound is in the terminal line's figure, not a late line.

    The drain is parked in its steady emit with ``shutdown()`` joining; a late span is queued;
    the emit then raises a ``BaseException``, so the drain dies in ``_drain``. Its terminal line
    counts what was queued: the sentinel and the late span. A span closed after that line is past
    the flag the terminal figure set, and writes exactly one late line.
    """
    sink = _StagedSink(first="die")
    worker = Worker(sink, batch_size=1, flush_interval=60.0)  # type: ignore[arg-type]
    install_worker(worker)
    worker.submit(_span("0"))
    assert sink.in_steady.wait(GATE)
    stopper = _stopper(GATE * 2)
    deadline = time.monotonic() + GATE
    while _lifecycle._state.retirements <= worker._epoch and time.monotonic() < deadline:
        time.sleep(0.005)
    assert _lifecycle._state.retirements > worker._epoch, "the premise: shutdown() began"
    capfd.readouterr()
    _traced("before-death")
    before = capfd.readouterr().err
    sink.steady_go.set()
    worker._thread.join(GATE)
    stopper.join(GATE * 2)
    death = capfd.readouterr().err
    _traced("after-death")
    after = capfd.readouterr().err
    assert not worker._thread.is_alive()
    assert _LATE not in before, before
    assert "and 2 queued item(s) undelivered" in death, death
    assert _lines(after) == [1], after
    assert log_foundry.health().submitted_after_shutdown == 2


def test_a_late_put_during_the_terminal_line_is_announced_at_its_put(monkeypatch, capfd) -> None:
    """FR-002: the terminal figure sets the flag in the section that reads it.

    The dying drain is parked inside its terminal line's write, after the figure was read and
    before ``_run``'s end sets the flag again. A late span closed there is not in the figure, so
    it must read the flag set and write its own line. Read without setting the flag, the figure
    leaves that span in neither the figure nor a line.
    """
    at_line, go = threading.Event(), threading.Event()
    real = _diag.absorbed

    def absorbed(where: str, exc: BaseException, *args: Any, **kwargs: Any) -> None:
        if where == "draining the log queue":
            at_line.set()
            go.wait(GATE)
        real(where, exc, *args, **kwargs)

    monkeypatch.setattr(_diag, "absorbed", absorbed)
    sink = _StagedSink(first="die")
    worker = Worker(sink, batch_size=1, flush_interval=60.0)  # type: ignore[arg-type]
    install_worker(worker)
    worker.submit(_span("0"))
    assert sink.in_steady.wait(GATE)
    stopper = _stopper(GATE * 2)
    deadline = time.monotonic() + GATE
    while _lifecycle._state.retirements <= worker._epoch and time.monotonic() < deadline:
        time.sleep(0.005)
    assert _lifecycle._state.retirements > worker._epoch, "the premise: shutdown() began"
    sink.steady_go.set()
    try:
        assert at_line.wait(GATE), "the drain never reached its terminal line"
        capfd.readouterr()
        _traced("during")
        during = capfd.readouterr().err
    finally:
        go.set()
        worker._thread.join(GATE)
        stopper.join(GATE * 2)
    assert _lines(during) == [1], during
    assert "and 1 queued item(s) undelivered" in capfd.readouterr().err, "the sentinel alone"


def test_a_drain_that_dies_with_no_shutdown_writes_no_late_line(capfd) -> None:
    """FR-002: with no ``shutdown()``, a span after the drain died is not late, as before."""
    sink = _StagedSink(first="die")
    worker = Worker(sink, batch_size=1, flush_interval=60.0)  # type: ignore[arg-type]
    install_worker(worker)
    worker.submit(_span("0"))
    assert sink.in_steady.wait(GATE)
    sink.steady_go.set()
    worker._thread.join(GATE)
    assert worker._queue.past_bound, "the premise: the terminal figure set the flag"
    capfd.readouterr()
    _traced("after-death")
    assert _LATE not in capfd.readouterr().err
    assert worker.submitted_after_shutdown == 0


def _child_line_count() -> str:
    """In a child: closes one traced span and reports the late lines' running totals."""
    buffer = io.StringIO()
    real = sys.stderr
    sys.stderr = buffer
    try:
        _traced("child")
    finally:
        sys.stderr = real
    worker = _lifecycle._state.worker_exists()
    flag = None if worker is None else worker._queue.past_bound
    return f"lines={_lines(buffer.getvalue())} past={flag}"


def test_a_child_of_a_retired_parent_announces_its_first_late_span() -> None:
    """FR-002: a retired child's queue reads past the bound, so its first late span is announced.

    Green at ``a92095fc`` too, where every late put wrote the line; here it guards the retired
    branch's flag, without which the child's late put would read as inside a bound no drain fixes.
    The parent made one late put past its bound first, so its ``_late_untaken`` is 1 at the fork:
    the child's line reads "lost 1" only because the child's count restarts at zero.
    """
    worker = Worker(_Recorder(), batch_size=1, flush_interval=60.0)  # type: ignore[arg-type]
    install_worker(worker)
    log_foundry.shutdown(timeout=GATE)
    _traced("parent")
    assert worker._late_untaken == 1, "the premise: the parent counted one untaken late put"
    child = run_in_child(_child_line_count)
    assert child.output == "lines=[1] past=True", child.output


def test_a_child_resumed_from_a_direct_stop_starts_clear() -> None:
    """FR-002: a child resumed from a worker stopped by ``Worker.stop()`` starts clear."""
    sink = _Recorder()
    worker = Worker(sink, batch_size=1, flush_interval=0.01)  # type: ignore[arg-type]
    install_worker(worker)
    worker.stop(GATE)
    assert worker._queue.past_bound, "the premise: the parent's final drain fixed its bound"

    def work() -> str:
        resumed = _lifecycle._state.worker_exists()
        assert resumed is not None
        clear = resumed._queue.past_bound is False
        buffer = io.StringIO()
        real = sys.stderr
        sys.stderr = buffer
        try:
            _traced("child")
            log_foundry.flush(GATE)
        finally:
            sys.stderr = real
        delivered = "child" in _messages(sink.events)
        return f"clear={clear} delivered={delivered} line={_LATE in buffer.getvalue()}"

    child = run_in_child(work)
    assert child.output == "clear=True delivered=True line=False", child.output


def test_a_child_whose_drain_cannot_start_reads_past_the_bound(monkeypatch) -> None:
    """FR-002: a failed start leaves no drain, so the new queue says nothing will read it."""
    worker = Worker(_Recorder(), batch_size=1, flush_interval=0.01)  # type: ignore[arg-type]
    worker.stop(GATE)

    def refuse(self: threading.Thread) -> None:
        raise RuntimeError("can't start new thread")

    monkeypatch.setattr(threading.Thread, "start", refuse)
    try:
        worker._reinit_after_fork(resume=True)
    finally:
        monkeypatch.undo()
    assert worker.stopped_reason == "RuntimeError", "the premise: the start failed"
    assert worker._queue.past_bound is True


def test_a_drain_ending_without_a_bound_still_sets_the_flag(monkeypatch) -> None:
    """FR-002: ``_run``'s outer ``finally`` sets the flag for an exit neither setter reached.

    ``_terminal_failure`` is made to raise before it reads the figure, so neither the final
    drain's bound nor the terminal figure set the flag; the exception leaves the thread through
    ``threading.excepthook``, which is replaced to record it.
    """
    escaped: list[type[BaseException]] = []
    monkeypatch.setattr(threading, "excepthook", lambda args: escaped.append(args.exc_type))
    sink = _StagedSink(first="die")
    worker = Worker(sink, batch_size=1, flush_interval=60.0)  # type: ignore[arg-type]

    def failing(exc: BaseException, undrained: int) -> None:
        raise RuntimeError("the terminal record failed")

    worker._terminal_failure = failing  # type: ignore[method-assign]
    worker.submit(_span("0"))
    assert sink.in_steady.wait(GATE)
    sink.steady_go.set()
    worker._thread.join(GATE)
    assert escaped == [RuntimeError], "the premise: the record raised out of the thread"
    assert worker._queue.past_bound is True


# ----------------------------------------------------------------------------- FR-003


def _handed_and_set(sink: _Signalled) -> threading.Event:
    """Hands ``sink`` its event through a first factory, then sets it with a ``shutdown()``."""
    log_foundry.configure(service="factory", sink_factory=lambda: sink)
    log_foundry.info("one")
    log_foundry.shutdown(timeout=GATE)
    event = sink.log_foundry_stop_signal
    assert event is not None and event.is_set(), "the premise: the stop set the sink's event"
    return event


def _park_stop(monkeypatch: pytest.MonkeyPatch) -> tuple[threading.Thread, threading.Event]:
    """Starts a ``shutdown()`` parked after its entry section; returns it and its release."""
    entered, go = threading.Event(), threading.Event()
    real = _lifecycle._await_swap_decisions

    def await_swaps(*args: Any, **kwargs: Any) -> None:
        real(*args, **kwargs)
        entered.set()
        go.wait(GATE * 2)

    monkeypatch.setattr(_lifecycle, "_await_swap_decisions", await_swaps)
    stopper = _stopper(GATE * 2)
    assert entered.wait(GATE), "the second stop never parked"
    return stopper, go


def test_a_factory_configured_after_shutdown_clears_the_sink_it_builds_again() -> None:
    """FR-003, the #34 repro: a factory configured after the stop clears what it builds.

    At ``a92095fc`` the event read set and a wait on it returned at once.
    """
    sink = _Signalled()
    event = _handed_and_set(sink)
    log_foundry.configure(sink_factory=lambda: sink)
    log_foundry.info("two")
    assert sink.log_foundry_stop_signal is event, "the same event, cleared in place"
    assert _lifecycle._state._signals[id(sink)][1] is event
    assert not event.is_set()
    started = time.monotonic()
    assert event.wait(1.0) is False
    assert time.monotonic() - started >= 0.9


def test_a_factory_that_builds_a_wrapper_clears_the_graph_beneath_it() -> None:
    """FR-003: the build clears the events of the built sink's graph, not only its own.

    The factory configured after the stop returns ``MultiSink(S)``, which has no event of its own
    yet; S, beneath it, holds in the library's table the event the stop set. The clear reads the
    built sink's graph and clears S's table event in place, which only the graph read reaches. The
    wrapper's first hand then forwards its own event onto S's attribute, so the attribute cannot
    tell the two apart; the table event can, and it is the one every later stop sets and a later
    ``configure(sink=S)`` hands S again.
    """
    sink = _Signalled()
    event = _handed_and_set(sink)
    log_foundry.configure(sink_factory=lambda: MultiSink(sink))  # type: ignore[arg-type]
    log_foundry.info("built over S")
    assert _lifecycle._state._signals[id(sink)][1] is event, "S's table entry is the same event"
    assert not event.is_set(), "the build did not reach S beneath the wrapper it built"


def test_a_factory_configured_before_the_stop_keeps_the_set_event() -> None:
    """FR-003: a factory installed before a ``shutdown()`` and built after it leaves it set."""
    sink = _Signalled()
    log_foundry.configure(service="factory", sink_factory=lambda: sink)
    log_foundry.info("one")
    log_foundry.configure(sink_factory=lambda: sink)
    log_foundry.shutdown(timeout=GATE)
    event = sink.log_foundry_stop_signal
    assert event is not None and event.is_set()
    log_foundry.info("built after the stop")
    started = time.monotonic()
    assert event.wait(1.0) is True
    assert time.monotonic() - started < 0.5


def test_a_factory_configured_while_a_stop_runs_keeps_the_set_event(monkeypatch) -> None:
    """FR-003: the install records nothing while a stop runs, so the build after it clears nothing.

    The count is recorded at the install, not in the wrapper's constructor: recorded there, it is
    the stop's own moved count, and the build after the stop clears.
    """
    sink = _Signalled()
    event = _handed_and_set(sink)
    stopper, go = _park_stop(monkeypatch)
    try:
        log_foundry.configure(sink_factory=lambda: sink)
    finally:
        go.set()
        stopper.join(GATE * 2)
    monkeypatch.undo()
    log_foundry.info("built after the stop")
    assert event.is_set(), "a factory installed while a stop ran cleared the stop's event"


def test_a_stop_running_at_the_build_keeps_the_set_event(monkeypatch) -> None:
    """FR-003: a build made while a stop runs clears nothing, and the event stays set after both."""
    sink = _Signalled()
    event = _handed_and_set(sink)
    log_foundry.configure(sink_factory=lambda: sink)
    returned: list[int] = []
    real = _lifecycle.reinstall_built_signals

    def recording(wrapper: object, built: object) -> int:
        result = real(wrapper, built)
        returned.append(result)
        return result

    monkeypatch.setattr(_lifecycle, "reinstall_built_signals", recording)
    stopper, go = _park_stop(monkeypatch)
    try:
        log_foundry.info("built while the stop runs")
    finally:
        go.set()
        stopper.join(GATE * 2)
    assert returned == [0], returned
    assert event.is_set()


def test_the_builds_decision_is_made_inside_the_record_lock(monkeypatch) -> None:
    """FR-003: the build's reads and its clear are one ``_owned_lock`` section.

    The build parks inside ``_no_stop_running``, its last read, holding the lock. A ``shutdown()``
    enters, moves the count and blocks at its set. Released, the build clears and the stop then
    sets: the event ends set. With the decision made before the section, the stop sets the event
    while the build is parked and the clear undoes it. The event is already set by the first stop,
    so only the final state tells the two apart, not a read made while the build is parked.
    """
    sink = _Signalled()
    event = _handed_and_set(sink)
    log_foundry.configure(sink_factory=lambda: sink)
    real = _lifecycle._no_stop_running
    parked, go = threading.Event(), threading.Event()

    def park() -> bool:
        answer = real()
        if threading.current_thread().name == "builder":
            parked.set()
            go.wait(GATE)
        return answer

    real_set = _lifecycle._set_every_signal
    reached_set = threading.Event()

    def set_every_signal() -> None:
        reached_set.set()
        real_set()

    monkeypatch.setattr(_lifecycle, "_no_stop_running", park)
    monkeypatch.setattr(_lifecycle, "_set_every_signal", set_every_signal)
    builder = threading.Thread(
        target=lambda: log_foundry.info("build"), name="builder", daemon=True
    )
    builder.start()
    assert parked.wait(GATE), "the build never parked"
    stopper = _stopper(GATE * 2)
    entered = reached_set.wait(GATE)
    go.set()
    builder.join(GATE * 2)
    stopper.join(GATE * 2)
    assert entered, "the stop never reached its set"
    assert event.is_set(), "the clear ran after the stop's set and left the event clear"


def test_the_builds_token_check_keeps_the_event_while_a_stop_runs() -> None:
    """FR-003: a stop token with the count unmoved, as ``atexit``'s close-only exit leaves it.

    The factory was configured after the last stop, so the count condition alone would clear;
    the token says a stop is running, and the build clears nothing.
    """
    sink = _Signalled()
    event = _handed_and_set(sink)
    log_foundry.configure(sink_factory=lambda: sink)
    token = object()
    _lifecycle._state._stops_running.add(token)
    try:
        log_foundry.info("built while a token is held")
    finally:
        _lifecycle._state._stops_running.discard(token)
    assert event.is_set(), "the build cleared while a stop token was held"


def test_two_first_emits_decide_once(monkeypatch) -> None:
    """FR-003: two threads handing the built sink make one decision, before either offers."""
    sink = _Signalled()
    event = _handed_and_set(sink)
    log_foundry.configure(sink_factory=lambda: sink)
    returned: list[int] = []
    second = threading.Event()
    real = _lifecycle.reinstall_built_signals

    def recording(wrapper: object, built: object) -> int:
        result = real(wrapper, built)
        returned.append(result)
        if len(returned) == 1:
            second.wait(GATE)
        else:
            second.set()
        return result

    monkeypatch.setattr(_lifecycle, "reinstall_built_signals", recording)
    sink.set_at_emit.clear()
    first = threading.Thread(target=lambda: log_foundry.info("a"), daemon=True)
    first.start()
    deadline = time.monotonic() + GATE
    while not returned and time.monotonic() < deadline:
        time.sleep(0.005)
    assert returned, "the first hand never decided"
    other = threading.Thread(target=lambda: log_foundry.info("b"), daemon=True)
    other.start()
    first.join(GATE * 2)
    other.join(GATE * 2)
    assert len(returned) == 2, f"the second thread did not hand the built sink: {returned}"
    assert sorted(returned) == [0, 1], returned
    assert sink.set_at_emit == [False, False], sink.set_at_emit
    assert not event.is_set()


@pytest.mark.parametrize("configured", ["before", "after"])
def test_a_forked_child_keeps_the_parents_answer(configured: str) -> None:
    """FR-003: the adopted wrapper takes the inherited install record.

    ``before``: the factory is configured before the parent's ``shutdown()``, so the child's build
    keeps the set event. ``after``: configured after it and not yet built, so the child's build
    clears it.
    """
    sink = _Signalled()
    log_foundry.configure(service="factory", sink_factory=lambda: sink)
    log_foundry.info("one")
    if configured == "before":
        log_foundry.configure(sink_factory=lambda: sink)
        log_foundry.shutdown(timeout=GATE)
    else:
        log_foundry.shutdown(timeout=GATE)
        log_foundry.configure(sink_factory=lambda: sink)
    event = sink.log_foundry_stop_signal
    assert event is not None and event.is_set()

    def work() -> str:
        log_foundry.info("child")
        held = sink.log_foundry_stop_signal
        return f"set={held is not None and held.is_set()}"

    child = run_in_child(work)
    expected = "set=True" if configured == "before" else "set=False"
    assert child.output == expected, child.output
    assert event.is_set(), "the child's build touched the parent's copy"


def test_a_whole_stop_between_the_clear_and_the_record_keeps_the_event_set(monkeypatch) -> None:
    """FR-003: a ``shutdown()`` run entirely after ``configure()``'s clear records ``None``.

    The record compares the count with the one ``configure()`` read before its clear, so a stop
    that began and ended between the two leaves the factory unrecorded and its build keeps the
    event that stop set, as ``configure(sink=S)`` would. Recording the count read in the section
    alone, the build after that stop cleared it (SPEC-117's diff review, frame 2).
    """
    sink = _Signalled()
    event = _handed_and_set(sink)
    real = _lifecycle.record_factory_install
    moved: list[int] = []

    def record(wrapper: object, seen: int) -> None:
        before = _lifecycle._state.retirements
        stopper = _stopper(GATE)
        stopper.join(GATE * 2)
        assert not stopper.is_alive()
        moved.append(_lifecycle._state.retirements - before)
        real(wrapper, seen)

    monkeypatch.setattr(_lifecycle, "record_factory_install", record)
    log_foundry.configure(sink_factory=lambda: sink)
    monkeypatch.undo()
    assert moved == [1], f"the premise: one whole stop ran in the window: {moved}"
    assert event.is_set(), "the premise: that stop set the event"
    log_foundry.info("built after the stop")
    assert event.is_set(), "the build cleared an event a stop set after configure()'s clear"


def test_the_install_reads_the_count_before_the_token(monkeypatch) -> None:
    """FR-003: a stop entering between the install's two reads is seen running.

    The install parks inside ``_no_stop_running``, its second read, after the count was read; a
    ``shutdown()`` enters and blocks at its set. The record keeps the count from before the stop,
    so the build after it keeps the set event. ~~With the reads swapped, the count is read after
    the stop moved it, and the build after the stop clears.~~ — no longer: since the record also
    compares the count with the one ``configure()`` read before its clear (SPEC-117's diff review,
    frame 2), a count the stop moved fails that comparison too, so swapping the reads is an
    equivalent mutant and this test pins the outcome, not the order.
    """
    sink = _Signalled()
    event = _handed_and_set(sink)
    real = _lifecycle._no_stop_running
    parked, go = threading.Event(), threading.Event()

    def park() -> bool:
        answer = real()
        if sys._getframe(1).f_code.co_name == "record_factory_install":
            parked.set()
            go.wait(GATE)
        return answer

    real_set = _lifecycle._set_every_signal
    reached_set = threading.Event()

    def set_every_signal() -> None:
        reached_set.set()
        real_set()

    monkeypatch.setattr(_lifecycle, "_no_stop_running", park)
    monkeypatch.setattr(_lifecycle, "_set_every_signal", set_every_signal)
    configurer = threading.Thread(
        target=lambda: log_foundry.configure(sink_factory=lambda: sink), daemon=True
    )
    configurer.start()
    assert parked.wait(GATE), "the install never parked"
    stopper = _stopper(GATE * 2)
    assert reached_set.wait(GATE), "the stop never reached its set"
    go.set()
    configurer.join(GATE * 2)
    stopper.join(GATE * 2)
    monkeypatch.undo()
    log_foundry.info("built after the stop")
    assert event.is_set(), "the install recorded the stop's own count"
