"""SPEC-119: a withheld sink change records a withheld arm, and every take settles one.

A ``configure(sink=…)`` racing a ``shutdown()`` can have the sink it installs, R, taken and closed
by that stop before the change decides. SPEC-108 kept the change's arm of R wherever something may
still write R, so R was closed a second time at one write count: the residual and the cede cost
(§12 #37). Here the change records a *withheld arm* instead: R stays owed, so every reader of "in
use" keeps its answer, but R owes no close of its own until something writes it, and the kept
sinks the change cedes are recorded with it. A writer turns the arm ordinary before it writes
(FR-002), and a take that takes R while the arm stands closes the recorded members in R's place
(FR-003). The arm stands only while the marking take's close of R ran or is in flight (FR-001):
every discharge of that take's entry with no performed close turns it ordinary.

Most tests build the withheld arm the way a marking take and its change leave it, with
:func:`_withhold`, and then drive the take site, the writer or the record move under test; the
races that produce it end to end are ``tests/test_shutdown_mid_swap.py``'s SPEC-108 tests and the
SPEC-108 probes. Serves invariants 5, 6 and 12.
"""

from __future__ import annotations

import sys
import threading
from typing import Any

import pytest

import log_foundry
from log_foundry import Outcome, SinkCounters, Verdict, _lifecycle, emit_via_deliver
from log_foundry.sinks.multi import MultiSink
from test_fork_lifecycle import run_in_child
from test_shutdown_mid_swap import (
    GATE_WAIT,
    Sink,
    _Choreo,
    _last_close_after_last_write,
    _ParkAfterRetarget,
    _ParkStaleOrphan,
    _traced,
    _Watched,
    _worker_on,
    _Wrap,
)
from test_stable_stop_signal import _CountingLock

_state = _lifecycle._state


def _entry(sink: object) -> tuple[Any, list[Any], list[Any]] | None:
    """R's withheld entry, when one stands for this very object."""
    entry = getattr(_state._closes, "withheld", {}).get(id(sink))
    return entry if entry is not None and entry[0] is sink else None


def _owed(sink: object) -> bool:
    """Whether the record holds this very object."""
    return _state._closes.owed.get(id(sink)) is sink


def _withhold(sink: Any, members: tuple[Any, ...] = ()) -> Any:
    """Leaves *sink* as a marking take and its withheld change leave it, and returns that entry.

    The take closes the sink, inline, as a stop's take hands it to a closer, and the change then
    records a withheld arm with the members its section ceded.
    """
    with _state._lock:
        if not _owed(sink):
            _state._closes.arm(sink)
        close = _state._closes.take(sink, _lifecycle._Rule.JOINED)
    _lifecycle.release(sink, closing=close)
    with _state._lock:
        _state._closes.arm_withheld(sink, list(members), close, [])
    return close


def _written_and_owed(sink: Any, events: int = 1) -> None:
    """Writes *sink* directly and arms it, as an orphan log to it would."""
    sink.emit([{"n": n} for n in range(events)])
    with _state._lock:
        _state._closes.arm(sink)


def _counts(sink: Sink) -> list[int]:
    return [count for count, _ in sink.at_close]


def _no_repeat(sink: Sink) -> bool:
    """No two closes at one write count."""
    counts = _counts(sink)
    return len(counts) == len(set(counts))


class _Flushing(_Wrap):
    """A caller's wrapper that counts its ``flush()``."""

    def __init__(self, name: str, inner: Sink) -> None:
        super().__init__(name, inner, forward=False)
        self.flushes = 0

    def flush(self) -> None:
        """Counts the flush."""
        self.flushes += 1


class _Delivering(_Watched):
    """An engine sink: it offers ``deliver``, which accepts every event."""

    def __init__(self, name: str) -> None:
        super().__init__(name)
        self.log_foundry_counters = SinkCounters()
        self.owed_at_entry: list[bool] = []

    def deliver(self, batch: list[dict[str, object]]) -> Verdict:
        """Records whether the record owes this sink ordinarily, then counts the batch."""
        self.owed_at_entry.append(_state._closes.owed_ordinarily(self))
        _Watched.emit(self, batch)
        return Verdict.uniform(Outcome.ACCEPTED, len(batch))

    def emit(self, batch: list[dict[str, object]]) -> None:
        """Delivers through ``deliver``."""
        emit_via_deliver(self, batch)


class _Recording(_Watched):
    """Records, at each ``emit``'s entry, whether the record owes it ordinarily."""

    def __init__(self, name: str) -> None:
        super().__init__(name)
        self.owed_at_entry: list[bool] = []

    def emit(self, batch: list[dict[str, object]]) -> None:
        """Records the record's answer, then counts the batch."""
        self.owed_at_entry.append(_state._closes.owed_ordinarily(self))
        super().emit(batch)


# -- FR-001: the withheld arm ----------------------------------------------------------------


def test_a_withheld_arm_owes_the_sink_and_records_its_members() -> None:
    """FR-001: R is owed under the arm, `owes_close` stays true, and K is ceded and recorded."""
    k, r = _Watched("K"), _Watched("R")
    _written_and_owed(k)
    _written_and_owed(r)
    close = _withhold(r, (k,))
    entry = _entry(r)
    assert entry is not None and entry[1] == [k] and entry[2] == [close], entry
    assert _lifecycle.owes_close(r) and _owed(r) and not _owed(k)
    assert not _state._closes.owed_ordinarily(r)
    assert _counts(r) == [1]


def test_a_change_that_finds_its_sink_written_since_the_take_records_no_withheld_arm() -> None:
    """FR-001: a writer armed R since the take, so the change cedes K into R and records nothing.

    The marking take closed R; a log with no span then wrote R and armed it ordinarily; the
    change, deciding last, finds R owed with no withheld entry. R and K are each closed after
    their last write: R by the next take, K through R's forward.
    """
    k = _Watched("K")
    r = _Wrap("R", k, forward=True)
    _written_and_owed(k)
    _written_and_owed(r)
    with _state._lock:
        close = _state._closes.take(r, _lifecycle._Rule.JOINED)
    _lifecycle.release(r, closing=close)
    _written_and_owed(r)
    with _state._lock:
        _state._closes.arm_withheld(r, [k], close, [])
    assert _entry(r) is None and not _owed(k) and _owed(r)
    _lifecycle._close_owed()
    assert _last_close_after_last_write(r) and _last_close_after_last_write(k), (r, k)


class _GapDecision:
    """Decides a withheld change inside ``_close_owed``'s gap, or after the call, by parameter."""

    def __init__(self, monkeypatch: pytest.MonkeyPatch, r: Any, swap: Any, *, gap: bool) -> None:
        self.decided = False
        real = _lifecycle._order_after

        def order_after(taken: Any, graphs: Any) -> Any:
            if gap and not self.decided:
                self.decided = True
                with _state._lock:
                    _state._closes.arm_withheld(r, [], swap.withheld_entry, [])
            return real(taken, graphs)

        monkeypatch.setattr(_lifecycle, "_order_after", order_after)


def _swap_token(installing: Any) -> Any:
    """A published sink change installing *installing*, as ``open_command_swap`` registers one."""
    op = _lifecycle._Operation(_lifecycle._Op.SWAP, None)
    op.installing = installing
    _state._swaps_running.add(op)
    return op


@pytest.mark.parametrize(
    ("route", "gap"),
    [("pass-over", True), ("pass-over", False), ("interrupt", True), ("interrupt", False)],
    ids=["pass-over-gap", "pass-over-after", "interrupt-gap", "interrupt-after"],
)
def test_a_marking_takes_own_put_back_turns_the_arm_ordinary(
    monkeypatch: pytest.MonkeyPatch, route: str, gap: bool
) -> None:
    """FR-001 (M3): withheld is not closed; the marking take's own put-back turns the arm ordinary.

    `_close_owed` marks the change withheld inside its section and then returns R to the record:
    by its pass-over (R lies beneath a sink the take left owed, here one this thread is inside),
    or by an interrupt after the section. The change decides in that gap or after the put-back.
    Either way R ends owed with no withheld entry, and R's next close follows its last write.
    """
    r = _Watched("R")
    _written_and_owed(r)
    swap = _swap_token(r)
    mark = None
    if route == "pass-over":
        holder = _Wrap("H", r, forward=False)
        _written_and_owed(holder)
        mark = _lifecycle._enter_orphan(holder)  # type: ignore[arg-type]
    decide = _GapDecision(monkeypatch, r, swap, gap=gap)
    if route == "interrupt":
        real_choice = _lifecycle._inline_close_choice

        def interrupted(owed: Any, worker: Any) -> Any:
            raise KeyboardInterrupt

        monkeypatch.setattr(_lifecycle, "_inline_close_choice", interrupted)
    try:
        if route == "interrupt":
            with pytest.raises(KeyboardInterrupt):
                _lifecycle._close_owed(_lifecycle._Operation(_lifecycle._Op.STOP, None))
            monkeypatch.setattr(_lifecycle, "_inline_close_choice", real_choice)
        else:
            _lifecycle._close_owed(_lifecycle._Operation(_lifecycle._Op.STOP, None))
    finally:
        if mark is not None:
            _lifecycle._leave_orphan(mark)
        _state._swaps_running.discard(swap)
    assert swap.withheld and swap.withheld_entry is not None
    assert decide.decided is gap
    if not gap:
        with _state._lock:
            _state._closes.arm_withheld(r, [], swap.withheld_entry, [])
    assert _owed(r) and _entry(r) is None, (_owed(r), _entry(r))
    _lifecycle._close_owed()
    assert _last_close_after_last_write(r), r


@pytest.mark.parametrize("decide", ["before", "after"])
def test_a_marking_take_whose_closer_never_starts_turns_the_arm_ordinary(
    monkeypatch: pytest.MonkeyPatch, decide: str
) -> None:
    """FR-001: handed is not closed. A GRACED marking take whose closer thread never starts.

    The change decides before that release (its entry then names the marking entry, which the
    no-thread branch drops) or after it (the marking entry is marked unclosed, so the change arms
    R ordinarily). Either way R is owed with no withheld entry, and the next take closes it once.
    """
    r = _Watched("R")
    _written_and_owed(r)
    swap = _swap_token(r)
    stop = _lifecycle._Operation(_lifecycle._Op.STOP, None)
    stop.detach = True
    _GapDecision(monkeypatch, r, swap, gap=decide == "before")
    real_start = threading.Thread.start

    def refuse(self: threading.Thread) -> None:
        if self.name == "log-foundry-sink-close":
            raise RuntimeError("can't start new thread")
        real_start(self)

    monkeypatch.setattr(threading.Thread, "start", refuse)
    try:
        _lifecycle._close_owed(stop, bystander_wait=False)
    finally:
        monkeypatch.setattr(threading.Thread, "start", real_start)
        _state._swaps_running.discard(swap)
    assert r.closes == 0 and swap.withheld
    if decide == "after":
        with _state._lock:
            _state._closes.arm_withheld(r, [], swap.withheld_entry, [])
    assert _owed(r) and _entry(r) is None, (_owed(r), _entry(r))
    _lifecycle._close_owed()
    assert _counts(r) == [r.events], r


def test_a_forked_child_whose_marking_release_is_refused_arms_ordinarily() -> None:
    """FR-001: a refused release, reachable only in a forked child, turns the arm ordinary.

    R was configured and written in the parent, so its record names the parent and the child's
    take of it is refused. The child's change, deciding after, arms R ordinarily, and the child
    closes nothing it did not acquire (invariant 12).
    """
    r = _Watched("R")
    log_foundry.configure(service="refused", sink=r)
    log_foundry.info("parent")

    def child() -> str:
        swap = _swap_token(r)
        _lifecycle._close_owed(_lifecycle._Operation(_lifecycle._Op.STOP, None))
        _state._swaps_running.discard(swap)
        unclosed = swap.withheld_entry is not None and swap.withheld_entry.unclosed
        with _state._lock:
            _state._closes.arm_withheld(r, [], swap.withheld_entry, [])
        return f"{swap.withheld} {unclosed} {_owed(r)} {_entry(r) is None} {r.closes}"

    result = run_in_child(child)
    assert result.output == "True True True True 0", result.output
    log_foundry.shutdown(timeout=5.0)
    assert _counts(r) == [1], r


def test_a_cede_of_a_withheld_sink_folds_its_members_into_the_holder(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """FR-001: a swap keeping a withheld R cedes it; K follows it into the new graph.

    SPEC-112's refusal stops the ordinary route, so it is patched out here. Afterwards R is not
    owed and has no entry, and K is ceded into the `MultiSink`. The next `shutdown()` closes the
    `MultiSink` once, R once more through its forward, and K once after its last write, with no
    close overlapping another.
    """
    k = _Watched("K")
    r = _Wrap("R", k, forward=False)
    log_foundry.configure(service="fold", sink=k)
    log_foundry.info("k")
    log_foundry.configure(sink=r)
    log_foundry.info("r")
    _withhold(r, (k,))
    monkeypatch.setattr(_lifecycle, "refuse_released", lambda sink, graph=None: [])
    monkeypatch.setattr(_lifecycle, "_released_at", lambda found, in_flight, pid: None)
    x = _Watched("X")
    multi = MultiSink(r, x)
    log_foundry.configure(sink=multi)
    assert not _owed(r) and _entry(r) is None and not _owed(k), (_owed(r), _entry(r))
    assert _counts(r) == [r.events] and k.closes == 0
    log_foundry.info("through the holder")
    log_foundry.shutdown(timeout=5.0)
    assert len(_counts(r)) == 2 and _last_close_after_last_write(r), r
    assert _counts(k) == [k.events], k
    assert not (r.overlaps or k.overlaps), (r.overlaps, k.overlaps)


def test_a_withheld_sink_ceded_into_a_withheld_arm_brings_its_members() -> None:
    """FR-001: a cede of a withheld R into a new withheld arm folds R's members into the new entry.

    R's entry is dropped and K, recorded with it, is recorded with the new holder S, so a take that
    settles S takes K in its place as well as R.
    """
    k, r, s = _Watched("K"), _Watched("R"), _Watched("S")
    _written_and_owed(k)
    _written_and_owed(r)
    _withhold(r, (k,))
    _written_and_owed(s)
    marking = _withhold(s)
    folded: list[Any] = []
    with _state._lock:
        _state._closes.arm_withheld(s, [r], marking, folded)
    entry = _entry(s)
    assert folded == [k] and _entry(r) is None and not _owed(r), (folded, _entry(r))
    assert entry is not None and entry[1] == [r, k], entry


# -- FR-002: writers turn a withheld arm ordinary ------------------------------------------------


@pytest.mark.parametrize("path", ["emit", "deliver"])
def test_a_worker_batch_arms_a_withheld_sink_before_it_writes(path: str) -> None:
    """FR-002: the worker arms the sink each attempt writes, on the 1.x and engine paths alike."""
    r: Any = _Recording("R") if path == "emit" else _Delivering("R")
    worker = _worker_on(r)
    _withhold(r)
    assert _entry(r) is not None and worker.sink is r
    r.owed_at_entry.clear()
    _traced()
    log_foundry.flush(timeout=5.0)
    assert r.owed_at_entry and all(r.owed_at_entry), r.owed_at_entry
    assert _entry(r) is None and _owed(r)
    log_foundry.shutdown(timeout=5.0)
    assert _last_close_after_last_write(r) and _no_repeat(r), r


def test_an_orphan_log_arms_a_withheld_sink_before_it_writes() -> None:
    """FR-002: the orphan path reads "owed and not withheld", with R's signal already handed.

    R was offered its signal by its first write, so `offer_once(R)` is false at the log and the
    re-arm after a first hand cannot mask a check that read `owed` alone.
    """
    r = _Recording("R")
    log_foundry.configure(service="orphan", sink=r)
    log_foundry.info("first")
    _withhold(r)
    assert _lifecycle.offer_once(r) is False
    r.owed_at_entry.clear()
    log_foundry.info("after the withheld arm")
    assert r.owed_at_entry == [True], r.owed_at_entry
    log_foundry.shutdown(timeout=5.0)
    assert _last_close_after_last_write(r) and _no_repeat(r), r


def test_rearm_arms_a_withheld_sink_and_takes_no_lock_on_an_owed_one(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """FR-002: `rearm_if_released` arms a withheld R ordinarily; on an owed R it takes no lock."""
    r = _Watched("R")
    _written_and_owed(r)
    _withhold(r)
    _lifecycle.rearm_if_released(r)  # type: ignore[arg-type]
    assert _entry(r) is None and _owed(r)
    lock = _CountingLock(_state._lock)
    monkeypatch.setattr(_state, "_lock", lock)
    for _ in range(1000):
        _lifecycle.rearm_if_released(r)  # type: ignore[arg-type]
    count = lock.count
    monkeypatch.undo()
    assert count == 0, count


@pytest.mark.parametrize("holder", ["multisink", "callers-wrapper"])
def test_an_ordinary_arm_drops_the_withheld_entry(holder: str) -> None:
    """FR-002: a write arms R ordinarily; K, recorded with it, is closed through R's close."""
    k = _Watched("K")
    log_foundry.configure(service="ordinary", sink=k)
    log_foundry.info("k")
    r: Any = MultiSink(k) if holder == "multisink" else _Wrap("R", k, forward=False)
    log_foundry.configure(sink=r)
    _withhold(r, (k,))
    assert _entry(r) is not None
    log_foundry.info("a write to R")
    assert _entry(r) is None and _owed(r)
    log_foundry.shutdown(timeout=5.0)
    assert _last_close_after_last_write(k) and _no_repeat(k), k


def test_a_batch_between_the_reassign_and_the_decision_owes_the_sink(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """FR-002, the window: a batch the worker delivers before the change decides arms R.

    A take closed R while the swap was held after its retarget; the worker then delivers one
    batch to R, which arms it ordinarily; the withheld change, deciding afterwards, finds R owed
    with no withheld entry, and R is closed after the batch.
    """
    a = _Watched("A")
    _worker_on(a)
    r = _Recording("R")
    park = _ParkAfterRetarget(monkeypatch, r)
    ops: list[Any] = []
    real_open = _lifecycle.open_command_swap

    def recording(budget: Any, installing: Any, change: Any) -> Any:
        op = real_open(budget, installing, change)
        ops.append(op)
        return op

    monkeypatch.setattr(_lifecycle, "open_command_swap", recording)
    change = threading.Thread(target=lambda: log_foundry.configure(sink=r), daemon=True)
    change.start()
    assert park.parked.wait(GATE_WAIT)
    with _state._lock:
        _state._closes.arm(r)
        close = _state._closes.take(r, _lifecycle._Rule.JOINED)
        ops[-1].withheld = True
        ops[-1].withheld_entry = close
    _lifecycle.release(r, closing=close)
    _traced()
    deadline = threading.Event()
    deadline.wait(0.05)
    log_foundry.flush(timeout=5.0)
    assert r.owed_at_entry and all(r.owed_at_entry), r.owed_at_entry
    park.release.set()
    change.join(GATE_WAIT)
    assert not change.is_alive()
    assert _entry(r) is None and _owed(r)
    log_foundry.shutdown(timeout=5.0)
    assert _last_close_after_last_write(r) and _no_repeat(r), r


class _FailsOnceAndReassigns(_Watched):
    """Fails its first `emit`, after reassigning the worker's sink to ``then``."""

    def __init__(self, name: str, then: Any) -> None:
        super().__init__(name)
        self.then = then
        self.armed = False
        self.failed = False

    def emit(self, batch: list[dict[str, object]]) -> None:
        """Reassigns and raises once; counts every later batch."""
        if (
            self.armed
            and not self.failed
            and threading.current_thread().name.startswith("log-foundry-worker")
        ):
            self.failed = True
            worker = _state.live_worker()
            assert worker is not None
            with worker._lock:
                worker.sink = self.then
            raise RuntimeError("the first attempt fails")
        super().emit(batch)


def test_a_retry_that_straddles_the_reassign_arms_the_sink_it_writes() -> None:
    """FR-002, the straddle: a batch failing to A retries to R after the reassign, and arms R."""
    r = _Recording("R")
    _written_and_owed(r)
    _withhold(r)
    a = _FailsOnceAndReassigns("A", r)
    _worker_on(a)
    a.armed = True
    r.owed_at_entry.clear()
    _traced()
    log_foundry.flush(timeout=5.0)
    assert a.failed and r.owed_at_entry and all(r.owed_at_entry), (a.failed, r.owed_at_entry)
    log_foundry.shutdown(timeout=5.0)
    assert _last_close_after_last_write(r) and _no_repeat(r), r


def test_an_engine_batch_writes_the_sink_its_check_read(monkeypatch: pytest.MonkeyPatch) -> None:
    """FR-002, the engine path's twin of the window: the run writes the sink the check read.

    The worker's sink is reassigned from A to R, both engine sinks and R withheld, just after the batch's
    check read A. The batch goes to A, the sink its check covered, and R is written only by the
    next batch, whose check arms it first; R is closed after its last write. Read twice, as the
    engine path did once SPEC-120's own read landed below the check, the run handed R a batch
    with R still withheld.
    """
    r, a = _Delivering("R"), _Delivering("A")
    worker = _worker_on(a)
    _withhold(r)
    assert _entry(r) is not None
    real = _state._closes.owed_ordinarily
    fired = {"done": False}

    def owed_ordinarily(sink: Any) -> bool:
        answer = real(sink)
        if (
            not fired["done"]
            and sink is a
            and threading.current_thread().name.startswith("log-foundry-worker")
        ):
            fired["done"] = True
            with worker._lock:
                worker.sink = r
        return answer

    monkeypatch.setattr(_state._closes, "owed_ordinarily", owed_ordinarily)
    a.owed_at_entry.clear()
    r.owed_at_entry.clear()
    _traced()
    log_foundry.flush(timeout=5.0)
    assert fired["done"] and a.owed_at_entry == [True], (fired, a.owed_at_entry)
    assert r.owed_at_entry == [], r.owed_at_entry
    _traced()
    log_foundry.flush(timeout=5.0)
    monkeypatch.undo()
    assert r.owed_at_entry and all(r.owed_at_entry), r.owed_at_entry
    log_foundry.shutdown(timeout=5.0)
    assert _last_close_after_last_write(r) and _no_repeat(r), r


def test_a_withheld_sink_with_no_deliver_retargeted_before_the_first_attempt_stays_withheld(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """FR-002, P12: the engine path's check arms only a sink `run_delivery` will write.

    R, withheld and the worker's sink, offers no `deliver`; between the top read and the first
    1.x attempt the worker is reassigned to C. R was never written by the batch, so it stays owed
    and withheld, and it is closed once.
    """
    r = _Watched("R")
    worker = _worker_on(r)
    _withhold(r)
    c = _Watched("C")
    _written_and_owed(c)
    from log_foundry.sinks import _engine

    real_run = _engine.run_delivery
    fired = {"done": False}

    def run_delivery(sink: Any, batch: Any, **kwargs: Any) -> Any:
        result = real_run(sink, batch, **kwargs)
        if not fired["done"] and sink is r:
            fired["done"] = True
            with worker._lock:
                worker.sink = c
        return result

    monkeypatch.setattr(_engine, "run_delivery", run_delivery)
    _traced()
    log_foundry.flush(timeout=5.0)
    assert fired["done"] and c.events >= 2, (fired, c)
    assert _entry(r) is not None and _owed(r), (_entry(r), _owed(r))
    log_foundry.shutdown(timeout=5.0)
    assert _counts(r) == [r.events], r


def test_a_deliver_the_probe_missed_is_armed_after_the_run(monkeypatch: pytest.MonkeyPatch) -> None:
    """FR-002, P13: when the probe says no `deliver` and the engine then writes, R is armed after."""
    r = _Delivering("R")
    _worker_on(r)
    _withhold(r)
    from log_foundry.sinks import verdict

    monkeypatch.setattr(verdict, "read_deliver", lambda sink: None)
    _traced()
    log_foundry.flush(timeout=5.0)
    assert r.owed_at_entry and not r.owed_at_entry[-1]
    assert _entry(r) is None and _owed(r)
    log_foundry.shutdown(timeout=5.0)
    assert _last_close_after_last_write(r) and _no_repeat(r), r


def test_an_ordinary_arm_of_a_recorded_member_removes_it_from_the_entry() -> None:
    """FR-002 (M4): K armed as a root leaves R's entry, and R's settle does not take it."""
    k, r = _Watched("K"), _Watched("R")
    _written_and_owed(k)
    _written_and_owed(r)
    _withhold(r, (k,))
    _written_and_owed(k)
    entry = _entry(r)
    assert entry is not None and entry[1] == [], entry
    _lifecycle._close_owed(only=frozenset({id(r)}))
    assert k.closes == 0 and _owed(k), k


class _DrainCountingLock:
    """Wraps `_state._lock` and counts the acquisitions made on the drain thread."""

    def __init__(self, real: Any) -> None:
        self.real = real
        self.count = 0

    def _note(self) -> None:
        if threading.current_thread().name.startswith("log-foundry-worker"):
            self.count += 1

    def acquire(self, *args: Any, **kwargs: Any) -> bool:
        self._note()
        return bool(self.real.acquire(*args, **kwargs))

    def release(self) -> None:
        self.real.release()

    def __enter__(self) -> bool:
        self._note()
        return bool(self.real.__enter__())

    def __exit__(self, *exc: object) -> None:
        self.real.__exit__(*exc)

    def __getattr__(self, name: str) -> Any:
        return getattr(self.real, name)


class _Batches(_Watched):
    """Counts the batches it is handed."""

    def __init__(self, name: str) -> None:
        super().__init__(name)
        self.batches = 0

    def emit(self, batch: list[dict[str, object]]) -> None:
        """Counts the batch, then the events."""
        self.batches += 1
        super().emit(batch)


def test_the_workers_check_takes_no_lock_on_an_owed_sink(monkeypatch: pytest.MonkeyPatch) -> None:
    """FR-002: 1,000 batches to an owed sink take `_state._lock` 0 times on the drain thread.

    Each traced call is flushed before the next, so each is a batch of its own. A batch to a
    withheld sink then enters one `_state._lock` section on the drain thread, the re-arm's.
    """
    r = _Batches("R")
    _worker_on(r)
    before = r.batches
    lock = _DrainCountingLock(_state._lock)
    monkeypatch.setattr(_state, "_lock", lock)
    for _ in range(1000):
        _traced()
        log_foundry.flush(timeout=5.0)
    owed_count = lock.count
    monkeypatch.undo()
    assert r.batches - before == 1000, r.batches - before
    assert owed_count == 0, owed_count
    _withhold(r)
    lock = _DrainCountingLock(_state._lock)
    monkeypatch.setattr(_state, "_lock", lock)
    _traced()
    log_foundry.flush(timeout=5.0)
    withheld_count = lock.count
    monkeypatch.undo()
    assert withheld_count == 1 and _entry(r) is None, (withheld_count, _entry(r))


def test_the_drain_thread_reaches_rearm_holding_no_library_lock(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """FR-002: the drain thread takes `_state._lock` only through `rearm_if_released`, unlocked."""
    r = _Watched("R")
    _worker_on(r)
    seen: list[bool] = []
    real = _lifecycle.rearm_if_released

    def checking(sink: Any) -> None:
        seen.append(_lifecycle.in_section())
        real(sink)

    monkeypatch.setattr(_lifecycle, "rearm_if_released", checking)
    _withhold(r)
    _traced()
    log_foundry.flush(timeout=5.0)
    assert seen == [False], seen


# -- FR-003: every take settles a withheld arm ---------------------------------------------------


def _wrapped_r_with_k() -> tuple[_Watched, _Wrap]:
    """K configured and written, then R, a caller's wrapper over K that does not forward, installed."""
    k = _Watched("K")
    r = _Wrap("R", k, forward=False)
    log_foundry.configure(service="settle", sink=k)
    log_foundry.info("k")
    log_foundry.configure(sink=r)
    log_foundry.info("r")
    return k, r


def test_a_shutdown_settles_a_withheld_sink_and_closes_its_member() -> None:
    """FR-003, `_close_owed`: R's close is not called again; K is closed once, after its write."""
    k, r = _wrapped_r_with_k()
    _withhold(r, (k,))
    assert r.closes == 1
    log_foundry.shutdown(timeout=5.0)
    assert r.closes == 1, r
    assert _counts(k) == [k.events], k
    assert not _owed(r) and not _state._closes.in_flight(r) and _entry(r) is None  # type: ignore[arg-type]


@pytest.mark.parametrize("branch", ["worker", "no-worker"])
@pytest.mark.parametrize("keeps", [False, True], ids=["k-stale", "k-kept"])
def test_a_stale_withheld_sink_is_settled(
    monkeypatch: pytest.MonkeyPatch, branch: str, keeps: bool
) -> None:
    """FR-003, the stale loop: a second change displaces a withheld, stale R.

    R's `close()` is not called. A K the second change's graph does not hold is closed once,
    after its last write. A K it holds is owed as a root when the stale loop's section ends, is
    ceded by the section that arms the installed sink, and is not closed by that change.
    """
    if branch == "worker":
        _worker_on(_Watched("W"))
    k, r = _Watched("K"), _Watched("R")
    _written_and_owed(k)
    _written_and_owed(r)
    _withhold(r, (k,))
    at_order: list[bool] = []
    real = _lifecycle._order_after

    def order_after(taken: Any, graphs: Any) -> Any:
        if not at_order:
            at_order.append(_owed(k))
        return real(taken, graphs)

    monkeypatch.setattr(_lifecycle, "_order_after", order_after)
    x: Any = _Wrap("X", k, forward=False) if keeps else _Watched("X")
    log_foundry.configure(service="stale", sink=x)
    _lifecycle._state._closes.join_joined([])
    for thread in threading.enumerate():
        if thread.name == "log-foundry-sink-close":
            thread.join(GATE_WAIT)
    assert r.closes == 1, r
    assert _entry(r) is None and not _owed(r)
    if keeps:
        assert at_order == [True], at_order
        assert k.closes == 0 and not _owed(k), k
    else:
        assert _counts(k) == [k.events], k


@pytest.mark.parametrize("keeps", [False, True], ids=["k-stale", "k-kept"])
def test_a_fenced_displacement_of_a_withheld_sink_settles_it(keeps: bool) -> None:
    """FR-003, the fenced branch: R's `close()` is not called; K closed once, or kept and ceded.

    With K held by the installed graph, the branch folds K into the section's cedes before the arm
    decision (the plan's F1), so the settle leaves it to its new holder.
    """
    r = _Watched("R")
    k = _Watched("K")
    log_foundry.configure(service="fenced", sink=k)
    _worker_on(r)
    _written_and_owed(k)
    _withhold(r, (k,))
    x: Any = _Wrap("X", k, forward=False) if keeps else _Watched("X")
    log_foundry.configure(service="fenced", sink=x)
    for thread in threading.enumerate():
        if thread.name == "log-foundry-sink-close":
            thread.join(GATE_WAIT)
    assert r.closes == 1, r
    assert _entry(r) is None and not _owed(r)
    if keeps:
        assert k.closes == 0 and not _owed(k), k
        log_foundry.info("through X")
        log_foundry.shutdown(timeout=5.0)
        assert _counts(k) == [k.events], k
    else:
        assert _counts(k) == [k.events], k


@pytest.mark.parametrize("case", ["already-taken", "close-in-flight", "drain-inside"])
def test_a_recorded_member_is_closed_once_by_one_take(case: str) -> None:
    """FR-003: a member this take already took is closed once; a held one is not taken."""
    r = _Watched("R")
    _written_and_owed(r)
    if case == "drain-inside":
        k = _Watched("K")
        _worker_on(k)
    else:
        k = _Watched("K")
        _written_and_owed(k)
    _withhold(r, (k,))
    if case == "already-taken":
        with _state._lock:
            _state._closes.owed[id(k)] = k
            entry = _entry(r)
            assert entry is not None
            entry[1].append(k)
        _lifecycle._close_owed(only=frozenset({id(r), id(k)}))
        assert _counts(k) == [k.events], k
        assert not _state._closes.in_flight(k), "K's take was joined twice and discharged once"  # type: ignore[arg-type]
        assert _entry(r) is None and not _owed(r), "the settle read K, taken by it, as held"
        return
    registration = None
    if case == "close-in-flight":
        registration = _state._closes.register(k, _lifecycle._Rule.INLINE)  # type: ignore[arg-type]
    _lifecycle._close_owed(only=frozenset({id(r)}))
    entry = _entry(r)
    assert entry is not None and entry[1] == [k] and _owed(r), entry
    assert k.closes == 0
    if registration is not None:
        _state._closes.finish(k, registration)  # type: ignore[arg-type]
        _lifecycle._close_owed(only=frozenset({id(r)}))
        assert _counts(k) == [k.events] and _entry(r) is None, (k, _entry(r))


class _InterruptAfterSettle:
    """Raises `KeyboardInterrupt` once, right after the first settle returns."""

    def __init__(self, monkeypatch: pytest.MonkeyPatch) -> None:
        real = _lifecycle._CloseRegistry.settle
        self.fired = False

        def settle(self_: Any, *args: Any, **kwargs: Any) -> None:
            real(self_, *args, **kwargs)
            if not self.fired:
                self.fired = True
                raise KeyboardInterrupt

        monkeypatch.setattr(_lifecycle._CloseRegistry, "settle", settle)


@pytest.mark.parametrize("site", ["close_owed", "stale", "fenced"])
def test_an_interrupt_after_a_settle_leaves_the_sink_settled(
    monkeypatch: pytest.MonkeyPatch, site: str
) -> None:
    """FR-003: an interrupt right after R's settle leaves R unowed, out of flight, with no entry.

    The members the settle took are put back as roots, and each is closed later, once, after its
    last write.
    """
    r = _Watched("R")
    if site == "fenced":
        _worker_on(r)
    else:
        if site == "stale":
            _worker_on(_Watched("W"))
        _written_and_owed(r)
    k = _Watched("K")
    _written_and_owed(k)
    _withhold(r, (k,))
    interrupt = _InterruptAfterSettle(monkeypatch)
    with pytest.raises(KeyboardInterrupt):
        if site == "close_owed":
            _lifecycle._close_owed(only=frozenset({id(r)}))
        else:
            log_foundry.configure(service="interrupt", sink=_Watched("X"))
    assert interrupt.fired
    monkeypatch.undo()
    assert not _owed(r) and not _state._closes.in_flight(r) and _entry(r) is None  # type: ignore[arg-type]
    assert _owed(k) and not _state._closes.in_flight(k), k  # type: ignore[arg-type]
    _lifecycle._close_owed(only=frozenset({id(k)}))
    assert r.closes == 1 and _counts(k) == [k.events], (r, k)


@pytest.mark.parametrize("how", ["mark", "interrupt-before-settle", "log-armed"])
def test_a_later_takes_put_back_keeps_the_withheld_arm(
    monkeypatch: pytest.MonkeyPatch, how: str
) -> None:
    """FR-003: a later take's put-back keeps the arm; a log that armed R first leaves it ordinary.

    `interrupt-before-settle` raises inside the settle's member loop, at its second member's take:
    the handler puts back R, still withheld, and the first member as a root, stripped from R's
    entry (F3), so when another take closes it as a root R's later settle does not take it again.
    """
    r = _Watched("R")
    _written_and_owed(r)
    k1, k2 = _Watched("K1"), _Watched("K2")
    _written_and_owed(k1)
    _written_and_owed(k2)
    _withhold(r, (k1, k2))
    real_take = _lifecycle._CloseRegistry.take
    marks: list[Any] = []
    calls = {"settle": 0}

    def take(self_: Any, sink: Any, rule: Any) -> Any:
        if how == "interrupt-before-settle" and sys._getframe(1).f_code.co_name == "settle":
            calls["settle"] += 1
            if calls["settle"] == 2:
                raise KeyboardInterrupt
        taken = real_take(self_, sink, rule)
        if sink is r and how == "mark" and not marks:
            marks.append(_lifecycle._enter_orphan(r))
        if sink is r and how == "log-armed":
            _lifecycle._note_orphan_emit(r)
            raise KeyboardInterrupt
        return taken

    monkeypatch.setattr(_lifecycle._CloseRegistry, "take", take)
    stop = _lifecycle._Operation(_lifecycle._Op.STOP, None)
    if how == "mark":
        _lifecycle._close_owed(stop, only=frozenset({id(r)}), bystander_wait=False)
        _lifecycle._leave_orphan(marks[0])
    else:
        with pytest.raises(KeyboardInterrupt):
            _lifecycle._close_owed(stop, only=frozenset({id(r)}), bystander_wait=False)
    monkeypatch.undo()
    if how == "log-armed":
        assert _owed(r) and _entry(r) is None
        return
    entry = _entry(r)
    assert _owed(r) and entry is not None, (_owed(r), entry)
    if how == "mark":
        assert entry[1] == [k1, k2], entry
        return
    assert entry[1] == [k2] and _owed(k1), (entry, _owed(k1))
    _lifecycle._close_owed(only=frozenset({id(k1)}))
    _lifecycle._close_owed(only=frozenset({id(r)}))
    assert _counts(k1) == [k1.events] and _counts(k2) == [k2.events], (k1, k2)
    assert r.closes == 1


def test_a_member_a_mark_names_goes_back_as_a_root(monkeypatch: pytest.MonkeyPatch) -> None:
    """FR-003: a recorded member marked when its take reads the marks returns owed, as a root."""
    r = _Watched("R")
    _written_and_owed(r)
    k = _Watched("K")
    _written_and_owed(k)
    _withhold(r, (k,))
    real_take = _lifecycle._CloseRegistry.take
    marks: list[Any] = []

    def take(self_: Any, sink: Any, rule: Any) -> Any:
        taken = real_take(self_, sink, rule)
        if sink is k and not marks:
            marks.append(_lifecycle._enter_orphan(k))
        return taken

    monkeypatch.setattr(_lifecycle._CloseRegistry, "take", take)
    _lifecycle._close_owed(only=frozenset({id(r)}), bystander_wait=False)
    _lifecycle._leave_orphan(marks[0])
    monkeypatch.undo()
    assert _owed(k) and k.closes == 0 and _entry(r) is None and not _owed(r)
    log_foundry.shutdown(timeout=5.0)
    assert _counts(k) == [k.events], k


def test_flush_skips_a_withheld_sink() -> None:
    """FR-003: `flush()` reads the withheld record, so R's `flush()` is not called.

    R is a sink this process never recorded, so `released(R)` stays false after its close and
    only the withheld record says R holds nothing to flush.
    """
    k = _Watched("K")
    r = _Flushing("R", k)
    _written_and_owed(r)
    _withhold(r)
    assert not _lifecycle.released(r)
    result = log_foundry.flush(timeout=5.0)
    assert r.flushes == 0 and result and result.reason is None, (r.flushes, result)


def test_health_reads_the_same_closing_sinks_across_a_settle() -> None:
    """FR-003: a settle starts no thread, so `closing_sinks` reads the same before and after."""
    r = _Watched("R")
    _written_and_owed(r)
    _withhold(r)
    before = log_foundry.health().closing_sinks
    _lifecycle._close_owed(only=frozenset({id(r)}))
    after = log_foundry.health().closing_sinks
    assert before == after == 0, (before, after)
    assert r.closes == 1


def test_a_forked_child_clears_the_withheld_record() -> None:
    """FR-003: a child forked while R is withheld with K keeps R owed, ordinarily."""
    r, k = _Watched("R"), _Watched("K")
    _written_and_owed(r)
    _written_and_owed(k)
    _withhold(r, (k,))

    def child() -> str:
        return f"{dict(_state._closes.withheld)} {_owed(r)}"

    result = run_in_child(child)
    assert result.output == "{} True", result.output
    assert "withheld" in _lifecycle._CloseRegistry._FORK_SKIP


def test_a_withheld_change_whose_take_saw_no_worker_closes_its_sink_once(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """FR-001, the residual: a change withheld by a take that saw no worker, on the worker branch.

    A take closes R after the change's config write and marks the change withheld, seeing no
    worker (`withheld_saw` is `None`); the change retargets the worker to R, `fenced`, and records
    a withheld arm, since a worker built after a no-worker take may still write R. Nothing writes
    R again, and the last `shutdown()` closes no sink a second time at one write count. When
    `configure()` returns, R is owed and withheld. (On the no-worker branch a withheld change that
    cedes nothing arms nothing, SPEC-108's key, so the residual has no no-worker form.)
    """
    s0 = _Watched("S0")
    _worker_on(s0)
    r = _Watched("R")
    _written_and_owed(r)
    marked: list[Any] = []
    real_swap = _lifecycle._swap_sink

    def swap(new_sink: Any, timeout: Any = _lifecycle.DEFAULT_SWAP_TIMEOUT) -> None:
        op = _state._calls_here.published
        if new_sink is r and op is not None and not marked:
            with _state._lock:
                taken = _state._closes.take(r, _lifecycle._Rule.JOINED)
                op.withheld = True
                op.withheld_saw = None
                op.withheld_entry = taken
            _lifecycle.release(r, closing=taken)
            marked.append(op)
        real_swap(new_sink, timeout)

    monkeypatch.setattr(_lifecycle, "_swap_sink", swap)
    log_foundry.configure(sink=r)
    monkeypatch.undo()
    assert marked and marked[0].withheld
    assert _owed(r) and _entry(r) is not None, (_owed(r), _entry(r))
    log_foundry.shutdown(timeout=5.0)
    assert _counts(r) == [r.events], r
    assert _no_repeat(s0), s0


def test_a_settle_marks_the_change_that_installs_the_settled_sink(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """FR-003: a settle at `_close_owed` marks a change in flight that installs the settled sink.

    The second diff review's order. R is under a withheld arm; a change to R is held before its
    retarget; a stop's take settles R. Marked, the change records a withheld arm with R's own
    marking entry, which reads as a close that ran, and the last `shutdown()` settles R again: R
    is closed once. Unmarked, the change armed R ordinarily and the last `shutdown()` closed it a
    second time at one write count. It needs an R `configure()` never stamped, since SPEC-112's
    refusal blocks the real route.
    """
    _worker_on(_Watched("W"))
    r = _Watched("R")
    _written_and_owed(r)
    _withhold(r)
    choreo = _Choreo(monkeypatch)
    choreo.record_ops()
    choreo.record_retargets(park_before="change-C")
    change = threading.Thread(
        target=lambda: log_foundry.configure(sink=r), name="change-C", daemon=True
    )
    change.start()
    try:
        choreo.arrive("in-retarget", "the change never reached its retarget")
        _lifecycle._close_owed(_lifecycle._Operation(_lifecycle._Op.STOP, None))
        op = choreo.op("change-C")
        assert op is not None and op.withheld, getattr(op, "withheld", None)
        assert op.withheld_entry is not None and not op.withheld_entry.unclosed
    finally:
        choreo.release_all()
    change.join(GATE_WAIT)
    assert not change.is_alive()
    assert _entry(r) is not None and _owed(r), (_entry(r), _owed(r))
    log_foundry.shutdown(timeout=5.0)
    assert _counts(r) == [r.events], r


def test_a_withheld_arm_is_not_closed_by_a_settle_with_nothing_recorded() -> None:
    """FR-003: a settle with no members discharges R's take and closes nothing at all."""
    r = _Watched("R")
    _written_and_owed(r)
    _withhold(r)
    _lifecycle._close_owed(only=frozenset({id(r)}))
    assert r.closes == 1 and not _owed(r) and _entry(r) is None


# -- FR-004: every cede attaches a written member beneath a caller's wrapper -------------------


@pytest.mark.parametrize("forward", [False, True], ids=["noforward", "forward"])
def test_a_member_armed_after_the_graph_read_is_attached_at_the_cede(
    monkeypatch: pytest.MonkeyPatch, forward: bool
) -> None:
    """FR-004 (#38): K, armed after the swap read R's graph, is attached when the swap cedes it.

    The swap to R, a caller's wrapper over K, is parked after its graph read and attach; a log
    with no span that read K as the configured sink then arms and writes K; the swap, released,
    cedes K into R. The last `shutdown()` closes R once and then K, after K's last write: once
    when R does not forward, and, when it does, once by R's forward and once by the library after
    R, in sequence and never overlapping (SPEC-101's recorded shape).
    """
    k = _Watched("K")
    r = _Wrap("R", k, forward=forward)
    log_foundry.configure(service="attach", sink=k)
    stale_gate = _ParkStaleOrphan(monkeypatch, k)
    stale = threading.Thread(target=lambda: log_foundry.info("stale"), name="stale", daemon=True)
    stale.start()
    assert stale_gate.parked.wait(GATE_WAIT)
    parked, go = threading.Event(), threading.Event()
    real = _lifecycle._attach_written

    def attach_written(root: Any, graph: Any, holders: Any) -> None:
        real(root, graph, holders)
        if root is r:
            parked.set()
            go.wait(GATE_WAIT)

    monkeypatch.setattr(_lifecycle, "_attach_written", attach_written)
    change = threading.Thread(target=lambda: log_foundry.configure(sink=r), daemon=True)
    change.start()
    try:
        assert parked.wait(GATE_WAIT)
        stale_gate.release.set()
        stale.join(GATE_WAIT)
        assert _owed(k) and k.events == 1
    finally:
        stale_gate.release.set()
        go.set()
    change.join(GATE_WAIT)
    assert not change.is_alive() and not _owed(k) and _owed(r)
    log_foundry.shutdown(timeout=5.0)
    assert _counts(r) == [r.events], r
    if forward:
        assert _counts(k) == [k.events, k.events] and not k.overlaps, k
    else:
        assert _counts(k) == [k.events], k


def test_a_no_worker_withheld_cede_attaches_a_member_armed_after_the_graph_read(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """FR-004 on the no-worker withheld branch: the cede into a withheld arm attaches K.

    The change installs R, a caller's wrapper over K that does not forward its close. After R's
    graph read and SPEC-101's attach, a log with no span that read K as the configured sink arms
    and writes K, and a stop's take closes R and marks the change withheld. The change, with no
    worker, cedes K into a withheld arm of R and attaches K beneath R. A log then writes R, which
    turns the arm ordinary, and the last `shutdown()` closes R and then K, after K's last write.
    Without the attach, K is written and never closed.
    """
    k = _Watched("K")
    r = _Wrap("R", k, forward=False)
    log_foundry.configure(service="withheld-attach", sink=k)
    stale_gate = _ParkStaleOrphan(monkeypatch, k)
    stale = threading.Thread(target=lambda: log_foundry.info("stale"), name="stale", daemon=True)
    stale.start()
    assert stale_gate.parked.wait(GATE_WAIT)
    real = _lifecycle._attach_written
    real_open = _lifecycle.open_command_swap
    published: list[Any] = []
    ops: list[Any] = []

    def open_swap(budget: Any, installing: Any, change: Any) -> Any:
        op = real_open(budget, installing, change)
        if installing is r:
            published.append(op)
        return op

    def attach_written(root: Any, graph: Any, holders: Any) -> None:
        real(root, graph, holders)
        if root is not r or ops:
            return
        stale_gate.release.set()
        stale.join(GATE_WAIT)
        op = published[0]
        with _state._lock:
            _state._closes.arm(r)
            taken = _state._closes.take(r, _lifecycle._Rule.JOINED)
            op.withheld = True
            op.withheld_entry = taken
        _lifecycle.release(r, closing=taken)
        ops.append(op)

    monkeypatch.setattr(_lifecycle, "open_command_swap", open_swap)
    monkeypatch.setattr(_lifecycle, "_attach_written", attach_written)
    try:
        log_foundry.configure(sink=r)
    finally:
        stale_gate.release.set()
    monkeypatch.undo()
    assert ops and _state.worker_exists() is None
    assert _entry(r) is not None and not _owed(k) and k.events == 1, (_entry(r), _owed(k))
    log_foundry.info("a write to R")
    assert _entry(r) is None and _owed(r)
    log_foundry.shutdown(timeout=5.0)
    assert _counts(k) == [k.events], k
    assert _last_close_after_last_write(r), r


def test_a_ceded_member_with_no_callers_wrapper_or_never_written_is_attached_to_nothing() -> None:
    """FR-004: no caller's wrapper above it, or not in the written record, means no attach."""
    k, unwritten = _Watched("K"), _Watched("U")
    _written_and_owed(k)
    shipped = MultiSink(k, unwritten)
    callers = _Wrap("W", unwritten, forward=False)
    graph = _lifecycle._installed_graph(shipped)
    callers_graph = _lifecycle._installed_graph(callers)
    with _state._lock:
        _lifecycle._attach_ceded([k], _lifecycle._cede_holders(shipped, graph))  # type: ignore[list-item,arg-type]
        _lifecycle._attach_ceded(
            [unwritten],  # type: ignore[list-item]
            _lifecycle._cede_holders(callers, callers_graph),  # type: ignore[arg-type]
        )
    after = _state._closes._after
    assert id(callers) not in after and id(shipped) not in after, after
    assert not _state._closes.was_written(unwritten)


def test_the_swap_reads_caller_graphs_with_no_lock_held(monkeypatch: pytest.MonkeyPatch) -> None:
    """FR-004: every `_caller_graphs` call the swap makes runs with `_state._lock` not held."""
    k = _Watched("K")
    log_foundry.configure(service="graphs", sink=k)
    log_foundry.info("k")
    calls: list[bool] = []
    real = _lifecycle._caller_graphs

    def caller_graphs(candidates: Any) -> Any:
        calls.append(_state._lock._is_owned())
        return real(candidates)

    monkeypatch.setattr(_lifecycle, "_caller_graphs", caller_graphs)
    log_foundry.configure(sink=_Wrap("R", _Wrap("M", k, forward=False), forward=False))
    assert calls and not any(calls), calls


# -- FR-005: the stale take takes only what it read --------------------------------------------


class _SlowClose(_Watched):
    """A close that takes a moment, so a second close entering during it is seen."""

    def close(self) -> None:
        """Records the close, holds it briefly, and records an overlap with another."""
        name = threading.current_thread().name
        with self.lock:
            if self.closing:
                self.overlaps.append(f"a close by {name} while another close ran")
            self.closing += 1
            self.at_close.append((self.events, name))
        threading.Event().wait(0.05)
        with self.lock:
            self.closing -= 1


class _SlowWrap(_SlowClose):
    """A caller's wrapper over one inner sink whose close closes the inner sink too."""

    def __init__(self, name: str, inner: Sink) -> None:
        super().__init__(name)
        self.inner = inner

    def emit(self, batch: list[dict[str, object]]) -> None:
        """Counts the batch, then hands it to the inner sink."""
        super().emit(batch)
        self.inner.emit(batch)

    def close(self) -> None:
        """Closes itself, then the inner sink."""
        super().close()
        self.inner.close()


@pytest.mark.parametrize("run", range(10))
def test_a_sink_armed_in_the_graph_read_window_is_left_for_a_later_call(
    monkeypatch: pytest.MonkeyPatch, run: int
) -> None:
    """FR-005 (#61): A and `Mine(A)`, armed after the swap's graph read, are left for later.

    X and Y are owed, so the swap to Z reads their graphs; A and `Mine(A)` are armed in the
    window after that read and before the first section. The stale take leaves both owed, so no
    close of A overlaps another. The last `shutdown()` then orders A behind `Mine(A)`: `Mine`'s
    own close closes A and the library closes A again after it returns, two closes in sequence at
    one count, SPEC-101's recorded shape, and A's last close follows its last write.
    """
    del run
    x, y = _Watched("X"), _Watched("Y")
    _written_and_owed(x)
    _written_and_owed(y)
    a = _SlowClose("A")
    mine = _SlowWrap("Mine", a)
    real = _lifecycle._installed_graph
    armed: list[bool] = []

    def installed_graph(root: Any, **kwargs: Any) -> Any:
        graph = real(root, **kwargs)
        if root is y and not armed:
            armed.append(True)
            mine.emit([{"n": 1}])
            with _state._lock:
                _state._closes.arm(a)
                _state._closes.arm(mine)
        return graph

    monkeypatch.setattr(_lifecycle, "_installed_graph", installed_graph)
    log_foundry.configure(service="window", sink=_Watched("Z"))
    monkeypatch.undo()
    assert armed and _owed(a) and _owed(mine), (armed, _owed(a), _owed(mine))
    assert a.closes == 0 and not a.overlaps
    log_foundry.shutdown(timeout=5.0)
    assert not a.overlaps, a.overlaps
    assert _counts(a) == [a.events, a.events] and _counts(mine) == [mine.events], (a, mine)


class _HeldWrap(_Wrap):
    """A caller's wrapper whose close is held open until the test releases it."""

    def __init__(self, name: str, inner: Sink) -> None:
        super().__init__(name, inner, forward=False)
        self.entered = threading.Event()
        self.release = threading.Event()

    def close(self) -> None:
        """Signals its entry, waits to be released, then records the close."""
        self.entered.set()
        self.release.wait(GATE_WAIT)
        super().close()


def test_a_stale_withheld_sinks_members_are_ordered_by_the_pre_read() -> None:
    """FR-005: a stale withheld R with members M, a caller's wrapper, and N beneath it.

    The stale loop settles R and takes M and N; the pre-section read covers both members, so N is
    ordered behind M. M's close is held open: N's close does not enter until it returns.
    """
    n = _Watched("N")
    m = _HeldWrap("M", n)
    r = _Watched("R")
    _written_and_owed(n)
    _written_and_owed(m)
    _written_and_owed(r)
    _withhold(r, (m, n))
    change = threading.Thread(
        target=lambda: log_foundry.configure(service="ordered", sink=_Watched("X")), daemon=True
    )
    change.start()
    try:
        assert m.entered.wait(GATE_WAIT), "M's close never entered"
        threading.Event().wait(0.1)
        closes_while_m_held = n.closes
    finally:
        m.release.set()
    change.join(GATE_WAIT)
    for thread in threading.enumerate():
        if thread.name == "log-foundry-sink-close":
            thread.join(GATE_WAIT)
    assert closes_while_m_held == 0, n
    assert _counts(n) == [n.events] and r.closes == 1, (n, r)
