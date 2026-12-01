"""SPEC-033 — the orphan-path sink handoff, where no worker exists to own the close."""

import dataclasses
import threading
import time

import pytest

import log_foundry
from conftest import install_worker, release_after_clock
from log_foundry import _lifecycle, config
from log_foundry import _lifecycle as lifecycle
from log_foundry import worker as worker_mod


class CountingSink:
    """Counts closes and holds events until closed, so a lost close is a lost event."""

    def __init__(self, name: str = "sink") -> None:
        self.name = name
        self.held: list[dict] = []
        self.delivered: list[dict] = []
        self.closed = 0
        self.log_foundry_stop_signal: threading.Event | None = None

    def emit(self, batch: list[dict]) -> None:
        self.held.extend(batch)

    def close(self) -> None:
        self.delivered.extend(self.held)
        self.held = []
        self.closed += 1


class FailingEmitSink(CountingSink):
    """Raises out of ``emit`` — a total failure, which SPEC-026 FR-001 requires."""

    def emit(self, batch: list[dict]) -> None:
        raise RuntimeError("the destination is unreachable")


class SlowCloseSink(CountingSink):
    """Blocks inside ``close`` until released, so a bound on the wait is observable."""

    def __init__(self, name: str = "slow") -> None:
        super().__init__(name)
        self.in_close = threading.Event()
        self.release = threading.Event()

    def close(self) -> None:
        self.in_close.set()
        self.release.wait(30.0)
        super().close()


def _eventually(predicate, timeout: float = 5.0) -> bool:
    """Polls a predicate another thread satisfies rather than sleeping a fixed interval."""
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if predicate():
            return True
        time.sleep(0.005)
    return predicate()


# -- FR-001: the orphan path records which sink it wrote to, and which it has closed --------


def test_the_recorded_sink_is_the_one_emitted_to_not_the_one_configured() -> None:
    """AC-2. The property the boolean lacked, asserted directly.

    `configure()` assigns the config's sink before it calls the swap, so a close resolved
    through `_ensure_sink()` at close time would target whatever was configured last, not what
    was written to.

    Reaches that state through `config._rebind` rather than `get_config().sink = later`, which
    is what it used to do: SPEC-034 FR-003 froze `Config` and made `get_config()` return a copy,
    so the public back door this test walked through no longer exists — which is the point of
    that FR. The state being simulated is unchanged: the config names a sink that no orphan emit
    ever reached.
    """
    written, later = CountingSink("written"), CountingSink("later")
    log_foundry.configure(service="t", sink=written)
    log_foundry.info("reaches written")

    config._rebind(sink=later)  # the config now names a sink nothing was written to

    _lifecycle._close_owed()

    assert written.closed == 1, "the sink the event reached is the one closed"
    assert later.closed == 0, "not whatever the config happens to name now"


def test_a_configured_but_never_written_sink_is_not_closed_by_a_stop() -> None:
    """AC-3. `configure()` runs `_ensure_sink()` unconditionally; that must not arm a close.

    A stop's closer takes nothing here. Since SPEC-112 FR-002 such a sink is closed once at exit,
    as a sink handed to `configure()` and never written to (`tests/test_handed_sink_exit_close.py`).
    """
    sink = CountingSink()
    log_foundry.configure(service="t", sink=sink)

    _lifecycle._close_owed()

    assert sink.closed == 0
    assert not _lifecycle._state._closes.owed


def test_a_sink_whose_emit_raised_is_still_closed() -> None:
    """AC-4. SPEC-026 FR-001 makes a total failure raise, and a failed socket still needs releasing."""
    sink = FailingEmitSink()
    log_foundry.configure(service="t", sink=sink)

    log_foundry.info("this will raise inside the sink")  # absorbed by SPEC-025

    assert _lifecycle._state._closes.owed.get(id(sink)) is sink, (
        "armed before the emit, not after it"
    )
    _lifecycle._close_owed()
    assert sink.closed == 1


def test_a_sink_written_to_after_its_close_is_re_armed_and_closed_again() -> None:
    """SPEC-054 FR-002 retires the closed-sink latch, and this is the observable it names.

    ~~AC-5. A post-`shutdown()` emit is refused at the closed sink; it must not re-arm it.~~ —
    struck (SPEC-021). The latch refused the re-arm, so this sink's **post-close batch was never
    flushed**: an explicit `shutdown()`, an `info()` outside a span to a sink that still accepts
    (SPEC-030 keeps that accepted), and then nothing at exit.

    A sink written to after its close is owed another (SPEC-045 FR-002), and that is now the only
    rule about re-arming. So the second close happens and it carries the event the first could
    not have — which is what `delivered` reads, and what makes this one close per write-epoch
    rather than a double.
    """
    sink = CountingSink()
    log_foundry.configure(service="t", sink=sink)
    log_foundry.info("before")
    log_foundry.shutdown()
    assert sink.closed == 1 and len(sink.delivered) == 1, (
        f"the premise: one close, carrying the one event before it — {sink.delivered}"
    )

    log_foundry.info("after shutdown, against the closed sink")
    _lifecycle._close_owed()

    assert sink.closed == 2, "the landed emit re-armed it, so it is owed another close"
    assert len(sink.delivered) == 2, (
        f"and that close carried the post-close batch, which the latch used to strand: "
        f"{sink.delivered}"
    )


# -- FR-002: a late configure(sink=...) with no worker closes the old sink -------------------


def test_a_swap_with_no_worker_closes_the_previous_sink() -> None:
    """AC-1. The headline defect: A was left open with `incomplete_swaps` at zero."""
    old, new = CountingSink("old"), CountingSink("new")
    log_foundry.configure(service="t", sink=old)
    log_foundry.info("to old")

    log_foundry.configure(sink=new)

    assert old.closed == 1
    assert new.closed == 0


def test_after_the_swap_events_reach_the_new_sink(capsys) -> None:
    """AC-2."""
    old, new = CountingSink("old"), CountingSink("new")
    log_foundry.configure(service="t", sink=old)
    log_foundry.info("to old")
    log_foundry.configure(sink=new)

    log_foundry.info("to new")

    assert [e["message"] for e in new.held] == ["to new"]
    assert [e["message"] for e in old.held] == [], "old was closed, draining what it had"


def test_a_swap_then_shutdown_closes_both_sinks_with_no_second_emit() -> None:
    """AC-3. The case a clear-on-swap design regresses.

    Today (pre-SPEC-033) the boolean is path-agnostic and `_ensure_sink()` still names B at
    exit, so B *is* closed here. Re-pointing the record is what keeps that true while also
    closing A.
    """
    old, new = CountingSink("old"), CountingSink("new")
    log_foundry.configure(service="t", sink=old)
    log_foundry.info("to old")

    log_foundry.configure(sink=new)  # no second info()
    log_foundry.shutdown()

    assert (old.closed, new.closed) == (1, 1), "one leak must not be traded for another"


def test_a_swap_with_nothing_ever_emitted_closes_nothing() -> None:
    """AC-4."""
    old, new = CountingSink("old"), CountingSink("new")
    log_foundry.configure(service="t", sink=old)

    log_foundry.configure(sink=new)

    assert (old.closed, new.closed) == (0, 0)


def test_reconfiguring_the_same_sink_is_a_no_op() -> None:
    """AC-5. Mirrors `Worker.swap_sink`'s `self.sink is new_sink` guard."""
    sink = CountingSink()
    log_foundry.configure(service="t", sink=sink)
    log_foundry.info("to it")

    log_foundry.configure(sink=sink)

    assert sink.closed == 0, "no close"
    assert _lifecycle._state._closes.owed.get(id(sink)) is sink, "and still armed for one at exit"


@pytest.mark.parametrize("orphan_first", [True, False])
def test_a_mixed_process_closes_the_old_sink_exactly_once(orphan_first: bool) -> None:
    """AC-6. Both orders. The worker owns the close; this path must not add a second."""
    old, new = CountingSink("old"), CountingSink("new")
    log_foundry.configure(service="t", sink=old)

    @log_foundry.trace
    def work() -> None:
        pass

    if orphan_first:
        log_foundry.info("orphan")
        work()
    else:
        work()
        log_foundry.info("orphan")

    log_foundry.configure(sink=new)
    assert old.closed == 1, f"exactly one close at the swap (orphan_first={orphan_first})"

    # And still one after shutdown. Without this the second close — which happens at exit, via
    # a record neither `_get_worker` nor `_swap_sink` cleared — is invisible: removing *both*
    # clears leaves the whole suite green while measurably giving `old.closed == 2`.
    log_foundry.shutdown()
    assert old.closed == 1, f"and exactly one after shutdown (orphan_first={orphan_first})"
    assert new.closed == 1, "the new sink is closed once, by whoever owns it"


def test_a_close_that_raises_is_absorbed_and_the_swap_stands(capsys) -> None:
    """AC-7. The closer is joined before asserting, or the line may not be written yet."""

    class Exploding(CountingSink):
        def close(self) -> None:
            self.closed += 1
            raise RuntimeError("close failed")

    old, new = Exploding("old"), CountingSink("new")
    log_foundry.configure(service="t", sink=old)
    log_foundry.info("to old")

    log_foundry.configure(sink=new)  # joins the closer within the budget

    assert _eventually(lambda: old.closed == 1), "the close was attempted"
    assert config.get_config().sink is new, "and the swap still stands"
    assert _lifecycle._state._closes.owed == {id(new): new}
    assert "absorbed a failure while closing a swapped-out sink" in capsys.readouterr().err


def test_a_three_sink_chain_closes_each_exactly_once() -> None:
    """AC-9."""
    a, b, c = CountingSink("a"), CountingSink("b"), CountingSink("c")
    log_foundry.configure(service="t", sink=a)
    log_foundry.info("to a")
    log_foundry.configure(sink=b)
    log_foundry.configure(sink=c)
    log_foundry.info("to c")
    log_foundry.shutdown()

    assert (a.closed, b.closed, c.closed) == (1, 1, 1)


def test_a_swap_racing_a_first_trace_does_not_close_the_workers_sink() -> None:
    """AC-10. The race the unlocked `_worker` read would open.

    A first `@trace` resolves `_ensure_sink()` and then builds the worker under `_worker_lock`.
    An unlocked read in `_swap_sink` can see `None` in that window and close the sink the worker
    has already captured. The preemption point is injected, as SPEC-028 does for races that need
    one — the window is otherwise a few instructions wide.
    """
    old, new = CountingSink("old"), CountingSink("new")
    log_foundry.configure(service="t", sink=old)
    log_foundry.info("to old")

    building = threading.Event()
    real_worker = worker_mod.Worker

    class SlowToBuild(real_worker):  # type: ignore[misc, valid-type]
        def __init__(self, sink, **kw):
            building.set()
            time.sleep(0.3)  # the window an unlocked reader would exploit
            super().__init__(sink, **kw)

    worker_mod.Worker = SlowToBuild  # type: ignore[misc]
    try:
        tracer = threading.Thread(target=_lifecycle._get_worker)
        tracer.start()
        assert building.wait(5.0), "the worker is mid-construction"

        log_foundry.configure(sink=new)  # must block on the lock, not close `old` underneath
        tracer.join(10.0)
    finally:
        worker_mod.Worker = real_worker  # type: ignore[misc]

    worker = _lifecycle._state._worker
    assert worker is not None
    # The locked read makes the swap wait for construction and then take the *worker* path, so
    # the worker legitimately ends up on `new` and closes `old` itself. What must not happen is
    # the orphan branch closing `old` first: unlocked, that is two closes on one sink.
    assert worker.sink is new, "the swap went through the worker, having waited for it"
    assert old.closed == 1, "closed exactly once — an unlocked read closes it twice"


def test_a_concurrent_orphan_emit_is_not_blocked_for_the_swap_budget() -> None:
    """AC-11. The closer's join is outside `_worker_lock`, which every orphan emit takes."""
    hung, new = SlowCloseSink("hung"), CountingSink("new")
    log_foundry.configure(service="t", sink=hung)
    log_foundry.info("to hung")

    elapsed: list[float] = []

    def swapper() -> None:
        log_foundry.configure(sink=new)

    swap = threading.Thread(target=swapper)
    swap.start()
    try:
        assert hung.in_close.wait(5.0), "the close is running and will not return"

        # `_note_orphan_emit` against a sink that is *not* the recorded one, which is the
        # branch that takes `_worker_lock`. An emit to the recorded sink returns on the unlocked
        # fast path without acquiring anything, so timing that would measure nothing at all.
        start = time.monotonic()
        _lifecycle._note_orphan_emit(CountingSink("a different sink"))
        elapsed.append(time.monotonic() - start)
    finally:
        hung.release.set()
        swap.join(30.0)

    assert elapsed[0] < 1.0, (
        f"an orphan emit waited {elapsed[0]:.2f}s behind the swap's join — the lock is held "
        f"across it"
    )


def test_a_sink_adopted_after_a_retired_worker_is_still_closed() -> None:
    """AC-12 / FR-001 AC-6. `Worker.swap_sink` returns early once `_shutdown_done`.

    So a retired worker keeps its old sink forever while every orphan event goes to the new
    one — "a worker exists" stops answering "does a worker own this sink".
    """
    old, new = CountingSink("old"), CountingSink("new")
    log_foundry.configure(service="t", sink=old)

    @log_foundry.trace
    def work() -> None:
        pass

    work()
    log_foundry.shutdown()
    assert old.closed == 1

    log_foundry.configure(sink=new)
    log_foundry.info("to the sink adopted after shutdown")
    _lifecycle._shutdown_worker()

    assert new.closed == 1, "closed by the orphan path, since the worker owns nothing further"
    assert new.delivered, "and its held events were delivered by that close"
    assert old.closed == 1, "the retired worker's own sink is not closed twice"


def test_an_expired_shutdown_still_declines_to_close() -> None:
    """AC-12's other half: the case the original `_worker is not None` guard existed for.

    An expired `Worker.shutdown` leaves the sink open because the drain thread may still be
    inside `emit`. The ownership form must not regress that into a close under a live writer.
    """

    class Wedged(CountingSink):
        def __init__(self) -> None:
            super().__init__("wedged")
            self.in_emit = threading.Event()
            self.release = threading.Event()

        def emit(self, batch: list[dict]) -> None:
            self.in_emit.set()
            self.release.wait(30.0)

    wedged = Wedged()
    log_foundry.configure(service="t", sink=wedged)
    log_foundry.info("orphan, arming the record")  # arms, and returns

    worker = worker_mod.Worker(wedged, batch_size=1, flush_interval=0.01)
    _lifecycle._state._worker = worker
    try:
        worker.submit([{"message": "wedges the drain thread"}])
        assert wedged.in_emit.wait(5.0)

        _lifecycle._shutdown_worker(timeout=0.2)  # expires with the thread inside emit

        assert wedged.closed == 0, "the drain thread may still be using it (SPEC-027 FR-004)"
        assert worker.health().stopped_reason == "ShutdownTimeout"
    finally:
        wedged.release.set()


# -- FR-003: the swapped-out close is bounded, abandonable, and granted the exit grace -------


def test_a_hanging_close_does_not_hold_configure_past_the_budget(monkeypatch) -> None:
    """AC-1. Gap kept wide: a 30 s close against a 1 s budget."""
    monkeypatch.setattr(worker_mod, "DEFAULT_SWAP_TIMEOUT", 1.0)
    hung, new = SlowCloseSink("hung"), CountingSink("new")
    log_foundry.configure(service="t", sink=hung)
    log_foundry.info("to hung")

    try:
        start = time.monotonic()
        log_foundry.configure(sink=new)
        elapsed = time.monotonic() - start

        assert elapsed < 10.0, f"configure() waited {elapsed:.2f}s on a close it must abandon"
        assert hung.closed == 0, "and the close is genuinely still running"
    finally:
        hung.release.set()


def test_an_expired_close_join_moves_no_counter_and_writes_no_line(capsys, monkeypatch) -> None:
    """AC-2 / FR-006 AC-1. A slow close and a stuck one are indistinguishable at that moment."""
    monkeypatch.setattr(worker_mod, "DEFAULT_SWAP_TIMEOUT", 0.2)
    hung, new = SlowCloseSink("hung"), CountingSink("new")
    log_foundry.configure(service="t", sink=hung)
    log_foundry.info("to hung")
    capsys.readouterr()

    try:
        log_foundry.configure(sink=new)

        health = log_foundry.health()
        assert health.closing_sinks == 1, "the scenario really occurred: a close is outstanding"
        assert health.incomplete_swaps == 0, "an expired close join is not an unconfirmed drain"
        assert health.failed_batches == 0
        assert capsys.readouterr().err == "", "and nothing is announced"
    finally:
        hung.release.set()


def test_closing_sinks_is_reported_with_no_worker(monkeypatch) -> None:
    """AC-3. The gauge must be reachable on a path where every other Health field is a zero."""
    monkeypatch.setattr(worker_mod, "DEFAULT_SWAP_TIMEOUT", 0.2)
    hung, new = SlowCloseSink("hung"), CountingSink("new")
    log_foundry.configure(service="t", sink=hung)
    log_foundry.info("to hung")

    assert _lifecycle._state._worker is None, "no worker anywhere in this process"
    assert log_foundry.health().closing_sinks == 0, "nothing is closing yet"

    try:
        log_foundry.configure(sink=new)
        assert log_foundry.health().closing_sinks == 1, "the hung close is visible"
    finally:
        hung.release.set()

    assert _eventually(lambda: log_foundry.health().closing_sinks == 0), "and it falls again"


def test_shutdown_grants_the_grace_to_an_outstanding_orphan_closer(monkeypatch) -> None:
    """AC-4. A close that is slow but succeeding must not be killed at interpreter exit."""
    monkeypatch.setattr(worker_mod, "DEFAULT_SWAP_TIMEOUT", 0.1)
    slow, new = SlowCloseSink("slow"), CountingSink("new")
    log_foundry.configure(service="t", sink=slow)
    log_foundry.info("to slow")

    log_foundry.configure(sink=new)
    assert slow.in_close.wait(5.0)
    assert slow.closed == 0, "abandoned by the swap"

    threading.Timer(0.2, slow.release.set).start()
    log_foundry.shutdown(timeout=5.0)

    assert slow.closed == 1, "the grace let it finish"


def test_the_grace_runs_when_nothing_is_armed_and_on_a_second_shutdown(monkeypatch) -> None:
    """AC-5. Placed inside `_close_orphan_sink` it would be skipped in exactly these cases."""
    monkeypatch.setattr(worker_mod, "DEFAULT_SWAP_TIMEOUT", 0.1)
    slow, new = SlowCloseSink("slow"), CountingSink("new")
    log_foundry.configure(service="t", sink=slow)
    log_foundry.info("to slow")
    log_foundry.configure(sink=new)
    assert slow.in_close.wait(5.0)

    log_foundry.shutdown(timeout=0.05)  # first call: expires, closes `new`, grants ~nothing
    assert new.closed == 1

    # Nothing is armed now, and this is the idempotent second call — the `atexit` one.
    threading.Timer(0.2, slow.release.set).start()
    log_foundry.shutdown(timeout=5.0)

    assert slow.closed == 1, "the grace is granted with nothing armed and on a repeat call"


def test_the_grace_runs_after_the_live_sinks_own_close(monkeypatch) -> None:
    """AC-6. Order pinned, not just the outcome: it is what holds if the process is killed."""
    monkeypatch.setattr(worker_mod, "DEFAULT_SWAP_TIMEOUT", 0.1)
    order: list[str] = []
    slow, live = SlowCloseSink("slow"), CountingSink("live")

    def note_live_close() -> None:
        order.append("live")

    live.close = note_live_close  # type: ignore[method-assign]

    real_join = lifecycle._CloseRegistry.wait_graced

    def note_the_graced_join(self, op, closes):
        if closes is None:
            order.append("grace")
        return real_join(self, op, closes)

    monkeypatch.setattr(lifecycle._CloseRegistry, "wait_graced", note_the_graced_join)

    log_foundry.configure(service="t", sink=slow)
    log_foundry.info("to slow")
    log_foundry.configure(sink=live)
    assert slow.in_close.wait(5.0)
    log_foundry.info("to live")

    slow.release.set()
    log_foundry.shutdown(timeout=5.0)

    assert order == ["live", "grace"], f"the live sink closes first — got {order}"


def test_the_live_orphan_sinks_close_stays_inline_and_unbounded() -> None:
    """AC-7. Unchanged from SPEC-031 FR-006, and asserted so a refactor cannot move it."""
    closed_on: list[str] = []

    class RecordingClose(SlowCloseSink):
        def close(self) -> None:
            closed_on.append(threading.current_thread().name)
            super().close()

    slow = RecordingClose("live")
    log_foundry.configure(service="t", sink=slow)
    log_foundry.info("to it")

    caller = threading.current_thread().name
    # The clock starts BEFORE the timer, and the order is the assertion. Started first, the
    # timer's 0.4 s runs on a clock that begins earlier than the measured one, so anything
    # between the two lines -- a GIL handoff, an OS preemption, `Thread.start()` itself -- is
    # subtracted from `elapsed` and never enters the window `elapsed >= 0.4` claims to clear.
    # Both matrix legs failed that way on a loaded runner at 0.390 s and 0.397 s while passing
    # everywhere else. `release_after_clock` reads the clock and only then arms the timer, so the
    # release cannot fire before `began + 0.4`, whatever the machine does in between.
    with release_after_clock(0.4, slow.release.set) as watch:
        log_foundry.shutdown(timeout=5.0)
    elapsed = watch.elapsed

    assert slow.closed == 1, "shutdown waited for it rather than detaching it"
    assert elapsed >= 0.4, "it did not return before the close finished"
    # The thread is the observable. Elapsed time is not: routed through a detached `release`, the
    # exit grace joins a 0.4 s close and both assertions above still pass — measured.
    assert closed_on == [caller], (
        f"the live sink's close must run inline on the caller's thread, not detached — ran on "
        f"{closed_on}"
    )


def test_a_closer_that_cannot_start_leaves_the_sink_open_and_says_so(capsys, monkeypatch) -> None:
    """AC-8. No inline fallback — that would reintroduce the unbounded wait under pressure."""
    old, new = CountingSink("old"), CountingSink("new")
    log_foundry.configure(service="t", sink=old)
    log_foundry.info("to old")
    capsys.readouterr()

    def refuse(*a, **kw):
        raise RuntimeError("can't start a thread")

    monkeypatch.setattr(lifecycle.threading.Thread, "start", refuse)

    log_foundry.configure(sink=new)

    assert old.closed == 0, "left open rather than closed inline"
    assert _lifecycle._state._closes.owed == {id(new): new}, "and the record still re-points (AC-8)"
    err = capsys.readouterr().err
    assert "starting the thread that closes a swapped-out sink" in err
    assert log_foundry.health().incomplete_swaps == 0


# -- FR-004: an orphan-only process hands its sink the stop signal ---------------------------


def test_an_orphan_emit_gives_the_sink_a_stop_signal() -> None:
    """AC-1. `Worker._offer_stop_signal` is the only other caller, and there is no worker."""
    sink = CountingSink()
    log_foundry.configure(service="t", sink=sink)

    log_foundry.info("to it")

    assert isinstance(sink.log_foundry_stop_signal, threading.Event)
    assert not sink.log_foundry_stop_signal.is_set()


def test_shutdown_sets_the_orphan_stop_signal() -> None:
    """AC-2. A sink parked in a backoff must be released rather than serving it in full."""
    from log_foundry.sinks import _retry as retry

    sink = CountingSink()
    log_foundry.configure(service="t", sink=sink)
    log_foundry.info("to it")
    signal = sink.log_foundry_stop_signal
    assert signal is not None

    threading.Timer(0.1, log_foundry.shutdown).start()
    start = time.monotonic()
    retry.wait(30.0, signal)  # a backoff far longer than the shutdown it must be cut short by
    elapsed = time.monotonic() - start

    assert elapsed < 10.0, f"the backoff ran {elapsed:.2f}s of 30 s — shutdown did not cut it"
    assert signal.is_set()


def test_a_sink_without_the_attribute_is_unaffected() -> None:
    """AC-3."""

    class Bare:
        def __init__(self) -> None:
            self.held: list[dict] = []

        def emit(self, batch: list[dict]) -> None:
            self.held.extend(batch)

        def close(self) -> None: ...

    sink = Bare()
    log_foundry.configure(service="t", sink=sink)

    log_foundry.info("to it")

    assert not hasattr(sink, "log_foundry_stop_signal"), "nothing was invented on it"
    assert len(sink.held) == 1, "and the emit went through"


def test_a_sink_that_rejects_the_signal_loses_interruptibility_not_the_emit(capsys) -> None:
    """AC-3's error path, matching `Worker._offer_stop_signal`."""

    class Hostile:
        """A read-only ``log_foundry_stop_signal`` — the case `Worker._offer_stop_signal` also
        absorbs."""

        def __init__(self) -> None:
            self.held: list[dict] = []

        @property
        def log_foundry_stop_signal(self):
            return None

        def emit(self, batch: list[dict]) -> None:
            self.held.extend(batch)

        def close(self) -> None: ...

    sink = Hostile()
    log_foundry.configure(service="t", sink=sink)
    capsys.readouterr()

    log_foundry.info("to it")

    assert len(sink.held) == 1, "the emit still happened"
    assert "handing the sink its stop signal" in capsys.readouterr().err


def test_the_worker_keeps_its_own_signal_on_the_sink_it_owns() -> None:
    """AC-4. An orphan emit to the worker's sink assigns it nothing.

    Overwriting the sink's event would leave the drain thread serving a full backoff at
    shutdown. Since SPEC-098 the sink holds its own event, handed once at the worker's build,
    which every stop sets; the orphan emit finds it handed and leaves it alone.
    """
    sink = CountingSink()
    log_foundry.configure(service="t", sink=sink)

    @log_foundry.trace
    def work() -> None:
        pass

    work()
    worker = _lifecycle._state._worker
    assert worker is not None

    log_foundry.info("an orphan emit against the sink the worker owns")

    own = _lifecycle._state._signals[id(sink)][1]
    assert sink.log_foundry_stop_signal is own, "the sink's own event, handed once"
    assert own is not worker._stop


def test_a_sink_adopted_after_a_retired_worker_still_gets_a_signal() -> None:
    """AC-4's second half: skipping on a worker merely existing leaves this one uninterruptible."""
    old, new = CountingSink("old"), CountingSink("new")
    log_foundry.configure(service="t", sink=old)

    @log_foundry.trace
    def work() -> None:
        pass

    work()
    log_foundry.shutdown()
    log_foundry.configure(sink=new)
    log_foundry.info("to the newly adopted sink")

    worker = _lifecycle._state._worker
    assert worker is not None and worker.sink is old, "the retired worker never swapped"
    assert isinstance(new.log_foundry_stop_signal, threading.Event), (
        "yet the live sink has a signal"
    )
    assert not new.log_foundry_stop_signal.is_set(), "and an unset one"


@pytest.mark.parametrize("case", ["newly-configured", "reconfigured", "logged-again"])
def test_a_sink_emitted_to_after_shutdown_still_backs_off(case: str) -> None:
    """AC-6: a newly configured sink backs off; the late log and a refused hand-back do not.

    ``newly-configured``: a sink configured after the ``shutdown()`` gets its own event, unset,
    and backs off. ``reconfigured``: the sink the shutdown set and closed, handed to
    ``configure()`` again, is refused since SPEC-112 FR-001, so its event is not cleared and the
    next log, to the sink the config still names, finds it set, as ``logged-again`` does. A
    reinstall that clears is held where the sink was not closed
    (``tests/test_stable_stop_signal.py``).
    ``logged-again``: the same sink logged to after the shutdown with no ``configure()`` between
    keeps its own event, which the shutdown set, so its wait collapses. That case is struck from
    SPEC-033 FR-004 AC-6 by SPEC-098, Andrew's call of 2026-11-16, for the cost FR-002 records.
    Each row asserts what ``Event.wait`` returned: ``False`` after a wait that ran out, ``True``
    for one a set event ended at once.
    """
    same = CountingSink("same")
    log_foundry.configure(service="t", sink=same)
    log_foundry.info("before")
    log_foundry.shutdown()

    sink = same
    if case == "newly-configured":
        sink = CountingSink("fresh")
        log_foundry.configure(sink=sink)
    elif case == "reconfigured":
        with pytest.raises(ValueError, match="already been closed by the library"):
            log_foundry.configure(sink=same)
    log_foundry.info("after shutdown")

    signal = sink.log_foundry_stop_signal
    assert isinstance(signal, threading.Event), f"{case}: a signal"
    assert signal is _lifecycle._state._signals[id(sink)][1], f"{case}: its own"
    start = time.monotonic()
    returned = signal.wait(0.3)
    waited = time.monotonic() - start
    if case in ("logged-again", "reconfigured"):
        assert returned is True, f"{case}: the late log's wait collapses, the event being set"
    else:
        assert returned is False and waited >= 0.25, f"{case}: still backs off"


def test_the_swapped_in_sink_is_offered_a_signal_without_waiting_for_an_emit() -> None:
    """AC-7."""
    old, new = CountingSink("old"), CountingSink("new")
    log_foundry.configure(service="t", sink=old)
    log_foundry.info("to old")

    log_foundry.configure(sink=new)

    assert isinstance(new.log_foundry_stop_signal, threading.Event)


# -- FR-006: incomplete_swaps keeps its worker-only meaning ----------------------------------


def test_the_worker_still_records_its_own_unconfirmed_drain() -> None:
    """AC-3. The exemption: this spec must not be read as forbidding the worker's own count."""

    class Wedged(CountingSink):
        def __init__(self) -> None:
            super().__init__("wedged")
            self.in_emit = threading.Event()
            self.release = threading.Event()

        def emit(self, batch: list[dict]) -> None:
            self.in_emit.set()
            self.release.wait(30.0)

    wedged, new = Wedged(), CountingSink("new")
    worker = worker_mod.Worker(wedged, batch_size=1, flush_interval=0.01)
    install_worker(worker)
    try:
        worker.submit([{"message": "wedges the drain"}])
        assert wedged.in_emit.wait(5.0)

        log_foundry.configure(sink=new, service="t")

        assert worker.health().incomplete_swaps == 1, "the worker's drain genuinely failed"
    finally:
        wedged.release.set()


def test_health_gains_no_field() -> None:
    """~~SPEC-033 FR-006 AC-5: no field is added to `Health`.~~ — **superseded by SPEC-036 FR-003.**

    The name of this function is the superseded claim and is kept deliberately, struck here
    rather than renamed (SPEC-021: a superseded decision is marked in place, never deleted).
    SPEC-033's AC and SPEC-036 FR-003 AC-10 both refer to it by name, and a rename would send
    both nowhere while the claim it encodes went unrecorded.

    What SPEC-033 settled was that *its own* finding needed no new field — the orphan-path sink
    handoff reports through `incomplete_swaps`, which describes the worker's drain. SPEC-036
    FR-003 is a different finding on the same path: the synchronous emit's own loss, which no
    existing field can carry, since every one of them describes a worker and this path has none.

    ~~rewritten for the frozen dataclass (SPEC-034 FR-008 AC-2b) … it read `Health._fields`~~ —
    that rewrite stands, and is why this is a two-name append rather than an index proof. The
    property pinned is still about *names*, never positions.
    """
    assert [f.name for f in dataclasses.fields(worker_mod.Health)] == [
        "queued",
        "dropped",
        "failed_batches",
        "stopped_reason",
        "sink",
        "retired",
        "submitted_after_shutdown",
        "incomplete_swaps",
        "closing_sinks",
        "inherited_sink",
        "orphan_lost",
        "in_span_lost",
        "events",
    ]


# -- fresh-context review of PR #125: the ownership rule applies to the swap too --------------


def test_a_swap_after_a_retired_worker_hands_off_on_the_orphan_path() -> None:
    """A worker that has retired owns nothing further, so it cannot own the handoff either.

    `Worker.swap_sink` returns early once `_shutdown_done`, so routing the swap to it because a
    worker *exists* means nothing happens at all. Measured before the fix: B unclosed, its event
    undelivered, `retired=True incomplete_swaps=0 closing_sinks=0 failed_batches=0` — the failure
    shape this spec exists to close, reached by the spec's own fix.
    """
    a, b, c = CountingSink("a"), CountingSink("b"), CountingSink("c")
    log_foundry.configure(service="t", sink=a)

    @log_foundry.trace
    def work() -> None:
        pass

    work()
    log_foundry.shutdown()
    assert a.closed == 1

    log_foundry.configure(sink=b)
    log_foundry.info("to b")
    log_foundry.configure(sink=c)  # the swap a retired worker cannot perform
    log_foundry.info("to c")
    _lifecycle._shutdown_worker()

    assert (a.closed, b.closed, c.closed) == (1, 1, 1), "each closed exactly once"
    assert b.delivered, "and b's held event was delivered by its close"


def test_a_sink_a_retired_worker_holds_keeps_its_set_event_and_is_refused_again() -> None:
    """A sink a retired worker holds keeps its set event; handing it back is refused (SPEC-112).

    Before SPEC-098 the next orphan log handed such a sink a fresh unset event, since the
    retired worker's ``_stop`` is set forever. Now the sink holds its own event, which the
    shutdown set: an orphan log after the shutdown, with no ``configure()`` between, finds it set
    and its wait collapses (FR-002's accepted cost). Handing the sink to ``configure()`` again,
    which cleared the event before SPEC-112, is refused now (FR-001): the shutdown closed the sink.
    The refusal changes nothing, so the event stays set. Each step asserts what ``Event.wait``
    returned.
    """
    sink = CountingSink()
    log_foundry.configure(service="t", sink=sink)

    @log_foundry.trace
    def work() -> None:
        pass

    work()
    worker = _lifecycle._state._worker
    assert worker is not None and worker.sink is sink
    log_foundry.shutdown()
    assert worker._stop.is_set(), "the worker's own event is set and can never be cleared"

    log_foundry.info("still logging, against the sink the retired worker holds")

    signal = sink.log_foundry_stop_signal
    assert signal is not None and signal is _lifecycle._state._signals[id(sink)][1]
    assert signal.wait(0.3) is True, "the late log finds its own event set"
    with pytest.raises(ValueError, match="already been closed by the library"):
        log_foundry.configure(sink=sink)
    assert sink.log_foundry_stop_signal is signal, "the refusal handed nothing"
    assert signal.is_set(), "and cleared nothing"


def test_the_worker_path_grants_the_closer_grace_exactly_once(monkeypatch) -> None:
    """Joining a swapped-out close a second time charges a second full grace (SPEC-078 FR-002).

    Re-expressed on the counting hook. Counting calls to ``join_closers`` missed the defect the
    name promised to catch: the bystander wait inside ``_close_owed`` computed its own grace, and
    that second grace was not a call to ``join_closers``. The shutdown here has the swapped-out
    close as a bystander entry, so it must write its one ``grace_end`` exactly once.
    """
    from conftest import count_grace_writes

    monkeypatch.setattr(lifecycle, "DEFAULT_CLOSER_GRACE", 0.2)
    monkeypatch.setattr(worker_mod, "DEFAULT_SWAP_TIMEOUT", 0.1)
    writes = count_grace_writes(monkeypatch)

    hung, live = SlowCloseSink("hung"), CountingSink("live")
    worker = worker_mod.Worker(hung, batch_size=1000, flush_interval=100.0)
    install_worker(worker)
    try:
        log_foundry.configure(service="t", sink=live)  # worker swap; the close hangs
        assert hung.in_close.wait(5.0)

        _lifecycle._shutdown_worker(timeout=30.0)

        # The count is the property. Timing it would need a budget between one grace and two,
        # which on a loaded runner is a coin flip — and the grace is deliberately short.
        assert list(writes.values()) == [1], (
            f"the grace is fixed once per exit, by whoever owns the call — got {writes}"
        )
    finally:
        hung.release.set()


# -- FR-005: the roster is process-global, which is the whole point of the module -------------


def test_a_closer_started_before_the_worker_is_still_counted_after_one_exists(monkeypatch) -> None:
    """AC-1. A per-worker roster makes this closer invisible the moment a worker is built."""
    monkeypatch.setattr(worker_mod, "DEFAULT_SWAP_TIMEOUT", 0.2)
    hung, new = SlowCloseSink("hung"), CountingSink("new")
    log_foundry.configure(service="t", sink=hung)
    log_foundry.info("to hung")

    try:
        log_foundry.configure(sink=new)  # closer starts with no worker in the process
        assert log_foundry.health().closing_sinks == 1

        @log_foundry.trace
        def work() -> None:
            pass

        work()  # a worker now exists and health() comes from it

        assert _lifecycle._state._worker is not None
        assert log_foundry.health().closing_sinks == 1, "still counted through the worker"
    finally:
        hung.release.set()


def test_shutdown_joins_a_closer_started_before_the_worker_existed(monkeypatch) -> None:
    """AC-2. One shared grace over both paths, or this close is killed at interpreter exit."""
    monkeypatch.setattr(worker_mod, "DEFAULT_SWAP_TIMEOUT", 0.1)
    slow, new = SlowCloseSink("slow"), CountingSink("new")
    log_foundry.configure(service="t", sink=slow)
    log_foundry.info("to slow")
    log_foundry.configure(sink=new)  # closer starts on the orphan path
    assert slow.in_close.wait(5.0)

    @log_foundry.trace
    def work() -> None:
        pass

    work()  # ...and a worker takes over shutdown from here

    threading.Timer(0.2, slow.release.set).start()
    log_foundry.shutdown(timeout=5.0)

    assert slow.closed == 1, "the worker's shutdown granted the orphan closer its grace"


def test_lifecycle_imports_nothing_that_could_cycle() -> None:
    """AC-3. It is imported by `worker`, `decorator`, `config` and five sinks, so it stays a leaf.

    SPEC-042 added the last six of those importers, which makes the property this asserts more
    load-bearing than when it was written, not less.
    """
    import ast
    import pathlib

    from log_foundry import _diag as diag
    from log_foundry import _fork as fork_mod
    from log_foundry import _sink_arg as sink_arg
    from log_foundry.sinks import base as sink_base

    source = pathlib.Path(lifecycle.__file__).read_text()
    tree = ast.parse(source)

    def package_modules(body) -> set[str]:
        """Every `log_foundry.*` module a body imports, by any of the three syntaxes.

        `node.module` alone is not enough: `import log_foundry.worker` is an `ast.Import` and
        never appears there at all, and `from log_foundry import worker` puts the module in the
        *alias* — both forms a real regression would take, since that is the style `decorator`
        and `worker` themselves use for `_lifecycle`.
        """
        found: set[str] = set()
        for node in body:
            if isinstance(node, ast.Import):
                found |= {a.name for a in node.names if a.name.startswith("log_foundry")}
            elif isinstance(node, ast.ImportFrom) and (node.module or "").startswith("log_foundry"):
                found |= {f"{node.module}.{a.name}" for a in node.names}
        return found

    # SPEC-042 widened this from `{_diag}` to three, and both additions are deliberate.
    # `_fork` is the second arrow FR-001 states outright: the ownership record owns the walk
    # over a handed-over sink graph, and it reuses `_fork`'s descent predicates rather than
    # duplicating them. `sinks.base` was a runtime import while the walk asked
    # `isinstance(x, Sink)`; SPEC-079 FR-002 made that test `_fork._sink_shaped`, a static read,
    # so `Sink` went back to TYPE_CHECKING and the set narrowed to two. `_sink_arg` joined it
    # later in SPEC-079: a leaf importing only `_diag`, whose `unpatchable` the walk shares with
    # `require_sink`, so a slot holding a value `require_sink` would refuse is never recorded.
    allowed = {"log_foundry._diag", "log_foundry._fork", "log_foundry._sink_arg"}
    assert package_modules(tree.body) == allowed, (
        f"at runtime it may import only {sorted(allowed)}, got {package_modules(tree.body)}"
    )

    # The exact-set assertion above is the guard; this is why that set is safe. The property is
    # not "few imports" but "nothing that imports back", and it is checked rather than argued --
    # every module this one pulls in is read and must not name `_lifecycle`.
    for module in (diag, fork_mod, sink_base, sink_arg):
        imported = package_modules(ast.parse(pathlib.Path(module.__file__).read_text()).body)
        assert not any("_lifecycle" in name for name in imported), (
            f"{module.__name__} imports back into _lifecycle, which is the cycle this forbids"
        )

    # And the four that would certainly cycle are named, so a future edit that adds one fails
    # here with the reason rather than at import time with a traceback.
    assert not any(
        name.startswith(f"log_foundry.{module}")
        for name in package_modules(tree.body)
        for module in ("worker", "decorator", "config", "api")
    ), "these import `_lifecycle`; importing one back is a cycle"


def test_a_swap_does_not_close_a_sink_a_retired_worker_holds() -> None:
    """A shutdown discharges what it closed, so a later swap finds nothing of its to close.

    ~~The record survives a shutdown that declined to close, so the swap must decline too.~~ —
    struck (SPEC-021). SPEC-054 FR-003 discharges a sink from the record in the same critical
    section that decides its close, so after a `shutdown()` the record is empty rather than still
    naming the worker's sink — and the swap has nothing to get wrong. The observable the old
    shape needed a predicate for holds by construction: `A.closed == 2` is unreachable here.

    The other half is FR-002's arming rule: `configure(b)` with nothing owed arms nothing,
    because a configured sink nothing wrote to is never owed a close. `b` is armed by the first
    thing that delivers to it.
    """
    a, b = CountingSink("a"), CountingSink("b")
    log_foundry.configure(service="t", sink=a)

    @log_foundry.trace
    def work() -> None:
        pass

    work()
    log_foundry.info("orphan, arming the record at a")
    log_foundry.shutdown()
    assert a.closed == 1
    assert not _lifecycle._state._closes.owed, "the shutdown discharged what it closed"

    log_foundry.configure(sink=b)

    assert a.closed == 1, "the worker already closed it; the swap must not close it again"
    assert not _lifecycle._state._closes.owed, (
        "and nothing is armed: a configured sink nothing wrote to is never owed a close"
    )

    log_foundry.info("the first thing that delivers to b")
    assert _lifecycle._state._closes.owed.get(id(b)) is b, "which is what arms it"


def test_a_swap_does_not_close_a_sink_an_expired_shutdown_left_open() -> None:
    """The same guard, in the case that makes it matter rather than merely tidy.

    An expired `Worker.shutdown` leaves the sink open *because the drain thread may still be
    inside its `emit`* (SPEC-027 FR-004). Closing it from the swap is a close under a live
    writer — the outcome `sinks/base.py` and SPEC-028 exist to prevent.
    """

    class Wedged(CountingSink):
        def __init__(self) -> None:
            super().__init__("wedged")
            self.in_emit = threading.Event()
            self.release = threading.Event()
            self.closed_while_emitting = False

        def emit(self, batch: list[dict]) -> None:
            self.in_emit.set()
            self.release.wait(30.0)

        def close(self) -> None:
            self.closed_while_emitting = self.in_emit.is_set() and not self.release.is_set()
            super().close()

    wedged, new = Wedged(), CountingSink("new")
    log_foundry.configure(service="t", sink=wedged)
    log_foundry.info("orphan, arming the record")

    worker = worker_mod.Worker(wedged, batch_size=1, flush_interval=0.01)
    install_worker(worker)
    try:
        worker.submit([{"message": "wedges the drain thread"}])
        assert wedged.in_emit.wait(5.0)
        _lifecycle._shutdown_worker(timeout=0.2)
        assert wedged.closed == 0, "the expired shutdown left it open, as it must"

        log_foundry.configure(sink=new)

        assert wedged.closed == 0, "and the swap must not close it while the drain is inside emit"
        assert not wedged.closed_while_emitting
    finally:
        wedged.release.set()


def test_an_emit_preempted_across_a_swap_re_arms_the_closed_sink_and_owes_it_a_close(
    monkeypatch,
) -> None:
    """SPEC-054 FR-002 retires the latch this defended, and the second close becomes correct.

    ~~One that resolved the old sink and resumes after the swap has closed it must find it
    latched and decline, or it re-arms a closed sink and the exit close makes that two.~~ —
    struck (SPEC-021). An orphan emit resolves its sink and *then* records it, so one that
    resolved the old sink and resumes after the swap closed it **lands on that sink**. The event
    is delivered, so the sink is owed a close for it (SPEC-045 FR-002), and the exit performs it.

    The window is a few instructions wide, so it is injected — the technique SPEC-028 uses for
    races that need one.
    """
    from log_foundry import api

    old, new = CountingSink("old"), CountingSink("new")
    log_foundry.configure(service="t", sink=old)
    log_foundry.info("arms the record at old")

    resolved, resume = threading.Event(), threading.Event()

    def preempting_ensure_sink():
        resolved.set()
        assert resume.wait(10.0), "the swap completed"
        return old  # this caller resolved `old` before the swap and still holds it

    emitter = threading.Thread(target=lambda: log_foundry.info("in flight across the swap"))
    monkeypatch.setattr(api, "_ensure_sink", preempting_ensure_sink)
    emitter.start()
    try:
        assert resolved.wait(5.0), "the emitter is parked holding the old sink"

        log_foundry.configure(sink=new)
        assert old.closed == 1, "the swap closed it"
    finally:
        resume.set()
        emitter.join(15.0)

    assert _lifecycle._state._closes.owed.get(id(old)) is old, (
        "the stale emit landed on the old sink, so it is owed a close for it"
    )
    log_foundry.shutdown()
    assert old.closed == 2, "and the exit performs it"
    assert len(old.delivered) == 2, (
        f"one close per write-epoch: the second carried the stale emit — {old.delivered}"
    )
    assert new.closed == 1


# --------------------------------------------------------------------------- SPEC-054 FR-002


class _ReleasableCloseSink(CountingSink):
    """Blocks inside `close()` until released, and counts concurrent entries.

    The concurrency counter is the assertion FR-002 AC-5 asks for: two callers racing a re-armed
    sink must not both be inside `close()`, which a count of closes alone cannot distinguish from
    two closes that happened to be sequential.
    """

    def __init__(self, name: str = "releasable") -> None:
        super().__init__(name)
        self.in_close = threading.Event()
        self.may_finish = threading.Event()
        self.inside = 0
        self.most_inside = 0
        self._entry_lock = threading.Lock()

    def close(self) -> None:
        """Parks until released, recording how many callers were inside at once."""
        with self._entry_lock:
            self.inside += 1
            self.most_inside = max(self.most_inside, self.inside)
        self.in_close.set()
        self.may_finish.wait(30.0)
        with self._entry_lock:
            self.inside -= 1
        super().close()


def _race_two_shutdowns_over_a_re_armed_sink(
    sink: _ReleasableCloseSink,
) -> tuple[threading.Thread, threading.Thread]:
    """Starts a shutdown that parks inside the close, re-arms the sink, and races a second one.

    The shape FR-002 AC-5 names: the first caller is inside `close()`, an `info()` outside a span
    lands on the sink and re-arms it, and a second `shutdown()` finds it held by the first
    caller's registration.

    Args:
      sink: The sink both callers race over.

    Returns:
      The first caller's thread and the second's, both started.

    Raises:
      None.
    """
    log_foundry.configure(service="t", sink=sink)
    log_foundry.info("arms the record")

    first = threading.Thread(target=lambda: log_foundry.shutdown(timeout=30.0), daemon=True)
    first.start()
    assert sink.in_close.wait(5.0), "the premise: the first caller is inside close()"

    log_foundry.info("lands on the sink the first caller is closing")
    assert _lifecycle._state._closes.owed.get(id(sink)) is sink, "the premise: the emit re-armed it"

    second = threading.Thread(target=lambda: log_foundry.shutdown(timeout=30.0), daemon=True)
    second.start()
    return first, second


def test_a_close_released_inside_the_grace_is_performed_by_the_second_caller() -> None:
    """FR-002 AC-5, first branch. The bystander waits, then takes what its wait released.

    Two `shutdown()` calls race while an `info()` outside a span lands on the sink the first is
    closing. The second finds it `held` — a close is registered against it — so it takes nothing,
    waits `closer_grace`, and its **second pass** closes the re-armed sink once the first caller
    has let go. `close()` is never entered on two threads at once, which the sink counts.
    """
    sink = _ReleasableCloseSink()
    first, second = _race_two_shutdowns_over_a_re_armed_sink(sink)

    time.sleep(0.2)  # inside the grace, so the second caller is still waiting
    sink.may_finish.set()
    first.join(30.0)
    second.join(30.0)

    assert not first.is_alive() and not second.is_alive(), "both callers returned"
    assert sink.most_inside == 1, (
        f"close() was entered on {sink.most_inside} threads at once, which SPEC-045's rule "
        "forbids however many closes are owed"
    )
    assert sink.closed == 2, (
        f"the second caller performed the re-armed sink's next close after its wait — got "
        f"{sink.closed}"
    )
    assert len(sink.delivered) == 2, (
        f"and it carried the event that re-armed it, which is one close per write-epoch: "
        f"{sink.delivered}"
    )


def test_a_close_held_past_the_grace_leaves_the_sink_for_a_later_shutdown() -> None:
    """FR-002 AC-5, second branch. The bystander gives up, and the record keeps the sink.

    Same race, with the first caller's close held past `closer_grace`. The second caller's wait
    expires, its second pass finds the sink still held, and it returns leaving the sink **in the
    record** — so a later `shutdown()` closes it rather than nobody doing so. That is the tail
    SPEC-050 FR-002's bystander already accepts at `atexit`.

    The grace is shortened rather than the close lengthened, so this costs a fraction of a second
    instead of the full 2 s cap.
    """
    grace = 0.3
    original = _lifecycle.DEFAULT_CLOSER_GRACE
    _lifecycle.DEFAULT_CLOSER_GRACE = grace
    try:
        sink = _ReleasableCloseSink()
        first, second = _race_two_shutdowns_over_a_re_armed_sink(sink)

        second.join(10.0)
        assert not second.is_alive(), (
            "the second caller returned rather than waiting out the first caller's close"
        )
        assert sink.closed == 0, "the premise: the first caller's close has not finished"
        assert _lifecycle._state._closes.owed.get(id(sink)) is sink, (
            "so the sink is still in the record, for a later shutdown to close"
        )

        sink.may_finish.set()
        first.join(30.0)
        assert sink.closed == 1, "the first caller's close completed"

        log_foundry.shutdown(timeout=5.0)
        assert sink.closed == 2, "and a later shutdown performs the close the record was holding"
        assert sink.most_inside == 1, "never two callers inside close() at once"
    finally:
        _lifecycle.DEFAULT_CLOSER_GRACE = original
