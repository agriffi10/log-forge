"""SPEC-116 FR-001 and FR-002: the orphan path's inside-emit mark, and the take that reads it.

A log outside any span delivers on the caller's own thread, and a ``shutdown()`` or a sink change
on another thread used to take the sink and close it while that delivery was still inside it
(§12's late write, #22). Each such delivery, and each sink flush ``flush()`` makes on the caller's
thread, now marks the sink on its own thread, and every take reads the marks again after it has
withdrawn a sink, putting a marked one back.

The forced-order tests stand a racer at each side of the withdrawal by wrapping
``_CloseRegistry.take``, and park the racer after its real owed check until a close has entered
or a second has passed (the plan review's S5), so a take that closed the sink under the write
would be seen doing it.
"""

from __future__ import annotations

import json
import subprocess
import sys
import textwrap
import threading
import time
from typing import TYPE_CHECKING, Any

import pytest

import log_foundry
from log_foundry import _lifecycle, api
from log_foundry.sinks.multi import MultiSink

if TYPE_CHECKING:
    import pathlib
    from collections.abc import Callable

GATE = 5.0
"""Seconds any wait for a racer's progress may take before the test fails instead of hanging."""


class Probe:
    """A sink that counts its writes, records the write count at each close and sees an overlap.

    ``closed_inside_unowed`` counts a close that entered while a write was inside and the sink was
    not owed again: an overlap no second close follows. An overlap with the sink owed again is the
    SPEC-030/045 race of a late writer that missed the owed record, which a second close answers.

    ``on_emit`` and ``on_flush`` run the test's code inside the sink's own ``emit`` or ``flush``.
    ``order`` is a list shared between sinks, into which each close appends its name.
    """

    def __init__(self, name: str = "A", order: list[str] | None = None) -> None:
        self.name = name
        self.order = order if order is not None else []
        self.writes = 0
        self.flushes = 0
        self.closes: list[int] = []
        self.flushed_after_close = 0
        self.inside = 0
        self.closed_inside = 0
        self.closed_inside_unowed = 0
        self.close_entered = threading.Event()
        self.on_emit: Callable[[Probe], None] | None = None
        self.on_flush: Callable[[Probe], None] | None = None
        self._lock = threading.Lock()

    def emit(self, batch: list[dict[str, object]]) -> None:
        """Counts the write, after running the test's hook inside the call."""
        with self._lock:
            self.inside += 1
        try:
            hook = self.on_emit
            if hook is not None:
                hook(self)
            with self._lock:
                self.writes += 1
        finally:
            with self._lock:
                self.inside -= 1

    def flush(self) -> None:
        """Counts the flush, and whether it came after a close, after the test's hook."""
        hook = self.on_flush
        if hook is not None:
            hook(self)
        with self._lock:
            self.flushes += 1
            if self.closes:
                self.flushed_after_close += 1

    def close(self) -> None:
        """Records the write count the close entered at, and whether a write was inside."""
        with self._lock:
            if self.inside:
                self.closed_inside += 1
                if not _lifecycle.owes_close(self):
                    self.closed_inside_unowed += 1
            self.closes.append(self.writes)
            self.order.append(self.name)
        self.close_entered.set()

    def __repr__(self) -> str:
        """Names the sink and its counts."""
        return (
            f"<{self.name} writes={self.writes} closes={self.closes} "
            f"closed_inside={self.closed_inside} flushes={self.flushes}>"
        )


class OrderedMulti(MultiSink):
    """A ``MultiSink`` whose close records when it starts, into the shared order list."""

    def __init__(self, *members: Any, order: list[str]) -> None:
        super().__init__(*members)
        self._order = order
        self.close_entered = threading.Event()

    def close(self) -> None:
        """Records the wrapper's close, then closes its members."""
        self._order.append("W")
        self.close_entered.set()
        super().close()


def _until(predicate: Callable[[], bool], timeout: float = GATE) -> bool:
    """Polls a predicate until it holds or the timeout passes."""
    end = time.monotonic() + timeout
    while time.monotonic() < end:
        if predicate():
            return True
        time.sleep(0.002)
    return predicate()


def _marked(sink: object) -> bool:
    """Whether any thread's mark names the sink right now."""
    return any(
        mark.sink is sink for marks in tuple(_lifecycle._state._inside.items()) for mark in marks[1]
    )


def _own_marks() -> tuple[_lifecycle._Mark, ...]:
    """The calling thread's marks."""
    return _lifecycle._state._inside.get(threading.get_ident(), ())


# -- FR-001: the mark -------------------------------------------------------------------------


@pytest.mark.parametrize("ending", ["returns", "raises", "interrupt"])
def test_an_orphan_emit_is_marked_on_its_own_thread_and_cleared(ending: str) -> None:
    """FR-001 AC-1: one mark naming the sink while ``emit`` runs, none after, however it ends."""
    sink = Probe()
    seen: list[tuple[_lifecycle._Mark, ...]] = []

    def inside(probe: Probe) -> None:
        seen.append(_own_marks())
        if ending == "raises":
            raise RuntimeError("the sink failed")
        if ending == "interrupt":
            raise KeyboardInterrupt

    sink.on_emit = inside
    log_foundry.configure(service="mark", sink=sink)
    if ending == "interrupt":
        with pytest.raises(KeyboardInterrupt):
            log_foundry.info("marked")
    else:
        log_foundry.info("marked")
    assert len(seen) == 1 and len(seen[0]) == 1, seen
    assert seen[0][0].sink is sink
    assert threading.get_ident() not in _lifecycle._state._inside


def test_a_sink_flush_under_flush_is_marked() -> None:
    """FR-001 AC-2: a sink's own ``flush()`` under ``log_foundry.flush()`` runs inside its mark."""
    sink = Probe()
    seen: list[tuple[_lifecycle._Mark, ...]] = []
    sink.on_flush = lambda probe: seen.append(_own_marks())
    log_foundry.configure(service="mark", sink=sink)
    log_foundry.info("arms it")
    assert log_foundry.flush()
    assert len(seen) == 1 and [mark.sink for mark in seen[0]] == [sink], seen
    assert threading.get_ident() not in _lifecycle._state._inside


def test_a_wrapper_over_note_orphan_emit_sees_the_mark(monkeypatch: pytest.MonkeyPatch) -> None:
    """FR-001 AC-3: the mark precedes the owed check, and a wrapper cannot leak it."""
    sink = Probe()
    real = api._note_orphan_emit
    seen: list[tuple[_lifecycle._Mark, ...]] = []

    def wrapper(target: Any) -> None:
        seen.append(_own_marks())
        real(target)

    monkeypatch.setattr(api, "_note_orphan_emit", wrapper)
    log_foundry.configure(service="mark", sink=sink)
    log_foundry.info("through the wrapper")
    assert [mark.sink for mark in seen[0]] == [sink], seen
    assert threading.get_ident() not in _lifecycle._state._inside
    monkeypatch.setattr(api, "_note_orphan_emit", lambda target: None)
    log_foundry.info("a wrapper that does nothing")
    assert threading.get_ident() not in _lifecycle._state._inside
    monkeypatch.undo()


def test_a_nested_orphan_log_to_the_same_sink_has_two_distinct_marks() -> None:
    """FR-001 AC-4: an ``emit`` that logs once outside a span to its own sink nests two marks."""
    sink = Probe()
    inner: list[tuple[_lifecycle._Mark, ...]] = []
    after_inner: list[tuple[_lifecycle._Mark, ...]] = []
    depth = [0]

    def nested(probe: Probe) -> None:
        depth[0] += 1
        if depth[0] == 1:
            log_foundry.info("inner")
            after_inner.append(_own_marks())
        else:
            inner.append(_own_marks())

    sink.on_emit = nested
    log_foundry.configure(service="mark", sink=sink)
    log_foundry.info("outer")
    assert len(inner[0]) == 2 and all(mark.sink is sink for mark in inner[0]), inner
    assert inner[0][0] is not inner[0][1]
    assert len(after_inner[0]) == 1 and after_inner[0][0] is inner[0][0]
    assert threading.get_ident() not in _lifecycle._state._inside


def test_leave_orphan_tolerates_a_missing_key_or_entry() -> None:
    """FR-001 AC-5: a mark whose key, or whose entry, is already gone returns quietly."""
    sink = Probe()
    gone_key = _lifecycle._enter_orphan(sink)  # type: ignore[arg-type]
    _lifecycle._state._inside.clear()
    assert _lifecycle._leave_orphan(gone_key) is None
    kept = _lifecycle._enter_orphan(sink)  # type: ignore[arg-type]
    stranger = _lifecycle._Mark(sink)  # type: ignore[arg-type]
    assert _lifecycle._leave_orphan(stranger) is None
    assert _own_marks() == (kept,)
    _lifecycle._leave_orphan(kept)
    assert threading.get_ident() not in _lifecycle._state._inside


_REENTRANT_CHILD = textwrap.dedent(
    """
    import inspect, queue, sys, threading
    import log_foundry
    from log_foundry import _lifecycle

    class S:
        def emit(self, batch):
            pass

        def close(self):
            pass

    log_foundry.configure(service="reentrant", sink=S())
    log_foundry.info("arms it")
    mode = sys.argv[1]
    if mode == "event":
        event = threading.Event()

        class EventWaker:
            def put(self, item):
                event.set()

        waiter = EventWaker()
        set_lines, set_start = inspect.getsourcelines(threading.Event.set)
        with_line = set_start + next(i for i, l in enumerate(set_lines) if "with self._cond" in l)
    else:
        waiter = queue.SimpleQueue()
        with_line = None
    _lifecycle._state._mark_waiters[1] = waiter
    leave_lines, leave_start = inspect.getsourcelines(_lifecycle._leave_orphan)
    wake_line = leave_start + next(i for i, l in enumerate(leave_lines) if ".put(None)" in l)
    leave_code = _lifecycle._leave_orphan.__code__
    set_code = threading.Event.set.__code__
    state = {"armed": False, "fired": False, "inner": 0}

    def fire():
        state["fired"] = True
        sys.settrace(None)
        log_foundry.info("inner, from the trace")
        state["inner"] += 1

    def tracer(frame, event, arg):
        if state["fired"]:
            return None
        if event == "line":
            if frame.f_code is set_code and with_line is not None and frame.f_lineno > with_line:
                fire()
                return None
            if frame.f_code is leave_code:
                if frame.f_lineno == wake_line:
                    state["armed"] = True
                elif state["armed"] and with_line is None:
                    fire()
                    return None
        return tracer

    sys.settrace(tracer)
    log_foundry.info("outer")
    sys.settrace(None)
    print(f"fired={state['fired']} inner={state['inner']}", flush=True)
    """
)


@pytest.mark.parametrize(("mode", "bound"), [("queue", 10.0), ("event", 3.0)])
def test_the_mark_reenters_its_wake_up_without_hanging(
    mode: str, bound: float, tmp_path: pathlib.Path
) -> None:
    """FR-001 AC-7: a logging trace inside the wake-up re-enters it; an ``Event`` there hangs.

    A trace function on the logging thread stands in for a signal handler. With the shipped
    ``SimpleQueue`` wake-up, it fires at the first line event of ``_leave_orphan`` after the wake
    statement has run (a C ``put`` has no line inside it), logs outside any span, which re-enters
    ``_leave_orphan`` and wakes the same waiter, and the child exits 0 having run the inner log.
    With a Python waker that calls ``Event.set``, it fires inside ``set``'s ``with self._cond:``,
    the nested ``set`` waits on the lock its own thread holds, and the child is killed at its
    bound: the spec review's reproduction.
    """
    script = tmp_path / "reentrant_child.py"
    script.write_text(_REENTRANT_CHILD, encoding="utf-8")
    try:
        done = subprocess.run(  # noqa: S603
            [sys.executable, str(script), mode],
            capture_output=True,
            timeout=bound,
            check=False,
        )
    except subprocess.TimeoutExpired:
        assert mode == "event", "the reentrant SimpleQueue wake-up hung"
        return
    assert mode == "queue", f"the Event wake-up did not hang: {done.stdout!r} {done.stderr!r}"
    assert done.returncode == 0, done.stderr.decode(errors="replace")
    assert b"fired=True inner=1" in done.stdout, done.stdout


_FORK_CHILD = textwrap.dedent(
    """
    import gc, json, os, queue, sys, threading, time
    import log_foundry
    from log_foundry import _lifecycle

    out = sys.argv[1]
    in_b = threading.Event()
    release_b = threading.Event()
    report = {}

    class B:
        def emit(self, batch):
            if threading.current_thread().name == "U":
                in_b.set()
                release_b.wait(10)

        def close(self):
            pass

    class A:
        def emit(self, batch):
            if threading.current_thread() is threading.main_thread() and "pid" not in report:
                _lifecycle._state._mark_waiters[99] = queue.SimpleQueue()
                gc.collect()
                pid = os.fork()
                report["pid"] = pid
                if pid == 0:
                    report["inside"] = [
                        [ident == threading.get_ident(), [type(m.sink).__name__ for m in marks]]
                        for ident, marks in _lifecycle._state._inside.items()
                    ]
                    report["waiters"] = len(_lifecycle._state._mark_waiters)

        def close(self):
            pass

    b = B()
    log_foundry.configure(service="fork", sink=b)
    log_foundry.info("arms B")
    u = threading.Thread(target=log_foundry.info, args=("U parks in B",), name="U")
    u.start()
    assert in_b.wait(10)
    a = A()
    log_foundry.configure(sink=a)
    log_foundry.info("T forks inside A")
    if report["pid"] == 0:
        report["after"] = threading.get_ident() in _lifecycle._state._inside
        report["keys_after"] = len(_lifecycle._state._inside)
        with open(out, "w") as handle:
            json.dump(report, handle)
        os._exit(0)
    deadline = time.monotonic() + 10
    while time.monotonic() < deadline:
        done, status = os.waitpid(report["pid"], os.WNOHANG)
        if done:
            break
        time.sleep(0.01)
    else:
        os.kill(report["pid"], 9)
        os.waitpid(report["pid"], 0)
        status = -1
    _lifecycle._state._mark_waiters.clear()
    release_b.set()
    u.join(10)
    log_foundry.shutdown(timeout=5)
    print(f"status={status}", flush=True)
    """
)


def test_a_forked_child_keeps_only_its_own_threads_mark(tmp_path: pathlib.Path) -> None:
    """FR-001 AC-8: a child keeps the forking thread's mark naming A, and no other key or waiter.

    The parent forks on its main thread T from inside A's orphan ``emit`` while thread U is
    parked inside B's, with a ``SimpleQueue`` planted in the waiter table (the plan review's S1).
    """
    script = tmp_path / "fork_child.py"
    script.write_text(_FORK_CHILD, encoding="utf-8")
    out = tmp_path / "child.json"
    done = subprocess.run(  # noqa: S603
        [sys.executable, str(script), str(out)], capture_output=True, timeout=30, check=False
    )
    assert done.returncode == 0, done.stderr.decode(errors="replace")
    assert b"status=0" in done.stdout, (done.stdout, done.stderr)
    report = json.loads(out.read_text(encoding="utf-8"))
    assert report["inside"] == [[True, ["A"]]], report
    assert report["waiters"] == 0, report
    assert report["after"] is False and report["keys_after"] == 0, report


def test_the_fork_opt_out_and_the_inventory_name_both_records() -> None:
    """FR-001 AC-8: ``Runtime._FORK_SKIP`` names the marks and the waiter table."""
    assert "_inside" in _lifecycle.Runtime._FORK_SKIP
    assert "_mark_waiters" in _lifecycle.Runtime._FORK_SKIP


def test_a_take_reads_inside_while_another_thread_grows_it() -> None:
    """FR-001 AC-9: lock-free reads of the marks copy first, so a growing dict raises nothing.

    Eight threads enter and leave marks while the main thread reads them 1,000 times, with the
    switch interval cut so a read is preempted often; an iteration of the live dict there raises
    ``RuntimeError: dictionary changed size during iteration``.
    """
    sink = Probe()
    stop = threading.Event()
    errors: list[BaseException] = []

    def churn() -> None:
        try:
            while not stop.is_set():
                mark = _lifecycle._enter_orphan(sink)  # type: ignore[arg-type]
                _lifecycle._leave_orphan(mark)
        except BaseException as exc:
            errors.append(exc)

    threads = [threading.Thread(target=churn, name=f"churn-{n}") for n in range(8)]
    interval = sys.getswitchinterval()
    sys.setswitchinterval(1e-6)
    for thread in threads:
        thread.start()
    try:
        for _ in range(1000):
            _lifecycle._state.held(sink)  # type: ignore[arg-type]
            _lifecycle._state.marked_by(sink)  # type: ignore[arg-type]
    except RuntimeError as exc:
        errors.append(exc)
    finally:
        stop.set()
        sys.setswitchinterval(interval)
        for thread in threads:
            thread.join(GATE)
    assert not errors, errors


def test_the_mark_functions_name_the_excluded_window() -> None:
    """FR-001 AC-10: both docstrings name the leaked-mark window and what it costs."""
    for function in (_lifecycle._enter_orphan, _lifecycle._leave_orphan):
        doc = function.__doc__ or ""
        assert "A leaked mark, excluded." in doc, function
        assert "waits out its" in doc and "grace" in doc, function


# -- FR-001 (S2): the flush twin's order -------------------------------------------------------


def test_a_flush_that_reaches_a_sink_a_stop_took_skips_it(monkeypatch: pytest.MonkeyPatch) -> None:
    """S2: the flush marks, re-reads the owed record, and skips a sink a stop already took.

    ``flush()`` is parked in ``offer_once``, after its read of the owed record and before its
    mark, while a ``shutdown()`` on the main thread takes and closes the sink. Released, the
    flush finds the sink no longer owed and asks nothing of it: no flush of a closed sink, and the
    result is ``ok`` with no reason. Without the re-read it flushed the closed sink.
    """
    sink = Probe()
    log_foundry.configure(service="flush-order", sink=sink)
    log_foundry.info("arms it")
    parked = threading.Event()
    release = threading.Event()
    real = _lifecycle.offer_once

    def parking(target: Any) -> bool:
        if threading.current_thread().name == "flusher" and not parked.is_set():
            parked.set()
            release.wait(GATE)
        return real(target)

    monkeypatch.setattr(_lifecycle, "offer_once", parking)
    results: list[Any] = []
    flusher = threading.Thread(target=lambda: results.append(log_foundry.flush()), name="flusher")
    flusher.start()
    assert parked.wait(GATE)
    log_foundry.shutdown(timeout=5)
    assert sink.closes == [1], sink
    release.set()
    flusher.join(GATE)
    assert not flusher.is_alive()
    assert sink.flushes == 0 and sink.flushed_after_close == 0, sink
    assert results and bool(results[0]) and results[0].reason is None, results


# -- FR-002: the take's order ------------------------------------------------------------------


class _Forced:
    """Stands a racer at one side of a take's withdrawal of one sink, and records what happened.

    The racer logs outside a span to ``target``. With ``resolve_first`` it is started now and
    parked in ``api._ensure_sink`` once that has returned ``target`` (the swap's twins, where the
    config names the new sink before the swap takes the old one); otherwise it is started by the
    take wrapper. With ``before``, the wrapper releases the racer before calling the real take
    and waits until its owed check has passed; otherwise it calls the real take first and then
    waits until the racer's mark is in ``_state._inside``. Either way the racer then parks after
    its real ``_note_orphan_emit`` until a close of ``target`` has entered or a second has passed.
    """

    def __init__(
        self,
        monkeypatch: pytest.MonkeyPatch,
        target: Probe,
        *,
        before: bool,
        resolve_first: bool,
    ) -> None:
        self.target = target
        self.before = before
        self.fired = False
        self.taken: list[object] = []
        self.put_back: list[tuple[object, object]] = []
        self.noted = threading.Event()
        self.go = threading.Event()
        self.resolved = threading.Event()
        self.racer = threading.Thread(target=log_foundry.info, args=("racer",), name="racer")
        real_take = _lifecycle._CloseRegistry.take
        real_put_back = _lifecycle._CloseRegistry.put_back
        real_note = api._note_orphan_emit
        real_ensure = api._ensure_sink
        forced = self

        def take(registry: Any, sink: Any, rule: Any) -> Any:
            if sink is not target or forced.fired:
                return real_take(registry, sink, rule)
            forced.fired = True
            forced._release()
            if before:
                assert forced.noted.wait(GATE), "the racer never passed its owed check"
                entry = real_take(registry, sink, rule)
            else:
                entry = real_take(registry, sink, rule)
                assert _until(lambda: _marked(target)), "the racer never marked the sink"
            forced.taken.append(entry)
            return entry

        def put_back(registry: Any, sink: Any, close: Any) -> None:
            forced.put_back.append((sink, close))
            real_put_back(registry, sink, close)

        def note(sink: Any) -> None:
            real_note(sink)
            if threading.current_thread().name == "racer":
                forced.noted.set()
                target.close_entered.wait(1.0)

        def ensure() -> Any:
            sink = real_ensure()
            if threading.current_thread().name == "racer":
                forced.resolved.set()
                forced.go.wait(GATE)
            return sink

        monkeypatch.setattr(_lifecycle._CloseRegistry, "take", take)
        monkeypatch.setattr(_lifecycle._CloseRegistry, "put_back", put_back)
        monkeypatch.setattr(api, "_note_orphan_emit", note)
        if resolve_first:
            monkeypatch.setattr(api, "_ensure_sink", ensure)
            self.racer.start()
            assert self.resolved.wait(GATE), "the racer never resolved its sink"

    def _release(self) -> None:
        """Lets the racer go: starts it, or releases it from ``_ensure_sink``."""
        if self.racer.is_alive() or self.resolved.is_set():
            self.go.set()
        else:
            self.racer.start()

    def join(self) -> None:
        """Joins the racer and asserts the take was forced."""
        self.go.set()
        self.racer.join(GATE)
        assert not self.racer.is_alive(), "the racer never finished"
        assert self.fired, "no take of the target sink was made"


def _closed_once_after_every_write(sink: Probe) -> None:
    """Asserts one close, entered after the last write, with no write inside it."""
    assert sink.closes == [sink.writes], sink
    assert sink.closed_inside == 0, sink


@pytest.mark.parametrize("before", [False, True], ids=["after-withdrawal", "before-withdrawal"])
def test_a_shutdown_take_never_closes_a_sink_a_racer_is_inside(
    before: bool, monkeypatch: pytest.MonkeyPatch
) -> None:
    """FR-002 AC-2 and AC-3: ``_close_owed``'s take, with the racer on either side of it.

    After the withdrawal, the racer's mark is written once the real take has returned, and the
    take's second read of the marks puts the sink back: the record shows a put-back of that very
    take. Before it, the racer has passed its owed check when the take withdraws the sink, and the
    same second read puts it back. Either way no close enters before the racer's write, and the
    sink is closed once, after it.
    """
    sink = Probe()
    log_foundry.configure(service="forced", sink=sink)
    log_foundry.info("arms it")
    forced = _Forced(monkeypatch, sink, before=before, resolve_first=False)
    log_foundry.shutdown(timeout=5)
    forced.join()
    assert (sink, forced.taken[0]) in forced.put_back, forced.put_back
    monkeypatch.undo()
    log_foundry.shutdown(timeout=5)
    assert sink.writes == 2, sink
    _closed_once_after_every_write(sink)


@pytest.mark.parametrize("before", [False, True], ids=["after-withdrawal", "before-withdrawal"])
@pytest.mark.parametrize("site", ["stale-loop", "fenced"])
def test_a_swap_take_never_closes_a_sink_a_racer_is_inside(
    site: str, before: bool, monkeypatch: pytest.MonkeyPatch
) -> None:
    """FR-002 AC-4: the swap's stale loop and its fenced branch, each with both forced orders.

    The stale loop's case is a no-worker ``configure(sink=B)`` displacing A; the fenced branch's
    is a worker-path ``configure(sink=B)`` whose retarget fences A. The racer resolved A before
    ``configure()`` was called and is released inside the swap's take of A.
    """
    a, b = Probe("A"), Probe("B")
    log_foundry.configure(service="forced-swap", sink=a)
    log_foundry.info("arms A")
    if site == "fenced":

        @log_foundry.trace
        def traced() -> None:
            pass

        traced()
        assert _lifecycle._state.live_worker() is not None
    forced = _Forced(monkeypatch, a, before=before, resolve_first=True)
    log_foundry.configure(sink=b)
    forced.join()
    assert (a, forced.taken[0]) in forced.put_back, forced.put_back
    assert a.closes == [], a
    monkeypatch.undo()
    log_foundry.shutdown(timeout=5)
    _closed_once_after_every_write(a)


@pytest.mark.parametrize("run", range(7))
def test_the_swap_variant_of_the_late_write_closes_the_first_sink_once(
    run: int, monkeypatch: pytest.MonkeyPatch
) -> None:
    """FR-002 AC-5: §12's swap variant (SPEC-086) closes A once, at count 2, on every forced run.

    An orphan log parked after its owed check, a displacing ``configure(sink=B)`` made and
    returned, the log released, then ``shutdown()`` and the exit drain.
    """
    a, b = Probe("A"), Probe("B")
    log_foundry.configure(service="swap-variant", sink=a)
    log_foundry.info("arms A")
    parked = threading.Event()
    release = threading.Event()
    real = api._note_orphan_emit

    def parking(sink: Any) -> None:
        real(sink)
        if threading.current_thread().name == "racer":
            parked.set()
            release.wait(GATE)

    monkeypatch.setattr(api, "_note_orphan_emit", parking)
    racer = threading.Thread(target=log_foundry.info, args=("late",), name="racer")
    racer.start()
    assert parked.wait(GATE)
    log_foundry.configure(sink=b)
    release.set()
    racer.join(GATE)
    monkeypatch.undo()
    log_foundry.shutdown(timeout=5)
    _lifecycle._shutdown_worker()
    assert a.closes == [2], a
    assert a.closed_inside == 0, a


@pytest.mark.parametrize("site", ["close-owed", "stale-loop"])
def test_a_sink_beneath_a_put_back_sink_is_not_closed_by_that_take(
    site: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    """FR-002 AC-6: W is ``MultiSink([M])`` with M also owed as a root; W is put back for a mark.

    At ``_close_owed`` M is then passed over, since W is among what the take left in the record;
    at the swap's stale loop M is put back with W. Either way M is not closed by that take, and is
    closed once, after every write and after W's close began.
    """
    order: list[str] = []
    m = Probe("M", order)
    w = OrderedMulti(m, order=order)
    log_foundry.configure(service="beneath", sink=w)
    log_foundry.info("arms W")
    with _lifecycle._state._lock:
        _lifecycle._state._closes.arm(m)  # type: ignore[arg-type]
    forced = _Forced(monkeypatch, w, before=False, resolve_first=site == "stale-loop")
    if site == "close-owed":
        log_foundry.shutdown(timeout=5)
    else:
        log_foundry.configure(sink=Probe("C"))
    forced.join()
    monkeypatch.undo()
    log_foundry.shutdown(timeout=5)
    assert m.closes == [m.writes], m
    assert order.index("M") > order.index("W"), order


def test_held_takes_no_state_lock(monkeypatch: pytest.MonkeyPatch) -> None:
    """FR-002 AC-7: ``Runtime.held`` reads the marks with no ``_state._lock``."""

    class Counting:
        def __init__(self, real: Any) -> None:
            self.real = real
            self.count = 0

        def __enter__(self) -> Any:
            self.count += 1
            return self.real.__enter__()

        def __exit__(self, *exc: object) -> None:
            self.real.__exit__(*exc)

        def acquire(self, *args: Any, **kwargs: Any) -> bool:
            self.count += 1
            return bool(self.real.acquire(*args, **kwargs))

        def release(self) -> None:
            self.real.release()

    sink = Probe()
    mark = _lifecycle._enter_orphan(sink)  # type: ignore[arg-type]
    counting = Counting(_lifecycle._state._lock)
    monkeypatch.setattr(_lifecycle._state, "_lock", counting)
    try:
        assert _lifecycle._state.held(sink)  # type: ignore[arg-type]
        assert not _lifecycle._state.held(sink, marks=False)  # type: ignore[arg-type]
    finally:
        monkeypatch.undo()
        _lifecycle._leave_orphan(mark)
    assert counting.count == 0


def test_a_late_writer_that_missed_the_owed_record_rearms_and_is_closed_again(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """SPEC-116 FR-002's limit (the system-frame review's ``f1``): the take does not rule this out.

    Between the end of the take's section and the close's entry, a log outside a span on thread U
    marks after the take's second read, misses the owed record, arms the sink again and enters its
    ``emit``. The close the take handed off then enters with U inside: the SPEC-030/045 race, not
    #22. No close is lost: the close finds the sink owed again, and a later ``shutdown()`` closes it
    once more, after the last write.
    """
    sink = Probe()
    log_foundry.configure(service="late-writer", sink=sink)
    log_foundry.info("arms it")
    entered, release = threading.Event(), threading.Event()
    owed_at_close: list[bool] = []
    real_close = sink.close

    def recording_close() -> None:
        owed_at_close.append(_lifecycle.owes_close(sink))
        real_close()

    sink.close = recording_close  # type: ignore[method-assign]

    def park(probe: Probe) -> None:
        if threading.current_thread().name == "U":
            entered.set()
            release.wait(GATE)

    real = _lifecycle._close_taken
    fired: list[threading.Thread] = []

    def wrapped(target: Any, close: Any, keep: Any = None) -> None:
        if target is sink and not fired:
            sink.on_emit = park
            racer = threading.Thread(target=log_foundry.info, args=("late",), name="U")
            fired.append(racer)
            racer.start()
            assert entered.wait(GATE), "U never entered the sink"
            threading.Timer(0.2, release.set).start()
        real(target, close, keep)

    monkeypatch.setattr(_lifecycle, "_close_taken", wrapped)
    log_foundry.shutdown(timeout=5)
    monkeypatch.undo()
    release.set()
    fired[0].join(GATE)
    assert sink.closed_inside == 1 and owed_at_close == [True], (sink, owed_at_close)
    assert sink.closed_inside_unowed == 0, sink
    log_foundry.shutdown(timeout=5)
    assert sink.closes == [1, 2] and sink.writes == 2, sink
    assert owed_at_close == [True, False], owed_at_close


def test_a_flush_still_flushes_a_sink_a_swap_kept_and_ceded(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """S2's skip is for a sink the library closed or is closing (the system-frame review's ``f6``).

    ``flush()`` reads the owed record, and while it is in its offer loop another thread's
    ``configure(sink=MultiSink(A))`` keeps A and cedes it: A leaves the record with no close and is
    still live, so the flush asks A's own ``flush()`` once, as ``a92095fc`` did. A skip keyed on the
    owed record skipped it.
    """
    sink = Probe()
    log_foundry.configure(service="cede-flush", sink=sink)
    log_foundry.info("arms it")
    real = _lifecycle.offer_once
    fired: list[int] = []

    def offering(target: Any) -> bool:
        result = real(target)
        if target is sink and threading.current_thread().name == "flusher" and not fired:
            fired.append(1)
            changer = threading.Thread(target=lambda: log_foundry.configure(sink=MultiSink(sink)))
            changer.start()
            changer.join(GATE)
        return result

    monkeypatch.setattr(_lifecycle, "offer_once", offering)
    results: list[Any] = []
    flusher = threading.Thread(target=lambda: results.append(log_foundry.flush()), name="flusher")
    flusher.start()
    flusher.join(GATE)
    monkeypatch.undo()
    assert fired == [1]
    assert not _lifecycle.owes_close(sink), "the premise: the change ceded A"
    assert sink.flushes == 1 and sink.closes == [], sink
    assert results and bool(results[0]) and results[0].reason is None, results
