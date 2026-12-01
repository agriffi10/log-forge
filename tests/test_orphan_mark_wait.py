"""SPEC-116 FR-003 and FR-004: whose mark, the idle wait within the one grace, and the residual.

A take that finds a sink marked by the thread making the call passes it over at once and leaves
it owed (#20 and its twins). One that finds it marked only by other threads waits, in a
``shutdown()`` or the exit drain, for the marks it saw, idly and within the call's one closer
grace, and then retakes it. A sink change never waits on a mark. At the final take a
``shutdown()`` leaves a sink still marked owed, and the exit drain closes it.
"""

from __future__ import annotations

import json
import queue
import subprocess
import sys
import textwrap
import threading
import time
from typing import TYPE_CHECKING, Any

import pytest

import log_foundry
from conftest import cpu_window
from log_foundry import _lifecycle
from test_orphan_mark import GATE, Probe, _until

if TYPE_CHECKING:
    import pathlib

GRACE = _lifecycle.DEFAULT_CLOSER_GRACE


def _owed(sink: object) -> bool:
    """Whether the owed record names the sink right now."""
    return _lifecycle.owes_close(sink)


def _run_script(tmp_path: pathlib.Path, name: str, source: str, *args: str) -> dict[str, Any]:
    """Runs a script in a fresh interpreter and returns the JSON its last stdout line carries."""
    script = tmp_path / f"{name}.py"
    script.write_text(textwrap.dedent(source), encoding="utf-8")
    done = subprocess.run(  # noqa: S603
        [sys.executable, str(script), *args], capture_output=True, timeout=60, check=False
    )
    assert done.returncode == 0, done.stderr.decode(errors="replace")
    lines = [line for line in done.stdout.decode().splitlines() if line.startswith("{")]
    assert lines, (done.stdout, done.stderr)
    return json.loads(lines[-1])


# -- FR-003: the caller's own mark -------------------------------------------------------------


def test_a_shutdown_from_an_orphan_emit_leaves_its_own_sink_for_a_later_call() -> None:
    """FR-003 AC-1 (#20): no close while the ``emit`` runs, owed after, closed once from outside."""
    sink = Probe()
    seen: dict[str, Any] = {}

    def inside(probe: Probe) -> None:
        if "owed" in seen:
            return
        started = time.monotonic()
        log_foundry.shutdown(timeout=1)
        seen["took"] = time.monotonic() - started
        seen["closes"] = list(probe.closes)
        seen["owed"] = _owed(probe)

    sink.on_emit = inside
    log_foundry.configure(service="own-mark", sink=sink)
    log_foundry.info("shuts down from its own emit")
    assert seen["closes"] == [] and seen["owed"] is True, seen
    log_foundry.shutdown(timeout=5)
    assert sink.closes == [1] and sink.closed_inside == 0, sink


def test_an_own_mark_is_not_waited_for() -> None:
    """FR-003 AC-5: that ``shutdown()`` takes no more than 0.1 s beyond the same call unmarked."""
    sink = Probe()
    seen: dict[str, float] = {}

    def inside(probe: Probe) -> None:
        if "took" in seen:
            return
        started = time.monotonic()
        log_foundry.shutdown(timeout=1)
        seen["took"] = time.monotonic() - started

    sink.on_emit = inside
    log_foundry.configure(service="own-mark", sink=sink)
    log_foundry.info("shuts down from its own emit")
    log_foundry.shutdown(timeout=5)
    other = Probe("other")
    log_foundry.configure(service="unmarked", sink=other)
    log_foundry.info("arms it")
    started = time.monotonic()
    log_foundry.shutdown(timeout=1)
    unmarked = time.monotonic() - started
    assert seen["took"] <= unmarked + 0.1, (seen, unmarked)


def test_a_sink_whose_emit_and_close_share_a_lock_returns_from_its_own_shutdown() -> None:
    """FR-003 AC-1: with ``emit`` and ``close`` sharing a non-reentrant lock, ``info()`` returns.

    The close tries the lock for 3 s rather than for good, so a close run inside the ``emit``
    reads as a deadlock instead of hanging the suite.
    """

    class Shared:
        def __init__(self) -> None:
            self.lock = threading.Lock()
            self.deadlocked = False
            self.closes = 0
            self.first = True

        def emit(self, batch: list[dict[str, object]]) -> None:
            with self.lock:
                if self.first:
                    self.first = False
                    log_foundry.shutdown(timeout=1)

        def close(self) -> None:
            if not self.lock.acquire(timeout=3):
                self.deadlocked = True
                return
            self.closes += 1
            self.lock.release()

    sink = Shared()
    log_foundry.configure(service="shared-lock", sink=sink)
    started = time.monotonic()
    log_foundry.info("shuts down under its own lock")
    assert time.monotonic() - started < 5
    assert not sink.deadlocked and sink.closes == 0
    log_foundry.shutdown(timeout=5)
    assert sink.closes == 1 and not sink.deadlocked


_EXIT_OWN = """
import json, atexit, log_foundry
from log_foundry import _lifecycle
report = {"closes": [], "owed_after": None}
atexit.register(lambda: print(json.dumps(report), flush=True))

class Sink:
    def __init__(self):
        self.writes = 0
        self.inside = 0
        self.first = True

    def emit(self, batch):
        self.inside += 1
        if self.first:
            self.first = False
            log_foundry.shutdown(timeout=1)
            report["owed_after"] = _lifecycle.owes_close(self)
            report["closed_in_emit"] = len(report["closes"])
        self.writes += 1
        self.inside -= 1

    def close(self):
        report["closes"].append([self.writes, self.inside])

sink = Sink()
log_foundry.configure(service="exit-own", sink=sink)
log_foundry.info("shuts down from its own emit")
"""


def test_the_exit_drain_closes_a_sink_its_own_emit_shut_down_from(tmp_path: pathlib.Path) -> None:
    """FR-003 AC-1, second case: the exit drain closes it exactly once, after the ``emit``."""
    report = _run_script(tmp_path, "exit_own", _EXIT_OWN)
    assert report["owed_after"] is True and report["closed_in_emit"] == 0, report
    assert report["closes"] == [[1, 0]], report


def test_a_sink_change_from_an_orphan_emit_leaves_its_own_sink_for_a_later_call() -> None:
    """FR-003 AC-2 (#20's swap twin): a no-worker ``configure(sink=B)`` from A's ``emit``."""
    a, b = Probe("A"), Probe("B")
    seen: dict[str, Any] = {}

    def inside(probe: Probe) -> None:
        if "closes" in seen:
            return
        log_foundry.configure(sink=b)
        seen["closes"] = list(probe.closes)

    a.on_emit = inside
    log_foundry.configure(service="own-swap", sink=a)
    log_foundry.info("changes the sink from its own emit")
    assert seen["closes"] == [] and a.closes == [], (seen, a)
    log_foundry.shutdown(timeout=5)
    assert a.closes == [1] and a.closed_inside == 0, a


def test_a_shutdown_from_a_sinks_own_flush_leaves_it_for_a_later_call() -> None:
    """FR-003 AC-3 (the ``flush()`` twin, own thread): no close while the sink's flush runs."""
    sink = Probe()
    seen: dict[str, Any] = {}

    def inside(probe: Probe) -> None:
        if "closes" in seen:
            return
        log_foundry.shutdown(timeout=1)
        seen["closes"] = list(probe.closes)

    sink.on_flush = inside
    log_foundry.configure(service="own-flush", sink=sink)
    log_foundry.info("arms it")
    log_foundry.flush()
    assert seen["closes"] == [], seen
    log_foundry.shutdown(timeout=5)
    assert sink.closes == [1], sink


def test_a_shutdown_waits_for_another_threads_sink_flush() -> None:
    """FR-003 AC-4 (the ``flush()`` twin, another thread): closed once, after U's flush returned."""
    sink = Probe()
    in_flush = threading.Event()
    ended: list[float] = []

    def slow(probe: Probe) -> None:
        if threading.current_thread().name == "U":
            in_flush.set()
            time.sleep(0.3)
            ended.append(time.monotonic())

    sink.on_flush = slow
    closed_at: list[float] = []
    real_close = sink.close

    def timed_close() -> None:
        closed_at.append(time.monotonic())
        real_close()

    sink.close = timed_close  # type: ignore[method-assign]
    log_foundry.configure(service="other-flush", sink=sink)
    log_foundry.info("arms it")
    flusher = threading.Thread(target=log_foundry.flush, name="U")
    flusher.start()
    assert in_flush.wait(GATE)
    log_foundry.shutdown(timeout=30)
    flusher.join(GATE)
    assert sink.closes == [1], sink
    assert ended and closed_at[0] >= ended[0], (closed_at, ended)


# -- FR-003: another thread's mark -------------------------------------------------------------


class _Parked:
    """Thread U logging once outside a span to a sink, held inside its ``emit`` as told."""

    def __init__(self, sink: Probe, *, hold: float | None) -> None:
        self.entered = threading.Event()
        self.release = threading.Event()
        self.entered_at = 0.0
        self.left_at = 0.0
        self.ident = 0
        self.hold = hold

        def inside(probe: Probe) -> None:
            if threading.current_thread().name != "U":
                return
            self.ident = threading.get_ident()
            self.entered_at = time.monotonic()
            self.entered.set()
            if self.hold is None:
                self.release.wait(30)
            else:
                time.sleep(self.hold)
            self.left_at = time.monotonic()

        sink.on_emit = inside
        self.thread = threading.Thread(target=log_foundry.info, args=("U",), name="U")

    def start(self) -> None:
        """Starts U and waits until it is inside the ``emit``."""
        self.thread.start()
        assert self.entered.wait(GATE)

    def finish(self) -> None:
        """Releases U and joins it."""
        self.release.set()
        self.thread.join(GATE)
        assert not self.thread.is_alive()


def _timed_closes(sink: Probe) -> list[float]:
    """Records when each close of the sink enters."""
    at: list[float] = []
    real = sink.close

    def timed() -> None:
        at.append(time.monotonic())
        real()

    sink.close = timed  # type: ignore[method-assign]
    return at


def test_a_shutdown_waits_idly_for_another_threads_orphan_emit() -> None:
    """FR-003 AC-6: U inside A for 0.3 s; A closed once, after U, before the call returns, idly."""
    sink = Probe()
    log_foundry.configure(service="other-emit", sink=sink)
    log_foundry.info("arms it")
    closed_at = _timed_closes(sink)
    u = _Parked(sink, hold=0.3)
    u.start()
    with cpu_window() as window:
        log_foundry.shutdown(timeout=30)
    returned = time.monotonic()
    u.finish()
    assert sink.closes == [2] and sink.closed_inside == 0, sink
    assert u.left_at <= closed_at[0] <= returned, (u.left_at, closed_at, returned)
    assert returned - u.entered_at < 0.8, returned - u.entered_at
    assert window.spent < 0.05, window.spent


def test_a_mark_that_does_not_clear_is_waited_for_only_until_the_grace() -> None:
    """FR-003 AC-7: U parked inside A; ``shutdown()`` returns at the grace with A owed, unclosed."""
    sink = Probe()
    log_foundry.configure(service="bound", sink=sink)
    log_foundry.info("arms it")
    u = _Parked(sink, hold=None)
    u.start()
    started = time.monotonic()
    log_foundry.shutdown(timeout=30)
    took = time.monotonic() - started
    try:
        assert took < GRACE + 0.5, took
        assert sink.closes == [] and _owed(sink), sink
    finally:
        u.finish()
    log_foundry.shutdown(timeout=5)
    assert sink.closes == [2], sink


def test_a_bystander_wait_and_a_mark_wait_share_one_grace() -> None:
    """FR-003 AC-7: with another thread's close in flight too, both waits end within one grace."""
    slow = Probe("C")
    gate = threading.Event()
    real_close = slow.close

    def held_close() -> None:
        gate.wait(30)
        real_close()

    slow.close = held_close  # type: ignore[method-assign]
    log_foundry.configure(service="two-waits", sink=slow)
    log_foundry.info("arms C")
    sink = Probe()
    log_foundry.configure(sink=sink)
    assert _until(lambda: _lifecycle._state._closes.graced_alive() == 1)
    log_foundry.info("arms A")
    u = _Parked(sink, hold=None)
    u.start()
    started = time.monotonic()
    log_foundry.shutdown(timeout=30)
    took = time.monotonic() - started
    gate.set()
    u.finish()
    assert took < GRACE + 0.5, took
    log_foundry.shutdown(timeout=5)
    assert sink.closes == [2] and slow.closes == [1], (sink, slow)


@pytest.mark.parametrize("writers", [1, 2])
def test_the_wait_is_for_the_marks_it_saw(writers: int) -> None:
    """FR-003 AC-8: U delivers in a loop, 0.2 s each; the wait ends with the deliveries it saw.

    With one writer, the sink is free for a moment between deliveries, so a wait for no mark at
    all would often end there too. With two, started 0.1 s apart, some writer is always inside
    the sink, and only a wait for the marks the take saw ends before the grace.
    """
    sink = Probe()
    log_foundry.configure(service="saw", sink=sink)
    log_foundry.info("arms it")
    stop = threading.Event()
    spans: list[tuple[float, float]] = []
    inside = threading.Event()

    def slow(probe: Probe) -> None:
        if not threading.current_thread().name.startswith("U"):
            return
        began = time.monotonic()
        inside.set()
        time.sleep(0.2)
        spans.append((began, time.monotonic()))

    sink.on_emit = slow

    def loop() -> None:
        while not stop.is_set():
            log_foundry.info("again")

    threads = [threading.Thread(target=loop, name=f"U{n}") for n in range(writers)]
    for thread in threads:
        thread.start()
        assert inside.wait(GATE)
        time.sleep(0.1)
    time.sleep(0.05)
    started = time.monotonic()
    log_foundry.shutdown(timeout=30)
    returned = time.monotonic()
    stop.set()
    for thread in threads:
        thread.join(GATE)
    seen_end = max(end for began, end in spans if began <= started <= end)
    assert returned - seen_end < 0.3, (returned - seen_end, spans, started)
    log_foundry.shutdown(timeout=5)
    assert len(sink.closes) >= 1 and sink.closes[-1] == sink.writes, sink


class _Registering(dict[int, Any]):
    """A waiter table whose store first clears U's mark as ``_leave_orphan`` would, with no wake."""

    def __init__(self, ident: int, waiters: list[Any]) -> None:
        super().__init__()
        self.ident = ident
        self.waiters = waiters

    def __setitem__(self, key: int, value: Any) -> None:
        self.waiters.append(value)
        _lifecycle._state._inside.pop(self.ident, None)
        super().__setitem__(key, value)


def test_a_waiter_registers_before_it_rereads_the_marks(monkeypatch: pytest.MonkeyPatch) -> None:
    """FR-003 AC-9: a mark cleared at the registration, with no wake, ends the wait at once.

    The registration is a subscript store on ``_state._mark_waiters``; replaced by a table whose
    store removes U's mark first, the wait's re-read finds the mark gone. With the registration
    moved after the re-read, the same test waits out the grace. Every waiter a real wait
    registers is the stop's own ``queue.SimpleQueue`` (the plan review's S4).
    """
    sink = Probe()
    log_foundry.configure(service="order", sink=sink)
    log_foundry.info("arms it")
    u = _Parked(sink, hold=None)
    u.start()
    waiters: list[Any] = []
    monkeypatch.setattr(_lifecycle._state, "_mark_waiters", _Registering(u.ident, waiters))
    started = time.monotonic()
    log_foundry.shutdown(timeout=30)
    took = time.monotonic() - started
    monkeypatch.undo()
    u.finish()
    assert took < 0.5, took
    assert waiters and all(type(waiter) is queue.SimpleQueue for waiter in waiters), waiters


def test_a_registered_waiter_is_a_private_simple_queue() -> None:
    """S4: the waiter a real mark wait registers is a ``queue.SimpleQueue`` and is removed after."""
    sink = Probe()
    log_foundry.configure(service="private", sink=sink)
    log_foundry.info("arms it")
    u = _Parked(sink, hold=None)
    u.start()
    seen: list[Any] = []
    stopper = threading.Thread(target=lambda: log_foundry.shutdown(timeout=30), name="S")
    stopper.start()
    assert _until(lambda: bool(_lifecycle._state._mark_waiters))
    seen.extend(_lifecycle._state._mark_waiters.values())
    u.finish()
    stopper.join(GATE)
    assert seen and all(type(waiter) is queue.SimpleQueue for waiter in seen), seen
    assert _lifecycle._state._mark_waiters == {}


@pytest.mark.parametrize("path", ["no-worker", "worker"])
def test_a_sink_change_declines_while_a_shutdown_waits_on_a_mark(path: str) -> None:
    """FR-003 AC-10: during the wait, a third thread's ``configure(sink=C)`` declines.

    With no worker the stop's first pass is never its last while a late worker may still come, so
    the case with a worker, retired by the stop before its take, is the one where only the mark
    keeps the first pass from marking the call drained.
    """
    a, c = Probe("A"), Probe("C")
    log_foundry.configure(service="decline", sink=a)
    if path == "worker":

        @log_foundry.trace
        def traced() -> None:
            pass

        traced()
        assert _lifecycle._state.live_worker() is not None
    log_foundry.info("arms A")
    u = _Parked(a, hold=None)
    u.start()
    stopper = threading.Thread(target=lambda: log_foundry.shutdown(timeout=30), name="S")
    stopper.start()
    try:
        assert _until(lambda: bool(_lifecycle._state._mark_waiters))
        with _lifecycle._state._lock:
            ahead = _lifecycle._state._take_ahead()
        changer = threading.Thread(target=lambda: log_foundry.configure(sink=c), name="third")
        changer.start()
        changer.join(GATE)
        assert ahead is True
        assert not _owed(c) and a.closes == [], (a, c)
    finally:
        u.finish()
        stopper.join(GATE)
    assert a.closes == [a.writes] and a.closed_inside == 0, a


def test_a_sink_change_never_waits_on_a_mark() -> None:
    """FR-003 AC-11: with U inside A, ``configure(sink=B)`` returns at once and leaves A owed."""
    a, b = Probe("A"), Probe("B")
    log_foundry.configure(service="no-wait", sink=a)
    log_foundry.info("arms A")
    u = _Parked(a, hold=None)
    u.start()
    started = time.monotonic()
    log_foundry.configure(sink=b)
    took = time.monotonic() - started
    try:
        assert took < 0.5, took
        assert a.closes == [] and _owed(a), a
    finally:
        u.finish()
    log_foundry.shutdown(timeout=5)
    assert a.closes == [2] and a.closed_inside == 0, a


# -- FR-004: the residual at the final take ----------------------------------------------------


def test_a_shutdown_never_closes_a_sink_under_an_emit_over_fifty_runs() -> None:
    """FR-004 AC-1: U logs to A in a loop, 0.05 s each; no close enters under an unowed emit.

    A close that enters while an emit is inside and finds the sink owed again is exempt: that
    emit's log missed the owed record after the take, armed the sink again and is owed a second
    close (the SPEC-030/045 race; see
    ``test_a_late_writer_that_missed_the_owed_record_rearms_and_is_closed_again``).
    """
    for run in range(50):
        sink = Probe(f"A{run}")
        sink.on_emit = lambda probe: time.sleep(0.05)
        log_foundry.configure(service="residual", sink=sink)
        log_foundry.info("arms it")
        stop = threading.Event()

        def loop(stop: threading.Event = stop) -> None:
            while not stop.is_set():
                log_foundry.info("again")

        u = threading.Thread(target=loop, name="U")
        u.start()
        time.sleep(0.02)
        started = time.monotonic()
        log_foundry.shutdown(timeout=30)
        took = time.monotonic() - started
        left_owed = _owed(sink)
        stop.set()
        u.join(GATE)
        assert took < GRACE + 0.5, (run, took)
        assert sink.closed_inside_unowed == 0, (run, sink)
        if left_owed:
            before = len(sink.closes)
            log_foundry.shutdown(timeout=5)
            assert len(sink.closes) == before + 1, (run, sink)


_EXIT_DAEMON = """
import atexit, json, sys, threading, time
import log_foundry
report = {"closes": [], "late": 0, "drain_started": None}
atexit.register(lambda: print(json.dumps(report), flush=True))

class Sink:
    def __init__(self):
        self.writes = 0
        self.inside = 0

    def emit(self, batch):
        self.inside += 1
        time.sleep(0.01)
        self.writes += 1
        if report["closes"]:
            report["late"] += 1
        self.inside -= 1

    def close(self):
        report["closes"].append([self.writes, self.inside, time.monotonic()])

sink = Sink()
log_foundry.configure(service="exit-daemon", sink=sink)
log_foundry.info("arms it")
atexit.register(lambda: report.__setitem__("drain_started", time.monotonic()))

def loop():
    while True:
        log_foundry.info("daemon")

threading.Thread(target=loop, daemon=True).start()
time.sleep(0.1)
"""


def test_the_exit_drain_closes_a_sink_a_daemon_is_still_writing(tmp_path: pathlib.Path) -> None:
    """FR-004 AC-2: the exit closes A exactly once, within the grace plus 1 s of the drain's start.

    The probe that prints the report registers before the first log, so it runs after the
    drain; the one that stamps the drain's start registers after it, so it runs before. Whether a
    write lands after the close is printed and not asserted.
    """
    report = _run_script(tmp_path, "exit_daemon", _EXIT_DAEMON)
    assert len(report["closes"]) == 1, report
    assert report["closes"][0][2] - report["drain_started"] < GRACE + 1.0, report
    print(f"writes after the exit's close: {report['late']}")


_FORK_IN_WAIT = """
import gc, json, os, sys, threading, time
import log_foundry
from log_foundry import _lifecycle

out = sys.argv[1]
report = {}

class A:
    def emit(self, batch):
        if threading.current_thread() is not threading.main_thread() or "pid" in report:
            return
        stopper = threading.Thread(target=lambda: log_foundry.shutdown(timeout=10), name="S")
        stopper.start()
        deadline = time.monotonic() + 10
        while not _lifecycle._state._mark_waiters and time.monotonic() < deadline:
            time.sleep(0.005)
        report["waiting"] = bool(_lifecycle._state._mark_waiters)
        gc.collect()
        pid = os.fork()
        report["pid"] = pid
        if pid == 0:
            report["waiters"] = len(_lifecycle._state._mark_waiters)
            report["stops"] = len(_lifecycle._state._stops_running)
            report["inside"] = [
                [ident == threading.get_ident(), [type(m.sink).__name__ for m in marks]]
                for ident, marks in _lifecycle._state._inside.items()
            ]
        else:
            report["stopper"] = stopper

    def close(self):
        pass

a = A()
log_foundry.configure(service="fork-wait", sink=a)
log_foundry.info("T forks while S waits on T's mark")
if report["pid"] == 0:
    with open(out, "w") as handle:
        json.dump({k: v for k, v in report.items() if k != "stopper"}, handle)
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
report["stopper"].join(10)
print(json.dumps({"status": status}), flush=True)
"""


def test_a_child_forked_while_a_stop_waits_on_a_mark_inherits_no_waiter(
    tmp_path: pathlib.Path,
) -> None:
    """S1: T forks inside A's ``emit`` while S waits in ``shutdown()`` on T's mark.

    The child has no waiter, no stop running and only T's mark naming A.
    """
    out = tmp_path / "child.json"
    parent = _run_script(tmp_path, "fork_in_wait", _FORK_IN_WAIT, str(out))
    assert parent["status"] == 0, parent
    child = json.loads(out.read_text(encoding="utf-8"))
    assert child["waiting"] is True, child
    assert child["waiters"] == 0 and child["stops"] == 0, child
    assert child["inside"] == [[True, ["A"]]], child


_EXIT_LEAK = """
import atexit, json, time
import log_foundry
from log_foundry import _lifecycle
report = {"closes": [], "drain_started": None}
atexit.register(lambda: print(json.dumps(report), flush=True))

class Sink:
    def emit(self, batch):
        pass

    def close(self):
        report["closes"].append(time.monotonic())

sink = Sink()
log_foundry.configure(service="exit-leak", sink=sink)
log_foundry.info("arms it")
atexit.register(lambda: report.__setitem__("drain_started", time.monotonic()))
_lifecycle._enter_orphan(sink)
"""


def test_the_exit_closes_a_sink_a_mark_leaked_on_its_own_thread_at_once(
    tmp_path: pathlib.Path,
) -> None:
    """FR-001 and FR-004: a mark leaked on the main thread never stops the exit closing its sink.

    The exit runs on the main thread after every frame of it has unwound, so a mark that thread
    still holds there can only be one an asynchronous exception leaked, and signals are delivered
    on the main thread. The exit ignores marks on its own thread: it takes the sink in its first
    pass, as an unmarked one, and waits no grace for a mark that never clears.
    """
    report = _run_script(tmp_path, "exit_leak", _EXIT_LEAK)
    assert len(report["closes"]) == 1, report
    assert report["closes"][0] - report["drain_started"] < 0.5, report
