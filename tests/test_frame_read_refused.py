"""SPEC-112 FR-004: a frame read an audit hook refuses is read as no frame, never as an error.

``configure(sink=...)`` reads its own frame twice (``config._change_sink``): once to publish the
change and register it as the taker of deferred stops, and once, in a ``finally``, to end it.
``_lifecycle._on_stack`` reads a thread's frames to decide whether a registered taker is still
running. Each read raises an audit event (``sys._getframe``, ``sys._current_frames``), and a hook
may raise on either. Measured at ``d00bc13c``, a hook raising ``RuntimeError`` made
``configure(sink=...)`` raise it, outside its documented ``Raises:``. Only ``Exception`` is
absorbed; a ``BaseException`` from a hook propagates, as every library guard lets it (invariant 1).

An audit hook cannot be removed, so every hook runs in a child interpreter. The hook targets one
read exactly: the ``sys._getframe`` event carries the frame being returned, so a hook that compares
its code object with ``config._change_sink.__code__`` refuses only the change's own reads, and
counts them to refuse the first or the second. Serves invariant 1.
"""

from __future__ import annotations

import json
import subprocess
import sys
import textwrap
import threading
from typing import Any

import pytest

import log_foundry
from log_foundry import _lifecycle

_CHILD = textwrap.dedent(
    """
    import faulthandler, json, os, sys, threading, time
    faulthandler.dump_traceback_later(20, exit=True)
    MODE = sys.argv[1]

    import log_foundry
    from log_foundry import _lifecycle, config

    TARGET = config._change_sink.__code__
    armed = {"reads": (), "kind": RuntimeError, "current": False}
    seen = {"reads": 0}

    def hook(event, args):
        if event == "sys._getframe" and armed["reads"]:
            frame = args[0] if args else None
            if getattr(frame, "f_code", None) is TARGET:
                seen["reads"] += 1
                if seen["reads"] in armed["reads"]:
                    raise armed["kind"]("refused by the audit hook")
        elif event == "sys._current_frames" and armed["current"]:
            raise RuntimeError("refused by the audit hook")

    sys.addaudithook(hook)

    class Sink:
        def __init__(self, name):
            self.name = name
            self.events = 0
            self.closes = 0
            self.changing = False
            self.stop_result = None

        def emit(self, batch):
            self.events += len(batch)
            if self.changing and self.stop_result is None:
                try:
                    log_foundry.shutdown(timeout=1.0)
                    self.stop_result = "returned"
                except BaseException as exc:
                    self.stop_result = type(exc).__name__

        def close(self):
            self.closes += 1

    class SetterStops(Sink):
        fired = False

        @property
        def log_foundry_stop_signal(self):
            return None

        @log_foundry_stop_signal.setter
        def log_foundry_stop_signal(self, value):
            if self.fired or value is None:
                return
            self.fired = True
            log_foundry.shutdown(timeout=1.0)

    @log_foundry.trace
    def work():
        log_foundry.info("x")

    def state():
        state = _lifecycle._state
        free = config._sink_lock.acquire(False)
        if free:
            config._sink_lock.release()
        return {
            "taker": state._deferred_taker is not None,
            "swaps": len(state._swaps_running),
            "published": state._calls_here.published is not None,
            "lock_free": free,
            "retirements": state.retirements,
        }

    def change(new, report):
        try:
            log_foundry.configure(sink=new)
            report["raised"] = None
        except BaseException as exc:
            report["raised"] = type(exc).__name__

    a = Sink("a")
    log_foundry.configure(service="frames", sink=a)
    report = {}
    if MODE in ("first-orphan",):
        log_foundry.info("x")
    else:
        work()
        log_foundry.flush(timeout=2.0)

    if MODE in ("first-worker", "first-orphan", "interrupt"):
        b = Sink("b")
        armed["reads"] = (1,)
        if MODE == "interrupt":
            armed["kind"] = KeyboardInterrupt
        change(b, report)
        armed["reads"] = ()
        report.update(state())
        report["sink_is_b"] = config._live_config().sink is b
        if MODE == "first-worker":
            work()
        else:
            log_foundry.info("y")
        log_foundry.flush(timeout=2.0)
        report["b_events"] = b.events
    elif MODE == "waited":
        b = Sink("b")
        reached, release = threading.Event(), threading.Event()
        real = config._swap_live_sink

        def parked(sink, timeout):
            reached.set()
            release.wait(5.0)
            real(sink, timeout)

        config._swap_live_sink = parked
        armed["reads"] = (1,)
        changer = threading.Thread(target=change, args=(b, report))
        changer.start()
        assert reached.wait(5.0)
        stopped = {}

        def stop():
            log_foundry.shutdown(timeout=5.0)
            stopped["at"] = time.monotonic()

        stopper = threading.Thread(target=stop)
        stopper.start()
        stopper.join(0.3)
        report["stop_waited"] = stopper.is_alive()
        released_at = time.monotonic()
        release.set()
        changer.join(10.0)
        stopper.join(10.0)
        armed["reads"] = ()
        report["stop_ended_after_release"] = stopped.get("at", 0.0) >= released_at
        report.update(state())
    elif MODE == "second":
        b = SetterStops("b")
        armed["reads"] = (2,)
        change(b, report)
        armed["reads"] = ()
        report.update(state())
        report["fired"] = b.fired
    elif MODE == "current":
        b = Sink("b")
        work()
        a.changing = True
        armed["current"] = True
        change(b, report)
        armed["current"] = False
        report.update(state())
        report["stop_result"] = a.stop_result
    sys.stdout.write(json.dumps(report) + "\\n")
    sys.stdout.flush()
    os._exit(0)
    """
)


def _child(mode: str) -> tuple[dict[str, Any], str]:
    """Runs the child in one mode and returns its report and its stderr."""
    result = subprocess.run(  # noqa: S603
        [sys.executable, "-c", _CHILD, mode],
        capture_output=True,
        text=True,
        timeout=60,
        check=False,
    )
    lines = [line for line in result.stdout.splitlines() if line.startswith("{")]
    assert result.returncode == 0 and lines, result.stdout[-2000:] + result.stderr[-2000:]
    return json.loads(lines[-1]), result.stderr


@pytest.mark.parametrize("path", ["worker", "orphan"])
def test_a_refused_first_read_lets_configure_return(path: str) -> None:
    """AC 1: the change returns, installs B and delivers to it, and leaves nothing registered.

    Before FR-004 the hook's ``RuntimeError`` escaped ``configure()`` and the config stayed on A.
    """
    report, _stderr = _child(f"first-{path}")
    assert report["raised"] is None, report
    assert report["sink_is_b"], report
    assert report["b_events"] >= 1, f"B received nothing after the change: {report}"
    assert not report["taker"], f"a change with no frame registered as the taker: {report}"
    assert report["swaps"] == 0 and not report["published"], report
    assert report["lock_free"], report


def test_a_change_with_no_frame_is_still_waited_for() -> None:
    """AC 2: the change is published with no frame, so a racing ``shutdown()`` waits for it.

    The change is parked between its config write and its swap. A ``shutdown()`` started then
    waits, within its closer grace, for the change to decide (SPEC-097 FR-001); one that did not
    see the change returns at once.
    """
    report, _stderr = _child("waited")
    assert report["raised"] is None, report
    assert report["stop_waited"], f"shutdown() did not wait for the published change: {report}"
    assert report["stop_ended_after_release"], report
    assert not report["taker"] and report["swaps"] == 0, report


def test_a_refused_second_read_still_ends_the_change_and_runs_its_deferred_stop() -> None:
    """AC 3: the bound operation ends the change, so a stop deferred to it runs before it returns.

    B's stop-signal setter calls ``shutdown()`` during the change, which defers it to the change.
    The read in the change's ``finally`` is refused, and the taker is matched by the operation the
    change bound rather than by its frame; dropping it there would leave the stop never run.
    """
    report, _stderr = _child("second")
    assert report["fired"], f"the premise: the setter's shutdown() was made: {report}"
    assert report["raised"] is None, report
    assert report["retirements"] >= 1, f"the deferred shutdown() never ran: {report}"
    assert not report["taker"], report
    assert report["lock_free"], report


def test_a_refused_current_frames_read_lets_a_drain_thread_stop_run() -> None:
    """AC 4: a refused read in ``_on_stack`` reads as "not on the stack", and the stop runs.

    A change on the main thread is the registered taker while the old sink's ``emit``, on the
    drain thread, calls ``shutdown()``. Its read of the main thread's frames is refused, so the
    taker is dropped and the stop runs where it was made, as before SPEC-097 FR-002.
    """
    report, stderr = _child("current")
    assert report["stop_result"] == "returned", report
    assert report["retirements"] >= 1, report
    assert "_on_stack" not in stderr, stderr[-2000:]


def test_a_keyboard_interrupt_from_the_hook_propagates_and_holds_nothing() -> None:
    """AC 5: only ``Exception`` is absorbed; a ``KeyboardInterrupt`` reaches the caller."""
    report, _stderr = _child("interrupt")
    assert report["raised"] == "KeyboardInterrupt", report
    assert report["lock_free"], report
    assert not report["taker"] and report["swaps"] == 0 and not report["published"], report


class _Sink:
    def emit(self, batch: list[dict[str, object]]) -> None:
        return None

    def close(self) -> None:
        return None


def test_a_none_frame_matches_no_ended_operation() -> None:
    """AC 6: an ended operation has ``change`` ``None``, and a ``None`` frame must not match it.

    ``end_command_swap`` finds an operation by ``published.change is change`` and the taker by
    ``taker.change is change``. Both fields are ``None`` once an operation ends, so a refused read
    passed in unguarded would end a stale operation and deregister a taker that is not its own.
    """
    ended = _lifecycle._Operation(_lifecycle._Op.SWAP, None)
    _lifecycle._state._calls_here.published = ended
    _lifecycle._state._deferred_taker = ended
    try:
        assert _lifecycle.end_command_swap(None, None) == []
        assert _lifecycle._state._calls_here.published is ended
        assert _lifecycle._state._deferred_taker is ended
    finally:
        _lifecycle._state._calls_here.published = None
        _lifecycle._state._deferred_taker = None


def test_a_change_with_no_frame_publishes_and_registers_no_taker() -> None:
    """The no-frame publication path: published and in flight, never the taker, ended by itself."""
    op = _lifecycle.open_command_swap(None, _Sink(), None)  # type: ignore[arg-type]
    try:
        assert op in _lifecycle._state._swaps_running
        assert _lifecycle._state._calls_here.published is op
        assert _lifecycle._state._deferred_taker is None
    finally:
        assert _lifecycle.end_command_swap(op, None) == []
    assert op not in _lifecycle._state._swaps_running
    assert _lifecycle._state._calls_here.published is None
    assert op.decided.is_set()


def test_on_stack_reads_a_refused_current_frames_as_not_on_the_stack(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """``_on_stack``'s ``Raises: None.`` holds when the read of another thread's frames raises."""

    def refused() -> dict[int, Any]:
        raise RuntimeError("refused by the audit hook")

    frame = sys._getframe()
    monkeypatch.setattr(sys, "_current_frames", refused)
    other = threading.get_ident() + 1
    assert _lifecycle._on_stack(frame, other) is False
    assert log_foundry is not None
