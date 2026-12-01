"""SPEC-116 FR-005 (#21): a ``shutdown()`` closes a sink an orphan log first reached during its closes.

The scenario: ``configure(sink=A)``, an event, and a ``shutdown()`` whose ``A.close()`` calls
``configure(sink=B)`` and ``info()``. That log arms B after the call's first take, and the final
pass did not run, so B waited for the exit. The call now records each sink an orphan log reaches
after its first take, and runs its final pass for the ones it did not take.
"""

from __future__ import annotations

import threading
from typing import TYPE_CHECKING

import pytest

import log_foundry
from log_foundry import _lifecycle
from test_orphan_mark import GATE, Probe, _until

if TYPE_CHECKING:
    from collections.abc import Callable


def _owed(sink: object) -> bool:
    """Whether the owed record names the sink right now."""
    return _lifecycle.owes_close(sink)


def _start_path(path: str, sink: Probe) -> None:
    """Configures the sink and logs once, on the orphan path or with a worker built first."""
    log_foundry.configure(service="final-pass", sink=sink)
    if path == "worker":

        @log_foundry.trace
        def traced() -> None:
            pass

        traced()
        assert _lifecycle._state.live_worker() is not None
    log_foundry.info("arms it")


def _closing_with(sink: Probe, action: Callable[[], None]) -> None:
    """Makes the sink's first close run ``action`` before it records itself."""
    real = sink.close
    done = [False]

    def close() -> None:
        if not done[0]:
            done[0] = True
            action()
        real()

    sink.close = close  # type: ignore[method-assign]


@pytest.mark.parametrize("path", ["orphan", "worker"])
def test_a_sink_first_written_inside_a_shutdowns_close_is_closed_by_it(path: str) -> None:
    """FR-005 AC-1 (#21): B has one write and one close, entered at count 1, and is not owed."""
    a, b = Probe("A"), Probe("B")
    _start_path(path, a)

    def reconfigure() -> None:
        log_foundry.configure(sink=b)
        log_foundry.info("from inside A's close")

    _closing_with(a, reconfigure)
    log_foundry.shutdown(timeout=5)
    assert b.writes == 1 and b.closes == [1], b
    assert not _owed(b)


@pytest.mark.parametrize("path", ["orphan", "worker"])
def test_a_sink_armed_by_another_route_and_written_on_the_fast_path_is_closed(path: str) -> None:
    """FR-005 AC-3: the fast path records the sink too, so the call closes it once."""
    a, b = Probe("A"), Probe("B")
    _start_path(path, a)

    def reconfigure() -> None:
        log_foundry.configure(sink=b)
        with _lifecycle._state._lock:
            if not _lifecycle._state._closes.owes(b):  # type: ignore[arg-type]
                _lifecycle._state._closes.arm(b)  # type: ignore[arg-type]
        log_foundry.info("finds B owed: the fast path")

    _closing_with(a, reconfigure)
    log_foundry.shutdown(timeout=5)
    assert b.writes == 1 and b.closes == [1], b
    assert not _owed(b)


@pytest.mark.parametrize("path", ["orphan", "worker"])
def test_a_sink_change_alone_inside_a_close_leaves_its_sink_to_the_exit(path: str) -> None:
    """FR-005 AC-4: with no ``info()``, B is neither closed by that ``shutdown()`` nor owed (Q16)."""
    a, b = Probe("A"), Probe("B")
    _start_path(path, a)
    _closing_with(a, lambda: log_foundry.configure(sink=b))
    log_foundry.shutdown(timeout=5)
    assert b.closes == [] and not _owed(b), b


def test_a_sink_first_written_inside_the_final_pass_is_left_for_the_exit() -> None:
    """FR-005 AC-5: the final pass runs once; D, reached inside its closes, is the exit's to close."""
    a, b, d = Probe("A"), Probe("B"), Probe("D")
    _start_path("orphan", a)

    def to_b() -> None:
        log_foundry.configure(sink=b)
        log_foundry.info("reaches B")

    def to_d() -> None:
        log_foundry.configure(sink=d)
        log_foundry.info("reaches D")

    _closing_with(a, to_b)
    _closing_with(b, to_d)
    log_foundry.shutdown(timeout=5)
    assert b.closes == [1], b
    assert d.closes == [] and _owed(d), d
    _lifecycle._exit_drain()
    assert d.closes == [1], d


class _Gate:
    """Holds thread U inside B's ``emit``, logging to B in a loop outside any span."""

    def __init__(self, b: Probe) -> None:
        self.inside = threading.Event()
        self.release = threading.Event()
        self.stop = threading.Event()

        def hold(probe: Probe) -> None:
            if threading.current_thread().name == "U":
                self.inside.set()
                self.release.wait(10)

        b.on_emit = hold

        def loop() -> None:
            while not self.stop.is_set():
                log_foundry.info("U")

        self.thread = threading.Thread(target=loop, name="U")

    def finish(self) -> None:
        """Stops U and joins it."""
        self.stop.set()
        self.release.set()
        self.thread.join(GATE)
        assert not self.thread.is_alive()


@pytest.mark.parametrize("call", ["exit", "shutdown"])
def test_the_exits_final_pass_for_a_reached_sink_closes_it_under_a_writer(call: str) -> None:
    """FR-004 AC-3: a final pass that runs only for FR-005 follows the exit's ruling.

    A's close, inline in the first pass, configures B and releases U, which logs to B in a loop,
    so its first log arms B after the first take; the first pass waits on nothing and no worker is
    stopped, so the final pass runs only for B, with U inside it. Through the exit drain B is
    closed; through ``shutdown()`` it is left owed and unclosed.
    """
    a, b = Probe("A"), Probe("B")
    _start_path("orphan", a)
    gate = _Gate(b)

    def reconfigure() -> None:
        log_foundry.configure(sink=b)
        gate.thread.start()
        assert gate.inside.wait(GATE), "U never reached B"

    _closing_with(a, reconfigure)
    try:
        if call == "exit":
            _lifecycle._shutdown_worker(exiting=True)
            assert len(b.closes) == 1 and b.closed_inside == 1, b
        else:
            log_foundry.shutdown(timeout=5)
            assert b.closes == [] and _owed(b), b
    finally:
        gate.finish()
    assert _until(lambda: not _lifecycle._state._inside)


def test_an_orphan_log_before_the_take_adds_no_pass(monkeypatch: pytest.MonkeyPatch) -> None:
    """FR-005 AC-6: a ``shutdown()`` whose only orphan log came before it pays the base count.

    The literal is a measurement of ``a92095fc``'s source, made by swapping its two changed
    modules into this tree (``spec-116-build/lock_count.py`` beside the spec's measurement
    scripts), not a reading of this code: three acquisitions, on 3 of 3 runs.
    """

    class Counting:
        def __init__(self, real: object) -> None:
            self.real = real
            self.count = 0

        def __enter__(self) -> object:
            self.count += 1
            return self.real.__enter__()  # type: ignore[attr-defined]

        def __exit__(self, *exc: object) -> None:
            self.real.__exit__(*exc)  # type: ignore[attr-defined]

        def acquire(self, *args: object, **kwargs: object) -> bool:
            self.count += 1
            return bool(self.real.acquire(*args, **kwargs))  # type: ignore[attr-defined]

        def release(self) -> None:
            self.real.release()  # type: ignore[attr-defined]

        def _is_owned(self) -> bool:
            return bool(self.real._is_owned())  # type: ignore[attr-defined]

    sink = Probe()
    log_foundry.configure(service="count", sink=sink)
    log_foundry.info("before the shutdown")
    counting = Counting(_lifecycle._state._lock)
    monkeypatch.setattr(_lifecycle._state, "_lock", counting)
    log_foundry.shutdown(timeout=5)
    monkeypatch.undo()
    assert counting.count == BASE_LOCK_COUNT, counting.count
    assert sink.closes == [1], sink


BASE_LOCK_COUNT = 3
"""``_state._lock`` acquisitions of a no-worker ``shutdown()`` after one orphan log, at ``a92095fc``."""


def test_a_no_worker_stop_is_not_drained_before_its_pass_for_a_reached_sink(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """FR-005 with N2: the call still has a take ahead until the final pass for B has taken.

    In #21's scenario with no worker, the no-worker tail used to mark the call drained before
    the final pass that closes B, so a swap with no worker read no take ahead in that window and
    did not decline. Read at the start of that pass, ``_take_ahead()`` is now true.
    """
    a, b = Probe("A"), Probe("B")
    _start_path("orphan", a)

    def reconfigure() -> None:
        log_foundry.configure(sink=b)
        log_foundry.info("from inside A's close")

    _closing_with(a, reconfigure)
    real = _lifecycle._close_owed
    ahead: list[bool] = []

    def recording(
        op: object = None, *, bystander_wait: bool = True, only: frozenset[int] | None = None
    ) -> bool:
        if not bystander_wait and only is not None:
            with _lifecycle._state._lock:
                ahead.append(_lifecycle._state._take_ahead())
        return real(op, bystander_wait=bystander_wait, only=only)  # type: ignore[arg-type]

    monkeypatch.setattr(_lifecycle, "_close_owed", recording)
    log_foundry.shutdown(timeout=5)
    monkeypatch.undo()
    assert ahead == [True], ahead
    assert b.closes == [1], b


def test_a_sink_the_pass_over_sets_aside_is_not_among_what_the_call_took(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """FR-005's ``took`` excludes a sink put back, the pass-over's included (N1).

    W is ``MultiSink([M])`` with M also owed as a root, and thread U is inside W's ``emit``. The
    first pass passes W over for U's mark, takes M, and then sets M aside because it lies beneath
    W, which the take left in the record, so M is put back: it is not in the call's ``took``, and
    an orphan log that reaches M later is one the final pass still considers.
    """
    from log_foundry.sinks.multi import MultiSink

    m = Probe("M")
    w = MultiSink(m)
    log_foundry.configure(service="took", sink=w)
    log_foundry.info("arms W")
    with _lifecycle._state._lock:
        _lifecycle._state._closes.arm(m)  # type: ignore[arg-type]
    inside, release = threading.Event(), threading.Event()

    def hold(probe: Probe) -> None:
        if threading.current_thread().name == "U":
            inside.set()
            release.wait(GATE)

    m.on_emit = hold
    u = threading.Thread(target=log_foundry.info, args=("U",), name="U")
    u.start()
    assert inside.wait(GATE)
    real = _lifecycle._close_owed
    took_m: list[bool] = []

    def recording(
        op: object = None, *, bystander_wait: bool = True, only: frozenset[int] | None = None
    ) -> bool:
        if bystander_wait and not took_m:
            release_later = threading.Timer(0.2, release.set)
            release_later.start()
            result = real(op, bystander_wait=bystander_wait, only=only)  # type: ignore[arg-type]
            took_m.append(id(m) in op.took)  # type: ignore[attr-defined]
            return result
        return real(op, bystander_wait=bystander_wait, only=only)  # type: ignore[arg-type]

    monkeypatch.setattr(_lifecycle, "_close_owed", recording)
    log_foundry.shutdown(timeout=5)
    monkeypatch.undo()
    release.set()
    u.join(GATE)
    assert took_m == [False], took_m
    log_foundry.shutdown(timeout=5)
    assert len(m.closes) == 1 and m.closes[0] == m.writes, m
