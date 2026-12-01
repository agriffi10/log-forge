"""SPEC-112 FR-001: ``configure(sink=…)`` refuses a sink the library has closed or is closing.

A sink that released its transport refuses every later event (invariant 7), so handing back a sink
the library closed lost every event written after it (§12 #2). ``configure(sink=X)`` now raises
``ValueError`` when X, or a sink the graph read beneath X reaches, is **released**: this process's
record shows a close it took for the sink, finished (``_Entry.closed``) or under way (in the
registry's in-flight half, or marked by ``_begin_close``). Andrew's ruling Q1 of 2026-11-30
refuses a sink that keeps accepting after ``close()`` too. A sink the library never closed (kept,
passed over and put back, displaced and never owed) is accepted.

The hand-back of a sink a swap closed, on both paths and for a shipped ``FileSink``, is
``tests/test_owed_closes.py::test_a_sink_a_swap_closed_is_refused_when_handed_back``; one whose
close is parked is ``tests/test_ownership_record.py``'s
``test_a_sink_re_handed_while_its_close_is_parked_is_refused_and_ends_closed``; a passed-over sink
is ``tests/test_shared_sink_swap.py``'s ``…handed_back_after_the_put_back_is_accepted``. Serves
invariants 2, 5, 10, 12 and 13.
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
from log_foundry import _lifecycle, config
from log_foundry.sinks.multi import MultiSink
from test_fork_lifecycle import run_in_child

GATE = 5.0
"""Seconds a parked thread is given before a test gives up on it."""

ROOT = (
    "sink has already been closed by the library, or is being closed; build a new sink, "
    "or pass sink_factory= to build one in each process"
)
MEMBER = (
    "sink holds a sink the library has already closed, or is closing; build a new sink, "
    "or pass sink_factory= to build one in each process"
)


class Sink:
    """Records its events and closes; with ``park``, its first close waits until released."""

    def __init__(self, name: str = "sink", *, park: bool = False) -> None:
        self.name = name
        self.events = 0
        self.closes = 0
        self.park = park
        self.in_close = threading.Event()
        self.release = threading.Event()

    def emit(self, batch: list[dict[str, object]]) -> None:
        self.events += len(batch)

    def close(self) -> None:
        if self.park and not self.closes:
            self.in_close.set()
            self.release.wait(GATE * 2)
        self.closes += 1


class Duck:
    """A caller's wrapper with no package base class: the stamp walk does not enter it."""

    def __init__(self, inner: object) -> None:
        self.inner = inner

    def emit(self, batch: list[dict[str, object]]) -> None:
        return None

    def close(self) -> None:
        return None


class Holder:
    """A plain object holding something, neither a sink nor a container."""

    def __init__(self, held: object) -> None:
        self.held = held


class App:
    """Another plain object, one level further down."""

    def __init__(self, sink: object) -> None:
        self.sink = sink


def _closed_by_a_swap(name: str = "f") -> Sink:
    """A sink configured, written to, and closed by the swap that displaced it."""
    sink = Sink(name)
    log_foundry.configure(service="refuse", sink=sink)  # type: ignore[arg-type]
    log_foundry.info("arms it")
    log_foundry.configure(sink=Sink("m"))  # type: ignore[arg-type]
    assert sink.closes == 1, "the premise: the swap closed it"
    return sink


def test_the_texts_are_the_specs() -> None:
    """The two texts under SPEC-112's *API / Interface Contract*, word for word."""
    assert ROOT == _lifecycle._RELEASED_ROOT
    assert MEMBER == _lifecycle._RELEASED_MEMBER


def test_a_wrapper_holding_a_released_member_is_refused_and_nothing_changes() -> None:
    """AC-3: ``MultiSink(F, G)`` after F was closed raises the member text; G is never stamped."""
    f = _closed_by_a_swap()
    configured = log_foundry.get_config().sink
    g = Sink("g")
    with pytest.raises(ValueError) as refused:
        log_foundry.configure(sink=MultiSink(f, g))  # type: ignore[arg-type]
    assert str(refused.value) == MEMBER
    assert log_foundry.get_config().sink is configured
    with _lifecycle._state._owned_lock:
        assert _lifecycle._entry_for(g) is None, "a refused call stamped a member"


def test_a_wrapper_over_unreleased_sinks_is_accepted() -> None:
    """AC-3's control: a wrapper over two sinks neither of which is released is accepted."""
    _closed_by_a_swap()
    g, h = Sink("g"), Sink("h")
    wrapper = MultiSink(g, h)
    log_foundry.configure(sink=wrapper)  # type: ignore[arg-type]
    log_foundry.info("delivered")
    assert log_foundry.get_config().sink is wrapper and g.events == 1 and h.events == 1


def test_a_duck_typed_wrapper_holding_a_released_member_is_refused() -> None:
    """AC-3 through a caller's wrapper with no package base class, which the stamp walk misses.

    The member check reads the graph beneath the root as ``_installed_graph`` does, so the closed
    member of ``Duck`` is found though ``_reachable_sinks`` never enters ``Duck`` (SPEC-112's
    correction before the build).
    """
    f = _closed_by_a_swap()
    assert not any(found is f for found in _lifecycle._reachable_sinks(Duck(f)))
    with pytest.raises(ValueError, match="holds a sink the library has already closed"):
        log_foundry.configure(sink=Duck(f))  # type: ignore[arg-type]


def test_a_released_sink_reached_through_any_object_beneath_the_root_refuses_it() -> None:
    """A released sink reachable through any object beneath a handed sink refuses it.

    The consequence the plan review accepted and Phase 0 wrote into FR-001: the read is the one
    the library already treats as what a handed sink holds, ``Duck(Holder(App(f)))`` included.
    """
    f = _closed_by_a_swap()
    with pytest.raises(ValueError) as refused:
        log_foundry.configure(sink=Duck(Holder(App(f))))  # type: ignore[arg-type]
    assert str(refused.value) == MEMBER


@pytest.mark.parametrize(
    "build",
    [
        lambda m: MultiSink(m, Sink("other")),
        lambda m: __import__("log_foundry.sinks.filtering", fromlist=["x"]).FilteringSink(m),
        lambda m: __import__("log_foundry.sinks.transform", fromlist=["x"]).TransformSink(
            m, lambda event: event
        ),
    ],
    ids=["multi", "filtering", "transform"],
)
def test_the_refusal_walk_reaches_every_sink_the_stamp_walk_records(build: Any) -> None:
    """Switching the member check to the graph read beneath narrows FR-001 nowhere the record reaches.

    For each shipped wrapper, every sink the stamp walk records is in the refusal's graph.
    """
    wrapper = build(Sink("member"))
    graph = {id(found) for found in _lifecycle._refusal_graph(wrapper)}
    assert all(id(found) in graph for found in _lifecycle._reachable_sinks(wrapper))


def test_a_sink_a_no_worker_shutdown_closed_is_refused_though_the_config_names_it() -> None:
    """AC-4: a no-worker ``shutdown()`` closed P, and the config still names it; P is refused."""
    p = Sink("p")
    log_foundry.configure(service="refuse", sink=p)  # type: ignore[arg-type]
    log_foundry.info("arms it")
    log_foundry.shutdown(timeout=GATE)
    assert p.closes == 1 and log_foundry.get_config().sink is p
    with pytest.raises(ValueError, match="already been closed by the library"):
        log_foundry.configure(sink=p)  # type: ignore[arg-type]
    assert log_foundry.get_config().sink is p


@pytest.mark.parametrize("shape", ["kept", "never-owed"])
def test_a_sink_the_library_never_closed_is_accepted_and_delivered(shape: str) -> None:
    """AC-5: a sink a swap kept, and one displaced and never owed, are accepted and delivered to.

    The passed-over shape needs the straddle rig and is in ``tests/test_shared_sink_swap.py``.
    """
    f = Sink("f")
    log_foundry.configure(service="accept", sink=f)  # type: ignore[arg-type]
    if shape == "kept":
        log_foundry.info("arms it")
        log_foundry.configure(sink=MultiSink(f, Sink("g")))  # type: ignore[arg-type]
    else:
        log_foundry.configure(sink=Sink("m"))  # type: ignore[arg-type]
    assert f.closes == 0 and not _lifecycle.released(f), "the premise: nothing closed it"
    before = f.events
    log_foundry.configure(sink=f)  # type: ignore[arg-type]
    log_foundry.info("after the hand-back")
    assert f.events == before + 1


def _shutdown_on_a_thread() -> threading.Thread:
    stopper = threading.Thread(target=lambda: log_foundry.shutdown(timeout=GATE), name="stopper")
    stopper.daemon = True
    stopper.start()
    return stopper


def test_a_hand_back_between_a_close_ending_and_its_mark_is_refused(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """AC-6: from the close's discharge to its settle the sink reads released.

    ``release`` discharges the in-flight entry and only then settles the record. The settle is
    parked, the close having returned and been discharged, and a hand-back there is refused; the
    entry then ends marked closed. Without ``_begin_close``'s mark the hand-back passed, bumped the
    epoch, and the settle left the closed sink unmarked.
    """
    p = Sink("p")
    log_foundry.configure(service="window", sink=p)  # type: ignore[arg-type]
    log_foundry.info("arms it")
    real = _lifecycle._settle_close
    parked, go = threading.Event(), threading.Event()

    def park(sink: object, *args: Any, **kwargs: Any) -> None:
        if sink is p:
            parked.set()
            go.wait(GATE)
        real(sink, *args, **kwargs)

    monkeypatch.setattr(_lifecycle, "_settle_close", park)
    stopper = _shutdown_on_a_thread()
    try:
        assert parked.wait(GATE), "the settle never parked"
        assert p.closes == 1 and not _lifecycle._state._closes.in_flight(p), (
            "the premise: the close returned and was discharged"
        )
        with pytest.raises(ValueError, match="already been closed by the library"):
            log_foundry.configure(sink=p)  # type: ignore[arg-type]
    finally:
        go.set()
        stopper.join(GATE)
    with _lifecycle._state._owned_lock:
        entry = _lifecycle._entry_for(p)
        assert entry is not None and entry.closed and entry.closing == 0


def test_a_hand_back_of_a_member_at_its_forwarded_release_start_is_refused(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """AC-7: from a forwarded release's epoch read to its registration the member reads released.

    ``MultiSink(G, H)`` is closed by a ``shutdown()``; its forward of G reads G's epoch and only
    then registers the close in flight. The registration is parked for G, so G is not in flight,
    and a hand-back of G there is refused; once the release ends, G's entry reads closed. Without
    the mark set in the epoch read's own section, the hand-back passed.
    """
    g, h = Sink("g"), Sink("h")
    log_foundry.configure(service="start", sink=MultiSink(g, h))  # type: ignore[arg-type]
    log_foundry.info("arms the wrapper")
    real = _lifecycle._CloseRegistry.register
    parked, go = threading.Event(), threading.Event()

    def park(self: Any, sink: Any, rule: Any) -> Any:
        if sink is g:
            parked.set()
            go.wait(GATE)
        return real(self, sink, rule)

    monkeypatch.setattr(_lifecycle._CloseRegistry, "register", park)
    stopper = _shutdown_on_a_thread()
    try:
        assert parked.wait(GATE), "the forward never reached its registration"
        assert not _lifecycle._state._closes.in_flight(g), "the premise: G is not in flight yet"
        with pytest.raises(ValueError, match="already been closed by the library"):
            log_foundry.configure(sink=g)  # type: ignore[arg-type]
    finally:
        go.set()
        stopper.join(GATE)
    assert g.closes == 1
    with _lifecycle._state._owned_lock:
        entry = _lifecycle._entry_for(g)
        assert entry is not None and entry.closed and entry.closing == 0


def test_a_hand_back_released_after_its_validation_is_refused_where_the_stamp_writes(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The second check: a close that ran after ``configure()``'s own check is caught by ``stamp``.

    The hand-back passes ``refuse_released`` and parks; a ``shutdown()`` then closes P completely;
    released, the hand-back is refused where the stamp writes, and changes nothing.
    """
    p = Sink("p")
    log_foundry.configure(service="stamp", sink=p)  # type: ignore[arg-type]
    log_foundry.info("arms it")
    real = _lifecycle.refuse_released
    parked, go = threading.Event(), threading.Event()

    def park(sink: object) -> None:
        real(sink)
        if threading.current_thread().name == "handing":
            parked.set()
            go.wait(GATE)

    monkeypatch.setattr(_lifecycle, "refuse_released", park)
    raised: list[BaseException] = []

    def hand() -> None:
        try:
            log_foundry.configure(sink=p)  # type: ignore[arg-type]
        except BaseException as exc:
            raised.append(exc)

    handing = threading.Thread(target=hand, name="handing", daemon=True)
    handing.start()
    assert parked.wait(GATE), "the hand-back never passed its validation"
    log_foundry.shutdown(timeout=GATE)
    assert p.closes == 1
    go.set()
    handing.join(GATE)
    assert len(raised) == 1 and str(raised[0]) == ROOT, raised
    assert config._sink_lock.acquire(False), "config._sink_lock was left held"
    config._sink_lock.release()
    with _lifecycle._state._owned_lock:
        entry = _lifecycle._entry_for(p)
        assert entry is not None and entry.closed


class _NestingWatch:
    """Wraps the registry's leaf lock and records whether the record lock was held at an acquire."""

    def __init__(self, real: Any) -> None:
        self.real = real
        self.nested = 0

    def __enter__(self) -> Any:
        if _lifecycle._state._owned_lock._is_owned():  # type: ignore[attr-defined]
            self.nested += 1
        return self.real.__enter__()

    def __exit__(self, *exc: object) -> Any:
        return self.real.__exit__(*exc)

    def __getattr__(self, name: str) -> Any:
        return getattr(self.real, name)


def test_the_hand_back_checks_nest_no_leaf_under_the_record_lock() -> None:
    """AC-8: neither check takes the registry's leaf while the record lock is held.

    The leaf is read first, alone, then the record, so a finalizer forwarding a close into
    ``releasable()`` from inside a close never meets the two nested the other way.
    """
    f = _closed_by_a_swap()
    watch = _NestingWatch(_lifecycle._state._closes._lock)
    _lifecycle._state._closes._lock = watch  # type: ignore[assignment]
    try:
        with pytest.raises(ValueError):
            log_foundry.configure(sink=f)  # type: ignore[arg-type]
        log_foundry.configure(sink=Sink("fresh"))  # type: ignore[arg-type]
    finally:
        _lifecycle._state._closes._lock = watch.real
    assert watch.nested == 0


def test_a_child_judges_only_its_own_closes() -> None:
    """AC-9: in a forked child, a sink the parent closed is accepted, and the child's own is not.

    The child installs the parent-closed X and never closes it (its record names the parent), the
    gap FR-001 states; a sink the child closed itself is refused.
    """
    x = _closed_by_a_swap("x")

    def child() -> str:
        log_foundry.configure(sink=x)  # type: ignore[arg-type]
        log_foundry.shutdown(timeout=GATE)
        z = Sink("z")
        log_foundry.configure(sink=z)  # type: ignore[arg-type]
        log_foundry.info("arms z")
        log_foundry.configure(sink=Sink("w"))  # type: ignore[arg-type]
        try:
            log_foundry.configure(sink=z)  # type: ignore[arg-type]
            own = "accepted"
        except ValueError:
            own = "refused"
        return f"x_closes={x.closes} z_closes={z.closes} own={own}"

    run = run_in_child(child, timeout=30)
    assert run.output == "x_closes=1 z_closes=1 own=refused", run.output


_ATEXIT = textwrap.dedent(
    """
    import atexit, sys

    def probe():
        sys.stdout.write(f"x_closes={x.closes}\\n")
        sys.stdout.flush()

    def hand_back():
        import log_foundry
        log_foundry.configure(sink=x)

    atexit.register(probe)
    atexit.register(hand_back)
    import log_foundry

    class Sink:
        closes = 0
        def emit(self, batch):
            return None
        def close(self):
            self.closes += 1

    x = Sink()
    log_foundry.configure(service="atexit", sink=x)
    log_foundry.info("arms it")
    """
)


def test_an_atexit_hand_back_after_the_exit_drain_is_refused() -> None:
    """AC-10: a caller's handler that runs after the exit drain closed X is refused, printed.

    Registered before the library's own handler, it runs after the drain (``atexit`` is last in,
    first out), where CPython prints the exception it raises. X is closed once.
    """
    result = subprocess.run(  # noqa: S603
        [sys.executable, "-c", _ATEXIT], capture_output=True, text=True, timeout=60, check=False
    )
    assert "x_closes=1" in result.stdout, result.stdout + result.stderr
    assert f"ValueError: {ROOT}" in result.stderr, result.stderr


_HELD = textwrap.dedent(
    """
    import faulthandler, json, os, signal, sys
    faulthandler.dump_traceback_later(20, exit=True)
    import log_foundry
    from log_foundry import _lifecycle, config

    class Sink:
        def __init__(self):
            self.closes = 0
        def emit(self, batch):
            return None
        def close(self):
            self.closes += 1

    sink = Sink()
    log_foundry.configure(service="held", sink=sink)

    @log_foundry.trace
    def work():
        log_foundry.info("x")

    work()
    log_foundry.flush(timeout=2)
    fired = []

    def on_term(signum, frame):
        fired.append(_lifecycle._state._closes.in_flight(sink))
        log_foundry.configure(sink=sink)

    signal.signal(signal.SIGTERM, on_term)
    code = _lifecycle._close_owed.__code__

    def tracer(frame, event, arg):
        if frame.f_code is code:
            def local(frame, event, arg):
                if (
                    event == "line"
                    and not fired
                    and _lifecycle._state._lock._is_owned()
                    and _lifecycle._state._closes.in_flight(sink)
                ):
                    signal.raise_signal(signal.SIGTERM)
                return local
            return local
        return None

    sys.settrace(tracer)
    try:
        log_foundry.shutdown(timeout=2)
        outcome = "returned"
    except ValueError as exc:
        outcome = str(exc)
    sys.settrace(None)
    report = {
        "fired_in_flight": fired,
        "outcome": outcome,
        "closes": sink.closes,
        "in_flight_after": _lifecycle._state._closes.in_flight(sink),
        "owed_after": len(_lifecycle._state._closes.owed),
        "config_is_sink": config._live_config().sink is sink,
    }
    sys.stdout.write(json.dumps(report) + "\\n")
    sys.stdout.flush()
    os._exit(0)
    """
)


def test_a_signal_handlers_hand_back_inside_the_take_section_is_refused_when_it_runs() -> None:
    """AC-11, the plan reviewer's ``p2.py`` rig: a hold-time check would raise inside a section.

    A real ``SIGTERM`` lands in ``_close_owed``'s take section with S already taken, and its
    handler calls ``configure(sink=S)``. That call is inside a library lock section, so it is not
    checked there, where a refusal would have left the section with S taken and not handed off;
    it is held, the ``shutdown()`` closes S once, and the held call, run at the shutdown's end,
    re-runs ``configure()`` in full and is refused, its ``ValueError`` reaching the caller of the
    interrupted ``shutdown()``. S is not left in flight.
    """
    result = subprocess.run(  # noqa: S603
        [sys.executable, "-c", _HELD], capture_output=True, text=True, timeout=60, check=False
    )
    lines = [line for line in result.stdout.splitlines() if line.startswith("{")]
    assert result.returncode == 0 and lines, result.stdout[-2000:] + result.stderr[-2000:]
    report = json.loads(lines[-1])
    assert report["fired_in_flight"] == [True], f"the premise: the signal landed: {report}"
    assert report["outcome"] == ROOT, report
    assert report["closes"] == 1, report
    assert not report["in_flight_after"] and report["owed_after"] == 0, report
    assert report["config_is_sink"], report


def test_a_held_hand_back_run_while_the_call_unwinds_is_absorbed_and_announced(
    capsys: pytest.CaptureFixture[str],
) -> None:
    """AC-11's other half: refused while the interrupted call unwinds, it never replaces that error.

    A held ``configure(sink=S)`` for a released S runs at the end of a traced call that raises.
    The call's own exception reaches the caller, and the refusal is absorbed with one line.
    """
    s = _closed_by_a_swap("s")

    class Unwinding(Exception):
        pass

    @log_foundry.trace
    def fails() -> None:
        _lifecycle.hold(lambda: log_foundry.configure(sink=s))  # type: ignore[arg-type]
        raise Unwinding("the traced function fails")

    capsys.readouterr()
    with pytest.raises(Unwinding):
        fails()
    err = capsys.readouterr().err
    assert "running a held lifecycle call while the call it interrupted unwound" in err, err
    assert "ValueError" in err, err
    assert not _lifecycle._state._calls_here.waiting
