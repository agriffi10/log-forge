"""SPEC-085's corpora: the oracles, the child runner and the gates on the model files.

The cells in ``tests/test_model_cells.py`` are judged by pure oracles and run by a watched child,
and a gate run only against the tree it guards shows that the tree passes, not that the gate
works. So each oracle here is driven over recorded data with the exact signatures it must give,
silence included, and the child runner is driven over bodies whose ending is known: one that
parks, one that raises, one that crashes, one that returns. The source gates over the model files
each carry accepted and rejected samples, in the manner of
``test_the_fork_collection_rule_can_actually_fail``, so a rule that goes quiet is seen here.

The runner tests fork; each costs one child, and the two that wait for the watchdog cost its
deadline of ``EPSILON`` plus ``HANG_AFTER`` seconds of own time.

SPEC-086 adds the gating model's corpora at the end: the late-write and unowed-repeat rules, the
two switches' parsers and the session's refusal of a bad value, the rerun command, the gate's
margin line, and a nested collection of ``tests/test_invariants_model.py`` under each switch.
"""

from __future__ import annotations

import ast
import functools
import json
import os
import pathlib
import re
import signal
import subprocess
import sys
import threading
import time
import types
from types import SimpleNamespace
from typing import TYPE_CHECKING

import pytest

import conformance_pins
import conftest
import log_foundry
import model_oracles
import model_pins
import model_sinks
import test_model_cells
from model_oracles import (
    EPSILON,
    GATE_MARGIN,
    HANG_AFTER,
    MARGIN,
    MARGIN_REDERIVE,
    SEEDS_VARIABLE,
    SOAK_VARIABLE,
    WAITER_HOLD,
    WATCHDOG,
    Arm,
    ArmWithheld,
    Call,
    ChildReport,
    Close,
    Closes,
    Interval,
    Ledger,
    ModelFailure,
    Note,
    Pairing,
    PutBack,
    Settle,
    Take,
    Wait,
    Write,
    changes_overlapped,
    check_call,
    check_child,
    check_closed,
    check_end,
    check_late_write,
    check_ledger,
    check_released,
    check_repeat,
    check_unowed_repeat,
    check_wait,
    gate_margin_line,
    hang_signature,
    margin_line,
    overdue,
    own_time,
    pair_takes,
    parse_seeds,
    parse_soak,
    rerun_command,
    seeds_from,
    soak_from,
    take_of_each_close,
)
from model_pins import (
    DEPARTURES,
    PINS,
    Cell,
    Departure,
    Pin,
    PinnedVerdict,
    cell_id,
    cells,
    entry_of,
    judge,
    scheduled,
    withheld,
)
from model_sinks import ChildRun, Forker, Reentrant, Waiter, factory, install_sink, run_body
from test_model_cells import CellHooks, cell_body

if TYPE_CHECKING:
    from collections.abc import Iterable, Mapping, Sequence

    from model_oracles import SinkEvent

TESTS = pathlib.Path(__file__).parent

MODEL_FILES = (
    "model_oracles.py",
    "model_sinks.py",
    "model_pins.py",
    "test_model_cells.py",
    "test_model_oracles.py",
)
"""Every model file that exists so far; the skip and fork gates read each of them."""

COPIED_FILES = ("model_oracles.py", "model_sinks.py", "model_pins.py", "test_model_cells.py")
"""The model files a run at an older commit imports, which the import gate holds."""


def _signatures(oracle: object, *args: object) -> frozenset[str]:
    """Runs an oracle and returns the signatures it raised, empty when it was silent.

    Args:
      oracle: The oracle.
      *args: Its arguments.

    Returns:
      The signatures.

    Raises:
      None.
    """
    try:
        oracle(*args)  # type: ignore[operator]
    except ModelFailure as failure:
        return frozenset(failure.signatures)
    return frozenset()


def _call(began: float, ended: float, *, budget: float = 0.0, thread: int = 1) -> Call:
    """Builds a call named ``c`` for a corpus row.

    Args:
      began: Its start.
      ended: Its end.
      budget: Its budget.
      thread: Its thread.

    Returns:
      The call.

    Raises:
      None.
    """
    return Call("c", thread, budget, began, ended)


# -- own time and the time oracle ----------------------------------------------------------


@pytest.mark.parametrize(
    ("intervals", "expected"),
    [
        pytest.param((), 10.0, id="no-sink-code"),
        pytest.param((Interval(2, 0.0, 10.0),), 0.0, id="another-thread-covers-all"),
        pytest.param((Interval(2, 1.0, 5.0), Interval(3, 3.0, 7.0)), 4.0, id="union-not-sum"),
        pytest.param((Interval(1, -1.0, 11.0),), 10.0, id="own-thread-made-from"),
        pytest.param((Interval(1, 2.0, 5.0),), 7.0, id="own-thread-inside"),
        pytest.param((Interval(2, -5.0, 2.0), Interval(3, 9.0, 20.0)), 7.0, id="clipped"),
    ],
)
def test_own_time_subtracts_sink_code_as_a_union_across_threads(
    intervals: tuple[Interval, ...], expected: float
) -> None:
    """A call from 0 to 10 s on thread 1, against each shape of sink code FR-003 names."""
    assert own_time(_call(0.0, 10.0), intervals) == pytest.approx(expected)


@pytest.mark.parametrize(
    ("call", "intervals", "expected"),
    [
        pytest.param(_call(0.0, 3.0, budget=3.0), (), frozenset(), id="whole-budget"),
        pytest.param(
            _call(0.0, 3.0 + EPSILON, budget=3.0), (), frozenset(), id="budget-plus-epsilon"
        ),
        pytest.param(
            _call(0.0, 4.5, budget=3.0), (), frozenset({"BoundExceeded:c"}), id="over-budget"
        ),
        pytest.param(_call(0.0, 1.5), (), frozenset({"Stalled:c"}), id="no-timeout-over"),
        pytest.param(_call(0.0, 9.0), (Interval(2, 0.0, 9.0),), frozenset(), id="overlapped-whole"),
    ],
)
def test_the_time_oracle_by_signature(
    call: Call, intervals: tuple[Interval, ...], expected: frozenset[str]
) -> None:
    """``BoundExceeded`` for a finite budget, ``Stalled`` for none, silence within ``EPSILON``."""
    assert _signatures(check_call, call, intervals) == expected


def test_the_watchdog_ends_a_call_on_its_own_time_only() -> None:
    """The watchdog's decision reads own time, never elapsed time."""
    deadline = EPSILON + HANG_AFTER
    covered = _call(0.0, 10.0 + deadline)
    assert overdue([covered], [Interval(2, 0.0, 10.0 + deadline)]) is None
    late = _call(0.0, deadline + 0.5)
    assert overdue([late], []) is late
    assert overdue([_call(0.0, deadline - 0.5)], []) is None


@pytest.mark.parametrize(
    ("wait", "expected"),
    [
        pytest.param(Wait(0.0, 1.5, 1.0), frozenset(), id="cut-within-epsilon"),
        pytest.param(Wait(0.0, 0.5, 1.0), frozenset(), id="ended-before-stop"),
        pytest.param(
            Wait(0.0, 1.0 + WAITER_HOLD, 1.0), frozenset({"WaitNotCut:wait"}), id="served"
        ),
    ],
)
def test_the_wait_oracle_by_signature(wait: Wait, expected: frozenset[str]) -> None:
    """A wait in flight at its stop ends within ``EPSILON`` of the stop's entry."""
    assert _signatures(check_wait, wait) == expected


def _close_rules(closes: Closes) -> frozenset[str]:
    """Returns the signatures of all three close rules over one record.

    Args:
      closes: The record.

    Returns:
      The signatures.

    Raises:
      None.
    """
    return (
        _signatures(check_repeat, closes)
        | _signatures(check_closed, closes)
        | _signatures(check_released, closes)
    )


@pytest.mark.parametrize(
    ("closes", "expected"),
    [
        pytest.param(Closes(2, (1, 2), (2, 2)), frozenset(), id="written-in-close-then-drained"),
        pytest.param(Closes(1, (1, 1), (1, 1)), frozenset({"CloseBroken:repeat@1"}), id="repeat"),
        pytest.param(
            Closes(3, (1, 1, 3, 3), (1, 1, 3, 3)),
            frozenset({"CloseBroken:repeat@1", "CloseBroken:repeat@3"}),
            id="two-repeats",
        ),
        pytest.param(
            Closes(2, (1,), (1,)), frozenset({"CloseBroken:unreleased@1"}), id="unreleased"
        ),
        pytest.param(
            Closes(2, (), ()), frozenset({"CloseBroken:never-closed@2"}), id="never-closed"
        ),
        pytest.param(Closes(0, (), ()), frozenset(), id="never-written"),
        pytest.param(Closes(0, (0, 0), (0, 0)), frozenset({"CloseBroken:repeat@0"}), id="twice"),
    ],
)
def test_the_close_rules_by_signature(closes: Closes, expected: frozenset[str]) -> None:
    """Repeat, closed and released, with writes counted at entry (invariant 5)."""
    assert _close_rules(closes) == expected


@pytest.mark.parametrize(
    ("by_wrapper", "expected"),
    [
        pytest.param((True, False), frozenset(), id="wrapper-then-library"),
        pytest.param((False, True), frozenset({"CloseBroken:repeat@2"}), id="library-then-wrapper"),
        pytest.param(
            (False, False), frozenset({"CloseBroken:repeat@2"}), id="library-then-library"
        ),
        pytest.param((True, True), frozenset({"CloseBroken:repeat@2"}), id="wrapper-then-wrapper"),
    ],
)
def test_the_repeat_rule_tells_a_wrappers_close_from_the_librarys(
    by_wrapper: tuple[bool, bool], expected: frozenset[str]
) -> None:
    """SPEC-101 FR-004's table: two closes at one count are a repeat unless the wrapper's is first.

    A caller's wrapper that closes its member gets the library's close after its own, which the
    library owed; every other pair is a repeat. The first row is the one that must stay silent.
    """
    closes = Closes(2, (2, 2), (2, 2), by_wrapper)
    assert _signatures(check_repeat, closes) == expected


def test_the_repeat_rule_reads_an_empty_mark_as_the_librarys() -> None:
    """``by_wrapper`` defaults to empty, which SPEC-085's cells rely on: every close the library's."""
    assert Closes(2, (2, 2), (2, 2)).by_wrapper == ()
    assert _signatures(check_repeat, Closes(2, (2, 2), (2, 2))) == frozenset(
        {"CloseBroken:repeat@2"}
    )
    assert _signatures(check_repeat, Closes(3, (2, 2, 3, 3), (2, 2, 3, 3), (True, False))) == (
        frozenset({"CloseBroken:repeat@3"})
    )


@pytest.mark.parametrize(
    ("calls", "expected"),
    [
        pytest.param(
            (Call("configure", 1, 5.0, 0.0, 2.0), Call("configure", 2, 5.0, 1.0, 3.0)),
            True,
            id="two-threads",
        ),
        pytest.param(
            (Call("configure", 1, 5.0, 0.0, 3.0), Call("configure", 1, 5.0, 1.0, 2.0)),
            True,
            id="nested-one-thread",
        ),
        pytest.param(
            (Call("configure", 1, 5.0, 0.0, 1.0), Call("configure", 1, 5.0, 1.0, 2.0)),
            False,
            id="back-to-back",
        ),
        pytest.param(
            (Call("configure", 1, 5.0, 0.0, 3.0), Call("flush", 2, 2.0, 1.0, 2.0)),
            False,
            id="beside-a-flush",
        ),
    ],
)
def test_two_sink_changes_overlap_only_when_one_began_before_the_other_ended(
    calls: tuple[Call, ...], expected: bool
) -> None:
    """The repeat-close exemption reads the overlap from the calls the cell timed."""
    assert changes_overlapped(calls) is expected


def _ledger(**changes: int) -> Ledger:
    """Builds a balanced ledger of one span and one orphan, with fields changed.

    Args:
      **changes: Fields to change.

    Returns:
      The ledger.

    Raises:
      None.
    """
    fields = {
        "spans": 1,
        "span_ends": 1,
        "queued": 0,
        "dropped": 0,
        "abandoned": 0,
        "orphans": 1,
        "orphans_delivered": 1,
        "orphan_lost": 0,
    }
    fields.update(changes)
    return Ledger(**fields)


@pytest.mark.parametrize(
    ("ledger", "expected"),
    [
        pytest.param(_ledger(), frozenset(), id="balanced"),
        pytest.param(_ledger(span_ends=0, abandoned=1), frozenset(), id="abandoned-term"),
        pytest.param(_ledger(queued=1), frozenset({"LedgerBroken:spans+1"}), id="spans-plus"),
        pytest.param(_ledger(span_ends=0), frozenset({"LedgerBroken:spans-1"}), id="spans-minus"),
        pytest.param(
            _ledger(orphans_delivered=0), frozenset({"LedgerBroken:orphans-1"}), id="orphans"
        ),
        pytest.param(
            _ledger(queued=2, orphan_lost=1),
            frozenset({"LedgerBroken:spans+2", "LedgerBroken:orphans+1"}),
            id="both",
        ),
    ],
)
def test_the_ledger_oracle_by_signature(ledger: Ledger, expected: frozenset[str]) -> None:
    """Both identities, each with its signed excess (invariant 2)."""
    assert _signatures(check_ledger, ledger) == expected


@pytest.mark.parametrize(
    ("state", "tokens", "expected"),
    [
        ("CLOSED", 0, frozenset()),
        ("RUNNING", 0, frozenset({"StateBroken:end"})),
        ("CLOSED", 1, frozenset({"StateBroken:end"})),
    ],
)
def test_the_end_state_oracle_by_signature(
    state: str, tokens: int, expected: frozenset[str]
) -> None:
    """The cell ends ``CLOSED`` with no swap or stop token held."""
    assert _signatures(check_end, state, tokens) == expected


def _report(**changes: object) -> ChildReport:
    """Builds a passing child report with fields changed.

    Args:
      **changes: Fields to change.

    Returns:
      The report.

    Raises:
      None.
    """
    fields: dict[str, object] = {
        "ending": "reported",
        "orphan_in": (1,),
        "span_in": (1,),
        "counters_moved": False,
        "closed_inherited": (),
        "state": "CLOSED",
    }
    fields.update(changes)
    return ChildReport(**fields)  # type: ignore[arg-type]


@pytest.mark.parametrize(
    ("report", "expected"),
    [
        pytest.param(_report(), frozenset(), id="silent"),
        pytest.param(
            _report(orphan_in=(), span_in=(), counters_moved=True), frozenset(), id="counted"
        ),
        pytest.param(_report(span_in=(0,)), frozenset({"ChildBroken:two-sinks"}), id="two-sinks"),
        pytest.param(_report(span_in=()), frozenset({"ChildBroken:uncounted"}), id="uncounted"),
        pytest.param(
            _report(closed_inherited=(0,)),
            frozenset({"ChildBroken:closed-inherited"}),
            id="closed-inherited",
        ),
        pytest.param(_report(state="RUNNING"), frozenset({"ChildBroken:state"}), id="state"),
        pytest.param(_report(ending="hung"), frozenset({"ChildBroken:hung"}), id="hung"),
        pytest.param(_report(ending="crashed"), frozenset({"ChildBroken:crashed"}), id="crashed"),
        pytest.param(
            _report(span_in=(0,), state="RUNNING"),
            frozenset({"ChildBroken:two-sinks", "ChildBroken:state"}),
            id="two-checks",
        ),
    ],
)
def test_the_child_oracle_by_signature(report: ChildReport, expected: frozenset[str]) -> None:
    """A forked child's four checks, and its ending when it did not report (invariant 12)."""
    assert _signatures(check_child, report) == expected


def test_no_oracle_fails_a_duration_for_being_short() -> None:
    """FR-003: no assertion in the model files is a lower bound on a duration.

    ``tests/test_timing_floors.py`` cannot see a subtraction of two recorded instants, so its
    silence over the model files does not show this. A call, a wait and an in-flight call of
    zero length are silent under each oracle that reads a duration.
    """
    assert _signatures(check_call, _call(5.0, 5.0, budget=3.0), ()) == frozenset()
    assert _signatures(check_call, _call(5.0, 5.0), ()) == frozenset()
    assert _signatures(check_wait, Wait(5.0, 5.0, 5.0)) == frozenset()
    assert overdue([_call(5.0, 5.0)], []) is None


def test_the_table_of_failure_classes_is_these_eleven() -> None:
    """FR-002's table, by name, and each signature is ``Class:key``."""
    names = {cls.__name__ for cls in ModelFailure.__subclasses__()}
    assert names == {
        "HangFound",
        "ChildCrashed",
        "NotExercised",
        "CallRaised",
        "BoundExceeded",
        "Stalled",
        "WaitNotCut",
        "CloseBroken",
        "LedgerBroken",
        "StateBroken",
        "ChildBroken",
    }
    for cls in ModelFailure.__subclasses__():
        assert cls("k1", "k2").signatures == (f"{cls.__name__}:k1", f"{cls.__name__}:k2")


_DUMP = (
    "\n"
    + WATCHDOG
    + '{"call": "flush-none", "thread": "0x2", '
    + '"threads": {"0x1": "MainThread", "0x2": "log-foundry-worker", "0x3": "helper"}}\n'
    + "Thread 0x0000000000000002 (most recent call first):\n"
    + '  File "/pkg/log_foundry/sinks/_factory.py", line 9 in build\n'
    + '  File "/pkg/log_foundry/worker.py", line 10 in flush\n'
    + '  File "/elsewhere/tests/model_sinks.py", line 3 in call\n'
    + "\n"
    + "Thread 0x0000000000000003 (most recent call first):\n"
    + '  File "/elsewhere/tests/model_sinks.py", line 4 in park\n'
    + "\n"
    + "Current thread 0x0000000000000001 (most recent call first):\n"
    + '  File "/pkg/log_foundry/_lifecycle.py", line 1 in _swap_sink\n'
)


def test_the_hang_signature_names_the_innermost_library_frame() -> None:
    """The verdict names the hung thread's innermost frame under the package, or ``@none``."""
    signature, stacks = hang_signature(_DUMP, "/pkg/log_foundry")
    assert signature == "HangFound:flush-none@sinks._factory.build"
    assert stacks["log-foundry-worker"] == ("sinks._factory.build", "worker.flush")
    assert stacks["helper"] == ()
    assert stacks["MainThread"] == ("_lifecycle._swap_sink",)
    parked = _DUMP.replace('"thread": "0x2"', '"thread": "0x3"')
    assert hang_signature(parked, "/pkg/log_foundry")[0] == "HangFound:flush-none@none"
    assert not model_oracles.has_watchdog_line("!ValueError: boom " + _DUMP.strip())


def test_the_margin_line_reads_passing_cells_only() -> None:
    """The worst margin and its id are named; other phases and unmarked reports are ignored."""

    def report(nodeid: str, when: str, *props: tuple[str, object]) -> SimpleNamespace:
        return SimpleNamespace(nodeid=nodeid, when=when, user_properties=list(props))

    reports = [
        report("a", "call", (MARGIN, "0.010")),
        report("b", "call", (MARGIN, "0.250"), ("other", "x")),
        report("c", "setup", (MARGIN, "0.900")),
        report("d", "call"),
    ]
    line = margin_line(reports)
    assert line is not None
    assert line.startswith("model cells:")
    assert " 0.250 s at b " in line
    assert "within" in line
    assert margin_line([report("d", "call")]) is None
    above = margin_line([report("e", "call", (MARGIN, str(MARGIN_REDERIVE + 0.1)))])
    assert above is not None
    assert "ABOVE" in above


# -- the child runner -----------------------------------------------------------------------


def _parks(run: ChildRun) -> None:
    """Parks on a held lock inside a call given no timeout."""
    lock = threading.Lock()
    lock.acquire()
    run.call("parked", 0.0, lock.acquire)


def _raises(run: ChildRun) -> None:
    """Raises out of the body, outside any call."""
    del run
    raise ValueError("out of the cell's own code")


def _segfaults(run: ChildRun) -> None:
    """Ends the child with ``SIGSEGV``."""
    del run
    os.kill(os.getpid(), signal.SIGSEGV)


def _returns(run: ChildRun) -> None:
    """Returns at once."""
    del run


def _never_reaches(run: ChildRun) -> None:
    """Declares a site and never visits it."""
    run.expect_site()


def _call_raises(run: ChildRun) -> None:
    """Makes a call whose work raises."""

    def boom() -> None:
        raise RuntimeError("inside the call")

    run.call("boom", 0.0, boom)


def _forked_child_parks(run: ChildRun) -> None:
    """Forks a child that parks inside a call."""

    def child(inner: ChildRun) -> dict[str, object]:
        _parks(inner)
        return {}

    run.fork(child)


@pytest.mark.parametrize(
    ("body", "expected"),
    [
        pytest.param(_parks, frozenset({"HangFound:parked@none"}), id="parks"),
        pytest.param(_raises, frozenset({"ChildCrashed:raised-ValueError"}), id="raises"),
        pytest.param(_segfaults, frozenset({"ChildCrashed:SIGSEGV"}), id="segfaults"),
        pytest.param(_returns, frozenset(), id="returns"),
        pytest.param(_never_reaches, frozenset({"NotExercised:site"}), id="never-reached"),
        pytest.param(_call_raises, frozenset({"CallRaised:boom"}), id="call-raises"),
        pytest.param(_forked_child_parks, frozenset({"ChildBroken:hung"}), id="child-parks"),
    ],
)
def test_the_child_runner_reports_each_ending_by_signature(
    body: object, expected: frozenset[str]
) -> None:
    """FR-002's runner corpus: each body's whole verdict, and a hang's stacks in its text."""
    outcome = run_body(body)  # type: ignore[arg-type]
    assert outcome.verdict == expected, outcome.text
    if body is _parks:
        assert outcome.text.count("Thread 0x") + outcome.text.count("thread 0x") >= 2
        assert "model-watchdog" in outcome.text
    if body is _returns:
        assert outcome.file is not None
        assert outcome.margin is None


def test_a_child_ended_by_its_alarm_with_no_watchdog_line_is_a_silent_hang() -> None:
    """A child that dies of its alarm with nothing in flight reads ``HangFound:silent``."""

    def sleeps(run: ChildRun) -> None:
        del run
        time.sleep(30)

    assert run_body(sleeps, timeout=1).verdict == frozenset({"HangFound:silent"})


def test_every_oracle_runs_whatever_the_others_found() -> None:
    """A raising call, an unreached site and a failing oracle all reach the verdict."""

    def three(run: ChildRun) -> None:
        run.expect_site()
        _call_raises(run)
        run.check(check_end, "RUNNING", 0)

    outcome = run_body(three)
    assert outcome.verdict == frozenset(
        {"CallRaised:boom", "NotExercised:site", "StateBroken:end"}
    ), outcome.text


def test_a_call_waiting_on_sink_code_elsewhere_is_judged_on_its_own_time() -> None:
    """A call given no timeout that waits two seconds on another thread's sink code is silent."""

    def waits(run: ChildRun) -> None:
        entered = threading.Event()

        def sink_code() -> None:
            with run.sink_code():
                entered.set()
                time.sleep(2.0)

        helper = threading.Thread(target=sink_code)
        helper.start()
        entered.wait(5.0)
        run.call("waits", 0.0, helper.join)

    outcome = run_body(waits)
    assert outcome.verdict == frozenset(), outcome.text


# -- the source gates -----------------------------------------------------------------------

_SKIPS = frozenset({"skip", "skipif", "importorskip"})


def _named(node: ast.AST) -> str | None:
    """Returns the name an identifier node spells, or ``None``.

    Args:
      node: Any node.

    Returns:
      A ``Name``'s id, an ``Attribute``'s attribute, or an imported alias's last part.

    Raises:
      None.
    """
    if isinstance(node, ast.Name):
        return node.id
    if isinstance(node, ast.Attribute):
        return node.attr
    if isinstance(node, ast.alias):
        return node.asname or node.name.rsplit(".", 1)[-1]
    return None


def skip_offenders(source: str) -> list[str]:
    """Returns every skip and every ``xfail`` that is not strict with a ``raises=`` in a source.

    Identifiers are read, never text, so the words in a string or a docstring are not sites. An
    ``xfail`` whose ``run=`` is anything but a literal ``True`` is a skip in practice, since it
    may not run the test, so it offends however strict it is, and so does one spreading
    ``**`` keywords, which could carry such a ``run=``.

    Args:
      source: A module's text.

    Returns:
      One entry per offending identifier.

    Raises:
      SyntaxError: If the source does not parse.
    """
    tree = ast.parse(source)
    strict: set[int] = set()
    for node in ast.walk(tree):
        if isinstance(node, ast.Call) and _named(node.func) == "xfail":
            keywords = {keyword.arg: keyword.value for keyword in node.keywords}
            flag = keywords.get("strict")
            runs = keywords.get("run", ast.Constant(True))
            if (
                isinstance(flag, ast.Constant)
                and flag.value is True
                and "raises" in keywords
                and None not in keywords
                and isinstance(runs, ast.Constant)
                and runs.value is True
            ):
                strict.add(id(node.func))
    offenders: list[str] = []
    for node in ast.walk(tree):
        name = _named(node)
        if name in _SKIPS:
            offenders.append(f"{name} at line {getattr(node, 'lineno', 0)}")
        elif name == "xfail" and id(node) not in strict:
            offenders.append(f"a non-strict xfail at line {getattr(node, 'lineno', 0)}")
    return offenders


def fork_offenders(source: str) -> list[str]:
    """Returns every fork in a source that does not go through ``run_in_child``.

    Args:
      source: A module's text.

    Returns:
      One entry per call to ``os.fork`` or ``os.forkpty``, import of either, and import of
      ``multiprocessing``.

    Raises:
      SyntaxError: If the source does not parse.
    """
    offenders: list[str] = []
    for node in ast.walk(ast.parse(source)):
        if isinstance(node, ast.Attribute) and node.attr in {"fork", "forkpty"}:
            if isinstance(node.value, ast.Name) and node.value.id == "os":
                offenders.append(f"os.{node.attr} at line {node.lineno}")
        elif isinstance(node, ast.ImportFrom) and node.module == "os":
            if any(alias.name in {"fork", "forkpty"} for alias in node.names):
                offenders.append(f"a fork imported at line {node.lineno}")
        elif isinstance(node, ast.Import | ast.ImportFrom):
            modules = (
                [alias.name for alias in node.names]
                if isinstance(node, ast.Import)
                else [node.module or ""]
            )
            if any(module.split(".")[0] == "multiprocessing" for module in modules):
                offenders.append(f"multiprocessing at line {node.lineno}")
    return offenders


_RUNNER = "test_fork_lifecycle"
_RUNNER_NAMES = frozenset({"run_in_child", "_child_pipe"})
_MODEL_MODULES = frozenset({"model_oracles", "model_sinks", "model_pins"})


def import_offenders(source: str, local: frozenset[str]) -> list[str]:
    """Returns every import from ``tests/`` other than the child runner and the model files.

    Args:
      source: A module's text.
      local: The module names ``tests/`` holds.

    Returns:
      One entry per module imported from ``tests/`` other than the runner and the model
      helpers, and per name taken from the runner other than ``run_in_child`` and
      ``_child_pipe``, by ``from`` import or by attribute.

    Raises:
      SyntaxError: If the source does not parse.
    """
    offenders: list[str] = []
    for node in ast.walk(ast.parse(source)):
        if isinstance(node, ast.Import):
            for alias in node.names:
                top = alias.name.split(".")[0]
                if top in local and top not in _MODEL_MODULES | {_RUNNER}:
                    offenders.append(f"import {alias.name} at line {node.lineno}")
        elif isinstance(node, ast.ImportFrom) and node.level == 0 and node.module:
            top = node.module.split(".")[0]
            if top == _RUNNER:
                taken = {alias.name for alias in node.names} - _RUNNER_NAMES
                offenders += [f"{_RUNNER}.{name} at line {node.lineno}" for name in sorted(taken)]
            elif top in local and top not in _MODEL_MODULES:
                offenders.append(f"from {node.module} at line {node.lineno}")
        elif (
            isinstance(node, ast.Attribute)
            and isinstance(node.value, ast.Name)
            and node.value.id == _RUNNER
            and node.attr not in _RUNNER_NAMES
        ):
            offenders.append(f"{_RUNNER}.{node.attr} at line {node.lineno}")
    return offenders


def _local_modules() -> frozenset[str]:
    """Returns the module names ``tests/`` holds.

    Args:
      None.

    Returns:
      The stems of ``tests/*.py``.

    Raises:
      None.
    """
    return frozenset(path.stem for path in TESTS.glob("*.py"))


def _model_sources(names: tuple[str, ...]) -> dict[str, str]:
    """Reads the named model files, failing when one is missing so the roster cannot shrink.

    Args:
      names: File names under ``tests/``.

    Returns:
      Each file's text by name.

    Raises:
      None.
    """
    missing = [name for name in names if not (TESTS / name).is_file()]
    assert not missing, f"a model file is missing: {missing}"
    return {name: (TESTS / name).read_text(encoding="utf-8") for name in names}


def test_the_model_files_hold_no_skip_and_no_xfail_that_is_not_strict() -> None:
    """FR-004: no ``skip``, ``skipif``, ``importorskip`` or non-strict ``xfail`` in the files."""
    offenders = {name: skip_offenders(text) for name, text in _model_sources(MODEL_FILES).items()}
    assert not any(offenders.values()), offenders


@pytest.mark.parametrize(
    ("source", "refused"),
    [
        ("pytest.mark.xfail(strict=True, raises=E, reason='r')", False),
        ("'skip and xfail in a string'", False),
        ("pytest.mark.skip(reason='r')", True),
        ("pytest.skip('r')", True),
        ("pytest.mark.skipif(True, reason='r')", True),
        ("pytest.importorskip('x')", True),
        ("from pytest import skip", True),
        ("pytest.mark.xfail", True),
        ("pytest.mark.xfail(strict=False, raises=E)", True),
        ("pytest.mark.xfail(strict=True)", True),
        ("pytest.mark.xfail(strict=True, raises=E, run=True)", False),
        ("pytest.mark.xfail(strict=True, raises=E, run=False)", True),
        ("pytest.mark.xfail(strict=True, raises=E, run=flag)", True),
        ("pytest.mark.xfail(strict=True, raises=E, **options)", True),
        ("pytest.xfail('r')", True),
    ],
)
def test_the_skip_rule_can_actually_fail(source: str, refused: bool) -> None:
    """The skip rule's accepted and rejected samples."""
    assert bool(skip_offenders(source)) is refused


def test_every_fork_in_the_model_files_goes_through_run_in_child() -> None:
    """FR-002: no model file forks except through ``run_in_child``.

    The suite's fork lint globs ``test_*.py``, so it never reads a ``model_*.py`` helper; this
    reads them all. A subprocess that starts a new interpreter is not a fork of the test process.
    """
    offenders = {name: fork_offenders(text) for name, text in _model_sources(MODEL_FILES).items()}
    assert not any(offenders.values()), offenders


@pytest.mark.parametrize(
    ("source", "refused"),
    [
        ("run_in_child(work, timeout=60)", False),
        ("'os.fork() in a string'", False),
        ("os.fork()", True),
        ("os.forkpty()", True),
        ("from os import fork", True),
        ("import multiprocessing", True),
        ("from multiprocessing import Process", True),
    ],
)
def test_the_fork_rule_can_actually_fail(source: str, refused: bool) -> None:
    """The fork rule's accepted and rejected samples."""
    assert bool(fork_offenders(source)) is refused


def test_the_model_files_import_from_tests_only_the_child_runner() -> None:
    """FR-005: the files a run at an older commit imports take only the runner from ``tests/``.

    Scoped to those files, so a later spec's additions to this corpus are not refused.
    """
    local = _local_modules()
    offenders = {
        name: import_offenders(text, local) for name, text in _model_sources(COPIED_FILES).items()
    }
    assert not any(offenders.values()), offenders


@pytest.mark.parametrize(
    ("source", "refused"),
    [
        ("import test_fork_lifecycle\ntest_fork_lifecycle._child_pipe", False),
        ("from test_fork_lifecycle import run_in_child", False),
        ("import model_oracles\nimport log_foundry", False),
        ("from test_fork_lifecycle import _Child", True),
        ("import test_fork_lifecycle\ntest_fork_lifecycle.CHILD_TIMEOUT", True),
        ("from conftest import install_worker", True),
        ("import test_invariants_model", True),
    ],
)
def test_the_import_rule_can_actually_fail(source: str, refused: bool) -> None:
    """The import rule's accepted and rejected samples."""
    local = frozenset({"conftest", "test_fork_lifecycle", "test_invariants_model", *_MODEL_MODULES})
    assert bool(import_offenders(source, local)) is refused


def test_a_cell_runs_in_a_child_with_the_cell_timeout(monkeypatch: pytest.MonkeyPatch) -> None:
    """FR-002: a cell's child is made by ``model_sinks.run_in_child`` with the literal 60."""
    seen: list[int] = []

    def spy(work: object, *, timeout: int) -> SimpleNamespace:
        del work
        seen.append(timeout)
        return SimpleNamespace(finished=False, blocked=True, status=0, output="")

    monkeypatch.setattr(model_sinks, "run_in_child", spy)
    outcome = test_model_cells.run_cell(Cell("reentrant", "emit", "orphan", ("info",)))
    assert outcome.verdict == frozenset({"HangFound:silent"})
    assert seen == [60]


# -- the personalities --------------------------------------------------------------------


class _Asked:
    """Hooks that record every visit they are asked about and answer as a rule says.

    Attributes:
      asked: ``(site, writes at the ask, lock held at the ask, inside a script at the ask)``.
      supplied: Every sink ``new_sink`` returned.
    """

    def __init__(self, answer: object = None) -> None:
        """Builds the hooks over a rule ``(site, nth visit to it) -> script``."""
        self.answer = answer
        self.asked: list[tuple[str, int, bool, bool]] = []
        self.supplied: list[object] = []

    def script(self, sink: object, site: str) -> tuple[str, ...] | None:
        """Records the visit, then answers by the rule."""
        lock = getattr(sink, "_lock", None)
        held = bool(lock is not None and lock.locked())
        writes = int(getattr(sink, "writes", -1))
        self.asked.append((site, writes, held, model_sinks.current().in_script()))
        nth = sum(1 for asked in self.asked if asked[0] == site)
        return self.answer(site, nth) if callable(self.answer) else None

    def new_sink(self) -> object:
        """Supplies a quiet ``reentrant`` sink and records it."""
        sink = Reentrant(_Asked())
        self.supplied.append(sink)
        return sink


def _orphan(run: ChildRun) -> None:
    """Logs once outside a span, through the run's timer."""
    run.count("info")
    run.call("info", 0.0, lambda: log_foundry.info("orphan"))


def test_a_reentrant_sink_asks_its_hooks_at_every_visit() -> None:
    """FR-001: hooks answering at the second ``emit`` visit run the script then, not at the first.

    Two ``info()`` calls make two visits; the script's own ``info`` makes a third write, whose
    visit is inside the script and so is not asked.
    """

    def body(run: ChildRun) -> None:
        hooks = _Asked(lambda site, nth: ("info",) if site == "emit" and nth == 2 else None)
        sink = Reentrant(hooks)
        run.call("configure", 5.0, lambda: install_sink(sink))
        _orphan(run)
        _orphan(run)
        run.prop(
            "emits", json.dumps([writes for site, writes, _, _ in hooks.asked if site == "emit"])
        )
        run.prop("writes", sink.writes)

    outcome = run_body(body)
    assert outcome.verdict == frozenset(), outcome.text
    assert json.loads(outcome.properties["emits"]) == [1, 2]
    assert outcome.properties["writes"] == "3"


def test_a_scripts_configure_installs_the_sink_its_hooks_supply() -> None:
    """FR-001: a ``configure+configure`` script asks ``new_sink`` twice and installs the second."""

    def body(run: ChildRun) -> None:
        hooks = _Asked(lambda site, nth: ("configure", "configure") if site == "emit" else None)
        sink = Reentrant(hooks)
        run.call("configure", 5.0, lambda: install_sink(sink))
        _orphan(run)
        _orphan(run)
        run.prop("supplied", len(hooks.supplied))
        run.prop("last", json.dumps([s.count("orphan") for s in hooks.supplied]))  # type: ignore[attr-defined]

    outcome = run_body(body)
    assert outcome.verdict == frozenset(), outcome.text
    assert outcome.properties["supplied"] == "2"
    assert json.loads(outcome.properties["last"]) == [0, 1]


def test_a_factory_asks_its_hooks_at_every_build() -> None:
    """FR-001: a ``factory``'s callable asks its hooks each time the library builds a sink."""

    def body(run: ChildRun) -> None:
        hooks = _Asked()
        build = factory(hooks)
        for _ in range(2):
            run.call(
                "configure",
                5.0,
                lambda: log_foundry.configure(service="m", sink_factory=lambda: build()),
            )
            _orphan(run)
        run.prop("builds", sum(1 for site, *_ in hooks.asked if site == "factory"))

    outcome = run_body(body)
    assert outcome.verdict == frozenset(), outcome.text
    assert outcome.properties["builds"] == "2"


def test_a_thread_inside_a_script_starts_no_second_script() -> None:
    """FR-001: a visit by a thread already inside a script does not call the ``script`` hook.

    Hooks that answer at every visit are asked once for the first ``emit``; the script's own
    ``info`` writes again from inside the script, and that visit returns without asking, so no
    answer is drawn and discarded during a script.
    """

    def body(run: ChildRun) -> None:
        hooks = _Asked(lambda site, nth: ("info",) if site == "emit" else None)
        sink = Reentrant(hooks)
        run.call("configure", 5.0, lambda: install_sink(sink))
        _orphan(run)
        run.prop("emits", sum(1 for site, *_ in hooks.asked if site == "emit"))
        run.prop("inside", sum(1 for *_, inside in hooks.asked if inside))
        run.prop("writes", sink.writes)

    outcome = run_body(body)
    assert outcome.verdict == frozenset(), outcome.text
    assert outcome.properties["emits"] == "1"
    assert outcome.properties["inside"] == "0"
    assert outcome.properties["writes"] == "2"


def test_no_personality_holds_its_lock_where_its_code_runs() -> None:
    """FR-001: at every site a script can run from, the personality's own lock is free."""

    def body(run: ChildRun) -> None:
        hooks = _Asked()
        sink = Reentrant(hooks)
        run.call("configure", 5.0, lambda: install_sink(sink))
        _orphan(run)
        run.call("shutdown", 3.0, lambda: log_foundry.shutdown(timeout=3.0))
        build = factory(hooks)
        run.call("configure", 5.0, lambda: log_foundry.configure(service="m", sink_factory=build))
        _orphan(run)
        run.prop("sites", json.dumps(sorted({site for site, *_ in hooks.asked})))
        run.prop("held", sum(1 for _, _, held, _ in hooks.asked if held))

    outcome = run_body(body)
    assert outcome.verdict == frozenset(), outcome.text
    assert set(json.loads(outcome.properties["sites"])) >= {"setter", "emit", "close", "factory"}
    assert outcome.properties["held"] == "0"


def test_a_cell_whose_site_is_never_reached_is_not_exercised() -> None:
    """FR-001: a cell cannot pass by doing nothing; an unreached site is ``NotExercised:site``."""
    cell = Cell("reentrant", "nowhere", "orphan", ("info",))
    outcome = run_body(functools.partial(cell_body, cell=cell))
    assert outcome.verdict == frozenset({"NotExercised:site"}), outcome.text


def test_a_swap_emit_gate_that_runs_out_is_not_exercised() -> None:
    """FR-001: a ``swap-emit`` gate with no sink change to open a token is ``NotExercised:gate``."""

    def body(run: ChildRun) -> None:
        hooks = CellHooks(Cell("reentrant", "swap-emit", "worker", ("info",)), gate=0.2)
        hooks.first = Reentrant(hooks)
        run.call("configure", 5.0, lambda: install_sink(hooks.first))
        run.count("span")
        run.call("span", 0.0, model_sinks._model_span)
        run.call("reach-flush", 10.0, lambda: log_foundry.flush(timeout=10.0))
        run.call("shutdown", 5.0, lambda: log_foundry.shutdown(timeout=5.0))

    outcome = run_body(body)
    assert outcome.verdict == frozenset({"NotExercised:gate"}), outcome.text


_HELD_PLANT = '''"""Plants a held cell for the margin-line test, so it needs no live entry."""

import dataclasses

import model_pins

HELD = model_pins.Cell("reentrant", "emit", "worker", ("info",))
VERDICT = frozenset({"Stalled:info"})
model_pins.PINS = ()
model_pins.DEPARTURES = (
    model_pins.Departure("planted", (HELD,), VERDICT, ("docs/architecture.md", "planted")),
)


def pytest_collection_modifyitems(session, config, items):
    """Makes the held cell read its entry's verdict, with the worst margin of the session."""
    import test_model_cells

    run = test_model_cells.run_cell

    def run_cell(cell):
        outcome = run(cell)
        if cell == HELD:
            return dataclasses.replace(outcome, verdict=VERDICT, margin=0.4)
        return outcome

    test_model_cells.run_cell = run_cell
'''
"""A plugin for the nested session: a planted departure whose cell reads its verdict (SPEC-121).

Loaded with ``-p`` before ``tests/test_model_cells.py`` is imported, so its marks are built from
the planted register, and the margin it reports is larger than any real cell's.
"""


@pytest.mark.parametrize("workers", [["-n", "0"], []], ids=["serial", "distributed"])
def test_the_session_prints_the_worst_margin_line(
    workers: list[str], tmp_path: pathlib.Path
) -> None:
    """FR-003: one line names the worst margin over passing cells, under ``-n 0`` and ``-n 12``.

    A nested session over one passing cell and one held cell, from the repo root with this
    interpreter. The held cell's margin is not in the line, though it is the session's largest.
    The held cell is planted by :data:`_HELD_PLANT` rather than read from the live register, so
    the test does not depend on a red cell existing (SPEC-121). The nested session is a new
    interpreter started with ``subprocess``, not a fork of this process. SPEC-086 FR-001 adds one
    gating model run to the same session, whose own line names it and which the cells' line does
    not read; the model's switches are dropped from the nested environment so a developer's soak
    settings cannot rename that run.
    """
    (tmp_path / "spec121_held_plant.py").write_text(_HELD_PLANT, encoding="utf-8")
    passing = "tests/test_model_cells.py::test_cell[reentrant-emit-orphan-info]"
    pinned = "tests/test_model_cells.py::test_cell[reentrant-emit-worker-info]"
    env = _nested_env()
    env["PYTHONPATH"] = os.pathsep.join([str(tmp_path), str(TESTS)])
    gating = (
        "tests/test_invariants_model.py::test_the_sequential_driver_holds_the_state_table[seed0]"
    )
    result = subprocess.run(  # noqa: S603
        [
            sys.executable,
            "-m",
            "pytest",
            "-p",
            "no:cacheprovider",
            "-p",
            "spec121_held_plant",
            "-q",
            *workers,
            passing,
            pinned,
            gating,
        ],
        cwd=TESTS.parent,
        env=env,
        capture_output=True,
        text=True,
        timeout=600,
        check=False,
    )
    lines = [line for line in result.stdout.splitlines() if line.startswith("model cells:")]
    gate = [line for line in result.stdout.splitlines() if line.startswith("model gate:")]
    assert result.returncode == 0, result.stdout[-4000:] + result.stderr[-2000:]
    assert "2 passed, 1 xfailed" in result.stdout, result.stdout[-2000:]
    assert len(lines) == 1, result.stdout[-4000:]
    assert "reentrant-emit-orphan-info]" in lines[0]
    assert "reentrant-emit-worker-info]" not in lines[0]
    assert len(gate) == 1, result.stdout[-4000:]
    assert "::test_the_sequential_driver_holds_the_state_table[seed0] (" in gate[0], gate


def _nested_env(**switches: str) -> dict[str, str]:
    """Returns this environment for a nested session, without pytest's or the model's variables.

    Args:
      **switches: Model switches to set, by variable name.

    Returns:
      The environment.

    Raises:
      None.
    """
    env = {
        name: value
        for name, value in os.environ.items()
        if not name.startswith(("PYTEST_", "LOG_FOUNDRY_MODEL_"))
    }
    env.update(switches)
    return env


# -- the table, its pins and its departures -----------------------------------------------


def test_the_table_and_the_pins_hold_these_counts() -> None:
    """FR-001 and FR-004: the generated table's size and the register's arithmetic, as literals."""
    table = cells()
    by = {
        name: sum(1 for cell in table if cell.personality == name)
        for name in ("reentrant", "factory", "forker", "waiter")
    }
    assert by == {"reentrant": 504, "factory": 112, "forker": 9, "waiter": 12}
    assert len(table) == 637
    assert [pin.name for pin in PINS] == [], "SPEC-121 moved `fork-mid-swap` to a departure"
    assert [departure.name for departure in DEPARTURES] == ["fork-mid-swap"], (
        "the live departures changed: once a departing cell is fixed and its departure removed, "
        "with its record struck, write the register's new counts here (SPEC-121)"
    )
    entered = [cell for cell in table if entry_of(cell) is not None]
    held = [cell for cell in table if withheld(cell)]
    assert len(entered) == 1, "SPEC-116 resolved the two orphan-arm-in-close cells (was 3)"
    assert len(held) == 0, "and with `drain-flush` and `nested-shutdown` gone, nothing is withheld"
    assert len(table) - len(entered) - len(held) == 636, "every other cell runs in no entry"
    assert len(scheduled()) == 637, "every cell is scheduled, an entered one included"


def test_every_cell_id_is_unique_and_spells_its_cell() -> None:
    """FR-001: one id per cell, ``personality-site-path-script`` with ``+`` between operations."""
    ids = [cell_id(cell) for cell in cells()]
    assert len(set(ids)) == len(ids)
    assert "reentrant-emit-worker-flush+shutdown" in ids
    assert "factory-factory-orphan-span+flush-none" in ids


def open_item_leads(text: str | None = None) -> list[str]:
    """Returns the bold lead of every bullet between ``### Open`` and ``### Resolved`` in §12.

    A lead wraps across lines there, so it is read across the wrap, and whitespace collapsed. A
    struck bullet (``- ~~**...**~~``) is not a lead.

    Args:
      text: ``docs/architecture.md``'s text, or ``None`` to read the file; SPEC-099 passes a
        scratch copy to show its open-item check failing.

    Returns:
      The leads, in order.
    """
    if text is None:
        text = (TESTS.parent / "docs" / "architecture.md").read_text(encoding="utf-8")
    section = text.split("\n### Open\n", 1)[1].split("\n### Resolved\n", 1)[0]
    leads: list[str] = []
    for bullet in re.split(r"\n(?=- )", "\n" + section):
        if bullet.startswith("- **"):
            lead = bullet[len("- **") :].split("**", 1)[0]
            leads.append(" ".join(lead.split()))
    return leads


ARCHITECTURE = "docs/architecture.md"
"""The file whose §12 holds every pin's item and whose §13 holds a departure's phrase."""


def _section_13(text: str) -> str:
    """Returns the text between ``## 13.`` and ``## 14.``, empty when ``## 13.`` is missing.

    Args:
      text: ``docs/architecture.md``'s text.

    Returns:
      Its §13.

    Raises:
      None.
    """
    if "\n## 13." not in text:
        return ""
    return text.split("\n## 13.", 1)[1].split("\n## 14.", 1)[0]


def register_faults(
    pins: Iterable[Pin],
    departures: Iterable[Departure],
    table: Iterable[Cell],
    texts: Mapping[str, str],
) -> list[str]:
    """Returns one line per problem with the model register; empty when it is sound (SPEC-121).

    Every pinned and departing cell is a cell of the table, in one entry only; every pin's item
    is the bold lead of an open §12 bullet, neither struck nor absent; every departure's record
    file was read and its phrase is in it once whitespace is collapsed, and a phrase whose file is
    ``docs/architecture.md`` sits in its §13, between ``## 13.`` and ``## 14.``, so a struck
    pointer or a *Resolved* paragraph in §12 cannot satisfy it; and no entry expects a crash or an
    empty verdict, since a passing cell has an empty verdict and ``judge`` would read it as the
    entry's, so a fixed cell would xfail for good. It
    reads only ``texts``, a mapping of file to content, so a fixture never touches the repository.

    Args:
      pins: The pins.
      departures: The departures.
      table: The cells the table generates.
      texts: File contents, by repository-relative path.

    Returns:
      The failure lines.

    Raises:
      None.
    """
    generated = set(table)
    pin_list, departure_list = list(pins), list(departures)
    entries: list[Pin | Departure] = [*pin_list, *departure_list]
    lines: list[str] = []
    owners: dict[str, list[str]] = {}
    for entry in entries:
        for cell in entry.cells:
            owners.setdefault(cell_id(cell), []).append(entry.name)
            if cell not in generated:
                lines.append(f"{entry.name} names {cell_id(cell)}, which the table does not hold")
    for name, names in sorted(owners.items()):
        if len(names) > 1:
            lines.append(f"{name} is in {len(names)} entries: {', '.join(names)}")
    leads = conformance_pins.section_12_leads(texts.get(ARCHITECTURE, ""))
    if leads is None:
        lines.append(f"{ARCHITECTURE} has no §12 between `### Open` and `### Resolved`")
    else:
        open_leads, struck = leads
        for pin in pin_list:
            item = " ".join(pin.item.split())
            if item in open_leads:
                continue
            if item in struck:
                lines.append(f"{pin.name}'s item is struck through in §12: {pin.item}")
            else:
                lines.append(f"{pin.name}'s item is not the lead of an open §12 bullet: {pin.item}")
    for departure in departure_list:
        path, phrase = departure.record
        wanted = " ".join(phrase.split())
        if path not in texts:
            lines.append(f"{departure.name}'s record {path} is not in the texts read")
        elif wanted not in " ".join(texts[path].split()):
            lines.append(f"{departure.name}'s phrase is not in {path}: {phrase}")
        elif path == ARCHITECTURE and wanted not in " ".join(_section_13(texts[path]).split()):
            lines.append(f"{departure.name}'s phrase is in {path} but not in its §13: {phrase}")
    lines.extend(
        f"{entry.name} expects a crash: {sorted(entry.verdict)}"
        for entry in entries
        if any(signature.startswith("ChildCrashed:") for signature in entry.verdict)
    )
    lines.extend(
        f"{entry.name} expects an empty verdict, which a passing cell has"
        for entry in entries
        if not entry.verdict
    )
    return lines


def test_the_model_register_is_sound_over_the_repository() -> None:
    """SPEC-121 FR-008: the live register has no fault, read against the repository's own files.

    The §12 reader is held here too: a reader that found no lead would leave a pin's check with
    nothing to compare against, and the soak's tests import it.
    """
    assert len(open_item_leads()) > 20, open_item_leads()
    paths = {ARCHITECTURE, *(departure.record[0] for departure in model_pins.DEPARTURES)}
    texts = {path: (TESTS.parent / path).read_text(encoding="utf-8") for path in paths}
    assert register_faults(model_pins.PINS, model_pins.DEPARTURES, cells(), texts) == []


_MODEL_ARCH = """\
## 12. Open items

### Open

- **An open item whose bold lead wraps
  across two lines** (a finding). Its text.
- ~~**A struck item**~~ closed by an earlier spec.

### Resolved

- ~~**A resolved item**~~ long ago. A phrase only section twelve holds.

## 13. Non-goals

### Known constraints

- **A recorded limit whose lead
  wraps.** And its text.

## 14. Alignment

A phrase past the end of thirteen.
"""
_MODEL_RECORD = "docs/record.md"
_MODEL_TEXTS = {ARCHITECTURE: _MODEL_ARCH, _MODEL_RECORD: "It says a record's phrase that\nwraps."}
_OPEN_LEAD = "An open item whose bold lead wraps across two lines"
_LIMIT = "A recorded limit whose lead wraps"
_A = Cell("reentrant", "setter", "orphan", ("info",))
_B = Cell("reentrant", "setter", "orphan", ("span",))
_GHOST = Cell("ghost", "x", "y", ("info",))
_RED = frozenset({"Stalled:info"})
_CRASH = frozenset({"ChildCrashed:SIGSEGV"})


def _fixture_pin(
    cell: Cell, item: str = _OPEN_LEAD, name: str = "p", verdict: object = _RED
) -> Pin:
    """Builds a fixture pin."""
    return Pin(name, (cell,), verdict, item)  # type: ignore[arg-type]


def _fixture_departure(
    cell: Cell,
    phrase: str = _LIMIT,
    name: str = "d",
    path: str = ARCHITECTURE,
    verdict: object = _RED,
) -> Departure:
    """Builds a fixture departure."""
    return Departure(name, (cell,), verdict, (path, phrase))  # type: ignore[arg-type]


@pytest.mark.parametrize(
    ("pins", "departures", "lines"),
    [
        pytest.param([_fixture_pin(_A)], [_fixture_departure(_B)], [], id="silence"),
        pytest.param(
            [],
            [_fixture_departure(_B, "a record's phrase that wraps", path=_MODEL_RECORD)],
            [],
            id="silence-other-record",
        ),
        pytest.param(
            [_fixture_pin(_GHOST)],
            [],
            ["p names ghost-x-y-info, which the table does not hold"],
            id="pin-cell-outside-table",
        ),
        pytest.param(
            [],
            [_fixture_departure(_GHOST)],
            ["d names ghost-x-y-info, which the table does not hold"],
            id="departure-cell-outside-table",
        ),
        pytest.param(
            [_fixture_pin(_A, name="p"), _fixture_pin(_A, name="q")],
            [],
            ["reentrant-setter-orphan-info is in 2 entries: p, q"],
            id="cell-under-two-pins",
        ),
        pytest.param(
            [],
            [_fixture_departure(_A, name="d"), _fixture_departure(_A, name="e")],
            ["reentrant-setter-orphan-info is in 2 entries: d, e"],
            id="cell-under-two-departures",
        ),
        pytest.param(
            [_fixture_pin(_A)],
            [_fixture_departure(_A)],
            ["reentrant-setter-orphan-info is in 2 entries: p, d"],
            id="cell-under-a-pin-and-a-departure",
        ),
        pytest.param(
            [_fixture_pin(_A, "A struck item")],
            [],
            ["p's item is struck through in §12: A struck item"],
            id="pin-item-struck",
        ),
        pytest.param(
            [_fixture_pin(_A, "An open item whose bold lead wrapps across two lines")],
            [],
            [
                (
                    "p's item is not the lead of an open §12 bullet: "
                    "An open item whose bold lead wrapps across two lines"
                )
            ],
            id="pin-item-absent",
        ),
        pytest.param(
            [_fixture_pin(_A, "A resolved item")],
            [],
            ["p's item is not the lead of an open §12 bullet: A resolved item"],
            id="pin-item-only-resolved",
        ),
        pytest.param(
            [],
            [_fixture_departure(_A, path="docs/absent.md")],
            ["d's record docs/absent.md is not in the texts read"],
            id="record-file-not-read",
        ),
        pytest.param(
            [],
            [_fixture_departure(_A, "a phrase the file lacks")],
            [f"d's phrase is not in {ARCHITECTURE}: a phrase the file lacks"],
            id="phrase-absent",
        ),
        pytest.param(
            [],
            [_fixture_departure(_A, "A phrase only section twelve holds")],
            [
                (
                    f"d's phrase is in {ARCHITECTURE} but not in its §13: "
                    "A phrase only section twelve holds"
                )
            ],
            id="phrase-only-in-section-12",
        ),
        pytest.param(
            [],
            [_fixture_departure(_A, "A phrase past the end of thirteen")],
            [
                (
                    f"d's phrase is in {ARCHITECTURE} but not in its §13: "
                    "A phrase past the end of thirteen"
                )
            ],
            id="phrase-only-in-section-14",
        ),
        pytest.param(
            [_fixture_pin(_A, verdict=_CRASH)],
            [],
            ["p expects a crash: ['ChildCrashed:SIGSEGV']"],
            id="pin-at-a-crash",
        ),
        pytest.param(
            [],
            [_fixture_departure(_A, verdict=_CRASH)],
            ["d expects a crash: ['ChildCrashed:SIGSEGV']"],
            id="departure-at-a-crash",
        ),
        pytest.param(
            [_fixture_pin(_A, verdict=frozenset())],
            [],
            ["p expects an empty verdict, which a passing cell has"],
            id="pin-at-an-empty-verdict",
        ),
        pytest.param(
            [],
            [_fixture_departure(_A, verdict=frozenset())],
            ["d expects an empty verdict, which a passing cell has"],
            id="departure-at-an-empty-verdict",
        ),
    ],
)
def test_the_model_register_faults_name_each_problem_and_only_those(
    pins: list[Pin], departures: list[Departure], lines: list[str]
) -> None:
    """SPEC-121 FR-008: each check's failure line, its reason asserted, and the register's silence.

    A phrase found only in §12, or only past §13, is refused: a departure's record in
    ``docs/architecture.md`` is the §13 entry, never the struck pointer or *Resolved* paragraph
    that names it.
    """
    assert register_faults(pins, departures, cells(), _MODEL_TEXTS) == lines


@pytest.mark.parametrize(
    "texts",
    [
        pytest.param({ARCHITECTURE: "## 12. Open items\n\nnothing here\n"}, id="no-section-12"),
    ],
)
def test_the_model_register_faults_name_a_missing_section_12(texts: dict[str, str]) -> None:
    """SPEC-121 FR-008: an architecture text without §12's two headings is a line, not a pass."""
    assert register_faults([_fixture_pin(_A)], [], cells(), texts) == [
        f"{ARCHITECTURE} has no §12 between `### Open` and `### Resolved`"
    ]


def test_with_the_pins_emptied_nothing_is_withheld_and_every_cell_is_scheduled(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """FR-004 and SPEC-121: the withheld set is computed from ``PINS`` and ``DEPARTURES`` alone."""
    monkeypatch.setattr(model_pins, "PINS", ())
    monkeypatch.setattr(model_pins, "DEPARTURES", ())
    assert not any(withheld(cell) for cell in cells())
    assert scheduled() == cells()


def test_everything_withheld_repeats_a_pinned_operation_or_its_sibling() -> None:
    """FR-004: a withheld cell shares its place with a one-operation held cell and its operation."""
    entries: tuple[Pin | Departure, ...] = (*model_pins.PINS, *model_pins.DEPARTURES)
    for cell in cells():
        if not withheld(cell):
            continue
        assert entry_of(cell) is None
        place = (cell.personality, cell.site, cell.path)
        reasons = [
            entry
            for entry in entries
            for held in entry.cells
            if len(held.script) == 1
            and (held.personality, held.site, held.path) == place
            and len(cell.script) > 1
            and (held.script[0] in cell.script or entry.sibling in cell.script)
        ]
        assert reasons, cell_id(cell)


def test_a_departing_cell_is_never_withheld_by_another_entry(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """SPEC-121 FR-008: a cell a departure names runs, even where another entry would withhold it.

    A pin on ``reentrant``/``emit``/``worker``/``flush-none`` withholds the two-operation scripts
    holding ``flush-none`` there. A departure on one of them names it, so it is scheduled and
    marked: read through ``pin_of`` alone, the guard would withhold it, and the departure's cell
    would leave the run with nothing to say so.
    """
    held = Cell("reentrant", "emit", "worker", ("flush-none",))
    departing = Cell("reentrant", "emit", "worker", ("flush-none", "info"))
    pin = Pin("x", (held,), frozenset({"Stalled:flush-none"}), "an item")
    departure = Departure("y", (departing,), frozenset({"Stalled:info"}), ("f", "phrase"))
    monkeypatch.setattr(model_pins, "PINS", (pin,))
    monkeypatch.setattr(model_pins, "DEPARTURES", (departure,))
    assert withheld(Cell("reentrant", "emit", "worker", ("flush-none", "span")))
    assert not withheld(departing)
    assert departing in model_pins.scheduled()
    assert departing in _marked(test_model_cells._params())


def test_a_planted_departure_withholds_what_a_pin_would(monkeypatch: pytest.MonkeyPatch) -> None:
    """SPEC-121 FR-008: a departure on a one-operation cell withholds exactly what a pin there does.

    Planted with a sibling, so both of the rule's halves are exercised: 24 two-operation scripts
    at ``reentrant``/``emit``/``worker`` hold ``flush-none`` or ``flush``.
    """
    held = Cell("reentrant", "emit", "worker", ("flush-none",))
    pin = Pin("x", (held,), frozenset({"Stalled:flush-none"}), "an item", sibling="flush")
    departure = Departure(
        "x", (held,), frozenset({"Stalled:flush-none"}), ("f", "phrase"), sibling="flush"
    )
    monkeypatch.setattr(model_pins, "PINS", (pin,))
    monkeypatch.setattr(model_pins, "DEPARTURES", ())
    by_pin = {cell for cell in cells() if withheld(cell)}
    monkeypatch.setattr(model_pins, "PINS", ())
    monkeypatch.setattr(model_pins, "DEPARTURES", (departure,))
    by_departure = {cell for cell in cells() if withheld(cell)}
    assert len(by_pin) == 24, len(by_pin)
    assert by_departure == by_pin
    assert entry_of(held) is departure
    assert len(model_pins.scheduled()) == 613


def test_a_pins_one_operation_sibling_script_is_scheduled(monkeypatch: pytest.MonkeyPatch) -> None:
    """FR-004: the bare sibling runs, as the cell whose finite timeout spends its budget waiting.

    SPEC-097 removed the last two pins that named a sibling, ``drain-flush`` and
    ``nested-shutdown``, so the rule is held against those two pins as they stood, planted for
    the length of this test: the withholding is computed from :data:`model_pins.PINS` at each
    call, and a later pin with a sibling meets the same rule.
    """
    planted = (
        model_pins.Pin(
            "drain-flush",
            (
                Cell("reentrant", "emit", "worker", ("flush-none",)),
                Cell("reentrant", "swap-emit", "worker", ("flush-none",)),
                Cell("factory", "factory", "worker", ("flush-none",)),
            ),
            frozenset({"HangFound:flush-none@worker._flush_marked"}),
            "`flush()` called on the drain thread waits on itself",
            sibling="flush",
        ),
        model_pins.Pin(
            "nested-shutdown",
            tuple(
                Cell("reentrant", site, path, ("shutdown-none",))
                for site in ("close", "swap-close")
                for path in model_pins.PATHS
            ),
            frozenset({"Stalled:shutdown-none"}),
            "`shutdown()` called from a sink's own `close()` waits out the closer grace",
            sibling="shutdown",
        ),
    )
    monkeypatch.setattr(model_pins, "PINS", planted)
    assert not [pin.name for pin in PINS if pin.sibling is not None], "no live pin has a sibling"
    expected = {
        Cell(held.personality, held.site, held.path, (pin.sibling,))
        for pin in planted
        if pin.sibling is not None
        for held in pin.cells
        if len(held.script) == 1
    }
    assert {cell_id(cell) for cell in expected} == {
        "reentrant-emit-worker-flush",
        "reentrant-swap-emit-worker-flush",
        "factory-factory-worker-flush",
        "reentrant-close-orphan-shutdown",
        "reentrant-close-worker-shutdown",
        "reentrant-swap-close-orphan-shutdown",
        "reentrant-swap-close-worker-shutdown",
    }
    assert not [cell_id(cell) for cell in expected if model_pins.withheld(cell)]
    assert expected <= set(model_pins.scheduled())
    assert len(model_pins.scheduled()) == 469, "the planted pins withhold their 168 cells again"


def test_a_pinned_cell_is_an_expected_failure_only_at_its_pins_verdict() -> None:
    """FR-004: the pure decision behind the strict mark, on a fixture pin, since PINS is empty."""
    pin = Pin("p", (_A,), frozenset({"ChildBroken:two-sinks"}), "an item")
    with pytest.raises(PinnedVerdict):
        judge(pin, pin.verdict, "")
    for other in (frozenset(), frozenset({"Stalled:info"}), pin.verdict | {"Stalled:info"}):
        with pytest.raises(AssertionError) as caught:
            judge(pin, other, "")
        assert not isinstance(caught.value, PinnedVerdict)
    judge(None, frozenset(), "")
    with pytest.raises(AssertionError):
        judge(None, frozenset({"Stalled:info"}), "")
    crashed = model_pins.Pin("p", (), frozenset({"ChildCrashed:SIGSEGV"}), "item")
    with pytest.raises(AssertionError) as caught:
        judge(crashed, crashed.verdict, "")
    assert not isinstance(caught.value, PinnedVerdict)


def test_a_departing_cell_is_an_expected_failure_only_at_its_departures_verdict() -> None:
    """SPEC-121 FR-008: the departure twin of the judge test, on a fixture departure.

    At its exact verdict it raises ``PinnedVerdict``; fixed, at another verdict, or at its verdict
    and one more, it fails with text naming the departure; and a crash is never expected.
    """
    departure = Departure(
        "d-fixture", (_A,), frozenset({"ChildBroken:two-sinks"}), (ARCHITECTURE, "a phrase")
    )
    with pytest.raises(PinnedVerdict, match=r"d-fixture: departs as docs/architecture\.md"):
        judge(departure, departure.verdict, "")
    for other in (
        frozenset(),
        frozenset({"Stalled:info"}),
        departure.verdict | {"Stalled:info"},
    ):
        with pytest.raises(AssertionError) as caught:
            judge(departure, other, "")
        assert not isinstance(caught.value, PinnedVerdict), other
        assert "the departure 'd-fixture'" in str(caught.value), caught.value
    crashed = Departure("c", (_A,), _CRASH, (ARCHITECTURE, "a phrase"))
    with pytest.raises(AssertionError) as caught:
        judge(crashed, crashed.verdict, "")
    assert not isinstance(caught.value, PinnedVerdict)


def _marked(params: list[object]) -> dict[Cell, str]:
    """Returns each marked cell's mark reason, failing on a mark that is not one strict ``xfail``.

    Args:
      params: ``test_model_cells._params()``'s parameters.

    Returns:
      The reason of each marked cell's one mark, by cell.

    Raises:
      None.
    """
    found: dict[Cell, str] = {}
    for param in params:
        (cell,) = param.values  # type: ignore[attr-defined]
        marks = list(param.marks)  # type: ignore[attr-defined]
        if not marks:
            continue
        assert len(marks) == 1, cell_id(cell)
        assert marks[0].name == "xfail"
        assert marks[0].kwargs["strict"] is True
        assert marks[0].kwargs["raises"] is PinnedVerdict
        assert "run" not in marks[0].kwargs, cell_id(cell)
        found[cell] = marks[0].kwargs["reason"]
    return found


def test_every_scheduled_pinned_cell_carries_the_strict_mark(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """FR-004 and SPEC-121: each held cell carries one strict ``xfail``, and no other cell does.

    Run twice: first over a planted pin and a planted departure, read by ``entry_of`` at the call,
    so both of the mark builder's branches meet a cell whatever the live register holds; then over
    the live register.
    """
    pin = Pin("planted-pin", (_A,), _RED, "A planted item")
    departure = Departure("planted-departure", (_B,), _RED, (ARCHITECTURE, "A planted phrase"))
    with monkeypatch.context() as patch:
        patch.setattr(model_pins, "PINS", (pin,))
        patch.setattr(model_pins, "DEPARTURES", (departure,))
        planted = _marked(test_model_cells._params())
    assert planted == {
        _A: "pinned by planted-pin: A planted item",
        _B: "held by departure planted-departure: docs/architecture.md: A planted phrase",
    }, planted
    live = _marked(test_model_cells._params())
    assert set(live) == {cell for cell in cells() if entry_of(cell) is not None}
    for cell, reason in live.items():
        entry = entry_of(cell)
        assert entry is not None and entry.name in reason, reason


def _reproduction_findings(pins: tuple[Pin, ...], cells_file: object = None) -> list[str]:
    """Each pin held by a reproduction that is not a strict test function of the cells file."""
    module = test_model_cells if cells_file is None else cells_file
    found: list[str] = []
    for pin in pins:
        if pin.reproduction is None:
            continue
        function = getattr(module, str(pin.reproduction), None)
        marks = [mark for mark in getattr(function, "pytestmark", []) if mark.name == "xfail"]
        if (
            pin.cells
            or not callable(function)
            or not str(pin.reproduction).startswith("test_")
            or len(marks) != 1
            or marks[0].kwargs.get("strict") is not True
            or marks[0].kwargs.get("raises") is not PinnedVerdict
            or "run" in marks[0].kwargs
        ):
            found.append(pin.name)
    return found


def test_every_reproduction_is_a_test_function_of_the_cells_file() -> None:
    """FR-004: a pin held by a reproduction names a strict test function of the cells file.

    Since SPEC-116 closed the orphan late write no pin is held by a reproduction, so the check is
    also run against two fixture pins: one naming the unpinned reproduction, which it must refuse,
    and one naming a strict ``xfail`` function of a stand-in cells file, which it must accept. A
    guard whose population is empty proves nothing by passing, and one that refuses everything
    proves nothing by refusing.
    """
    assert _reproduction_findings(PINS) == []
    fixture = Pin(
        "fixture-reproduction",
        (),
        frozenset({"CloseBroken:unreleased@1"}),
        "A fixture item",
        reproduction="test_an_orphan_log_parked_after_its_owed_check_writes_after_the_close",
    )
    assert _reproduction_findings((fixture,)) == ["fixture-reproduction"]

    @pytest.mark.xfail(strict=True, raises=PinnedVerdict, reason="pinned by fixture-accepted")
    def test_a_pinned_reproduction() -> None:
        """A stand-in reproduction, never run."""

    stand_in = types.SimpleNamespace(test_a_pinned_reproduction=test_a_pinned_reproduction)
    accepted = Pin(
        "fixture-accepted",
        (),
        frozenset({"CloseBroken:unreleased@1"}),
        "A fixture item",
        reproduction="test_a_pinned_reproduction",
    )
    assert _reproduction_findings((accepted,), stand_in) == []


def test_a_waiting_sink_holds_no_lock_of_its_own_while_it_waits() -> None:
    """FR-001: another thread reads a ``waiter``'s lock as free while its wait is in flight."""

    def body(run: ChildRun) -> None:
        sink = Waiter(WAITER_HOLD)
        run.call("configure", 5.0, lambda: install_sink(sink))
        _orphan(run)
        sink.armed = "emit"
        helper = threading.Thread(target=_orphan, args=(run,))
        helper.start()
        sink.entered.wait(5.0)
        run.prop("held", sink._lock.locked())
        run.call("shutdown", 3.0, lambda: log_foundry.shutdown(timeout=3.0))
        helper.join()

    outcome = run_body(body)
    assert outcome.verdict == frozenset(), outcome.text
    assert outcome.properties["held"] == "False"


def test_a_forker_forks_once_where_its_hooks_say_with_its_lock_free() -> None:
    """FR-001: a ``forker`` forks at the visit its hooks answer, not before, with its lock free.

    The child writes to the sink it inherited, which it could not do were the lock held at the
    fork, and its report passes the child oracle.
    """

    def body(run: ChildRun) -> None:
        hooks = _Asked(lambda site, nth: ("fork",) if site == "emit" and nth == 2 else None)
        sink = Forker(hooks)
        run.call("configure", 5.0, lambda: install_sink(sink))
        _orphan(run)
        _orphan(run)
        run.prop("forks", sink.forks)
        run.prop("held", sum(1 for _, _, held, _ in hooks.asked if held))

    outcome = run_body(body)
    assert outcome.verdict == frozenset(), outcome.text
    assert outcome.properties["forks"] == "1"
    assert outcome.properties["held"] == "0"
    assert "orphan_in" in outcome.text


def test_a_waiter_waits_on_the_event_it_holds_when_the_wait_begins() -> None:
    """FR-001: a signal assigned after the wait began does not cut it; the one it held does.

    Each event notes every wait made on it and what that wait returned, so which event the wait
    was on, and that setting it is what ended the wait, are read without timing anything.
    """

    class Noted(threading.Event):
        """An event that notes its name and the result of each wait made on it."""

        def __init__(self, name: str, noted: list[str]) -> None:
            """Builds an unset event that notes into a shared list."""
            super().__init__()
            self.name = name
            self.noted = noted

        def wait(self, timeout: float | None = None) -> bool:
            """Waits as an event does, then notes which event it was and what the wait returned."""
            result = super().wait(timeout)
            self.noted.append(f"{self.name}:{result}")
            return result

    def body(run: ChildRun) -> None:
        sink = Waiter(WAITER_HOLD)
        noted: list[str] = []
        held, later = Noted("held", noted), Noted("later", noted)
        sink.log_foundry_stop_signal = held
        sink.armed = "emit"
        helper = threading.Thread(target=sink.emit, args=([],))
        helper.start()
        sink.entered.wait(5.0)
        sink.log_foundry_stop_signal = later
        later.set()
        held.set()
        helper.join()
        run.prop("waited", " ".join(noted))
        run.prop("waits", len(sink.waits))

    outcome = run_body(body)
    assert outcome.verdict == frozenset(), outcome.text
    assert outcome.properties["waited"] == "held:True"
    assert outcome.properties["waits"] == "1"


# -- SPEC-086: the gating model's close count, the soak's rule, and the switches -----------------


@pytest.mark.parametrize(
    ("closes", "expected"),
    [
        (Closes(3, (), ()), frozenset()),
        (Closes(0, (0,), (0,)), frozenset()),
        (Closes(2, (1, 2), (1, 2)), frozenset()),
        (Closes(2, (1,), (2,)), frozenset()),
        (Closes(2, (1,), (1,)), frozenset({"CloseBroken:late-write@1"})),
        (Closes(4, (1, 2), (1, 3)), frozenset({"CloseBroken:late-write@3"})),
    ],
    ids=[
        "written-never-closed",
        "closed-unwritten",
        "written-again-and-closed-again",
        "write-entered-before-the-close-returned",
        "write-after-the-last-close-returned",
        "reads-the-last-return",
    ],
)
def test_the_late_write_rule(closes: Closes, expected: frozenset[str]) -> None:
    """FR-001: a write above the count at the last close's return, and nothing else, is late.

    The ``<count>`` is the count at that return, as ``unreleased@`` names the count at the last
    close; a write that entered while the close ran is counted at its return and is silent.
    """
    assert _signatures(check_late_write, closes) == expected


def _close(count: int, thread: str = "log-foundry-sink-close") -> Close:
    """A close event at one count, at a fixed instant.

    Args:
      count: The write count at its entry.
      thread: The closing thread's name.

    Returns:
      The event.

    Raises:
      None.
    """
    return Close(count, thread, 0.0)


_WRITE = Write("Thread-1 (runner)")
_BY_WRITER, _BY_CHANGE = Arm(by_writer=True), Arm(by_writer=False)
_T2 = "Thread-2 (runner)"
_NOTE, _NOTE2, _WRITE2 = Note(_WRITE.thread), Note(_T2), Write(_T2)
_LOG_ARM = Arm(by_writer=True, by="_note_orphan_emit")
_SWAP_ARM = Arm(by_writer=False, by="_swap_sink")
_OWED, _SWAPS = Take(by="_close_owed"), Take(by="_swap_sink")

SHAPE_A: list[SinkEvent] = [_NOTE, _LOG_ARM, _WRITE, _OWED, _close(1), _SWAP_ARM, _OWED, _close(1)]
"""SPEC-099's Shape A: a sink change arms a sink a ``shutdown()``'s take already closed.

The first take is ``_close_owed``'s, the only arm between the two takes is ``_swap_sink``'s, and
the log that wrote entered before the first take. Red under FR-001's rule, and no known row may
ever explain it (``tests/test_soak_known.py``). Since SPEC-119 a record of this shape is a
regression of SPEC-097's swap item, of SPEC-108's keyed withhold or of SPEC-119's withheld arm:
the narrowed item SPEC-108 left, a withheld change still arming the sink it installs, is closed,
since such a change now records an ``ArmWithheld``, not an ``Arm``.
"""

FENCED: list[SinkEvent] = [
    Note("MainThread"),
    _LOG_ARM,
    Write("MainThread"),
    _OWED,
    _close(1),
]
"""Sink B's record under the forced ``fenced`` choreography, as the fixed library records it.

``tests/test_shutdown_mid_swap.py``'s forced ``fenced`` choreography (``_force_fenced``), recorded
with the soak's wrappers: ``note(MainThread) arm(writer:_note_orphan_emit) write(MainThread)
take(_close_owed) | close@1``, one write, one take and one close. The stop's take there comes once
the drain thread has ended, so it saw the worker the change retargets already retired; under
SPEC-108's keyed withhold that change arms nothing, so no ``arm(change:_swap_sink)`` and no second
take and close follow. Before SPEC-108 the change armed B again and the record was Shape A's
exactly (measured 7 of 7 at ``d9f2f097``). ``tests/test_soak_known.py`` re-records it from the
live choreography.
"""


def closes_of(events: Sequence[object]) -> Closes:
    """Returns the close record a fixed event record implies.

    ``writes`` counts the :class:`Write` events, and each close's count at entry is its own
    ``count``. The count at return is taken equal to it, which holds for a fixed record in which
    no write lands while a close runs, as in :data:`SHAPE_A` and :data:`FENCED`.

    Args:
      events: One sink's events.

    Returns:
      Its close record.

    Raises:
      None.
    """
    counts = tuple(event.count for event in events if isinstance(event, Close))
    return Closes(sum(isinstance(event, Write) for event in events), counts, counts)


UNOWED_REPEAT_RECORDS: list[tuple[list[SinkEvent], frozenset[str]]] = [
    (
        [_BY_WRITER, Take(), _BY_WRITER, _WRITE, _close(1), Take(), _close(1)],
        frozenset(),
    ),
    (
        [_BY_WRITER, _WRITE, Take(), _BY_WRITER, _close(1, "MainThread"), Take(), _close(1)],
        frozenset(),
    ),
    (
        [_BY_WRITER, Take(), _BY_WRITER, Take(), _WRITE, _close(1), _close(1, "MainThread")],
        frozenset(),
    ),
    ([_BY_WRITER, _WRITE, Take(), _close(1), _WRITE, Take(), _close(2)], frozenset()),
    ([_BY_WRITER, _WRITE, Take(), _close(1)], frozenset()),
    (
        [_BY_WRITER, _WRITE, Take(), _close(1), Take(), _close(1)],
        frozenset({"CloseBroken:repeat@1"}),
    ),
    (
        [_BY_WRITER, _WRITE, Take(), _BY_CHANGE, _close(1), Take(), _close(1)],
        frozenset({"CloseBroken:repeat@1"}),
    ),
    (
        [_BY_WRITER, _WRITE, _BY_WRITER, Take(), _close(1), Take(), _close(1)],
        frozenset({"CloseBroken:repeat@1"}),
    ),
    (
        [Take(), _BY_WRITER, _WRITE, _close(1), _WRITE, _close(2), Take(), _close(2)],
        frozenset({"CloseBroken:untaken@2", "CloseBroken:repeat@2"}),
    ),
    (
        [Take(), _close(0), Take(), _close(0), _WRITE, Take(), _close(1), Take(), _close(1)],
        frozenset({"CloseBroken:repeat@0", "CloseBroken:repeat@1"}),
    ),
    (
        [
            _NOTE,
            _LOG_ARM,
            _WRITE,
            _OWED,
            _SWAP_ARM,
            _NOTE2,
            _WRITE2,
            _close(2),
            _OWED,
            _close(2),
        ],
        frozenset(),
    ),
    (SHAPE_A, frozenset({"CloseBroken:repeat@1"})),
    (
        [_NOTE, _LOG_ARM, _WRITE, _SWAPS, _close(1), _SWAP_ARM, _SWAPS, _close(1)],
        frozenset({"CloseBroken:repeat@1"}),
    ),
    (
        [_NOTE, _LOG_ARM, _OWED, _WRITE, _SWAP_ARM, _close(1), _OWED, _close(1)],
        frozenset({"CloseBroken:repeat@1"}),
    ),
    (
        [_NOTE, _LOG_ARM, _WRITE, _OWED, _close(1), _SWAP_ARM, _NOTE2, _OWED, _close(1)],
        frozenset({"CloseBroken:repeat@1"}),
    ),
    (
        [_NOTE, _LOG_ARM, _OWED, _NOTE2, _WRITE, _SWAP_ARM, _close(1), _SWAPS, _close(1)],
        frozenset({"CloseBroken:repeat@1"}),
    ),
    (
        [_NOTE, _LOG_ARM, _OWED, _WRITE, _NOTE, _SWAP_ARM, _close(1), _SWAPS, _close(1)],
        frozenset({"CloseBroken:repeat@1"}),
    ),
]
"""Every record of :func:`test_the_unowed_repeat_rule`, with the signatures it expects."""

UNOWED_REPEAT_IDS = [
    "the-traced-rearm",
    "the-same-with-a-shutdown-as-first-taker",
    "two-takes-before-two-closes",
    "two-counts",
    "one-close",
    "no-arm-between-the-takes",
    "only-a-sink-changes-arm-between",
    "a-writers-arm-before-the-first-take-excuses-nothing",
    "a-close-with-no-take-is-not-excused-by-a-wider-window",
    "two-counts-each-repeated",
    "shape-b-a-log-entering-after-the-take-finds-the-sink-owed",
    "shape-a-a-swap-arms-a-sink-a-shutdowns-take-closed",
    "339-a-sink-changes-take-first",
    "the-boundary-a-log-that-entered-before-the-take-writes-after-it",
    "a-a-log-entering-between-the-takes-writes-only-after-the-second",
    "b-the-boundary-beside-another-threads-entry",
    "c-the-boundary-then-the-same-threads-next-entry",
]
"""Their ids, in order."""


@pytest.mark.parametrize(
    ("events", "expected"), UNOWED_REPEAT_RECORDS, ids=UNOWED_REPEAT_IDS
)
def test_the_unowed_repeat_rule(events: list[object], expected: frozenset[str]) -> None:
    """FR-003: two closes at one count need a writer's arm between their takes, or they are found.

    The traced sequence at seed 1653 is silent, with a sink change or a ``shutdown()`` as the
    first taker; #339's shape, a sink change's arm between the takes, is not. A writer's arm
    before the first take lies outside the window and excuses nothing. A close with no take of
    its own is a wiring failure, ``untaken``, and is never judged against a wider window: the
    earlier take there belongs to the first close, so a wider window would reach back past it to
    the writer's arm and excuse the repeat.

    SPEC-099 FR-001 adds a log that entered after the first take and wrote before the second,
    Shape B, as owed, and keeps red every record in which the write's log entered before the first
    take (the boundary, Shape A), a log that wrote only after the second take (a), another
    thread's entry beside the boundary (b), and the same thread's next entry after it (c).
    """
    assert _signatures(check_unowed_repeat, events) == expected


EARLIEST_TAKE_RECORD: list[SinkEvent] = [
    Take(),
    _BY_WRITER,
    Take(),
    _close(1),
    _close(1),
    _close(1),
    Take(),
    _close(2),
]
"""The record :func:`test_each_close_discharges_the_earliest_take_left` pairs."""


def test_each_close_discharges_the_earliest_take_left() -> None:
    """FR-003: takes pair with closes first in, first out, and a close with none left is ``None``.

    The record is constructed: in the library a sink's next take waits for its close, because
    every take site asks ``Runtime.held`` under ``_state._lock`` and a taken entry stays in flight
    until its close's release discharges it, after ``sink.close()`` has entered. Two takes are
    pending at once only where a take's entry is discharged with no close: a put-back, which
    :func:`pair_takes` undoes; a release ``releasable`` refuses, a forked child's; and a detached
    release whose closer thread never starts. The rule pairs each close with the earliest take
    left, and in every record the soak makes today that take is also the latest (SPEC-110 FR-005).
    """
    assert take_of_each_close(EARLIEST_TAKE_RECORD) == [0, 2, None, 6]


E1, E2, E3 = 101, 102, 103
"""Three distinct in-flight entries a constructed record's takes and put-backs name."""

UNPAIRED_RECORDS: dict[str, tuple[list[SinkEvent], int]] = {
    "a-put-back-naming-no-take": ([_WRITE, Take(entry=E1), PutBack(entry=E2), _close(1)], 2),
    "a-put-back-naming-a-discharged-take": (
        [_WRITE, Take(entry=E1), _close(1), PutBack(entry=E1)],
        3,
    ),
    "one-entry-on-two-pending-takes": (
        [_WRITE, Take(entry=E1), Take(entry=E1), PutBack(entry=E1), _close(1)],
        3,
    ),
}
"""SPEC-110 FR-002: each put-back no single pending take is named by, with its index."""

THIRD_CONSEQUENCE: list[SinkEvent] = [
    _NOTE,
    _LOG_ARM,
    _WRITE,
    Take(entry=E1),
    PutBack(entry=E1),
    _NOTE2,
    _WRITE2,
    Take(entry=E2),
    _close(2),
    _SWAP_ARM,
    Take(entry=E3),
    _close(2),
]
"""§12's third consequence: a take put back, a second log, then Shape A's pair at count 2."""


@pytest.mark.parametrize(
    ("events", "pairing", "signatures"),
    [
        (THIRD_CONSEQUENCE, Pairing([7, 10], [3], []), frozenset({"CloseBroken:repeat@2"})),
        (THIRD_CONSEQUENCE[:9], Pairing([7], [3], []), frozenset()),
        (
            [
                _NOTE,
                _LOG_ARM,
                _WRITE,
                Take(entry=E1),
                PutBack(entry=E1),
                _LOG_ARM,
                Take(entry=E2),
                _close(1),
            ],
            Pairing([6], [3], []),
            frozenset(),
        ),
        (
            [Take(entry=E1), _BY_WRITER, Take(entry=E2), PutBack(entry=E2), _close(0)],
            Pairing([0], [2], []),
            frozenset(),
        ),
        (
            [
                _NOTE,
                _LOG_ARM,
                _WRITE,
                Take(entry=E1),
                _close(1),
                _SWAP_ARM,
                Take(entry=E2),
                PutBack(entry=E2),
                Take(entry=E3),
                _close(1),
            ],
            Pairing([3, 8], [6], []),
            frozenset({"CloseBroken:repeat@1"}),
        ),
        *(
            (
                events,
                Pairing([1], [], [index]),
                frozenset({f"CloseBroken:unpaired-put-back@{index}"}),
            )
            for events, index in UNPAIRED_RECORDS.values()
        ),
        (
            [_NOTE, _LOG_ARM, _WRITE, Take(entry=E1), PutBack(entry=E1), Take(entry=E2), _close(1)],
            Pairing([5], [3], []),
            frozenset(),
        ),
    ],
    ids=[
        "the-third-consequence",
        "the-first-consequence",
        "a-re-arm-and-a-second-take-after-the-put-back",
        "two-pending-the-later-put-back",
        "a-put-back-between-shape-as-takes",
        *UNPAIRED_RECORDS,
        "a-put-back-whose-sink-a-later-take-closes",
    ],
)
def test_a_put_back_undoes_the_take_it_names(
    events: list[SinkEvent], pairing: Pairing, signatures: frozenset[str]
) -> None:
    """SPEC-110 FR-002, FR-004: a put-back removes the take whose entry it names, and no other.

    The third consequence reads as a repeat once its put-back take is undone; the first pairs its
    close with the take that closed it; a put-back between Shape A's takes excuses nothing; two
    takes pending, the later put back, leaves the earlier to own the close, which only identity
    gets right; and a put-back that names no pending take, a discharged one, or two at once is
    ``unpaired-put-back``, which no row explains. Each case asserts the whole pairing and every
    signature, and each mutant of the walk reddens the case named for it in SPEC-110's table.
    """
    found = pair_takes(events)
    assert found == pairing, f"the pairing: {found}"
    raised = _signatures(check_unowed_repeat, events)
    assert raised == signatures, f"the signatures: {sorted(raised)}"


SETTLED: list[SinkEvent] = [
    Take(by="_close_owed", entry=1),
    _close(1),
    ArmWithheld(by="_swap_sink"),
    Take(by="_close_owed", entry=2),
    Settle(entry=2, by="_close_owed"),
    Arm(by_writer=True, by="_note_orphan_emit"),
    Take(by="_close_owed", entry=3),
    _close(1),
]
"""SPEC-119 FR-003: a marking take closes R; a withheld arm; a later take settles R; a writer arms
R and a third take closes it before the write enters, at R's first count."""


def test_a_settled_take_owns_no_close() -> None:
    """SPEC-119 FR-003: a settle discharges its take, so the next close pairs with the next take.

    The second close then pairs with the take after the writer's arm, and the arm between the two
    owning takes excuses the repeat count. With ``pair_takes`` leaving the settled take pending,
    that close pairs with the settled take instead, nothing between the two owners owes it, and
    the record is reported ``repeat@1``. The withheld arm alone excuses nothing.
    """
    assert pair_takes(SETTLED) == Pairing([0, 6], [3], []), pair_takes(SETTLED)
    assert _signatures(check_unowed_repeat, SETTLED) == frozenset()
    pending = [event for event in SETTLED if not isinstance(event, Settle)]
    assert _signatures(check_unowed_repeat, pending) == frozenset({"CloseBroken:repeat@1"})
    withheld_only = [event for event in SETTLED[:5] if not isinstance(event, Arm)] + [
        Take(by="_close_owed", entry=3),
        _close(1),
    ]
    assert _signatures(check_unowed_repeat, withheld_only) == frozenset({"CloseBroken:repeat@1"})
    unmatched = [*SETTLED[:4], Settle(entry=9, by="_close_owed")]
    assert pair_takes(unmatched).unpaired == [4], pair_takes(unmatched)


def test_the_third_consequence_reads_as_the_record_without_its_put_back() -> None:
    """SPEC-110 FR-002: with its put-back read, the third consequence is Shape A's repeat as is.

    Removed with the take it undid and the second log's entry and write, the record gives the
    same set: the put-back neither hides the repeat nor adds a finding of its own.
    """
    dropped = {3, 4, 5, 6}
    without = [event for index, event in enumerate(THIRD_CONSEQUENCE) if index not in dropped]
    assert _signatures(check_unowed_repeat, THIRD_CONSEQUENCE) == frozenset(
        {"CloseBroken:repeat@2"}
    )
    assert _signatures(check_unowed_repeat, without) == _signatures(
        check_unowed_repeat, THIRD_CONSEQUENCE
    )


OWNERS_AT_6430B618: dict[str, list[int | None]] = {
    "the-traced-rearm": [1, 5],
    "the-same-with-a-shutdown-as-first-taker": [2, 5],
    "two-takes-before-two-closes": [1, 3],
    "two-counts": [2, 5],
    "one-close": [2],
    "no-arm-between-the-takes": [2, 4],
    "only-a-sink-changes-arm-between": [2, 5],
    "a-writers-arm-before-the-first-take-excuses-nothing": [3, 5],
    "a-close-with-no-take-is-not-excused-by-a-wider-window": [0, None, 6],
    "two-counts-each-repeated": [0, 2, 5, 7],
    "shape-b-a-log-entering-after-the-take-finds-the-sink-owed": [3, 8],
    "shape-a-a-swap-arms-a-sink-a-shutdowns-take-closed": [3, 6],
    "339-a-sink-changes-take-first": [3, 6],
    "the-boundary-a-log-that-entered-before-the-take-writes-after-it": [2, 6],
    "a-a-log-entering-between-the-takes-writes-only-after-the-second": [3, 7],
    "b-the-boundary-beside-another-threads-entry": [2, 7],
    "c-the-boundary-then-the-same-threads-next-entry": [2, 7],
    "earliest-take": [0, 2, None, 6],
    "shape-a": [3, 6],
    "fenced": [3],
}
"""``take_of_each_close`` over each record with no put-back, computed once at ``6430b618``.

``fenced`` is the exception that proves the rule, rewritten by SPEC-108 as a fixture change, not a
pairing change: SPEC-108 made :data:`FENCED` the fixed library's record of one take and one close,
and ``[3]`` is what ``take_of_each_close`` at ``6430b618`` gives over that new record, as it gave
``[3, 6]`` over the old one.
"""

_NO_PUT_BACK: dict[str, list[SinkEvent]] = {
    **{
        name: events
        for name, (events, _) in zip(UNOWED_REPEAT_IDS, UNOWED_REPEAT_RECORDS, strict=True)
    },
    "earliest-take": EARLIEST_TAKE_RECORD,
    "shape-a": SHAPE_A,
    "fenced": FENCED,
}


def test_every_record_with_no_put_back_has_its_owners_written_in() -> None:
    """SPEC-110 FR-002: the literals below cover exactly today's records, none missing or extra.

    A case added to the unowed-repeat rule without a literal fails here by name, so the pairing
    test cannot silently read fewer records than the rule does.
    """
    assert set(OWNERS_AT_6430B618) == set(_NO_PUT_BACK), set(OWNERS_AT_6430B618) ^ set(_NO_PUT_BACK)


@pytest.mark.parametrize("name", sorted(OWNERS_AT_6430B618))
def test_a_record_with_no_put_back_pairs_as_before(name: str) -> None:
    """SPEC-110 FR-002: a record with no ``PutBack`` pairs exactly as it did before the walk.

    The owners are the literal ``take_of_each_close`` gave at ``6430b618``, and nothing is undone
    or unpaired.
    """
    assert pair_takes(_NO_PUT_BACK[name]) == Pairing(OWNERS_AT_6430B618[name], [], [])


@pytest.mark.parametrize(
    ("value", "seeds"),
    [
        ("0", (0,)),
        ("0-3", (0, 1, 2, 3)),
        ("3,17,40-44", (3, 17, 40, 41, 42, 43, 44)),
        (" 5 , 1-2 ", (1, 2, 5)),
        ("4,4,3-4", (3, 4)),
        ("7-7", (7,)),
    ],
)
def test_the_seed_switch_reads_integers_and_ranges(value: str, seeds: tuple[int, ...]) -> None:
    """FR-002: a comma-separated list of integers and inclusive ranges, sorted, each once."""
    assert parse_seeds(value) == seeds
    assert seeds_from({SEEDS_VARIABLE: value}, range(3)) == seeds


@pytest.mark.parametrize("value", ["", " ", "3,", ",3", "a", "+3", "-1", "5-3", "1-", "1--2", "٣"])
def test_the_seed_switch_refuses_what_does_not_parse(value: str) -> None:
    """FR-002: every refusal names the variable and quotes the value, an empty one included."""
    with pytest.raises(ValueError, match=re.escape(f"{SEEDS_VARIABLE}={value!r} is refused")):
        parse_seeds(value)


def test_an_unset_seed_switch_runs_the_defaults() -> None:
    """FR-002: unset, the default range is returned whatever it is."""
    assert seeds_from({}, range(16)) == tuple(range(16))
    assert seeds_from({"OTHER": "3"}, range(24)) == tuple(range(24))


@pytest.mark.parametrize("value", ["", "0", "true", "yes", " 1", "1 ", "01"])
def test_the_soak_switch_accepts_only_one(value: str) -> None:
    """FR-003: ``1`` is the one value; any other, the empty one included, is refused by name."""
    assert parse_soak("1") is True
    assert soak_from({}) is False
    assert soak_from({SOAK_VARIABLE: "1"}) is True
    with pytest.raises(ValueError, match=re.escape(f"{SOAK_VARIABLE}={value!r} is refused")):
        soak_from({SOAK_VARIABLE: value})


def test_the_rerun_command_names_the_item_its_seed_and_a_serial_run() -> None:
    """FR-002: one command, the switch set to the seed, ``-n 0``, the id quoted for the shell."""
    nodeid = "tests/test_invariants_model.py::test_x[emit-seed7]"
    assert rerun_command(nodeid, 7, soak=False) == (
        f"{SEEDS_VARIABLE}=7 poetry run pytest -n 0 '{nodeid}'"
    )
    assert rerun_command(nodeid, 7, soak=True) == (
        f"{SOAK_VARIABLE}=1 {SEEDS_VARIABLE}=7 poetry run pytest -n 0 '{nodeid}'"
    )


def test_the_gate_margin_line_reads_its_own_property_only() -> None:
    """FR-001: the gate's line names the worst gating margin and ignores the cells' property."""

    def report(nodeid: str, when: str, *props: tuple[str, object]) -> SimpleNamespace:
        return SimpleNamespace(nodeid=nodeid, when=when, user_properties=list(props))

    reports = [
        report("a", "call", (GATE_MARGIN, "0.010")),
        report("b", "call", (GATE_MARGIN, "0.120"), (MARGIN, "0.900")),
        report("c", "setup", (GATE_MARGIN, "0.800")),
        report("d", "call", (MARGIN, "0.700")),
    ]
    line = gate_margin_line(reports)
    assert line is not None
    assert line.startswith("model gate:")
    assert " 0.120 s at b " in line
    assert "within" in line
    cells = margin_line(reports)
    assert cells is not None
    assert " 0.900 s at b " in cells
    assert gate_margin_line([report("d", "call", (MARGIN, "0.700"))]) is None
    above = gate_margin_line([report("e", "call", (GATE_MARGIN, str(MARGIN_REDERIVE + 0.1)))])
    assert above is not None
    assert "ABOVE" in above


_MODEL_FILE = "tests/test_invariants_model.py"


def _collect(switches: dict[str, str], *args: str) -> subprocess.CompletedProcess[str]:
    """Runs a nested session over the model file in a fresh interpreter with these switches.

    Args:
      switches: The model's variables to set; every other model variable is removed.
      *args: Further arguments for ``pytest``.

    Returns:
      The finished process.

    Raises:
      None.
    """
    return subprocess.run(  # noqa: S603
        [sys.executable, "-m", "pytest", "-p", "no:cacheprovider", "-q", *args],
        cwd=TESTS.parent,
        env=_nested_env(**switches),
        capture_output=True,
        text=True,
        timeout=600,
        check=False,
    )


@pytest.mark.parametrize(
    ("switches", "soak", "concurrent", "sequential"),
    [
        ({}, 0, 48, 24),
        ({SOAK_VARIABLE: "1", SEEDS_VARIABLE: "3,40-41"}, 9, 9, 3),
    ],
    ids=["unset", "soak-three-seeds"],
)
def test_the_switches_decide_which_items_are_collected(
    switches: dict[str, str], soak: int, concurrent: int, sequential: int
) -> None:
    """FR-002, FR-003: unset, no soak item and the default seeds; set, exactly the seeds named.

    Collected in a fresh interpreter, because the switches are read at import. Every id names
    its form and seed, or its seed; nothing is run.
    """
    result = _collect(switches, "-n", "0", "--collect-only", _MODEL_FILE)
    assert result.returncode == 0, result.stdout[-4000:] + result.stderr[-2000:]
    ids = [line for line in result.stdout.splitlines() if "::" in line]
    soaked = [line for line in ids if "::test_soak_the_close_count_under_concurrency[" in line]
    gated = [line for line in ids if "::test_the_accounting_identity_holds_under_every" in line]
    driven = [line for line in ids if "::test_the_sequential_driver_holds_the_state_table[" in line]
    assert (len(soaked), len(gated), len(driven)) == (soak, concurrent, sequential), ids
    assert all(re.search(r"\[(emit|deliver|http)-seed\d+\]$", line) for line in soaked + gated)
    assert all(re.search(r"\[seed\d+\]$", line) for line in driven)
    if switches:
        assert {line.rsplit("seed", 1)[1] for line in soaked + driven} == {"3]", "40]", "41]"}
    wired = sorted(line.rsplit("::", 1)[1] for line in ids if "::test_the_soak_is_wired[" in line)
    assert wired == [f"test_the_soak_is_wired[{form}]" for form in ("deliver", "emit", "http")], ids


@pytest.mark.parametrize(
    ("variable", "value"),
    [(SEEDS_VARIABLE, "0-x"), (SOAK_VARIABLE, "yes")],
    ids=["malformed-seeds", "malformed-soak"],
)
def test_a_refused_switch_stops_the_session_before_any_test(variable: str, value: str) -> None:
    """FR-002, FR-003: a bad value is a usage error naming it, and no test in any file runs.

    Under the default ``-n 12`` an import error in the model file would fail that file alone
    while the workers ran every other file, so ``tests/conftest.py`` refuses the value before
    collection; the session here, distributed as the default is, also names a file that never
    imports the model. One session per variable, because each costs a fresh interpreter: every
    other refused value is held in process, by the parsers' corpus and by
    :func:`test_the_session_hook_refuses_every_bad_switch_value`.
    """
    result = _collect({variable: value}, _MODEL_FILE, "tests/test_ids.py")
    output = result.stdout + result.stderr
    assert result.returncode == pytest.ExitCode.USAGE_ERROR, output[-4000:]
    assert f"{variable}={value!r} is refused" in output, output[-4000:]
    assert not re.search(r"\d+ (passed|failed|error)", output), output[-4000:]


@pytest.mark.parametrize(
    ("variable", "value"),
    [
        (SEEDS_VARIABLE, ""),
        (SEEDS_VARIABLE, " "),
        (SEEDS_VARIABLE, "3,"),
        (SEEDS_VARIABLE, "5-3"),
        (SEEDS_VARIABLE, "0-x"),
        (SOAK_VARIABLE, ""),
        (SOAK_VARIABLE, "0"),
        (SOAK_VARIABLE, "yes"),
    ],
)
def test_the_session_hook_refuses_every_bad_switch_value(
    variable: str, value: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    """FR-002, FR-003: ``conftest.pytest_configure`` raises a usage error naming each bad value.

    Called in process with the variable set, so the many refused values cost no session; the
    two nested sessions above prove that the error stops a distributed session.
    """
    monkeypatch.delenv(SEEDS_VARIABLE, raising=False)
    monkeypatch.delenv(SOAK_VARIABLE, raising=False)
    conftest.pytest_configure(None)
    monkeypatch.setenv(variable, value)
    with pytest.raises(pytest.UsageError, match=re.escape(f"{variable}={value!r} is refused")):
        conftest.pytest_configure(None)
