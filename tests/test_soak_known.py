"""SPEC-099 FR-001 and FR-002: the known soak shapes, the reading of a red run, and their guards.

The late-write predicate's corpus isolates one clause per row in its first five rows, which hold
no put-back, so each clause's mutant reddens its own row and no other. Its last five each carry a
``PutBack`` (SPEC-110) and are named by the mutant that reddens them; removing the row's refusal
after a trailing put-back reddens two of them. ``test_no_known_row_explains_shape_a`` holds the
live ``KNOWN`` to never reading a record of Shape A as known. The forced ``fenced`` record is a
fixed copy of what the library records since SPEC-108, one close, and
:func:`test_the_forced_fenced_choreography_records_the_fixed_record` re-records it from the live
choreography so the copy cannot go stale unseen. The write-site roster holds the one fact about
the library the late-write predicate rests on, and
:func:`test_a_log_that_passed_its_owed_check_inside_the_take_is_recorded_before_it` forces the one
fact about the soak's record it rests on: a ``Take`` is recorded after the library's take, so a
log that passed its owed check inside the take is recorded before it. Three forced runs make the
library put a taken sink back, one for each consequence §12 recorded before SPEC-110 closed it,
and hold the soak's record of each to what the rules now make of it. This file sits outside the
soak's import closure, so editing it does not trigger the nightly workflow's pull-request run.
"""

from __future__ import annotations

import ast
import collections
import pathlib
import re
import threading
import time
from typing import TYPE_CHECKING, Any

import pytest

import log_foundry
import soak_ceilings
import soak_known
import soak_verdict
from log_foundry import _lifecycle
from model_oracles import (
    Arm,
    Call,
    Close,
    Closes,
    Note,
    Pairing,
    PutBack,
    Take,
    Write,
    owed_between,
    pair_takes,
    take_of_each_close,
)
from soak_known import Known
from test_invariants_model import Recorder, _install, _sink_record, _SoakRecord, _spy_on_takes
from test_model_oracles import (
    FENCED,
    SHAPE_A,
    THIRD_CONSEQUENCE,
    UNPAIRED_RECORDS,
    closes_of,
    open_item_leads,
)
from test_shutdown_mid_swap import Sink, _force_fenced

if TYPE_CHECKING:
    from collections.abc import Sequence

    from model_oracles import SinkEvent

_ROOT = pathlib.Path(__file__).resolve().parent.parent
T1, T2, WORKER = "Thread-1 (runner)", "Thread-2 (runner)", "log-foundry-worker"
LOG_ARM = Arm(by_writer=True, by="_note_orphan_emit")
OWED = Take(by="_close_owed")


def _close(count: int) -> Close:
    """Returns a close at one count, on the closer thread, at a fixed instant.

    Args:
      count: The write count at its entry.

    Returns:
      The event.

    Raises:
      None.
    """
    return Close(count, "log-foundry-sink-close", 0.0)


LATE = Closes(2, (1,), (1,))
"""Two writes, one close entered and returned at count 1: one late write."""

ORPHAN_LATE: list[SinkEvent] = [Note(T1), LOG_ARM, Write(T1), Note(T2), OWED, _close(1), Write(T2)]
"""§12's orphan late write: thread 2's log passed its owed check before the last take."""

LATE_LOG = "late-log"
"""The thread of the second log in the forced runs below: the late-write one and the put-backs'."""

SECOND_CONSEQUENCE: list[SinkEvent] = [
    Note("MainThread"),
    LOG_ARM,
    Write("MainThread"),
    Take(by="_close_owed", entry=1),
    _close(1),
    Note(LATE_LOG),
    LOG_ARM,
    Write(LATE_LOG),
    Take(by="_close_owed", entry=2),
    PutBack(entry=2, by="_put_back_ordered"),
]
"""SPEC-110 FR-003's second consequence: a second log arms and writes, then the last take is undone.

Written with the forced run's thread names and labels, so that
:func:`test_a_forced_put_back_of_the_last_take_is_not_the_orphan_late_write` holds this fixed
record to what the library records. The library still owes the sink a close here, so the late
write is not the orphan item's.
"""

THIRD_FORCED: list[SinkEvent] = [
    Note("MainThread"),
    LOG_ARM,
    Write("MainThread"),
    Take(by="_close_owed", entry=1),
    PutBack(entry=1, by="_put_back_ordered"),
    Note(LATE_LOG),
    Write(LATE_LOG),
    Take(by="_close_owed", entry=2),
    _close(2),
    Arm(by_writer=False, by="_swap_sink"),
    Take(by="_close_owed", entry=3),
    _close(2),
]
"""SPEC-110's third consequence as the forced run records it: a take put back, then Shape A at 2.

:func:`test_a_forced_put_back_before_shape_a_reads_as_a_repeat` holds it to the library's record,
and :func:`test_no_known_row_explains_shape_a` holds the live table to never explaining it.
"""


def _fixture_late_write(events: Sequence[SinkEvent], closes: Closes) -> bool:
    """A fixture row's predicate: the sink's last write is late and on ``Thread-2 (runner)``.

    Args:
      events: One sink's events.
      closes: Its close record.

    Returns:
      Whether the last write is a late write on thread 2.

    Raises:
      None.
    """
    writes = [event for event in events if isinstance(event, Write)]
    late = bool(closes.at_return) and closes.writes > closes.at_return[-1]
    return late and bool(writes) and writes[-1].thread == T2


FIXTURE_ROW = Known("fixture-late-write", "A fixture lead", "late-write", _fixture_late_write)
FIXTURE: tuple[Known, ...] = (FIXTURE_ROW,)
"""A fixed known table for every test that is about the machinery rather than the live table.

The live ``KNOWN`` changes in every clearing pull request and when a spec closes an item, and a
clearing branch cannot touch ``tests/``, so a test judging the machinery against the live table
would block the very filing the queue waits for. Only the tests whose job is the live content
read it: the live row's predicate corpus, ``test_no_known_row_explains_shape_a``, the ceilings and
filings over the live files, and the open-item check in ``tests/test_model_soak_workflow.py``.
"""

LIVE_LATE_WRITE = "orphan-write-after-close"
"""The live row whose predicate :func:`test_the_late_write_predicate` holds to its corpus."""


def _live_row(name: str) -> Known:
    """Returns the live ``KNOWN`` row by name, failing the test, not the module, when it is gone.

    Looked up at test time rather than imported by name, so the spec that closes the row's item
    and removes it fails this row's corpus alone, which that spec removes with it.

    Args:
      name: The row's name.

    Returns:
      The row.

    Raises:
      None.
    """
    rows = {row.name: row for row in soak_known.KNOWN}
    if name not in rows:
        pytest.fail(f"the live row {name!r} is gone: remove its corpus with it")
    return rows[name]


@pytest.mark.parametrize(
    ("events", "closes", "matches"),
    [
        (ORPHAN_LATE, LATE, True),
        ([Note(WORKER), Write(WORKER), OWED, _close(1), Write(WORKER)], LATE, False),
        ([Note(T1), LOG_ARM, Write(T1), OWED, _close(1), Note(T2), Write(T2)], LATE, False),
        (
            [Note(T1), LOG_ARM, Write(T1), Note(T2), OWED, _close(1), LOG_ARM, Write(T2)],
            LATE,
            False,
        ),
        (
            [
                Note(T1),
                LOG_ARM,
                Write(T1),
                Note(WORKER),
                Note(T2),
                OWED,
                _close(1),
                Write(WORKER),
                Write(T2),
            ],
            Closes(3, (1,), (1,)),
            False,
        ),
        (SECOND_CONSEQUENCE, LATE, False),
        (
            [
                Note(T1),
                LOG_ARM,
                Write(T1),
                Note(T2),
                Take(entry=1),
                Take(entry=2),
                PutBack(entry=1),
                _close(1),
                Write(T2),
            ],
            LATE,
            False,
        ),
        (
            [
                Note(T1),
                LOG_ARM,
                Write(T1),
                Note(T2),
                Take(entry=1),
                _close(1),
                Take(entry=2),
                PutBack(entry=2),
                Write(T2),
            ],
            LATE,
            False,
        ),
        (
            [
                Note(T1),
                LOG_ARM,
                Write(T1),
                Note(T2),
                Take(entry=1),
                PutBack(entry=1),
                Take(entry=2),
                _close(1),
                Write(T2),
            ],
            LATE,
            True,
        ),
        ([Write(T1), Take(entry=1), PutBack(entry=1), _close(1), Write(T2)], LATE, False),
    ],
    ids=[
        "orphan-late-write",
        "on-the-worker-thread",
        "note-after-the-last-take",
        "arm-after-it",
        "two-late-writes-the-earlier-on-the-worker-thread",
        "a-second-log-arms-and-the-last-take-is-put-back",
        "a-put-back-follows-the-last-take-that-stood",
        "the-last-take-is-put-back-with-no-arm-after-the-one-that-stood",
        "the-late-writer-passed-its-check-before-the-take-that-stood",
        "no-take-stands",
    ],
)
def test_the_late_write_predicate(events: list[SinkEvent], closes: Closes, matches: bool) -> None:
    """FR-002: each no-match row of the first five fails exactly one of the predicate's clauses.

    A late write on ``log-foundry-worker`` is never the orphan path's (invariant 6), even with a
    ``Note`` of that thread before the take; a log whose ``Note`` follows the last take entered
    after it; and anything arming the sink after the last take makes the write owed, not orphan.
    With two late writes every one is read, not the last alone: an earlier one on the worker
    thread makes the sink's late writes not the orphan item's.

    The last five carry a ``PutBack`` (SPEC-110 FR-003), and the row reads the last take no
    put-back undid. A second log that arms and writes before the last take is put back is not
    explained, which the row's body before SPEC-110 got wrong; a put-back after the take that
    stood refuses, both when a later take stood with it and when the last take was the one put
    back with no arm after, and the refusal removed reddens both; a late writer whose ``Note``
    precedes the take that stood still matches, which a refusal widened to any put-back would
    deny; and a record in which every take was undone answers ``False`` rather than raising.
    """
    row = _live_row(LIVE_LATE_WRITE)
    assert row.predicate(events, closes) is matches
    expected = [row] if matches else []
    assert soak_verdict.explain_run([(events, closes)], (row,)) == expected


_WORKER_LATE: list[SinkEvent] = [Write(WORKER), OWED, _close(1), Write(WORKER)]
_UNTAKEN: list[SinkEvent] = [Write(T1), _close(1)]


@pytest.mark.parametrize(
    ("sinks", "expected"),
    [
        ([(ORPHAN_LATE, LATE)], ["fixture-late-write"]),
        ([(ORPHAN_LATE, LATE), (ORPHAN_LATE, LATE)], ["fixture-late-write"]),
        ([(ORPHAN_LATE, LATE), (_WORKER_LATE, LATE)], []),
        ([(_UNTAKEN, Closes(1, (1,), (1,)))], []),
        ([([Write(T1), OWED, _close(1)], Closes(1, (1,), (1,)))], []),
        (
            [
                (
                    [
                        Note(T1),
                        LOG_ARM,
                        Write(T1),
                        Note(T2),
                        OWED,
                        _close(1),
                        Arm(by_writer=False, by="_swap_sink"),
                        OWED,
                        _close(1),
                        Write(T2),
                    ],
                    Closes(2, (1, 1), (1, 1)),
                )
            ],
            [],
        ),
    ],
    ids=[
        "known",
        "known-on-two-sinks",
        "known-beside-new",
        "untaken",
        "clean",
        "a-known-late-write-beside-shape-a-on-one-sink",
    ],
)
def test_a_run_is_known_only_when_every_finding_is(
    sinks: list[tuple[list[SinkEvent], Closes]], expected: list[str]
) -> None:
    """FR-002: one known sink beside an unknown one, and ``untaken``, are never known.

    Judged against :data:`FIXTURE`, so a clearing pull request's new row cannot change it.
    """
    assert [row.name for row in soak_verdict.explain_run(sinks, FIXTURE)] == expected


def test_a_row_of_another_kind_is_never_honoured() -> None:
    """FR-002: a planted row claiming ``untaken`` explains nothing; of a sink's, only two kinds do.

    Of a sink's signatures only ``repeat`` and ``late-write`` rows explain anything. An overrun
    row (SPEC-109) explains no sink signature either; ``explain_overrun`` reads it alone.
    """
    planted = Known("explains-untaken", "A fixture lead", "untaken", lambda _events, _closes: True)
    untaken = [(_UNTAKEN, Closes(1, (1,), (1,)))]
    assert soak_verdict.signatures_of(*untaken[0]) == ["CloseBroken:untaken@1"]
    assert soak_verdict.explain_run(untaken, (*FIXTURE, planted)) == []


@pytest.mark.parametrize(
    ("events", "index"), list(UNPAIRED_RECORDS.values()), ids=list(UNPAIRED_RECORDS)
)
def test_an_unpaired_put_back_is_never_known(events: list[SinkEvent], index: int) -> None:
    """SPEC-110 FR-002: a planted row claiming ``unpaired-put-back`` explains nothing.

    The model is the ``untaken`` case above: an unpaired put-back is a wiring failure of the soak,
    or a close the take's owner did not make, which no night meets today; its kind is not in
    ``KINDS``, and a clearing pull request's row cannot excuse it. The
    signature is asserted first, so a rule that dropped it could not pass vacuously.
    """
    planted = Known(
        "explains-unpaired", "A fixture lead", "unpaired-put-back", lambda _events, _closes: True
    )
    closes = closes_of(events)
    assert soak_verdict.signatures_of(events, closes) == [
        f"CloseBroken:unpaired-put-back@{index}"
    ]
    assert soak_verdict.explain_run([(events, closes)], (*FIXTURE, planted)) == []


def test_a_reason_names_each_shape_once() -> None:
    """FR-002: the reason's first line names each shape and its §12 item, once each."""
    row = FIXTURE_ROW
    text = soak_verdict.reason([row, row])
    assert text == f"known soak finding: {row.name} (§12: {row.item})", text


FIXTURE_ROW_ANY = Known(
    "fixture-any-late-write", "A fixture lead", "late-write", lambda _e, _c: True
)
"""A late-write row whose predicate holds for every sink: an overrun must still not read it."""


def duplicate_names(rows: Sequence[Known]) -> list[str]:
    """Returns one finding for each row that reuses an earlier row's name, naming both rows.

    A row's name is the key everything outside the clearing file reads it by: ``ceiling_of``
    looks the ceiling up by name, the report keys its count and its row by name, and a known
    item records the names in ``soak_known``. A clearing file could otherwise plant a row of any
    kind under a measured row's name and ahead of it, and that row would read the measured row's
    ceiling: an overrun row named ``orphan-write-after-close`` would carry the overrun under a
    ceiling of 800. Held here, outside the clearing files, so a clearing pull request cannot
    widen it.

    Args:
      rows: The ``KNOWN`` rows, in order.

    Returns:
      The findings, empty when every name is distinct.

    Raises:
      None.
    """
    first: dict[str, int] = {}
    found: list[str] = []
    for index, row in enumerate(rows):
        if row.name in first:
            found.append(
                f"row {index} ({row.kind}) reuses the name {row.name!r} of row {first[row.name]}: "
                "a name keys its ceiling and its report line, so one row would read the other's"
            )
        else:
            first[row.name] = index
    return found


def test_every_known_name_is_unique() -> None:
    """SPEC-109 review: no two live ``KNOWN`` rows share a name, so none borrows another's ceiling.

    Every row a clearing pull request adds carries a name of its own, so a filing passes this.
    """
    assert duplicate_names(soak_known.KNOWN) == []


@pytest.mark.parametrize(
    ("rows", "says"),
    [
        (
            (Known(FIXTURE_ROW.name, FIXTURE_ROW.item, "overrun"), FIXTURE_ROW),
            "row 1 (late-write) reuses the name 'fixture-late-write' of row 0: a name keys",
        ),
        ((FIXTURE_ROW, Known("fixture-overrun", "A fixture lead", "overrun")), ""),
    ],
    ids=["a-duplicate-planted-first", "distinct-names"],
)
def test_the_name_check_can_actually_fail(rows: tuple[Known, ...], says: str) -> None:
    """SPEC-109 review: a planted duplicate is named with its reason; distinct names are silent.

    The duplicate is an overrun row planted first under the late-write row's name, the shape a
    clearing-file edit could plant ahead of a measured row.
    """
    found = duplicate_names(rows)
    if says:
        assert len(found) == 1 and found[0].startswith(says), found
    else:
        assert found == [], found


def extra_overrun_rows(rows: Sequence[Known]) -> list[str]:
    """Returns one finding for each overrun row after the first, naming both rows and their leads.

    ``explain_overrun`` reads only the first row of kind ``overrun``, so a second, placed ahead
    of the measured one by a clearing-file edit, would take every overrun under its own lead and
    the unmeasured ceiling of 3, one above the measured 2. Held here, outside the clearing files,
    so the most a clearing pull request can change about the overrun is the one row's lead.

    Args:
      rows: The ``KNOWN`` rows, in order.

    Returns:
      The findings, empty when at most one row is of kind ``overrun``.

    Raises:
      None.
    """
    first: int | None = None
    found: list[str] = []
    for index, row in enumerate(rows):
        if row.kind != soak_verdict.OVERRUN:
            continue
        if first is not None:
            found.append(
                f"row {index} ({row.name}, under {row.item!r}) is a second overrun row after "
                f"row {first} ({rows[first].name}, under {rows[first].item!r}): only one may "
                "read the overrun"
            )
        else:
            first = index
    return found


def test_known_holds_at_most_one_overrun_row() -> None:
    """SPEC-109 second review: the live table has one overrun row at most, so none can displace it.

    A clearing pull request files a sink-kind row, never a second overrun row, so a filing passes.
    """
    assert extra_overrun_rows(soak_known.KNOWN) == []


@pytest.mark.parametrize(
    ("rows", "says"),
    [
        (
            (
                Known("fixture-overrun", "A fixture lead", "overrun"),
                FIXTURE_ROW,
                Known("fixture-second-overrun", "Another fixture lead", "overrun"),
            ),
            "row 2 (fixture-second-overrun, under 'Another fixture lead') is a second overrun row",
        ),
        ((FIXTURE_ROW, Known("fixture-overrun", "A fixture lead", "overrun")), ""),
    ],
    ids=["two-overrun-rows", "one-overrun-row"],
)
def test_the_overrun_row_count_check_can_actually_fail(rows: tuple[Known, ...], says: str) -> None:
    """SPEC-109 second review: a second overrun row is named with its reason; one row is silent."""
    found = extra_overrun_rows(rows)
    if says:
        assert len(found) == 1 and found[0].startswith(says), found
        assert "only one may read the overrun" in found[0], found
    else:
        assert found == [], found


LIVE_OVERRUN = "starved-instant-call"
"""The live overrun row :func:`test_the_overrun_row_is_live` holds (SPEC-109 FR-002)."""


def test_the_overrun_row_is_live() -> None:
    """SPEC-109 FR-002: the live overrun row is of its kind, carries no predicate, names open §12.

    Live content: looked up by name at test time, so the change that ends the excuse removes this
    test with the row, and the change that closes the timing item moves the row's lead.
    """
    row = _live_row(LIVE_OVERRUN)
    assert row.kind == soak_verdict.OVERRUN == "overrun", row
    assert row.predicate is None, row
    assert " ".join(row.item.split()) in open_item_leads(), row.item


def test_the_overrun_test_lives_outside_the_clearing_file() -> None:
    """SPEC-109 FR-002: the clearing file holds no overrun constant or function; the verdict does.

    Read from ``tests/soak_known.py``'s AST, never from its live rows: no top-level assignment of
    a number, no top-level name naming an overrun or a limit, and no top-level function naming
    an overrun or a starved call. The instrument finds what an author would name for the
    overrun; it cannot read intent, and a predicate a clearing pull request adds for a sink row
    is not its business. The budget, the size and the limit are in ``tests/soak_verdict.py``.
    """
    tree = ast.parse((_ROOT / "tests" / "soak_known.py").read_text(encoding="utf-8"))
    found: list[str] = []
    for node in tree.body:
        if isinstance(node, (ast.Assign, ast.AnnAssign)):
            targets = node.targets if isinstance(node, ast.Assign) else [node.target]
            names = [t.id for t in targets if isinstance(t, ast.Name)]
            value = node.value
            if isinstance(value, ast.Constant) and isinstance(value.value, (int, float)):
                found.append(f"a numeric constant: {names}")
            found.extend(f"an overrun name: {n}" for n in names if re.search("OVERRUN|LIMIT", n))
        elif isinstance(node, ast.FunctionDef) and re.search("overrun|starved", node.name):
            found.append(f"an overrun function: {node.name}")
    assert found == [], found
    assert soak_verdict.OVERRUN_LIMIT == 0.5
    assert soak_verdict.OVERRUN == "overrun"


OVERRUN_ROW = Known("fixture-overrun", "A fixture lead", "overrun")
"""A fixed overrun row, so the reading's corpus does not depend on the live row."""


def _took(name: str, budget: float, elapsed: float) -> Call:
    """Returns a call that began at 0.0 and took ``elapsed`` seconds, exact at the 1.5 s edge.

    Args:
      name: The operation.
      budget: Its timeout, 0.0 for none.
      elapsed: How long it took.

    Returns:
      The call.

    Raises:
      None.
    """
    return Call(name, 0, budget, 0.0, elapsed)


@pytest.mark.parametrize(
    ("calls", "known", "expected"),
    [
        ((_took("info", 0.0, 1.2),), (OVERRUN_ROW,), OVERRUN_ROW),
        ((_took("info", 0.0, 1.5),), (OVERRUN_ROW,), OVERRUN_ROW),
        ((_took("info", 0.0, 1.501),), (OVERRUN_ROW,), None),
        ((_took("flush", 0.2, 1.3),), (OVERRUN_ROW,), None),
        ((), (OVERRUN_ROW,), None),
        ((_took("info", 0.0, 1.2),), (), None),
        ((_took("info", 0.0, 1.2),), (FIXTURE_ROW_ANY,), None),
        ((_took("info", 0.0, 1.2), _took("info", 0.0, 1.6)), (OVERRUN_ROW,), None),
    ],
    ids=[
        "budget-0-at-1.2s",
        "budget-0-at-exactly-1.5s",
        "budget-0-at-1.501s",
        "budget-0.2-at-1.3s",
        "no-calls",
        "no-overrun-row",
        "late-write-only-table",
        "two-calls-one-outside",
    ],
)
def test_an_overrun_is_explained_only_by_its_test(
    calls: tuple[Call, ...], known: tuple[Known, ...], expected: Known | None
) -> None:
    """SPEC-109 FR-002: only every call of no timeout within 1.5 s reads as the overrun row.

    Each row passes its table explicitly, never the default. The 0.2 s budget is 0.1 s past its
    bound and under 1.5 s, so only the budget test refuses it. A table with only a late-write
    row whose predicate holds for everything explains nothing: the row is found by its kind, and
    its predicate is never read. Compared by identity, since ``Known`` compares without its
    predicate.
    """
    got = soak_verdict.explain_overrun(calls, known)
    assert got is expected, (got, expected)


def test_a_sink_signature_never_reads_an_overrun_row() -> None:
    """SPEC-109 FR-002: a sink's late write is never explained by an overrun row, nor its predicate.

    The overrun row's predicate is ``None``, which raises ``TypeError`` if called, so returning
    ``[]`` without raising is the proof that it was never called.
    """
    assert (
        soak_verdict.explain(["CloseBroken:late-write@1"], ORPHAN_LATE, LATE, (OVERRUN_ROW,)) == []
    )


def test_a_sink_row_with_no_predicate_explains_nothing() -> None:
    """SPEC-109 FR-002: a late-write row with no predicate explains nothing, and does not raise."""
    row = Known("x", "A fixture lead", "late-write")
    assert soak_verdict.explain(["CloseBroken:late-write@1"], ORPHAN_LATE, LATE, (row,)) == []


def _swap_predicate(events: Sequence[SinkEvent], closes: Closes) -> bool:
    """The swap row SPEC-097's closure dropped, kept here only as the hostile row to plant.

    Every unowed repeat's first take is ``_close_owed``'s, and every arm between the takes is a
    sink change's, ``_swap_sink``'s, with at least one.

    Args:
      events: One sink's events.
      closes: Its close record, unread.

    Returns:
      Whether the sink's every unowed repeat has the swap's shape.

    Raises:
      None.
    """
    del closes
    closes_at = [event for event in events if isinstance(event, Close)]
    owners = take_of_each_close(events)
    found = False
    for first, second, a, b in zip(closes_at, closes_at[1:], owners, owners[1:], strict=False):
        if first.count != second.count:
            continue
        if a is None or b is None:
            return False
        low, high = sorted((a, b))
        if owed_between(events[low + 1 : high]):
            continue
        take = events[low]
        arms = [e for e in events[low + 1 : high] if isinstance(e, Arm) and not e.by_writer]
        if not isinstance(take, Take) or take.by != "_close_owed":
            return False
        if not arms or any(arm.by != "_swap_sink" for arm in arms):
            return False
        found = True
    return found


OLD_FENCED_LEAD = (
    "A `fenced` retarget whose stop's wait ran out re-arms the sink the stop closed, so it is "
    "closed a second time at the same write count"
)
"""The lead of the ``fenced`` item before SPEC-108 narrowed it, which no longer stands open."""

FENCED_LEAD = (
    "A sink change a shutdown withheld still arms the sink it installs where the marking take "
    "did not see the worker retired or its section cedes a kept sink, so that sink can be closed "
    "a second time at the same write count"
)
"""The narrowed item's lead (SPEC-108): its residual and its cede cost record Shape A's shape."""

PLANTED = Known("fenced-rearm", FENCED_LEAD, "repeat", _swap_predicate)
"""The row a clearing pull request could add for the narrowed item, which must be refused."""


_SHAPE_A_RECORDS: dict[str, tuple[list[SinkEvent], str]] = {
    "shape-a": (SHAPE_A, "CloseBroken:repeat@1"),
    "third-consequence": (THIRD_CONSEQUENCE, "CloseBroken:repeat@2"),
    "third-forced": (THIRD_FORCED, "CloseBroken:repeat@2"),
}
"""Every record of Shape A the guard reads, with the one signature each must carry.

The two third-consequence records are Shape A after a take the library put back (SPEC-110): a
row keyed on the put-back, which Shape A's own record does not carry, would otherwise explain them
with every test green. The forced ``fenced`` record is not here since SPEC-108: it is one close,
not a repeat, so it is no record of Shape A.
"""


def _shape_a_explainers(known: Sequence[Known]) -> dict[str, list[str]]:
    """Returns, for each record of Shape A, the rows that explain it.

    The records are :data:`_SHAPE_A_RECORDS`: Shape A's, and the third consequence, constructed
    and as the forced run records it. The forced ``fenced`` record left them with SPEC-108, since
    it is one close, not a repeat.

    Args:
      known: The rows to read against.

    Returns:
      Each record's name and the names of the rows that read it as known.

    Raises:
      None.
    """
    found: dict[str, list[str]] = {}
    for name, (record, signature) in _SHAPE_A_RECORDS.items():
        events = list(record)
        assert soak_verdict.signatures_of(events, closes_of(events)) == [signature], (
            f"{name} is no longer a repeat close, so explaining nothing here would prove nothing"
        )
        rows = soak_verdict.explain_run([(events, closes_of(events))], known)
        found[name] = [row.name for row in rows]
    return found


def test_no_known_row_explains_shape_a() -> None:
    """FR-002: no live ``KNOWN`` row reads Shape A's record as known.

    The narrowed open item's records are Shape A's exactly, and a regression of the swap item
    SPEC-097 closed, or of SPEC-108, records the same, so a row for either would read the
    regression as known. SPEC-110 adds Shape A after a put-back take, constructed and forced,
    which a row keyed on the put-back could explain without touching Shape A's own record.
    """
    found = _shape_a_explainers(soak_known.KNOWN)
    assert found == {name: [] for name in _SHAPE_A_RECORDS}, (
        f"a live row explains a record of Shape A: {found}"
    )


def test_a_planted_fenced_row_is_refused_though_its_item_is_open() -> None:
    """FR-002: the row a clearing pull request could add passes the open-item check, and is caught.

    That is why ``test_no_known_row_explains_shape_a`` exists: the open-item check alone would
    admit it, since the narrowed item is open. The ``fenced`` lead SPEC-108 narrowed is no longer
    an open lead.
    """
    leads = open_item_leads()
    assert OLD_FENCED_LEAD not in leads
    assert PLANTED.item in leads
    planted = (*FIXTURE, PLANTED)
    assert _shape_a_explainers(planted) == {
        "shape-a": ["fenced-rearm"],
        "third-consequence": [],
        "third-forced": ["fenced-rearm"],
    }


def _put_back_repeat(events: Sequence[SinkEvent], closes: Closes) -> bool:
    """A hostile repeat row's predicate: the sink's record carries a put-back.

    Args:
      events: One sink's events.
      closes: Its close record, unread.

    Returns:
      Whether any event is a :class:`PutBack`.

    Raises:
      None.
    """
    del closes
    return any(isinstance(event, PutBack) for event in events)


PUT_BACK_REPEAT = Known("put-back-repeat", FENCED_LEAD, "repeat", _put_back_repeat)
"""A row a clearing pull request could add that reads Shape A after a put-back as known."""


def test_a_planted_put_back_row_is_refused_though_its_item_is_open() -> None:
    """SPEC-110: a repeat row keyed on a put-back explains Shape A after one, and the guard sees it.

    Shape A's own record carries no put-back, so with only that record the guard would read this
    row as harmless; the third consequence's two records name it.
    """
    assert PUT_BACK_REPEAT.item in open_item_leads()
    found = _shape_a_explainers((*FIXTURE, PUT_BACK_REPEAT))
    assert found == {
        "shape-a": [],
        "third-consequence": ["put-back-repeat"],
        "third-forced": ["put-back-repeat"],
    }, found


def foreign_kinds(rows: Sequence[Known]) -> list[str]:
    """Returns one finding per row whose kind is neither a sink kind a row may explain nor overrun.

    ``explain`` reads only rows of a kind in ``soak_verdict.KINDS`` and ``explain_overrun`` only
    the ``OVERRUN`` row, so a row of any other kind explains nothing; held here, outside the
    clearing files, so a row claiming ``untaken`` or ``unpaired-put-back`` is named at once
    rather than lying inert in the clearing file (SPEC-110).

    Args:
      rows: The rows to check.

    Returns:
      ``<name>: kind <kind> is not one a row may explain`` for each such row, in order.

    Raises:
      None.
    """
    allowed = (*soak_verdict.KINDS, soak_verdict.OVERRUN)
    return [
        f"{row.name}: kind {row.kind} is not one a row may explain"
        for row in rows
        if row.kind not in allowed
    ]


def test_every_known_row_has_a_kind_a_row_may_explain() -> None:
    """SPEC-110: every live row's kind is a sink kind in ``KINDS``, or the overrun kind."""
    assert foreign_kinds(soak_known.KNOWN) == []


@pytest.mark.parametrize(
    ("rows", "says"),
    [
        ((FIXTURE_ROW, OVERRUN_ROW), ""),
        (
            (FIXTURE_ROW, Known("explains-unpaired", "A fixture lead", "unpaired-put-back")),
            "explains-unpaired: kind unpaired-put-back is not one a row may explain",
        ),
        (
            (Known("explains-untaken", "A fixture lead", "untaken"),),
            "explains-untaken: kind untaken is not one a row may explain",
        ),
    ],
    ids=["a-sink-row-and-the-overrun-row", "unpaired-put-back", "untaken"],
)
def test_the_kind_check_can_actually_fail(rows: tuple[Known, ...], says: str) -> None:
    """SPEC-110: the kind check names a row of a kind no reading honours, and is silent otherwise."""
    found = foreign_kinds(rows)
    assert found == ([says] if says else []), found


def test_a_soak_record_names_who_armed_and_took_and_what_came_after() -> None:
    """FR-001: the record labels each mark and ends with what came after the last close.

    Over Shape A's record it names the orphan log's entry, its arm by ``_note_orphan_emit``, the
    ``_close_owed`` take and the sink change's arm; the forced ``fenced`` record, since SPEC-108,
    carries no sink change's arm. Over a late write it ends with the write, and with ``nothing``
    where nothing followed.
    """
    events = list(SHAPE_A)
    text = _sink_record(0, ["CloseBroken:repeat@1"], events, closes_of(events))
    for mark in (
        "note(Thread-1 (runner))",
        "arm(writer:_note_orphan_emit)",
        "take(_close_owed)",
        "arm(change:_swap_sink)",
    ):
        assert mark in text, text
    assert text.endswith("\n  after the last close: nothing"), text
    fenced = list(FENCED)
    fixed = _sink_record(0, [], fenced, closes_of(fenced))
    assert "take(_close_owed)" in fixed, fixed
    assert "arm(change:_swap_sink)" not in fixed, fixed
    late = _sink_record(1, ["CloseBroken:late-write@1"], ORPHAN_LATE, LATE)
    assert late.endswith(f"\n  after the last close: write({T2})"), late


def test_a_fixed_records_closes_follow_from_its_events() -> None:
    """The fixed record's close record since SPEC-108: one write, one close at count 1."""
    events = list(FENCED)
    assert closes_of(events) == Closes(1, (1,), (1,))


def _projection(events: Sequence[object]) -> list[tuple[object, ...]]:
    """Returns what a record says, without the instants and closer names that vary per run.

    Args:
      events: One sink's events.

    Returns:
      Each event's type and its labels: ``by`` and ``by_writer``, a thread, or a count; a
      put-back shows as ``("put-back", by)`` (SPEC-110).

    Raises:
      None.
    """
    shown: list[tuple[object, ...]] = []
    for event in events:
        if isinstance(event, Arm):
            shown.append(("arm", event.by_writer, event.by))
        elif isinstance(event, Take):
            shown.append(("take", event.by))
        elif isinstance(event, (Note, Write)):
            shown.append((type(event).__name__, event.thread))
        elif isinstance(event, Close):
            shown.append(("close", event.count))
        elif isinstance(event, PutBack):
            shown.append(("put-back", event.by))
    return shown


@pytest.mark.usefixtures("no_close_left_in_flight")
def test_the_forced_fenced_choreography_records_the_fixed_record(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Ruling 4 of SPEC-099's plan: the fixed ``FENCED`` record is what the library records today.

    ``tests/test_shutdown_mid_swap.py``'s forced ``fenced`` choreography, run under the soak's
    wrappers with B's writes and closes fed to the record as the model's recorders feed it: a
    close's count is B's delivery calls so far. Then the exit's ``_close_owed`` runs, and since
    SPEC-108 it closes nothing more of B, because the withheld change armed nothing.
    """
    soak = _SoakRecord()
    _install(monkeypatch, soak)
    a, b = Sink("A"), Sink("B")
    soak.register(b)
    calls: collections.Counter[int] = collections.Counter()
    real_emit, real_close = Sink.emit, Sink.close

    def emit(self: Sink, batch: list[dict[str, object]]) -> None:
        calls[id(self)] += 1
        soak.add(self, Write(threading.current_thread().name))
        real_emit(self, batch)

    def close(self: Sink) -> None:
        soak.add(self, Close(calls[id(self)], threading.current_thread().name, time.monotonic()))
        real_close(self)

    monkeypatch.setattr(Sink, "emit", emit)
    monkeypatch.setattr(Sink, "close", close)
    assert _force_fenced(monkeypatch, a, b) == ["fenced"], "the premise: the retarget fenced"
    assert b.close_seen.wait(10.0), f"the stop never closed B: {b}"
    _lifecycle._close_owed()
    assert _projection(soak.events_of(b)) == _projection(FENCED), soak.events_of(b)


STEP_WAIT = 10.0
"""Seconds the forced late-write test's own thread waits for each step to arrive, or to leave."""

PARK_WAIT = 6 * STEP_WAIT
"""Seconds a parked thread of that test waits to be released: far longer than a step's wait.

The two bounds must differ. The test's thread waits for log B's owed check while the stop is
parked, and that wait starts after the park did. With one bound for both, a log B that cannot pass
its check while the stop holds the lock outlasts the park: the stop goes on, B passes its check
behind it just inside the step's wait, and the test fails later naming the park, which is not the
step that never happened. With the park the longer, the step's own wait lapses first and names it.
"""


class _ReturnSignalled(Recorder):
    """The model's recorder, setting an event once a close of it has returned."""

    def __init__(self) -> None:
        super().__init__(0.0)
        self.close_returned = threading.Event()

    def close(self) -> None:
        super().close()
        self.close_returned.set()


@pytest.mark.usefixtures("no_close_left_in_flight")
def test_a_log_that_passed_its_owed_check_inside_the_take_is_recorded_before_it(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A log whose owed check passes inside the stop's take is recorded before that take.

    The library's take pops the sink from the owed record in its first statement, and the orphan
    path reads that record under no lock. Here the stop is parked inside the library's take, ahead
    of that pop, under the soak's wrapper; log B then passes its owed check, finds the sink still
    owed, arms nothing, and is parked ahead of its delivery; the stop is released, pops, closes
    and returns; and B writes after the close. That is §12's orphan late write, forced, and the
    soak's own record of it must say so: B's ``Note`` before the ``Take``, the late write found,
    and the live ``orphan-write-after-close`` row explaining it. A soak that records the ``Take``
    before calling the library's take records B's ``Note`` after it, and the row, rightly,
    explains nothing. Events and joins only, each bounded and named, the two parks bounded by
    :data:`PARK_WAIT` so that a step that never happens is the one named, with the model's own
    recorder feeding the record as it does in a soak item. This test reads the library's open
    behaviour, so the spec that closes the row's item removes it with the row.
    """
    row = _live_row(LIVE_LATE_WRITE)
    sink = _ReturnSignalled()
    at_take, take_go = threading.Event(), threading.Event()
    b_checked, b_go = threading.Event(), threading.Event()
    never: list[str] = []
    true_take = _lifecycle._CloseRegistry.take
    true_note = log_foundry.api._note_orphan_emit

    def parked_take(registry: Any, target: Any, rule: Any) -> Any:
        if target is sink and not at_take.is_set():
            at_take.set()
            if not take_go.wait(PARK_WAIT):
                never.append("the stop was never released into the library's take")
        return true_take(registry, target, rule)

    def parked_note(target: Any) -> None:
        true_note(target)
        if target is sink and threading.current_thread().name == LATE_LOG:
            b_checked.set()
            if not b_go.wait(PARK_WAIT):
                never.append("log B was never released into its delivery")

    monkeypatch.setattr(_lifecycle._CloseRegistry, "take", parked_take)
    monkeypatch.setattr(log_foundry.api, "_note_orphan_emit", parked_note)
    soak = _SoakRecord()
    _install(monkeypatch, soak)
    soak.register(sink)
    log_foundry.configure(service="soak-known", sink=sink)
    log_foundry.info("a")
    stop = threading.Thread(
        target=log_foundry.shutdown, kwargs={"timeout": 5.0}, name="stop", daemon=True
    )
    log_b = threading.Thread(target=log_foundry.info, args=("b",), name=LATE_LOG, daemon=True)
    started: list[threading.Thread] = []
    try:
        stop.start()
        started.append(stop)
        assert at_take.wait(STEP_WAIT), "the stop never reached its take of the sink"
        log_b.start()
        started.append(log_b)
        assert b_checked.wait(STEP_WAIT), (
            "log B never passed its owed check while the stop was held inside its take"
        )
        assert _lifecycle._state._closes.owes(sink), (
            "the premise: the stop is held ahead of its pop, so B's check found the sink owed"
        )
        take_go.set()
        assert sink.close_returned.wait(STEP_WAIT), (
            "the sink's close never returned once the stop was released into its take"
        )
        stop.join(STEP_WAIT)
        assert not stop.is_alive(), "the stop never returned once released into its take"
        assert sink.record.closes().at_return == (1,), (
            f"the premise: one close returned, at one write, before B wrote: {sink.record.closes()}"
        )
        b_go.set()
        log_b.join(STEP_WAIT)
        assert not log_b.is_alive(), "log B never returned once released into its delivery"
    finally:
        take_go.set()
        b_go.set()
        for thread in started:
            thread.join(STEP_WAIT)
    assert not never, never

    events, closes = soak.events_of(sink), sink.record.closes()
    shown = _projection(events)
    assert ("Note", LATE_LOG) in shown and ("take", "_close_owed") in shown, (
        f"the record misses log B's note or the stop's take: {shown}"
    )
    note_b, take = shown.index(("Note", LATE_LOG)), shown.index(("take", "_close_owed"))
    assert note_b < take, (
        f"log B passed its owed check before the take and is recorded after it: {shown}"
    )
    assert shown == [
        ("Note", "MainThread"),
        ("arm", True, "_note_orphan_emit"),
        ("Write", "MainThread"),
        ("Note", LATE_LOG),
        ("take", "_close_owed"),
        ("close", 1),
        ("Write", LATE_LOG),
    ], shown
    signatures = soak_verdict.signatures_of(events, closes)
    assert signatures == ["CloseBroken:late-write@1"], signatures
    assert row.predicate(events, closes) is True, shown
    explained = soak_verdict.explain(signatures, events, closes, (row,))
    assert [known.name for known in explained] == [LIVE_LATE_WRITE], (
        f"the forced orphan late write is explained by {[known.name for known in explained]}: "
        f"{shown}"
    )


SHUTDOWN_WAIT = 5.0
"""Seconds each ``shutdown()`` of the forced put-back runs is given."""


def _interrupt_next_inline_choice(monkeypatch: pytest.MonkeyPatch) -> list[int]:
    """Makes the next ``shutdown()`` raise ``KeyboardInterrupt`` between its take and its close.

    ``_close_owed`` picks its inline close with ``_inline_close_choice`` after its take and before
    any close is handed off, so an interrupt raised there reaches its ``finally``, which puts every
    taken sink back (``_put_back_ordered``). The choice raises once and then behaves as the
    library's own.

    Args:
      monkeypatch: The test's monkeypatch.

    Returns:
      A list that gains one entry each time the interrupt is raised.

    Raises:
      None.
    """
    fired: list[int] = []
    true_choice = _lifecycle._inline_close_choice

    def choice(owed: Any, worker: Any) -> Any:
        if not fired:
            fired.append(1)
            raise KeyboardInterrupt
        return true_choice(owed, worker)

    monkeypatch.setattr(_lifecycle, "_inline_close_choice", choice)
    return fired


def _log_on_late_thread(message: str) -> None:
    """Makes one orphan log on a thread named :data:`LATE_LOG`, and waits for it to return.

    Args:
      message: The log's message.

    Returns:
      None.

    Raises:
      None.
    """
    thread = threading.Thread(target=log_foundry.info, args=(message,), name=LATE_LOG, daemon=True)
    thread.start()
    thread.join(STEP_WAIT)
    assert not thread.is_alive(), "the late log never returned"


@pytest.mark.usefixtures("no_close_left_in_flight")
def test_a_forced_put_back_before_a_second_log_reads_as_its_takes_undoing(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """SPEC-110 FR-001, FR-004: the first consequence, forced, records the put-back and reads clean.

    One log, a ``shutdown()`` interrupted between its take and its close so the library puts the
    sink back, a second log on :data:`LATE_LOG` that finds the sink owed and arms nothing, and a
    ``shutdown()`` that takes and closes it at count 2. The record holds one ``PutBack`` after the
    first ``Take``, naming the very entry the interrupted take returned, which a spy beneath the
    soak's wrapper reads, recorded by ``_put_back_ordered`` once the sink is owed again and under
    ``_state._lock``; the record keeps that entry alive; and the close pairs with the second take,
    the one that closed it. Every assertion is made before the cleanup ``shutdown()``.
    """
    sink = Recorder(0.0)
    returned = _spy_on_takes(monkeypatch, sink)
    soak = _SoakRecord()
    _install(monkeypatch, soak)
    soak.register(sink)
    at_add: list[tuple[bool, bool]] = []
    real_add = soak.add

    def add(target: object, event: SinkEvent) -> None:
        if target is sink and isinstance(event, PutBack):
            at_add.append(
                (_lifecycle._state._closes.owes(sink), _lifecycle._state._lock._is_owned())
            )
        real_add(target, event)

    monkeypatch.setattr(soak, "add", add)
    log_foundry.configure(service="soak-known", sink=sink)
    log_foundry.info("a")
    fired = _interrupt_next_inline_choice(monkeypatch)
    with pytest.raises(KeyboardInterrupt):
        log_foundry.shutdown(timeout=SHUTDOWN_WAIT)
    _log_on_late_thread("b")
    log_foundry.shutdown(timeout=SHUTDOWN_WAIT)

    events, closes = soak.events_of(sink), sink.record.closes()
    shown = _projection(events)
    assert shown == [
        ("Note", "MainThread"),
        ("arm", True, "_note_orphan_emit"),
        ("Write", "MainThread"),
        ("take", "_close_owed"),
        ("put-back", "_put_back_ordered"),
        ("Note", LATE_LOG),
        ("Write", LATE_LOG),
        ("take", "_close_owed"),
        ("close", 2),
    ], shown
    put_backs = [index for index, event in enumerate(events) if isinstance(event, PutBack)]
    assert put_backs == [4], shown
    take, put_back = events[3], events[4]
    assert isinstance(take, Take), events
    assert isinstance(put_back, PutBack), events
    assert put_back.by == "_put_back_ordered", put_back
    assert take.entry == id(returned[0]), (
        f"the Take names entry {take.entry}, not the _Close the library's take returned"
    )
    assert put_back.entry == take.entry, (put_back, take)
    assert any(kept is returned[0] for kept in soak.entries), (
        "the record does not hold the entry the Take names, so its id() can be reused"
    )
    assert at_add == [(True, True)], (
        "the soak recorded the put-back before the library returned the sink to the owed record, "
        f"or off the lock: {at_add}"
    )
    assert pair_takes(events) == Pairing([7], [3], []), pair_takes(events)
    assert soak_verdict.signatures_of(events, closes) == [], shown
    text = _sink_record(0, [], events, closes)
    assert "put-back(_put_back_ordered)" in text, text
    assert fired == [1], fired
    log_foundry.shutdown(timeout=SHUTDOWN_WAIT)


@pytest.mark.usefixtures("no_close_left_in_flight")
def test_a_forced_put_back_of_the_last_take_is_not_the_orphan_late_write(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """SPEC-110 FR-003, FR-004: the second consequence, forced, stays red and is never known.

    One log, a ``shutdown()`` closing at 1, a second log on :data:`LATE_LOG` that arms and
    writes, and a ``shutdown()`` interrupted between its take and its close, so the library puts
    the sink back and still owes it a close. The record carries ``late-write@1``; the live
    ``orphan-write-after-close`` row, whose item says its sink is owed nothing, answers ``False``,
    and the live ``KNOWN`` explains nothing, over this record and over the fixed
    :data:`SECOND_CONSEQUENCE` it is held to. ``owes`` and the signature hold only before the
    cleanup ``shutdown()``, which closes the sink. This reads the live row, so the spec that
    closes the row's item removes it with the row.
    """
    row = _live_row(LIVE_LATE_WRITE)
    sink = Recorder(0.0)
    soak = _SoakRecord()
    _install(monkeypatch, soak)
    soak.register(sink)
    log_foundry.configure(service="soak-known", sink=sink)
    log_foundry.info("a")
    log_foundry.shutdown(timeout=SHUTDOWN_WAIT)
    _log_on_late_thread("c")
    fired = _interrupt_next_inline_choice(monkeypatch)
    with pytest.raises(KeyboardInterrupt):
        log_foundry.shutdown(timeout=SHUTDOWN_WAIT)

    events, closes = soak.events_of(sink), sink.record.closes()
    with _lifecycle._state._lock:
        owed = _lifecycle._state._closes.owes(sink)
    shown = _projection(events)
    assert shown == _projection(SECOND_CONSEQUENCE), shown
    assert owed, "the premise: the library still owes the sink a close after the put-back"
    assert soak_verdict.signatures_of(events, closes) == ["CloseBroken:late-write@1"], shown
    assert row.predicate(events, closes) is False, (
        f"the live row explains a sink the library still owes a close: {shown}"
    )
    assert soak_verdict.explain_run([(events, closes)], soak_known.KNOWN) == [], shown
    assert soak_verdict.explain_run([(SECOND_CONSEQUENCE, LATE)], soak_known.KNOWN) == []
    assert fired == [1], fired
    log_foundry.shutdown(timeout=SHUTDOWN_WAIT)


@pytest.mark.usefixtures("no_close_left_in_flight")
def test_a_forced_put_back_before_shape_a_reads_as_a_repeat(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """SPEC-110 FR-002, FR-004: the third consequence, forced, reads ``repeat@2`` as its control.

    Two sequences on one runtime, one sink each. The control: one log, a second log on
    :data:`LATE_LOG` that finds the sink owed, a ``shutdown()`` closing at 2, a planted change
    arm, and ``_close_owed()`` closing again at 2, which is Shape A. The other makes the same
    steps with an interrupted ``shutdown()`` first, whose take the library puts back. The planted
    arm is made as a sink change makes it, by a function named ``_swap_sink`` calling the
    registry's ``arm`` under ``_state._lock``, since the library's own swap is not forced. Before
    SPEC-110 the put-back take owned the first close and the second log excused the repeat; now
    both sequences give the same ``repeat@2``. Read against :data:`FIXTURE` only, never the live
    ``KNOWN``, and every assertion is made before the cleanup ``shutdown()``.
    """
    soak = _SoakRecord()
    _install(monkeypatch, soak)

    def _swap_sink(target: Recorder) -> None:
        with _lifecycle._state._lock:
            _lifecycle._state._closes.arm(target)

    control, undone = Recorder(0.0), Recorder(0.0)
    soak.register(control)
    soak.register(undone)
    log_foundry.configure(service="soak-known", sink=control)
    log_foundry.info("a")
    _log_on_late_thread("b")
    log_foundry.shutdown(timeout=SHUTDOWN_WAIT)
    _swap_sink(control)
    _lifecycle._close_owed()
    log_foundry.configure(service="soak-known", sink=undone)
    log_foundry.info("a")
    fired = _interrupt_next_inline_choice(monkeypatch)
    with pytest.raises(KeyboardInterrupt):
        log_foundry.shutdown(timeout=SHUTDOWN_WAIT)
    _log_on_late_thread("b")
    log_foundry.shutdown(timeout=SHUTDOWN_WAIT)
    _swap_sink(undone)
    _lifecycle._close_owed()

    first, second = soak.events_of(control), soak.events_of(undone)
    head = [("Note", "MainThread"), ("arm", True, "_note_orphan_emit"), ("Write", "MainThread")]
    late = [("Note", LATE_LOG), ("Write", LATE_LOG)]
    shape_a = [
        ("take", "_close_owed"),
        ("close", 2),
        ("arm", False, "_swap_sink"),
        ("take", "_close_owed"),
        ("close", 2),
    ]
    assert _projection(first) == [*head, *late, *shape_a], _projection(first)
    assert _projection(second) == [
        *head,
        ("take", "_close_owed"),
        ("put-back", "_put_back_ordered"),
        *late,
        *shape_a,
    ], _projection(second)
    assert _projection(second) == _projection(THIRD_FORCED), _projection(second)
    found = soak_verdict.signatures_of(first, control.record.closes())
    assert found == ["CloseBroken:repeat@2"], found
    assert soak_verdict.signatures_of(second, undone.record.closes()) == found, (
        f"the put-back take still owns the first close: {pair_takes(second)}"
    )
    assert pair_takes(second).undone == [3], pair_takes(second)
    for events, sink in ((first, control), (second, undone)):
        assert soak_verdict.explain_run([(events, sink.record.closes())], FIXTURE) == []
    assert fired == [1], fired
    log_foundry.shutdown(timeout=SHUTDOWN_WAIT)


_WRITE_SITES = collections.Counter(
    {
        ("api.py", "_log", "run_delivery"): 1,
        ("api.py", "_log", "emit"): 1,
        ("worker.py", "_emit", "run_delivery"): 1,
        ("worker.py", "_emit", "emit"): 1,
    }
)
_HANDERS = frozenset({"run_delivery", "emit", "deliver", "emit_via_deliver"})


def write_sites(sources: dict[str, str]) -> collections.Counter[tuple[str, str, str]]:
    """Returns every call that hands a sink a batch, by module, enclosing function and callee.

    Module-level calls are counted under ``"<module>"``, so a call outside any function is seen.

    Args:
      sources: Each module's file name and text.

    Returns:
      How many such calls each ``(file, function, callee)`` makes.

    Raises:
      SyntaxError: If a source does not parse.
    """
    found: collections.Counter[tuple[str, str, str]] = collections.Counter()
    for name, text in sources.items():
        tree = ast.parse(text)
        parents = {child: node for node in ast.walk(tree) for child in ast.iter_child_nodes(node)}
        for node in ast.walk(tree):
            if not isinstance(node, ast.Call):
                continue
            func = node.func
            callee = func.attr if isinstance(func, ast.Attribute) else getattr(func, "id", None)
            if callee not in _HANDERS:
                continue
            owner: ast.AST = node
            where = "<module>"
            while owner in parents:
                owner = parents[owner]
                if isinstance(owner, (ast.FunctionDef, ast.AsyncFunctionDef)):
                    where = owner.name
                    break
            found[(name, where, str(callee))] += 1
    return found


def test_every_place_the_library_hands_a_sink_a_batch_is_known() -> None:
    """FR-002: outside ``sinks/`` the library hands a sink a batch at exactly four call sites.

    The orphan path's ``api._log`` calls ``_note_orphan_emit`` before either of its two, and the
    worker's ``_emit`` writes on ``log-foundry-worker``, so every caller-thread write follows its
    own ``Note``: the late-write predicate rests on that. A fifth site fails here, naming itself,
    and must be read against the predicate before it lands.
    """
    package = _ROOT / "src" / "log_foundry"
    sources = {path.name: path.read_text(encoding="utf-8") for path in package.glob("*.py")}
    found = write_sites(sources)
    assert found == _WRITE_SITES, sorted((found - _WRITE_SITES) + (_WRITE_SITES - found))


@pytest.mark.parametrize(
    ("source", "site"),
    [
        ("def f(sink):\n    sink.emit([])\n", ("x.py", "f", "emit")),
        ("sink.deliver([])\n", ("x.py", "<module>", "deliver")),
        ("async def g(s):\n    await s.emit_via_deliver([])\n", ("x.py", "g", "emit_via_deliver")),
    ],
    ids=["in-a-function", "at-module-level", "in-a-coroutine"],
)
def test_the_write_site_roster_can_actually_fail(source: str, site: tuple[str, str, str]) -> None:
    """The roster's planted samples, a call at module level included."""
    assert write_sites({"x.py": source}) == collections.Counter({site: 1})


_CEILING_LINE = re.compile(
    r'^\s*"(?P<name>[^"]+)":\s*(?P<value>\d+),\s*#(?P<comment>.*)$', re.MULTILINE
)


def ceiling_findings(text: str, rows: frozenset[str]) -> list[str]:
    """Returns what is wrong with ``tests/soak_ceilings.py``'s entries, naming each line.

    Every entry must name a ``KNOWN`` row, so renaming a row cannot shed its measured ceiling,
    and carry on its own line a measurement (``measured`` and a number), the commit it was
    measured at, and "x2 under, x3 over".

    Args:
      text: The file's text.
      rows: The ``KNOWN`` rows' names.

    Returns:
      One finding per fault, each naming its line; empty when every entry holds.

    Raises:
      None.
    """
    body = text.split("CEILINGS: dict[str, int] = {", 1)[1].split("\n}", 1)[0]
    findings: list[str] = []
    for line in (line for line in body.splitlines() if line.strip()):
        entry = _CEILING_LINE.match(line)
        if entry is None:
            findings.append(f"not an entry with a comment: {line!r}")
            continue
        comment = entry["comment"]
        if entry["name"] not in rows:
            findings.append(f"names no row: {line!r}")
        if not re.search(r"\bmeasured\b.*\d", comment):
            findings.append(f"no measurement: {line!r}")
        if not re.search(r"\b[0-9a-f]{8,40}\b", comment):
            findings.append(f"no commit: {line!r}")
        if "x2 under, x3 over" not in comment:
            findings.append(f'no "x2 under, x3 over": {line!r}')
    return findings


_CEILINGS_TEXT = (_ROOT / "tests" / "soak_ceilings.py").read_text(encoding="utf-8")
_ROWS = frozenset(row.name for row in soak_known.KNOWN)


def test_every_ceiling_names_a_row_and_carries_its_derivation() -> None:
    """FR-002: every measured ceiling names a row and says how it was measured, and when.

    A row ``CEILINGS`` does not name reads ``UNMEASURED_CEILING``.
    """
    assert ceiling_findings(_CEILINGS_TEXT, _ROWS) == []
    assert set(soak_ceilings.CEILINGS) <= _ROWS
    assert soak_ceilings.ceiling_of("no-such-row") == soak_ceilings.UNMEASURED_CEILING == 3


_FIXTURE_CEILINGS = (
    "CEILINGS: dict[str, int] = {\n"
    '    "fixture-late-write": 9,  # measured 3 a night at 0123abcd and 2 at 4567cdef; '
    "x2 under, x3 over\n"
    "}\n"
)
"""A fixed ceilings file for the check's own corpus, so it does not depend on the live entries."""
_FIXTURE_ROWS = frozenset({"fixture-late-write"})


@pytest.mark.parametrize(
    ("old", "new", "says"),
    [
        ("measured 3 a night", "3 a night", "no measurement"),
        ("; x2 under, x3 over", "; doubled", 'no "x2 under, x3 over"'),
        ('"fixture-late-write":', '"renamed-row":', "names no row"),
    ],
    ids=["no-measurement", "no-derivation", "no-row"],
)
def test_the_ceiling_check_can_actually_fail(old: str, new: str, says: str) -> None:
    """Each planted fault in a fixed ceilings file is named, with its line."""
    assert ceiling_findings(_FIXTURE_CEILINGS, _FIXTURE_ROWS) == []
    assert _FIXTURE_CEILINGS.count(old) == 1, old
    planted = _FIXTURE_CEILINGS.replace(old, new)
    findings = ceiling_findings(planted, _FIXTURE_ROWS)
    assert any(says in finding for finding in findings), findings
    assert all("fixture-late-write" in f or "renamed-row" in f for f in findings), findings


_ANCHOR = re.compile(r"\b[0-9a-f]{8,40}\b")


def test_a_ceiling_with_no_commit_is_named_however_many_it_cited() -> None:
    """A ceiling's line loses every commit it cites: ``no commit``; any one alone still anchors it.

    The anchors are derived from the line, so the row tests "no commit" whatever number of
    measurements the comment cites, rather than assuming two.
    """
    (line,) = [entry[0] for entry in _CEILING_LINE.finditer(_FIXTURE_CEILINGS)]
    anchors = sorted(set(_ANCHOR.findall(line.split("#", 1)[1])))
    assert anchors, line
    stripped = line
    for anchor in anchors:
        stripped = stripped.replace(anchor, "a commit")
    findings = ceiling_findings(_FIXTURE_CEILINGS.replace(line, stripped), _FIXTURE_ROWS)
    assert findings and all("no commit" in finding for finding in findings), findings
    for kept in anchors if len(anchors) > 1 else ():
        others = line
        for anchor in anchors:
            if anchor != kept:
                others = others.replace(anchor, "a commit")
        assert ceiling_findings(_FIXTURE_CEILINGS.replace(line, others), _FIXTURE_ROWS) == [], kept


_FILED_LINE = re.compile(r'^    "[0-9]+-[0-9]+": ".+",$')


def filed_night_findings(text: str) -> list[str]:
    """Returns every line of ``tests/soak_known.py``'s text that breaks the filing's one-line form.

    ``scripts/pr-queue/queue.sh`` greps the file for the exact line, so a filing inside
    ``FILED_NIGHTS`` written another way would not clear its night, and a line of that shape
    anywhere else, a comment included, would clear one it should not.

    Args:
      text: The file's text.

    Returns:
      One finding per offending line; empty when the file holds.

    Raises:
      None.
    """
    head, _, rest = text.partition("FILED_NIGHTS: dict[str, str] = {")
    body, _, tail = rest.partition("}")
    findings = [
        f"a filing outside FILED_NIGHTS: {line!r}"
        for line in (head + tail).splitlines()
        if _FILED_LINE.match(line)
    ]
    findings += [
        f"not one filing a line: {line!r}"
        for line in body.splitlines()
        if line.strip() and not _FILED_LINE.match(line)
    ]
    return findings


_KNOWN_TEXT = (_ROOT / "tests" / "soak_known.py").read_text(encoding="utf-8")
_FIXTURE_KNOWN_TEXT = (
    'KNOWN: tuple[Known, ...] = ()\n\nFILED_NIGHTS: dict[str, str] = {}\n"""Filings."""\n'
)
"""A fixed clearing-file text for the filing check's own corpus."""


def test_every_filed_night_is_one_line_the_queue_can_read() -> None:
    """FR-006: every filing is one line inside ``FILED_NIGHTS``, as the queue reads it."""
    assert filed_night_findings(_KNOWN_TEXT) == []
    body = _KNOWN_TEXT.partition("FILED_NIGHTS: dict[str, str] = {")[2].partition("}")[0]
    assert len([line for line in body.splitlines() if line.strip()]) == len(soak_known.FILED_NIGHTS)


@pytest.mark.parametrize(
    ("old", "new", "says"),
    [
        (
            "FILED_NIGHTS: dict[str, str] = {}",
            'FILED_NIGHTS: dict[str, str] = {\n  "1-1": "x",\n}',
            "not one",
        ),
        ("KNOWN: tuple", '    "1-1": "x",\nKNOWN: tuple', "outside"),
    ],
    ids=["wrong-indent-inside", "a-filing-outside"],
)
def test_the_filing_check_can_actually_fail(old: str, new: str, says: str) -> None:
    """A filing at the wrong indent, and a filing-shaped line outside the dict, are each named.

    Planted in a fixed text, so a populated live ``FILED_NIGHTS`` changes nothing here.
    """
    assert filed_night_findings(_FIXTURE_KNOWN_TEXT) == []
    assert _FIXTURE_KNOWN_TEXT.count(old) == 1, old
    findings = filed_night_findings(_FIXTURE_KNOWN_TEXT.replace(old, new))
    assert len(findings) == 1 and says in findings[0], findings
