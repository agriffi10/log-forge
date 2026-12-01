"""SPEC-085's constants, failure classes and pure oracles, which judge one cell from its records.

Every oracle here is a pure function over recorded data: it reads instants, counts and names that
the child process recorded, and raises a :class:`ModelFailure` whose signatures say which rule
broke, on which call and by how much. Nothing here reads a clock, starts a thread or touches the
library, so each oracle is held by a fixture corpus in ``tests/test_model_oracles.py`` that asserts
silence as well as failure.

**Every duration is a subtraction of two recorded instants, and every comparison fails only when a
value is too large.** No oracle asserts a lower bound on how long anything took (FR-003), and
``tests/test_timing_floors.py`` cannot see a subtraction of two recorded instants, so that rule is
held by ``test_no_oracle_fails_a_duration_for_being_short`` rather than by the timing-floor gate.

This module imports the standard library only. It is one of the four files a run at an older
commit copies over that commit's ``tests/`` (FR-005), and ``tests/conftest.py``'s summary hook
calls :func:`margin_line` from here so that the hook stays a thin caller those commits lack.

**SPEC-086 adds the gating model's half** (``tests/test_invariants_model.py``): the late-write
rule, the soak's event record and its unowed-repeat rule, the two switches' parsers, the rerun
command and the gate's margin line. The model file is copied to an older commit with this module
for the same reason the cells are, and ``tests/conftest.py`` validates the switches through the
parsers here before any file is collected.

**SPEC-099 adds** the soak's :class:`Note`, the ``by`` labels on :class:`Arm` and :class:`Take`,
and :func:`owed_between`, the one rule the soak item and ``tests/soak_verdict.py`` judge by.

**SPEC-110 adds** :class:`PutBack`, the ``entry`` a :class:`Take` names, and :func:`pair_takes`,
the one walk over a sink's takes that the repeat rule and the late-write row both read.
"""

from __future__ import annotations

import json
import os
import re
import shlex
from dataclasses import dataclass
from typing import TYPE_CHECKING, NamedTuple

if TYPE_CHECKING:
    from collections.abc import Iterable, Mapping, Sequence

EPSILON = 1.0
"""Seconds a call's own time may exceed its budget.

Over twice the slowest return measured under load, twice ``tests/test_timing_floors.py``'s
``STALL_ALLOWANCE``, and half the shortest self-wait the cells must see, the 2.0 s closer grace.
"""

MARGIN_REDERIVE = 0.5
"""A worst margin over passing cells above this, on a CI leg, stops the merge (FR-003)."""

HANG_AFTER = 5.0
"""Own-time seconds past budget plus ``EPSILON`` before the watchdog ends a child."""

WAITER_HOLD = 4.0
"""How long an armed ``waiter`` waits when nothing cuts the wait short."""

REACH_TIMEOUT = 10.0
"""The worker path's reaching flush, above any finite wait a script can make."""

GATE_TIMEOUT = 5.0
"""Each of ``swap-emit``'s two waits, and a ``waiter`` cell's wait for its sink to enter."""

CELL_TIMEOUT = 60
"""``run_in_child``'s timeout for a cell.

Above the longest watchdog deadline, 36 s for the exit drain, plus every finite budget a cell can
spend before it: 10 s reaching, 5 s shutting down and 8 s in a script. With ``run_in_child``'s
default of 10 s, two of the 112 ``reentrant`` ``setter`` cells at ``b2528383`` die of the alarm
before the watchdog can report.
"""

MARGIN = "model_margin"
"""The property each cell records its worst ``own time - budget`` under, and the summary reads."""

WATCHDOG = "!MODEL-HANG "
"""The prefix of the one line the watchdog writes before the stacks of every thread."""


class ModelFailure(AssertionError):
    """A rule a cell broke, carrying one ``Class:key`` signature per thing it found.

    One raise may carry several keys, since one oracle can find several things at once: both
    ledger identities, every count at which one sink was closed twice, or several of a child's
    checks. The verdict is the set of every signature every oracle raised.

    Attributes:
      keys: The keys found, in the order the oracle found them.
      detail: Text for a failure message: the measured numbers behind the keys.
    """

    def __init__(self, *keys: str, detail: str = "") -> None:
        """Records the keys and the detail.

        Args:
          *keys: One or more keys, such as ``"repeat@1"``.
          detail: The measurement the keys were read from.

        Returns:
          None.

        Raises:
          None.
        """
        super().__init__(" ".join(f"{type(self).__name__}:{key}" for key in keys), detail)
        self.keys = keys
        self.detail = detail

    @property
    def signatures(self) -> tuple[str, ...]:
        """Returns one ``Class:key`` signature per key, in order.

        Args:
          None.

        Returns:
          The signatures.

        Raises:
          None.
        """
        return tuple(f"{type(self).__name__}:{key}" for key in self.keys)


class HangFound(ModelFailure):
    """A call's own time passed its budget plus ``EPSILON`` plus ``HANG_AFTER``, or a child hung."""


class ChildCrashed(ModelFailure):
    """The cell's child ended without a report and not by a watchdog; never an expected failure."""


class NotExercised(ModelFailure):
    """The cell's sink code never ran, or a ``swap-emit`` gate ran out."""


class CallRaised(ModelFailure):
    """An exception escaped a library call (invariant 1)."""


class BoundExceeded(ModelFailure):
    """A call with a finite timeout overran it (invariant 3)."""


class Stalled(ModelFailure):
    """A call given no timeout did not return at once."""


class WaitNotCut(ModelFailure):
    """A wait outlived the stop that should have cut it short (invariant 3)."""


class CloseBroken(ModelFailure):
    """A close rule broke (invariant 5)."""


class LedgerBroken(ModelFailure):
    """A ledger identity does not balance (invariant 2)."""


class StateBroken(ModelFailure):
    """The cell did not end ``CLOSED`` with no token held."""


class ChildBroken(ModelFailure):
    """A forked child's report broke a check, or the child did not report (invariant 12)."""


@dataclass(frozen=True)
class Interval:
    """One stretch of model sink code: a script, an armed wait, or a fork and its reaping.

    Attributes:
      thread: The ident of the thread the stretch ran on.
      began: The monotonic instant it began.
      ended: The monotonic instant it ended.
    """

    thread: int
    began: float
    ended: float


@dataclass(frozen=True)
class Call:
    """One library call a cell, a script or a forked child made.

    Attributes:
      name: An operation, or ``"configure"``, ``"reach-flush"``, ``"final-shutdown"``, ``"exit"``.
      thread: The ident of the thread that made it.
      budget: Its timeout, or the default it spends; ``0.0`` for a call given no timeout.
      began: The monotonic instant it began.
      ended: The monotonic instant it returned, or the reading instant while it is in flight.
    """

    name: str
    thread: int
    budget: float
    began: float
    ended: float


@dataclass(frozen=True)
class Wait:
    """One armed ``waiter`` wait and the stop that should cut it short.

    Attributes:
      began: The instant the wait began.
      ended: The instant the wait ended.
      stop_entered: The instant the cell entered the stop.
    """

    began: float
    ended: float
    stop_entered: float


@dataclass(frozen=True)
class Closes:
    """One sink's writes and the write count at each of its closes.

    Attributes:
      writes: The delivery calls that entered the sink.
      at_entry: The write count as each close entered.
      at_return: The write count as each close returned.
      by_wrapper: Per close, whether a caller's wrapper made it, from inside its own ``close()``
        (SPEC-101 FR-004); empty reads as all ``False``, so SPEC-085's cells, which share the
        type and never draw a wrapper, are unchanged.
    """

    writes: int
    at_entry: tuple[int, ...]
    at_return: tuple[int, ...]
    by_wrapper: tuple[bool, ...] = ()


@dataclass(frozen=True)
class Ledger:
    """The terms of the two accounting identities (invariant 2).

    Attributes:
      spans: Traced calls made.
      span_ends: ``span.end`` events delivered.
      queued: ~~``health().queued`` less the flush markers left on the queue~~ the
        ``span.end`` events in submissions still on the worker's queue (SPEC-091 FR-004), since
        a swept submission holds no ``span.end``.
      dropped: ``health().dropped``.
      abandoned: ``span.end`` events in batches the worker abandoned.
      orphans: ``info`` calls made.
      orphans_delivered: Orphan events delivered.
      orphan_lost: ``health().orphan_lost``.
    """

    spans: int
    span_ends: int
    queued: int
    dropped: int
    abandoned: int
    orphans: int
    orphans_delivered: int
    orphan_lost: int


@dataclass(frozen=True)
class ChildReport:
    """What a ``forker``'s child reported, or how it ended without a report.

    Attributes:
      ending: ``"reported"``, ``"hung"`` or ``"crashed"``.
      orphan_in: Indices of the sinks its orphan log landed in.
      span_in: Indices of the sinks its span landed in.
      counters_moved: Whether ``queued``, ``dropped``, ``failed_batches`` or ``orphan_lost`` rose.
      closed_inherited: Indices of the inherited sinks it closed.
      state: Its lifecycle state's name after its own ``shutdown()``.
    """

    ending: str
    orphan_in: tuple[int, ...]
    span_in: tuple[int, ...]
    counters_moved: bool
    closed_inherited: tuple[int, ...]
    state: str


Verdict = frozenset[str]


def own_time(call: Call, intervals: Sequence[Interval]) -> float:
    """Returns a call's elapsed time less the sink code it could have been waiting on.

    The subtraction is the union of every interval's overlap with the call, on any thread,
    because a close runs on a closer thread and a delivery on the drain thread: subtracting only
    the caller's thread flags a ``shutdown()`` that is correctly waiting for a slow close. The one
    interval left out is a stretch on the call's own thread that began at or before the call and
    ended at or after it, which is the sink code the call was made from.

    Args:
      call: The call.
      intervals: Every stretch of model sink code recorded, closed or read as ending now.

    Returns:
      The call's own time in seconds.

    Raises:
      None.
    """
    pieces: list[tuple[float, float]] = []
    for stretch in intervals:
        if (
            stretch.thread == call.thread
            and stretch.began <= call.began
            and stretch.ended >= call.ended
        ):
            continue
        low, high = max(stretch.began, call.began), min(stretch.ended, call.ended)
        if high > low:
            pieces.append((low, high))
    pieces.sort()
    covered = 0.0
    edge = call.began
    for low, high in pieces:
        start = max(low, edge)
        if high > start:
            covered += high - start
            edge = high
    return (call.ended - call.began) - covered


def check_call(call: Call, intervals: Sequence[Interval]) -> None:
    """Holds a call to ``own time <= budget + EPSILON``.

    Args:
      call: The call, returned.
      intervals: Every stretch of model sink code recorded.

    Returns:
      None.

    Raises:
      BoundExceeded: If a call with a finite budget broke the rule (invariant 3).
      Stalled: If a call given no timeout broke it: it had nothing to wait for and waited.
    """
    own = own_time(call, intervals)
    if own <= call.budget + EPSILON:
        return
    detail = f"{call.name}: own time {own:.3f} s against a budget of {call.budget:.3f} s"
    if call.budget > 0.0:
        raise BoundExceeded(call.name, detail=detail)
    raise Stalled(call.name, detail=detail)


def overdue(flying: Sequence[Call], intervals: Sequence[Interval]) -> Call | None:
    """Returns the first in-flight call whose own time has passed the watchdog's deadline.

    The deadline is own time, not elapsed time, so a call waiting on sink code that is still
    running elsewhere is not ended for it. Kept pure so its corpus needs no six-second wait.

    Args:
      flying: The calls in flight, each read as ending now.
      intervals: Every stretch of sink code, open ones read as ending now.

    Returns:
      The overdue call, or ``None``.

    Raises:
      None.
    """
    for call in flying:
        if own_time(call, intervals) > call.budget + EPSILON + HANG_AFTER:
            return call
    return None


def check_wait(wait: Wait) -> None:
    """Holds a wait in flight at its stop to ending within ``EPSILON`` of the stop's entry.

    Nothing is asserted about how long a wait was served otherwise: a wait that ended before its
    stop, or at once, is silent.

    Args:
      wait: The wait and its stop.

    Returns:
      None.

    Raises:
      WaitNotCut: If the wait outlived its stop by more than ``EPSILON`` (invariant 3).
    """
    if served(wait) > EPSILON:
        raise WaitNotCut("wait", detail=f"served {served(wait):.3f} s past its stop")


def served(wait: Wait) -> float:
    """Returns how long a wait ran past the entry of the stop that should cut it.

    Args:
      wait: The wait and its stop.

    Returns:
      Seconds from the stop's entry to the wait's end; negative for a wait that ended first.

    Raises:
      None.
    """
    return wait.ended - wait.stop_entered


def check_repeat(closes: Closes) -> None:
    """Holds a sink to no close entering at the same write count as the close before it.

    **A caller's wrapper's close followed by the library's is not a repeat** (SPEC-101 FR-004).
    A wrapper that closes its member itself gets the library's close after its own, because the
    library cannot see that the wrapper closed it; so of two closes at one write count, the pair
    whose first is the wrapper's and whose second is the library's is the one the library owed.
    The library's close followed by a wrapper's is the order FR-002 forbids, and two of either
    kind mean a holder was closed twice with nothing written between, so every other pair is a
    repeat.

    Args:
      closes: One sink's record.

    Returns:
      None.

    Raises:
      CloseBroken: ``repeat@<count>``, one key for each count at which it happened.
    """
    wrapper = closes.by_wrapper
    counts: list[int] = []
    for index, (before, after) in enumerate(
        zip(closes.at_entry, closes.at_entry[1:], strict=False)
    ):
        owed = (
            index < len(wrapper)
            and wrapper[index]
            and not (index + 1 < len(wrapper) and wrapper[index + 1])
        )
        if after == before and not owed and after not in counts:
            counts.append(after)
    if counts:
        raise CloseBroken(*(f"repeat@{count}" for count in counts), detail=f"{closes}")


def check_closed(closes: Closes) -> None:
    """Holds a sink that was written to to having had a close (invariant 5's first observable).

    Args:
      closes: One sink's record, after the cell's ``shutdown()``.

    Returns:
      None.

    Raises:
      CloseBroken: ``never-closed@<writes>`` for a written sink with no close.
    """
    if closes.writes > 0 and not closes.at_entry:
        raise CloseBroken(f"never-closed@{closes.writes}", detail=f"{closes}")


def check_released(closes: Closes) -> None:
    """Holds a sink to no write entering after its last close entered.

    Judged after the exit drain, because a sink written to after its close is owed a second
    close, and the exit drain is what pays it. A sink with no close is silent here:
    :func:`check_closed` owns that case.

    Args:
      closes: One sink's record, after the exit drain.

    Returns:
      None.

    Raises:
      CloseBroken: ``unreleased@<count at the last close>``.
    """
    if closes.at_entry and closes.at_entry[-1] < closes.writes:
        raise CloseBroken(f"unreleased@{closes.at_entry[-1]}", detail=f"{closes}")


def changes_overlapped(calls: Sequence[Call]) -> bool:
    """Returns whether two sink-changing ``configure`` calls overlapped in time, on any threads.

    That is the one case the repeat-close rule is not judged in: a sink change re-entered by a
    sink's own code runs unserialized, and of two changes running alongside each other the
    register records that a sink may be closed twice.

    Args:
      calls: Every call recorded.

    Returns:
      Whether one ``configure`` began before another ended.

    Raises:
      None.
    """
    changes = [call for call in calls if call.name == "configure"]
    return any(
        first.began < second.ended and second.began < first.ended
        for index, first in enumerate(changes)
        for second in changes[index + 1 :]
    )


def check_ledger(ledger: Ledger) -> None:
    """Holds both accounting identities, reporting each that breaks with its signed excess.

    Args:
      ledger: The terms.

    Returns:
      None.

    Raises:
      LedgerBroken: ``spans<excess>`` and ``orphans<excess>``, as in ``spans+1``.
    """
    keys: list[str] = []
    spans = ledger.span_ends + ledger.queued + ledger.dropped + ledger.abandoned - ledger.spans
    if spans:
        keys.append(f"spans{spans:+d}")
    orphans = ledger.orphans_delivered + ledger.orphan_lost - ledger.orphans
    if orphans:
        keys.append(f"orphans{orphans:+d}")
    if keys:
        raise LedgerBroken(*keys, detail=f"{ledger}")


def check_end(state: str, tokens: int) -> None:
    """Holds the runtime to ``CLOSED`` with no swap or stop token after the cell's shutdown.

    Args:
      state: The lifecycle state's name.
      tokens: The swap and stop tokens held.

    Returns:
      None.

    Raises:
      StateBroken: ``end``.
    """
    if state != "CLOSED" or tokens:
        raise StateBroken("end", detail=f"state {state} with {tokens} token(s)")


def check_child(report: ChildReport) -> None:
    """Holds a forked child to its four checks, or names how it ended without reporting.

    Args:
      report: The child's report.

    Returns:
      None.

    Raises:
      ChildBroken: ``hung`` or ``crashed`` for a child that did not report; otherwise every one
        of ``two-sinks``, ``uncounted``, ``closed-inherited`` and ``state`` that applies.
    """
    if report.ending != "reported":
        raise ChildBroken(report.ending, detail=f"{report}")
    keys: list[str] = []
    if len(set(report.orphan_in) | set(report.span_in)) > 1:
        keys.append("two-sinks")
    if (not report.orphan_in or not report.span_in) and not report.counters_moved:
        keys.append("uncounted")
    if report.closed_inherited:
        keys.append("closed-inherited")
    if report.state != "CLOSED":
        keys.append("state")
    if keys:
        raise ChildBroken(*keys, detail=f"{report}")


_THREAD = re.compile(r"^(?:Current thread|Thread) (0x[0-9a-fA-F]+)")
_FRAME = re.compile(r'^\s+File "([^"]+)", line \d+ in (\S+)')


def _watchdog_line(output: str) -> dict[str, object] | None:
    """Returns the watchdog's record, read only at the start of the output or of a line.

    Args:
      output: A child's output.

    Returns:
      The decoded record, or ``None`` when no line starts with the watchdog's prefix.

    Raises:
      None.
    """
    for line in output.splitlines():
        if line.startswith(WATCHDOG):
            try:
                record = json.loads(line[len(WATCHDOG) :])
            except ValueError:
                return None
            return record if isinstance(record, dict) else None
    return None


def has_watchdog_line(output: str) -> bool:
    """Returns whether a child's output holds the watchdog's line.

    Args:
      output: A child's output.

    Returns:
      Whether the watchdog ended the child.

    Raises:
      None.
    """
    return _watchdog_line(output) is not None


def hang_signature(output: str, package: str) -> tuple[str, dict[str, tuple[str, ...]]]:
    """Reads the hung call and the innermost library frame of its thread from a child's output.

    ``faulthandler`` writes thread idents and no names, so the watchdog's line carries an
    ``ident=name`` map of the live threads, and each named thread's library frames are returned
    under its name: that is how a reader tells the drain thread's stack from the others.

    Args:
      output: The child's output: the watchdog's line, then ``faulthandler``'s dump.
      package: The directory of the ``log_foundry`` package the child imported.

    Returns:
      ``HangFound:<call>@<module>.<function>``, or ``@none`` when the hung call's thread has no
      frame under ``package``; and each named thread's frames under ``package``, innermost first,
      as ``module.function``.

    Raises:
      None.
    """
    record = _watchdog_line(output) or {}
    call = str(record.get("call", "unknown"))
    hung = int(str(record.get("thread", "0")), 0)
    names_raw = record.get("threads", {})
    names = {int(k, 0): str(v) for k, v in names_raw.items()} if isinstance(names_raw, dict) else {}
    root = os.path.realpath(package) + os.sep
    frames: dict[int, list[str]] = {}
    current: int | None = None
    for line in output.splitlines():
        head = _THREAD.match(line)
        if head:
            current = int(head.group(1), 16)
            frames.setdefault(current, [])
            continue
        frame = _FRAME.match(line)
        if frame is None or current is None:
            continue
        path = os.path.realpath(frame.group(1))
        if not path.startswith(root):
            continue
        module = path[len(root) :].removesuffix(".py").replace(os.sep, ".")
        frames[current].append(f"{module}.{frame.group(2)}")
    innermost = frames.get(hung, [])
    where = innermost[0] if innermost else "none"
    stacks = {names.get(ident, hex(ident)): tuple(found) for ident, found in frames.items()}
    return f"HangFound:{call}@{where}", stacks


def margin_line(reports: Iterable[object]) -> str | None:
    """Returns the session's worst-margin line over passing cells, or ``None`` when none reported.

    Read from each report's recorded properties, because a worker's module state does not reach
    the controller under ``-n 12`` and a recorded property does. A pinned cell's report is filed
    under ``xfailed``, not ``passed``, so its margin is not in the line: four of them sit 2.00 s
    over by design.

    Args:
      reports: The session's ``passed`` reports.

    Returns:
      One line naming the worst ``own time - budget`` and its test id.

    Raises:
      None.
    """
    worst = _worst(reports, MARGIN)
    if worst is None:
        return None
    mark = "within" if worst[0] <= MARGIN_REDERIVE else "ABOVE"
    return (
        f"model cells: worst own time less budget over passing cells is {worst[0]:.3f} s at "
        f"{worst[1]} ({mark} the {MARGIN_REDERIVE:.3f} s re-derive mark)"
    )


def gate_margin_line(reports: Iterable[object]) -> str | None:
    """Returns the gating model's worst-margin line over its passing runs, or ``None`` (SPEC-086).

    The twin of :func:`margin_line` for ``tests/test_invariants_model.py``: each gating run
    records its worst ``elapsed - budget`` under :data:`GATE_MARGIN`, a property of its own, so
    neither line reads the other's runs. A soak item records none, because it does not gate.

    Args:
      reports: The session's ``passed`` reports.

    Returns:
      One line naming the worst ``elapsed - budget`` and its test id.

    Raises:
      None.
    """
    worst = _worst(reports, GATE_MARGIN)
    if worst is None:
        return None
    mark = "within" if worst[0] <= MARGIN_REDERIVE else "ABOVE"
    return (
        f"model gate: worst elapsed less budget over passing runs is {worst[0]:.3f} s at "
        f"{worst[1]} ({mark} the {MARGIN_REDERIVE:.3f} s re-derive mark)"
    )


def _worst(reports: Iterable[object], prop: str) -> tuple[float, str] | None:
    """Returns the largest value recorded under one property over call-phase reports, and its id.

    Args:
      reports: The session's ``passed`` reports.
      prop: The recorded property's name.

    Returns:
      ``(margin, nodeid)``, or ``None`` when no report recorded the property.

    Raises:
      None.
    """
    worst: tuple[float, str] | None = None
    for report in reports:
        if getattr(report, "when", None) != "call":
            continue
        for name, value in getattr(report, "user_properties", ()) or ():
            if name != prop:
                continue
            margin = float(value)
            nodeid = str(getattr(report, "nodeid", "?"))
            if worst is None or margin > worst[0]:
                worst = (margin, nodeid)
    return worst


# -- SPEC-086: the gating model's close count, the soak's record, and the two switches ------------

GATE_MARGIN = "model_gate_margin"
"""The property each gating run of ``tests/test_invariants_model.py`` records its margin under."""

FORMS_SOAKED = ("emit", "deliver", "http")
"""The passive forms the concurrent half and its soak run, one item each per seed.

Kept here, not in the model file, so ``scripts/model-soak-report.py`` sizes the nightly floor from
the same tuple the items are made from (SPEC-099).
"""

SEEDS_VARIABLE = "LOG_FOUNDRY_MODEL_SEEDS"
"""The environment variable that names the seeds both halves of the model run."""

SOAK_VARIABLE = "LOG_FOUNDRY_MODEL_SOAK"
"""The environment variable that adds the soak items, when it holds exactly ``1``."""

_SEED_ITEM = re.compile(r"[0-9]+(?:-[0-9]+)?")


def check_late_write(closes: Closes) -> None:
    """Holds a sink to no write entering after its last close returned (SPEC-086 FR-001).

    Judged only after a step that closes, because a log made after a ``shutdown()`` leaves its
    sink written and owed until the next one, which invariant 5 records as correct. A write that
    entered while a close was running is counted at that close's return, so it is silent here.
    A sink with no returned close is silent: :func:`check_closed` owns a written sink never closed.

    Args:
      closes: One sink's record, read after a ``shutdown()`` or the exit drain returned.

    Returns:
      None.

    Raises:
      CloseBroken: ``late-write@<count at the last close's return>``.
    """
    if closes.at_return and closes.writes > closes.at_return[-1]:
        raise CloseBroken(f"late-write@{closes.at_return[-1]}", detail=f"{closes}")


@dataclass(frozen=True)
class Arm:
    """The library armed a sink in its owed record (``_CloseRegistry.arm``).

    Attributes:
      by_writer: Whether the arm was recorded on a thread inside ``api._note_orphan_emit``, the
        orphan path's call that arms a sink for the write it is about to make.
      by: The name of the library function that called ``arm``, read from the caller's frame,
        or empty where nothing recorded it (SPEC-099 FR-001).
    """

    by_writer: bool
    by: str = ""


@dataclass(frozen=True)
class Take:
    """The library took a sink out of its owed record to close it (``_CloseRegistry.take``).

    The soak records it once the library's take has returned: after the sink left the owed
    record, still under the ``_state._lock`` the take's caller holds, and before any close that
    take owns can enter. The order matters to a :class:`Note`, which is recorded under no library
    lock and before its log reads the owed record. Recorded before the library's take was called,
    a ``Take`` could precede the ``Note`` of a log that still found the sink owed, and the record
    then said that log entered after the take. Recorded after it, a log that passed its owed
    check before the take always has its ``Note`` before the ``Take``, so a ``Note`` after a
    ``Take`` can only be a log whose owed read followed that take.

    That is one direction only. A log whose ``Note`` precedes the ``Take`` may have read after
    it: it then missed and armed the sink itself, or found it owed because something armed it
    again, and either :class:`Arm` is made under that same lock and recorded after the ``Take``;
    or it found the sink owed because the library put the taken sink back, which arms nothing and
    which the soak records as a :class:`PutBack` naming this take's ``entry`` (SPEC-110). So a
    ``Note`` before a ``Take`` with no ``Arm`` after that ``Take`` can only be a log that passed
    its owed check before the take, or one whose read followed a take the record shows undone;
    and a log that did pass before the take may still have an ``Arm`` after it, another log's.
    ``_install`` in ``tests/test_invariants_model.py`` says what each rule makes of that.

    Attributes:
      by: The name of the library function that called ``take``, read from the caller's frame,
        or empty where nothing recorded it (SPEC-099 FR-001).
      entry: The ``id()`` of the in-flight entry the library's take returned, which the soak holds
        alive for the test so the ``id()`` names one entry; ``0`` for a constructed record, which
        names none, since a real ``id()`` is never ``0`` (SPEC-110 FR-001).
    """

    by: str = ""
    entry: int = 0


@dataclass(frozen=True)
class PutBack:
    """The library put a taken sink back in its owed record (``_CloseRegistry.put_back``).

    SPEC-110 FR-001. A take whose close was never handed to a closer ends in a put-back, which
    returns the sink to the owed record with ``setdefault``, arming nothing, and discharges the
    take's entry. The soak records it once the library's put-back has returned, still under the
    ``_state._lock`` its one caller, ``_put_back_ordered``, holds, so its order against every
    :class:`Arm` and :class:`Take` is the true one. It undoes the take whose ``entry`` it names:
    :func:`pair_takes` pairs no close with that take.

    Attributes:
      entry: The ``id()`` of the in-flight entry the put-back discharged, the one its take
        returned.
      by: The name of the library function that called ``put_back``, read from the caller's
        frame, or empty where nothing recorded it.
    """

    entry: int
    by: str = ""


@dataclass(frozen=True)
class Note:
    """An orphan log entered ``api._note_orphan_emit`` for the sink, before its owed check.

    Recorded at the call's entry, so a log that finds the sink already owed and arms nothing is
    still seen entering (SPEC-099 FR-001).

    Attributes:
      thread: The name of the thread that made the log.
    """

    thread: str


@dataclass(frozen=True)
class Write:
    """A delivery call entered the sink.

    Attributes:
      thread: The name of the thread that made it.
    """

    thread: str


@dataclass(frozen=True)
class Close:
    """A close entered the sink.

    Attributes:
      count: The delivery calls that had entered the sink when this close entered.
      thread: The name of the closing thread.
      at: The monotonic instant the close entered.
    """

    count: int
    thread: str
    at: float


@dataclass(frozen=True)
class ArmWithheld:
    """The library recorded a withheld arm of a sink (``_CloseRegistry.arm_withheld``, SPEC-119).

    A sink change a stop's take withheld records this where it would have armed the sink it
    installs: the sink is owed, but owes no close of its own until something writes it. It is not
    an :class:`Arm`, and subclasses nothing, so :func:`owed_between` never reads it as owing a
    second close.

    Attributes:
      by: The name of the library function that called ``arm_withheld``, read from the caller's
        frame.
    """

    by: str = ""


@dataclass(frozen=True)
class Settle:
    """A take settled a sink's withheld arm (``_CloseRegistry.settle``, SPEC-119 FR-003).

    The take's entry was discharged with no close of the sink: its recorded members were taken in
    its place. Like a :class:`PutBack` it names the entry it discharged, and :func:`pair_takes`
    pairs no close with that take.

    Attributes:
      entry: The ``id()`` of the in-flight entry the settle discharged.
      by: The name of the library function that called ``settle``.
    """

    entry: int
    by: str = ""


SinkEvent = Arm | Take | Write | Close | Note | PutBack | ArmWithheld | Settle


class Pairing(NamedTuple):
    """One sink's takes paired with its closes, after each put-back undid the take it names.

    Attributes:
      owners: For each close in order, the index of the take it discharges, or ``None``.
      undone: The index of each take a put-back removed, in record order.
      unpaired: The index of each put-back that names no pending take, or more than one.
    """

    owners: list[int | None]
    undone: list[int]
    unpaired: list[int]


def pair_takes(events: Sequence[SinkEvent]) -> Pairing:
    """Pairs each close with its take, after removing each take a put-back undid by its entry.

    SPEC-110 FR-002, the one walk every take-reading rule uses. It goes through the events in
    order and keeps the takes still pending. A :class:`Take` joins them. A :class:`PutBack`
    removes the one pending take whose ``entry`` equals its own; when no pending take names that
    entry, or more than one does, the put-back is **unpaired** and nothing is removed, which the
    repeat rule reports as ``unpaired-put-back``. A :class:`Settle` (SPEC-119) is walked exactly
    as a put-back is: it removes the take it names, which then owns no close, and one naming no
    single pending take is reported under the same ``unpaired-put-back`` key, so the verdict's
    kinds are unchanged. A :class:`Close` discharges the earliest take
    still pending, or gets ``None`` when none is left.

    **An unpaired put-back has three causes.** The record missed the take (the take wrapper is
    broken), or one ``id()`` named two entries (the record stopped keeping them alive): both are
    wiring failures of the soak. The third needs no fault in either. A close that the take's
    owner did not make, such as a caller's wrapper closing its own member while the library
    holds a take of that member, discharges the pending take as if it were the take's own; the
    library's correct put-back of that take then names a take already paired, which the walk
    reads as ``Take(X) Close PutBack(X)``. No soak night can meet it today: the concurrent forms
    hand the library plain recorders and no caller's wrapper, so every close of a sink is made
    by the take that owns it.

    **By identity, not order.** No second take of a sink lands between a take and its put-back:
    the taken entry stays in flight until the put-back discharges it, ``Runtime.held`` answers
    true all that time, and every take site refuses a held sink. But two takes can still be
    pending in the record at once, where a take's entry was discharged with no close (see
    :func:`take_of_each_close`). If the later of two such takes is put back, removing the
    earliest would leave the undone take to discharge the next close. The concurrent half makes
    no such pair today, so the two readings agree on every record the soak makes; identity keeps
    the walk right where they would not.

    A record with no ``PutBack`` is walked exactly as before SPEC-110.

    Args:
      events: One sink's events, in the order recorded.

    Returns:
      The owner of each close, the takes undone and the put-backs unpaired, each as indexes.

    Raises:
      None.
    """
    pending: list[tuple[int, int]] = []
    owners: list[int | None] = []
    undone: list[int] = []
    unpaired: list[int] = []
    for index, event in enumerate(events):
        if isinstance(event, Take):
            pending.append((index, event.entry))
        elif isinstance(event, PutBack | Settle):
            named = [item for item in pending if item[1] == event.entry]
            if len(named) == 1:
                pending.remove(named[0])
                undone.append(named[0][0])
            else:
                unpaired.append(index)
        elif isinstance(event, Close):
            owners.append(pending.pop(0)[0] if pending else None)
    return Pairing(owners, undone, unpaired)


def take_of_each_close(events: Sequence[SinkEvent]) -> list[int | None]:
    """Returns, for each close in order, the index of the take it discharges, or ``None``.

    It is :func:`pair_takes`'s ``owners``: each close discharges the earliest take of the sink
    not yet discharged that was recorded before it entered, once each take a put-back undid has
    been removed (SPEC-110).

    In the library a sink's next take waits for its close. Every take site asks
    ``Runtime.held`` under ``_state._lock`` first, and a taken entry stays in flight, ``held``
    true, until its close's release discharges it, after ``sink.close()`` has entered and so
    after its :class:`Close` is recorded. So a sink's takes and closes alternate in the record.
    Two takes are pending at once only where a take's entry is discharged with no close, and
    there are three routes to that: a put-back, which :func:`pair_takes` undoes; a release that
    ``releasable`` refuses, which is a forked child's refusal of a sink its parent recorded; and
    a detached release whose closer thread never starts. An entry never discharged at all is not
    a fourth: it keeps ``held`` true for good, so no second take of the sink can follow it. The
    concurrent half forks nothing and has never failed to start a thread, so in every record the
    soak makes today the earliest pending take and the latest are one take, and the rule's choice
    decides no verdict. Earliest is kept by the settled decision, whose *Rejected* list holds
    latest-take pairing (SPEC-110 corrected this rationale; the rule is unchanged).

    A close with no take left to discharge is ``None``: the record missed a take, which is a
    wiring failure, never a reason to judge that close against a wider window.

    Args:
      events: One sink's events, in the order recorded.

    Returns:
      One entry per :class:`Close`, in order.

    Raises:
      None.
    """
    return pair_takes(events).owners


def check_unowed_repeat(events: Sequence[SinkEvent]) -> None:
    """Holds a sink to no second close at one write count that nothing between the takes owed.

    SPEC-086 FR-003, widened by SPEC-099 FR-001. Two consecutive closes that entered at one
    count are a finding unless :func:`owed_between` finds what owes the second close strictly
    between the take the first close discharges and the take the second discharges: a writer's
    arm, or a log that entered after the first take and wrote before the second. Invariant 5
    records either as owed a second close (SPEC-045). A sink change's arm between the takes
    excuses nothing, since that is #339's double close. A close with no take of its own is
    reported as ``untaken`` and excuses nothing either.

    SPEC-110: the takes are :func:`pair_takes`'s, so no close is paired with a take a put-back
    undid. A put-back that names no pending take, or more than one, is reported as
    ``unpaired-put-back@<index>``, its position in the sink's events, and no known row may
    explain it. It is a wiring failure of the soak, a missed take or a reused ``id()``, or a
    close the take's owner did not make, such as a caller's wrapper closing its own member,
    which uses up the pending take before the library's correct put-back of it; the concurrent
    forms hand the library no caller's wrapper, so no night meets that third cause today
    (:func:`pair_takes`). The keys come in that order: ``untaken``, then ``unpaired-put-back``,
    then ``repeat``.

    Args:
      events: One sink's events, in the order recorded.

    Returns:
      None.

    Raises:
      CloseBroken: ``repeat@<count>`` once for each count at which it happened,
        ``untaken@<count>`` for each close with no take to discharge, and
        ``unpaired-put-back@<index>`` for each put-back no single pending take is named by.
    """
    closes = [(index, event) for index, event in enumerate(events) if isinstance(event, Close)]
    pairing = pair_takes(events)
    owners = pairing.owners
    keys: list[str] = []
    for (_, close), owner in zip(closes, owners, strict=True):
        if owner is None and f"untaken@{close.count}" not in keys:
            keys.append(f"untaken@{close.count}")
    keys.extend(f"unpaired-put-back@{index}" for index in pairing.unpaired)
    pairs = zip(closes, closes[1:], owners, owners[1:], strict=False)
    for (_, first), (_, second), first_take, second_take in pairs:
        if first.count != second.count or f"repeat@{second.count}" in keys:
            continue
        if first_take is not None and second_take is not None:
            low, high = sorted((first_take, second_take))
            if owed_between(events[low + 1 : high]):
                continue
        keys.append(f"repeat@{second.count}")
    if keys:
        raise CloseBroken(*keys, detail=f"{list(events)}")


def owed_between(between: Sequence[SinkEvent]) -> bool:
    """Returns whether the stretch between two closes' takes owes the sink its second close.

    SPEC-099 FR-001. Invariant 5 owes a sink a second close when it is written after its first
    close was taken (SPEC-045). Two records show that: a writer's arm, and a :class:`Note` on a
    thread followed later in the stretch by a :class:`Write` on that same thread, which is a log
    that entered after the first take and wrote before the second. The second is needed because
    a log that finds the sink already owed, re-armed by something else such as a sink change,
    takes the fast path and arms nothing of its own. A :class:`Take` is recorded after its sink
    left the owed record, so a ``Note`` that follows the first ``Take`` can only be a log whose
    owed read followed the first take.

    **Not any write.** A write whose log passed its owed check before the first take, and wrote
    after it, is the race of §12's orphan-log item and owes nothing here: excusing any write
    between the takes reads Shape A, a sink change arming a sink a ``shutdown()`` had already
    taken and closed, as owed. Nothing else owes the second close either: not a ``Note`` alone,
    not a ``Write`` with no ``Note`` of its thread before it in the stretch, and not a ``Note``
    on one thread with a ``Write`` on another.

    **Nor a put-back** (SPEC-110). A :class:`PutBack` returns a sink that was already owed to
    the record, arming nothing, so it is no writer's arm and no log's entry and write; it can lie
    between two closes' takes, as the undoing of a take neither close owns, and excuses nothing
    there.

    Args:
      between: One sink's events strictly between the two takes, in the order recorded.

    Returns:
      Whether the second close is owed.

    Raises:
      None.
    """
    entered: set[str] = set()
    for event in between:
        if isinstance(event, Arm) and event.by_writer:
            return True
        if isinstance(event, Note):
            entered.add(event.thread)
        elif isinstance(event, Write) and event.thread in entered:
            return True
    return False


def parse_seeds(value: str) -> tuple[int, ...]:
    """Reads :data:`SEEDS_VARIABLE`: a comma-separated list of integers and inclusive ``a-b`` ranges.

    Strict, because a fallback would let a mistyped soak run the defaults and report green: an
    empty value or element, anything but ASCII digits and one hyphen, and a descending range are
    each refused. Whitespace around an element is ignored; the seeds come back sorted, each once.

    Args:
      value: The variable's value.

    Returns:
      The seeds.

    Raises:
      ValueError: Naming the variable and quoting the value, for anything it refuses.
    """
    seeds: set[int] = set()
    for item in value.split(","):
        item = item.strip()
        if not _SEED_ITEM.fullmatch(item):
            raise ValueError(_refusal(SEEDS_VARIABLE, value, f"{item!r} is not a seed or a range"))
        low, _, high = item.partition("-")
        first, last = int(low), int(high or low)
        if last < first:
            raise ValueError(_refusal(SEEDS_VARIABLE, value, f"{item!r} runs downward"))
        seeds.update(range(first, last + 1))
    return tuple(sorted(seeds))


def parse_soak(value: str) -> bool:
    """Reads :data:`SOAK_VARIABLE`, whose one accepted value is ``1``.

    Args:
      value: The variable's value.

    Returns:
      ``True``.

    Raises:
      ValueError: Naming the variable and quoting the value, for any other value, empty included.
    """
    if value != "1":
        raise ValueError(_refusal(SOAK_VARIABLE, value, "the one accepted value is 1"))
    return True


def seeds_from(environ: Mapping[str, str], default: Iterable[int]) -> tuple[int, ...]:
    """Returns the seeds :data:`SEEDS_VARIABLE` names, or the default when it is unset.

    Args:
      environ: The environment.
      default: The seeds a run with the variable unset uses.

    Returns:
      The seeds.

    Raises:
      ValueError: From :func:`parse_seeds`, for a set value it refuses.
    """
    value = environ.get(SEEDS_VARIABLE)
    return tuple(default) if value is None else parse_seeds(value)


def soak_from(environ: Mapping[str, str]) -> bool:
    """Returns whether :data:`SOAK_VARIABLE` asks for the soak items.

    Args:
      environ: The environment.

    Returns:
      ``False`` when the variable is unset, ``True`` when it holds ``1``.

    Raises:
      ValueError: From :func:`parse_soak`, for a set value it refuses.
    """
    value = environ.get(SOAK_VARIABLE)
    return False if value is None else parse_soak(value)


def _refusal(variable: str, value: str, why: str) -> str:
    """Returns the message for a switch value that is refused.

    Args:
      variable: The variable's name.
      value: Its value.
      why: What is wrong with it.

    Returns:
      The message.

    Raises:
      None.
    """
    return f"{variable}={value!r} is refused: {why}; unset it to run the defaults"


def rerun_command(nodeid: str, seed: int, *, soak: bool) -> str:
    """Returns the one command that re-runs a model item alone, serially, at its seed.

    Args:
      nodeid: The item's id.
      seed: Its seed.
      soak: Whether it is a soak item, which needs :data:`SOAK_VARIABLE` set as well.

    Returns:
      A command for a POSIX shell, from the repository root.

    Raises:
      None.
    """
    switches = f"{SOAK_VARIABLE}=1 " if soak else ""
    return f"{switches}{SEEDS_VARIABLE}={seed} poetry run pytest -n 0 {shlex.quote(nodeid)}"
