"""SPEC-106 FR-001 to FR-003: the three settlement helpers, called directly.

``settle_raised``, ``lose_unadjudicated`` and ``still_failing_line`` each have cases no shipped
sink reaches: a retryable raise a later round fixes, a class named like another group's key, an
empty call, a zero count. Every case here calls the helper itself, from a round of
:class:`Scripted`, an in-test sink whose rounds a test writes, run through the real engine so a
line's rule is judged by how the run ended. ``tests/test_settlement_differential.py`` holds what
the shipped sites do with the helpers and imports none of them; this is the only new file that
does. Serves invariants 2, 7 and 11.
"""

from __future__ import annotations

import inspect
import threading
from typing import TYPE_CHECKING, Any

import pytest

from log_foundry import _diag
from log_foundry.sinks import _engine, _rounds
from log_foundry.sinks._engine import Delivery, RunContext, When
from log_foundry.sinks._rounds import (
    Lost,
    lose_unadjudicated,
    mark_sent,
    settle_raised,
    still_failing_line,
)
from log_foundry.sinks.http import HTTPSink
from log_foundry.sinks.verdict import Outcome, SinkCounters, Verdict

if TYPE_CHECKING:
    from collections.abc import Iterable

A, R, J, U = Outcome.ACCEPTED, Outcome.RETRYABLE, Outcome.REJECTED, Outcome.UNKNOWN


def _events(n: int) -> list[dict[str, object]]:
    return [{"i": i} for i in range(n)]


class Scripted:
    """An engine sink whose every round is a step the test writes, the last one repeating.

    Attributes:
      log_foundry_counters: The engine's totals.
      dropped_unadjudicated: The counter ``lose_unadjudicated`` counts on.
      fates: The outcomes each round returned, in order.
    """

    log_foundry_stop_signal: threading.Event | None = None

    def __init__(self, *steps: Any) -> None:
        self.log_foundry_counters = SinkCounters()
        self.dropped_unadjudicated = 0
        self.steps = steps
        self.fates: list[tuple[Outcome, ...]] = []

    @property
    def _counter_lock(self) -> Any:
        return self.log_foundry_counters._counter_lock

    def deliver(self, batch: list[dict[str, object]]) -> Verdict:
        return _engine.one_round(self._round, batch)

    def _round(self, batch: list[dict[str, object]]) -> Verdict:
        step = self.steps[min(len(self.fates), len(self.steps) - 1)]
        verdict: Verdict = step(self, batch)
        self.fates.append(verdict.outcomes)
        return verdict


class Resending(Scripted):
    """A scripted sink whose run resends an ``UNKNOWN`` event."""

    log_foundry_idempotent = True


def _run(sink: Scripted, n: int, retries: int = 1) -> Delivery:
    """One engine run of ``n`` events, ``retries`` further rounds allowed, its waits cut short."""
    stop = threading.Event()
    stop.set()
    return _engine._run(
        sink,
        sink.deliver,
        sink.log_foundry_counters,
        _events(n),
        sink_retries=retries,
        worker_retries=0,
        stop=stop,
        decline=None,
    )


def _accept(sink: Scripted, batch: list[dict[str, object]]) -> Verdict:
    return Verdict.uniform(A, len(batch))


def _raising(*calls: tuple[list[int], Exception, bool, dict[str, Any]]) -> Any:
    """A round that settles each given raise through ``settle_raised`` into one ``Lost``.

    Args:
      *calls: Per raise: the positions it carried, the error, whether it is retryable, and the
        helper's keyword arguments. A position longer than the round's batch is left out, so a
        later round resending fewer events still settles the ones it has.

    Returns:
      The step. Positions no call names are ``ACCEPTED``.
    """

    def step(sink: Scripted, batch: list[dict[str, object]]) -> Verdict:
        fates = [A] * len(batch)
        lost = Lost(sink)
        for positions, error, retryable, kwargs in calls:
            held = [position for position in positions if position < len(batch)]
            carried = [batch[position] for position in held]
            mark_sent(sink, carried)
            settle_raised(lost, held, carried, fates, error, retryable, **kwargs)
        lost.register()
        return Verdict(outcomes=tuple(fates))

    return step


def _spy_marks(monkeypatch: pytest.MonkeyPatch) -> list[list[int]]:
    """Records the positions of every ``RunContext.may_have_landed`` call, which still runs."""
    seen: list[list[int]] = []
    real = RunContext.may_have_landed

    def may_have_landed(self: RunContext, indices: Iterable[int]) -> None:
        given = list(indices)
        seen.append(given)
        real(self, given)

    monkeypatch.setattr(RunContext, "may_have_landed", may_have_landed)
    return seen


_PLAIN: dict[str, Any] = {"unit": "event", "name": "X"}


# --- the contract --------------------------------------------------------------------------------


def test_the_three_helpers_have_the_contract_signatures() -> None:
    """FR-001 to FR-003: each signature is the one in the spec's interface contract."""
    assert str(inspect.signature(settle_raised)) == (
        "(lost: 'Lost', positions: 'list[int]', carried: 'list[dict[str, object]]', "
        "fates: 'list[Outcome]', error: 'Exception', retryable: 'bool', *, unit: 'str', "
        "name: 'str', reached: 'bool | None' = None, mark: 'bool' = True, "
        "kind: 'str | None' = None, suffix: 'str' = '', whole: 'int' = 0) -> 'None'"
    )
    assert str(inspect.signature(lose_unadjudicated)) == (
        "(owner: 'object', count: 'int', line: 'Callable[[], None]') -> 'None'"
    )
    assert str(inspect.signature(still_failing_line)) == (
        "(unit: 'str', name: 'str') -> 'Callable[[int, int], None]'"
    )


def test_rounds_all_gains_three_names_and_loses_none() -> None:
    """FR-005: the module's ``__all__`` is the eleven names of ``a03c1fa9`` and the three new."""
    baseline = [
        "Called",
        "KeyedReply",
        "Lost",
        "entry_ids",
        "mark_may_have_landed",
        "mark_sent",
        "raised_line",
        "read_keyed",
        "sends_of",
        "settle_keyed",
        "settle_positional",
    ]
    assert sorted(_rounds.__all__) == sorted(
        [*baseline, "lose_unadjudicated", "settle_raised", "still_failing_line"]
    )
    assert len(set(_rounds.__all__)) == len(_rounds.__all__)
    assert all(hasattr(_rounds, name) for name in _rounds.__all__)


def test_httpsink_unadjudicated_keeps_its_signature(capsys: pytest.CaptureFixture[str]) -> None:
    """FR-002: the method keeps its parameters and returns one ``UNKNOWN`` per item."""
    assert str(inspect.signature(HTTPSink._unadjudicated)) == (
        "(self, items: 'list[_Item]', detail: 'str', noun: 'str' = 'event') "
        "-> 'tuple[Outcome, ...]'"
    )
    sink = HTTPSink("http://h")
    items: list[Any] = [object(), object()]
    assert sink._unadjudicated(items, "gave up") == (U, U)
    assert sink._unadjudicated(items[:1], "gave up", "thing") == (U,)
    assert sink.dropped_unadjudicated == 3
    assert capsys.readouterr().err.splitlines() == [
        "log-foundry: lost 2 event(s); HTTPSink gave up; they may have landed; not retried",
        "log-foundry: lost 1 thing(s); HTTPSink gave up; they may have landed; not retried",
    ]


# --- FR-001: settle_raised ------------------------------------------------------------------------


def test_a_retryable_raise_waits_for_the_last_round(capsys: pytest.CaptureFixture[str]) -> None:
    """A retryable raise is ``RETRYABLE`` and its line is written only by the run's last round."""
    raised = _raising(([0, 1], TimeoutError("t"), True, {**_PLAIN, "reached": False}))
    fixed = Scripted(raised, _accept)
    delivery = _run(fixed, 2)
    assert fixed.fates == [(R, R), (A, A)]
    assert (delivery.attempts, delivery.accepted, delivery.failed) == (2, 2, False)
    assert capsys.readouterr().err == "", "a later round landed the events, so nothing is lost"

    never = Scripted(raised)
    delivery = _run(never, 2)
    assert never.fates == [(R, R), (R, R)]
    assert (delivery.attempts, delivery.unresolved, delivery.failed) == (2, 2, True)
    assert capsys.readouterr().err.splitlines() == [
        "log-foundry: lost 2 event(s); X, 2 attempt(s), TimeoutError"
    ]


@pytest.mark.parametrize(
    ("positions", "failed"), [([1, 2], False), ([0, 1, 2], True)], ids=["settled", "failed"]
)
def test_a_refused_raise_is_rejected_unmarked_and_always_written(
    positions: list[int],
    failed: bool,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    """Any other raise is ``REJECTED``, never marked, and its line survives either ending."""
    marks = _spy_marks(monkeypatch)
    sink = Scripted(_raising((positions, ValueError("no"), False, {**_PLAIN, "reached": True})))
    delivery = _run(sink, 3)
    assert sink.fates == [tuple(J if position in positions else A for position in range(3))]
    assert (delivery.attempts, delivery.rejected, delivery.failed) == (1, len(positions), failed)
    assert marks == [], "only a RETRYABLE position may carry the mark"
    assert delivery.resent == 0
    assert capsys.readouterr().err.splitlines() == [
        f"log-foundry: lost {len(positions)} event(s); X, 1 attempt(s), ValueError"
    ]


_REFUSED_THEN_RETRIED = _raising(
    ([0], ValueError("no"), False, {**_PLAIN, "reached": False}),
    ([1], TimeoutError("t"), True, {**_PLAIN, "reached": False}),
)
"""A first round that refuses event 0's raise and leaves event 1 for a later round."""


@pytest.mark.parametrize(
    ("later", "second", "failed", "lines"),
    [
        (_accept, A, False, ["log-foundry: lost 1 event(s); X, 1 attempt(s), ValueError"]),
        (
            _raising(([0], TimeoutError("t"), True, {**_PLAIN, "reached": False})),
            R,
            True,
            [
                "log-foundry: lost 1 event(s); X, 1 attempt(s), ValueError",
                "log-foundry: lost 1 event(s); X, 2 attempt(s), TimeoutError",
            ],
        ),
    ],
    ids=["the-run-settles", "the-run-fails"],
)
def test_a_refused_raise_is_written_by_a_round_that_is_not_the_last(
    later: Any, second: Outcome, failed: bool, lines: list[str], capsys: pytest.CaptureFixture[str]
) -> None:
    """A refused raise's line is ``ALWAYS``: a later round that ends the run cannot drop it.

    A single-round run cannot tell ``ALWAYS`` from ``LAST``, since its one round is the last. Here
    the refusal is settled in the first of two rounds, and the second round either lands the rest
    or raises again, so a refused line held back for the last round is never written.
    """
    sink = Scripted(_REFUSED_THEN_RETRIED, later)
    delivery = _run(sink, 2)
    assert sink.fates == [(J, R), (second,)], "the premise: the refusal was in the first round"
    assert (delivery.attempts, delivery.rejected, delivery.failed) == (2, 1, failed)
    assert capsys.readouterr().err.splitlines() == lines


@pytest.mark.parametrize(
    ("error", "reached", "mark", "marked"),
    [
        (TimeoutError("t"), True, True, True),
        (ConnectionRefusedError(61, "refused"), True, True, True),
        (TimeoutError("t"), False, True, False),
        (TimeoutError("t"), None, True, True),
        (ConnectionRefusedError(61, "refused"), None, True, False),
        (TimeoutError("t"), "omitted", True, True),
        (ConnectionRefusedError(61, "refused"), "omitted", True, False),
        (TimeoutError("t"), True, False, False),
        (TimeoutError("t"), None, False, False),
        (TimeoutError("t"), False, False, False),
    ],
    ids=[
        "reached-true",
        "reached-true-over-a-refusing-class",
        "reached-false",
        "reached-none-asks-a-landing-class",
        "reached-none-asks-a-refusing-class",
        "reached-omitted-asks-a-landing-class",
        "reached-omitted-asks-a-refusing-class",
        "mark-false-over-reached-true",
        "mark-false-over-reached-none",
        "mark-false-over-reached-false",
    ],
)
def test_the_mark_follows_reached_and_mark(
    error: Exception,
    reached: bool | str | None,
    mark: bool,
    marked: bool,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A retryable raise is marked as ``reached`` says, by its class for ``None``, never unmarked.

    ``"omitted"`` leaves ``reached`` out of the call, so the helper's own default answers: a
    site added later that says nothing must get the class's answer, not a mark by omission.
    """
    marks = _spy_marks(monkeypatch)
    kwargs = {**_PLAIN, "mark": mark}
    if reached != "omitted":
        kwargs["reached"] = reached
    delivery = _run(Scripted(_raising(([0, 1], error, True, kwargs))), 2)
    assert delivery.attempts == 2, "the premise: a second round offered the events again"
    assert marks == ([[0, 1], [0, 1]] if marked else [])
    assert delivery.resent == (2 if marked else 0)


class entry(Exception):
    """An exception whose type name is the key the still-failing group uses."""


def test_two_types_are_two_lines_and_one_type_is_one(capsys: pytest.CaptureFixture[str]) -> None:
    """A ``Lost`` keeps two error types apart and sums two raises of one type into one line."""
    quiet = {**_PLAIN, "reached": False}
    two = Scripted(
        _raising(([0], TimeoutError("t"), True, quiet), ([1, 2], ConnectionError("c"), True, quiet))
    )
    _run(two, 3)
    assert capsys.readouterr().err.splitlines() == [
        "log-foundry: lost 1 event(s); X, 2 attempt(s), TimeoutError",
        "log-foundry: lost 2 event(s); X, 2 attempt(s), ConnectionError",
    ]

    one = Scripted(
        _raising(([0], TimeoutError("a"), True, quiet), ([1, 2], TimeoutError("b"), True, quiet))
    )
    _run(one, 3)
    assert capsys.readouterr().err.splitlines() == [
        "log-foundry: lost 3 event(s); X, 2 attempt(s), TimeoutError"
    ]

    suffixed = Scripted(
        _raising(
            ([0], TimeoutError("a"), True, quiet),
            ([1, 2], TimeoutError("b"), True, {**quiet, "suffix": ", borrowed"}),
        )
    )
    _run(suffixed, 3)
    assert capsys.readouterr().err.splitlines() == [
        "log-foundry: lost 1 event(s); X, 2 attempt(s), TimeoutError",
        "log-foundry: lost 2 event(s); X, 2 attempt(s), TimeoutError, borrowed",
    ]


def test_one_type_with_two_kinds_is_two_lines(capsys: pytest.CaptureFixture[str]) -> None:
    """The group follows ``kind``, not the type: two errnos of one ``OSError`` stay two lines.

    The socket transport names an ``OSError`` with its errno, so one round can lose events to two
    raises of one type that its lines must keep apart, each with its own kind and count.
    """
    quiet = {**_PLAIN, "reached": False}
    sink = Scripted(
        _raising(
            ([0], OSError(5, "io"), True, {**quiet, "kind": "OSError errno=5"}),
            ([1, 2], OSError(28, "space"), True, {**quiet, "kind": "OSError errno=28"}),
        )
    )
    _run(sink, 3)
    assert capsys.readouterr().err.splitlines() == [
        "log-foundry: lost 1 event(s); X, 2 attempt(s), OSError errno=5",
        "log-foundry: lost 2 event(s); X, 2 attempt(s), OSError errno=28",
    ]


def test_a_class_named_like_another_groups_key_keeps_its_own_line(
    capsys: pytest.CaptureFixture[str],
) -> None:
    """The ``raised`` prefix keeps an exception class named ``entry`` out of the ``entry`` group."""

    def step(sink: Scripted, batch: list[dict[str, object]]) -> Verdict:
        fates = [R] * len(batch)
        mark_sent(sink, batch)
        lost = Lost(sink)
        lost.add(batch[:1], when=When.LAST, key="entry", line=still_failing_line("event", "X"))
        settle_raised(lost, [1], batch[1:], fates, entry("e"), True, **_PLAIN, reached=False)
        lost.register()
        return Verdict(outcomes=tuple(fates))

    _run(Scripted(step), 2)
    assert capsys.readouterr().err.splitlines() == [
        "log-foundry: lost 1 event(s); X, still failing after 2 attempt(s); abandoned",
        "log-foundry: lost 1 event(s); X, 2 attempt(s), entry",
    ]


def test_the_line_reads_name_attempts_kind_suffix(capsys: pytest.CaptureFixture[str]) -> None:
    """The line is ``<name>, N attempt(s), <kind><suffix>``; ``kind`` replaces the type name."""
    named = {"unit": "thing", "name": "Name, one batch", "reached": False, "suffix": ", a note"}
    _run(Scripted(_raising(([0, 1], TimeoutError("t"), True, named))), 2)
    assert capsys.readouterr().err.splitlines() == [
        "log-foundry: lost 2 thing(s); Name, one batch, 2 attempt(s), TimeoutError, a note"
    ]
    kinded = {**_PLAIN, "reached": False, "kind": "Broken errno=5"}
    _run(Scripted(_raising(([0, 1], TimeoutError("t"), True, kinded))), 2, retries=2)
    assert capsys.readouterr().err.splitlines() == [
        "log-foundry: lost 2 event(s); X, 3 attempt(s), Broken errno=5"
    ]


@pytest.mark.parametrize(
    ("positions", "line"),
    [
        ([1, 2], "log-foundry: lost 2 event(s); X, 1 attempt(s), ValueError"),
        ([0, 1, 2], "log-foundry: lost 7 event(s); X, 1 attempt(s), ValueError"),
    ],
    ids=["settled", "failed"],
)
def test_whole_joins_the_count_only_when_the_run_fails(
    positions: list[int], line: str, capsys: pytest.CaptureFixture[str]
) -> None:
    """``whole`` is added to the line's count on a run that fails on that round, and only then."""
    sink = Scripted(_raising((positions, ValueError("no"), False, {**_PLAIN, "whole": 4})))
    delivery = _run(sink, 3)
    assert delivery.failed is (positions == [0, 1, 2])
    assert capsys.readouterr().err.splitlines() == [line]


def test_an_empty_call_changes_nothing(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    """With no positions and nothing carried, no outcome moves, nothing is marked or written."""
    marks = _spy_marks(monkeypatch)
    sink = Scripted(
        _raising(([], TimeoutError("t"), True, {**_PLAIN, "reached": True, "whole": 2}))
    )
    delivery = _run(sink, 2)
    assert sink.fates == [(A, A)]
    assert [position for given in marks for position in given] == []
    assert (delivery.attempts, delivery.accepted, delivery.resent) == (1, 2, 0)
    assert capsys.readouterr().err == ""
    assert sink.log_foundry_counters.failed_events == 0


def test_settle_raised_builds_registers_and_counts_nothing(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    """The helper adds to the ``Lost`` it is given and leaves building, registering and counting."""
    owner = Scripted()
    lost = Lost(owner)
    seen: list[str] = []
    built, registered, counted = Lost.__init__, Lost.register, RunContext.count

    def init(self: Lost, *args: Any) -> None:
        seen.append("Lost()")
        built(self, *args)

    def register(self: Lost) -> None:
        seen.append("register()")
        registered(self)

    def count(self: RunContext, *args: Any, **kwargs: Any) -> None:
        seen.append("count()")
        counted(self, *args, **kwargs)

    monkeypatch.setattr(Lost, "__init__", init)
    monkeypatch.setattr(Lost, "register", register)
    monkeypatch.setattr(RunContext, "count", count)
    fates = [A, A]
    settle_raised(lost, [0, 1], _events(2), fates, ValueError("no"), False, **_PLAIN, whole=3)
    assert fates == [J, J]
    assert seen == []
    assert capsys.readouterr().err == "", "nothing is registered, so nothing is written yet"
    lost.register()
    assert seen == ["register()"], "the premise: the spies see a call when one is made"
    assert capsys.readouterr().err.splitlines() == [
        "log-foundry: lost 2 event(s); X, 0 attempt(s), ValueError"
    ]


# --- FR-002: lose_unadjudicated -------------------------------------------------------------------


def _unknown(sink: Scripted, batch: list[dict[str, object]]) -> Verdict:
    """A round whose reply nobody could adjudicate: every event ``UNKNOWN``, counted, one line."""
    lost = len(batch)
    lose_unadjudicated(sink, lost, lambda: _diag.lost("event", lost, "X gave no answer"))
    return Verdict.uniform(U, lost)


def test_a_resending_run_counts_an_unknown_only_on_its_last_round(
    capsys: pytest.CaptureFixture[str],
) -> None:
    """In a run that resends an ``UNKNOWN``, the count and line commit once, for the last round."""
    recovers = Resending(_unknown, _accept)
    delivery = _run(recovers, 2)
    assert (delivery.attempts, delivery.accepted) == (2, 2)
    assert recovers.dropped_unadjudicated == 0
    assert capsys.readouterr().err == ""

    never = Resending(_unknown)
    delivery = _run(never, 2)
    assert (delivery.attempts, delivery.unknown) == (2, 2)
    assert never.dropped_unadjudicated == 2, "once per run, not once per round"
    assert capsys.readouterr().err.splitlines() == [
        "log-foundry: lost 2 event(s); X gave no answer"
    ]


def test_a_run_that_does_not_resend_counts_at_once(capsys: pytest.CaptureFixture[str]) -> None:
    """In any other run the count and line commit though a later round follows and succeeds."""

    def first(sink: Scripted, batch: list[dict[str, object]]) -> Verdict:
        lose_unadjudicated(sink, 1, lambda: _diag.lost("event", 1, "X gave no answer"))
        return Verdict(outcomes=(U, R))

    sink = Scripted(first, _accept)
    delivery = _run(sink, 2)
    assert sink.fates == [(U, R), (A,)], "the premise: the call was made in a round not the last"
    assert (delivery.attempts, delivery.accepted, delivery.unknown) == (2, 1, 1)
    assert sink.dropped_unadjudicated == 1
    assert capsys.readouterr().err.splitlines() == [
        "log-foundry: lost 1 event(s); X gave no answer"
    ]


def test_lose_unadjudicated_asks_the_run_once(monkeypatch: pytest.MonkeyPatch) -> None:
    """One call asks ``RunContext.resends_unknown`` once, of the owner it was given."""
    asked: list[object] = []
    real = RunContext.resends_unknown

    def resends_unknown(self: RunContext, owner: object) -> bool:
        asked.append(owner)
        return real(self, owner)

    monkeypatch.setattr(RunContext, "resends_unknown", resends_unknown)
    sink = Scripted(_unknown)
    _run(sink, 2)
    assert len(asked) == 1
    assert asked[0] is sink


def test_a_zero_count_moves_no_counter_and_still_writes(
    capsys: pytest.CaptureFixture[str],
) -> None:
    """A count of zero is not recorded, and the line the caller gave is announced all the same."""

    def step(sink: Scripted, batch: list[dict[str, object]]) -> Verdict:
        lose_unadjudicated(sink, 0, lambda: _diag.lost("event", 0, "X gave no answer"))
        return Verdict.uniform(A, len(batch))

    sink = Scripted(step)
    _run(sink, 2)
    counters = sink.log_foundry_counters
    assert sink.dropped_unadjudicated == 0
    assert (counters.dropped_events, counters.failed_events, counters.resent_events) == (0, 0, 0)
    assert capsys.readouterr().err.splitlines() == [
        "log-foundry: lost 0 event(s); X gave no answer"
    ]


# --- FR-003: still_failing_line -------------------------------------------------------------------


def test_still_failing_line_writes_its_one_line(capsys: pytest.CaptureFixture[str]) -> None:
    """Building the line writes nothing; calling it writes the one line, attempts then count."""
    line = still_failing_line("message", "X")
    assert capsys.readouterr().err == ""
    line(3, 2)
    assert capsys.readouterr().err == (
        "log-foundry: lost 2 message(s); X, still failing after 3 attempt(s); abandoned\n"
    )
