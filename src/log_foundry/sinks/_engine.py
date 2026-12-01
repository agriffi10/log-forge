"""The delivery engine: bounded rounds over a sink's ``deliver``, counted once (SPEC-072)."""

from __future__ import annotations

import enum
import math
import threading
import time
from contextvars import ContextVar
from dataclasses import dataclass, replace
from typing import TYPE_CHECKING, Final, Literal, NamedTuple, cast

from log_foundry import _diag
from log_foundry.sinks import _retry
from log_foundry.sinks._classify import ErrorPredicate, is_retryable
from log_foundry.sinks._deferral import Deferral
from log_foundry.sinks.base import _ABSENT, SinkDeliveryError, _class_member, _static_value
from log_foundry.sinks.verdict import Outcome, SinkCounters, Verdict, _bound_deliver, _probe

if TYPE_CHECKING:
    from collections.abc import Callable, Iterable, Sequence

    from log_foundry.sinks._deferral import _Counted

    type Deliver = Callable[[list[dict[str, object]]], object]

BACKOFF_BASE: Final = 0.1
"""The sinks' 1.x backoff within a cycle: the wait before attempt ``i + 1`` is ``0.1 * 2**i``.

It is the formula each sink module defining its own ``_BACKOFF_BASE`` applies, restarting
at ``i = 0`` in every cycle, written here once for every sink that adopts the engine.
"""

CYCLE_BACKOFF_BASE: Final = 0.01
"""The worker's 1.x wait between whole-batch attempts: ``min(0.01 * 2**c, CYCLE_BACKOFF_CAP)``."""

CYCLE_BACKOFF_CAP: Final = 0.5
"""The ceiling of :func:`cycle_backoff`, as ``Worker._emit`` capped it in 1.x."""

DEFAULT_MAX_RETRY_AFTER: Final = 30.0
"""The ceiling on a verdict's ``retry_after`` for a sink that declares no usable one.

The number ``HTTPSink`` carries today. A sink's own ``max_retry_after`` replaces it when its
type is exactly ``int`` or ``float``, so ``inf`` honours a hint in full, as 1.x ``HTTPSink`` does.
"""

_EXPONENT_CAP: Final = 60
"""The largest exponent either backoff takes, so no ``max_retries`` raises ``OverflowError``.

``0.1 * 2**60`` is far past ``_retry.MAX_WAIT`` and ``0.01 * 2**60`` far past the cycle cap, so
the bound never changes a wait the existing caps would not already have set. In 1.x the worker's
own loop computed ``0.01 * 2**attempt`` unbounded and raised ``OverflowError`` on the drain thread
from attempt 1025; its loop now calls :func:`cycle_backoff` too.
"""

_MAX_WAIT_INT: Final = int(_retry.MAX_WAIT)
""":data:`_retry.MAX_WAIT` as an ``int``, so a huge ``int`` hint is compared unconverted."""

_RAISED: Final = object()
"""The fate of an event in a round whose ``deliver`` raised an ``Exception``."""

_UNREAD: Final = object()
"""The fate of an event in a round whose verdict could not be read."""

_NAMED_FATES: Final = (
    Outcome.REJECTED,
    Outcome.RETRYABLE,
    _RAISED,
    Outcome.UNKNOWN,
    _UNREAD,
    Outcome.DROPPED,
)
"""The fates the settled line names, each under one of its five terms."""

_RESENDABLE_IF_IDEMPOTENT: Final = (Outcome.UNKNOWN, _UNREAD, _RAISED)
"""Fates resent only by an idempotent sink; ``_RAISED`` also asks the sink's predicate."""


@dataclass(frozen=True, kw_only=True)
class Delivery:
    """What one engine run did with a batch, by final fate, and whether the run failed.

    A run **fails** when no event was ``ACCEPTED`` (``SKIPPED`` is not accepted), at least one
    ended ``REJECTED``, unresolved or in a raising round, and none ended ``UNKNOWN`` or in an
    unreadable round. Otherwise it **settles**. Whoever receives a failed run owns the batch's
    count: the worker's abandon or declined line, the orphan path's ``orphan_lost``, or the
    adapter's raise and its catcher.

    Attributes:
      attempts: ``deliver`` calls made.
      cycles: Cycles started; the worker's abandon line names it as "emit attempts".
      accepted: Events that ended ``ACCEPTED``.
      rejected: Events that ended ``REJECTED``.
      dropped: Events that ended ``DROPPED``.
      unresolved: Events still ``RETRYABLE`` when the rounds ran out or one was declined.
      raised: Events in a round whose ``deliver`` raised, not resent.
      unknown: Events ``UNKNOWN`` or in an unreadable round, not resent.
      declined: Whether a further round was refused by the decline predicate.
      skipped: Events that ended ``SKIPPED``; in no engine counter.
      failed: Whether the run failed, by the rule above.
      refused: The refusal marker (:meth:`RunContext.refuse`) of the run's last round, when the
        run failed and that round was a refusal; the inline adapter raises it by identity.
      raise_on_failure: The error a round registered for the inline adapter to raise
        (:meth:`RunContext.raise_on_failure`), when the run failed; the adapter raises it by
        identity unless ``refused`` is set, which takes precedence (SPEC-082).
      resent: Offers of an event made after a round that marked it as possibly landed
        (:meth:`RunContext.may_have_landed`, SPEC-095); an event marked and offered again twice
        counts two. Set on a settled run and on a failed one alike.
      past_budget: Rounds made past the budget's ``(s + 1) * (w + 1)``, by a run to the
        deadline (:class:`ToDeadline`, SPEC-120); zero for every other run.
      waited: Seconds the run spent in its past-budget waits, including one it was declined
        after, before the round it waited for (SPEC-120); zero for every other run.
    """

    attempts: int
    cycles: int
    accepted: int
    rejected: int
    dropped: int
    unresolved: int
    raised: int
    unknown: int
    declined: bool
    skipped: int
    failed: bool
    refused: Exception | None = None
    raise_on_failure: Exception | None = None
    resent: int = 0
    past_budget: int = 0
    waited: float = 0.0


@dataclass(frozen=True, kw_only=True)
class ToDeadline:
    """What a run to the deadline needs from its caller: the room left and a private wake.

    Only ``Worker._emit`` builds one (SPEC-120 FR-001), for an exit batch of a sink graph that is
    the package's own, run under a ``shutdown()`` deadline. Past its budget such a run goes on,
    waiting before each further round the delay the budget's schedule continues with, capped to
    the room (FR-002). The budget's own rounds are unchanged: their waits are on the run's
    ``stop``, which is set for the whole exit drain, so they are zero.

    ``wake`` is the caller's own event and never a sink's ``log_foundry_stop_signal`` nor the
    worker's stop event, both of which are set for the whole exit and belong to the public stop
    protocol. The caller sets it when it replaces the deadline, so a wait sized from the old one
    ends and is sized again from the new one; the engine clears it when it sees it set, since a
    wake left set would end every later wait at once and spin the drain thread to the deadline.

    ``passing`` is called once per run, when the run first passes its budget and before its first
    wait, so the caller can say that it is still retrying: a supervisor that kills the process
    inside the wait leaves no other record of the batch.

    Attributes:
      room: Asked with the run's longest round, answers the seconds before the caller's decline
        predicate would refuse a round of that length, or ``None`` when the deadline has been
        replaced by none, which ends the run abandoned.
      wake: The caller's private event, set when the deadline is replaced.
      passing: Called once when the run first passes its budget, or ``None``.
    """

    room: Callable[[float], float | None]
    wake: threading.Event
    passing: Callable[[], None] | None = None


_SETTLED_EMPTY: Final = Delivery(
    attempts=0,
    cycles=0,
    accepted=0,
    rejected=0,
    dropped=0,
    unresolved=0,
    raised=0,
    unknown=0,
    declined=False,
    skipped=0,
    failed=False,
)
"""An empty batch's run: nothing called, nothing counted, settled."""


def cycle_backoff(cycle: int) -> float:
    """Returns the wait after whole-batch cycle ``cycle``: the worker's 1.x backoff, written once.

    ``Worker._emit``'s own ``emit`` loop calls this in place of its literal, so the engine and the
    1.x loop cannot drift apart. The exponent is bounded by :data:`_EXPONENT_CAP`.

    Args:
      cycle: The zero-based cycle that just ended; a negative reads as zero.

    Returns:
      ``min(CYCLE_BACKOFF_BASE * 2**cycle, CYCLE_BACKOFF_CAP)``.

    Raises:
      None.
    """
    return min(math.ldexp(CYCLE_BACKOFF_BASE, min(max(cycle, 0), _EXPONENT_CAP)), CYCLE_BACKOFF_CAP)


def _backoff(position: int) -> float:
    """Returns the within-cycle wait before attempt ``position + 1``, the sinks' 1.x backoff.

    Args:
      position: The zero-based attempt within the cycle that just failed.

    Returns:
      ``BACKOFF_BASE * 2**position`` with a bounded exponent; ``_retry.wait`` caps the wait.

    Raises:
      None.
    """
    return math.ldexp(BACKOFF_BASE, min(max(position, 0), _EXPONENT_CAP))


def _count(value: object) -> int:
    """Reads a retry count as an exact ``int`` floored at zero, else zero.

    Only an exact ``int`` counts, so a ``bool``, a ``float``, a ``str``, an ``int`` subclass and
    a property object all read as "declared none", which on every path gives the same rounds as
    zero. The floor matches the 1.x worker's ``max(max_retries, 0)``.

    Args:
      value: The sink's ``max_retries`` as read statically, or the worker's.

    Returns:
      The count.

    Raises:
      None.
    """
    found = declared_count(value)
    return 0 if found is None else found


def declared_count(value: object) -> int | None:
    """Reads a retry count the way :func:`_count` does, keeping "declared none" as ``None``.

    The one exactness rule for ``max_retries``: an exact ``int``, floored at zero, else
    ``None``. :func:`_count` reads ``None`` as zero; SPEC-075's wrappers store it as found, so
    the budget they copy is what the engine would read off the wrapped sink and cannot drift
    from it.

    Args:
      value: A ``max_retries`` as read statically.

    Returns:
      The floored count, or ``None`` when ``value`` is not an exact ``int``.

    Raises:
      None.
    """
    if type(value) is int:
        return max(value, 0)
    return None


def _seconds(value: object) -> float | None:
    """Reads a duration whose type is exactly ``int`` or ``float``, else ``None``.

    An ``int`` is brought into ``[-1, MAX_WAIT]`` by exact integer comparison before it is
    converted, because ``clamp_server_delay`` raises ``OverflowError`` on ``10**400``
    (``math.isinf`` converts it), and an exact-``int`` hint passes the type rule. A ``float`` is
    passed through, ``nan`` and ``inf`` included, for ``clamp_server_delay`` to answer.

    Args:
      value: A hint or a ceiling, of any type.

    Returns:
      The duration as a ``float``, or ``None`` when its type is not exactly ``int`` or ``float``.

    Raises:
      None.
    """
    kind = type(value)
    if kind is int:
        whole = cast("int", value)
        if whole > _MAX_WAIT_INT:
            return _retry.MAX_WAIT
        if whole < -1:
            return -1.0
        return float(whole)
    if kind is float:
        return cast("float", value)
    return None


CALL_BUDGET: Final = "_log_foundry_call_budget"
"""The private name a sink declares its per-call budget under, in seconds (SPEC-114 FR-006).

The worker caps a backlog batch's size target at ``rate * budget / 2`` for a sink that declares
one, so a batch fits half of one call at the rate just measured. ``NATSSink`` declares its
``publish_timeout`` here; ``FilteringSink`` and ``TransformSink`` forward it through
``_wrapper.copy_budget``. No public name: the 1.x surface is frozen.
"""


def call_budget(value: object) -> float | None:
    """Reads a declared per-call budget: an exact, finite ``int`` or ``float`` above zero.

    A ``bool`` (whose type is not exactly ``int``), a ``str``, zero, a negative, ``nan``,
    ``inf`` and any other type read as declared none, and so does a property, which the static
    reader returns as the property object without running its getter. An ``int`` above
    :data:`_MAX_WAIT_INT` reads as ``_retry.MAX_WAIT`` rather than being converted, since
    ``float(10**400)`` raises; a budget that large never binds a target.

    Args:
      value: A ``_log_foundry_call_budget`` as read statically.

    Returns:
      The budget in seconds, or ``None`` when ``value`` declares none.

    Raises:
      None.
    """
    kind = type(value)
    if kind is int:
        whole = cast("int", value)
        if whole <= 0:
            return None
        return _retry.MAX_WAIT if whole > _MAX_WAIT_INT else float(whole)
    if kind is float:
        seconds = cast("float", value)
        return seconds if math.isfinite(seconds) and seconds > 0 else None
    return None


def declared_call_budget(sink: object) -> float | None:
    """Returns the per-call budget ``sink`` declares, read statically (SPEC-114 FR-006).

    Args:
      sink: The sink the worker emits to, of any type.

    Returns:
      The budget in seconds, or ``None`` when it declares none.

    Raises:
      None.
    """
    return call_budget(_static_value(sink, CALL_BUDGET))


def _ceiling(sink: object) -> float:
    """Returns the sink's ``max_retry_after`` when it is exactly an ``int`` or ``float``.

    Args:
      sink: The sink, read statically.

    Returns:
      The ceiling, or :data:`DEFAULT_MAX_RETRY_AFTER` when the sink declares none or a non-number.

    Raises:
      None.
    """
    found = _seconds(_static_value(sink, "max_retry_after"))
    return DEFAULT_MAX_RETRY_AFTER if found is None else found


def stop_signal_of(sink: object) -> threading.Event | None:
    """Returns the sink's ``log_foundry_stop_signal`` when it is a ``threading.Event``.

    Read statically, so a property is never called and reads as no event.

    Args:
      sink: The sink.

    Returns:
      The event, or ``None``.

    Raises:
      None.
    """
    found = _static_value(sink, "log_foundry_stop_signal")
    if issubclass(type(found), threading.Event):
        return cast("threading.Event", found)
    return None


def _idempotent(sink: object) -> bool:
    """Whether the sink declares ``log_foundry_idempotent`` exactly ``True``, read statically.

    Args:
      sink: The sink.

    Returns:
      True only for the ``True`` object; a truthy non-``bool`` is not a declaration.

    Raises:
      None.
    """
    return _static_value(sink, "log_foundry_idempotent") is True


def _predicate_of(sink: object) -> ErrorPredicate | None:
    """Returns the sink's ``_retryable_error`` ready to call, or ``None``.

    Found statically on an instance, a method comes back as the class's **unbound** function,
    which ``is_retryable`` would call one argument short: it raises inside the wrapper, answers
    False, and every predicate would refuse silently. So a predicate found on the class is bound
    through its type's ``__get__`` (which also unwraps a ``staticmethod``), as SPEC-070's
    contract hands the engine the bound ``sink._retryable_error``; one in the instance's own
    ``__dict__`` is used as found, as ordinary access would. A separate function so the unbound
    mutant can be pinned as a test.

    Args:
      sink: The sink.

    Returns:
      A callable predicate, or ``None`` when there is none or binding it raised.

    Raises:
      None.
    """
    try:
        found = _static_value(sink, "_retryable_error")
        if found is _ABSENT:
            return None
        member = _class_member(type(sink), "_retryable_error")
        if member is not None and member[0] is found:
            binder = _class_member(type(found), "__get__")
            if binder is not None:
                found = cast("Callable[..., object]", binder[0])(found, sink, type(sink))
        if not callable(found):
            return None
    except Exception:
        return None
    return cast("ErrorPredicate", found)


def outcomes_of(verdict: object, n: int) -> tuple[Outcome, ...] | None:
    """Returns a verdict's outcomes when it is well formed for ``n`` events, else ``None``.

    The engine's one definition of a malformed verdict, and its only reader of ``.outcomes``:
    not a ``Verdict``, outcomes that are not an exact tuple of exact ``Outcome`` members, a
    length other than ``n``, or a field that raises when read. Both fields are read inside the
    guard, so a ``retry_after`` that raises makes the verdict malformed too. SPEC-075's
    wrappers share it.

    Args:
      verdict: What ``deliver`` returned.
      n: How many events the round handed it.

    Returns:
      The exact tuple, or ``None``.

    Raises:
      None. A ``BaseException`` from a field still propagates.
    """
    try:
        if not issubclass(type(verdict), Verdict):
            return None
        held = cast("Verdict", verdict)
        outcomes = held.outcomes
        _ = held.retry_after
        if type(outcomes) is not tuple:
            return None
        if tuple.__len__(outcomes) != n:
            return None
        for item in tuple.__iter__(outcomes):
            if type(item) is not Outcome:
                return None
    except Exception:
        return None
    return outcomes


def _hint_of(verdict: object) -> float | None:
    """Reads an accepted verdict's ``retry_after`` as a usable number, or ``None``.

    Asked only after :func:`outcomes_of` accepted the verdict, so a malformed one never supplies
    a wait; read again under its own guard, since a subclass may answer differently twice.

    Args:
      verdict: A verdict :func:`outcomes_of` accepted.

    Returns:
      The hint as a ``float``, or ``None``.

    Raises:
      None.
    """
    try:
        value = cast("Verdict", verdict).retry_after
    except Exception:
        return None
    return _seconds(value)


def _snapshot(batch: list[dict[str, object]]) -> list[dict[str, object]]:
    """Copies the caller's batch once, so a ``deliver`` that mutates it cannot move an index.

    A ``list`` (a subclass included) is copied through ``list.__iter__``, so no subclass hook
    runs; anything else is iterated as given.

    Args:
      batch: The batch as handed to the engine.

    Returns:
      A new list of the same event objects.

    Raises:
      Exception: Whatever iterating a non-list batch raises.
    """
    if issubclass(type(batch), list):
        return list(list.__iter__(batch))
    return list(batch)


class When(enum.Enum):
    """When a run-context count or line commits, judged once the run has ended.

    Attributes:
      ALWAYS: Whatever the run's outcome.
      SETTLED: Only when the run settles; a per-event drop, which a failed run's catcher owns.
      LAST: Only when the round that registered it is the run's last, so a count of something a
        later round may still fix is made once, for the round that ended the run.
      FAILED: Only when the run fails and the round that registered it ended it: a count a sink
        makes for a batch it lost whole, once per run (SPEC-074, the unencodable events that 1.x
        ``PostgresSink`` and the Redis sinks counted in ``failed`` with the rest of a failed
        batch). An immediate context, which knows no run ending, and a detached one, whose
        caller owns the verdict, commit none.
      SETTLED_LAST: Only when the run settles and the round that registered it ended it: a loss
        of an event the sink marked counted (:meth:`RunContext.sink_counted`) because a failed
        run's catcher owns it, and that a later round could still have delivered — ``NATSSink``'s
        unattempted events in a round that published nothing. A line under it owns a resendable
        loss of its round as a ``LAST`` line does, unless registered ``counted_only``, as NATS's
        is; an immediate context commits it at once, as every rule but ``FAILED``.
    """

    ALWAYS = "always"
    SETTLED = "settled"
    LAST = "last"
    FAILED = "failed"
    SETTLED_LAST = "settled_last"


class _Marks(NamedTuple):
    """What one round registered about its own verdict, beside its counts (SPEC-074 FR-001).

    Attributes:
      final: Indices marked by :meth:`RunContext.final_rejections`, as given.
      refused: The refusal marker of :meth:`RunContext.refuse`, or ``None``.
      counted: Indices marked by :meth:`RunContext.sink_counted`, as given.
      reached: Indices marked by :meth:`RunContext.may_have_landed`, as given (SPEC-095).
    """

    final: tuple[object, ...]
    refused: Exception | None
    counted: tuple[object, ...]
    reached: tuple[object, ...] = ()


def _moved(index: object, positions: Sequence[int]) -> object:
    """Moves one wrapped sink's mark into its wrapper's positions, keeping an invalid one invalid.

    Args:
      index: The mark as the wrapped sink registered it.
      positions: For each forwarded event, its index in the wrapper's batch.

    Returns:
      ``positions[index]`` for an exact ``int`` in range; a non-``int`` as given; else ``-1``,
      which no verdict accepts.

    Raises:
      None.
    """
    if type(index) is not int:
        return index
    if 0 <= index < len(positions):
        return positions[index]
    return -1


class RunContext:
    """One engine run's counts and lines, committed once when the run ends (SPEC-073 FR-002).

    The engine's own totals are events into ``SinkCounters``; a shipped sink's documented
    counters count other things — ``HTTPSink.failed`` counts requests — and must keep their 1.x
    names and units. So a sink registers its own counts here, each against a named owner, and the
    engine commits them through one ``Deferral`` per owner, under that owner's ``_counter_lock``
    read at commit time, then writes every committed line outside every lock, in registration
    order. It is family-neutral: nothing here names a sink type.

    Owners are kept by identity (``id``), never hashed or compared, so no third-party
    ``__hash__`` or ``__eq__`` runs. When its run ends the context is cleared, so it holds no sink
    afterwards and adds no global that holds one (invariant 12).

    An *immediate* context is what :func:`run_context` hands a caller outside any run: each count
    and line commits at once, as a one-round run that is its own last and settles.

    Attributes:
      round: The 1-based number of the round in progress.
      last: Whether the round in progress is the run's last allowed one.
    """

    __slots__ = (
        "_counted",
        "_entries",
        "_final",
        "_further",
        "_immediate",
        "_last",
        "_lines",
        "_notes",
        "_raise_on_failure",
        "_reached",
        "_refused",
        "_resends_unknown",
        "_round",
    )

    def __init__(self, *, immediate: bool = False) -> None:
        """Starts an empty context at round one.

        Args:
          immediate: Whether every count and line commits at once.

        Returns:
          None.

        Raises:
          None.
        """
        self._round = 1
        self._last = False
        self._immediate = immediate
        self._notes: dict[int, tuple[object, dict[str, object]]] = {}
        self._entries: list[tuple[_Counted, str, int, When, int]] = []
        self._lines: list[tuple[Callable[[], None], When, int, bool]] = []
        self._resends_unknown: bool | None = None
        self._final: list[object] = []
        self._counted: list[object] = []
        self._reached: list[object] = []
        self._refused: Exception | None = None
        self._raise_on_failure: Exception | None = None
        self._further = False

    @property
    def round(self) -> int:
        """The 1-based round in progress; a line naming attempts uses it.

        Args:
          None.

        Returns:
          The round number.

        Raises:
          None.
        """
        return self._round

    @property
    def last(self) -> bool:
        """Whether the round in progress is the last its run's budget allows.

        True only inside an engine run whose budget ends with this round, so a sink holding an
        event back for a later round (``SQSSink`` FIFO, SPEC-074 Q4) knows there is none and sends
        it. A run the worker declines before its last round never reaches it, and a held event
        is then never sent. A detached round and an immediate context answer False, because
        their caller is handed the verdict and only it knows whether a later round follows. A
        detached run keeps no send counts across calls, so an ``SQSSink`` FIFO hold there does
        not release over a caller's own loop of ``deliver`` calls. This is the budget's last
        round, not :attr:`When.LAST`'s sense, under which a detached round commits as its own
        last. In a run to the deadline (SPEC-120) every round from the budget's last on answers
        True, since each could be the last and none is promised a successor: a FIFO hold sends
        there, and a torn line settles.

        Args:
          None.

        Returns:
          Whether no further round of this run can follow.

        Raises:
          None.
        """
        return self._last

    def notes(self, owner: object) -> dict[str, object]:
        """Returns the per-run, per-owner ``dict`` an owner keeps across the run's rounds.

        Args:
          owner: The object the notes belong to, matched by identity.

        Returns:
          The same ``dict`` on every call for that owner within this run.

        Raises:
          None.
        """
        found = self._notes.get(id(owner))
        if found is None:
            found = (owner, {})
            self._notes[id(owner)] = found
        return found[1]

    def count(self, owner: _Counted, name: str, n: int, *, when: When) -> None:
        """Registers ``n`` against ``owner.name``, committed when the run ends as ``when`` says.

        A zero is not recorded, so it can never make a commit take a lock for nothing.

        Args:
          owner: The object whose counter it is; the commit takes its ``_counter_lock``.
          name: The owner's counter attribute.
          n: How much to add.
          when: Which run endings commit it.

        Returns:
          None.

        Raises:
          None.
        """
        if not n:
            return
        if self._immediate:
            if when is not When.FAILED:
                _commit([(owner, {name: n})], [])
            return
        self._entries.append((owner, name, n, when, self._round))

    def announce(
        self,
        line: Callable[[], None],
        *,
        when: When,
        failed: Callable[[], None] | None = None,
        counted_only: bool = False,
    ) -> None:
        """Registers a diagnostic line, written after the commit when ``when`` keeps it.

        A site passes a ``lambda`` wrapping its own ``_diag`` call, so the detail stays inside a
        call ``tests/test_diag.py`` reads for a ``repr``. ``failed`` is the same line for a batch
        lost whole: written in its place when the run fails and this round ended it, so the one
        line a 1.x ``emit`` wrote for a failed batch still counts every event of it (SPEC-074;
        see :attr:`When.FAILED`). An immediate context writes ``line``.

        ``counted_only`` says the line names only events this round marked
        :meth:`sink_counted`, which the engine's settled line never names, so the line owns no
        other loss of its round (:meth:`_lined`). Without it a wrapper's own loss in a round where
        a wrapped ``NATSSink`` announced its sink-counted publishes was counted and never named.

        Args:
          line: Called with no arguments once the counts are committed, outside every lock.
          when: Which run endings write it.
          failed: The line written instead when the run fails on this round, or ``None``.
          counted_only: Whether the line names only events the round marked sink-counted.

        Returns:
          None.

        Raises:
          None.
        """
        if self._immediate:
            _commit([], [line])
            return
        self._lines.append(
            (line if failed is None else _Whole(line, failed), when, self._round, counted_only)
        )

    def resends_unknown(self, owner: object) -> bool:
        """Reports whether this run resends an ``UNKNOWN`` event: whether its sink is idempotent.

        A run decides resends on the sink it was handed, which for a delegate forwarding
        ``deliver`` is not the sink whose round registers the count, so a count keyed on the
        resend reads the run's answer here rather than its own class. A detached or immediate
        context has no run sink, and answers for ``owner``.

        Args:
          owner: The sink asking, read statically when the context has no run sink.

        Returns:
          True when an ``UNKNOWN`` event may be offered again in a later round.

        Raises:
          None.
        """
        if self._resends_unknown is None:
            return _idempotent(owner)
        return self._resends_unknown

    def _run_sink_resends(self, idempotent: bool) -> None:
        """Records whether the run's own sink is idempotent, for :meth:`resends_unknown`.

        Args:
          idempotent: The run sink's ``log_foundry_idempotent``, read statically.

        Returns:
          None.

        Raises:
          None.
        """
        self._resends_unknown = idempotent

    def _written_elsewhere(self) -> None:
        """Records that a line for this round's loss was already written by a detached run.

        A 1.x shim commits its reader's count and line in a detached run of its own, so its
        caller sees the counters move as in 1.x; the run that called it then holds no line for
        that loss. This registers a line that writes nothing, ``ALWAYS``, so the run counts the
        loss as announced: a guard keyed on "registered no line" adds none, and the engine's
        settled line is not written beside the one already on stderr.

        Args:
          None.

        Returns:
          None.

        Raises:
          None.
        """
        if not self._immediate:
            self._lines.append((_written, When.ALWAYS, self._round, False))

    def final_rejections(self, indices: Iterable[int]) -> None:
        """Marks ``REJECTED`` indices of this round's verdict that do not fail the run (SPEC-074).

        A final rejection is one the same request is refused again — the SQS and SNS sender
        fault — so a batch lost only to them settles rather than fails, as 1.x's ``emit``
        returned for it; the events are still counted ``failed_events``. The indices are read
        when the round returns: one that is not an ``int`` in range whose outcome is
        ``REJECTED`` fails the round as an exception escaping ``deliver`` would. Outside any run
        (an immediate context) it does nothing.

        Args:
          indices: Positions in the batch this round was handed.

        Returns:
          None.

        Raises:
          None.
        """
        if not self._immediate:
            self._final.extend(indices)

    def refuse(self, error: Exception) -> None:
        """Marks this round a refusal, carrying the exception a 1.x ``emit`` raised for it.

        The round's verdict is an ordinary one — ``REJECTED`` for a refusal a resend cannot
        change, ``RETRYABLE`` for one a later round may pass. When the run fails, an event whose
        final outcome came from a refused round commits nothing to ``SinkCounters`` or the run
        context, so its catcher's term is its only count, and the inline adapter raises
        ``error`` by identity. When the run settles, the refused events are counted
        ``failed_events`` with one engine line, since no catcher sees a settled run. Outside any
        run it does nothing.

        Args:
          error: What the 1.x ``emit`` raised for this refusal.

        Returns:
          None.

        Raises:
          None.
        """
        if not self._immediate:
            self._refused = error

    def raise_on_failure(self, error: Exception) -> None:
        """Records the error the inline adapter raises, by identity, if this run fails.

        A sink whose 1.x ``emit`` raised its driver's own error for a batch that delivered
        nothing registers that error here, so ``emit_via_deliver`` raises it in place of the
        engine's own ``SinkDeliveryError`` and every ``except`` clause a caller wrote still
        matches (SPEC-082, SPEC-069 FR-004). Unlike :meth:`refuse` it marks nothing final and
        moves no count to the catcher: the run's events are counted into ``failed_events`` as for
        any failed run. The last call in the run wins, since it is not cleared between rounds;
        :meth:`_rewind` restores it with the marks, so a round the engine sets aside leaves the
        earlier round's error standing, and :meth:`_close` drops it. A refusal recorded in the
        run's last round takes precedence over it. Outside any run it does nothing.

        Args:
          error: What the 1.x ``emit`` raised for this failure.

        Returns:
          None.

        Raises:
          None.
        """
        if not self._immediate:
            self._raise_on_failure = error

    def sink_counted(self, indices: Iterable[int]) -> None:
        """Marks ``RETRYABLE`` indices whose loss this round the sink registered itself.

        The sink has counted and announced them through :meth:`count` and :meth:`announce`,
        ``ALWAYS``, as its 1.x ``emit`` counted them per call; the engine commits no
        ``failed_events`` and writes no line for an event whose final outcome came from such a
        round. Read when the round returns, as :meth:`final_rejections` is: an index that is not
        ``RETRYABLE`` there fails the round. Outside any run it does nothing.

        Args:
          indices: Positions in the batch this round was handed.

        Returns:
          None.

        Raises:
          None.
        """
        if not self._immediate:
            self._counted.extend(indices)

    def may_have_landed(self, indices: Iterable[int]) -> None:
        """Marks ``RETRYABLE`` indices whose call may have reached the destination (SPEC-095).

        A round marks an event when the call that carried it may have landed it even though the
        verdict leaves it to be resent: a lost reply, a ``5xx``, a raise from a client that
        retries inside the call. The engine counts each later offer of such an event in the
        run's ``resent``, so a resend that may put a second copy at the destination is counted
        and announced. Read when the round returns, as :meth:`sink_counted` is: an index that is
        not an exact ``int`` in range whose outcome is ``RETRYABLE`` fails the round as an
        exception escaping ``deliver`` would. :meth:`_mark` and :meth:`_rewind` carry it, so a
        round the engine sets aside leaves no mark standing, and :meth:`delegate` moves it into a
        wrapper's positions. Outside any run (an immediate context) it does nothing.

        Args:
          indices: Positions in the batch this round was handed.

        Returns:
          None.

        Raises:
          None.
        """
        if not self._immediate:
            self._reached.extend(indices)

    def delegate(
        self,
        deliver: Callable[[list[dict[str, object]]], object],
        forwarded: list[dict[str, object]],
        positions: Sequence[int],
    ) -> tuple[object, tuple[Outcome, ...] | None]:
        """Runs a wrapped sink's round for a wrapper, moving its marks into the wrapper's positions.

        A round marks positions of the batch it was handed (:meth:`final_rejections`,
        :meth:`sink_counted`, :meth:`may_have_landed`), and the engine checks each mark against the
        verdict of the run's own sink. When a wrapper forwards part of its batch, the run's sink is
        the wrapper and the marked positions are the wrapped sink's, so every mark the call
        registers is rewritten through ``positions`` before the wrapper builds its verdict
        (SPEC-075 FR-002): the wrapped sink's index ``i`` becomes ``positions[i]``. An index that
        is not an exact ``int`` in range of ``positions`` stays invalid — a non-``int`` as given,
        any other as ``-1`` — so a round the bare sink's engine would fail still fails. Nothing is
        rewritten when the call raises: the engine then fails the round's events whatever its
        marks say.

        **A malformed verdict sets the call's registrations aside**, as the engine sets aside a
        bare sink's round whose verdict it cannot read (PR 319): every count, line and mark the
        call registered since just before it is discarded. The wrapper turns the forwarded events
        ``UNKNOWN`` in a verdict of its own that the engine can read, so without this the
        wrapped sink's own count and line would survive, and its line would claim the round's
        announcement, where the bare sink's engine counts nothing of it and announces the
        events itself. Only the call's registrations go: the wrapper's own, made before it, stay.
        Only inside an engine run, though: a detached round — a direct ``deliver`` outside any
        run — never sets an unreadable round aside for the bare sink, whose count and line then
        commit, so a wrapper's detached round keeps the call's registrations too. The verdict is
        judged here, once, with ``outcomes_of``, and the judgement returned, so the wrapper maps
        the very outcomes this judged. An immediate context keeps no marks and has committed each
        registration already, so it only calls and judges.

        Args:
          deliver: The wrapped sink's bound ``deliver``.
          forwarded: The events the wrapper forwards, in its own order.
          positions: For each forwarded event, its index in the wrapper's batch.

        Returns:
          What ``deliver`` returned, and its outcomes when ``outcomes_of`` accepts it for the
          forwarded events, else ``None``.

        Raises:
          Exception: Whatever ``deliver`` raises, unchanged.
          BaseException: Whatever ``deliver`` raises that is not an ``Exception``.
        """
        mark = self._mark()
        verdict = deliver(forwarded)
        found = outcomes_of(verdict, len(forwarded))
        if found is None:
            if self._in_run():
                self._rewind(mark)
            return verdict, None
        final, counted, reached = mark[2], mark[3], mark[6]
        self._final[final:] = [_moved(index, positions) for index in self._final[final:]]
        self._counted[counted:] = [_moved(index, positions) for index in self._counted[counted:]]
        self._reached[reached:] = [_moved(index, positions) for index in self._reached[reached:]]
        return verdict, found

    def _want_further(self) -> None:
        """Asks for one further round of an inline ``emit``'s run, with no wait (SPEC-114 FR-005).

        Private to the library: only ``NATSSink``'s round calls it, when the round published
        something (an ``ok`` or ``abandoned`` fate) and left events ``RETRYABLE``. :func:`_begin`
        clears it, so it is the last round's answer. Only :func:`emit_via_deliver`'s run reads it
        (:func:`_further_wanted`); the worker's and the orphan path's runs never do, so their
        rounds stay ``(s + 1) * (w + 1)``. Outside any run it does nothing.

        Args:
          None.

        Returns:
          None.

        Raises:
          None.
        """
        if not self._immediate:
            self._further = True

    def _in_run(self) -> bool:
        """Whether this context is an engine run's, the only kind that sets a round aside.

        ``_run`` records its sink's idempotence on its context before the first round
        (:meth:`_run_sink_resends`); a detached or an immediate context has no run sink, as
        :meth:`resends_unknown` says, and never records one.

        Args:
          None.

        Returns:
          True inside ``_run``.

        Raises:
          None.
        """
        return self._resends_unknown is not None

    def _marks(self) -> _Marks:
        """Returns the marks the round in progress registered, unvalidated.

        Args:
          None.

        Returns:
          The marks.

        Raises:
          None.
        """
        return _Marks(tuple(self._final), self._refused, tuple(self._counted), tuple(self._reached))

    def drops(self, owner: _Counted) -> _Drops:
        """Returns a ``Deferral``-shaped view that registers every count and line ``SETTLED``.

        Args:
          owner: The owner the view counts into.

        Returns:
          The view.

        Raises:
          None.
        """
        return _Drops(self, owner)

    def _mark(self) -> tuple[int, int, int, int, Exception | None, Exception | None, int]:
        """Returns a point :meth:`_rewind` can return the context to.

        Its first two members are what a caller compares: the counts and the lines registered
        so far. The rest are SPEC-074's marks — the final rejections, the sink-counted indices
        and the refusal — so a rewind discards a mark a faulting hook set as it discards the
        hook's counts, then the error registered by :meth:`raise_on_failure` (SPEC-082), and last
        the possibly-landed marks (SPEC-095), each appended so no earlier member moves.

        Args:
          None.

        Returns:
          How many counts, lines, final rejections and sink-counted indices are registered so
          far, the refusal registered so far, the error to raise on failure so far, and how many
          possibly-landed marks are registered so far.

        Raises:
          None.
        """
        return (
            len(self._entries),
            len(self._lines),
            len(self._final),
            len(self._counted),
            self._refused,
            self._raise_on_failure,
            len(self._reached),
        )

    def _rewind(
        self, mark: tuple[int, int, int, int, Exception | None, Exception | None, int]
    ) -> None:
        """Discards every count, line and mark registered since ``mark``.

        A caller guarding a hook that may register a count and then raise uses it to replace
        what the hook left with its own, so the loss is counted and announced once. A mark goes
        too: the guard settles the hook's chunk itself, so a final rejection or a sink-counted
        index the hook set there would no longer fit its outcome, and the engine would fail the
        whole round as it fails one whose marks do not fit (SPEC-074). An immediate context has
        committed each entry already and keeps no marks, so nothing is left to discard. It
        assumes no other thread registers on this context between the mark and the rewind, as a
        context is not thread-safe: a ``deliver`` fanning inner rounds out over threads that
        share it would have one round's rewind discard a sibling's entries.

        Args:
          mark: What :meth:`_mark` returned.

        Returns:
          None.

        Raises:
          None.
        """
        del self._entries[mark[0] :]
        del self._lines[mark[1] :]
        del self._final[mark[2] :]
        del self._counted[mark[3] :]
        self._refused = mark[4]
        self._raise_on_failure = mark[5]
        del self._reached[mark[6] :]

    def _begin(self, number: int, *, last: bool = False) -> None:
        """Records the round about to run.

        Args:
          number: Its 1-based number.
          last: Whether the run's budget allows no round after it.

        Returns:
          None.

        Raises:
          None.
        """
        self._round = number
        self._last = last
        self._final = []
        self._counted = []
        self._reached = []
        self._refused = None
        self._further = False

    def _kept(
        self, when: When, registered: int, *, settled: bool, final: int, whole: bool = True
    ) -> bool:
        """Whether an entry registered in one round commits, given how the run ended.

        Args:
          when: The entry's rule.
          registered: The round it was registered in.
          settled: Whether the run settled.
          final: The run's last round.
          whole: Whether the run owns its batch's fate, so a ``FAILED`` entry may commit: false
            for a detached run, whose caller is handed the verdict and owns it.

        Returns:
          True when it commits.

        Raises:
          None.
        """
        if when is When.ALWAYS:
            return True
        if when is When.SETTLED:
            return settled
        if when is When.FAILED:
            return whole and not settled and registered == final
        if when is When.SETTLED_LAST:
            return settled and registered == final
        return registered == final

    def _committed(
        self,
        *,
        settled: bool,
        final: int,
        skip: frozenset[int] = frozenset(),
        whole: bool = True,
    ) -> tuple[list[tuple[_Counted, dict[str, int]]], list[Callable[[], None]]]:
        """Selects what commits: each owner's counts in first-registration order, then the lines.

        Args:
          settled: Whether the run settled.
          final: The run's last round.
          skip: Rounds whose registrations commit nothing: a failed run's refused rounds.
          whole: Whether a batch lost whole is this run's to count (:attr:`When.FAILED` and an
            ``announce(..., failed=)`` line); a detached run passes False.

        Returns:
          ``(owners, lines)``: per owner its counts by name, and the lines in registration order.

        Raises:
          None.
        """
        owners: list[tuple[_Counted, dict[str, int]]] = []
        position: dict[int, int] = {}
        for owner, name, n, when, registered in self._entries:
            if registered in skip or not self._kept(
                when, registered, settled=settled, final=final, whole=whole
            ):
                continue
            at = position.get(id(owner))
            if at is None:
                at = position[id(owner)] = len(owners)
                owners.append((owner, {}))
            counts = owners[at][1]
            counts[name] = counts.get(name, 0) + n
        lines: list[Callable[[], None]] = []
        for line, when, registered, _counted_only in self._lines:
            if registered in skip or not self._kept(
                when, registered, settled=settled, final=final, whole=whole
            ):
                continue
            if type(line) is _Whole:
                lost = whole and not settled and registered == final
                lines.append(line.failed if lost else line.settled)
            else:
                lines.append(line)
        return owners, lines

    def _lined(self, *, settled: bool, final: int) -> tuple[frozenset[int], frozenset[int]]:
        """Returns the rounds that registered a line this run will write, as ``_committed`` keeps.

        A round that registers a line owns the announcement of every loss its verdict decided,
        the round-level form of the HTTP round's chunk key, since a line carries no event
        identity to count by. A line the run will not write — a ``LAST`` line of a round that
        was not the last, a ``SETTLED`` one of a failed run — announces nothing, so its round
        owns nothing. The second set is the rounds with a kept ``LAST`` or ``SETTLED_LAST`` line,
        each written only for the run's ending: an event the round left resendable is a loss only
        because the run ended there, and only a line registered for that ending announces it. A
        line registered ``counted_only`` (:meth:`announce`) is in neither: it names only events
        its sink counted (:meth:`sink_counted`), which the settled line never names anyway, so
        it owns no other loss of its round, a wrapper's own events beside a wrapped sink's
        included.

        Args:
          settled: Whether the run settled.
          final: The run's last round.

        Returns:
          ``(lined, last)``: the rounds with any kept line, and those with a kept ``LAST`` or
          ``SETTLED_LAST`` line, ``counted_only`` lines left out of both.

        Raises:
          None.
        """
        kept = [
            (when, registered)
            for _line, when, registered, counted_only in self._lines
            if not counted_only and self._kept(when, registered, settled=settled, final=final)
        ]
        return (
            frozenset(registered for _when, registered in kept),
            frozenset(
                registered
                for when, registered in kept
                if when is When.LAST or when is When.SETTLED_LAST
            ),
        )

    def _close(self) -> None:
        """Drops every reference the context holds, so no owner outlives its run here.

        Args:
          None.

        Returns:
          None.

        Raises:
          None.
        """
        self._notes.clear()
        self._entries.clear()
        self._lines.clear()
        self._final = []
        self._counted = []
        self._reached = []
        self._refused = None
        self._raise_on_failure = None
        self._further = False


def _further_wanted(context: RunContext) -> bool:
    """Reports whether the run's last round asked for one further round (SPEC-114 FR-005).

    The predicate :func:`emit_via_deliver` hands :func:`_run`, and the only one: it reads the flag
    :meth:`RunContext._want_further` sets, which only ``NATSSink``'s round sets.

    Args:
      context: The run's context.

    Returns:
      True when the last round asked for a further one.

    Raises:
      None.
    """
    return context._further


class _Whole:
    """A line with the variant :meth:`RunContext.announce` writes for a batch lost whole.

    Attributes:
      settled: The line written unless the run fails on the round that registered it.
      failed: The line written when it does.
    """

    __slots__ = ("failed", "settled")

    def __init__(self, settled: Callable[[], None], failed: Callable[[], None]) -> None:
        """Holds both lines.

        Args:
          settled: The line written unless the run fails on the registering round.
          failed: The line written when it does.

        Returns:
          None.

        Raises:
          None.
        """
        self.settled = settled
        self.failed = failed

    def __call__(self) -> None:
        """Writes the settled line, for a caller that writes a line without choosing.

        Args:
          None.

        Returns:
          None.

        Raises:
          None.
        """
        self.settled()


def _written() -> None:
    """Writes nothing: the line :meth:`RunContext._written_elsewhere` registers.

    Args:
      None.

    Returns:
      None.

    Raises:
      None.
    """


class _Drops:
    """A ``Deferral``-shaped view of a run context that registers everything ``SETTLED``.

    It keeps the 1.x ``pending`` parameter of ``HTTPSink._items`` and ``_drop_refused`` whole:
    a per-event drop is counted only by a run that settles, as it was only by an ``emit`` that
    returned, and a ``Deferral`` still fits the same parameter.
    """

    __slots__ = ("_context", "_owner")

    def __init__(self, context: RunContext, owner: _Counted) -> None:
        """Binds the view to its context and owner.

        Args:
          context: The run context.
          owner: The owner every count names.

        Returns:
          None.

        Raises:
          None.
        """
        self._context = context
        self._owner = owner

    def count(self, counter: str, n: int = 1) -> None:
        """Registers ``n`` against the owner's ``counter``, committed only by a settled run.

        Args:
          counter: The owner's attribute.
          n: How much to add.

        Returns:
          None.

        Raises:
          None.
        """
        self._context.count(self._owner, counter, n, when=When.SETTLED)

    def announce(self, line: Callable[[], None]) -> None:
        """Registers a line written only by a settled run.

        Args:
          line: The line, a ``lambda`` wrapping a ``_diag`` call.

        Returns:
          None.

        Raises:
          None.
        """
        self._context.announce(line, when=When.SETTLED)


_RUNS: ContextVar[tuple[RunContext, ...]] = ContextVar("log_foundry_runs", default=())
"""The engine runs in progress on the calling context, innermost last.

A ``ContextVar`` rather than a thread-local, so an asyncio task, a thread and a run nested inside
another run's round each see only their own; a new thread starts empty. ``_run`` pushes and pops
it in a ``finally``, and each context is cleared when its run ends.
"""


def outside_runs[**P, T](fn: Callable[P, T], *args: P.args, **kwargs: P.kwargs) -> T:
    """Runs caller-supplied code as if no engine run were in progress, as the ``emit`` path does.

    A wrapper's per-event step — ``FilteringSink``'s predicate, ``TransformSink``'s function and
    the check of what it returned — runs inside the wrapper's engine run on the ``deliver`` path,
    where on the ``emit`` path it ran outside any. Caller code may call another sink's
    ``deliver`` directly, which the ``Sink`` contract documents as a detached run of its own; seen
    from inside the wrapper's run, :func:`one_round` would fold that call into the wrapper's
    round, so the other sink's counts, lines and marks landed there, a mark fitted no position
    and failed the round, and its loss line could be rewound unwritten (SPEC-075 FR-002, the
    frame-3 review). So the calling context's run stack is emptied for the call and restored by
    token in a ``finally``, whatever the call raises: the caller's code sees no run, and a
    ``deliver`` it calls is detached. Only caller code goes through this; a wrapper's call of its
    inner sink's ``deliver`` stays inside the run.

    Args:
      fn: The caller's callable.
      *args: Its positional arguments.
      **kwargs: Its keyword arguments.

    Returns:
      What ``fn`` returned.

    Raises:
      BaseException: Whatever ``fn`` raises, unchanged, after the run stack is restored.
    """
    token = _RUNS.set(())
    try:
        return fn(*args, **kwargs)
    finally:
        _RUNS.reset(token)


def run_context() -> RunContext:
    """Returns the context of the innermost engine run on the calling context.

    Outside any run it returns a fresh *immediate* context, whose counts and lines commit at once,
    so a direct call of a sink's reader still moves its counters rather than losing them.

    Args:
      None.

    Returns:
      The context.

    Raises:
      None.
    """
    runs = _RUNS.get()
    if runs:
        return runs[-1]
    return RunContext(immediate=True)


def _verdict_failed(verdict: object, n: int, marks: _Marks | None = None) -> bool:
    """Applies the run-failed rule to one round's verdict, as a one-round run's tally would.

    Args:
      verdict: What the round returned.
      n: How many events it was handed.
      marks: The round's marks, so a final rejection settles here as it would in a run.

    Returns:
      True when the round would fail a run; an unreadable verdict settles, as in :func:`_run`,
      and marks that do not fit the verdict fail it, as an escaped exception would.

    Raises:
      None.
    """
    outcomes = outcomes_of(verdict, n)
    if outcomes is None:
        return False
    final: list[bool] = []
    if marks is not None:
        read = _read_marks(marks, outcomes)
        if read is None:
            return True
        final = [index in read[0] for index in range(n)]
    return _tally(list(outcomes), 1, 1, False, final=final).failed


def _read_marks(
    marks: _Marks, outcomes: tuple[Outcome, ...]
) -> tuple[frozenset[int], frozenset[int], frozenset[int]] | None:
    """Validates a round's marks against its verdict: ``(final, counted, reached)``, or ``None``.

    A final rejection must name an exact ``int`` index in range whose outcome is ``REJECTED``,
    and a sink-counted or possibly-landed index one whose outcome is ``RETRYABLE``; anything else
    is a sink bug, which the caller fails as an exception escaping ``deliver``. ``outcomes_of``
    stays the one definition of a malformed verdict: this reads only the marks.

    Args:
      marks: What the round registered.
      outcomes: The round's well-formed outcomes.

    Returns:
      The three index sets, or ``None`` when any mark does not fit.

    Raises:
      None.
    """
    found: list[frozenset[int]] = []
    for given, wanted in (
        (marks.final, Outcome.REJECTED),
        (marks.counted, Outcome.RETRYABLE),
        (marks.reached, Outcome.RETRYABLE),
    ):
        indices: set[int] = set()
        for index in given:
            if type(index) is not int:
                return None
            if not 0 <= index < len(outcomes) or outcomes[index] is not wanted:
                return None
            indices.add(index)
        found.append(frozenset(indices))
    return found[0], found[1], found[2]


def detached[T](call: Callable[[], T], failed: Callable[[T], bool]) -> T:
    """Runs ``call`` as a one-round run of its own, committing its context when it returns.

    The context is pushed whatever else is running, so a count inside it is committed here and
    never by an enclosing run. It is its own last round and settles unless ``failed`` says
    otherwise. An ``Exception`` from ``call`` commits it as a failed run and propagates; a
    ``BaseException`` commits nothing. A ``When.FAILED`` count, and the whole-batch variant of a
    line, commit nothing here: the caller is handed the round's verdict, and an event it calls
    ``DROPPED`` must not be counted ``failed`` behind it.

    Args:
      call: The work to run.
      failed: Whether its result fails the run.

    Returns:
      What ``call`` returned.

    Raises:
      Exception: Whatever ``call`` raises, after the failed run's commit.
      BaseException: Whatever ``call`` raises that is not an ``Exception``, uncommitted.
    """
    context = RunContext()
    token = _RUNS.set((*_RUNS.get(), context))
    try:
        try:
            result = call()
        except Exception:
            _commit(*context._committed(settled=False, final=1, whole=False))
            raise
        _commit(*context._committed(settled=not failed(result), final=1, whole=False))
        return result
    finally:
        _RUNS.reset(token)
        context._close()


def one_round(
    round_fn: Callable[[list[dict[str, object]]], Verdict], batch: list[dict[str, object]]
) -> Verdict:
    """Runs one round as a sink's ``deliver``: inside a run as part of it, outside one detached.

    Inside an engine run the round counts into that run's context, each count under its own
    owner, so a delegate forwarding ``deliver`` commits into the sink that made the count. A
    direct ``sink.deliver(batch)`` outside any run commits its own ledger when it returns, as a
    one-round run that is its own last and settles unless its verdict fails.

    Args:
      round_fn: The sink's round.
      batch: The events.

    Returns:
      The round's verdict.

    Raises:
      BaseException: Whatever the round raises that is not an ``Exception``.
    """
    if _RUNS.get():
        return round_fn(batch)
    size = len(batch)
    return detached(
        lambda: round_fn(batch),
        lambda verdict: _verdict_failed(verdict, size, run_context()._marks()),
    )


def _uncounted(fault: Exception, n: int, what: str) -> None:
    """Announces a commit that raised, so a misspelt counter never drops a count silently.

    Args:
      fault: What the commit raised.
      n: How many were not counted.
      what: What they were, named by type and unit only.

    Returns:
      None.

    Raises:
      None.
    """
    _diag.absorbed("counting a delivery", fault, f"{n} {what} not counted")


def _commit(
    owners: list[tuple[_Counted, dict[str, int]]],
    lines: list[Callable[[], None]],
    resend: tuple[_Counted, int, Callable[[], None]] | None = None,
) -> None:
    """Commits a run context's selected counts, one ``Deferral`` per lock, then its lines.

    Owners are grouped by the identity of their ``_counter_lock``, read at commit time, so a
    fork repair that rebound one is honoured, and owners sharing one lock — a shipped engine
    sink and its ``SinkCounters`` — commit under one acquisition (SPEC-074 FR-001). The lines
    are written after every count, outside every lock, in registration order, and even when a
    commit raised, since an announced loss is better than a silent one.

    ``resend`` is a run's resends to commit to other counters (``_run``'s ``resent_into``,
    SPEC-095): the counters, the count and its line. The count joins the group of whichever
    owners share those counters' lock, so the sink's own counts and its resends commit together.
    Its line is a count's announcement, not a loss's, so it is written first and only when that
    commit succeeded; a commit that raised reports the resends apart from the group's other
    counts, ``N resend(s) not counted``, as ``_run``'s own commit does.

    Args:
      owners: Each owner with its counts by name.
      lines: The lines to write.
      resend: The counters, the resends and their line, or ``None``.

    Returns:
      None.

    Raises:
      None.
    """
    entries = list(owners)
    carried: dict[str, int] | None = None
    if resend is not None:
        carried = {"resent_events": resend[1]}
        entries.append((resend[0], carried))
    committed = False
    for lead, group in _by_lock(entries):
        carries = any(counts is carried for _, counts in group)
        try:
            with Deferral(lead) as ledger:
                for owner, counts in group:
                    for name, n in counts.items():
                        ledger.count_for(owner, name, n)
        except Exception as fault:
            others = [counts for _, counts in group if counts is not carried]
            if others:
                total = sum(sum(counts.values()) for counts in others)
                _uncounted(
                    fault, total, f"count(s) for {_diag._STR_STR(_diag._STORED_NAME(type(lead)))}"
                )
            if carries and resend is not None:
                _uncounted(fault, resend[1], "resend(s)")
        else:
            committed = committed or carries
    if resend is not None and committed:
        resend[2]()
    for line in lines:
        line()


def _by_lock(
    owners: list[tuple[_Counted, dict[str, int]]],
) -> list[tuple[_Counted, list[tuple[_Counted, dict[str, int]]]]]:
    """Groups owners by the identity of their ``_counter_lock``, in first-seen order.

    An owner whose lock cannot be read is a group of its own, so its commit raises inside its own
    guard and is announced as before.

    Args:
      owners: Each owner with its counts by name.

    Returns:
      Per group, the owner whose ``Deferral`` commits it and every owner in it.

    Raises:
      None.
    """
    groups: list[tuple[_Counted, list[tuple[_Counted, dict[str, int]]]]] = []
    locks: list[object] = []
    for owner, counts in owners:
        try:
            lock: object = getattr(owner, "_counter_lock", None)
        except Exception:
            lock = None
        for at, seen in enumerate(locks):
            if lock is not None and seen is lock:
                groups[at][1].append((owner, counts))
                break
        else:
            locks.append(lock)
            groups.append((owner, [(owner, counts)]))
    return groups


def _shares_lock(owner: object, counters: SinkCounters) -> bool:
    """Whether a run-context owner's ``_counter_lock`` is the sink's ``SinkCounters`` lock.

    Such an owner — a shipped engine sink, whose ``_counter_lock`` is a property over its
    counters' lock — commits in the same ``Deferral`` as the engine's own totals, so a run makes
    one acquisition and a reader of ``losses()`` and a sub-count never sees half a commit. The
    lock is read with ordinary access, inside a guard: an owner whose read raises is committed on
    its own, as before.

    Args:
      owner: The owner a count was registered against.
      counters: The run's counters.

    Returns:
      True when the two locks are one object.

    Raises:
      None.
    """
    try:
        return getattr(owner, "_counter_lock", None) is counters._counter_lock
    except Exception:
        return False


def _wait(delay: float, stop: threading.Event | None) -> threading.Event | None:
    """Waits between rounds on the stop event, falling back to a sleep if waiting on it raises.

    The event is the sink's or the worker's; a subclass whose ``wait`` raises is announced once
    and dropped for the rest of the run, so no ``Exception`` escapes the engine and no round
    spins without its wait. This is every wait of a budget's rounds. A round past the budget of
    a run to the deadline waits through :func:`_wait_to_deadline` instead, on the caller's
    private event, and its wait is bounded by the deadline rather than cut short by the stop
    (SPEC-120).

    Args:
      delay: Seconds to wait.
      stop: The stop event, or ``None``.

    Returns:
      The event to use for the next wait.

    Raises:
      None.
    """
    try:
        _retry.wait(delay, stop)
    except Exception as exc:
        _diag.absorbed("waiting between delivery rounds", exc, "later waits sleep instead")
        _retry.wait(delay, None)
        return None
    return stop


def _wait_to_deadline(
    delay: float, longest: float, to_deadline: ToDeadline
) -> tuple[float, Literal["go", "declined", "abandoned"]]:
    """Waits before a round past the budget, capped to the room the deadline leaves (SPEC-120).

    Before each wait the room is asked with the run's longest round: ``None`` ends the run
    abandoned, since the deadline was replaced by none and an unbounded retry would hold the
    process for good; a room of zero or less ends it declined without waiting; otherwise it waits
    the delay or the room, whichever is less, and the caller then asks its decline predicate as
    for every round, which refuses a round after a wait the room capped. So a wait never carries
    the next round's start past the instant the predicate would refuse it. When the wait ends
    with the wake set, the caller has replaced its deadline: the event is cleared, since one left
    set would end every later wait at once and spin the drain thread to the deadline, and the
    room is asked again, so what is left of the delay is waited under the new cap. A wait that
    ends unwoken is taken as complete, which also keeps a clock a test has frozen from holding
    the run in one wait. Nothing here takes a lock.

    Args:
      delay: The seconds the budget's schedule continues with before the next round.
      longest: The run's longest round so far, in seconds.
      to_deadline: The caller's room and wake.

    Returns:
      The seconds waited, and ``"go"`` when the delay is spent and the next round may be asked
      for, ``"declined"`` when the room is spent, or ``"abandoned"`` when the deadline is gone.

    Raises:
      None.
    """
    wake = to_deadline.wake
    left = delay
    waited = 0.0
    while True:
        room = to_deadline.room(longest)
        if room is None:
            return waited, "abandoned"
        if left <= 0:
            return waited, "go"
        if room <= 0:
            return waited, "declined"
        started = time.monotonic()
        _retry.wait(min(left, room), wake)
        spent = time.monotonic() - started
        waited += spent
        if not wake.is_set():
            return waited, "go"
        wake.clear()
        left -= spent


def _run(
    sink: object,
    deliver: Deliver,
    counters: SinkCounters,
    batch: list[dict[str, object]],
    *,
    sink_retries: object,
    worker_retries: object,
    stop: threading.Event | None,
    decline: Callable[[float], bool] | None,
    resent_into: SinkCounters | None = None,
    further: Callable[[RunContext], bool] | None = None,
    to_deadline: ToDeadline | None = None,
) -> Delivery:
    """Runs the rounds for one batch, resending only what may land, and commits once.

    The batch is copied at entry and only the copy is indexed, so a ``deliver`` that clears or
    extends the list it was given changes nothing here. Round one hands ``deliver`` the batch as
    given; each later round a new list of the events still to send, in their original order.
    Each verdict's indices are mapped back to the copy, and an event with a final outcome is never
    offered again.

    **The budget keeps the 1.x total**: ``(s + 1) * (w + 1)`` rounds, ``s`` the sink's and ``w``
    the worker's ``max_retries``, each an exact ``int`` floored at zero or else zero, run as
    ``w + 1`` cycles of ``s + 1``. The orphan path and the adapter pass ``w`` as zero. Before a
    later round the engine waits: a usable hint from the previous verdict, bounded by the sink's
    ceiling; else :func:`cycle_backoff` at a cycle boundary; else the sinks' backoff, restarting
    each cycle. After the wait the decline predicate is asked with the run's longest round, and a
    ``True`` ends the run. The first round is never declined.

    **Past the budget, a run to the deadline goes on** (SPEC-120). With ``to_deadline``, which
    only the worker's exit drain passes, a run whose budget is spent with events still to send
    does not end: before each further round it computes the delay as above, the schedule simply
    continuing past the budget, and waits it through :func:`_wait_to_deadline`, capped to the
    room the caller's deadline leaves and on the caller's private event rather than ``stop``;
    then it asks the decline predicate as for every round. The run ends when a round is
    declined, when the room is spent (declined), when the caller replaces its deadline by none
    (abandoned), or when nothing is left to send. The budget's own rounds are unchanged, so a
    set ``stop`` still makes their waits zero. Each round from the budget's last on is the run's
    last (:attr:`RunContext.last`), since none is promised a successor. ``Delivery.past_budget``
    and ``Delivery.waited`` report the rounds and the waits past the budget.

    **One further round, for an inline** ``emit`` **only** (SPEC-114 FR-005). When the budget's
    rounds are spent and events are still to send, ``further`` is asked with the run's context;
    a ``True`` grants exactly one more round, run at once, with no wait and no decline, since it
    is work rather than a wait, so it reads no stop signal either. Its offer of an event a send
    may have landed is counted in ``resent`` like any other. Only :func:`emit_via_deliver` passes
    a predicate, :func:`_further_wanted`, which reads what the last round asked for; the worker
    and the orphan path pass none, so their rounds are the budget's. The round before a further
    round is still called the budget's last (:attr:`RunContext.last`), because whether a further
    round follows is decided only after it returns: a sink that holds an event back until the
    last round (``SQSSink`` FIFO) sends it there, as it always has. Only ``NATSSink`` asks for a
    further round, and it reads no ``last``.
    No lock is held while ``deliver``
    runs; the counters' lock is a leaf taken only by the commit.

    **An ``Exception`` from ``deliver``** fails its round's events and is resent only by an
    idempotent sink whose predicate accepts it; an unreadable verdict or ``UNKNOWN`` is resent
    only by an idempotent sink. A ``BaseException`` propagates and nothing is committed.

    **The commit** is one ``Deferral`` on the counters at the end: ``failed_events`` takes every
    event that ended rejected, unresolved, raised or unknown, and ``dropped_events`` the dropped
    ones only when the run settled, since a failed run's drops belong to its catcher. A settled
    run's loss is announced in ``_diag.lost`` lines naming counts and the deciding round, one per
    round that decided a loss, after the commit; then each distinct exception type that escaped
    ``deliver`` gets one ``absorbed`` line, record first, announce second, by type and never by
    text.

    **A resend of an event a send may have landed is counted** (SPEC-095). A round marks such an
    event with :meth:`RunContext.may_have_landed`; the engine remembers, per event, whether the
    last round that carried it marked it, and each time it offers the event again — after the
    wait and the decline check, so a declined round counts nothing — it adds one to the run's
    ``resent``. A round the engine sets aside leaves no mark standing. The count is taken on the
    offer, so a re-offer the sink then refuses unsent, because it was closed during the backoff,
    is counted too. It goes into ``Delivery.resent`` and into ``resent_events`` on a settled run
    and on a failed one alike, since the sends happened either way, with one ``_diag.resent``
    line, written after the count is committed. ``resent_into`` names other counters to commit
    it to, among the counts the run's sink registered and so in one ``Deferral`` with whichever
    share their lock: ``HTTPSink._send`` runs its requests over a throwaway ``SinkCounters`` and
    has its resends committed to its own ``log_foundry_counters`` beside its own ``failed``, so
    ``losses()`` never reads one without the other. A commit that raises reports the resends it
    could not count, as it reports the events.

    **The run's context** (SPEC-073 FR-002) is pushed onto :data:`_RUNS` for the whole run and
    popped in a ``finally``, so a round reads its own :func:`run_context` and a run nested inside
    a round has its own. Each round's number is recorded on it before ``deliver`` is called.
    After the engine's own commit, the counts the sink registered commit through :func:`_commit`
    as the run ended — ``ALWAYS``, ``SETTLED`` for a settled run, ``LAST`` for the final round —
    and then their lines. A ``BaseException`` commits nothing of either.

    **The settled line names every loss no sink line covers, and only those.** A round that
    registers a line the run will write owns the announcement of every loss its verdict decided —
    an event's loss is decided by the last round it was offered to — so the engine names, by
    term, each loss decided in a round that registered none, and leaves the rest to the sink's
    lines. The key is the round, the engine's form of the HTTP round's chunk key, because a line
    carries no event identity to count against: a round that announces some of its losses owns
    the rest. A line registered ``counted_only`` names only events the sink counted, which this
    line never names, and owns nothing (:meth:`RunContext._lined`). An event the round left
    resendable — ``RETRYABLE``, or ``UNKNOWN`` for an idempotent sink — is a loss only because
    the run ended on that round, so only a ``LAST`` or ``SETTLED_LAST`` line the round
    registered for that ending owns it. A round whose verdict the engine set
    aside — one that raised, could not be read, or marked an index its outcome does not fit —
    owns nothing, and what it registered on the run context is discarded (:meth:`RunContext._rewind`),
    as the HTTP round's hook guard discards a faulting hook's: the engine, not the round,
    decided its events' fates, so neither its counts nor its lines describe them. An event the
    sink counted itself (:meth:`RunContext.sink_counted`), and a lost event a refused round
    decided, has its own line and is never in this one; a refused round's drop has none, so it
    is. So a loss its round decided is announced by that round's lines or by this one, never
    both, and a loss decided in a round with no line of its own, or in one the engine set aside,
    is always in this one. Before, any sink line anywhere in the run silenced the whole settled
    line, so a loss returned silently in one round went unannounced beside a line another round
    wrote (invariant 2). **It is one line per round that decided a named loss**, in round order,
    each naming the round its losses were decided in (:func:`_settled_line`): a single line
    naming the run's total rounds said a loss decided in round one was decided after the last
    (invariant 11), and per-round lines keep the one grammar, each count still summing its terms.

    Args:
      sink: The sink, read statically for its idempotence and predicate.
      deliver: The callable to run each round.
      counters: The counters the commit writes.
      batch: The events.
      sink_retries: The sink's ``max_retries`` as read statically.
      worker_retries: The worker's ``max_retries``, or zero/``None`` for one cycle.
      stop: The event every wait of the budget's rounds is cut short by, or ``None`` to sleep.
      decline: Asked before each further round with the run's longest round; True ends the run.
      resent_into: The counters the run's ``resent`` is committed to, when not ``counters``.
      further: Asked once the budget's rounds are spent with events still to send; True grants
        one further round with no wait. ``None`` grants none.
      to_deadline: The caller's room and wake, for a run that goes on past its budget until the
        deadline (SPEC-120); ``None`` for a run whose budget is its end.

    Returns:
      What the run did.

    Raises:
      BaseException: Whatever ``deliver`` raises that is not an ``Exception``, uncommitted.
    """
    events = _snapshot(batch)
    total_events = len(events)
    if not total_events:
        return _SETTLED_EMPTY
    context = RunContext()
    token = _RUNS.set((*_RUNS.get(), context))
    try:
        per_cycle = _count(sink_retries) + 1
        rounds_allowed = per_cycle * (_count(worker_retries) + 1)
        idempotent = _idempotent(sink)
        context._run_sink_resends(idempotent)
        ceiling = _ceiling(sink)
        fate: list[object] = [Outcome.RETRYABLE] * total_events
        final_of = [False] * total_events
        counted_of = [False] * total_events
        reached_of = [False] * total_events
        resent = 0
        refused_in = [0] * total_events
        decided_in = [0] * total_events
        refusals: dict[int, Exception] = {}
        pending = list(range(total_events))
        escaped: list[Exception] = []
        overridden: set[int] = set()
        attempts = 0
        longest = 0.0
        hint: float | None = None
        declined = False
        extended = False
        bare = False
        waited = 0.0
        passed = False

        def escape(exc: Exception) -> list[int]:
            """Fails the round's events as SPEC-072's rule for an escaped exception says.

            Args:
              exc: What ``deliver`` raised, or the ``ValueError`` for marks that do not fit.

            Returns:
              The events still to send: the round's, only for an idempotent sink whose
              predicate accepts ``exc``; otherwise none.

            Raises:
              None.
            """
            if not any(type(seen) is type(exc) for seen in escaped):
                escaped.append(exc)
            overridden.add(attempts)
            predicate = _predicate_of(sink) if idempotent else None
            resend = predicate is not None and is_retryable(predicate, exc)
            for index in pending:
                fate[index] = _RAISED
                final_of[index] = counted_of[index] = reached_of[index] = False
                refused_in[index] = 0
            return pending if resend else []

        while True:
            if attempts:
                if not bare:
                    cycle, position = divmod(attempts, per_cycle)
                    delay = None if hint is None else _retry.clamp_server_delay(hint, ceiling)
                    if delay is None:
                        delay = (
                            cycle_backoff(cycle - 1) if position == 0 else _backoff(position - 1)
                        )
                    if to_deadline is not None and attempts >= rounds_allowed:
                        if not passed and to_deadline.passing is not None:
                            to_deadline.passing()
                        passed = True
                        spent, ending = _wait_to_deadline(delay, longest, to_deadline)
                        waited += spent
                        if ending == "declined":
                            declined = True
                            break
                        if ending == "abandoned":
                            break
                    else:
                        stop = _wait(delay, stop)
                    if decline is not None and decline(longest):
                        declined = True
                        break
                resent += sum(1 for index in pending if reached_of[index])
            bare = False
            offered = batch if not attempts else [events[index] for index in pending]
            n = len(pending)
            attempts += 1
            for index in pending:
                decided_in[index] = attempts
            context._begin(attempts, last=attempts >= rounds_allowed)
            begun = context._mark()
            hint = None
            started = time.monotonic()
            try:
                result = deliver(offered)
            except Exception as exc:
                longest = max(longest, time.monotonic() - started)
                context._rewind(begun)
                pending = escape(exc)
            else:
                longest = max(longest, time.monotonic() - started)
                outcomes = outcomes_of(result, n)
                marks = context._marks()
                read = None if outcomes is None else _read_marks(marks, outcomes)
                if outcomes is None:
                    context._rewind(begun)
                    overridden.add(attempts)
                    for index in pending:
                        fate[index] = _UNREAD
                        final_of[index] = counted_of[index] = reached_of[index] = False
                        refused_in[index] = 0
                    if not idempotent:
                        pending = []
                elif read is None:
                    context._rewind(begun)
                    pending = escape(
                        ValueError(
                            f"{_diag._STR_STR(_diag._STORED_NAME(type(sink)))} marked an index "
                            "whose outcome does not fit its mark"
                        )
                    )
                else:
                    hint = _hint_of(result)
                    if marks.refused is not None:
                        refusals[attempts] = marks.refused
                    still: list[int] = []
                    for at, (index, outcome) in enumerate(zip(pending, outcomes, strict=True)):
                        fate[index] = outcome
                        final_of[index] = at in read[0]
                        counted_of[index] = at in read[1]
                        reached_of[index] = at in read[2]
                        refused_in[index] = attempts if marks.refused is not None else 0
                        if outcome is Outcome.RETRYABLE or (
                            idempotent and outcome is Outcome.UNKNOWN
                        ):
                            still.append(index)
                    pending = still
            if not pending:
                break
            if attempts >= rounds_allowed:
                if to_deadline is not None:
                    continue
                asked = further is not None and further(context)
                if extended or not asked:
                    break
                extended = bare = True
                rounds_allowed += 1
        delivery = _tally(
            fate,
            attempts,
            -(-attempts // per_cycle),
            declined,
            final=final_of,
            refused=refusals.get(attempts),
            raise_on_failure=context._raise_on_failure,
        )
        if resent:
            delivery = replace(delivery, resent=resent)
        if attempts > rounds_allowed or waited:
            delivery = replace(
                delivery, past_budget=max(0, attempts - rounds_allowed), waited=waited
            )
        lost_fates = (Outcome.REJECTED, Outcome.RETRYABLE, Outcome.UNKNOWN, _RAISED, _UNREAD)
        excluded = sum(
            1
            for index in range(total_events)
            if fate[index] in lost_fates
            and (counted_of[index] or (delivery.failed and refused_in[index]))
        )
        refused_lost = (
            0
            if delivery.failed
            else sum(
                1
                for index in range(total_events)
                if fate[index] in lost_fates and refused_in[index]
            )
        )
        unconfirmed = (
            delivery.rejected + delivery.unresolved + delivery.raised + delivery.unknown - excluded
        )
        dropped = 0 if delivery.failed else delivery.dropped
        name = _diag._STR_STR(_diag._STORED_NAME(type(sink)))
        skip = frozenset(refusals) if delivery.failed else frozenset()
        owners, lines = context._committed(settled=not delivery.failed, final=attempts, skip=skip)
        shared = [entry for entry in owners if _shares_lock(entry[0], counters)]
        owners = [entry for entry in owners if not _shares_lock(entry[0], counters)]
        lined, last_lined = context._lined(settled=not delivery.failed, final=attempts)
        lined, last_lined = lined - overridden, last_lined - overridden
        resendable = (Outcome.RETRYABLE, Outcome.UNKNOWN) if idempotent else (Outcome.RETRYABLE,)
        unlined: dict[int, list[object]] = {}
        for index in range(total_events):
            if (
                fate[index] in _NAMED_FATES
                and decided_in[index] not in (last_lined if fate[index] in resendable else lined)
                and not counted_of[index]
                and not (refused_in[index] and fate[index] in lost_fates)
            ):
                unlined.setdefault(decided_in[index], []).append(fate[index])
        general = [_settled_line(decided, unlined[decided], name) for decided in sorted(unlined)]
        refusal_kind = (
            _diag._STR_STR(_diag._STORED_NAME(type(refusals[max(refusals)]))) if refusals else ""
        )
        resend_line = _resend_line(resent, name)
        try:
            with Deferral(counters) as ledger:
                ledger.count("failed_events", unconfirmed)
                ledger.count("dropped_events", dropped)
                if resent_into is None:
                    ledger.count("resent_events", resent)
                    if resend_line is not None:
                        ledger.announce(resend_line)
                for owner, counts in shared:
                    for counter, amount in counts.items():
                        ledger.count_for(owner, counter, amount)
                if not delivery.failed:
                    for line in general:
                        ledger.announce(line)
                if refused_lost:
                    ledger.announce(
                        lambda: _diag.lost(
                            "event",
                            refused_lost,
                            f"refused by {name} after others landed, {refusal_kind}",
                        )
                    )
        except Exception as fault:
            _uncounted(fault, unconfirmed + dropped, "event(s)")
            if resent_into is None and resent:
                _uncounted(fault, resent, "resend(s)")
        resend = None
        if resent_into is not None and resent and resend_line is not None:
            resend = (resent_into, resent, resend_line)
        _commit(owners, lines, resend)
        for one in escaped:
            _diag.absorbed("delivering a batch", one, f"its round's events not confirmed by {name}")
        return delivery
    finally:
        _RUNS.reset(token)
        context._close()


def _resend_line(resent: int, name: str) -> Callable[[], None] | None:
    """Returns the run's one resend line, or ``None`` when it resent nothing (SPEC-095).

    Args:
      resent: The run's resends of events a send may have landed.
      name: The sink's stored class name.

    Returns:
      A callable writing ``log-foundry: resent <n> event(s) …; <name>``, or ``None``.

    Raises:
      None.
    """
    if not resent:
        return None
    return lambda: _diag.resent(resent, name)


def _settled_line(decided: int, fates: Sequence[object], name: str) -> Callable[[], None]:
    """Builds the settled line for the losses one round decided, naming that round's number.

    The round is the one the losses were decided in, not the run's total: a loss a run's first
    round decided reads ``after 1 delivery round(s)`` even when the run went on to a fourth for
    other events, since a line saying four would misstate when it was lost (invariant 11).

    Args:
      decided: The round that decided every loss in ``fates``.
      fates: Their fates, each one of :data:`_NAMED_FATES`.
      name: The sink's stored type name.

    Returns:
      The line, to write after the commit.

    Raises:
      None.
    """
    rejected = sum(1 for one in fates if one is Outcome.REJECTED)
    unresolved = sum(1 for one in fates if one is Outcome.RETRYABLE)
    raised = sum(1 for one in fates if one is _RAISED)
    unknown = sum(1 for one in fates if one is Outcome.UNKNOWN or one is _UNREAD)
    dropped = sum(1 for one in fates if one is Outcome.DROPPED)
    detail = (
        f"rejected {rejected}, unresolved {unresolved}, raised {raised}, unknown {unknown}, "
        f"dropped {dropped} after {decided} delivery round(s) to {name}"
    )
    return lambda: _diag.lost("event", len(fates), detail)


def _tally(
    fate: list[object],
    attempts: int,
    cycles: int,
    declined: bool,
    *,
    final: Sequence[bool] = (),
    refused: Exception | None = None,
    raise_on_failure: Exception | None = None,
) -> Delivery:
    """Counts the final fates of one run and applies the run-failed rule.

    A ``REJECTED`` event marked final (:meth:`RunContext.final_rejections`) is counted in
    ``rejected`` but does not make the run fail, so a batch lost only to final rejections
    settles.

    Args:
      fate: Each event's final fate, by index in the run's copy of the batch.
      attempts: ``deliver`` calls made.
      cycles: Cycles started.
      declined: Whether the run was declined.
      final: Per index, whether its ``REJECTED`` is a final rejection; empty reads as none.
      refused: The refusal marker to record when the run fails.
      raise_on_failure: The registered error to record when the run fails (SPEC-082).

    Returns:
      The run's record.

    Raises:
      None.
    """
    accepted = sum(1 for one in fate if one is Outcome.ACCEPTED)
    rejected = sum(1 for one in fate if one is Outcome.REJECTED)
    final_rejected = sum(
        1
        for index, one in enumerate(fate)
        if one is Outcome.REJECTED and index < len(final) and final[index]
    )
    unresolved = sum(1 for one in fate if one is Outcome.RETRYABLE)
    raised = sum(1 for one in fate if one is _RAISED)
    unknown = sum(1 for one in fate if one is Outcome.UNKNOWN or one is _UNREAD)
    failed = not accepted and bool(rejected - final_rejected + unresolved + raised) and not unknown
    return Delivery(
        attempts=attempts,
        cycles=cycles,
        accepted=accepted,
        rejected=rejected,
        dropped=sum(1 for one in fate if one is Outcome.DROPPED),
        unresolved=unresolved,
        raised=raised,
        unknown=unknown,
        declined=declined,
        skipped=sum(1 for one in fate if one is Outcome.SKIPPED),
        failed=failed,
        refused=refused if failed else None,
        raise_on_failure=raise_on_failure if failed else None,
    )


def run_delivery(
    sink: object,
    batch: list[dict[str, object]],
    *,
    worker_retries: int | None,
    stop: threading.Event | None,
    decline: Callable[[float], bool] | None = None,
    to_deadline: ToDeadline | None = None,
) -> Delivery | None:
    """Delivers a batch through the sink's ``deliver`` when it offers one, else returns ``None``.

    The probe runs once, here, so a swap cannot change the sink between it and the run, and the
    run counts into the counters the offer was decided on. ``None`` tells the caller to use
    ``emit``, unchanged.

    Args:
      sink: The sink, of any type.
      batch: The events.
      worker_retries: The worker's ``max_retries``, or ``None`` on the orphan path.
      stop: The event every wait of the budget's rounds is cut short by.
      decline: The worker's prediction, asked before each further round.
      to_deadline: The worker's room and wake, for an exit batch that goes on past its budget
        until the ``shutdown()`` deadline (SPEC-120); ``None`` everywhere else.

    Returns:
      What the run did, or ``None`` when the sink does not offer ``deliver``.

    Raises:
      BaseException: Whatever ``deliver`` raises that is not an ``Exception``.
    """
    probe = _probe(sink)
    if probe is None:
        return None
    deliver, counters = probe
    return _run(
        sink,
        deliver,
        counters,
        batch,
        sink_retries=_static_value(sink, "max_retries"),
        worker_retries=worker_retries,
        stop=stop,
        decline=decline,
        to_deadline=to_deadline,
    )


def emit_via_deliver(
    sink: object,
    batch: list[dict[str, object]],
    *,
    deliver: Callable[[list[dict[str, object]]], Verdict] | None = None,
) -> None:
    """Runs the engine inline as an engine sink's ``emit``, keeping the 1.x ``emit`` contract.

    What a sink that defines ``deliver`` makes its ``emit``, so a third-party wrapper calling
    ``inner.emit(batch)``, or a subclass overriding ``emit`` and calling ``super().emit(batch)``,
    sees what 1.x showed it: a normal return on a partial outcome, an unreadable verdict or an
    ``UNKNOWN`` event, the sink's own retries spent first, ``dropped`` counted only when the call
    returns, and a raise when the run fails. An empty batch returns first, before any member is
    checked, since ``emit([])`` never raises. ``deliver`` is the given callable, or the class's
    found by the probe's static lookup **without** the ``emit``-override rule (this is the
    ``emit`` an override reaches through ``super()``), where a ``deliver = None`` is passed over
    and the walk goes on: an opt-out means "do not offer", not "do not have". It runs one cycle
    of the sink's own ``max_retries``, waits on the sink's ``log_foundry_stop_signal`` and is
    never declined; to the worker's prediction it is one attempt, as a 1.x ``emit`` is. Since
    SPEC-114 FR-005 the run may take one further round, with no wait, when its last round asked
    for one through the private :meth:`RunContext._want_further`, which only ``NATSSink``'s round
    does: a round that published something and left events ``RETRYABLE``. The worker's and the
    orphan path's runs never take it.

    Args:
      sink: The sink whose ``emit`` this is.
      batch: The events.
      deliver: The ``deliver`` to run, or ``None`` for the static lookup.

    Returns:
      None.

    Raises:
      TypeError: When the sink has no usable ``deliver`` or no ``log_foundry_counters``
        ``SinkCounters``, naming its stored type name and the missing member, so a misspelt
        member is a counted failure rather than events that vanish.
      SinkDeliveryError: When the run failed, naming counts and the sink's type, never a value.
      Exception: The refusal marker of a failed run's last round, by identity (SPEC-074); or,
        with no such refusal, the error a round registered through
        :meth:`RunContext.raise_on_failure`, by identity (SPEC-082).
      BaseException: Whatever ``deliver`` raises that is not an ``Exception``.
    """
    events = _snapshot(batch)
    if not events:
        return
    found: object = deliver if callable(deliver) else None
    if deliver is None:
        try:
            found = _bound_deliver(sink, override_rule=False, skip_none=True)
        except Exception:
            found = None
    if found is None:
        raise TypeError(
            f"{_diag._STR_STR(_diag._STORED_NAME(type(sink)))} reaches emit_via_deliver with no "
            "usable deliver"
        )
    counters = _static_value(sink, "log_foundry_counters")
    if type(counters) is not SinkCounters:
        raise TypeError(
            f"{_diag._STR_STR(_diag._STORED_NAME(type(sink)))} reaches emit_via_deliver with no "
            "log_foundry_counters SinkCounters"
        )
    delivery = _run(
        sink,
        cast("Deliver", found),
        counters,
        events,
        sink_retries=_static_value(sink, "max_retries"),
        worker_retries=0,
        stop=stop_signal_of(sink),
        decline=None,
        further=_further_wanted,
    )
    if delivery.failed:
        if delivery.refused is not None:
            raise delivery.refused
        if delivery.raise_on_failure is not None:
            raise delivery.raise_on_failure
        raise SinkDeliveryError(
            f"delivered none of {len(events)} event(s): rejected {delivery.rejected}, "
            f"unresolved {delivery.unresolved}, raised {delivery.raised} after "
            f"{delivery.attempts} delivery round(s) to "
            f"{_diag._STR_STR(_diag._STORED_NAME(type(sink)))}"
        )
