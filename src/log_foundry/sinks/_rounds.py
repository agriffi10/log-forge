"""A converted sink's per-event send counts and its round's loss lines (SPEC-074 FR-001)."""

from __future__ import annotations

from typing import TYPE_CHECKING, NamedTuple, cast

from log_foundry import _diag
from log_foundry.sinks._batch import (
    ABSENT,
    adjudicate_keyed,
    adjudicate_positional,
    describe_count,
    results_rejected,
    usable_results,
)
from log_foundry.sinks._classify import may_have_landed
from log_foundry.sinks._engine import When, run_context
from log_foundry.sinks.verdict import Outcome

if TYPE_CHECKING:
    from collections.abc import Callable, Iterable, Mapping

    from log_foundry.sinks._deferral import _Counted

__all__ = [
    "Called",
    "KeyedReply",
    "Lost",
    "entry_ids",
    "lose_unadjudicated",
    "mark_may_have_landed",
    "mark_sent",
    "raised_line",
    "read_keyed",
    "sends_of",
    "settle_keyed",
    "settle_positional",
    "settle_raised",
    "still_failing_line",
]


def mark_may_have_landed(
    positions: list[int], error: Exception | None, retryable: bool, reached: bool | None = None
) -> None:
    """Marks a raised call's positions as possibly landed, when the engine will resend them.

    Only a ``RETRYABLE`` position may carry the mark (SPEC-095 FR-001), so nothing is marked for
    a call that did not raise or whose raise the sink's predicate refused. ``reached`` is the
    sink's own answer, from where the call raised or from a client that retries inside the call;
    ``None`` asks :func:`~log_foundry.sinks._classify.may_have_landed` of the exception's class.

    Args:
      positions: The call's positions in the round's batch.
      error: What the call raised, or ``None``.
      retryable: Whether the sink's ``_retryable_error`` accepted ``error``.
      reached: Whether the call may have landed, or ``None`` to ask the class.

    Returns:
      None.

    Raises:
      None.
    """
    if error is None or not retryable:
        return
    if reached is None:
        reached = may_have_landed(error)
    if reached:
        run_context().may_have_landed(positions)


def _sends(owner: object) -> dict[int, list[object]]:
    """Returns the run's send counts for ``owner``, keyed by event identity.

    Each value holds the event beside its count, so an identity cannot be reused by another
    object within the run.

    Args:
      owner: The sink whose run notes keep the counts.

    Returns:
      The counts.

    Raises:
      None.
    """
    notes = run_context().notes(owner)
    return cast("dict[int, list[object]]", notes.setdefault("sends", {}))


def mark_sent(owner: object, events: Iterable[dict[str, object]]) -> None:
    """Counts one more call carrying each of these events, for the rest of the run.

    Args:
      owner: The sink making the call.
      events: The events the call carried.

    Returns:
      None.

    Raises:
      None.
    """
    sends = _sends(owner)
    for event in events:
        held = sends.get(id(event))
        if held is None or held[0] is not event:
            sends[id(event)] = [event, 1]
        else:
            held[1] = cast("int", held[1]) + 1


def sends_of(owner: object, event: dict[str, object]) -> int:
    """Returns how many calls of this run have carried ``event``.

    Args:
      owner: The sink.
      event: The event.

    Returns:
      The count, zero for an event not yet sent.

    Raises:
      None.
    """
    held = _sends(owner).get(id(event))
    if held is None or held[0] is not event:
        return 0
    return cast("int", held[1])


class Lost:
    """One round's lost events, announced on the run context one line per group.

    The rule every converted sink follows (SPEC-074 FR-001): a drop is announced ``SETTLED``, a
    ``REJECTED`` or ``UNKNOWN`` event ``ALWAYS``, and a round's ``RETRYABLE`` events in ``LAST``
    lines, each naming an attempt count that is **the number of calls that carried those
    events** (:func:`sends_of`), not the round number. Events are grouped by their rule, a key
    naming their reason, and that count, so events with different counts get separate lines;
    groups are announced in first-seen order. A site passes a ``line`` that calls ``_diag.lost``
    itself, so the detail stays inside a ``_diag`` call ``tests/test_diag.py`` reads.
    """

    __slots__ = ("_groups", "_owner", "_whole")

    def __init__(self, owner: object) -> None:
        """Starts an empty round for ``owner``.

        Args:
          owner: The sink whose send counts the lines read.

        Returns:
          None.

        Raises:
          None.
        """
        self._owner = owner
        self._groups: dict[tuple[When, str, int], list[object]] = {}
        self._whole: dict[tuple[When, str, int], int] = {}

    def add(
        self,
        events: Iterable[dict[str, object]],
        *,
        when: When,
        key: str,
        line: Callable[[int, int], None],
        whole: int = 0,
    ) -> None:
        """Adds events lost for one reason, to be announced with ``line(attempts, count)``.

        ``whole`` is how many more events the line covers when the run fails on this round —
        the run's unencodable events, which ``PostgresSink`` and the Redis sinks count with a
        batch they lose whole, as 1.x did; it goes to the first group these events join.

        Args:
          events: The events.
          when: When the line commits.
          key: Names the reason, so two reasons with one count stay two lines.
          line: Writes the line, given the attempt count and how many events it covers.
          whole: Events the line also covers on a run that fails on this round.

        Returns:
          None.

        Raises:
          None.
        """
        for event in events:
            attempts = sends_of(self._owner, event)
            group = self._groups.get((when, key, attempts))
            if group is None:
                self._groups[(when, key, attempts)] = [line, 1]
                if whole:
                    self._whole[(when, key, attempts)] = whole
                    whole = 0
            else:
                group[1] = cast("int", group[1]) + 1

    def register(self) -> None:
        """Registers each group's line on the run context.

        Args:
          None.

        Returns:
          None.

        Raises:
          None.
        """
        context = run_context()
        for group, (line, count) in self._groups.items():
            when, _, attempts = group
            write = cast("Callable[[int, int], None]", line)
            total = cast("int", count)
            whole = self._whole.get(group, 0)
            context.announce(
                _bound(write, attempts, total),
                when=when,
                failed=_bound(write, attempts, total + whole) if whole else None,
            )
        self._groups.clear()
        self._whole.clear()


def _bound(write: Callable[[int, int], None], attempts: int, total: int) -> Callable[[], None]:
    """Binds a group's line to its attempt count and size, for the run context to call.

    Args:
      write: The site's line, given the attempt count and the event count.
      attempts: The calls that carried the group's events.
      total: How many events the group holds.

    Returns:
      The line as a no-argument callable.

    Raises:
      None.
    """
    return lambda: write(attempts, total)


class Called[T](NamedTuple):
    """What one batch call did: its result, or the exception it raised.

    Attributes:
      result: The reply, read or raw, when the call returned; ``None`` when it raised.
      error: The exception the call raised, or ``None``.
      retryable: Whether the sink's ``_retryable_error`` accepted ``error``.
      reached: The sink's own answer to whether the call may have landed (SPEC-095), or ``None``
        to ask :func:`~log_foundry.sinks._classify.may_have_landed` of ``error``'s class.
    """

    result: T | None
    error: Exception | None = None
    retryable: bool = False
    reached: bool | None = None


class KeyedReply(NamedTuple):
    """What one SQS or SNS batch call's reply said about each entry it carried.

    Attributes:
      outcomes: One per entry, in order; empty when the reply could not be read.
      unread: Whether the reply could not be paired to the entries.
      code: The first sender fault's ``Code``, for its line.
    """

    outcomes: list[Outcome]
    unread: bool = False
    code: object = "unknown"


def read_keyed(
    retryable_entry: Callable[[Mapping[str, object]], bool], ids: list[str], response: object
) -> KeyedReply:
    """Reads a keyed batch reply through the keyed reader and the sink's entry predicate.

    SQS and SNS share it (SPEC-074 FR-002): the reply's ``Failed`` list is paired with the ids
    sent by :func:`~log_foundry.sinks._batch.adjudicate_keyed`, and a reply that is not a
    mapping, or a list the reader refuses, is unread. A failed entry the predicate calls
    permanent — a sender fault — is ``REJECTED``, any other ``RETRYABLE``.

    A reply that names no entry adjudicates none of them (SPEC-093 FR-003, Andrew's decision A
    of 2026-11-15): one carrying neither ``Failed`` nor ``Successful`` is unread. A
    ``Successful`` list is read with the same discipline as ``Failed``; an entry it names is
    ``ACCEPTED``, one named in neither list is ``UNKNOWN``, and one named in both, or a
    ``Successful`` list the reader refuses, makes the whole reply unread. A reply with a
    ``Failed`` list and no ``Successful`` reads as 1.x did: an entry it does not name is
    ``ACCEPTED``, since that is the field the 1.x reader trusts and decision A does not name it.

    Args:
      retryable_entry: The sink's ``_retryable_entry``.
      ids: The entry ids sent, in order.
      response: The client's reply, of any shape.

    Returns:
      The reply per entry.

    Raises:
      None. A ``BaseException`` from the predicate or the reply still propagates.
    """
    try:
        reply = cast("dict[str, object]", response)
        if "Failed" not in reply and "Successful" not in reply:
            return KeyedReply([], unread=True)
        failed = reply.get("Failed", [])
        read = adjudicate_keyed(ids, failed, key="Id")
        if read.unadjudicated:
            return KeyedReply([], unread=True)
        named: list[object] = [None] * len(ids)
        if "Successful" in reply:
            landed = adjudicate_keyed(ids, reply["Successful"], key="Id")
            if landed.unadjudicated:
                return KeyedReply([], unread=True)
            named = list(landed.failed)
        outcomes: list[Outcome] = []
        code: object = "unknown"
        found = False
        for entry, success in zip(read.failed, named, strict=True):
            if entry is not None and success is not None:
                return KeyedReply([], unread=True)
            if entry is None:
                listed = success is not None or "Successful" not in reply
                outcomes.append(Outcome.ACCEPTED if listed else Outcome.UNKNOWN)
            elif retryable_entry(entry):
                outcomes.append(Outcome.RETRYABLE)
            else:
                outcomes.append(Outcome.REJECTED)
                if not found:
                    code = entry.get("Code", "unknown")
                    found = True
    except Exception:
        return KeyedReply([], unread=True)
    return KeyedReply(outcomes, code=code)


def entry_ids(owner: object, events: list[dict[str, object]]) -> list[str]:
    """Returns each event's batch entry ``Id``: kept across the run's rounds, distinct per call.

    A first send numbers a call's entries ``"0"``, ``"1"``, … as 1.x did, and a resend in a later
    round carries the id the entry was first sent with, as 1.x's loop resent its entries — unless
    another entry of the same call already holds it, when the smallest free number is taken and
    kept. Kept in the run's notes by event identity, one id per occurrence.

    Args:
      owner: The sink.
      events: The call's events, in order.

    Returns:
      One id per event.

    Raises:
      None.
    """
    store = cast(
        "dict[int, tuple[dict[str, object], list[str]]]",
        run_context().notes(owner).setdefault("ids", {}),
    )
    used: set[str] = set()
    seen: dict[int, int] = {}
    ids: list[str] = []
    for position, event in enumerate(events):
        held = store.get(id(event))
        if held is None or held[0] is not event:
            held = (event, [])
            store[id(event)] = held
        occurrence = seen.get(id(event), 0)
        seen[id(event)] = occurrence + 1
        if occurrence < len(held[1]) and held[1][occurrence] not in used:
            chosen = held[1][occurrence]
        else:
            free = position
            while str(free) in used:
                free += 1
            chosen = str(free)
            if occurrence < len(held[1]):
                held[1][occurrence] = chosen
            else:
                held[1].append(chosen)
        used.add(chosen)
        ids.append(chosen)
    return ids


def settle_keyed(
    owner: object,
    *,
    positions: list[int],
    carried: list[dict[str, object]],
    error: Exception | None,
    retryable: bool,
    reply: KeyedReply | None,
    call: str,
    name: str,
    fates: list[Outcome],
    final: list[int],
    lost: Lost,
) -> list[int]:
    """Sets one SQS or SNS call's outcomes and registers its lines; both sinks share it.

    A raise makes the call's entries ``RETRYABLE`` (a ``LAST`` line) or ``REJECTED`` (an
    ``ALWAYS`` line) as ``_retryable_error`` answered, the line SPEC-070's ``<Class>, N
    attempt(s), <Type>``; an unread reply makes them ``UNKNOWN`` with one line ending ``may have
    landed, not retried``, never resent by a shipped sink's run, so ``ALWAYS``, or ``LAST`` in a
    run whose sink declares itself idempotent and so resends them (``RunContext.resends_unknown``,
    asked of the run rather than ``owner``, since a delegate forwarding ``deliver`` decides the
    resend); otherwise each entry takes its reply's outcome, a sender fault marked a final
    rejection with 1.x's ``rejected as invalid (first code: …); not retried`` line, an entry the
    reply named in neither list ``UNKNOWN`` with one ``named neither success nor failure`` line,
    and an entry still failing a ``LAST`` line ``still failing after N attempt(s); abandoned``.
    Every ``UNKNOWN`` entry is also counted on ``dropped_unadjudicated`` (SPEC-093 FR-003), a
    sub-count of ``failed`` on these two sinks, since ``failed`` is the engine's
    ``failed_events``. Every line names ``name``, the sink's own class name as 1.x wrote it, so a
    subclass's lines read as 1.x's did.

    **A retried raise is marked as possibly landed** (SPEC-095 FR-002): botocore retries a call
    inside the client, so a raise can follow an attempt that landed, and every raise an AWS
    sink's call makes is counted as one that may have landed. An entry the reply names as failed
    is not marked: the reply is the service's word on the attempt it answers.

    Args:
      owner: The sink, whose send counts the lines read.
      positions: Each carried entry's position in the round's batch.
      carried: The carried events, in the same order.
      error: What the call raised, or ``None``.
      retryable: Whether ``_retryable_error`` accepted ``error``.
      reply: The reply per entry, or ``None`` when the call raised.
      call: The API's name, for the unread line.
      name: The class name the lines carry: the shipped sink's, never a subclass's.
      fates: The round's outcomes, updated in place.
      final: The round's final rejections, extended in place.
      lost: The round's lost events.

    Returns:
      The positions the reply accepted.

    Raises:
      None.
    """
    context = run_context()
    if error is not None:
        settle_raised(
            lost,
            positions,
            carried,
            fates,
            error,
            retryable,
            unit="message",
            name=name,
            reached=True,
        )
        return []
    if reply is None or reply.unread:
        for position in positions:
            fates[position] = Outcome.UNKNOWN
        unread = len(positions)
        lose_unadjudicated(
            owner,
            unread,
            lambda: _diag.lost(
                "message",
                unread,
                f"{name} could not adjudicate a {call} reply ({unread} entry(ies) sent); may "
                "have landed, not retried",
            ),
        )
        return []
    accepted: list[int] = []
    faults = 0
    unnamed = 0
    retrying: list[dict[str, object]] = []
    for position, event, outcome in zip(positions, carried, reply.outcomes, strict=True):
        fates[position] = outcome
        if outcome is Outcome.ACCEPTED:
            accepted.append(position)
        elif outcome is Outcome.UNKNOWN:
            unnamed += 1
        elif outcome is Outcome.REJECTED:
            faults += 1
            final.append(position)
        else:
            retrying.append(event)
    if unnamed:
        lose_unadjudicated(
            owner,
            unnamed,
            lambda: _diag.lost(
                "message",
                unnamed,
                f"{name}, a {call} reply named neither success nor failure for {unnamed} "
                "entry(ies); may have landed, not retried",
            ),
        )
    if faults:
        code = reply.code
        context.announce(
            lambda: _diag.lost(
                "message", faults, f"{name}, rejected as invalid (first code: {code}); not retried"
            ),
            when=When.ALWAYS,
        )
    lost.add(retrying, when=When.LAST, key="entry", line=still_failing_line("message", name))
    return accepted


def settle_positional(
    owner: object,
    *,
    positions: list[int],
    carried: list[dict[str, object]],
    records: list[dict[str, object]],
    error: Exception | None,
    retryable: bool,
    response: object,
    call: str,
    name: str,
    count_key: str,
    results_key: str,
    fates: list[Outcome],
    lost: Lost,
    coded_may_land: bool = False,
) -> None:
    """Sets one Kinesis or Firehose call's outcomes and registers its lines; both share it.

    A raise is settled as :func:`settle_keyed` settles one. A reply goes whole to
    :func:`~log_foundry.sinks._batch.adjudicate_positional` with its failed count, as before
    (SPEC-070 FR-003): a record it codes as failed is ``RETRYABLE`` — the entry predicate of both
    services answers every coded record retryable — the rest ``ACCEPTED``; a reply it cannot
    adjudicate, one that is not a mapping, one that carries neither a failed count nor a
    per-record array (``absent``, SPEC-093 FR-003), or one whose per-record array is a list with
    no entries (``empty``, SPEC-113 FR-004, whatever count stands beside it), makes the call's
    records ``UNKNOWN``, never
    resent, counted on ``dropped_unadjudicated`` with 1.x's line, so the sub-count keeps its
    meaning and ``.failed`` keeps excluding it. Both are ``ALWAYS``, or ``LAST`` in a run that
    resends an ``UNKNOWN``, as :func:`settle_keyed`'s unread line is.

    A retried raise is marked as possibly landed, as :func:`settle_keyed` marks one (SPEC-095).
    A coded record is marked only with ``coded_may_land``: Firehose's two codes are the ones
    after which AWS says the write might have completed, while a Kinesis code refuses the record.

    Args:
      owner: The sink, whose send counts the lines read.
      positions: Each carried record's position in the round's batch.
      carried: The carried events, in the same order.
      records: The request entries sent, in the same order.
      error: What the call raised, or ``None``.
      retryable: Whether ``_retryable_error`` accepted ``error``.
      response: The client's reply, when the call returned.
      call: The API's name, for the unadjudicated line.
      name: The class name the lines carry: the shipped sink's, never a subclass's.
      count_key: The reply's failed-count field.
      results_key: The reply's per-record field.
      fates: The round's outcomes, updated in place.
      lost: The round's lost events.
      coded_may_land: Whether a record the reply codes as failed may have landed.

    Returns:
      None.

    Raises:
      None.
    """
    context = run_context()
    if error is not None:
        settle_raised(
            lost,
            positions,
            carried,
            fates,
            error,
            retryable,
            unit="record",
            name=name,
            reached=True,
        )
        return
    try:
        reply = cast("dict[str, object]", response)
        failed_count = reply.get(count_key, ABSENT)
        raw = reply.get(results_key)
    except Exception:
        failed_count, raw = ABSENT, object()
    results = usable_results(raw)
    rejected = results_rejected(raw)
    empty = _diag.is_a(raw, list) and not list.__len__(raw)
    verdict = adjudicate_positional(
        records,
        results,
        failed_count=failed_count,
        rejected=rejected,
        absent=raw is None,
        empty=empty,
    )
    if verdict.unadjudicated:
        coded = sum(1 for result in results if result.get("ErrorCode"))
        returned = (
            "an unreadable result array" if rejected else f"{len(results)} result(s) returned"
        )
        sent = len(records)
        unadjudicated = verdict.unadjudicated
        described = describe_count(failed_count)
        for position in positions:
            fates[position] = Outcome.UNKNOWN
        lose_unadjudicated(
            owner,
            unadjudicated,
            lambda: _diag.lost(
                "record",
                unadjudicated,
                f"{name} could not adjudicate a {call} response ({sent} record(s) sent, "
                f"{returned}, {coded} coded, {described}); abandoned, not retried",
            ),
        )
        return
    retry = {id(record) for record in verdict.retry}
    retrying: list[dict[str, object]] = []
    coded_positions: list[int] = []
    for position, event, record in zip(positions, carried, records, strict=True):
        if id(record) in retry:
            fates[position] = Outcome.RETRYABLE
            retrying.append(event)
            coded_positions.append(position)
        else:
            fates[position] = Outcome.ACCEPTED
    if coded_may_land and coded_positions:
        context.may_have_landed(coded_positions)
    lost.add(retrying, when=When.LAST, key="entry", line=still_failing_line("record", name))


def settle_raised(
    lost: Lost,
    positions: list[int],
    carried: list[dict[str, object]],
    fates: list[Outcome],
    error: Exception,
    retryable: bool,
    *,
    unit: str,
    name: str,
    reached: bool | None = None,
    mark: bool = True,
    kind: str | None = None,
    suffix: str = "",
    whole: int = 0,
) -> None:
    """Settles a batch call that raised: its events' outcomes, their mark and their line.

    The one home of the settlement nine sites wrote by hand (SPEC-106 FR-001). Each carried
    position becomes ``RETRYABLE`` when the sink's predicate accepted the raise and ``REJECTED``
    otherwise; the positions are marked as possibly landed (:func:`mark_may_have_landed`); and
    the carried events join ``lost`` under ``When.LAST`` for a retryable raise, which a later
    round may still fix, and ``When.ALWAYS`` for any other, with the line :func:`raised_line`
    builds. The three steps write to three separate stores and none reads another's.

    It does nothing else. It builds no :class:`Lost`, calls no ``register()`` and counts
    nothing, so a site that builds its own ``Lost``, registers it, or counts a batch it lost
    whole on ``failed_events`` keeps doing that around this call.

    ``reached`` defaults to ``None``, the default of :func:`mark_may_have_landed` and of
    :attr:`Called.reached`, which asks the exception's class. A site that says nothing therefore
    gets the answer the class gives and does not mark every raise by omission; a site whose
    client retries inside the call passes ``True``, and one that knows where the call raised
    passes its own answer.

    ``mark=False`` is for a sink that never marks: ``MongoDBSink``, whose resend carries the
    ``_id`` the first send stamped. It says the sink makes no mark at all. ``reached=False``
    would skip the same call while claiming something else, that the request never left.

    The grouping key is ``raised <kind><suffix>``. A ``Lost`` groups by its rule, this key and
    the attempt count, and the prefix keeps an exception class named ``entry`` or ``held`` apart
    from the ``entry`` and ``held`` groups that share a ``Lost`` with a raise in
    :func:`settle_keyed`. Two raises of different types in one round stay two lines, and two of
    one type are one line with their summed count. The key is never written anywhere.

    Args:
      lost: The round's lost events, which the caller builds and registers.
      positions: The call's positions in the round's batch.
      carried: The events the call carried, in the same order.
      fates: The round's outcomes, updated in place.
      error: What the call raised.
      retryable: Whether the sink's ``_retryable_error`` accepted ``error``.
      unit: What the line's count counts: ``row``, ``message``, ``event``.
      name: The class name the line carries.
      reached: Whether the call may have landed, or ``None`` to ask ``error``'s class.
      mark: Whether the sink marks a raise at all; ``False`` skips the mark whatever
        ``reached`` holds.
      kind: What the line names in place of ``error``'s type name, such as a type with its
        errno; ``None`` names the type.
      suffix: Anything 1.x appended to the line, which also keeps its group apart.
      whole: Events the line also covers on a run that fails on this round (:meth:`Lost.add`).

    Returns:
      None.

    Raises:
      None.
    """
    outcome = Outcome.RETRYABLE if retryable else Outcome.REJECTED
    for position in positions:
        fates[position] = outcome
    if mark:
        mark_may_have_landed(positions, error, retryable, reached)
    if kind is None:
        kind = _diag.type_name(error)
    lost.add(
        carried,
        when=When.LAST if retryable else When.ALWAYS,
        key=f"raised {kind}{suffix}",
        line=raised_line(unit, name, kind, suffix),
        whole=whole,
    )


def lose_unadjudicated(owner: object, count: int, line: Callable[[], None]) -> None:
    """Counts a reply nobody could adjudicate on ``dropped_unadjudicated`` and announces it.

    The one home of the three statements four sites wrote by hand (SPEC-106 FR-002). The events
    are ``UNKNOWN``, which a shipped sink's run never resends, so the count and the line commit
    ``When.ALWAYS``; a run whose sink declares itself idempotent resends them, so there both
    commit ``When.LAST``, once, and only when the events ended the run unadjudicated. The run is
    asked (``RunContext.resends_unknown``) rather than ``owner``'s class, since a delegate
    forwarding ``deliver`` decides the resend. A count of zero moves no counter and the line is
    still announced.

    The line arrives whole, as a callable, and is not formatted here. The engine calls it after
    the run's counts are committed; formatting it in the round would move a fault in formatting
    into the round, where the engine reads it as a round that raised and counts differently. It
    also keeps each site's detail inside the ``_diag`` call ``tests/test_diag.py`` reads.

    The counter's name is a literal here and never a parameter: ``tests/test_deferral.py``
    refuses a run-context count whose counter it cannot read.

    Args:
      owner: The sink whose ``dropped_unadjudicated`` takes the count.
      count: How many events the reply left unadjudicated.
      line: The site's whole line, a ``lambda`` around its own ``_diag.lost`` call.

    Returns:
      None.

    Raises:
      None.
    """
    context = run_context()
    when = When.LAST if context.resends_unknown(owner) else When.ALWAYS
    context.count(cast("_Counted", owner), "dropped_unadjudicated", count, when=when)
    context.announce(line, when=when)


def raised_line(unit: str, name: str, kind: str, suffix: str = "") -> Callable[[int, int], None]:
    """Returns the arc's one line for an exception, ``<Class>, N attempt(s), <Type>``.

    SPEC-070's form, which SPEC-073 also writes; ``N`` is the calls that carried the events
    (:class:`Lost`).

    Args:
      unit: What the count counts: ``row``, ``message``, ``event``.
      name: The sink's class name.
      kind: The exception's type name, never its text (invariant 11).
      suffix: Anything 1.x appended, such as Postgres's borrowed-connection note.

    Returns:
      The line, given the attempt count and the event count.

    Raises:
      None.
    """
    return lambda attempts, count: _diag.lost(
        unit, count, f"{name}, {attempts} attempt(s), {kind}{suffix}"
    )


def still_failing_line(unit: str, name: str) -> Callable[[int, int], None]:
    """Returns the line for entries a reply left failing when the rounds ran out.

    ``<Class>, still failing after N attempt(s); abandoned``, where ``N`` is the calls that
    carried the entries (:class:`Lost`). :func:`settle_keyed` and :func:`settle_positional` both
    pass it to their ``entry`` group (SPEC-106 FR-003), and the text is formatted only when the
    line is called, as :func:`raised_line`'s is.

    Args:
      unit: What the count counts: ``message`` or ``record``.
      name: The sink's class name.

    Returns:
      The line, given the attempt count and the entry count.

    Raises:
      None.
    """
    return lambda attempts, count: _diag.lost(
        unit, count, f"{name}, still failing after {attempts} attempt(s); abandoned"
    )
