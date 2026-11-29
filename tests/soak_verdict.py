"""SPEC-099's reading of a red soak run against the known shapes; not a clearing file.

``tests/soak_known.py`` holds the rows a clearing pull request writes; the code that decides
whether a run's findings are all known lives here, outside the clearing files, so a clearing pull
request cannot widen what reads as known through this machinery (FR-002). The findings are
judged by the soak's own two rules, ``model_oracles.check_unowed_repeat`` and
``check_late_write``, so the soak item and this reading can never disagree about what was found.

SPEC-109 adds a second reading, of the gating bound and nothing else: :func:`explain_overrun`
reads a soak item's calls over their bound as the known overrun shape when every one of them was
given no timeout and returned within ``EPSILON + OVERRUN_LIMIT``. The budget, the size and the
quantifier live here, so a clearing pull request can change only the item an overrun row names,
never what reads as an overrun. Every other gating assertion is never read as known.
"""

from __future__ import annotations

from typing import TYPE_CHECKING

from model_oracles import EPSILON, CloseBroken, check_late_write, check_unowed_repeat
from soak_known import KNOWN, Known

if TYPE_CHECKING:
    from collections.abc import Sequence

    from model_oracles import Call, Closes, SinkEvent

KNOWN_PREFIX = "known soak finding:"
"""How a known soak item's reason starts; the nightly report's floor reads it."""

KINDS = ("repeat", "late-write")
"""The sink signature kinds a row may explain; no other is ever explained, ``untaken`` above all.

``untaken`` is a close with no take to discharge, a wiring failure of the soak itself, and a row
in the clearing file claiming to explain it would excuse a broken record. So is
``unpaired-put-back`` (SPEC-110), a put-back that names no pending take, or more than one: the
record then cannot say which take was undone. It is a wiring failure of the soak, or a close the
take's owner did not make, such as a caller's wrapper closing its own member, which uses up the
pending take before the library's correct put-back of it; no night meets that today, because the
concurrent forms hand the library no caller's wrapper (``model_oracles.pair_takes``). Either way
no row may excuse it. The kinds are held here, outside the clearing file, so a clearing pull
request cannot widen them. A row of the
:data:`OVERRUN` kind explains no sink signature either: it is read by :func:`explain_overrun`
alone, over the calls a soak item found over their bound (SPEC-109).
"""

OVERRUN = "overrun"
"""The kind of a row that explains a small overrun of the gating bound (SPEC-109 FR-002).

It is read only by :func:`explain_overrun` and never by :func:`explain`, and it is not in
:data:`KINDS`, so an overrun row explains no sink signature.
"""

OVERRUN_LIMIT = 0.5
"""Seconds past the bound, ``EPSILON``, that a call given no timeout may run and still read known.

SPEC-109 FR-001. ``EPSILON`` itself is unchanged in every check of the model test, and this is
not ``EPSILON``: it is read only after the bound has already failed a soak item, to decide whether
that failure is the known starved-call shape. It changes only by revising SPEC-109.

The derivation. On the real ``ubuntu-latest`` runner unburned, the one overrun ever measured went
0.029 s past the bound (night 45975518690). Under artificial load beyond any real night, two
dispatches put calls at most 0.439 s and 0.880 s past it. The shortest stall the library can add
to a call given no timeout is the 2.0 s closer grace, which lands at least 1.0 s past the bound;
so no limit under 1.0 s excuses it, and 0.5 s keeps a gap of 0.5 s below it. On a runner that
starves harder, an item between 0.5 s and about 0.9 s past the bound fails outright, and so does
the night, which is what a surge of starved calls is meant to do.
"""


def signatures_of(events: Sequence[SinkEvent], closes: Closes) -> list[str]:
    """Returns one sink's soak signatures, from both of the soak's rules.

    Args:
      events: The sink's events, in the order recorded.
      closes: The sink's close record.

    Returns:
      Every ``CloseBroken:<kind>@<count>`` either rule raised, repeat rule first; for
      ``unpaired-put-back`` the part after ``@`` is an event index, not a count.

    Raises:
      None.
    """
    found: list[str] = []
    try:
        check_unowed_repeat(events)
    except CloseBroken as exc:
        found.extend(exc.signatures)
    try:
        check_late_write(closes)
    except CloseBroken as exc:
        found.extend(exc.signatures)
    return found


def explain(
    signatures: Sequence[str],
    events: Sequence[SinkEvent],
    closes: Closes,
    known: Sequence[Known] = KNOWN,
) -> list[Known]:
    """Returns the known shape behind each of one sink's signatures, or ``[]`` if any is new.

    A signature is explained by the first row of its kind whose predicate holds for the sink. Only
    rows of a kind in :data:`KINDS` are read, so neither ``untaken`` nor ``unpaired-put-back`` is
    ever explained, whatever row a clearing pull request plants, and an overrun row is never read
    here. A sink-kind row with no
    predicate explains nothing, rather than raising ``TypeError`` on the call (SPEC-109 FR-002).

    Args:
      signatures: The sink's ``CloseBroken:<kind>@<count>`` signatures, ``<count>`` being an
        event index for ``unpaired-put-back``.
      events: Its events.
      closes: Its close record.
      known: The rows to read against; the live ``KNOWN`` unless a test plants another.

    Returns:
      The shapes, each once, or an empty list when any signature has none.

    Raises:
      None.
    """
    found: list[Known] = []
    for signature in signatures:
        kind = signature.removeprefix("CloseBroken:").split("@", 1)[0]
        shape = next(
            (
                row
                for row in known
                if row.kind in KINDS
                and row.kind == kind
                and row.predicate is not None
                and row.predicate(events, closes)
            ),
            None,
        )
        if shape is None:
            return []
        if shape not in found:
            found.append(shape)
    return found


def explain_run(
    sinks: Sequence[tuple[Sequence[SinkEvent], Closes]], known: Sequence[Known] = KNOWN
) -> list[Known]:
    """Returns the known shapes behind a red soak run, or ``[]`` if any sink's finding is new.

    Args:
      sinks: Each sink's events and close record, as the soak judged them.
      known: The rows to read against; the live ``KNOWN`` unless a test plants another.

    Returns:
      The shapes, each once, or an empty list when the run found nothing or any sink found
      something with no known shape, so one known sink beside an unknown one is never known.

    Raises:
      None.
    """
    found: list[Known] = []
    for events, closes in sinks:
        signatures = signatures_of(events, closes)
        if not signatures:
            continue
        shapes = explain(signatures, events, closes, known)
        if not shapes:
            return []
        found.extend(shape for shape in shapes if shape not in found)
    return found


def reason(known: Sequence[Known]) -> str:
    """Returns the one-line reason a known red soak item reports.

    Args:
      known: The shapes; a repeated one is named once.

    Returns:
      ``known soak finding: <name> (§12: <item>)``, joined by ``; `` for each shape.

    Raises:
      None.
    """
    unique: list[Known] = []
    for shape in known:
        if shape not in unique:
            unique.append(shape)
    return f"{KNOWN_PREFIX} " + "; ".join(f"{k.name} (§12: {k.item})" for k in unique)


def explain_overrun(over_bound: Sequence[Call], known: Sequence[Known] = KNOWN) -> Known | None:
    """Returns the first overrun row when every over-bound call is a small overrun of no timeout.

    SPEC-109 FR-002. ``over_bound`` is every call a soak item found over its bound, in ledger
    order. The shape holds only when there is at least one, and every one was given no timeout
    (budget ``0.0``, which ``check_call`` raises as ``Stalled``) and returned within
    ``EPSILON + OVERRUN_LIMIT`` of entering, inclusive. Elapsed time is the call's own time here:
    the soak records no sink intervals, since a passive recorder waits on nothing. A call with a
    budget fails at any size, because no measured starvation put one more than 0.3 s past its
    budget. The row is found by its kind alone and its predicate is never read, so nothing a
    clearing pull request writes can change what reads as an overrun.

    Args:
      over_bound: The calls over their bound, in ledger order.
      known: The rows to read against; the live ``KNOWN`` unless a test passes another.

    Returns:
      The first row of kind :data:`OVERRUN`, or ``None`` when the shape does not hold or no such
      row exists.

    Raises:
      None.
    """
    if not over_bound:
        return None
    if not all(
        call.budget == 0.0 and call.ended - call.began <= EPSILON + OVERRUN_LIMIT
        for call in over_bound
    ):
        return None
    return next((row for row in known if row.kind == OVERRUN), None)
