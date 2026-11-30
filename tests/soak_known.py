"""SPEC-099's known soak shapes, each an open item of §12, and the nightly runs filed so far.

This is a **clearing file** (FR-006): a pull request that files a failed scheduled night of the
model soak changes this file and ``docs/architecture.md`` and nothing else. So it holds only the
data such a pull request must write: the ``KNOWN`` rows, each sink-kind row with its predicate
and the overrun row with none (SPEC-109), and ``FILED_NIGHTS``. What matches a run against the
rows lives in ``tests/soak_verdict.py`` and the ceilings in ``tests/soak_ceilings.py``, neither of
which a clearing pull request may touch. Each row's name is its own: ``tests/test_soak_known.py``
holds the names unique, because a name keys its ceiling.

A row names the bold lead of one bullet under ``### Open`` in ``docs/architecture.md`` §12, and a
default-suite test fails once that item leaves ``### Open``, so the spec that resolves an item
removes its row in the same change. A row is added only by the pull request that files its item.
**No row may explain Shape A's record**: a pair of closes at one count whose first take is
``_close_owed``'s with only ``_swap_sink`` arms between the takes is one of three things since
SPEC-108. It is a regression of the swap item SPEC-097 closed, or of SPEC-108's keyed withhold;
or it is the narrowed open item, *A sink change a shutdown withheld still arms the sink it
installs where the marking take did not see the worker retired or its section cedes a kept
sink…*, whose residual and cede cost both record exactly that shape. The record does not carry
whether the marking take saw the worker retired, so it cannot tell these apart, and each stays red
(``tests/test_soak_known.py``'s ``test_no_known_row_explains_shape_a``).

The late-write predicate rests on one fact about the library: every write on a caller's thread
follows that thread's own entry to ``_note_orphan_emit``, which holds while the orphan path's
``api._log`` and the worker's ``worker._emit`` are the only places outside ``sinks/`` that hand a
sink a batch. ``test_every_place_the_library_hands_a_sink_a_batch_is_known`` holds that roster.

It rests on one fact about the soak's record too: a ``Take`` is recorded after the library's take
has removed the sink from the owed record, under the lock every arm is made under (``_install`` in
``tests/test_invariants_model.py``). The orphan path reads that record under no lock, so a ``Take``
recorded before the library's take was called could precede the ``Note`` of a log that still found
the sink owed, and this row then refused the very behaviour its item records. The fix for that was
the record's order and never a wider predicate. With the order as it is, a late writer's ``Note``
after the last take can only be a log whose owed read followed that take, and with no arm after
the take that log neither armed the sink nor found it armed again. That is not this item's race,
so met, it must stay unexplained.
``test_the_soak_records_a_take_once_the_sink_has_left_the_owed_record`` holds the order, and
``test_a_log_that_passed_its_owed_check_inside_the_take_is_recorded_before_it`` forces the log
that lands inside the take.

The order guarantees that one direction and no more. The library can also return a taken sink to
the owed record with no arm (``_CloseRegistry.put_back``, for a take whose close was never handed
off), so a ``Note`` before a take with no arm after it can also be a log whose read followed a
take that was put back. Since SPEC-110 the soak records that as a ``PutBack`` naming the take it
undoes, and the late-write row reads the last take no put-back undid: against that take such a
log's ``Note`` reads true, since it passed its owed check before it. Once a put-back follows the
take that stood, the library still owes the sink a close, which the orphan item says its sink is
not, so the row explains nothing there.

``FILED_NIGHTS`` is read as text by ``scripts/pr-queue/queue.sh`` on ``refs/pr-queue/main``, so
each entry is one line, four spaces in: ``"<run id>-<attempt>": "<§12 lead>",``.
"""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import TYPE_CHECKING

from model_oracles import Arm, Note, PutBack, Take, Write, pair_takes

if TYPE_CHECKING:
    from collections.abc import Callable, Sequence

    from model_oracles import Closes, SinkEvent


@dataclass(frozen=True)
class Known:
    """A soak shape an open item records, so a red soak item of that shape alone is expected.

    Attributes:
      name: A short name, printed in the run's summary and recorded as ``soak_known``.
      item: The bold lead of a bullet under ``### Open`` in ``docs/architecture.md`` §12.
      kind: What it explains: a sink signature kind, ``"repeat"`` or ``"late-write"``, or
        ``"overrun"``, a small overrun of the gating bound, which ``soak_verdict.explain_overrun``
        alone reads (SPEC-109).
      predicate: Whether one sink's events and close record have this shape; ``None`` for the
        overrun kind, whose whole test lives in ``tests/soak_verdict.py``.
    """

    name: str
    item: str
    kind: str
    predicate: Callable[[Sequence[SinkEvent], Closes], bool] | None = field(
        default=None, compare=False
    )


def orphan_late_write(events: Sequence[SinkEvent], closes: Closes) -> bool:
    """Returns whether every write after the sink's last close returned is §12's orphan late write.

    The late writes are the last ``writes - at_return[-1]`` :class:`Write` events: a recorder
    appends a write's event under the same lock that counts it, so the event order is the count
    order. Each must be on a thread not named ``log-foundry-*``, so a worker-path late write is
    never read as the orphan path's (invariant 6); that thread's last :class:`Note` for the sink
    must come before the sink's last :class:`Take` that no :class:`PutBack` undid, where a log
    that passed its owed check before the take has it; and nothing may arm the sink, or put it
    back, after that take. With every take undone, nothing matches (SPEC-110 FR-003).

    The last two clauses read as they do because the soak records a ``Take`` once the library's
    take has returned, after the sink left the owed record and under the lock an arm is made
    under. A log whose owed read came before that made its ``Note`` before the read, so before the
    ``Take``: a ``Note`` after the last take can only be a log whose read followed it, which is
    not this item's race, and is never matched here.

    A match is not the same thing as "passed its owed check before the take", in two ways. A log
    that did pass before the take is not matched when anything armed the sink after it, another
    log included. And a ``Note`` before a take with no arm after it can also be a log whose read
    followed a take the library put back, which arms nothing. The soak records that put-back,
    and :func:`model_oracles.pair_takes` reads it as the undoing of the take it names, so the row
    reads the last take that stood, against which such a log's ``Note`` reads true. A put-back
    after the take that stood refuses: the library still owes the sink a close then, and the
    orphan item's sink is owed nothing. Reading the last take recorded instead of the last that
    stood would change no answer while the refusal is in place, since an undone take after the
    one that stood has its put-back after it too; the row reads the one its clauses mean.

    Args:
      events: One sink's events, in the order recorded.
      closes: The sink's close record.

    Returns:
      Whether the sink has late writes and every one of them has this shape.

    Raises:
      None.
    """
    if not closes.at_return or closes.writes <= closes.at_return[-1]:
        return False
    takes = [index for index, event in enumerate(events) if isinstance(event, Take)]
    writes = [index for index, event in enumerate(events) if isinstance(event, Write)]
    late = closes.writes - closes.at_return[-1]
    if not takes or len(writes) < late:
        return False
    undone = pair_takes(events).undone
    standing = [index for index in takes if index not in undone]
    if not standing:
        return False
    last_take = standing[-1]
    if any(isinstance(event, PutBack) for event in events[last_take + 1 :]):
        return False
    if any(isinstance(event, Arm) for event in events[last_take + 1 :]):
        return False
    for index in writes[-late:]:
        write = events[index]
        assert isinstance(write, Write)
        if write.thread.startswith("log-foundry-"):
            return False
        notes = [
            at
            for at in range(index)
            if isinstance(events[at], Note) and getattr(events[at], "thread", None) == write.thread
        ]
        if not notes or notes[-1] > last_take:
            return False
    return True


ORPHAN_LATE_WRITE = Known(
    "orphan-write-after-close",
    "An orphan log that passed its owed check before a `shutdown()` took its sink writes after "
    "the close, and the sink is owed nothing",
    "late-write",
    orphan_late_write,
)

STARVED_INSTANT_CALL = Known(
    "starved-instant-call",
    "Two timing tests fail `test (py3.12)` on a loaded 4-CPU runner",
    "overrun",
)

KNOWN: tuple[Known, ...] = (ORPHAN_LATE_WRITE, STARVED_INSTANT_CALL)
"""Every known shape. A row whose item has left ``### Open`` fails the default suite."""

FILED_NIGHTS: dict[str, str] = {
    "45975518690-1": "Two timing tests fail `test (py3.12)` on a loaded 4-CPU runner",
    "46248424269-1": "An orphan log that passed its owed check before a `shutdown()` took its sink writes after the close, and the sink is owed nothing",
}
"""Each scheduled night a clearing pull request filed: ``"<run id>-<attempt>"`` to its §12 lead.

One entry a line, four spaces in, the quoted key, a colon, the quoted lead and a comma: the PR
queue reads this file on ``refs/pr-queue/main`` as text, and a night is cleared only by its own
entry (FR-006).
"""
