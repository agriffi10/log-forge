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

A late-write row explained §12's orphan late write until SPEC-116 closed it; the row, its
predicate and its ceiling went with the item, and ``FILED_NIGHTS`` keeps the night filed against
it, which the PR queue still reads.

``FILED_NIGHTS`` is read as text by ``scripts/pr-queue/queue.sh`` on ``refs/pr-queue/main``, so
each entry is one line, four spaces in: ``"<run id>-<attempt>": "<§12 lead>",``.
"""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import TYPE_CHECKING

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


STARVED_INSTANT_CALL = Known(
    "starved-instant-call",
    "Two timing tests fail `test (py3.12)` on a loaded 4-CPU runner",
    "overrun",
)

KNOWN: tuple[Known, ...] = (STARVED_INSTANT_CALL,)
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
