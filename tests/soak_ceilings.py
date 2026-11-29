"""SPEC-099's nightly ceilings for the known soak shapes, kept out of the clearing files.

A clearing pull request (FR-006) changes ``tests/soak_known.py`` and ``docs/architecture.md`` only,
so it cannot raise a ceiling here: a shape it has just filed reads :data:`UNMEASURED_CEILING`
until an ordinary reviewed pull request measures it and writes its ceiling below. Each ceiling is
set from its shape's rate in one night of 15,000 items so that a rate that doubles stays under it
and one that triples passes it. The late-write ceiling is derived from the real ``ubuntu-latest``
runner the scheduled nights run on: the pull request's own soak runs met it in 6, 3 and 7 of 300
items, so the most measured rate is 350 a night, doubled 700 stays under 800 and tripled 1,050
passes it. It is loose for macOS (at most about 40 a night) and for the Docker stand-in (about 0.5
a night), which under-measured this shape by about two orders of magnitude and is no longer what
the ceiling rests on. The overrun ceiling (SPEC-109 FR-003) counts soak items whose only gating
failure was a small overrun of calls given no timeout: twelve unburned nights and dispatches of
15,000 items had 1 such item at most, so 2 stays within it and 3 passes it, and it rests most on
the two unburned slow-mode runs, the most starved real conditions measured. Each entry carries
its measurement, the commit it was measured at and "x2 under, x3 over" in a comment on its own
line, which ``test_every_ceiling_names_a_row_and_carries_its_derivation`` holds.
"""

UNMEASURED_CEILING = 3
"""A row ``CEILINGS`` does not name: the night that filed it may recur at a like count, no more."""

CEILINGS: dict[str, int] = {
    "orphan-write-after-close": 800,  # measured 7 per 300 items at most (350 a night) on ubuntu-latest, run 45561346799 attempts 1-3 (6, 3, 7 per 300) at 12d4472a; x2 under, x3 over the most measured rate; loose for macOS and the Docker stand-in
    "starved-instant-call": 2,  # measured 1 item a night at most over twelve unburned 15,000-item runs on ubuntu-latest: night 45975518690 at 35b2f55d had 1, and the six SPEC-109 measurement dispatches of the library and model at 72c5001f, slow-mode run 46279947238 among them, and five other nights and dispatches had 0; x2 under, x3 over the most measured rate
}
"""Each measured ceiling, keyed by a ``KNOWN`` row's name."""


def ceiling_of(name: str) -> int:
    """Returns a known row's nightly ceiling.

    Args:
      name: The row's name.

    Returns:
      Its measured ceiling, or :data:`UNMEASURED_CEILING` when none is written.

    Raises:
      None.
    """
    return CEILINGS.get(name, UNMEASURED_CEILING)
