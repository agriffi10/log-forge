"""SPEC-085's table of cells, its pins and its departures: where cells are red today, and why.

A **cell** is one sink personality, one site its code runs at, one path that first reaches it,
and one script. The table is generated from FR-001's tables, so its size is a derived number
that a test holds to literals. A **pin** names cells that are red at the branch head, the exact
verdict each has, and the open item in ``docs/architecture.md`` §12 that records the defect. A
**departure** (SPEC-121) names cells red at one verdict the design accepts, and its record: a
file and a phrase quoted from it verbatim, which in ``docs/architecture.md`` must sit in §13. A
cell either entry names runs, and is an expected failure only at its entry's verdict, so it fails
the suite the day the red is fixed or a new one appears beside it.

An entry on a one-operation script also **withholds** every longer script that holds that
operation at the same personality, site and path, and every two-operation script holding its
sibling: the same red again, in a form that would cost seconds of waiting per cell. The
one-operation sibling script runs, since it is where a finite timeout spends its budget on a real
wait. Everything withheld is computed from :data:`PINS` and :data:`DEPARTURES` here, so deleting
an entry brings its cells back.

This module imports the standard library only, and is one of the four files a run at an older
commit copies (FR-005).
"""

from __future__ import annotations

from dataclasses import dataclass
from typing import TYPE_CHECKING, Protocol

if TYPE_CHECKING:
    from model_oracles import Verdict

OPERATIONS = ("info", "span", "flush", "flush-none", "shutdown", "shutdown-none", "configure")
"""The seven operations a script is made of, in FR-001's order."""

SCRIPTS: tuple[tuple[str, ...], ...] = tuple((first,) for first in OPERATIONS) + tuple(
    (first, second) for first in OPERATIONS for second in OPERATIONS
)
"""The 7 one-operation and 49 two-operation scripts."""

PATHS = ("orphan", "worker")
"""How a sink is first reached: one ``info()``, or one traced call and a reaching flush."""

CALLING_SITES: tuple[tuple[str, str], ...] = (
    *((site, path) for site in ("setter", "emit", "close", "swap-close") for path in PATHS),
    ("swap-emit", "worker"),
)
"""The nine site and path combinations a ``reentrant`` and a ``forker`` are run at."""

WAITER_STOPS = {
    "emit": ("shutdown", "exit", "child-shutdown", "child-exit"),
    "close": ("shutdown", "exit"),
}
"""The stops a ``waiter``'s wait is cut by, at each site; a child never closes what it inherited."""


@dataclass(frozen=True)
class Cell:
    """One deterministic scenario.

    Attributes:
      personality: ``"reentrant"``, ``"factory"``, ``"waiter"`` or ``"forker"``.
      site: ``"setter"``, ``"emit"``, ``"close"``, ``"swap-close"``, ``"swap-emit"`` or
        ``"factory"``.
      path: ``"orphan"`` or ``"worker"``.
      script: One or two operations; ``("fork",)``; or the ``waiter``'s stop.
    """

    personality: str
    site: str
    path: str
    script: tuple[str, ...]


@dataclass(frozen=True)
class Pin:
    """Cells red at the branch head, the verdict each has, and the open item that records it.

    Attributes:
      name: A short name.
      cells: The pinned cells, each run and strict; empty for a pin held by a reproduction.
      verdict: The exact verdict every pinned cell has.
      item: The bold lead of a bullet under ``### Open`` in ``docs/architecture.md`` §12; an
        item recorded in §13 instead moves its cells to a :class:`Departure`.
      sibling: An operation whose two-operation scripts are withheld with the pinned one: the
        same defect in a form the time oracle cannot see. Its one-operation script runs.
      reproduction: The name of a test function in ``tests/test_model_cells.py`` that holds the
        pin instead of a cell.
    """

    name: str
    cells: tuple[Cell, ...]
    verdict: Verdict
    item: str
    sibling: str | None = None
    reproduction: str | None = None


@dataclass(frozen=True)
class Departure:
    """Cells red at one verdict the design accepts, and the record that accepts it.

    Attributes:
      name: A short name.
      cells: The departing cells, each run and strict.
      verdict: The exact verdict every departing cell has.
      record: A repository-relative path and a phrase quoted from it verbatim; a phrase in
        ``docs/architecture.md`` must sit in its §13, the Known Constraints, never in §12.
      sibling: As a pin's: an operation whose two-operation scripts are withheld with it.
    """

    name: str
    cells: tuple[Cell, ...]
    verdict: Verdict
    record: tuple[str, str]
    sibling: str | None = None


class Hooks(Protocol):
    """What a personality asks at each visit to a site; the cell and the model supply it."""

    def script(self, sink: object, site: str) -> tuple[str, ...] | None:
        """Returns the script to run at this visit, or ``None``; never asked inside a script.

        Args:
          sink: The sink being visited.
          site: The site.

        Returns:
          The script, or ``None``.

        Raises:
          None.
        """

    def new_sink(self) -> object:
        """Returns the sink a script's ``configure`` installs.

        Args:
          None.

        Returns:
          A sink of the same personality that runs no script.

        Raises:
          None.
        """


class PinnedVerdict(Exception):
    """Raised only when a pinned cell's verdict equals its pin's; the strict mark expects it."""


def cells() -> tuple[Cell, ...]:
    """Returns the whole table, generated from FR-001's tables.

    Args:
      None.

    Returns:
      Every cell: 504 ``reentrant``, 112 ``factory``, 9 ``forker`` and 12 ``waiter``.

    Raises:
      None.
    """
    table = [
        Cell("reentrant", site, path, script) for site, path in CALLING_SITES for script in SCRIPTS
    ]
    table += [Cell("factory", "factory", path, script) for path in PATHS for script in SCRIPTS]
    table += [Cell("forker", site, path, ("fork",)) for site, path in CALLING_SITES]
    table += [
        Cell("waiter", site, path, (stop,))
        for site, stops in WAITER_STOPS.items()
        for path in PATHS
        for stop in stops
    ]
    return tuple(table)


def cell_id(cell: Cell) -> str:
    """Returns a cell's test id, ``personality-site-path-script``, a two-operation script joined.

    Args:
      cell: The cell.

    Returns:
      The id.

    Raises:
      None.
    """
    return f"{cell.personality}-{cell.site}-{cell.path}-{'+'.join(cell.script)}"


def _cell(personality: str, site: str, path: str, *script: str) -> Cell:
    """Builds a cell for a pin.

    Args:
      personality: The personality.
      site: The site.
      path: The path.
      *script: The script's operations.

    Returns:
      The cell.

    Raises:
      None.
    """
    return Cell(personality, site, path, script)


PINS: tuple[Pin, ...] = ()
"""The pins, fixed by measurement at the branch head (FR-004).

Empty since SPEC-121, which moved the last, ``fork-mid-swap``, to :data:`DEPARTURES` when its item
was recorded in §13 (Andrew's ruling of 2026-12-01). The mechanism stays for the next red cell.
"""

DEPARTURES: tuple[Departure, ...] = (
    Departure(
        "fork-mid-swap",
        (_cell("forker", "swap-emit", "worker", "fork"),),
        frozenset({"ChildBroken:two-sinks"}),
        (
            "docs/architecture.md",
            (
                "A child forked during a sink change can send its spans and its orphan logs to "
                "different sinks"
            ),
        ),
    ),
)
"""The departures: red cells the design accepts, each held at its exact verdict (SPEC-121)."""


def pin_of(cell: Cell) -> Pin | None:
    """Returns the pin that names a cell, or ``None``.

    Args:
      cell: The cell.

    Returns:
      Its pin.

    Raises:
      None.
    """
    for pin in PINS:
        if cell in pin.cells:
            return pin
    return None


def entry_of(cell: Cell) -> Pin | Departure | None:
    """Returns the pin or departure that names a cell, or ``None``, read at the time of the call.

    Args:
      cell: The cell.

    Returns:
      Its entry.

    Raises:
      None.
    """
    pin = pin_of(cell)
    if pin is not None:
        return pin
    for departure in DEPARTURES:
        if cell in departure.cells:
            return departure
    return None


def withheld(cell: Cell) -> bool:
    """Returns whether an entry withholds a cell, read from the register at the time of the call.

    A cell a pin or a departure names is never withheld. Otherwise a cell is withheld when an
    entry holds a one-operation cell at the same personality, site and path, and the cell's script
    is longer and holds that operation or the entry's sibling. The one-operation sibling script
    runs: it is the one cell at that place whose call with a finite timeout spends its budget on a
    real wait,
    so it is what exercises ``BoundExceeded`` (FR-003).

    Args:
      cell: The cell.

    Returns:
      Whether it is withheld.

    Raises:
      None.
    """
    if entry_of(cell) is not None:
        return False
    place = (cell.personality, cell.site, cell.path)
    entries: tuple[Pin | Departure, ...] = (*PINS, *DEPARTURES)
    for entry in entries:
        for held in entry.cells:
            if len(held.script) != 1 or (held.personality, held.site, held.path) != place:
                continue
            if len(cell.script) > 1 and (
                held.script[0] in cell.script
                or (entry.sibling is not None and entry.sibling in cell.script)
            ):
                return True
    return False


def scheduled() -> tuple[Cell, ...]:
    """Returns the cells that run: every cell no entry withholds.

    Args:
      None.

    Returns:
      The scheduled cells, in table order.

    Raises:
      None.
    """
    return tuple(cell for cell in cells() if not withheld(cell))


def judge(entry: Pin | Departure | None, verdict: Verdict, text: str) -> None:
    """Decides a verdict: a pass, an expected failure at exactly an entry's verdict, or a failure.

    A crash is never an expected failure, whatever a pin or a departure says.

    Args:
      entry: The pin or departure that holds the test, or ``None``.
      verdict: The verdict.
      text: What a failure prints.

    Returns:
      None, when there is no entry and the verdict is empty.

    Raises:
      PinnedVerdict: When the verdict equals the entry's.
      AssertionError: For any other verdict, including a held test that passed.
    """
    crashed = any(signature.startswith("ChildCrashed:") for signature in verdict)
    if entry is None:
        assert not verdict, f"{sorted(verdict)}\n{text}"
        return
    if verdict == entry.verdict and not crashed:
        if isinstance(entry, Departure):
            path, phrase = entry.record
            raise PinnedVerdict(f"{entry.name}: departs as {path} records: {phrase}")
        raise PinnedVerdict(f"{entry.name}: {entry.item}")
    departs = isinstance(entry, Departure)
    if not verdict:
        advice = (
            f"the departure {entry.name!r} no longer shows its verdict: remove the departure and "
            f"strike or revise its record in {entry.record[0]}"
            if isinstance(entry, Departure)
            else f"the pin {entry.name!r} no longer shows its defect: remove the pin and move its "
            "item to Resolved"
        )
        raise AssertionError(f"{advice}\n{text}")
    held = "held by the departure" if departs else "pinned by"
    raise AssertionError(
        f"{held} {entry.name!r} at {sorted(entry.verdict)}, but the verdict is {sorted(verdict)}"
        f"\n{text}"
    )


def settle(cell: Cell, verdict: Verdict, text: str) -> None:
    """Decides a cell's verdict against its pin or departure.

    Args:
      cell: The cell.
      verdict: Its verdict.
      text: What a failure prints.

    Returns:
      None, when the cell is in no entry and passed.

    Raises:
      PinnedVerdict: When the cell is held and its verdict equals its entry's.
      AssertionError: For any other outcome.
    """
    judge(entry_of(cell), verdict, text)
