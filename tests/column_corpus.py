"""SPEC-113 FR-007's hostile-value corpus: the kinds, the column-projecting sinks, their outcomes.

A helper, not collected. The unit suite (``tests/test_column_corpus.py``, ``SQLiteSink``) and the
integration suite (``tests/integration/test_clickhouse.py`` and ``test_postgres.py``) both import
it, so one table says what every column-projecting sink does with one bad value: the event lands,
or it is dropped alone with one count and one line. Each case is one chunk holding a good event,
the bad one and another good one, through a direct ``emit``, so a value that costs more than
itself costs a good event the assertion names.

The roster is derived from the code, never listed by hand: every module under
``src/log_foundry/sinks/`` that binds a module-level ``_COLUMNS``, read by AST. ``ROSTER`` is what
the corpus runs, and ``FLOOR`` the sinks the derived set must hold, so a rename that shrinks the
derived set cannot shrink the guard with it. Serves invariants 2, 7 and 8.
"""

from __future__ import annotations

import ast
import importlib
import json
from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from collections.abc import Iterable
    from pathlib import Path

KINDS: dict[str, object] = {
    "dict": {"a": 1},
    "mixed-list": [1, "a"],
    "ragged-list": [[1], [1, 2]],
    "list-holding-dict": [{"a": 1}],
    "int": 42,
    "int-past-int64": 2**70,
    "bool": True,
    "float": 1.5,
    "nan": float("nan"),
    "lone-surrogate": chr(0xDCFF),
    "surrogate-pair": chr(0xD83D) + chr(0xDE00),
    "text": "abc",
    "numeric-text": "1.5",
}
"""One bad value per kind; the surrogate pair is two code points, never one astral character."""

SURROGATES = frozenset({"lone-surrogate", "surrogate-pair"})
"""The kinds no driver encodes as UTF-8."""

ROSTER = frozenset({"clickhouse", "postgres", "sqlite"})
"""The column-projecting sinks the corpus runs, by module stem under ``sinks/``."""

FLOOR = frozenset({"clickhouse", "postgres", "sqlite"})
"""The sinks the derived set must hold: the three that project columns at SPEC-113."""

NUMERIC_COLUMNS = {"clickhouse": frozenset({"duration_ms"})}
"""Per sink, the projected columns that are not text: ClickHouse's ``Nullable(Float64)``."""


def columns(sink: str) -> tuple[str, ...]:
    """The sink's projected columns, read from its module's ``_COLUMNS``.

    Args:
      sink: The module stem.

    Returns:
      The column names, in the module's order.

    Raises:
      None.
    """
    module = importlib.import_module(f"log_foundry.sinks.{sink}")
    return tuple(module._COLUMNS)


def cases(sink: str) -> list[tuple[str, str]]:
    """Every ``(kind, column)`` the corpus runs on ``sink``.

    Args:
      sink: The module stem.

    Returns:
      The pairs, kinds outer, columns inner.

    Raises:
      None.
    """
    return [(kind, column) for kind in KINDS for column in columns(sink)]


def expected(sink: str, kind: str, column: str) -> str:
    """The outcome the table promises: ``"lands"`` or ``"dropped"``.

    Dropped alone: a surrogate kind in a text column, on every sink, and NaN on ``PostgresSink``,
    whose JSONB refuses it. Everything else lands, a surrogate kind in ``duration_ms`` included,
    which binds as ``None``.

    Args:
      sink: The module stem.
      kind: The kind's name in :data:`KINDS`.
      column: The projected column holding the bad value.

    Returns:
      ``"lands"`` or ``"dropped"``.

    Raises:
      None.
    """
    if kind in SURROGATES and column not in NUMERIC_COLUMNS.get(sink, frozenset()):
        return "dropped"
    if sink == "postgres" and kind == "nan":
        return "dropped"
    return "lands"


def chunk(kind: str, column: str) -> list[dict[str, object]]:
    """A good event, the bad one, and another good one; each carries its ``n`` in the event.

    Args:
      kind: The bad value's kind.
      column: The column it is put in.

    Returns:
      Three events, ``n`` 0, 1 and 2, the second holding the bad value.

    Raises:
      None.
    """
    events: list[dict[str, object]] = []
    for n in range(3):
        event: dict[str, object] = {
            "log_id": f"l{n}",
            "trace_id": "a" * 32,
            "span_id": "b" * 16,
            "timestamp": "2026-11-30T12:00:00+00:00",
            "level": "INFO",
            "function": "good",
            "service": "corpus",
            "status": "ok",
            "duration_ms": 1.0,
            "n": n,
        }
        if n == 1:
            event[column] = KINDS[kind]
        events.append(event)
    return events


def landed_ns(event_texts: Iterable[object]) -> list[int]:
    """The ``n`` of each stored event, read from its event column, sorted.

    Args:
      event_texts: Each row's event column, JSON text or an already-decoded mapping.

    Returns:
      The ``n`` values.

    Raises:
      None.
    """
    ns = []
    for text in event_texts:
        event = text if isinstance(text, dict) else json.loads(str(text))
        ns.append(int(event["n"]))
    return sorted(ns)


def verdict_faults(
    sink: str, kind: str, column: str, ns: list[int], dropped: int, failed: int, lost: list[str]
) -> list[str]:
    """Every way one case's result departs from the table, empty when it matches.

    Args:
      sink: The module stem.
      kind: The bad value's kind.
      column: The column holding it.
      ns: The ``n`` of each stored row (:func:`landed_ns`).
      dropped: ``losses().dropped`` after the case.
      failed: ``losses().failed`` after the case.
      lost: The case's ``lost`` lines on stderr.

    Returns:
      One line per departure.

    Raises:
      None.
    """
    faults = []
    outcome = expected(sink, kind, column)
    want = [0, 1, 2] if outcome == "lands" else [0, 2]
    if ns != want:
        faults.append(f"{sink} {kind} in {column}: rows {ns}, expected {want} ({outcome})")
    want_dropped = 0 if outcome == "lands" else 1
    if (dropped, failed) != (want_dropped, 0):
        faults.append(
            f"{sink} {kind} in {column}: dropped={dropped} failed={failed}, expected "
            f"dropped={want_dropped} failed=0"
        )
    want_lines = 0 if outcome == "lands" else 1
    if len(lost) != want_lines or (lost and "lost 1 " not in lost[0]):
        faults.append(f"{sink} {kind} in {column}: lines {lost}, expected {want_lines}")
    return faults


def derived_roster(root: Path) -> set[str]:
    """Every module under ``root`` that binds a module-level ``_COLUMNS``, by its stem path.

    Read by AST, so nothing is imported, and with ``rglob`` so a sink in a subpackage counts.

    Args:
      root: The ``sinks`` package directory.

    Returns:
      The module paths relative to ``root``, without ``.py``, ``/``-separated.

    Raises:
      SyntaxError: If a module under ``root`` does not parse.
    """
    found: set[str] = set()
    for path in sorted(root.rglob("*.py")):
        tree = ast.parse(path.read_text(encoding="utf-8"))
        for node in tree.body:
            targets = (
                node.targets
                if isinstance(node, ast.Assign)
                else [node.target]
                if isinstance(node, ast.AnnAssign)
                else []
            )
            if any(isinstance(t, ast.Name) and t.id == "_COLUMNS" for t in targets):
                found.add(path.relative_to(root).with_suffix("").as_posix())
    return found


def roster_faults(
    derived: set[str], roster: frozenset[str] = ROSTER, floor: frozenset[str] = FLOOR
) -> list[str]:
    """Every disagreement between the derived set, the corpus's roster and the floor.

    Args:
      derived: :func:`derived_roster`'s answer.
      roster: The sinks the corpus runs.
      floor: The sinks the derived set must hold.

    Returns:
      One line per fault, empty when the three agree.

    Raises:
      None.
    """
    faults = [
        f"{name} binds _COLUMNS and is not in the corpus" for name in sorted(derived - roster)
    ]
    faults += [
        f"{name} is in the corpus but binds no _COLUMNS" for name in sorted(roster - derived)
    ]
    faults += [f"the derived set lacks {name}" for name in sorted(floor - derived)]
    return faults
