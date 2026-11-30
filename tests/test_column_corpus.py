"""SPEC-113 FR-007 — the hostile-value corpus's roster, and its run against in-process SQLite.

The roster of column-projecting sinks is derived from the code by AST (``column_corpus``), so a
fourth sink that projects columns fails here until it joins the corpus, and the floor keeps a
rename from shrinking the guard. ``ClickHouseSink`` and ``PostgresSink`` run the same corpus
against the real services in ``tests/integration/``. Serves invariants 2, 7 and 8.
"""

from __future__ import annotations

import json
import shutil
import sqlite3
from pathlib import Path

import pytest

import column_corpus
from log_foundry.sinks.sqlite import SQLiteSink

_SINKS = Path(__file__).resolve().parent.parent / "src" / "log_foundry" / "sinks"


def test_the_corpus_roster_is_the_derived_set() -> None:
    """AC5: every module that binds ``_COLUMNS`` is in the corpus, and nothing else is."""
    derived = column_corpus.derived_roster(_SINKS)
    assert column_corpus.roster_faults(derived) == []
    assert derived == set(column_corpus.ROSTER)


def test_the_derived_set_holds_the_three_sinks() -> None:
    """AC5: the floor, so a rename that drops a sink from the derivation reddens here."""
    assert column_corpus.derived_roster(_SINKS) >= column_corpus.FLOOR
    assert {"clickhouse", "postgres", "sqlite"} == column_corpus.FLOOR


def test_a_planted_columns_module_is_reported(tmp_path: Path) -> None:
    """AC5's mutation as a fixture: a fourth ``_COLUMNS`` module, here or in a subpackage, reddens.

    The derivation runs over a copy of the package with a module planted, so the guard is
    exercised on every run, not only once by hand.
    """
    copy = tmp_path / "sinks"
    shutil.copytree(_SINKS, copy, ignore=shutil.ignore_patterns("__pycache__"))
    (copy / "planted.py").write_text('_COLUMNS = ("a",)\n', encoding="utf-8")
    (copy / "nested").mkdir()
    (copy / "nested" / "deep.py").write_text('_COLUMNS: tuple[str, ...] = ("b",)\n', "utf-8")
    faults = column_corpus.roster_faults(column_corpus.derived_roster(copy))
    assert faults == [
        "nested/deep binds _COLUMNS and is not in the corpus",
        "planted binds _COLUMNS and is not in the corpus",
    ]


def test_a_shrunk_derivation_is_reported_against_the_floor(tmp_path: Path) -> None:
    """AC5: a sink renamed away from ``_COLUMNS`` reddens twice: the roster and the floor."""
    copy = tmp_path / "sinks"
    shutil.copytree(_SINKS, copy, ignore=shutil.ignore_patterns("__pycache__"))
    module = copy / "sqlite.py"
    module.write_text(
        module.read_text(encoding="utf-8").replace("\n_COLUMNS = ", "\n_PROJECTED = "), "utf-8"
    )
    faults = column_corpus.roster_faults(column_corpus.derived_roster(copy))
    assert faults == [
        "sqlite is in the corpus but binds no _COLUMNS",
        "the derived set lacks sqlite",
    ]


def test_the_surrogate_kinds_are_what_their_names_say() -> None:
    """The pair is two code points; one astral character would encode and test nothing."""
    assert [hex(ord(c)) for c in str(column_corpus.KINDS["lone-surrogate"])] == ["0xdcff"]
    assert [hex(ord(c)) for c in str(column_corpus.KINDS["surrogate-pair"])] == [
        "0xd83d",
        "0xde00",
    ]


@pytest.mark.parametrize(("kind", "column"), column_corpus.cases("sqlite"))
def test_sqlite_corpus(kind: str, column: str, capsys: pytest.CaptureFixture[str]) -> None:
    """AC4 on ``SQLiteSink``: the bad event lands or is dropped alone, as the table says."""
    connection = sqlite3.connect(":memory:", check_same_thread=False)
    try:
        sink = SQLiteSink("log_events", connection=connection)
        capsys.readouterr()
        sink.emit(column_corpus.chunk(kind, column))
        rows = connection.execute("SELECT event FROM log_events").fetchall()
        losses = sink.losses()
        dropped, failed = (0, 0) if losses is None else (losses.dropped, losses.failed)
        lost = [line for line in capsys.readouterr().err.splitlines() if "lost" in line]
        ns = column_corpus.landed_ns(json.loads(row[0]) for row in rows)
        faults = column_corpus.verdict_faults("sqlite", kind, column, ns, dropped, failed, lost)
        assert faults == []
    finally:
        connection.close()
