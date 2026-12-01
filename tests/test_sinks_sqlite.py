"""SPEC-008 — SQLiteSink: schema-ensure, batch insert, column projection, connection ownership.

Most tests inject an in-memory ``sqlite3`` connection so nothing touches disk; the owned-connection
path uses a real file under ``tmp_path`` to prove commit + close on the connection the sink opens.
"""

from __future__ import annotations

import json
import sqlite3
from typing import TYPE_CHECKING

import pytest

from log_foundry.sinks.base import Sink
from log_foundry.sinks.sqlite import SQLiteSink

if TYPE_CHECKING:
    from collections.abc import Iterator

_ALL_COLUMNS = ("log_id", "trace_id", "span_id", "timestamp", "level", "function", "event")


def make_event(**overrides: object) -> dict[str, object]:
    """A representative built event; override individual keys per test."""
    event: dict[str, object] = {
        "log_id": "l1",
        "trace_id": "t1",
        "span_id": "s1",
        "timestamp": "2026-07-11T00:00:00.000Z",
        "level": "INFO",
        "function": "fn",
        "message": "m",
        "fields": {},
    }
    event.update(overrides)
    return event


@pytest.fixture
def conn() -> Iterator[sqlite3.Connection]:
    """An in-memory connection closed at teardown, which removes a leak rather than a crash.

    A ``sqlite3.Connection`` left unclosed is closed by its finalizer instead, in whichever
    process collects it — and on macOS a forked child that inherits one segfaults there:
    ``connection_close`` reaches ``sqlite3_log``, which reaches ``os_log``, which is not
    fork-safe. Nine connections leaked from this module were what crashed ``test_fork_lifecycle``
    under a rotating set of test names, whenever ``--dist worksteal`` put the two modules in one
    worker in that order: measured at 7 of 8 for
    ``pytest -n 0 tests/test_sinks_sqlite.py tests/test_fork_lifecycle.py`` before this fixture
    and 0 of 10 after. ``architecture.md`` section 13 carries the mechanism.

    **This fixture is the hygiene half and not the guard.** What makes the crash impossible is
    that every fork site in the suite collects in the parent first — ``run_in_child`` in
    ``test_fork_lifecycle`` states why. A ``ResourceWarning``-based gate was built here instead
    and rejected: the ``unclosed database`` warning does not exist before Python 3.13, so it
    covered one leg of a two-leg CI matrix, and under the suite's own ``-n 12`` an unraisable
    raised in a worker's teardown never reaches the session's exit code.
    """
    connection = sqlite3.connect(":memory:")
    try:
        yield connection
    finally:
        connection.close()


# --- FR-003: schema + insert ------------------------------------------------------------


def test_is_a_sink(conn: sqlite3.Connection) -> None:
    assert isinstance(SQLiteSink("ignored", connection=conn), Sink)


def test_creates_table_with_expected_columns(conn: sqlite3.Connection) -> None:
    SQLiteSink("ignored", connection=conn)
    columns = {row[1] for row in conn.execute("PRAGMA table_info(log_events)")}
    assert set(_ALL_COLUMNS) <= columns


def test_schema_creation_is_idempotent(conn: sqlite3.Connection) -> None:
    SQLiteSink("ignored", connection=conn)
    SQLiteSink("ignored", connection=conn)  # second ensure must not raise
    tables = conn.execute(
        "SELECT name FROM sqlite_master WHERE type='table' AND name='log_events'"
    ).fetchall()
    assert len(tables) == 1


def test_emit_inserts_every_event_and_projects_columns(conn: sqlite3.Connection) -> None:
    sink = SQLiteSink("ignored", connection=conn)
    sink.emit([make_event(log_id="a", level="INFO"), make_event(log_id="b", level="ERROR")])
    rows = conn.execute("SELECT log_id, level, event FROM log_events ORDER BY id").fetchall()
    assert [(r[0], r[1]) for r in rows] == [("a", "INFO"), ("b", "ERROR")]
    # The event column round-trips the whole event as JSON.
    assert json.loads(rows[0][2])["log_id"] == "a"


def test_missing_keys_become_null(conn: sqlite3.Connection) -> None:
    sink = SQLiteSink("ignored", connection=conn)
    sink.emit([{"message": "hi"}])  # no identity/level/function keys
    row = conn.execute(
        "SELECT log_id, trace_id, span_id, timestamp, level, function, event FROM log_events"
    ).fetchone()
    assert row[:6] == (None, None, None, None, None, None)
    assert json.loads(row[6]) == {"message": "hi"}


def test_custom_table_name(conn: sqlite3.Connection) -> None:
    sink = SQLiteSink("ignored", connection=conn, table="events_2")
    sink.emit([make_event(log_id="x")])
    assert conn.execute("SELECT log_id FROM events_2").fetchone()[0] == "x"


def test_invalid_table_name_raises() -> None:
    with pytest.raises(ValueError):
        SQLiteSink(":memory:", table="log; DROP TABLE x")


# --- FR-003: create_table flag ----------------------------------------------------------


def test_create_table_false_runs_no_ddl_and_errors_at_insert(conn: sqlite3.Connection) -> None:
    sink = SQLiteSink("ignored", connection=conn, create_table=False)
    # No table was created…
    assert conn.execute("SELECT name FROM sqlite_master WHERE type='table'").fetchall() == []
    # …so the insert surfaces a normal sqlite error rather than silently creating one.
    with pytest.raises(sqlite3.OperationalError):
        sink.emit([make_event()])


def test_create_table_false_uses_caller_provisioned_table(conn: sqlite3.Connection) -> None:
    conn.execute(
        "CREATE TABLE log_events (id INTEGER PRIMARY KEY AUTOINCREMENT, "
        "log_id TEXT, trace_id TEXT, span_id TEXT, timestamp TEXT, level TEXT, "
        "function TEXT, event TEXT NOT NULL)"
    )
    sink = SQLiteSink("ignored", connection=conn, create_table=False)
    sink.emit([make_event(log_id="x")])
    assert conn.execute("SELECT log_id FROM log_events").fetchone()[0] == "x"


# --- FR-003: connection ownership + close ----------------------------------------------


def test_close_commits_injected_connection_but_does_not_close_it(conn: sqlite3.Connection) -> None:
    sink = SQLiteSink("ignored", connection=conn)
    sink.emit([make_event(log_id="x")])
    sink.close()
    # Still usable → the injected connection was not closed; the row is committed.
    assert conn.execute("SELECT COUNT(*) FROM log_events").fetchone()[0] == 1
    sink.close()  # idempotent


def test_close_closes_the_owned_connection_and_commits(tmp_path) -> None:
    database = str(tmp_path / "log.db")
    sink = SQLiteSink(database)
    sink.emit([make_event(log_id="x")])
    sink.close()
    # The owned connection is closed…
    with pytest.raises(sqlite3.ProgrammingError):
        sink._conn.execute("SELECT 1")
    # …and the data was committed to the file (readable via a fresh connection).
    verify = sqlite3.connect(database)
    assert verify.execute("SELECT log_id FROM log_events").fetchone()[0] == "x"
    verify.close()
    sink.close()  # idempotent, even though the owned connection is already closed


# -- SPEC-055 FR-001 AC-4: the surrogate that cost the batch no longer reaches the column --------


def test_a_lone_surrogate_in_the_span_name_no_longer_costs_the_batch() -> None:
    """The audit's reproduction: `lost 3 event(s); batch abandoned after 4 emit attempts`.

    The worker inserts from its own thread, so the connection is opened `check_same_thread=False`;
    the module's `conn` fixture would fail every insert for an unrelated reason.
    """
    import os

    import log_foundry as lf

    bad = os.fsdecode(b"file-\xff.txt")
    connection = sqlite3.connect(":memory:", check_same_thread=False)
    try:
        sink = SQLiteSink("ignored", connection=connection)
        lf.configure(sink=sink)

        @lf.trace(name=bad)
        def work() -> None:
            lf.info(bad, path=bad)

        work()
        assert lf.flush(timeout=10)
        assert lf.health().failed_batches == 0
        rows = connection.execute("SELECT function, event FROM log_events").fetchall()
        assert len(rows) == 3
        assert {row[0] for row in rows} == {"file-�.txt"}
        payloads = [json.loads(row[1]) for row in rows]
        logged = next(p for p in payloads if p["message"] not in ("span.start", "span.end"))
        assert logged["message"] == "file-�.txt"
        assert logged["fields"]["path"] == "file-�.txt"
        assert all(p["truncated"] is True for p in payloads)
    finally:
        lf.shutdown()
        connection.close()


# --- SPEC-113 FR-003: every connection mode writes a batch all-or-nothing ---------------------


_MODES: dict[str, dict[str, object]] = {
    "legacy": {},
    "isolation-none": {"isolation_level": None},
    "autocommit-true": {"autocommit": True},
    "autocommit-false": {"autocommit": False},
}
"""The four ways a caller can open the connection it hands the sink (Python 3.12+)."""


def _checked(mode: str) -> sqlite3.Connection:
    """A connection in ``mode`` holding a caller-provisioned table that refuses ``function='bad'``."""
    connection = sqlite3.connect(":memory:", check_same_thread=False, **_MODES[mode])  # type: ignore[call-overload]
    connection.execute(
        "CREATE TABLE log_events (id INTEGER PRIMARY KEY AUTOINCREMENT, "
        "log_id TEXT, trace_id TEXT, span_id TEXT, timestamp TEXT, level TEXT, "
        "function TEXT CHECK (function IS NULL OR function <> 'bad'), event TEXT NOT NULL)"
    )
    connection.commit()
    return connection


def _through_the_worker(sink: SQLiteSink, batch: list[dict[str, object]]) -> bool:
    """One batch through a real worker, four attempts; whether ``flush()`` was truthy."""
    from log_foundry.worker import Worker

    worker = Worker(sink, batch_size=len(batch), max_retries=3)
    try:
        worker.submit(batch)
        delivered = bool(worker.flush(timeout=30.0))
    finally:
        worker.stop()
    return delivered


def _refused_run(mode: str) -> tuple[int, object, bool]:
    """27 events, one refused by the table's ``CHECK``: the rows left, ``losses()``, ``flush()``."""
    connection = _checked(mode)
    try:
        sink = SQLiteSink("log_events", connection=connection, create_table=False)
        batch = [make_event(log_id=f"l{i}", function="bad" if i == 13 else "fn") for i in range(27)]
        delivered = _through_the_worker(sink, batch)
        if connection.in_transaction and mode != "autocommit-false":
            raise AssertionError(f"{mode} left a transaction open")
        (rows,) = connection.execute("SELECT count(*) FROM log_events").fetchone()
        return rows, sink.losses(), delivered
    finally:
        connection.close()


@pytest.mark.parametrize("mode", sorted(_MODES))
def test_every_connection_mode_writes_nothing_when_a_check_refuses_a_row(
    mode: str, capsys: pytest.CaptureFixture[str]
) -> None:
    """SPEC-113 FR-003 AC5 (Q7): one refused row costs the batch in every mode, as in the default.

    Before, ``isolation_level=None`` and ``autocommit=True`` committed each row as it went, so the
    rows before the refused one landed on every one of the worker's four attempts: 72 rows, 18
    events four times each, with the same ``failed`` as the default.
    """
    capsys.readouterr()
    legacy = _refused_run("legacy")
    legacy_err = capsys.readouterr().err.splitlines()
    rows, losses, delivered = _refused_run(mode)
    assert rows == 0
    assert legacy[0] == 0
    assert (rows, losses, delivered) == legacy
    assert capsys.readouterr().err.splitlines() == legacy_err


@pytest.mark.parametrize("mode", sorted(_MODES))
def test_every_connection_mode_commits_a_clean_batch(mode: str) -> None:
    """SPEC-113 FR-003 AC5: every row lands, and only ``autocommit=False`` stays in a transaction."""
    connection = _checked(mode)
    try:
        sink = SQLiteSink("log_events", connection=connection, create_table=False)
        sink.emit([make_event(log_id=f"l{i}") for i in range(5)])
        assert connection.in_transaction is (mode == "autocommit-false")
        (rows,) = connection.execute("SELECT count(*) FROM log_events").fetchone()
        assert rows == 5
    finally:
        connection.close()


def test_a_transaction_the_caller_left_open_is_written_through_with_connection() -> None:
    """SPEC-113 FR-003 AC6: an open transaction takes ``with connection``, as before.

    ``BEGIN`` inside it would raise "cannot start a transaction within a transaction".
    """
    connection = _checked("legacy")
    try:
        connection.execute("BEGIN")
        assert connection.in_transaction
        sink = SQLiteSink("log_events", connection=connection, create_table=False)
        sink.emit([make_event(log_id="open")])
        assert not connection.in_transaction, "``with connection`` committed it"
        assert connection.execute("SELECT log_id FROM log_events").fetchall() == [("open",)]
    finally:
        connection.close()


def test_a_transaction_sqlite_already_rolled_back_is_not_rolled_back_again(
    capsys: pytest.CaptureFixture[str],
) -> None:
    """SPEC-113 FR-003: ``ROLLBACK`` runs only while a transaction is open.

    ``UNIQUE ON CONFLICT ROLLBACK`` makes SQLite end the transaction itself when the second row
    collides, so ``in_transaction`` is already false when the sink's handler runs. A ``ROLLBACK``
    then would raise "cannot rollback - no transaction is active" and write a false absorbed line.
    """
    connection = sqlite3.connect(":memory:", check_same_thread=False, isolation_level=None)
    try:
        connection.execute(
            "CREATE TABLE log_events (id INTEGER PRIMARY KEY AUTOINCREMENT, "
            "log_id TEXT UNIQUE ON CONFLICT ROLLBACK, trace_id TEXT, span_id TEXT, timestamp TEXT, "
            "level TEXT, function TEXT, event TEXT NOT NULL)"
        )
        sink = SQLiteSink("log_events", connection=connection, create_table=False)
        with pytest.raises(sqlite3.IntegrityError):
            sink.emit([{"log_id": "a"}, {"log_id": "a"}])
        assert not connection.in_transaction
        assert connection.execute("SELECT count(*) FROM log_events").fetchone() == (0,)
        err = capsys.readouterr().err
        assert "lost 2 event(s); SQLiteSink, IntegrityError" in err
        assert "absorbed a failure while SQLiteSink.rollback" not in err
    finally:
        connection.close()


class _ModeProxy:
    """A connection proxy whose ``in_transaction`` is anything but a plain ``bool``."""

    def __init__(self, real: sqlite3.Connection, mode: str) -> None:
        self.real = real
        self.mode = mode
        self.statements: list[str] = []
        self.entered = 0

    @property
    def in_transaction(self) -> object:
        if self.mode == "raises":
            raise RuntimeError("in_transaction")
        return 0 if self.mode == "zero" else None

    def execute(self, sql: str, params: object = ()) -> object:
        self.statements.append(sql)
        return self.real.execute(sql, params)  # type: ignore[arg-type]

    def executemany(self, sql: str, rows: object) -> object:
        return self.real.executemany(sql, rows)  # type: ignore[arg-type]

    def __enter__(self) -> object:
        self.entered += 1
        return self.real.__enter__()

    def __exit__(self, *exc: object) -> object:
        return self.real.__exit__(*exc)  # type: ignore[arg-type]


@pytest.mark.parametrize("mode", ["zero", "none", "raises"])
def test_only_an_exact_false_in_transaction_takes_the_begin_path(mode: str) -> None:
    """SPEC-113 FR-003: ``0``, ``None`` or a raising read is not ``False``; ``with conn`` is used.

    A caller's proxy that answers anything but the exact ``False`` keeps 1.x's ``with
    connection`` path, and the sink issues no ``BEGIN`` on it.
    """
    connection = _checked("legacy")
    try:
        sink = SQLiteSink("log_events", connection=connection, create_table=False)
        proxy = _ModeProxy(connection, mode)
        sink._conn = proxy
        sink.emit([make_event(log_id="p")])
        assert proxy.entered == 1, "written through ``with connection``"
        assert "BEGIN" not in proxy.statements
        assert connection.execute("SELECT log_id FROM log_events").fetchall() == [("p",)]
    finally:
        connection.close()


def test_a_failed_rollback_is_absorbed_and_the_insert_error_propagates(
    capsys: pytest.CaptureFixture[str],
) -> None:
    """SPEC-113 FR-003: a ``ROLLBACK`` that raises is announced; the caller sees the insert's error."""

    class Proxy:
        def __init__(self, real: sqlite3.Connection) -> None:
            self.real = real

        @property
        def in_transaction(self) -> bool:
            return self.real.in_transaction

        def execute(self, sql: str, params: object = ()) -> object:
            if sql == "ROLLBACK":
                raise sqlite3.OperationalError("disk I/O error")
            return self.real.execute(sql, params)  # type: ignore[arg-type]

        def executemany(self, sql: str, rows: object) -> object:
            raise sqlite3.IntegrityError("CHECK constraint failed")

    connection = _checked("isolation-none")
    try:
        sink = SQLiteSink("log_events", connection=connection, create_table=False)
        sink._conn = Proxy(connection)
        with pytest.raises(Exception) as info:
            sink.emit([make_event()])
        raised = info.value.__cause__ if info.value.__cause__ is not None else info.value
        assert type(raised) is sqlite3.IntegrityError, "the insert's error, not the rollback's"
        err = capsys.readouterr().err
        assert "log-foundry: absorbed a failure while SQLiteSink.rollback (OperationalError)" in err
        assert "lost 1 event(s); SQLiteSink, IntegrityError" in err
    finally:
        connection.close()


def test_an_autocommit_connection_inside_the_callers_begin_writes_the_batch_in_a_savepoint(
    capsys: pytest.CaptureFixture[str],
) -> None:
    """SPEC-113 FR-003 (second diff review): ``autocommit=True`` inside the caller's ``BEGIN``.

    ``in_transaction`` is true, and ``with conn`` neither commits nor rolls back under
    ``autocommit=True``, so the batch kept the rows before the refused one and each of the worker's
    retries wrote them again: (52, 13) rows measured. A savepoint now undoes the batch alone; the
    caller's own row and its open transaction are as the caller left them.
    """
    connection = _checked("autocommit-true")
    try:
        connection.execute("BEGIN")
        connection.execute(
            "INSERT INTO log_events (log_id, function, event) VALUES ('caller', 'mine', '{}')"
        )
        sink = SQLiteSink("log_events", connection=connection, create_table=False)
        batch = [make_event(log_id=f"l{i}", function="bad" if i == 13 else "fn") for i in range(27)]
        assert not _through_the_worker(sink, batch)
        assert connection.in_transaction, "the caller's transaction is still the caller's"
        rows = connection.execute("SELECT log_id FROM log_events").fetchall()
        assert rows == [("caller",)], "no row of the batch, and the caller's own row kept"
        assert "absorbed" not in capsys.readouterr().err
        sink.emit([make_event(log_id="clean")])
        assert connection.in_transaction
        assert connection.execute("SELECT count(*) FROM log_events").fetchone() == (2,)
        connection.execute("COMMIT")
        assert connection.execute("SELECT count(*) FROM log_events").fetchone() == (2,)
    finally:
        connection.close()


@pytest.mark.parametrize(
    ("level", "begin"),
    [("EXCLUSIVE", "BEGIN EXCLUSIVE"), ("IMMEDIATE", "BEGIN IMMEDIATE"), (None, "BEGIN")],
    ids=["exclusive", "immediate", "none"],
)
def test_the_begin_carries_the_connections_lock_mode(level: str | None, begin: str) -> None:
    """SPEC-113 FR-003 (second diff review): ``with conn`` honoured the lock mode; so does BEGIN."""
    connection = sqlite3.connect(":memory:", check_same_thread=False, isolation_level=level)
    try:
        connection.execute(
            "CREATE TABLE log_events (id INTEGER PRIMARY KEY AUTOINCREMENT, log_id TEXT, "
            "trace_id TEXT, span_id TEXT, timestamp TEXT, level TEXT, function TEXT, "
            "event TEXT NOT NULL)"
        )
        statements: list[str] = []
        connection.set_trace_callback(statements.append)
        SQLiteSink("log_events", connection=connection, create_table=False).emit([make_event()])
        assert [s for s in statements if s.startswith("BEGIN")] == [begin]
    finally:
        connection.close()
