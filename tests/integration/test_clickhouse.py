"""SPEC-041 FR-001 — ClickHouseSink against a real ClickHouse.

SPEC-113 FR-007 adds the typed-column rule: a value a ``Nullable(String)`` or ``Nullable(Float64)``
column refuses is bound as the rule says, so it costs only itself, and the hostile-value corpus
(``tests/column_corpus.py``) runs against the real server.
"""

from __future__ import annotations

import json
import uuid
from typing import TYPE_CHECKING

import clickhouse_connect
import pytest

import column_corpus
from log_foundry.sinks.clickhouse import ClickHouseSink

if TYPE_CHECKING:
    from collections.abc import Iterator

    from integration.conftest import Endpoint


def test_a_batch_lands_as_rows(services_are_up: dict[str, Endpoint]) -> None:
    endpoint = services_are_up["clickhouse"]
    table = f"lf_{uuid.uuid4().hex[:8]}"
    sink = ClickHouseSink(table, dsn=f"http://{endpoint.url_host}", create_table=True)
    sink.emit(
        [
            {"timestamp": "2026-08-30T12:00:00+00:00", "level": "INFO", "function": "f", "n": n}
            for n in range(5)
        ]
    )
    sink.close()
    client = clickhouse_connect.get_client(host=endpoint.host, port=endpoint.port)
    assert client.query(f"SELECT count() FROM {table}").result_rows == [(5,)]
    client.command(f"DROP TABLE {table}")


@pytest.fixture
def table(services_are_up: dict[str, Endpoint]) -> Iterator[tuple[str, Endpoint]]:
    """A fresh table name on the real server, dropped after the test.

    Args:
      services_are_up: The endpoints.

    Yields:
      The table's name and the ClickHouse endpoint.

    Raises:
      None.
    """
    endpoint = services_are_up["clickhouse"]
    name = f"lf_{uuid.uuid4().hex[:12]}"
    yield name, endpoint
    client = clickhouse_connect.get_client(host=endpoint.host, port=endpoint.port)
    client.command(f"DROP TABLE IF EXISTS {name}")


def _sink(name: str, endpoint: Endpoint) -> ClickHouseSink:
    return ClickHouseSink(name, dsn=f"http://{endpoint.url_host}", create_table=True, max_retries=0)


def _rows(name: str, endpoint: Endpoint, columns: str) -> list[tuple[object, ...]]:
    client = clickhouse_connect.get_client(host=endpoint.host, port=endpoint.port)
    return list(client.query(f"SELECT {columns} FROM {name}").result_rows)


def test_a_bad_value_in_a_typed_column_costs_only_itself(
    table: tuple[str, Endpoint], capsys: pytest.CaptureFixture[str]
) -> None:
    """SPEC-113 FR-007 AC2: a ``dict`` in ``function`` and ``'abc'`` in ``duration_ms`` land.

    Before, either one failed the chunk's one ``insert`` and every event in it was counted in
    ``failed``. Now the ``String`` column holds the dict's JSON text and the ``Float64`` column
    ``NULL``, and nothing is counted or announced.
    """
    name, endpoint = table
    sink = _sink(name, endpoint)
    events = [
        {"function": "good", "duration_ms": 1.5, "n": n}
        if n != 2
        else {"function": {"x": 1}, "duration_ms": "abc", "n": n}
        for n in range(4)
    ]
    sink.emit(events)
    losses = sink.losses()
    sink.close()
    rows = _rows(name, endpoint, "function, duration_ms, event")
    by_n = {json.loads(str(event))["n"]: (function, duration) for function, duration, event in rows}
    assert sorted(by_n) == [0, 1, 2, 3]
    assert by_n[2] == ('{"x": 1}', None)
    assert by_n[0] == ("good", 1.5)
    assert losses is None or (losses.dropped, losses.failed) == (0, 0)
    assert [line for line in capsys.readouterr().err.splitlines() if "lost" in line] == []


def test_a_lone_surrogate_in_a_string_column_drops_only_its_event(
    table: tuple[str, Endpoint], capsys: pytest.CaptureFixture[str]
) -> None:
    """SPEC-113 FR-007 AC3: ``dropped`` is 1 with one line, and the chunk's other events land."""
    name, endpoint = table
    sink = _sink(name, endpoint)
    sink.emit([{"function": chr(0xDCFF) if n == 1 else "good", "n": n} for n in range(3)])
    losses = sink.losses()
    sink.close()
    ns = sorted(json.loads(str(event))["n"] for (event,) in _rows(name, endpoint, "event"))
    assert ns == [0, 2]
    assert losses is not None and (losses.dropped, losses.failed) == (1, 0)
    lost = [line for line in capsys.readouterr().err.splitlines() if "lost" in line]
    assert len(lost) == 1 and "lost 1 event(s)" in lost[0]


@pytest.mark.parametrize(("kind", "column"), column_corpus.cases("clickhouse"))
def test_clickhouse_corpus(
    kind: str, column: str, table: tuple[str, Endpoint], capsys: pytest.CaptureFixture[str]
) -> None:
    """SPEC-113 FR-007 AC4 on ``ClickHouseSink``: each kind lands or drops alone, per the table."""
    name, endpoint = table
    sink = _sink(name, endpoint)
    capsys.readouterr()
    sink.emit(column_corpus.chunk(kind, column))
    losses = sink.losses()
    sink.close()
    dropped, failed = (0, 0) if losses is None else (losses.dropped, losses.failed)
    lost = [line for line in capsys.readouterr().err.splitlines() if "lost" in line]
    ns = column_corpus.landed_ns(event for (event,) in _rows(name, endpoint, "event"))
    faults = column_corpus.verdict_faults("clickhouse", kind, column, ns, dropped, failed, lost)
    assert faults == []
