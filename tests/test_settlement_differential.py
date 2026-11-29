"""SPEC-106 FR-005: what every settlement site did at ``a03c1fa9``, recorded before it moved.

SPEC-106 gives three settlements the shipped sinks wrote by hand one function each, and promises
that nothing a caller can observe changes. The suite beside this file was edited by nobody, but a
test read beside the code it checks agrees with that code, so this file was written first, against
the unmodified tree, and committed alone. Each case drives one site through the real sink and the
real engine and compares everything the run left behind with a literal written here from that
run: every stderr line in order, the run's ``Delivery``, the sink's ``SinkCounters``, its
``losses()`` and its own ``dropped_unadjudicated`` where it has one.

**No expectation is computed.** Every line in :data:`EXPECTED` is a whole string and every count
a number, pasted from the recording run; nothing is built from a template or from the case's
parameters. The file imports nothing from ``log_foundry.sinks._rounds``, so it cannot derive an
expectation from a helper it checks, and it says so about itself below.

**The literals hold on macOS and on CI's Linux**, by four rules:

1. An exception is built from its own class, never from ``OSError(number, ...)``: Linux turns
   ``OSError(111, ...)`` into a ``ConnectionRefusedError`` and macOS leaves it an ``OSError``. A
   subclass built by name keeps its name everywhere.
2. An errno that reaches a line is a literal integer handed to the constructor, never a name from
   the ``errno`` module, whose numbers differ between the two systems.
3. No case sets ``State.down`` on a socket rig, because ``sink_rigs._Socket`` raises
   ``OSError(111, ...)`` there. A case sets ``State.error`` or replaces ``State.call``.
4. The error the socket's predicate refuses is a ``ValueError``, since the transport's permanent
   errnos are platform numbers.

Every sink is built with ``max_retries=0`` and run through ``_engine._run`` with one sink retry,
the pattern of ``tests/test_resend_marks.py::run_once``, so a two-round case's ``attempts`` shows
the second round happened and a zero ``resent`` is the mark's doing. The only driver class any
case raises is a stand-in installed by ``driver_standins``, so a case reads the same whether or
not the real driver is installed. Serves invariants 2, 7 and 11.
"""

from __future__ import annotations

import ast
import threading
from dataclasses import dataclass
from pathlib import Path
from typing import TYPE_CHECKING, Any

import pytest

import driver_standins as standins
import log_foundry.sinks._socket as socket_mod
import sink_rigs
from log_foundry.sinks import _engine
from log_foundry.sinks._engine import Delivery
from log_foundry.sinks.base import SinkLosses
from log_foundry.sinks.elasticsearch import ElasticsearchSink
from log_foundry.sinks.firehose import FirehoseSink
from log_foundry.sinks.honeycomb import HoneycombSink
from log_foundry.sinks.kinesis import KinesisSink
from log_foundry.sinks.otlp import OTLPSink
from log_foundry.sinks.sns import SNSSink
from log_foundry.sinks.sqs import SQSSink
from log_foundry.sinks.syslog import SyslogSink
from test_http_rounds import Scripted
from test_sinks_http import FakeResponse

if TYPE_CHECKING:
    from collections.abc import Callable


@dataclass(frozen=True)
class Observed:
    """Everything one run left behind that a caller can read.

    Attributes:
      lines: Every stderr line the run wrote, whole and in order, with none filtered out.
      delivery: The run's ``Delivery``.
      counters: The sink's ``dropped_events``, ``failed_events`` and ``resent_events``.
      losses: What the sink's ``losses()`` reports.
      unadjudicated: The sink's own ``dropped_unadjudicated``, or ``None`` where it has none.
    """

    lines: tuple[str, ...]
    delivery: Delivery
    counters: tuple[int, int, int]
    losses: SinkLosses
    unadjudicated: int | None


ROWS: dict[str, tuple[str, ...]] = {
    "retryable": (
        "SQSSink",
        "SNSSink",
        "KinesisSink",
        "FirehoseSink",
        "AzureEventHubsSink",
        "ClickHouseSink",
        "RedisStreamsSink",
        "RedisListSink",
        "PostgresSink",
        "RabbitMQSink",
        "SocketTransport",
        "MongoDBSink",
    ),
    "rejected": (
        "SQSSink",
        "SNSSink",
        "KinesisSink",
        "FirehoseSink",
        "AzureEventHubsSink",
        "ClickHouseSink",
        "RedisStreamsSink",
        "RedisListSink",
        "PostgresSink",
        "RabbitMQSink",
        "SocketTransport",
        "MongoDBSink",
    ),
    "refused-connection": (
        "SQSSink",
        "SNSSink",
        "KinesisSink",
        "FirehoseSink",
        "AzureEventHubsSink",
        "ClickHouseSink",
        "RedisStreamsSink",
        "RedisListSink",
    ),
    "not-reached": ("PostgresSink", "RabbitMQSink", "SocketTransport"),
    "two-types": ("ClickHouseSink", "SQSSink"),
    "borrowed-suffix": ("PostgresSink",),
    "errno": ("SocketTransport",),
    "unencodable": ("RedisStreamsSink", "RedisListSink", "PostgresSink"),
    "resent-with-no-mark": ("MongoDBSink",),
    "unread": ("SQSSink", "SNSSink"),
    "neither": ("SQSSink", "SNSSink"),
    "unadjudicated": ("KinesisSink", "FirehoseSink"),
    "unreadable-2xx": ("ElasticsearchSink", "HoneycombSink", "OTLPSink"),
    "still-failing": ("SQSSink", "SNSSink", "KinesisSink", "FirehoseSink"),
}
"""FR-005's table: each row's name, and the site or sink it is driven at."""

IDEMPOTENT_ROWS = ("unread", "neither", "unadjudicated", "unreadable-2xx")
"""The rows driven a second time, in a run whose sink declares itself idempotent."""

CASES: dict[str, tuple[str, str, bool]] = {
    **{f"{row}-{sink}": (row, sink, False) for row, sinks in ROWS.items() for sink in sinks},
    **{
        f"{row}-{sink}-idempotent": (row, sink, True)
        for row in IDEMPOTENT_ROWS
        for sink in ROWS[row]
    },
}
"""Every case id, with its row, its sink and whether the run's sink is idempotent."""


def _events(n: int) -> list[dict[str, object]]:
    return [{"log_id": f"e{i}", "level": "INFO", "message": f"m{i}"} for i in range(n)]


def _run(sink: Any, events: list[dict[str, object]]) -> Delivery:
    """One engine run of ``sink.deliver`` with one sink retry allowed and its waits cut short.

    Args:
      sink: An engine sink.
      events: The batch.

    Returns:
      The run's ``Delivery``.

    Raises:
      BaseException: Whatever the run raises.
    """
    stop = threading.Event()
    stop.set()
    return _engine._run(
        sink,
        sink.deliver,
        sink.log_foundry_counters,
        events,
        sink_retries=1,
        worker_retries=0,
        stop=stop,
        decline=None,
    )


class _Wire:
    """A connected TCP socket's double whose every write raises one error."""

    def __init__(self, error: Exception) -> None:
        self._error = error

    def sendall(self, data: bytes) -> None:
        raise self._error

    def close(self) -> None:
        pass


def _tcp(monkeypatch: pytest.MonkeyPatch, error: Exception) -> Any:
    """A ``SyslogSink`` over TCP whose every connection opens and whose every write raises."""
    sink_rigs._no_wait(monkeypatch)
    monkeypatch.setattr(socket_mod, "_make_tcp", lambda host, port, timeout: _Wire(error))
    return SyslogSink("loghost", 514, transport="tcp", max_retries=0)


def _rig(name: str, monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> sink_rigs.Rig:
    return sink_rigs.RIGS[name](monkeypatch, tmp_path)


def _raiser(error: Exception) -> Callable[[], None]:
    def raising() -> None:
        raise error

    return raising


def _every_call_raises(
    name: str, error: Exception, monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> Any:
    """The site's sink with every batch call raising ``error``; the socket's over TCP."""
    if name == "SocketTransport":
        return _tcp(monkeypatch, error)
    rig = _rig(name, monkeypatch, tmp_path)
    rig.state.error = error
    return rig.sink


def _alternating(rig: sink_rigs.Rig) -> None:
    """Makes the rig's even client calls raise ``TimeoutError`` and its odd ones ``ConnectionError``."""
    state = rig.state
    made = [0]

    def call(payload: Any) -> None:
        index = made[0]
        made[0] += 1
        state.log.append(("refused", None))
        if index % 2 == 0:
            raise TimeoutError("timed out")
        raise ConnectionError("dropped")

    state.call = call  # type: ignore[method-assign]


class _Replies:
    """A client of the four AWS sinks that answers every call with one scripted reply."""

    def __init__(self, reply: Callable[[list[dict[str, Any]]], dict[str, Any]]) -> None:
        self._reply = reply

    def send_message_batch(self, *, QueueUrl: str, Entries: list[dict[str, Any]]) -> Any:
        return self._reply(Entries)

    def publish_batch(self, *, TopicArn: str, PublishBatchRequestEntries: list[Any]) -> Any:
        return self._reply(PublishBatchRequestEntries)

    def put_records(self, *, StreamName: str, Records: list[Any]) -> Any:
        return self._reply(Records)

    def put_record_batch(self, *, DeliveryStreamName: str, Records: list[Any]) -> Any:
        return self._reply(Records)


def _unread(entries: list[dict[str, Any]]) -> dict[str, Any]:
    return {}


def _named_neither(entries: list[dict[str, Any]]) -> dict[str, Any]:
    return {"Successful": [{"Id": entry["Id"]} for entry in entries[1:]], "Failed": []}


def _keyed_still_failing(entries: list[dict[str, Any]]) -> dict[str, Any]:
    return {
        "Successful": [{"Id": entry["Id"]} for entry in entries[1:]],
        "Failed": [{"Id": entries[0]["Id"], "Code": "InternalError", "SenderFault": False}],
    }


def _kinesis_unadjudicated(records: list[dict[str, Any]]) -> dict[str, Any]:
    return {"FailedRecordCount": 1, "Records": []}


def _firehose_unadjudicated(records: list[dict[str, Any]]) -> dict[str, Any]:
    return {"FailedPutCount": 1, "RequestResponses": []}


def _kinesis_still_failing(records: list[dict[str, Any]]) -> dict[str, Any]:
    coded = [{"ErrorCode": "InternalFailure", "ErrorMessage": "m"}]
    return {
        "FailedRecordCount": 1,
        "Records": coded + [{"SequenceNumber": "1"}] * (len(records) - 1),
    }


def _firehose_still_failing(records: list[dict[str, Any]]) -> dict[str, Any]:
    coded = [{"ErrorCode": "InternalFailure", "ErrorMessage": "m"}]
    return {
        "FailedPutCount": 1,
        "RequestResponses": coded + [{"RecordId": "r"}] * (len(records) - 1),
    }


_REPLIES: dict[tuple[str, str], Callable[[list[dict[str, Any]]], dict[str, Any]]] = {
    ("unread", "SQSSink"): _unread,
    ("unread", "SNSSink"): _unread,
    ("neither", "SQSSink"): _named_neither,
    ("neither", "SNSSink"): _named_neither,
    ("unadjudicated", "KinesisSink"): _kinesis_unadjudicated,
    ("unadjudicated", "FirehoseSink"): _firehose_unadjudicated,
    ("still-failing", "SQSSink"): _keyed_still_failing,
    ("still-failing", "SNSSink"): _keyed_still_failing,
    ("still-failing", "KinesisSink"): _kinesis_still_failing,
    ("still-failing", "FirehoseSink"): _firehose_still_failing,
}
"""The reply each scripted AWS case answers every call with."""


class IdempotentSQSSink(SQSSink):
    """An ``SQSSink`` whose run resends an ``UNKNOWN`` entry."""

    log_foundry_idempotent = True


class IdempotentSNSSink(SNSSink):
    """An ``SNSSink`` whose run resends an ``UNKNOWN`` entry."""

    log_foundry_idempotent = True


class IdempotentKinesisSink(KinesisSink):
    """A ``KinesisSink`` whose run resends an ``UNKNOWN`` record."""

    log_foundry_idempotent = True


class IdempotentFirehoseSink(FirehoseSink):
    """A ``FirehoseSink`` whose run resends an ``UNKNOWN`` record."""

    log_foundry_idempotent = True


class IdempotentElasticsearchSink(ElasticsearchSink):
    """An ``ElasticsearchSink`` whose run resends an ``UNKNOWN`` chunk."""

    log_foundry_idempotent = True


class IdempotentHoneycombSink(HoneycombSink):
    """A ``HoneycombSink`` whose run resends an ``UNKNOWN`` chunk."""

    log_foundry_idempotent = True


class IdempotentOTLPSink(OTLPSink):
    """An ``OTLPSink`` whose run resends an ``UNKNOWN`` chunk."""

    log_foundry_idempotent = True


def _aws(name: str, idempotent: bool, client: _Replies) -> Any:
    """The named AWS sink, or its idempotent subclass, over a scripted client."""
    if name == "SQSSink":
        return (IdempotentSQSSink if idempotent else SQSSink)(
            "https://sqs/q", client=client, max_retries=0
        )
    if name == "SNSSink":
        return (IdempotentSNSSink if idempotent else SNSSink)("arn", client=client, max_retries=0)
    if name == "KinesisSink":
        return (IdempotentKinesisSink if idempotent else KinesisSink)(
            "s", client=client, max_retries=0
        )
    return (IdempotentFirehoseSink if idempotent else FirehoseSink)(
        "d", client=client, max_retries=0
    )


def _http(name: str, idempotent: bool) -> Any:
    """The named HTTP sink, or its idempotent subclass, answered ``200`` with a body it cannot read."""
    if name == "ElasticsearchSink":
        opener = Scripted(FakeResponse(200, b"not json"))
        return (IdempotentElasticsearchSink if idempotent else ElasticsearchSink)(
            "http://h", index="i", opener=opener, max_retries=0
        )
    if name == "HoneycombSink":
        opener = Scripted(FakeResponse(200, b"\xff"))
        return (IdempotentHoneycombSink if idempotent else HoneycombSink)(
            "key", "dataset", opener=opener, max_retries=0
        )
    opener = Scripted(FakeResponse(200, b'{"partialSuccess": [1]}'))
    return (IdempotentOTLPSink if idempotent else OTLPSink)(opener=opener, max_retries=0)


def _build(
    row: str, name: str, idempotent: bool, monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> tuple[Any, list[dict[str, object]]]:
    """Builds one case's sink and its batch.

    Args:
      row: The row of FR-005's table.
      name: The site or sink the row is driven at.
      idempotent: Whether the run's sink declares ``log_foundry_idempotent = True``.
      monkeypatch: The test's monkeypatch.
      tmp_path: The test's directory.

    Returns:
      The sink and the events to run through it.

    Raises:
      KeyError: For a row this file has no driver for.
    """
    if row == "retryable" or row == "resent-with-no-mark":
        if name == "PostgresSink":
            rig = _rig(name, monkeypatch, tmp_path)
            monkeypatch.setattr(rig.sink._conn, "commit", _raiser(TimeoutError("timed out")))
            return rig.sink, _events(2)
        return _every_call_raises(name, TimeoutError("timed out"), monkeypatch, tmp_path), _events(
            2
        )
    if row == "rejected":
        return _every_call_raises(name, ValueError("no"), monkeypatch, tmp_path), _events(2)
    if row == "refused-connection":
        error = ConnectionRefusedError(61, "refused")
        return _every_call_raises(name, error, monkeypatch, tmp_path), _events(2)
    if row == "not-reached":
        if name == "RabbitMQSink":
            pika = standins.install(monkeypatch, standins.PIKA)
            rig = _rig(name, monkeypatch, tmp_path)
            rig.state.error = pika.ChannelWrongStateError("x")
            return rig.sink, _events(2)
        rig = _rig("SyslogSink" if name == "SocketTransport" else name, monkeypatch, tmp_path)
        rig.state.error = TimeoutError("timed out")
        return rig.sink, _events(2)
    if row == "two-types":
        rig = _rig(name, monkeypatch, tmp_path)
        _alternating(rig)
        return rig.sink, _events(11 if name == "SQSSink" else 2)
    if row == "borrowed-suffix":
        rig = _rig(name, monkeypatch, tmp_path)
        rig.sink._conn.broken = True
        rig.state.error = TimeoutError("timed out")
        return rig.sink, _events(2)
    if row == "errno":
        return _tcp(monkeypatch, BrokenPipeError(32, "broken pipe")), _events(2)
    if row == "unencodable":
        rig = _rig(name, monkeypatch, tmp_path)
        rig.state.error = TimeoutError("timed out")
        return rig.sink, [*_events(2), sink_rigs.unencodable()]
    if row == "unreadable-2xx":
        return _http(name, idempotent), _events(2)
    sink_rigs._no_wait(monkeypatch)
    return _aws(name, idempotent, _Replies(_REPLIES[row, name])), _events(3)


def _observe(
    case: str, monkeypatch: pytest.MonkeyPatch, tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> Observed:
    """Runs one case and reads back everything it left.

    Args:
      case: The case id.
      monkeypatch: The test's monkeypatch.
      tmp_path: The test's directory.
      capsys: The test's capture, drained once the sink is built so the lines are the run's.

    Returns:
      What the run left.

    Raises:
      BaseException: Whatever the run raises.
    """
    row, name, idempotent = CASES[case]
    sink, events = _build(row, name, idempotent, monkeypatch, tmp_path)
    capsys.readouterr()
    delivery = _run(sink, events)
    lines = tuple(capsys.readouterr().err.splitlines())
    counters = sink.log_foundry_counters
    return Observed(
        lines=lines,
        delivery=delivery,
        counters=(counters.dropped_events, counters.failed_events, counters.resent_events),
        losses=sink.losses(),
        unadjudicated=getattr(sink, "dropped_unadjudicated", None),
    )


EXPECTED: dict[str, Observed] = {
    "retryable-SQSSink": Observed(
        lines=(
            "log-foundry: resent 2 event(s) a lost reply may have landed; they may be duplicated; SQSSink",
            "log-foundry: lost 2 message(s); SQSSink, 2 attempt(s), TimeoutError",
        ),
        delivery=Delivery(
            attempts=2,
            cycles=1,
            accepted=0,
            rejected=0,
            dropped=0,
            unresolved=2,
            raised=0,
            unknown=0,
            declined=False,
            skipped=0,
            failed=True,
            refused=None,
            raise_on_failure=None,
            resent=2,
        ),
        counters=(0, 2, 2),
        losses=SinkLosses(dropped=0, failed=2, resent=2),
        unadjudicated=0,
    ),
    "retryable-SNSSink": Observed(
        lines=(
            "log-foundry: resent 2 event(s) a lost reply may have landed; they may be duplicated; SNSSink",
            "log-foundry: lost 2 message(s); SNSSink, 2 attempt(s), TimeoutError",
        ),
        delivery=Delivery(
            attempts=2,
            cycles=1,
            accepted=0,
            rejected=0,
            dropped=0,
            unresolved=2,
            raised=0,
            unknown=0,
            declined=False,
            skipped=0,
            failed=True,
            refused=None,
            raise_on_failure=None,
            resent=2,
        ),
        counters=(0, 2, 2),
        losses=SinkLosses(dropped=0, failed=2, resent=2),
        unadjudicated=0,
    ),
    "retryable-KinesisSink": Observed(
        lines=(
            "log-foundry: resent 2 event(s) a lost reply may have landed; they may be duplicated; KinesisSink",
            "log-foundry: lost 2 record(s); KinesisSink, 2 attempt(s), TimeoutError",
        ),
        delivery=Delivery(
            attempts=2,
            cycles=1,
            accepted=0,
            rejected=0,
            dropped=0,
            unresolved=2,
            raised=0,
            unknown=0,
            declined=False,
            skipped=0,
            failed=True,
            refused=None,
            raise_on_failure=None,
            resent=2,
        ),
        counters=(0, 2, 2),
        losses=SinkLosses(dropped=0, failed=2, resent=2),
        unadjudicated=0,
    ),
    "retryable-FirehoseSink": Observed(
        lines=(
            "log-foundry: resent 2 event(s) a lost reply may have landed; they may be duplicated; FirehoseSink",
            "log-foundry: lost 2 record(s); FirehoseSink, 2 attempt(s), TimeoutError",
        ),
        delivery=Delivery(
            attempts=2,
            cycles=1,
            accepted=0,
            rejected=0,
            dropped=0,
            unresolved=2,
            raised=0,
            unknown=0,
            declined=False,
            skipped=0,
            failed=True,
            refused=None,
            raise_on_failure=None,
            resent=2,
        ),
        counters=(0, 2, 2),
        losses=SinkLosses(dropped=0, failed=2, resent=2),
        unadjudicated=0,
    ),
    "retryable-AzureEventHubsSink": Observed(
        lines=(
            "log-foundry: resent 2 event(s) a lost reply may have landed; they may be duplicated; AzureEventHubsSink",
            "log-foundry: lost 2 event(s); AzureEventHubsSink, one batch, 2 attempt(s), TimeoutError",
        ),
        delivery=Delivery(
            attempts=2,
            cycles=1,
            accepted=0,
            rejected=0,
            dropped=0,
            unresolved=2,
            raised=0,
            unknown=0,
            declined=False,
            skipped=0,
            failed=True,
            refused=None,
            raise_on_failure=None,
            resent=2,
        ),
        counters=(0, 2, 2),
        losses=SinkLosses(dropped=0, failed=2, resent=2),
        unadjudicated=None,
    ),
    "retryable-ClickHouseSink": Observed(
        lines=(
            "log-foundry: resent 2 event(s) a lost reply may have landed; they may be duplicated; ClickHouseSink",
            "log-foundry: lost 2 row(s); ClickHouseSink, 2 attempt(s), TimeoutError",
        ),
        delivery=Delivery(
            attempts=2,
            cycles=1,
            accepted=0,
            rejected=0,
            dropped=0,
            unresolved=2,
            raised=0,
            unknown=0,
            declined=False,
            skipped=0,
            failed=True,
            refused=None,
            raise_on_failure=None,
            resent=2,
        ),
        counters=(0, 2, 2),
        losses=SinkLosses(dropped=0, failed=2, resent=2),
        unadjudicated=None,
    ),
    "retryable-RedisStreamsSink": Observed(
        lines=(
            "log-foundry: resent 2 event(s) a lost reply may have landed; they may be duplicated; RedisStreamsSink",
            "log-foundry: lost 2 event(s); RedisStreamsSink, 2 attempt(s), TimeoutError",
        ),
        delivery=Delivery(
            attempts=2,
            cycles=1,
            accepted=0,
            rejected=0,
            dropped=0,
            unresolved=2,
            raised=0,
            unknown=0,
            declined=False,
            skipped=0,
            failed=True,
            refused=None,
            raise_on_failure=None,
            resent=2,
        ),
        counters=(0, 2, 2),
        losses=SinkLosses(dropped=0, failed=2, resent=2),
        unadjudicated=None,
    ),
    "retryable-RedisListSink": Observed(
        lines=(
            "log-foundry: resent 2 event(s) a lost reply may have landed; they may be duplicated; RedisListSink",
            "log-foundry: lost 2 event(s); RedisListSink, 2 attempt(s), TimeoutError",
        ),
        delivery=Delivery(
            attempts=2,
            cycles=1,
            accepted=0,
            rejected=0,
            dropped=0,
            unresolved=2,
            raised=0,
            unknown=0,
            declined=False,
            skipped=0,
            failed=True,
            refused=None,
            raise_on_failure=None,
            resent=2,
        ),
        counters=(0, 2, 2),
        losses=SinkLosses(dropped=0, failed=2, resent=2),
        unadjudicated=None,
    ),
    "retryable-PostgresSink": Observed(
        lines=(
            "log-foundry: resent 2 event(s) a lost reply may have landed; they may be duplicated; PostgresSink",
            "log-foundry: lost 2 event(s); PostgresSink, 2 attempt(s), TimeoutError",
        ),
        delivery=Delivery(
            attempts=2,
            cycles=1,
            accepted=0,
            rejected=0,
            dropped=0,
            unresolved=2,
            raised=0,
            unknown=0,
            declined=False,
            skipped=0,
            failed=True,
            refused=None,
            raise_on_failure=None,
            resent=2,
        ),
        counters=(0, 2, 2),
        losses=SinkLosses(dropped=0, failed=2, resent=2),
        unadjudicated=None,
    ),
    "retryable-RabbitMQSink": Observed(
        lines=(
            "log-foundry: resent 2 event(s) a lost reply may have landed; they may be duplicated; RabbitMQSink",
            "log-foundry: lost 2 message(s); RabbitMQSink, 2 attempt(s), TimeoutError",
        ),
        delivery=Delivery(
            attempts=2,
            cycles=1,
            accepted=0,
            rejected=0,
            dropped=0,
            unresolved=2,
            raised=0,
            unknown=0,
            declined=False,
            skipped=0,
            failed=True,
            refused=None,
            raise_on_failure=None,
            resent=2,
        ),
        counters=(0, 2, 2),
        losses=SinkLosses(dropped=0, failed=2, resent=2),
        unadjudicated=None,
    ),
    "retryable-SocketTransport": Observed(
        lines=(
            "log-foundry: resent 2 event(s) a lost reply may have landed; they may be duplicated; SyslogSink",
            "log-foundry: lost 2 message(s); SocketTransport, 2 attempt(s), TimeoutError",
        ),
        delivery=Delivery(
            attempts=2,
            cycles=1,
            accepted=0,
            rejected=0,
            dropped=0,
            unresolved=2,
            raised=0,
            unknown=0,
            declined=False,
            skipped=0,
            failed=True,
            refused=None,
            raise_on_failure=None,
            resent=2,
        ),
        counters=(0, 2, 2),
        losses=SinkLosses(dropped=0, failed=2, resent=2),
        unadjudicated=None,
    ),
    "retryable-MongoDBSink": Observed(
        lines=("log-foundry: lost 2 document(s); MongoDBSink, 2 attempt(s), TimeoutError",),
        delivery=Delivery(
            attempts=2,
            cycles=1,
            accepted=0,
            rejected=0,
            dropped=0,
            unresolved=2,
            raised=0,
            unknown=0,
            declined=False,
            skipped=0,
            failed=True,
            refused=None,
            raise_on_failure=None,
            resent=0,
        ),
        counters=(0, 2, 0),
        losses=SinkLosses(dropped=0, failed=2, resent=0),
        unadjudicated=None,
    ),
    "rejected-SQSSink": Observed(
        lines=("log-foundry: lost 2 message(s); SQSSink, 1 attempt(s), ValueError",),
        delivery=Delivery(
            attempts=1,
            cycles=1,
            accepted=0,
            rejected=2,
            dropped=0,
            unresolved=0,
            raised=0,
            unknown=0,
            declined=False,
            skipped=0,
            failed=True,
            refused=None,
            raise_on_failure=None,
            resent=0,
        ),
        counters=(0, 2, 0),
        losses=SinkLosses(dropped=0, failed=2, resent=0),
        unadjudicated=0,
    ),
    "rejected-SNSSink": Observed(
        lines=("log-foundry: lost 2 message(s); SNSSink, 1 attempt(s), ValueError",),
        delivery=Delivery(
            attempts=1,
            cycles=1,
            accepted=0,
            rejected=2,
            dropped=0,
            unresolved=0,
            raised=0,
            unknown=0,
            declined=False,
            skipped=0,
            failed=True,
            refused=None,
            raise_on_failure=None,
            resent=0,
        ),
        counters=(0, 2, 0),
        losses=SinkLosses(dropped=0, failed=2, resent=0),
        unadjudicated=0,
    ),
    "rejected-KinesisSink": Observed(
        lines=("log-foundry: lost 2 record(s); KinesisSink, 1 attempt(s), ValueError",),
        delivery=Delivery(
            attempts=1,
            cycles=1,
            accepted=0,
            rejected=2,
            dropped=0,
            unresolved=0,
            raised=0,
            unknown=0,
            declined=False,
            skipped=0,
            failed=True,
            refused=None,
            raise_on_failure=None,
            resent=0,
        ),
        counters=(0, 2, 0),
        losses=SinkLosses(dropped=0, failed=2, resent=0),
        unadjudicated=0,
    ),
    "rejected-FirehoseSink": Observed(
        lines=("log-foundry: lost 2 record(s); FirehoseSink, 1 attempt(s), ValueError",),
        delivery=Delivery(
            attempts=1,
            cycles=1,
            accepted=0,
            rejected=2,
            dropped=0,
            unresolved=0,
            raised=0,
            unknown=0,
            declined=False,
            skipped=0,
            failed=True,
            refused=None,
            raise_on_failure=None,
            resent=0,
        ),
        counters=(0, 2, 0),
        losses=SinkLosses(dropped=0, failed=2, resent=0),
        unadjudicated=0,
    ),
    "rejected-AzureEventHubsSink": Observed(
        lines=(
            "log-foundry: lost 2 event(s); AzureEventHubsSink, one batch, 1 attempt(s), ValueError",
        ),
        delivery=Delivery(
            attempts=1,
            cycles=1,
            accepted=0,
            rejected=2,
            dropped=0,
            unresolved=0,
            raised=0,
            unknown=0,
            declined=False,
            skipped=0,
            failed=True,
            refused=None,
            raise_on_failure=None,
            resent=0,
        ),
        counters=(0, 2, 0),
        losses=SinkLosses(dropped=0, failed=2, resent=0),
        unadjudicated=None,
    ),
    "rejected-ClickHouseSink": Observed(
        lines=("log-foundry: lost 2 row(s); ClickHouseSink, 1 attempt(s), ValueError",),
        delivery=Delivery(
            attempts=1,
            cycles=1,
            accepted=0,
            rejected=2,
            dropped=0,
            unresolved=0,
            raised=0,
            unknown=0,
            declined=False,
            skipped=0,
            failed=True,
            refused=None,
            raise_on_failure=None,
            resent=0,
        ),
        counters=(0, 2, 0),
        losses=SinkLosses(dropped=0, failed=2, resent=0),
        unadjudicated=None,
    ),
    "rejected-RedisStreamsSink": Observed(
        lines=("log-foundry: lost 2 event(s); RedisStreamsSink, 1 attempt(s), ValueError",),
        delivery=Delivery(
            attempts=1,
            cycles=1,
            accepted=0,
            rejected=2,
            dropped=0,
            unresolved=0,
            raised=0,
            unknown=0,
            declined=False,
            skipped=0,
            failed=True,
            refused=None,
            raise_on_failure=None,
            resent=0,
        ),
        counters=(0, 2, 0),
        losses=SinkLosses(dropped=0, failed=2, resent=0),
        unadjudicated=None,
    ),
    "rejected-RedisListSink": Observed(
        lines=("log-foundry: lost 2 event(s); RedisListSink, 1 attempt(s), ValueError",),
        delivery=Delivery(
            attempts=1,
            cycles=1,
            accepted=0,
            rejected=2,
            dropped=0,
            unresolved=0,
            raised=0,
            unknown=0,
            declined=False,
            skipped=0,
            failed=True,
            refused=None,
            raise_on_failure=None,
            resent=0,
        ),
        counters=(0, 2, 0),
        losses=SinkLosses(dropped=0, failed=2, resent=0),
        unadjudicated=None,
    ),
    "rejected-PostgresSink": Observed(
        lines=("log-foundry: lost 2 event(s); PostgresSink, 1 attempt(s), ValueError",),
        delivery=Delivery(
            attempts=1,
            cycles=1,
            accepted=0,
            rejected=2,
            dropped=0,
            unresolved=0,
            raised=0,
            unknown=0,
            declined=False,
            skipped=0,
            failed=True,
            refused=None,
            raise_on_failure=None,
            resent=0,
        ),
        counters=(0, 2, 0),
        losses=SinkLosses(dropped=0, failed=2, resent=0),
        unadjudicated=None,
    ),
    "rejected-RabbitMQSink": Observed(
        lines=("log-foundry: lost 2 message(s); RabbitMQSink, 1 attempt(s), ValueError",),
        delivery=Delivery(
            attempts=1,
            cycles=1,
            accepted=0,
            rejected=2,
            dropped=0,
            unresolved=0,
            raised=0,
            unknown=0,
            declined=False,
            skipped=0,
            failed=True,
            refused=None,
            raise_on_failure=None,
            resent=0,
        ),
        counters=(0, 2, 0),
        losses=SinkLosses(dropped=0, failed=2, resent=0),
        unadjudicated=None,
    ),
    "rejected-SocketTransport": Observed(
        lines=("log-foundry: lost 2 message(s); SocketTransport, 1 attempt(s), ValueError",),
        delivery=Delivery(
            attempts=1,
            cycles=1,
            accepted=0,
            rejected=2,
            dropped=0,
            unresolved=0,
            raised=0,
            unknown=0,
            declined=False,
            skipped=0,
            failed=True,
            refused=None,
            raise_on_failure=None,
            resent=0,
        ),
        counters=(0, 2, 0),
        losses=SinkLosses(dropped=0, failed=2, resent=0),
        unadjudicated=None,
    ),
    "rejected-MongoDBSink": Observed(
        lines=("log-foundry: lost 2 document(s); MongoDBSink, 1 attempt(s), ValueError",),
        delivery=Delivery(
            attempts=1,
            cycles=1,
            accepted=0,
            rejected=2,
            dropped=0,
            unresolved=0,
            raised=0,
            unknown=0,
            declined=False,
            skipped=0,
            failed=True,
            refused=None,
            raise_on_failure=None,
            resent=0,
        ),
        counters=(0, 2, 0),
        losses=SinkLosses(dropped=0, failed=2, resent=0),
        unadjudicated=None,
    ),
    "refused-connection-SQSSink": Observed(
        lines=(
            "log-foundry: resent 2 event(s) a lost reply may have landed; they may be duplicated; SQSSink",
            "log-foundry: lost 2 message(s); SQSSink, 2 attempt(s), ConnectionRefusedError",
        ),
        delivery=Delivery(
            attempts=2,
            cycles=1,
            accepted=0,
            rejected=0,
            dropped=0,
            unresolved=2,
            raised=0,
            unknown=0,
            declined=False,
            skipped=0,
            failed=True,
            refused=None,
            raise_on_failure=None,
            resent=2,
        ),
        counters=(0, 2, 2),
        losses=SinkLosses(dropped=0, failed=2, resent=2),
        unadjudicated=0,
    ),
    "refused-connection-SNSSink": Observed(
        lines=(
            "log-foundry: resent 2 event(s) a lost reply may have landed; they may be duplicated; SNSSink",
            "log-foundry: lost 2 message(s); SNSSink, 2 attempt(s), ConnectionRefusedError",
        ),
        delivery=Delivery(
            attempts=2,
            cycles=1,
            accepted=0,
            rejected=0,
            dropped=0,
            unresolved=2,
            raised=0,
            unknown=0,
            declined=False,
            skipped=0,
            failed=True,
            refused=None,
            raise_on_failure=None,
            resent=2,
        ),
        counters=(0, 2, 2),
        losses=SinkLosses(dropped=0, failed=2, resent=2),
        unadjudicated=0,
    ),
    "refused-connection-KinesisSink": Observed(
        lines=(
            "log-foundry: resent 2 event(s) a lost reply may have landed; they may be duplicated; KinesisSink",
            "log-foundry: lost 2 record(s); KinesisSink, 2 attempt(s), ConnectionRefusedError",
        ),
        delivery=Delivery(
            attempts=2,
            cycles=1,
            accepted=0,
            rejected=0,
            dropped=0,
            unresolved=2,
            raised=0,
            unknown=0,
            declined=False,
            skipped=0,
            failed=True,
            refused=None,
            raise_on_failure=None,
            resent=2,
        ),
        counters=(0, 2, 2),
        losses=SinkLosses(dropped=0, failed=2, resent=2),
        unadjudicated=0,
    ),
    "refused-connection-FirehoseSink": Observed(
        lines=(
            "log-foundry: resent 2 event(s) a lost reply may have landed; they may be duplicated; FirehoseSink",
            "log-foundry: lost 2 record(s); FirehoseSink, 2 attempt(s), ConnectionRefusedError",
        ),
        delivery=Delivery(
            attempts=2,
            cycles=1,
            accepted=0,
            rejected=0,
            dropped=0,
            unresolved=2,
            raised=0,
            unknown=0,
            declined=False,
            skipped=0,
            failed=True,
            refused=None,
            raise_on_failure=None,
            resent=2,
        ),
        counters=(0, 2, 2),
        losses=SinkLosses(dropped=0, failed=2, resent=2),
        unadjudicated=0,
    ),
    "refused-connection-AzureEventHubsSink": Observed(
        lines=(
            "log-foundry: resent 2 event(s) a lost reply may have landed; they may be duplicated; AzureEventHubsSink",
            "log-foundry: lost 2 event(s); AzureEventHubsSink, one batch, 2 attempt(s), ConnectionRefusedError",
        ),
        delivery=Delivery(
            attempts=2,
            cycles=1,
            accepted=0,
            rejected=0,
            dropped=0,
            unresolved=2,
            raised=0,
            unknown=0,
            declined=False,
            skipped=0,
            failed=True,
            refused=None,
            raise_on_failure=None,
            resent=2,
        ),
        counters=(0, 2, 2),
        losses=SinkLosses(dropped=0, failed=2, resent=2),
        unadjudicated=None,
    ),
    "refused-connection-ClickHouseSink": Observed(
        lines=(
            "log-foundry: resent 2 event(s) a lost reply may have landed; they may be duplicated; ClickHouseSink",
            "log-foundry: lost 2 row(s); ClickHouseSink, 2 attempt(s), ConnectionRefusedError",
        ),
        delivery=Delivery(
            attempts=2,
            cycles=1,
            accepted=0,
            rejected=0,
            dropped=0,
            unresolved=2,
            raised=0,
            unknown=0,
            declined=False,
            skipped=0,
            failed=True,
            refused=None,
            raise_on_failure=None,
            resent=2,
        ),
        counters=(0, 2, 2),
        losses=SinkLosses(dropped=0, failed=2, resent=2),
        unadjudicated=None,
    ),
    "refused-connection-RedisStreamsSink": Observed(
        lines=(
            "log-foundry: resent 2 event(s) a lost reply may have landed; they may be duplicated; RedisStreamsSink",
            "log-foundry: lost 2 event(s); RedisStreamsSink, 2 attempt(s), ConnectionRefusedError",
        ),
        delivery=Delivery(
            attempts=2,
            cycles=1,
            accepted=0,
            rejected=0,
            dropped=0,
            unresolved=2,
            raised=0,
            unknown=0,
            declined=False,
            skipped=0,
            failed=True,
            refused=None,
            raise_on_failure=None,
            resent=2,
        ),
        counters=(0, 2, 2),
        losses=SinkLosses(dropped=0, failed=2, resent=2),
        unadjudicated=None,
    ),
    "refused-connection-RedisListSink": Observed(
        lines=(
            "log-foundry: resent 2 event(s) a lost reply may have landed; they may be duplicated; RedisListSink",
            "log-foundry: lost 2 event(s); RedisListSink, 2 attempt(s), ConnectionRefusedError",
        ),
        delivery=Delivery(
            attempts=2,
            cycles=1,
            accepted=0,
            rejected=0,
            dropped=0,
            unresolved=2,
            raised=0,
            unknown=0,
            declined=False,
            skipped=0,
            failed=True,
            refused=None,
            raise_on_failure=None,
            resent=2,
        ),
        counters=(0, 2, 2),
        losses=SinkLosses(dropped=0, failed=2, resent=2),
        unadjudicated=None,
    ),
    "not-reached-PostgresSink": Observed(
        lines=("log-foundry: lost 2 event(s); PostgresSink, 2 attempt(s), TimeoutError",),
        delivery=Delivery(
            attempts=2,
            cycles=1,
            accepted=0,
            rejected=0,
            dropped=0,
            unresolved=2,
            raised=0,
            unknown=0,
            declined=False,
            skipped=0,
            failed=True,
            refused=None,
            raise_on_failure=None,
            resent=0,
        ),
        counters=(0, 2, 0),
        losses=SinkLosses(dropped=0, failed=2, resent=0),
        unadjudicated=None,
    ),
    "not-reached-RabbitMQSink": Observed(
        lines=(
            "log-foundry: lost 2 message(s); RabbitMQSink, 2 attempt(s), ChannelWrongStateError",
        ),
        delivery=Delivery(
            attempts=2,
            cycles=1,
            accepted=0,
            rejected=0,
            dropped=0,
            unresolved=2,
            raised=0,
            unknown=0,
            declined=False,
            skipped=0,
            failed=True,
            refused=None,
            raise_on_failure=None,
            resent=0,
        ),
        counters=(0, 2, 0),
        losses=SinkLosses(dropped=0, failed=2, resent=0),
        unadjudicated=None,
    ),
    "not-reached-SocketTransport": Observed(
        lines=("log-foundry: lost 2 message(s); SocketTransport, 2 attempt(s), TimeoutError",),
        delivery=Delivery(
            attempts=2,
            cycles=1,
            accepted=0,
            rejected=0,
            dropped=0,
            unresolved=2,
            raised=0,
            unknown=0,
            declined=False,
            skipped=0,
            failed=True,
            refused=None,
            raise_on_failure=None,
            resent=0,
        ),
        counters=(0, 2, 0),
        losses=SinkLosses(dropped=0, failed=2, resent=0),
        unadjudicated=None,
    ),
    "two-types-ClickHouseSink": Observed(
        lines=(
            "log-foundry: resent 2 event(s) a lost reply may have landed; they may be duplicated; ClickHouseSink",
            "log-foundry: lost 1 row(s); ClickHouseSink, 2 attempt(s), TimeoutError",
            "log-foundry: lost 1 row(s); ClickHouseSink, 2 attempt(s), ConnectionError",
        ),
        delivery=Delivery(
            attempts=2,
            cycles=1,
            accepted=0,
            rejected=0,
            dropped=0,
            unresolved=2,
            raised=0,
            unknown=0,
            declined=False,
            skipped=0,
            failed=True,
            refused=None,
            raise_on_failure=None,
            resent=2,
        ),
        counters=(0, 2, 2),
        losses=SinkLosses(dropped=0, failed=2, resent=2),
        unadjudicated=None,
    ),
    "two-types-SQSSink": Observed(
        lines=(
            "log-foundry: resent 11 event(s) a lost reply may have landed; they may be duplicated; SQSSink",
            "log-foundry: lost 10 message(s); SQSSink, 2 attempt(s), TimeoutError",
            "log-foundry: lost 1 message(s); SQSSink, 2 attempt(s), ConnectionError",
        ),
        delivery=Delivery(
            attempts=2,
            cycles=1,
            accepted=0,
            rejected=0,
            dropped=0,
            unresolved=11,
            raised=0,
            unknown=0,
            declined=False,
            skipped=0,
            failed=True,
            refused=None,
            raise_on_failure=None,
            resent=11,
        ),
        counters=(0, 11, 11),
        losses=SinkLosses(dropped=0, failed=11, resent=11),
        unadjudicated=0,
    ),
    "borrowed-suffix-PostgresSink": Observed(
        lines=(
            "log-foundry: lost 2 event(s); PostgresSink, 2 attempt(s), TimeoutError, borrowed connection is broken and this sink may not reopen it",
        ),
        delivery=Delivery(
            attempts=2,
            cycles=1,
            accepted=0,
            rejected=0,
            dropped=0,
            unresolved=2,
            raised=0,
            unknown=0,
            declined=False,
            skipped=0,
            failed=True,
            refused=None,
            raise_on_failure=None,
            resent=0,
        ),
        counters=(0, 2, 0),
        losses=SinkLosses(dropped=0, failed=2, resent=0),
        unadjudicated=None,
    ),
    "errno-SocketTransport": Observed(
        lines=(
            "log-foundry: resent 2 event(s) a lost reply may have landed; they may be duplicated; SyslogSink",
            "log-foundry: lost 2 message(s); SocketTransport, 2 attempt(s), BrokenPipeError errno=32",
        ),
        delivery=Delivery(
            attempts=2,
            cycles=1,
            accepted=0,
            rejected=0,
            dropped=0,
            unresolved=2,
            raised=0,
            unknown=0,
            declined=False,
            skipped=0,
            failed=True,
            refused=None,
            raise_on_failure=None,
            resent=2,
        ),
        counters=(0, 2, 2),
        losses=SinkLosses(dropped=0, failed=2, resent=2),
        unadjudicated=None,
    ),
    "unencodable-RedisStreamsSink": Observed(
        lines=(
            "log-foundry: resent 2 event(s) a lost reply may have landed; they may be duplicated; RedisStreamsSink",
            "log-foundry: lost 3 event(s); RedisStreamsSink, 2 attempt(s), TimeoutError",
        ),
        delivery=Delivery(
            attempts=2,
            cycles=1,
            accepted=0,
            rejected=0,
            dropped=1,
            unresolved=2,
            raised=0,
            unknown=0,
            declined=False,
            skipped=0,
            failed=True,
            refused=None,
            raise_on_failure=None,
            resent=2,
        ),
        counters=(0, 3, 2),
        losses=SinkLosses(dropped=0, failed=3, resent=2),
        unadjudicated=None,
    ),
    "unencodable-RedisListSink": Observed(
        lines=(
            "log-foundry: resent 2 event(s) a lost reply may have landed; they may be duplicated; RedisListSink",
            "log-foundry: lost 3 event(s); RedisListSink, 2 attempt(s), TimeoutError",
        ),
        delivery=Delivery(
            attempts=2,
            cycles=1,
            accepted=0,
            rejected=0,
            dropped=1,
            unresolved=2,
            raised=0,
            unknown=0,
            declined=False,
            skipped=0,
            failed=True,
            refused=None,
            raise_on_failure=None,
            resent=2,
        ),
        counters=(0, 3, 2),
        losses=SinkLosses(dropped=0, failed=3, resent=2),
        unadjudicated=None,
    ),
    "unencodable-PostgresSink": Observed(
        lines=("log-foundry: lost 3 event(s); PostgresSink, 2 attempt(s), TimeoutError",),
        delivery=Delivery(
            attempts=2,
            cycles=1,
            accepted=0,
            rejected=0,
            dropped=1,
            unresolved=2,
            raised=0,
            unknown=0,
            declined=False,
            skipped=0,
            failed=True,
            refused=None,
            raise_on_failure=None,
            resent=0,
        ),
        counters=(0, 3, 0),
        losses=SinkLosses(dropped=0, failed=3, resent=0),
        unadjudicated=None,
    ),
    "resent-with-no-mark-MongoDBSink": Observed(
        lines=("log-foundry: lost 2 document(s); MongoDBSink, 2 attempt(s), TimeoutError",),
        delivery=Delivery(
            attempts=2,
            cycles=1,
            accepted=0,
            rejected=0,
            dropped=0,
            unresolved=2,
            raised=0,
            unknown=0,
            declined=False,
            skipped=0,
            failed=True,
            refused=None,
            raise_on_failure=None,
            resent=0,
        ),
        counters=(0, 2, 0),
        losses=SinkLosses(dropped=0, failed=2, resent=0),
        unadjudicated=None,
    ),
    "unread-SQSSink": Observed(
        lines=(
            "log-foundry: lost 3 message(s); SQSSink could not adjudicate a send_message_batch reply (3 entry(ies) sent); may have landed, not retried",
        ),
        delivery=Delivery(
            attempts=1,
            cycles=1,
            accepted=0,
            rejected=0,
            dropped=0,
            unresolved=0,
            raised=0,
            unknown=3,
            declined=False,
            skipped=0,
            failed=False,
            refused=None,
            raise_on_failure=None,
            resent=0,
        ),
        counters=(0, 3, 0),
        losses=SinkLosses(dropped=0, failed=3, resent=0),
        unadjudicated=3,
    ),
    "unread-SNSSink": Observed(
        lines=(
            "log-foundry: lost 3 message(s); SNSSink could not adjudicate a publish_batch reply (3 entry(ies) sent); may have landed, not retried",
        ),
        delivery=Delivery(
            attempts=1,
            cycles=1,
            accepted=0,
            rejected=0,
            dropped=0,
            unresolved=0,
            raised=0,
            unknown=3,
            declined=False,
            skipped=0,
            failed=False,
            refused=None,
            raise_on_failure=None,
            resent=0,
        ),
        counters=(0, 3, 0),
        losses=SinkLosses(dropped=0, failed=3, resent=0),
        unadjudicated=3,
    ),
    "neither-SQSSink": Observed(
        lines=(
            "log-foundry: lost 1 message(s); SQSSink, a send_message_batch reply named neither success nor failure for 1 entry(ies); may have landed, not retried",
        ),
        delivery=Delivery(
            attempts=1,
            cycles=1,
            accepted=2,
            rejected=0,
            dropped=0,
            unresolved=0,
            raised=0,
            unknown=1,
            declined=False,
            skipped=0,
            failed=False,
            refused=None,
            raise_on_failure=None,
            resent=0,
        ),
        counters=(0, 1, 0),
        losses=SinkLosses(dropped=0, failed=1, resent=0),
        unadjudicated=1,
    ),
    "neither-SNSSink": Observed(
        lines=(
            "log-foundry: lost 1 message(s); SNSSink, a publish_batch reply named neither success nor failure for 1 entry(ies); may have landed, not retried",
        ),
        delivery=Delivery(
            attempts=1,
            cycles=1,
            accepted=2,
            rejected=0,
            dropped=0,
            unresolved=0,
            raised=0,
            unknown=1,
            declined=False,
            skipped=0,
            failed=False,
            refused=None,
            raise_on_failure=None,
            resent=0,
        ),
        counters=(0, 1, 0),
        losses=SinkLosses(dropped=0, failed=1, resent=0),
        unadjudicated=1,
    ),
    "unadjudicated-KinesisSink": Observed(
        lines=(
            "log-foundry: lost 3 record(s); KinesisSink could not adjudicate a put_records response (3 record(s) sent, 0 result(s) returned, 0 coded, failed count 1); abandoned, not retried",
        ),
        delivery=Delivery(
            attempts=1,
            cycles=1,
            accepted=0,
            rejected=0,
            dropped=0,
            unresolved=0,
            raised=0,
            unknown=3,
            declined=False,
            skipped=0,
            failed=False,
            refused=None,
            raise_on_failure=None,
            resent=0,
        ),
        counters=(0, 3, 0),
        losses=SinkLosses(dropped=0, failed=3, resent=0),
        unadjudicated=3,
    ),
    "unadjudicated-FirehoseSink": Observed(
        lines=(
            "log-foundry: lost 3 record(s); FirehoseSink could not adjudicate a put_record_batch response (3 record(s) sent, 0 result(s) returned, 0 coded, failed count 1); abandoned, not retried",
        ),
        delivery=Delivery(
            attempts=1,
            cycles=1,
            accepted=0,
            rejected=0,
            dropped=0,
            unresolved=0,
            raised=0,
            unknown=3,
            declined=False,
            skipped=0,
            failed=False,
            refused=None,
            raise_on_failure=None,
            resent=0,
        ),
        counters=(0, 3, 0),
        losses=SinkLosses(dropped=0, failed=3, resent=0),
        unadjudicated=3,
    ),
    "unreadable-2xx-ElasticsearchSink": Observed(
        lines=(
            "log-foundry: lost 2 event(s); ElasticsearchSink could not adjudicate a _bulk response (2 event(s) sent, 0 readable item(s), 0 error(s)); they may have landed; not retried",
        ),
        delivery=Delivery(
            attempts=1,
            cycles=1,
            accepted=0,
            rejected=0,
            dropped=0,
            unresolved=0,
            raised=0,
            unknown=2,
            declined=False,
            skipped=0,
            failed=False,
            refused=None,
            raise_on_failure=None,
            resent=0,
        ),
        counters=(0, 2, 0),
        losses=SinkLosses(dropped=0, failed=2, resent=0),
        unadjudicated=2,
    ),
    "unreadable-2xx-HoneycombSink": Observed(
        lines=(
            "log-foundry: lost 2 event(s); HoneycombSink could not adjudicate a batch response (2 event(s) sent, 0 readable status(es)); they may have landed; not retried",
        ),
        delivery=Delivery(
            attempts=1,
            cycles=1,
            accepted=0,
            rejected=0,
            dropped=0,
            unresolved=0,
            raised=0,
            unknown=2,
            declined=False,
            skipped=0,
            failed=False,
            refused=None,
            raise_on_failure=None,
            resent=0,
        ),
        counters=(0, 2, 0),
        losses=SinkLosses(dropped=0, failed=2, resent=0),
        unadjudicated=2,
    ),
    "unreadable-2xx-OTLPSink": Observed(
        lines=(
            "log-foundry: lost 2 log record(s); OTLPSink could not read the partial-success response; they may have landed; not retried",
        ),
        delivery=Delivery(
            attempts=1,
            cycles=1,
            accepted=0,
            rejected=0,
            dropped=0,
            unresolved=0,
            raised=0,
            unknown=2,
            declined=False,
            skipped=0,
            failed=False,
            refused=None,
            raise_on_failure=None,
            resent=0,
        ),
        counters=(0, 2, 0),
        losses=SinkLosses(dropped=0, failed=2, resent=0),
        unadjudicated=2,
    ),
    "still-failing-SQSSink": Observed(
        lines=(
            "log-foundry: lost 1 message(s); SQSSink, still failing after 2 attempt(s); abandoned",
        ),
        delivery=Delivery(
            attempts=2,
            cycles=1,
            accepted=2,
            rejected=0,
            dropped=0,
            unresolved=1,
            raised=0,
            unknown=0,
            declined=False,
            skipped=0,
            failed=False,
            refused=None,
            raise_on_failure=None,
            resent=0,
        ),
        counters=(0, 1, 0),
        losses=SinkLosses(dropped=0, failed=1, resent=0),
        unadjudicated=0,
    ),
    "still-failing-SNSSink": Observed(
        lines=(
            "log-foundry: lost 1 message(s); SNSSink, still failing after 2 attempt(s); abandoned",
        ),
        delivery=Delivery(
            attempts=2,
            cycles=1,
            accepted=2,
            rejected=0,
            dropped=0,
            unresolved=1,
            raised=0,
            unknown=0,
            declined=False,
            skipped=0,
            failed=False,
            refused=None,
            raise_on_failure=None,
            resent=0,
        ),
        counters=(0, 1, 0),
        losses=SinkLosses(dropped=0, failed=1, resent=0),
        unadjudicated=0,
    ),
    "still-failing-KinesisSink": Observed(
        lines=(
            "log-foundry: lost 1 record(s); KinesisSink, still failing after 2 attempt(s); abandoned",
        ),
        delivery=Delivery(
            attempts=2,
            cycles=1,
            accepted=2,
            rejected=0,
            dropped=0,
            unresolved=1,
            raised=0,
            unknown=0,
            declined=False,
            skipped=0,
            failed=False,
            refused=None,
            raise_on_failure=None,
            resent=0,
        ),
        counters=(0, 1, 0),
        losses=SinkLosses(dropped=0, failed=1, resent=0),
        unadjudicated=0,
    ),
    "still-failing-FirehoseSink": Observed(
        lines=(
            "log-foundry: resent 1 event(s) a lost reply may have landed; they may be duplicated; FirehoseSink",
            "log-foundry: lost 1 record(s); FirehoseSink, still failing after 2 attempt(s); abandoned",
        ),
        delivery=Delivery(
            attempts=2,
            cycles=1,
            accepted=2,
            rejected=0,
            dropped=0,
            unresolved=1,
            raised=0,
            unknown=0,
            declined=False,
            skipped=0,
            failed=False,
            refused=None,
            raise_on_failure=None,
            resent=1,
        ),
        counters=(0, 1, 1),
        losses=SinkLosses(dropped=0, failed=1, resent=1),
        unadjudicated=0,
    ),
    "unread-SQSSink-idempotent": Observed(
        lines=(
            "log-foundry: lost 3 message(s); SQSSink could not adjudicate a send_message_batch reply (3 entry(ies) sent); may have landed, not retried",
        ),
        delivery=Delivery(
            attempts=2,
            cycles=1,
            accepted=0,
            rejected=0,
            dropped=0,
            unresolved=0,
            raised=0,
            unknown=3,
            declined=False,
            skipped=0,
            failed=False,
            refused=None,
            raise_on_failure=None,
            resent=0,
        ),
        counters=(0, 3, 0),
        losses=SinkLosses(dropped=0, failed=3, resent=0),
        unadjudicated=3,
    ),
    "unread-SNSSink-idempotent": Observed(
        lines=(
            "log-foundry: lost 3 message(s); SNSSink could not adjudicate a publish_batch reply (3 entry(ies) sent); may have landed, not retried",
        ),
        delivery=Delivery(
            attempts=2,
            cycles=1,
            accepted=0,
            rejected=0,
            dropped=0,
            unresolved=0,
            raised=0,
            unknown=3,
            declined=False,
            skipped=0,
            failed=False,
            refused=None,
            raise_on_failure=None,
            resent=0,
        ),
        counters=(0, 3, 0),
        losses=SinkLosses(dropped=0, failed=3, resent=0),
        unadjudicated=3,
    ),
    "neither-SQSSink-idempotent": Observed(
        lines=(
            "log-foundry: lost 1 message(s); SQSSink, a send_message_batch reply named neither success nor failure for 1 entry(ies); may have landed, not retried",
        ),
        delivery=Delivery(
            attempts=2,
            cycles=1,
            accepted=2,
            rejected=0,
            dropped=0,
            unresolved=0,
            raised=0,
            unknown=1,
            declined=False,
            skipped=0,
            failed=False,
            refused=None,
            raise_on_failure=None,
            resent=0,
        ),
        counters=(0, 1, 0),
        losses=SinkLosses(dropped=0, failed=1, resent=0),
        unadjudicated=1,
    ),
    "neither-SNSSink-idempotent": Observed(
        lines=(
            "log-foundry: lost 1 message(s); SNSSink, a publish_batch reply named neither success nor failure for 1 entry(ies); may have landed, not retried",
        ),
        delivery=Delivery(
            attempts=2,
            cycles=1,
            accepted=2,
            rejected=0,
            dropped=0,
            unresolved=0,
            raised=0,
            unknown=1,
            declined=False,
            skipped=0,
            failed=False,
            refused=None,
            raise_on_failure=None,
            resent=0,
        ),
        counters=(0, 1, 0),
        losses=SinkLosses(dropped=0, failed=1, resent=0),
        unadjudicated=1,
    ),
    "unadjudicated-KinesisSink-idempotent": Observed(
        lines=(
            "log-foundry: lost 3 record(s); KinesisSink could not adjudicate a put_records response (3 record(s) sent, 0 result(s) returned, 0 coded, failed count 1); abandoned, not retried",
        ),
        delivery=Delivery(
            attempts=2,
            cycles=1,
            accepted=0,
            rejected=0,
            dropped=0,
            unresolved=0,
            raised=0,
            unknown=3,
            declined=False,
            skipped=0,
            failed=False,
            refused=None,
            raise_on_failure=None,
            resent=0,
        ),
        counters=(0, 3, 0),
        losses=SinkLosses(dropped=0, failed=3, resent=0),
        unadjudicated=3,
    ),
    "unadjudicated-FirehoseSink-idempotent": Observed(
        lines=(
            "log-foundry: lost 3 record(s); FirehoseSink could not adjudicate a put_record_batch response (3 record(s) sent, 0 result(s) returned, 0 coded, failed count 1); abandoned, not retried",
        ),
        delivery=Delivery(
            attempts=2,
            cycles=1,
            accepted=0,
            rejected=0,
            dropped=0,
            unresolved=0,
            raised=0,
            unknown=3,
            declined=False,
            skipped=0,
            failed=False,
            refused=None,
            raise_on_failure=None,
            resent=0,
        ),
        counters=(0, 3, 0),
        losses=SinkLosses(dropped=0, failed=3, resent=0),
        unadjudicated=3,
    ),
    "unreadable-2xx-ElasticsearchSink-idempotent": Observed(
        lines=(
            "log-foundry: lost 2 event(s); IdempotentElasticsearchSink could not adjudicate a _bulk response (2 event(s) sent, 0 readable item(s), 0 error(s)); they may have landed; not retried",
        ),
        delivery=Delivery(
            attempts=2,
            cycles=1,
            accepted=0,
            rejected=0,
            dropped=0,
            unresolved=0,
            raised=0,
            unknown=2,
            declined=False,
            skipped=0,
            failed=False,
            refused=None,
            raise_on_failure=None,
            resent=0,
        ),
        counters=(0, 2, 0),
        losses=SinkLosses(dropped=0, failed=2, resent=0),
        unadjudicated=2,
    ),
    "unreadable-2xx-HoneycombSink-idempotent": Observed(
        lines=(
            "log-foundry: lost 2 event(s); IdempotentHoneycombSink could not adjudicate a batch response (2 event(s) sent, 0 readable status(es)); they may have landed; not retried",
        ),
        delivery=Delivery(
            attempts=2,
            cycles=1,
            accepted=0,
            rejected=0,
            dropped=0,
            unresolved=0,
            raised=0,
            unknown=2,
            declined=False,
            skipped=0,
            failed=False,
            refused=None,
            raise_on_failure=None,
            resent=0,
        ),
        counters=(0, 2, 0),
        losses=SinkLosses(dropped=0, failed=2, resent=0),
        unadjudicated=2,
    ),
    "unreadable-2xx-OTLPSink-idempotent": Observed(
        lines=(
            "log-foundry: lost 2 log record(s); IdempotentOTLPSink could not read the partial-success response; they may have landed; not retried",
        ),
        delivery=Delivery(
            attempts=2,
            cycles=1,
            accepted=0,
            rejected=0,
            dropped=0,
            unresolved=0,
            raised=0,
            unknown=2,
            declined=False,
            skipped=0,
            failed=False,
            refused=None,
            raise_on_failure=None,
            resent=0,
        ),
        counters=(0, 2, 0),
        losses=SinkLosses(dropped=0, failed=2, resent=0),
        unadjudicated=2,
    ),
}
"""What each case left at ``a03c1fa9``, pasted from the recording run and never computed."""


@pytest.mark.parametrize("case", list(CASES))
def test_the_run_is_what_it_was(
    case: str,
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
    capsys: pytest.CaptureFixture[str],
) -> None:
    """Every line, count, verdict and resend mark of the run equals its recording."""
    assert _observe(case, monkeypatch, tmp_path, capsys) == EXPECTED[case]


def test_every_row_of_the_table_is_recorded() -> None:
    """A row dropped from the drivers or from the recording is a failure, not a quiet gap."""
    assert sorted(EXPECTED) == sorted(CASES)
    assert len(CASES) == 65
    assert all(sinks for sinks in ROWS.values())
    assert set(IDEMPOTENT_ROWS) <= set(ROWS)


def test_this_file_imports_nothing_from_the_rounds_module() -> None:
    """An expectation here cannot be computed from a helper this file checks."""
    tree = ast.parse(Path(__file__).read_text(encoding="utf-8"))
    imported: list[str] = []
    for node in ast.walk(tree):
        if isinstance(node, ast.ImportFrom):
            imported.extend(f"{node.module}.{alias.name}" for alias in node.names)
        elif isinstance(node, ast.Import):
            imported.extend(alias.name for alias in node.names)
    assert imported, "the premise: the walk reads this file's imports"
    assert [name for name in imported if "_rounds" in name.split(".")] == []
