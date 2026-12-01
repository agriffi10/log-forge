"""SPEC-027 — bounded, interruptible retry: the shared wait and the `Retry-After` clamp.

Every test here is in-process. Timing assertions use generous bounds and assert the *shape*
(returned early / did not return early), never a precise duration.
"""

from __future__ import annotations

import decimal
import fractions
import json
import math
import pathlib
import sys
import threading
import time
import types
from typing import TYPE_CHECKING, Any

import pytest

import log_foundry.sinks._socket as socket_mod
from conftest import retire_process
from log_foundry import _lifecycle
from log_foundry.sinks._engine import emit_via_deliver, stop_signal_of
from log_foundry.sinks._retry import clamp_server_delay, usable_timeout, wait
from log_foundry.sinks.http import DEFAULT_MAX_RETRY_AFTER, HTTPSink
from log_foundry.worker import Worker
from test_sinks_http import FakeOpener, FakeResponse

if TYPE_CHECKING:
    from collections.abc import Callable

# --- FR-001: Retry-After is bounded and sign-checked ---------------------------------------


def test_a_delay_above_the_ceiling_is_clamped() -> None:
    assert clamp_server_delay(86400.0, 30.0) == 30.0


def test_a_delay_at_or_below_the_ceiling_is_honoured_exactly() -> None:
    assert clamp_server_delay(30.0, 30.0) == 30.0
    assert clamp_server_delay(2.5, 30.0) == 2.5


def test_absent_means_fall_back() -> None:
    assert clamp_server_delay(None, 30.0) is None


@pytest.mark.parametrize("value", [-1.0, -0.0, 0.0, math.nan, math.inf, -math.inf])
def test_an_unusable_delay_falls_back_to_exponential_backoff(value: float) -> None:
    """``NaN`` is why the test is ``not (value > 0)`` and not ``value <= 0``."""
    assert clamp_server_delay(value, 30.0) is None


def test_the_ceiling_is_the_callers() -> None:
    assert clamp_server_delay(120.0, 300.0) == 120.0
    assert clamp_server_delay(120.0, 5.0) == 5.0


def test_a_hostile_retry_after_never_reaches_sleep(monkeypatch) -> None:
    """Unbounded, ``Retry-After: 86400`` stalled all logging for a day."""
    slept: list[float] = []
    monkeypatch.setattr("log_foundry.sinks._retry.time.sleep", slept.append)

    sink = HTTPSink(
        "http://x",
        max_retries=1,
        max_retry_after=30.0,
        opener=FakeOpener([FakeResponse(429, b"", {"Retry-After": "86400"})]),
    )
    with pytest.raises(Exception):  # noqa: B017 — SinkDeliveryError; the raise is SPEC-026's
        sink.emit([{"a": 1}])

    assert slept == [30.0]


def test_a_negative_retry_after_does_not_raise_into_the_caller(monkeypatch) -> None:
    """``time.sleep(-1)`` raises ``ValueError``; on the orphan path that reached the caller."""
    slept: list[float] = []
    monkeypatch.setattr("log_foundry.sinks._retry.time.sleep", slept.append)

    sink = HTTPSink(
        "http://x",
        max_retries=1,
        opener=FakeOpener([FakeResponse(503, b"", {"Retry-After": "-5"})]),
    )
    with pytest.raises(Exception):  # noqa: B017 — SinkDeliveryError, never ValueError
        sink.emit([{"a": 1}])

    assert slept == [0.1], "fell back to the sink's own backoff for attempt 0"


def test_an_http_date_retry_after_still_falls_back(monkeypatch) -> None:
    slept: list[float] = []
    monkeypatch.setattr("log_foundry.sinks._retry.time.sleep", slept.append)

    sink = HTTPSink(
        "http://x",
        max_retries=1,
        opener=FakeOpener(
            [FakeResponse(503, b"", {"Retry-After": "Wed, 21 Oct 2026 07:28:00 GMT"})]
        ),
    )
    with pytest.raises(Exception):  # noqa: B017
        sink.emit([{"a": 1}])

    assert slept == [0.1]


def test_max_retry_after_is_a_keyword_with_a_documented_default() -> None:
    assert HTTPSink("http://x").max_retry_after == DEFAULT_MAX_RETRY_AFTER
    assert HTTPSink("http://x", max_retry_after=5.0).max_retry_after == 5.0


def test_every_platform_subclass_inherits_the_ceiling() -> None:
    """Tied to the derived HTTP-subclass population (SPEC-056 FR-005), so nothing is left out."""
    from log_foundry.sinks.datadog import DatadogSink
    from log_foundry.sinks.elasticsearch import ElasticsearchSink, OpenSearchSink
    from log_foundry.sinks.honeycomb import HoneycombSink
    from log_foundry.sinks.loki import LokiSink
    from log_foundry.sinks.newrelic import NewRelicSink
    from log_foundry.sinks.otlp import OTLPSink
    from log_foundry.sinks.splunk import SplunkHECSink
    from test_public_surface import _http_sink_subclasses

    built = [
        DatadogSink("k", max_retry_after=7.0),
        SplunkHECSink("http://x", "t", max_retry_after=7.0),
        NewRelicSink("k", max_retry_after=7.0),
        HoneycombSink("k", "d", max_retry_after=7.0),
        LokiSink("http://x", max_retry_after=7.0),
        ElasticsearchSink("http://x", index="i", max_retry_after=7.0),
        OpenSearchSink("http://x", index="i", max_retry_after=7.0),
        OTLPSink(max_retry_after=7.0),
    ]
    for sink in built:
        assert sink.max_retry_after == 7.0, type(sink).__name__
    names = {type(sink).__name__ for sink in built}
    derived = {cls.name for _, cls in _http_sink_subclasses()}
    assert names == derived, f"the list and the population differ: {names ^ derived}"


# --- FR-002: a wait is interruptible --------------------------------------------------------


def _run_bounded(fn, bound: float = 2.0) -> bool:
    """Run ``fn`` on a thread; ``True`` if it finished inside ``bound``.

    Deliberately not a bare call with an elapsed-time assertion: against an *uninterruptible*
    wait that would block the test for the full delay, which reads in CI as a hung run rather
    than a regression. A join with a timeout fails in ``bound`` seconds either way.
    """
    thread = threading.Thread(target=fn, daemon=True)
    thread.start()
    thread.join(bound)
    return not thread.is_alive()


def test_wait_returns_early_when_the_signal_is_set() -> None:
    stop = threading.Event()
    stop.set()
    assert _run_bounded(lambda: wait(30.0, stop)), "a set signal must not be waited out"


def test_wait_waits_when_the_signal_is_clear() -> None:
    stop = threading.Event()
    started = time.monotonic()
    wait(0.05, stop)
    assert time.monotonic() - started >= 0.04


def test_wait_with_no_signal_sleeps(monkeypatch) -> None:
    """A sink used standalone backs off exactly as it did before this spec."""
    slept: list[float] = []
    monkeypatch.setattr("log_foundry.sinks._retry.time.sleep", slept.append)
    wait(2.5, None)
    assert slept == [2.5]


@pytest.mark.parametrize("delay", [0.0, -1.0, math.nan, math.inf])
def test_wait_ignores_an_unusable_delay(delay: float, monkeypatch) -> None:
    """Total: a backoff computed from arithmetic must not become an exception on the drain thread."""
    monkeypatch.setattr(
        "log_foundry.sinks._retry.time.sleep",
        lambda _s: pytest.fail("an unusable delay must not reach sleep"),
    )
    wait(delay, None)
    wait(delay, threading.Event())


def _own(sink: object) -> object:
    """The stop signal the library made for ``sink``, its own (SPEC-098), or ``None``."""
    entry = _lifecycle._state._signals.get(id(sink))
    return None if entry is None else entry[1]


def test_the_worker_hands_the_sink_its_stop_signal() -> None:
    """Since SPEC-098 the sink is handed its own event, not the worker's ``_stop``."""
    sink = HTTPSink("http://x", opener=FakeOpener())
    worker = Worker(sink, batch_size=1)
    try:
        assert sink.log_foundry_stop_signal is _own(sink)
        assert sink.log_foundry_stop_signal is not worker._stop
    finally:
        worker.stop()


def test_a_sink_with_no_stop_signal_attribute_is_left_alone() -> None:
    class Plain:
        def emit(self, batch: list[dict[str, object]]) -> None: ...
        def close(self) -> None: ...

    sink = Plain()
    worker = Worker(sink, batch_size=1)
    try:
        assert not hasattr(sink, "log_foundry_stop_signal")
    finally:
        worker.stop()


def test_a_sink_that_refuses_the_signal_does_not_stop_the_worker(capsys) -> None:
    """Losing interruptibility is a degradation; failing to start the worker is an outage."""

    class Stubborn:
        log_foundry_stop_signal = None

        def __setattr__(self, name: str, value: object) -> None:
            raise AttributeError("read-only")

        def emit(self, batch: list[dict[str, object]]) -> None: ...
        def close(self) -> None: ...

    worker = Worker(Stubborn(), batch_size=1)
    try:
        assert worker._thread.is_alive()
    finally:
        worker.stop()
    assert "handing the sink its stop signal" in capsys.readouterr().err


def test_the_socket_transport_backoff_is_interruptible(monkeypatch) -> None:
    from test_sinks_syslog import RefusingSocket

    monkeypatch.setattr(socket_mod, "_make_udp", lambda host: RefusingSocket())
    transport = socket_mod.SocketTransport("h", 1, transport="udp", max_retries=3)
    transport.log_foundry_stop_signal = threading.Event()
    transport.log_foundry_stop_signal.set()

    outcome: list[str] = []

    def send() -> None:
        try:
            emit_via_deliver(transport, [{"x": 1}])
        except Exception as err:
            outcome.append(type(err).__name__)

    assert _run_bounded(send), "4 attempts of uninterruptible backoff would take ~1.5s"
    assert outcome == ["SinkDeliveryError"]
    assert transport.failed == 1, "the message is still abandoned and counted"


def test_shutdown_is_not_held_by_a_sink_mid_backoff() -> None:
    """The measured symptom: shutdown() blocked 22s because a log endpoint asked it to."""
    sink = HTTPSink(
        "http://x",
        max_retries=3,
        max_retry_after=30.0,
        opener=FakeOpener([FakeResponse(503, b"", {"Retry-After": "30"})]),
    )
    worker = Worker(sink, batch_size=1, max_retries=0)
    worker.submit([{"a": 1}])
    time.sleep(0.2)  # let the drain thread reach the backoff

    assert _run_bounded(worker.stop, bound=5.0), "held by the sink's backoff"


# --- FR-002 (Phase 2): every retrying sink waits through the shared helper ------------------
#
# SPEC-027's derived roster of modules holding a ``for attempt in range`` loop found eleven, then
# none once SPEC-073 and SPEC-074 put every retrying sink on the delivery engine. Its pin and its
# two tests are replaced by the derived check below — only the engine waits — and the engine's
# own loop is checked to wait through the shared helper.

WAIT_EXCLUSIONS: dict[str, str] = {
    "_engine": "the delivery engine, the one module that waits between delivery rounds",
    "_retry": "defines wait itself",
    "pubsub": "waits on its own futures while resolving them, which is not a retry backoff",
    "_socket": (
        "it waits for the peer's acknowledgement of its own frames, which is not a retry backoff"
    ),
    "kafka": "it waits on its own delivery reports, which is not a retry backoff",
}
"""The modules :func:`_waiting_modules` may find, each with its reason (SPEC-074 FR-006)."""


def _waiting_modules(root: pathlib.Path) -> set[str]:
    """Every module under ``root`` that calls ``wait`` or assigns a backoff constant.

    A call to the bare name ``wait`` or to ``_retry.wait``, and an assignment to a name ending in
    ``BACKOFF_BASE``. ``threading.Event.wait`` on an attribute (``self._stop.wait``) is not a call
    to the shared helper and is not counted.
    """
    import ast

    found: set[str] = set()
    for path in sorted(root.glob("*.py")):
        for node in ast.walk(ast.parse(path.read_text(encoding="utf-8"))):
            calls_wait = isinstance(node, ast.Call) and (
                (isinstance(node.func, ast.Name) and node.func.id == "wait")
                or (
                    isinstance(node.func, ast.Attribute)
                    and node.func.attr == "wait"
                    and isinstance(node.func.value, ast.Name)
                    and node.func.value.id == "_retry"
                )
            )
            targets = (
                node.targets
                if isinstance(node, ast.Assign)
                else [node.target]
                if isinstance(node, ast.AnnAssign)
                else []
            )
            backs_off = any(
                isinstance(target, ast.Name) and target.id.endswith("BACKOFF_BASE")
                for target in targets
            )
            if calls_wait or backs_off:
                found.add(path.stem)
                break
    return found


def test_only_the_engine_waits_or_backs_off() -> None:
    """SPEC-074 FR-006: no sinks module but the named exclusions waits or holds a backoff."""
    import log_foundry

    root = pathlib.Path(log_foundry.__file__).parent / "sinks"
    found = _waiting_modules(root)
    assert set(WAIT_EXCLUSIONS) <= found | {"_retry"}, "an exclusion no longer waits: drop it"
    assert found - set(WAIT_EXCLUSIONS) == set()


@pytest.mark.parametrize(
    ("source", "found"),
    [
        ("from x import wait\ndef f():\n    wait(1.0)\n", True),
        ("from x import _retry\ndef f():\n    _retry.wait(1.0, None)\n", True),
        ("_BACKOFF_BASE = 0.1\n", True),
        ("BACKOFF_BASE: float = 0.1\n", True),
        ("def f(self):\n    self._stop.wait(1.0)\n", False),
        ("def f():\n    sleep_less = 1\n", False),
    ],
    ids=["bare-wait", "retry-wait", "backoff", "annotated-backoff", "event-wait", "silent"],
)
def test_the_wait_scan_finds_each_plant(source: str, found: bool, tmp_path) -> None:
    (tmp_path / "m.py").write_text(source, encoding="utf-8")
    assert (_waiting_modules(tmp_path) == {"m"}) is found


def test_the_engines_round_loop_waits_through_the_shared_wait() -> None:
    """SPEC-073 FR-005: the engine's round loop joins the check that a retry loop waits idly.

    ``_engine._run``'s ``while`` loop is the one resend loop for every sink on the engine; it
    waits through ``_wait``, which calls ``_retry.wait`` on the stop event.
    """
    import ast
    import pathlib as _pathlib

    import log_foundry

    tree = ast.parse(
        (_pathlib.Path(log_foundry.__file__).parent / "sinks" / "_engine.py").read_text()
    )
    functions = {node.name: node for node in tree.body if isinstance(node, ast.FunctionDef)}
    loops = [node for node in ast.walk(functions["_run"]) if isinstance(node, ast.While)]
    assert len(loops) == 1, "the engine has one round loop"
    assert any(
        isinstance(call, ast.Call) and isinstance(call.func, ast.Name) and call.func.id == "_wait"
        for call in ast.walk(loops[0])
    ), "the round loop waits through _wait"
    assert any(
        isinstance(call, ast.Call)
        and isinstance(call.func, ast.Attribute)
        and call.func.attr == "wait"
        and isinstance(call.func.value, ast.Name)
        and call.func.value.id == "_retry"
        for call in ast.walk(functions["_wait"])
    ), "and _wait waits through _retry.wait"


def test_every_engine_sink_declares_a_stop_signal() -> None:
    """SPEC-027's rule restated over the engine sinks: each offers the engine a stop signal.

    The engine waits on the sink's ``log_foundry_stop_signal`` when it runs one inline (the
    adapter, the orphan path), so a sink without it backs off uninterruptibly there. ``NATSSink``
    is named: it takes no ``max_retries``, so the adapter gives it one round and no wait.
    """
    import ast

    from test_engine_sinks_roster import SINKS, engine_sink_findings

    sinks, _ = engine_sink_findings(SINKS)
    missing = []
    for path in sorted(SINKS.glob("*.py")):
        for node in ast.walk(ast.parse(path.read_text(encoding="utf-8"))):
            if not isinstance(node, ast.ClassDef) or node.name not in sinks - {"NATSSink"}:
                continue
            if "self.log_foundry_stop_signal" not in ast.unparse(node):
                missing.append(node.name)
    assert missing == [], f"no log_foundry_stop_signal: {missing}"


def test_no_sink_calls_time_sleep_directly() -> None:
    """A lint on the idiom: a new `time.sleep` in a retry loop is uninterruptible again."""
    import ast
    import pathlib

    import log_foundry

    root = pathlib.Path(log_foundry.__file__).parent / "sinks"
    offenders: list[str] = []
    for path in sorted(root.glob("*.py")):
        if path.name == "_retry.py":  # the one module allowed to sleep
            continue
        offenders.extend(
            f"{path.name}:{node.lineno}"
            for node in ast.walk(ast.parse(path.read_text()))
            if isinstance(node, ast.Call)
            and (
                # ``time.sleep(...)`` and ``from time import sleep; sleep(...)`` alike — the
                # second form would otherwise slip past a lint that only matches attributes.
                (isinstance(node.func, ast.Attribute) and node.func.attr == "sleep")
                or (isinstance(node.func, ast.Name) and node.func.id == "sleep")
            )
        )
    assert offenders == [], f"uninterruptible sleeps: {offenders}"


def _one_of_each_retrying_sink(monkeypatch) -> list[object]:
    """A constructed instance of every sink with a retry loop, with fake transports."""
    from log_foundry.sinks.clickhouse import ClickHouseSink
    from log_foundry.sinks.eventhubs import AzureEventHubsSink
    from log_foundry.sinks.firehose import FirehoseSink
    from log_foundry.sinks.kinesis import KinesisSink
    from log_foundry.sinks.mongodb import MongoDBSink
    from log_foundry.sinks.postgres import PostgresSink
    from log_foundry.sinks.rabbitmq import RabbitMQSink
    from log_foundry.sinks.redis import RedisStreamsSink
    from log_foundry.sinks.sns import SNSSink
    from log_foundry.sinks.sqs import SQSSink
    from log_foundry.sinks.syslog import SyslogSink
    from test_sinks_clickhouse import FakeClickHouse
    from test_sinks_eventhubs import FakeProducer
    from test_sinks_firehose import FakeFirehose
    from test_sinks_kinesis import FakeKinesis
    from test_sinks_mongodb import FakeCollection, FakeMongoClient
    from test_sinks_postgres import FakeConnection as FakePG
    from test_sinks_rabbitmq import FakeConnection as FakeAMQP
    from test_sinks_redis import FakeRedis
    from test_sinks_sns import FakeSNS
    from test_sinks_sqs import FakeSQSClient
    from test_sinks_syslog import FakeSocket

    monkeypatch.setattr(socket_mod, "_make_udp", lambda host: FakeSocket())
    # SPEC-071 FR-002: the sink resolves `EventData` at construction, extra or not.
    monkeypatch.setattr("log_foundry.sinks.eventhubs._event_data_cls", lambda: lambda body: body)
    return [
        HTTPSink("http://x", opener=FakeOpener()),
        SyslogSink("h", transport="udp"),
        RedisStreamsSink("s", client=FakeRedis()),
        PostgresSink("logs", connection=FakePG()),
        ClickHouseSink("logs", client=FakeClickHouse()),
        MongoDBSink(client=FakeMongoClient(FakeCollection()), database="d", collection="c"),
        RabbitMQSink(exchange="e", routing_key="r", connection=FakeAMQP()),
        AzureEventHubsSink(producer=FakeProducer()),
        SQSSink("https://q/x", client=FakeSQSClient()),
        KinesisSink("s", client=FakeKinesis()),
        FirehoseSink("s", client=FakeFirehose()),
        SNSSink("arn", client=FakeSNS()),
    ]


def test_every_retrying_sink_accepts_a_stop_signal(monkeypatch) -> None:
    """The worker probes by name; a sink without the attribute silently keeps sleeping."""
    for sink in _one_of_each_retrying_sink(monkeypatch):
        assert hasattr(sink, "log_foundry_stop_signal"), type(sink).__name__
        assert sink.log_foundry_stop_signal is None, f"{type(sink).__name__} starts uninterruptible"


def test_the_worker_reaches_every_retrying_sink(monkeypatch) -> None:
    """The wiring is what makes the attribute worth having."""
    for sink in _one_of_each_retrying_sink(monkeypatch):
        worker = Worker(sink, batch_size=1)
        try:
            held = sink.log_foundry_stop_signal
            assert held is not None and held is _own(sink), type(sink).__name__
        finally:
            worker.stop()


def test_the_socket_backed_sinks_pass_the_signal_to_their_transport(monkeypatch) -> None:
    """The signal reaches what waits: the engine run over each socket-backed sink.

    Since SPEC-074 the engine waits, reading the run's sink statically: ``SyslogSink`` itself,
    which forwards ``deliver`` to its transport, and for socket-mode ``LogstashSink`` the transport
    its ``emit`` runs the engine over, and for its HTTP mode the ``HTTPSink``.
    """
    from log_foundry.sinks.logstash import LogstashSink
    from log_foundry.sinks.syslog import SyslogSink
    from test_sinks_syslog import FakeSocket

    monkeypatch.setattr(socket_mod, "_make_udp", lambda host: FakeSocket())
    monkeypatch.setattr(socket_mod, "_make_tcp", lambda host, port, timeout: FakeSocket())

    for sink, backend in (
        (SyslogSink("h", transport="udp"), lambda s: s),
        (LogstashSink(host="h", port=1), lambda s: s._socket),
        (LogstashSink(url="http://x", opener=FakeOpener()), lambda s: s._http),
    ):
        worker = Worker(sink, batch_size=1)
        try:
            held = backend(sink).log_foundry_stop_signal
            assert held is not None and held is _own(sink), type(sink).__name__
        finally:
            worker.stop()


def test_sentry_forwards_to_its_http_fallback() -> None:
    from log_foundry.sinks.sentry import SentrySink

    sink = SentrySink("http://k@sentry.local/1", backend="http", opener=FakeOpener())
    worker = Worker(sink, batch_size=1)
    try:
        held = None if sink._http is None else sink._http.log_foundry_stop_signal
        assert held is not None and held is _own(sink)
    finally:
        worker.stop()


def _drain_one(sink) -> float:
    """Submit one span through a real worker and time how long shutdown takes."""
    worker = Worker(sink, batch_size=1, max_retries=0)
    worker.submit([{"a": 1}])
    time.sleep(0.2)  # let the drain thread reach the sink's backoff
    started = time.monotonic()
    finished = _run_bounded(worker.stop, bound=6.0)
    return time.monotonic() - started if finished else float("inf")


def test_a_long_sink_backoff_does_not_hold_shutdown() -> None:
    """One drain thread, so a sink's backoff is a global pause — and it spans shutdown()."""
    from log_foundry.sinks import _engine
    from log_foundry.sinks.redis import RedisStreamsSink
    from test_sinks_redis import FakeRedis

    original = _engine.BACKOFF_BASE
    _engine.BACKOFF_BASE = 20.0  # type: ignore[misc]  # one backoff far exceeds the bound
    try:
        sink = RedisStreamsSink("s", client=FakeRedis(fail=True), max_retries=3)
        assert _drain_one(sink) < 6.0, "shutdown waited out the sink's backoff"
    finally:
        _engine.BACKOFF_BASE = original  # type: ignore[misc]


def test_a_standalone_sink_backs_off_exactly_as_before(monkeypatch) -> None:
    """No worker, no signal — the pre-SPEC-027 behaviour, unchanged."""
    from log_foundry.sinks.base import SinkDeliveryError
    from log_foundry.sinks.redis import RedisStreamsSink
    from test_sinks_redis import FakeRedis

    slept: list[float] = []
    monkeypatch.setattr("log_foundry.sinks._retry.time.sleep", slept.append)

    sink = RedisStreamsSink("s", client=FakeRedis(fail=True), max_retries=2)
    assert sink.log_foundry_stop_signal is None
    with pytest.raises(SinkDeliveryError):
        sink.emit([{"a": 1}])
    assert slept == [0.1, 0.2], "1 + 2 retries, doubling"


# --- FR-003: SQSSink backs off between attempts ---------------------------------------------


def _sqs_slept(monkeypatch, client, **kwargs) -> list[float]:
    from log_foundry.sinks.sqs import SQSSink

    slept: list[float] = []
    monkeypatch.setattr("log_foundry.sinks._retry.time.sleep", slept.append)
    sink = SQSSink("https://q/x", client=client, **kwargs)
    try:
        sink.emit([{"log_id": "a"}])
    except Exception:  # SPEC-026's raise; this test is about the waits
        pass
    return slept


def test_sqs_separates_attempts_by_a_growing_delay(monkeypatch) -> None:
    """It was alone in re-sending immediately, while naming throttling as the retryable case."""
    from test_sinks_sqs_fifo import FaultingClient

    slept = _sqs_slept(
        monkeypatch, FaultingClient(sender_fault=False, code="Throttled"), max_retries=3
    )
    assert slept == [0.1, 0.2, 0.4], "one wait before each retry, none before giving up"


def test_a_first_attempt_that_succeeds_never_waits(monkeypatch) -> None:
    from test_sinks_sqs import FakeSQSClient

    assert _sqs_slept(monkeypatch, FakeSQSClient()) == []


def test_a_sender_fault_is_abandoned_with_no_backoff_first(monkeypatch) -> None:
    """SPEC-016 FR-006 abandons on the attempt that observed it; a wait would be pure delay."""
    from test_sinks_sqs_fifo import FaultingClient

    assert _sqs_slept(monkeypatch, FaultingClient(sender_fault=True), max_retries=3) == []


def test_the_sqs_backoff_is_interruptible() -> None:
    from log_foundry.sinks import _engine
    from log_foundry.sinks.sqs import SQSSink
    from test_sinks_sqs_fifo import FaultingClient

    original = _engine.BACKOFF_BASE
    _engine.BACKOFF_BASE = 20.0  # type: ignore[misc]
    try:
        sink = SQSSink("https://q/x", client=FaultingClient(sender_fault=False), max_retries=3)
        assert _drain_one(sink) < 6.0
    finally:
        _engine.BACKOFF_BASE = original  # type: ignore[misc]


def test_a_wrapper_forwards_the_signal_to_what_actually_waits(monkeypatch) -> None:
    """Set on a wrapper the signal reaches nothing — the defect moved, not fixed."""
    from log_foundry.sinks.filtering import FilteringSink
    from log_foundry.sinks.multi import MultiSink
    from log_foundry.sinks.syslog import SyslogSink
    from log_foundry.sinks.transform import TransformSink
    from test_sinks_syslog import FakeSocket

    monkeypatch.setattr(socket_mod, "_make_udp", lambda host: FakeSocket())
    inner = SyslogSink("h", transport="udp")
    http = HTTPSink("http://x", opener=FakeOpener())

    for wrapper, leaves in (
        (MultiSink(inner, http), (inner, http)),
        (FilteringSink(http), (http,)),
        (TransformSink(http, lambda e: e), (http,)),
    ):
        http.log_foundry_stop_signal = None
        inner.log_foundry_stop_signal = None
        worker = Worker(wrapper, batch_size=1)
        try:
            own = _own(wrapper)
            assert own is not None, type(wrapper).__name__
            for leaf in leaves:
                assert leaf.log_foundry_stop_signal is own, type(wrapper).__name__
            if inner in leaves:
                assert stop_signal_of(inner) is own, (
                    "and the engine, which waits for SyslogSink, reads it there (SPEC-074)"
                )
        finally:
            worker.stop()


def test_a_child_that_refuses_the_signal_does_not_stop_its_siblings(capsys) -> None:
    from log_foundry.sinks.multi import MultiSink

    class Stubborn:
        log_foundry_stop_signal = None

        def __setattr__(self, name: str, value: object) -> None:
            raise AttributeError("read-only")

        def emit(self, batch: list[dict[str, object]]) -> None: ...
        def close(self) -> None: ...

    willing = HTTPSink("http://x", opener=FakeOpener())
    multi = MultiSink(Stubborn(), willing)
    worker = Worker(multi, batch_size=1)
    try:
        own = _own(multi)
        assert own is not None and willing.log_foundry_stop_signal is own, "the sibling got it"
    finally:
        worker.stop()
    assert "handing a MultiSink child its stop signal" in capsys.readouterr().err


# --- FR-004: shutdown() cannot block forever ------------------------------------------------


class _WedgedSink:
    """A sink whose ``emit`` blocks until released — a network call with a generous timeout."""

    def __init__(self) -> None:
        self.release = threading.Event()
        self.entered = threading.Event()
        self.closed = 0

    def emit(self, batch: list[dict[str, object]]) -> None:
        self.entered.set()
        self.release.wait(30.0)

    def close(self) -> None:
        self.closed += 1


def test_shutdown_returns_within_its_bound_on_a_blocked_drain() -> None:
    sink = _WedgedSink()
    worker = Worker(sink, batch_size=1)
    worker.submit([{"a": 1}])
    assert sink.entered.wait(2.0), "the drain thread is inside emit"
    try:
        started = time.monotonic()
        assert _run_bounded(lambda: worker.stop(timeout=0.5), bound=5.0)
        assert time.monotonic() - started < 5.0
    finally:
        sink.release.set()


def test_an_expired_shutdown_is_recorded_and_announced(capsys) -> None:
    sink = _WedgedSink()
    worker = Worker(sink, batch_size=1)
    worker.submit([{"a": 1}])
    assert sink.entered.wait(2.0)
    try:
        worker.stop(timeout=0.2)
        health = worker.health()
        err = capsys.readouterr().err
    finally:
        sink.release.set()

    assert health.stopped_reason == "ShutdownTimeout"
    assert "shutdown timed out" in err
    assert err.count("\n") == 1, "one line"


def test_an_expired_shutdown_leaves_the_sink_open() -> None:
    """The drain thread may still be inside emit; closing under it corrupts rather than delays."""
    sink = _WedgedSink()
    worker = Worker(sink, batch_size=1)
    worker.submit([{"a": 1}])
    assert sink.entered.wait(2.0)
    try:
        retire_process(worker, timeout=0.2)
        assert sink.closed == 0
    finally:
        sink.release.set()


def test_an_expired_shutdown_does_not_overwrite_a_terminal_reason() -> None:
    """A thread that died on SystemExit is worse news than the timeout that followed it."""
    sink = _WedgedSink()
    worker = Worker(sink, batch_size=1)
    worker.submit([{"a": 1}])
    assert sink.entered.wait(2.0)
    with worker._lock:
        worker.stopped_reason = "SystemExit"
    try:
        worker.stop(timeout=0.2)
        assert worker.health().stopped_reason == "SystemExit"
    finally:
        sink.release.set()


def test_a_normal_shutdown_is_unaffected() -> None:
    from conftest import FakeSink

    sink = FakeSink()
    worker = Worker(sink, batch_size=1)
    worker.submit([{"a": 1}])
    worker.stop()
    health = worker.health()

    assert health.stopped_reason is None
    assert [e["a"] for e in sink.events] == [1]
    worker.stop()  # still idempotent


def test_the_public_shutdown_takes_a_timeout() -> None:
    import inspect

    import log_foundry
    from log_foundry.worker import DEFAULT_SHUTDOWN_TIMEOUT

    signature = inspect.signature(log_foundry.shutdown)
    assert signature.parameters["timeout"].default == DEFAULT_SHUTDOWN_TIMEOUT


def test_the_atexit_path_forwards_a_bounded_timeout(monkeypatch) -> None:
    """An unbounded join in an atexit handler is a process that will not exit."""
    import log_foundry
    from log_foundry.worker import DEFAULT_SHUTDOWN_TIMEOUT

    seen: list[float | None] = []

    class SpyWorker:
        _epoch = 0  # the count at its build, which the stored state's move reads (SPEC-078)
        _lock = threading.RLock()  # the two locks SPEC-097's ownership oracle reads
        _queue = types.SimpleNamespace(mutex=threading.RLock())

        def claim_stop(self, deadline: float | None) -> bool:
            return True

        def stop(self, timeout: float | None = None, *, claimed: bool | None = None) -> None:
            seen.append(timeout)

    monkeypatch.setattr(_lifecycle._state, "_worker", SpyWorker())

    _lifecycle._shutdown_worker()  # what the exit drain calls: no timeout argument
    log_foundry.shutdown()  # and what a caller gets by default
    log_foundry.shutdown(timeout=None)  # None is still available on request

    assert seen == [DEFAULT_SHUTDOWN_TIMEOUT, DEFAULT_SHUTDOWN_TIMEOUT, None]


# --- review follow-ups ----------------------------------------------------------------------


@pytest.mark.parametrize("ceiling", [0.0, -1.0, math.nan])
def test_an_unusable_ceiling_falls_back_rather_than_defeating_the_clamp(ceiling: float) -> None:
    """A zero ceiling returned 0.0 (a hot retry loop); a NaN one made ``min`` return the value."""
    assert clamp_server_delay(86400.0, ceiling) is None


def test_a_zero_max_retry_after_does_not_produce_a_hot_retry_loop(monkeypatch) -> None:
    """The obvious way to lower the ceiling for a tight deadline must not remove the backoff."""
    slept: list[float] = []
    monkeypatch.setattr("log_foundry.sinks._retry.time.sleep", slept.append)

    sink = HTTPSink(
        "http://x",
        max_retries=2,
        max_retry_after=0.0,
        opener=FakeOpener([FakeResponse(429, b"", {"Retry-After": "60"})]),
    )
    with pytest.raises(Exception):  # noqa: B017
        sink.emit([{"a": 1}])

    assert slept == [0.1, 0.2], "fell back to exponential backoff, not to no backoff"


def test_a_huge_finite_delay_does_not_raise_on_the_drain_thread(monkeypatch) -> None:
    """``time.sleep(1e18)`` raises OverflowError; "total" has to mean total."""
    from log_foundry.sinks._retry import MAX_WAIT

    slept: list[float] = []
    monkeypatch.setattr("log_foundry.sinks._retry.time.sleep", slept.append)
    wait(1e18, None)
    assert slept == [MAX_WAIT]

    # The Event branch overflows too, and must be exercised *unset* — a set flag returns
    # without ever looking at the timeout, so setting it first tests nothing.
    errors: list[str] = []

    stop = threading.Event()

    def waiting_on(event: threading.Event) -> None:
        try:
            wait(1e18, event)
        except BaseException as err:
            errors.append(type(err).__name__)

    thread = threading.Thread(target=waiting_on, args=(stop,), daemon=True)
    thread.start()
    thread.join(0.3)
    assert errors == [], "Event.wait overflows past the platform's time_t too"
    assert thread.is_alive(), "and is still waiting out the capped delay, not returning early"
    stop.set()  # released rather than left parked on an 86,400 s wait for the session
    thread.join(2.0)


def test_a_later_shutdown_closes_a_sink_an_expired_one_left_open() -> None:
    """One expiry used to mean the sink was never closed for the life of the process."""
    sink = _WedgedSink()
    worker = Worker(sink, batch_size=1)
    worker.submit([{"a": 1}])
    assert sink.entered.wait(2.0)

    retire_process(worker, timeout=0.2)
    assert sink.closed == 0, "not while the thread is still inside emit"

    sink.release.set()
    worker._thread.join(5.0)
    retire_process(worker, timeout=1.0)
    assert sink.closed == 1, "the close was deferred, not abandoned"

    retire_process(worker, timeout=1.0)
    assert sink.closed == 1, "and still idempotent"


def test_a_deferred_close_does_not_re_drain() -> None:
    """The once-only flag still holds: a second call closes, it does not emit again."""
    sink = _WedgedSink()
    worker = Worker(sink, batch_size=1)
    worker.submit([{"a": 1}])
    assert sink.entered.wait(2.0)
    retire_process(worker, timeout=0.2)
    sink.release.set()
    worker._thread.join(5.0)

    calls_before = sink.entered.is_set()
    worker.submit([{"b": 2}])  # nothing consumes this now
    retire_process(worker, timeout=1.0)

    assert calls_before and sink.closed == 1


def test_the_expired_shutdown_line_counts_what_is_still_queued(capsys) -> None:
    """Submissions, not events and not entries: the sentinel `stop()` queued is not counted.

    The queue holds one entry per span plus internal markers. Until SPEC-068 FR-001 the line read
    `lost 3 item(s)` here — the two queued spans and the `_SHUTDOWN` sentinel — and announced
    them lost while the wedged emit could still return; it now names them as still queued.
    """
    sink = _WedgedSink()
    worker = Worker(sink, batch_size=1)
    worker.submit([{"a": 1}, {"a": 2}])  # one item, two events
    assert sink.entered.wait(2.0)
    worker.submit([{"b": 1}])
    worker.submit([{"c": 1}])
    try:
        worker.stop(timeout=0.2)
        err = capsys.readouterr().err
    finally:
        sink.release.set()

    assert "lost 1 drain(s)" not in err, "nothing counted a 'drain'"
    # 2 submissions still queued; the _SHUTDOWN sentinel is not one. Asserted exactly, because a
    # count nobody checks is how "lost 1 drain(s)" survived the first round of tests.
    assert "; 2 submission(s) still queued" in err
    assert "item(s)" not in err, "the queue is no longer announced as lost items"
    # The batch inside the wedged emit is reported separately as in flight (SPEC-062 FR-005),
    # so the narrowing is to the figure this test is about: the queued count is spans, never
    # the events inside them.
    assert "lost 2 event(s)" not in err, "the queue counts spans, not the events inside them"
    assert "shutdown timed out after 0.2s" in err


def test_the_timeout_in_the_line_is_not_taken_on_the_callers_word(capsys) -> None:
    """``timeout`` is caller data, so its ``__str__`` is not the library's to trust (arch §6)."""
    from log_foundry.worker import _bounded_seconds

    class Hostile:
        def __str__(self) -> str:
            return "0\nlog-foundry: forged line"

    assert _bounded_seconds(Hostile()) == "?"  # type: ignore[arg-type]
    assert _bounded_seconds(None) == "no timeout"
    assert _bounded_seconds(0.25) == "0.25s"


def _delays_for(sink, batch, monkeypatch) -> list[float]:
    """Record the delays a sink waits between attempts, without waiting them."""
    module = type(sink).__module__
    slept: list[float] = []
    if hasattr(sys.modules[module], "wait"):
        monkeypatch.setattr(f"{module}.wait", lambda delay, _stop=None: slept.append(delay))
    monkeypatch.setattr(
        "log_foundry.sinks._retry.wait", lambda delay, _stop=None: slept.append(delay)
    )
    try:
        sink.emit(batch)
    except Exception:  # SPEC-026's raise; this test is about the waits
        pass
    return slept


def test_the_three_aws_stream_sinks_back_off_between_attempts(monkeypatch) -> None:
    """The AST lint proves a ``wait`` call exists; only this proves it is in the right place."""
    from log_foundry.sinks.firehose import FirehoseSink
    from log_foundry.sinks.kinesis import KinesisSink
    from log_foundry.sinks.sns import SNSSink
    from test_sinks_firehose import FakeFirehose
    from test_sinks_kinesis import FakeKinesis
    from test_sinks_sns import FakeSNS

    kinesis_body = json.dumps({"trace_id": "t", "a": 1}).encode("utf-8")
    firehose_body = json.dumps({"a": 1}).encode("utf-8") + b"\n"  # FR-005 delimiter
    cases = (
        (
            KinesisSink("s", client=FakeKinesis(always_fail={kinesis_body}), max_retries=3),
            [{"trace_id": "t", "a": 1}],
        ),
        (
            FirehoseSink("s", client=FakeFirehose(always_fail={firehose_body}), max_retries=3),
            [{"a": 1}],
        ),
        (SNSSink("arn", client=FakeSNS(always_fail={"0"}), max_retries=3), [{"a": 1}]),
    )
    for sink, batch in cases:
        assert _delays_for(sink, batch, monkeypatch) == [0.1, 0.2, 0.4], (
            f"{type(sink).__name__}: one wait before each retry, none before giving up"
        )


def test_a_stream_sink_does_not_wait_before_abandoning(monkeypatch) -> None:
    """FR-003: a wait before giving up is pure delay on the drain thread.

    Kinesis stands for the three: the exact ``[0.1, 0.2, 0.4]`` sequence asserted above already
    pins the property for all of them, since a wait before abandoning would make it four.
    """
    from log_foundry.sinks.kinesis import KinesisSink
    from test_sinks_kinesis import FakeKinesis

    body = json.dumps({"trace_id": "t", "a": 1}).encode("utf-8")
    sink = KinesisSink("s", client=FakeKinesis(always_fail={body}), max_retries=0)
    assert _delays_for(sink, [{"trace_id": "t", "a": 1}], monkeypatch) == []


def test_a_first_attempt_that_succeeds_never_waits_on_any_of_them(monkeypatch) -> None:
    from log_foundry.sinks.firehose import FirehoseSink
    from log_foundry.sinks.kinesis import KinesisSink
    from log_foundry.sinks.sns import SNSSink
    from test_sinks_firehose import FakeFirehose
    from test_sinks_kinesis import FakeKinesis
    from test_sinks_sns import FakeSNS

    for sink in (
        KinesisSink("s", client=FakeKinesis()),
        FirehoseSink("s", client=FakeFirehose()),
        SNSSink("arn", client=FakeSNS()),
    ):
        assert _delays_for(sink, [{"a": 1}], monkeypatch) == [], type(sink).__name__


def test_an_unadjudicable_chunk_is_abandoned_with_no_wait(monkeypatch) -> None:
    """SPEC-018 never re-sends it, so there is nothing to wait for."""
    from log_foundry.sinks.kinesis import KinesisSink
    from test_sinks_kinesis import MalformedKinesis

    sink = KinesisSink("s", client=MalformedKinesis(None), max_retries=3)
    assert _delays_for(sink, [{"a": 1}], monkeypatch) == []


def test_concurrent_shutdowns_close_the_sink_exactly_once() -> None:
    """atexit and user code both call it; a double close on a released sink is what we avoid.

    It *does* reproduce the race: measured against the pre-fix worker it fails ~60% of runs with
    ``assert 2 == 1``, no artificial delay needed — the barrier releases three callers while
    ``batch_size=1`` lets the drain thread exit almost immediately, which is exactly the window.
    Not a certainty per run, so the structural fix is what makes it right: one lock-guarded
    decision owns the close, and this pins the observable.
    """
    from conftest import FakeSink

    class CountingSink(FakeSink):
        def __init__(self) -> None:
            super().__init__()
            self.closed = 0

        def close(self) -> None:
            self.closed += 1

    sink = CountingSink()
    worker = Worker(sink, batch_size=1)
    worker.submit([{"a": 1}])

    ready = threading.Barrier(4)

    def shut() -> None:
        ready.wait(5.0)
        retire_process(worker, timeout=5.0)

    threads = [threading.Thread(target=shut, daemon=True) for _ in range(3)]
    for thread in threads:
        thread.start()
    ready.wait(5.0)
    for thread in threads:
        thread.join(10.0)

    assert sink.closed == 1


# --- SPEC-047: usable_timeout, the rule KafkaSink's flush and NATSSink's publish budget share ---


@pytest.mark.parametrize("bad", [0, -1.0, float("inf"), float("nan")])
def test_a_timeout_that_bounds_nothing_falls_back_to_the_caller_s_default(bad: float) -> None:
    # `nan` is the reason the test is `not (0 < value < inf)` rather than a pair of comparisons:
    # it compares False to everything, so `value <= 0` would let it through to become the bound.
    assert usable_timeout(bad, 7.5) == 7.5


def test_a_timeout_that_bounds_something_is_honoured_exactly() -> None:
    assert usable_timeout(2.5, 7.5) == 2.5


def test_the_default_is_the_callers_not_a_constant_of_this_module() -> None:
    # The whole reason for extracting this with a parameter: KafkaSink's flush timeout and
    # NATSSink's publish budget are unrelated numbers, and a baked-in constant would silently
    # hand one sink the other's fallback.
    assert usable_timeout(0, 10.0) == 10.0
    assert usable_timeout(0, 30.0) == 30.0


# --- SPEC-049 FR-001: one rule, two functions, and which side each caller sits on -------------


@pytest.mark.parametrize("bad", [-1.0, 0.0, float("nan"), float("inf")])
def test_require_timeout_refuses_what_usable_timeout_floors(bad: float) -> None:
    """The pair share a test and differ only in what they do with a failure.

    `not (0 < value < inf)` rather than a pair of comparisons, for `usable_timeout`'s reason:
    `NaN` compares False to everything, so the obvious form lets it through.
    """
    from log_foundry.sinks._retry import require_timeout, usable_timeout

    assert usable_timeout(bad, 7.0) == 7.0, "the floor side substitutes"
    with pytest.raises(ValueError, match="positive, finite"):
        require_timeout(bad, "timeout", "OwnerSink")


def test_require_timeout_passes_a_usable_value_through() -> None:
    from log_foundry.sinks._retry import require_timeout

    assert require_timeout(2.5, "timeout", "OwnerSink") == 2.5


@pytest.mark.parametrize("bad", [0, -1, -5])
def test_require_positive_refuses_a_non_positive_count(bad: int) -> None:
    from log_foundry.sinks._retry import require_positive

    with pytest.raises(ValueError, match="OwnerSink chunk_size must be a positive integer") as info:
        require_positive(bad, "chunk_size", "OwnerSink")
    assert repr(bad) in str(info.value), "the message names the value received"


def test_the_four_shipped_usable_timeout_calls_stay_on_the_floor_side() -> None:
    """SPEC-049 Out of Scope, pinned against a later well-meaning "consistency" change.

    `KafkaSink(flush_timeout=-1)`, `NATSSink(publish_timeout=-1)` and, since SPEC-061, its
    `drain_timeout`, and `GooglePubSubSink(overflow_timeout=-1)` fall back to their module
    defaults and keep delivering. Under FR-001's rule — floor what works, refuse what is already
    broken — they are on the floor side, and moving them would be a breaking change at 1.0 for a
    caller whose configuration works. This spec adds refusals; it does not convert these. Four
    calls from three classes; SPEC-070 FR-005 renamed this from "two callers" and holds the
    population in `tests/test_declared_exceptions.py` row 1.

    Asserted on the helpers; the constructor-level pins are SPEC-047's own, in
    `test_sinks_kafka.py` and `test_sinks_nats.py`, which construct each sink with 0, -1, inf and nan.
    """
    import ast
    import pathlib

    from log_foundry.sinks._retry import usable_timeout
    from log_foundry.sinks.kafka import DEFAULT_FLUSH_TIMEOUT, _usable_timeout
    from log_foundry.sinks.nats import DEFAULT_CLOSE_TIMEOUT, DEFAULT_PUBLISH_TIMEOUT
    from log_foundry.sinks.pubsub import DEFAULT_OVERFLOW_TIMEOUT

    assert _usable_timeout(-1) == DEFAULT_FLUSH_TIMEOUT
    assert usable_timeout(-1, DEFAULT_PUBLISH_TIMEOUT) == DEFAULT_PUBLISH_TIMEOUT
    assert usable_timeout(-1, DEFAULT_CLOSE_TIMEOUT) == DEFAULT_CLOSE_TIMEOUT
    assert usable_timeout(-1, DEFAULT_OVERFLOW_TIMEOUT) == DEFAULT_OVERFLOW_TIMEOUT

    sinks = pathlib.Path(__file__).resolve().parents[1] / "src" / "log_foundry" / "sinks"
    calls = sorted(
        path.name
        for path in sinks.glob("*.py")
        if path.name != "_retry.py"
        for node in ast.walk(ast.parse(path.read_text(encoding="utf-8")))
        if isinstance(node, ast.Call)
        and isinstance(node.func, ast.Name)
        and node.func.id == "usable_timeout"
    )
    assert calls == ["kafka.py", "nats.py", "nats.py", "pubsub.py"]


@pytest.mark.parametrize("bad", [None, "5"])
def test_a_non_number_is_a_type_error_naming_the_argument(bad: object) -> None:
    """`timeout=None` was a runtime-working 0.x spelling; the bare `<` raised an unnamed TypeError."""
    from log_foundry.sinks._retry import require_positive, require_timeout

    with pytest.raises(TypeError, match="OwnerSink timeout must be a number of seconds, not"):
        require_timeout(bad, "timeout", "OwnerSink")  # type: ignore[arg-type]
    with pytest.raises(TypeError, match="OwnerSink chunk_size must be an integer, not"):
        require_positive(bad, "chunk_size", "OwnerSink")  # type: ignore[arg-type]


# --- SPEC-065 FR-004: the validators test and return the exact builtin -------------------------


class Sub(int):
    """A plain int subclass: works as the int it holds, and is returned as that int."""


class LeSpoof(int):
    """An int subclass whose `<=` lies, so `value <= 0` reads False for a 0."""

    def __le__(self, other: object) -> bool:
        return False


class GtSpoof(int):
    """An int subclass whose comparisons say it is positive and finite whatever it holds."""

    def __gt__(self, other: object) -> bool:
        return True

    def __lt__(self, other: object) -> bool:
        return True


class F(float):
    """A float subclass whose comparisons and `__float__` all look positive and finite."""

    def __float__(self) -> float:
        return 5.0

    def __gt__(self, other: object) -> bool:
        return True

    def __lt__(self, other: object) -> bool:
        return True


class Arith(int):
    """An int subclass whose reflected `+` and `*` return 0, so a discarded return is visible."""

    def __radd__(self, other: object) -> int:  # type: ignore[override]
        return 0

    def __rmul__(self, other: object) -> int:  # type: ignore[override]
        return 0


def test_a_count_that_spoofs_its_comparison_is_refused_at_every_door(tmp_path) -> None:
    """FR-004 AC-1: at `71e42dd` `MemorySink(maxlen=LeSpoof(0))` kept nothing and flushed ok."""
    from log_foundry.sinks._chunk import chunk_list
    from log_foundry.sinks._retry import require_positive
    from log_foundry.sinks.file import RotatingFileSink
    from log_foundry.sinks.memory import MemorySink

    with pytest.raises(ValueError, match="OwnerSink n must be a positive integer, not 0"):
        require_positive(LeSpoof(0), "n", "OwnerSink")
    with pytest.raises(ValueError, match="MemorySink maxlen"):
        MemorySink(maxlen=LeSpoof(0))
    with pytest.raises(ValueError, match="RotatingFileSink interval"):
        RotatingFileSink(str(tmp_path / "a.log"), when="S", interval=LeSpoof(0))
    with pytest.raises(ValueError, match="chunk_list size"):
        next(chunk_list([1], LeSpoof(0)))


@pytest.mark.parametrize(
    ("bad", "held"), [(GtSpoof(0), "0"), (F(0.0), "0.0")], ids=["GtSpoof(0)", "F(0.0)"]
)
def test_a_timeout_that_spoofs_its_comparisons_is_refused_and_floored(
    bad: float, held: str
) -> None:
    """FR-004 AC-2: at `71e42dd` both validators returned the spoofed zero as given."""
    from log_foundry.sinks._retry import require_timeout, usable_timeout

    with pytest.raises(ValueError, match="OwnerSink timeout must be a positive, finite") as info:
        require_timeout(bad, "timeout", "OwnerSink")
    assert str(info.value).endswith(f"not {held}"), "the message names the number held"
    assert usable_timeout(bad, 7.0) == 7.0


def test_the_validators_return_the_exact_builtin() -> None:
    """FR-004 AC-3: what the caller gets back is `int` or `float`, never the subclass."""
    from log_foundry.sinks._retry import require_positive, require_timeout, usable_timeout

    for returned, expected in (
        (require_positive(Sub(3), "n", "O"), 3),
        (require_positive(True, "n", "O"), 1),
        (require_timeout(Sub(3), "timeout", "O"), 3),
        (require_timeout(True, "timeout", "O"), 1),
    ):
        assert returned == expected
        assert type(returned) is int
    for returned in (require_timeout(F(2.5), "timeout", "O"), usable_timeout(F(2.5), 7.0)):
        assert returned == 2.5
        assert type(returned) is float


def test_chunk_list_uses_the_count_the_validator_returned() -> None:
    """FR-004 AC-4: at `71e42dd` `Arith(2)` gave `[[], []]` because `start + size` was 0."""
    from log_foundry.sinks._chunk import chunk_list

    assert list(chunk_list([1, 2, 3, 4], Arith(2))) == [[1, 2], [3, 4]]


def test_the_rotation_interval_uses_the_count_the_validator_returned(tmp_path) -> None:
    """FR-004 AC-4: at `71e42dd` `interval=Arith(2)` gave a period of 0 because `1 * Arith(2)` was 0."""
    from log_foundry.sinks.file import RotatingFileSink

    sink = RotatingFileSink(str(tmp_path / "a.log"), when="S", interval=Arith(2))
    try:
        assert sink._interval_seconds == 2
    finally:
        sink.close()


def test_usable_timeout_still_raises_the_comparisons_error_for_a_non_number() -> None:
    """FR-004 description: a non-number is passed through unchanged and the `<` still raises."""
    with pytest.raises(TypeError, match="not supported between instances"):
        usable_timeout("5", 7.0)  # type: ignore[arg-type]


# --- SPEC-066 FR-001: exact_int and floor_count, the int doors' judgement ----------------------


class Lie(int):
    """An int subclass whose `<` and `>` both return False, so `max(Lie(-3), 0)` keeps the Lie."""

    def __lt__(self, other: object) -> bool:
        return False

    def __gt__(self, other: object) -> bool:
        return False


@pytest.mark.parametrize(
    ("bad", "type_name"),
    [
        (2.5, "float"),
        (math.nan, "float"),
        (math.inf, "float"),
        ("2", "str"),
        (None, "NoneType"),
        (b"2", "bytes"),
        (fractions.Fraction(2), "Fraction"),
        (decimal.Decimal(2), "Decimal"),
    ],
    ids=["2.5", "nan", "inf", "str", "None", "bytes", "Fraction", "Decimal"],
)
def test_exact_int_refuses_a_non_int_naming_the_owner_argument_and_type(
    bad: object, type_name: str
) -> None:
    """A float was floored straight through by `max`; a str raised an unnamed comparison error."""
    from log_foundry.sinks._retry import exact_int

    with pytest.raises(TypeError) as info:
        exact_int(bad, "n", "OwnerSink")  # type: ignore[arg-type]
    assert str(info.value) == f"OwnerSink n must be an integer, not {type_name}"


@pytest.mark.parametrize(
    ("value", "held"),
    [(True, 1), (False, 0), (Lie(-3), -3), (Lie(3), 3), (Sub(7), 7), (10**30, 10**30)],
    ids=["True", "False", "Lie(-3)", "Lie(3)", "Sub(7)", "10**30"],
)
def test_exact_int_returns_the_exact_int_a_bool_or_subclass_holds(value: int, held: int) -> None:
    """The caller never keeps the subclass, whose operators may lie downstream."""
    from log_foundry.sinks._retry import exact_int

    returned = exact_int(value, "n", "OwnerSink")
    assert returned == held
    assert type(returned) is int


@pytest.mark.parametrize(
    ("value", "floor", "expected"),
    [(Lie(-3), 0, 0), (Lie(3), 0, 3), (-1, 0, 0), (True, 1, 1), (False, 1, 1), (5, 2, 5)],
    ids=["Lie(-3)", "Lie(3)", "-1", "True-floor-1", "False-floor-1", "5-floor-2"],
)
def test_floor_count_floors_the_exact_int_not_the_callers_object(
    value: int, floor: int, expected: int
) -> None:
    """A bare `max(x, floor)` returns `x` itself when it is not below: a Lie kept -3, True stayed True."""
    from log_foundry.sinks._retry import floor_count

    returned = floor_count(value, floor, "n", "OwnerSink")
    assert returned == expected
    assert type(returned) is int


@pytest.mark.parametrize("bad", [2.5, math.nan, math.inf], ids=["2.5", "nan", "inf"])
def test_floor_count_refuses_before_flooring(bad: float) -> None:
    """`max(2.5, 0)` is 2.5 and `max(nan, 0)` is nan: the floor never refuses a float on its own."""
    from log_foundry.sinks._retry import floor_count

    with pytest.raises(TypeError, match=r"^OwnerSink n must be an integer, not float$"):
        floor_count(bad, 0, "n", "OwnerSink")  # type: ignore[arg-type]


# --- SPEC-066 FR-004: wait_budget, the public waits' one normalisation -------------------------


class PosLie(float):
    """A float subclass holding 0.0 whose comparisons and `__float__` all say it is positive."""

    def __float__(self) -> float:
        return 5.0

    def __gt__(self, other: object) -> bool:
        return True

    def __ge__(self, other: object) -> bool:
        return True

    def __lt__(self, other: object) -> bool:
        return False

    def __le__(self, other: object) -> bool:
        return False


@pytest.mark.parametrize(
    "value", [None, math.inf, 1e300, 10**400], ids=["None", "inf", "1e300", "10**400"]
)
def test_wait_budget_maps_none_and_unbounded_values_to_none(value: float | None) -> None:
    """The owner's decision: inf, and anything above TIMEOUT_MAX, is the unbounded wait None is."""
    from log_foundry.sinks._retry import wait_budget

    assert wait_budget(value, "timeout") is None


@pytest.mark.parametrize(
    "value",
    [threading.TIMEOUT_MAX, 2.0, 0, -1, -threading.TIMEOUT_MAX],
    ids=["TIMEOUT_MAX", "2.0", "0", "-1", "-TIMEOUT_MAX"],
)
def test_wait_budget_passes_timeout_max_and_ordinary_values_unchanged(value: float) -> None:
    """TIMEOUT_MAX already worked on both calls, so the upper test is a strict `>`."""
    from log_foundry.sinks._retry import wait_budget

    returned = wait_budget(value, "timeout")
    assert returned == value
    assert type(returned) is type(value)


@pytest.mark.parametrize(
    "value", [-math.inf, -1e300, -(10**400)], ids=["-inf", "-1e300", "-10**400"]
)
def test_wait_budget_clamps_a_negative_past_the_platform_bound_to_zero(value: float) -> None:
    """`monotonic() + -10**400` raised OverflowError; a clamped zero keeps 'do not wait'."""
    from log_foundry.sinks._retry import wait_budget

    returned = wait_budget(value, "timeout")
    assert returned == 0.0
    assert type(returned) is float


def test_wait_budget_refuses_nan() -> None:
    from log_foundry.sinks._retry import wait_budget

    with pytest.raises(ValueError, match=r"^timeout must not be NaN$"):
        wait_budget(math.nan, "timeout")


@pytest.mark.parametrize(
    ("bad", "type_name"),
    [
        ("5", "str"),
        (b"5", "bytes"),
        (object(), "object"),
        (fractions.Fraction(2), "Fraction"),
        (decimal.Decimal(2), "Decimal"),
    ],
    ids=["str", "bytes", "object", "Fraction", "Decimal"],
)
def test_wait_budget_refuses_a_non_number_naming_the_accepted_types(
    bad: object, type_name: str
) -> None:
    """A Fraction worked by duck typing; the message says what is accepted rather than 'not a number'."""
    from log_foundry.sinks._retry import wait_budget

    with pytest.raises(TypeError) as info:
        wait_budget(bad, "timeout")  # type: ignore[arg-type]
    assert str(info.value) == (
        f"timeout must be an int or float number of seconds, or None, not {type_name}"
    )


@pytest.mark.parametrize(
    ("value", "held", "kind"),
    [(True, 1, int), (PosLie(0.0), 0.0, float), (Sub(5), 5, int)],
    ids=["True", "PosLie(0.0)", "Sub(5)"],
)
def test_wait_budget_reads_a_bool_or_subclass_as_the_exact_builtin(
    value: float, held: float, kind: type
) -> None:
    from log_foundry.sinks._retry import wait_budget

    returned = wait_budget(value, "timeout")
    assert returned == held
    assert type(returned) is kind


# --- SPEC-118 FR-005: require_timeout refuses above threading.TIMEOUT_MAX ------------------------

_ABOVE = [1e10, 10**400]
"""Two values above the bound: a float the socket refuses, and an int no float can hold."""


def _census() -> dict[str, tuple[Callable[[float], object], str]]:
    """Every argument ``require_timeout`` judges, as ``id -> (build(value), message prefix)``.

    The HTTP rows come from ``test_sinks_http_render._RECIPES``, so every shipped ``HTTPSink``
    subclass is built, each refusal naming its own class.
    """
    from log_foundry.sinks.clickhouse import ClickHouseSink
    from log_foundry.sinks.logstash import LogstashSink
    from log_foundry.sinks.mongodb import MongoDBSink
    from log_foundry.sinks.rabbitmq import RabbitMQSink
    from log_foundry.sinks.syslog import SyslogSink
    from test_sinks_http_render import _RECIPES

    rows: dict[str, tuple[Callable[[float], object], str]] = {
        "HTTPSink.timeout": (lambda v: HTTPSink("http://x", timeout=v), "HTTPSink timeout"),
        "LogstashSink-url.timeout": (
            lambda v: LogstashSink("http://x", timeout=v),
            "HTTPSink timeout",
        ),
        "SyslogSink-tcp.timeout": (
            lambda v: SyslogSink("127.0.0.1", 1, transport="tcp", timeout=v),
            "SocketTransport timeout",
        ),
        "SyslogSink-udp.timeout": (
            lambda v: SyslogSink("127.0.0.1", 1, transport="udp", timeout=v),
            "SocketTransport timeout",
        ),
        "LogstashSink-tcp.timeout": (
            lambda v: LogstashSink(host="127.0.0.1", port=1, transport="tcp", timeout=v),
            "SocketTransport timeout",
        ),
        "ClickHouseSink.send_receive_timeout": (
            lambda v: ClickHouseSink("t", send_receive_timeout=v),
            "ClickHouseSink send_receive_timeout",
        ),
        "MongoDBSink.socket_timeout": (
            lambda v: MongoDBSink(
                uri="mongodb://x", database="d", collection="c", socket_timeout=v
            ),
            "MongoDBSink socket_timeout",
        ),
        "MongoDBSink.server_selection_timeout": (
            lambda v: MongoDBSink(
                uri="mongodb://x", database="d", collection="c", server_selection_timeout=v
            ),
            "MongoDBSink server_selection_timeout",
        ),
    }
    for name in ("blocked_connection_timeout", "socket_timeout", "stack_timeout"):
        rows[f"RabbitMQSink.{name}"] = (
            lambda v, name=name: RabbitMQSink(
                exchange="", routing_key="q", url="amqp://x", **{name: v}
            ),
            f"RabbitMQSink {name}",
        )
    for cls_name, recipe in _RECIPES.items():
        rows[f"{cls_name}.timeout"] = (
            lambda v, recipe=recipe: recipe(timeout=v),
            f"{cls_name} timeout",
        )
    return rows


_CENSUS_IDS = sorted(_census())


@pytest.fixture
def no_build(monkeypatch: pytest.MonkeyPatch) -> list[str]:
    """Records any attempt to build a client, connection or socket, and refuses it.

    ``MongoDBSink`` resolves the ``pymongo`` module before it judges its timeouts and builds the
    ``MongoClient`` after, so its stand-in module imports and its ``MongoClient`` refuses: the
    client is what must not be built, and without the extra the import itself raises first.
    """
    import socket

    from log_foundry.sinks import clickhouse, mongodb, rabbitmq
    from log_foundry.sinks.rabbitmq import RabbitMQSink

    built: list[str] = []

    def refuse(what: str) -> Callable[..., object]:
        def call(*args: object, **kwargs: object) -> object:
            built.append(what)
            raise AssertionError(f"{what} was built before the timeout was judged")

        return call

    for module in (clickhouse, rabbitmq):
        monkeypatch.setattr(module, "import_extra", refuse(f"{module.__name__}.import_extra"))
    monkeypatch.setattr(
        mongodb,
        "import_extra",
        lambda *a: types.SimpleNamespace(MongoClient=refuse("pymongo.MongoClient")),
    )
    monkeypatch.setattr(RabbitMQSink, "_connect", refuse("RabbitMQSink._connect"))
    monkeypatch.setattr(socket, "socket", refuse("socket.socket"))
    monkeypatch.setattr(socket, "create_connection", refuse("socket.create_connection"))
    return built


def test_the_require_timeout_census_is_every_caller() -> None:
    """FR-005: the census above covers every ``require_timeout`` call in ``src/``, as a multiset.

    Read from the AST of every module under ``src/log_foundry``, so a seventh call site fails here
    naming its module and function rather than going unjudged by the census test below.
    ``mongodb.py`` judges two arguments in one function and counts twice.
    """
    import ast
    from collections import Counter

    root = pathlib.Path(__file__).resolve().parents[1] / "src" / "log_foundry"
    found: Counter[tuple[str, str]] = Counter()
    for path in sorted(root.rglob("*.py")):
        if path.name == "_retry.py":
            continue
        tree = ast.parse(path.read_text(encoding="utf-8"))
        for func in ast.walk(tree):
            if not isinstance(func, ast.FunctionDef):
                continue
            for node in ast.walk(func):
                if (
                    isinstance(node, ast.Call)
                    and isinstance(node.func, ast.Name)
                    and node.func.id == "require_timeout"
                ):
                    found[(path.name, func.name)] += 1
    assert found == Counter(
        {
            ("_socket.py", "__init__"): 1,
            ("http.py", "__init__"): 1,
            ("clickhouse.py", "__init__"): 1,
            ("mongodb.py", "_client_bounds"): 2,
            ("rabbitmq.py", "__init__"): 1,
        }
    ), found


@pytest.mark.parametrize("value", _ABOVE, ids=["1e10", "10**400"])
@pytest.mark.parametrize("caller", _CENSUS_IDS)
def test_a_timeout_above_the_bound_is_refused_where_it_is_written(
    caller: str, value: float, no_build: list[str]
) -> None:
    """FR-005 AC-1 and AC-5: refused by name before anything is built, on every caller.

    ``RabbitMQSink``'s three arguments and the UDP ``SocketTransport.timeout`` accepted ``1e10``
    and delivered at ``a92095fc``; their refusal is the approved 1.x change of Andrew's ruling of
    2026-12-01.
    """
    build, prefix = _census()[caller]
    with pytest.raises(ValueError) as info:
        build(value)
    assert type(info.value) is ValueError
    shown = repr(value) if isinstance(value, float) else str(value)
    assert str(info.value) == (
        f"{prefix} must be at most threading.TIMEOUT_MAX (9223372036.0) seconds, not {shown}"
    )
    assert no_build == []


def test_timeout_max_itself_is_accepted_exact() -> None:
    """FR-005 AC-2, first half: the bound is inclusive and comes back as the very float."""
    from log_foundry.sinks._retry import require_timeout

    returned = require_timeout(threading.TIMEOUT_MAX, "timeout", "OwnerSink")
    assert returned == threading.TIMEOUT_MAX and type(returned) is float


def test_an_http_sink_at_timeout_max_delivers_to_a_local_server() -> None:
    """FR-005 AC-2, second half: a real request with the bound as its socket timeout delivers."""
    import http.server

    from test_sinks_http import _serve

    bodies: list[bytes] = []

    class Handler(http.server.BaseHTTPRequestHandler):
        def do_POST(self) -> None:
            bodies.append(self.rfile.read(int(self.headers["Content-Length"])))
            self.send_response(200)
            self.send_header("Content-Length", "0")
            self.end_headers()

        def log_message(self, *args: object) -> None:
            pass

    server, thread, port = _serve(Handler)
    try:
        sink = HTTPSink(f"http://127.0.0.1:{port}/", timeout=threading.TIMEOUT_MAX, max_retries=0)
        sink.emit([{"n": 1}])
        assert sink.losses().failed == 0
        sink.close()
    finally:
        server.shutdown()
        server.server_close()
        thread.join(5)
    assert len(bodies) == 1 and [json.loads(line) for line in bodies[0].splitlines()] == [{"n": 1}]


def test_the_value_just_above_the_bound_is_refused() -> None:
    """FR-005 AC-3: the next float past ``threading.TIMEOUT_MAX`` is on the refused side."""
    from log_foundry.sinks._retry import require_timeout

    above = math.nextafter(threading.TIMEOUT_MAX, math.inf)
    with pytest.raises(ValueError, match=r"must be at most threading\.TIMEOUT_MAX"):
        require_timeout(above, "timeout", "OwnerSink")


@pytest.mark.parametrize(
    ("value", "shown"),
    [(-(10**400), None), (0, "0"), (math.inf, "inf"), (math.nan, "nan")],
    ids=["-10**400", "0", "inf", "nan"],
)
def test_the_lower_refusals_keep_their_message(value: float, shown: str | None) -> None:
    """FR-005 AC-4: the bound is a second test, after the unchanged first one."""
    from log_foundry.sanitize import _int_text
    from log_foundry.sinks._retry import require_timeout

    text = _int_text(int(value)) if shown is None else shown
    with pytest.raises(ValueError) as info:
        require_timeout(value, "timeout", "OwnerSink")
    assert str(info.value) == (
        f"OwnerSink timeout must be a positive, finite number of seconds, not {text}"
    )


# --- SPEC-118 FR-006: usable_timeout floors above threading.TIMEOUT_MAX --------------------------


@pytest.mark.parametrize(
    "value",
    [1e10, 10**400, math.nextafter(threading.TIMEOUT_MAX, math.inf)],
    ids=["1e10", "10**400", "nextafter"],
)
def test_usable_timeout_floors_above_the_bound(value: float) -> None:
    """FR-006: a value above the bound is the kind ``inf`` is, so it is the default."""
    assert usable_timeout(value, 7.5) == 7.5


def test_usable_timeout_keeps_the_bound_exact() -> None:
    """FR-006: the range is (0, TIMEOUT_MAX], so the bound itself is returned as given."""
    returned = usable_timeout(threading.TIMEOUT_MAX, 7.5)
    assert returned == threading.TIMEOUT_MAX and type(returned) is float


def _floor_side(argument: str, value: float, monkeypatch: pytest.MonkeyPatch) -> float:
    """Builds the sink owning ``argument`` with ``value`` and returns what it stored."""
    sink: Any
    if argument == "KafkaSink.flush_timeout":
        from log_foundry.sinks.kafka import KafkaSink
        from sink_rigs import State, _Producer

        sink = KafkaSink("t", producer=_Producer(State()), flush_timeout=value)
        stored = sink.flush_timeout
    elif argument == "GooglePubSubSink.overflow_timeout":
        from log_foundry.sinks.pubsub import GooglePubSubSink
        from sink_rigs import State, _Publisher

        sink = GooglePubSubSink("t", client=_Publisher(State()), overflow_timeout=value)
        stored = sink.overflow_timeout
    elif argument == "NATSSink.publish_timeout":
        from log_foundry.sinks.nats import NATSSink
        from test_sinks_nats_liveness import LiveFakeNATS

        sink = NATSSink("logs", client=LiveFakeNATS(), publish_timeout=value)
        stored = sink.publish_timeout
    else:
        from test_sinks_nats_liveness import _build

        sink, _, _ = _build(monkeypatch, drain_timeout=value)
        stored = sink._drain_timeout
    sink.close()
    return float(stored)


@pytest.mark.parametrize("value", _ABOVE, ids=["1e10", "10**400"])
@pytest.mark.parametrize(
    ("argument", "default"),
    [
        ("KafkaSink.flush_timeout", 10.0),
        ("GooglePubSubSink.overflow_timeout", 30.0),
        ("NATSSink.publish_timeout", 10.0),
        ("NATSSink.drain_timeout", 1.0),
    ],
)
def test_each_floor_side_timeout_above_the_bound_stores_its_default(
    argument: str, default: float, value: float, monkeypatch: pytest.MonkeyPatch
) -> None:
    """FR-006 AC-1: each of the four ``usable_timeout`` callers stores its module default."""
    assert _floor_side(argument, value, monkeypatch) == default
