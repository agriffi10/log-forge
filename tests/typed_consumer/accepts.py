"""A third-party consumer of `log_foundry`, written to type-check clean under `mypy --strict`.

This is not run as a test. `tests/test_typed_consumer.py` type-checks it in a subprocess, because
the repo's own gate is `files = ["src"]` and cannot see a consumer at all -- which is how
`configure(defaults=)` stayed unusable from typed code for the whole life of the project under a
green `mypy`. Every name in `log_foundry.__all__` is imported and referenced here, every public
dataclass is constructed by keyword, and the HTTP sinks are called with the keywords SPEC-051
FR-005 says must still check.
"""

from collections.abc import Callable
from typing import Any

from log_foundry import (
    DEFAULT_SHUTDOWN_TIMEOUT,
    DEFAULT_SWAP_TIMEOUT,
    Config,
    ContinueResult,
    EventLedger,
    FlushResult,
    Health,
    Outcome,
    Sink,
    SinkCounters,
    SinkDeliveryError,
    SinkLosses,
    Verdict,
    __version__,
    configure,
    continue_trace,
    critical,
    current_baggage_header,
    current_trace_context,
    current_traceparent,
    debug,
    emit_via_deliver,
    error,
    flush,
    flush_sink,
    get_baggage,
    get_config,
    health,
    info,
    read_deliver,
    read_losses,
    reset_context,
    set_baggage,
    shutdown,
    trace,
    warning,
)
from log_foundry.sinks.datadog import DatadogSink
from log_foundry.sinks.elasticsearch import ElasticsearchSink
from log_foundry.sinks.honeycomb import HoneycombSink
from log_foundry.sinks.http import (
    HTTPAuthKwargs,
    HTTPForwardKwargs,
    HTTPKwargs,
    HTTPPlatformKwargs,
    HTTPRetryKwargs,
    HTTPSink,
    merge_headers,
)
from log_foundry.sinks.kinesis import KinesisSink
from log_foundry.sinks.logstash import LogstashSink
from log_foundry.sinks.loki import LokiSink
from log_foundry.sinks.newrelic import NewRelicSink
from log_foundry.sinks.otlp import OTLPSink
from log_foundry.sinks.rabbitmq import RabbitMQSink
from log_foundry.sinks.sentry import Backend, SentrySink
from log_foundry.sinks.sns import DedupIdSource as SNSDedupIdSource
from log_foundry.sinks.sns import GroupIdSource as SNSGroupIdSource
from log_foundry.sinks.sns import SNSSink
from log_foundry.sinks.splunk import SplunkHECSink
from log_foundry.sinks.sqs import DedupIdSource, GroupIdSource, SQSSink
from log_foundry.sinks.syslog import SyslogSink

# FR-001: every public dataclass, by keyword. A positional form is planted in `rejects.py`.
_HEALTH = Health(queued=0, dropped=0, failed_batches=0, in_span_lost=0)
# SPEC-088 FR-004: the ledger is read through health() and built by keyword.
_LEDGER = EventLedger(accepted=2, delivered=2)
_LOST: int = health().events.lost + _LEDGER.pending
_LOSSES = SinkLosses(dropped=0, failed=0)
_FLUSH = FlushResult(ok=True)
# SPEC-089 FR-001: the counts read as `int`, and build by keyword.
_FLUSH_LOST: int = flush().lost + flush().sink_lost
_FLUSH_STRANDED = FlushResult(ok=True, stranded=2)
_CONTINUE = ContinueResult(ok=False, reason="nothing-supplied")
_CONFIG = Config(service="svc", version="1.0.0", env="prod")

# SPEC-079 FR-005: `sink_factory`, on the dataclass, read back, and passed to `configure`.
_FACTORY_CONFIG = Config(sink_factory=None)
_FACTORY: Callable[[], Sink] | None = get_config().sink_factory


def _configure_a_factory() -> None:
    from log_foundry.sinks.memory import MemorySink

    configure(sink_factory=lambda: MemorySink())

# FR-002: the invariance. A caller's labels are a `dict[str, str]`, and `dict` is invariant, so
# this line is the whole point of the probe -- it was a `mypy --strict` error until SPEC-051.
_LABELS: dict[str, str] = {"tenant": "acme", "region": "eu-west-1"}


class _MySink:
    """A sink a third party would write, satisfying the protocol structurally."""

    def emit(self, batch: list[dict[str, object]]) -> None:
        """Delivers a batch.

        Args:
          batch: The events to deliver.

        Returns:
          None.

        Raises:
          None.
        """

    def close(self) -> None:
        """Releases the transport.

        Args:
          None.

        Returns:
          None.

        Raises:
          None.
        """

    def flush(self) -> None:
        """Empties any client-side buffer.

        Args:
          None.

        Returns:
          None.

        Raises:
          None.
        """

    def losses(self) -> SinkLosses | None:
        """Reports absorbed loss.

        Args:
          None.

        Returns:
          The cumulative losses.

        Raises:
          None.
        """
        return SinkLosses(dropped=0, failed=0)


class _MyEngineSink:
    """A sink offering SPEC-072's optional ``deliver``, with the counters the engine writes.

    Attributes:
      log_foundry_counters: The counters the engine commits each run into.
      max_retries: The sink's own resend budget, read by the engine.
    """

    def __init__(self) -> None:
        """Builds the counters.

        Args:
          None.

        Returns:
          None.

        Raises:
          None.
        """
        self.log_foundry_counters = SinkCounters()
        self.max_retries = 2

    def deliver(self, batch: list[dict[str, object]]) -> Verdict:
        """Reports a fate per event, built by keyword from a tuple.

        Args:
          batch: The events to deliver.

        Returns:
          The verdict.

        Raises:
          None.
        """
        if not batch:
            return Verdict(outcomes=(), retry_after=None)
        if len(batch) == 1:
            return Verdict(outcomes=(Outcome.ACCEPTED,), retry_after=None)
        return Verdict.uniform(Outcome.RETRYABLE, len(batch), retry_after=1.5)

    def emit(self, batch: list[dict[str, object]]) -> None:
        """Delivers through the engine inline, as the ``Sink`` docstring tells an author to.

        Args:
          batch: The events to deliver.

        Returns:
          None.

        Raises:
          None.
        """
        offered: Callable[[list[dict[str, object]]], Verdict] | None = read_deliver(self)
        if offered is None:
            emit_via_deliver(self, batch)
        else:
            emit_via_deliver(self, batch, deliver=offered)

    def close(self) -> None:
        """Releases nothing.

        Args:
          None.

        Returns:
          None.

        Raises:
          None.
        """

    def losses(self) -> SinkLosses:
        """Reports the engine's counters.

        Args:
          None.

        Returns:
          The counters' snapshot.

        Raises:
          None.
        """
        return self.log_foundry_counters.losses()


def _wire() -> None:
    """Exercises the top-level surface the way a consumer's startup module does.

    Args:
      None.

    Returns:
      None.

    Raises:
      None.
    """
    sink: Sink = _MySink()
    configure(service="svc", version="1.0.0", env="prod", sink=sink, defaults=_LABELS)
    set_baggage(request_id="r-1")
    info("started", fields=_LABELS)
    debug("d")
    warning("w")
    error("e")
    critical("c")
    reset_context()
    _: FlushResult = flush(timeout=DEFAULT_SHUTDOWN_TIMEOUT)
    __: ContinueResult = continue_trace(traceparent=current_traceparent())
    shutdown(timeout=DEFAULT_SWAP_TIMEOUT)


@trace(name="work", defaults=_LABELS)
def _work() -> int:
    """A decorated call, with a `dict[str, str]` as its per-decorator defaults.

    Args:
      None.

    Returns:
      A number.

    Raises:
      None.
    """
    return 1


def _sinks() -> list[object]:
    """Constructs the HTTP family with the keywords FR-005 AC-2 says must still check.

    Args:
      None.

    Returns:
      The constructed sinks.

    Raises:
      None.
    """
    forward: HTTPForwardKwargs = {"gzip": True}
    retry: HTTPRetryKwargs = {"timeout": 2.0, "max_retries": 1}
    auth: HTTPAuthKwargs = {"auth": ("user", "password")}
    platform: HTTPPlatformKwargs = {"timeout": 2.0, "auth": "token"}
    everything: HTTPKwargs = {"body_format": "json_array", "max_batch_count": 100}
    return [
        HTTPSink("https://example.invalid/logs", **everything),
        SplunkHECSink("https://example.invalid", "tok", body_format="json_array"),
        LogstashSink("https://example.invalid", **auth),
        # Separately: splatting a shape that MAY carry `headers` beside an explicit
        # `headers=` is a duplicate-argument error, which is the rule working.
        DatadogSink("key", headers=None),
        DatadogSink("key", **platform),
        HoneycombSink("key", "dataset", **forward),
        NewRelicSink("key", opener=None, max_retry_after=1.0),
        LokiSink("https://example.invalid", **forward),
        ElasticsearchSink("https://example.invalid", index="logs", **retry),
        OTLPSink("https://example.invalid/v1/logs", **platform),
        OTLPSink(),
        SentrySink("https://public@example.invalid/1", backend=_BACKEND),
        # SPEC-100 FR-001: the id arguments go to a FIFO queue; a standard one refuses them.
        SQSSink(
            "https://sqs.invalid/q.fifo", message_group_id=_GROUP, message_deduplication_id=_DEDUP
        ),
        # SPEC-096 FR-001: the message limit, an int or None, on both AWS queue sinks.
        SQSSink("https://sqs.invalid/q", max_message_bytes=262144),
        SQSSink("https://sqs.invalid/q", max_message_bytes=None),
        SNSSink("arn:aws:sns:us-east-1:0:t", max_message_bytes=262144),
        SNSSink("arn:aws:sns:us-east-1:0:t", max_message_bytes=None),
        # SPEC-113 FR-006: the record limit, an int or None, on KinesisSink.
        KinesisSink("logs", max_record_bytes=4 * 1024 * 1024),
        KinesisSink("logs", max_record_bytes=None),
        # SPEC-100 FR-001: a FIFO topic takes the three FIFO arguments, with SNS's own aliases.
        SNSSink(
            "arn:aws:sns:us-east-1:0:t.fifo",
            fifo=True,
            message_group_id=_SNS_GROUP,
            message_deduplication_id=_SNS_DEDUP,
        ),
        # SPEC-093 FR-001: the TCP acknowledgement wait, a bool or None, on both socket sinks.
        SyslogSink("syslog.invalid", transport="tcp", ack_wait=False),
        SyslogSink("syslog.invalid", transport="tcp", ack_wait=None),
        LogstashSink(host="logstash.invalid", port=5000, ack_wait=True),
        # SPEC-093 FR-004: publisher confirms, a bool, off by default.
        RabbitMQSink(exchange="x", routing_key="k", connection=object(), confirm=True),
    ]


_BACKEND: Backend = "auto"
_GROUP: GroupIdSource = "trace_id"
_DEDUP: DedupIdSource = None


def _sns_group(event: dict[str, object]) -> str:
    return str(event["trace_id"])


def _sns_dedup(event: dict[str, object]) -> str:
    return str(event["log_id"])


_SNS_GROUP: SNSGroupIdSource = _sns_group
_SNS_DEDUP: SNSDedupIdSource = _sns_dedup

# Every remaining exported name, referenced so nothing is imported and unused. `__all__` is the
# claim; touching each name here is what makes the claim checkable.
_NAMES: tuple[object, ...] = (
    _HEALTH, _LOSSES, _FLUSH, _FLUSH_LOST, _FLUSH_STRANDED, _CONTINUE, _CONFIG, _LABELS, _wire,
    _work, _sinks,
    _FACTORY_CONFIG, _FACTORY, _configure_a_factory,
    __version__, health, get_config, get_baggage, current_baggage_header, current_trace_context,
    read_losses, flush_sink, SinkDeliveryError, merge_headers, _BACKEND, _GROUP, _DEDUP,
    _SNS_GROUP, _SNS_DEDUP,
    _MyEngineSink, read_deliver, Outcome, Verdict, SinkCounters, _LEDGER, _LOST,
)
_READERS: tuple[Callable[..., Any], ...] = (read_losses, flush_sink)
