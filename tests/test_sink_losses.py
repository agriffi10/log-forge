"""SPEC-026 — the sink loss contract: raise on total failure, report partial loss.

Phase 1 (the contract itself: ``SinkLosses``, ``read_losses``, ``Health.sink``) and Phase 2
(the zero-dependency and composition sinks). Everything here is in-process — sink doubles and
fake sockets/openers — so no test touches the network.
"""

from __future__ import annotations

import ast
import importlib
import json

import pytest

import log_foundry
import log_foundry.sinks._socket as socket_mod
from conftest import install_worker
from log_foundry.sinks import _engine
from log_foundry.sinks._engine import emit_via_deliver
from log_foundry.sinks.base import Sink, SinkDeliveryError, SinkLosses, read_losses
from log_foundry.sinks.http import HTTPSink
from log_foundry.sinks.multi import MultiSink
from log_foundry.worker import Health, Worker


@pytest.fixture(autouse=True)
def _no_sleep(monkeypatch):
    """Neutralize backoff sleeps (SPEC-027 FR-003 gave SQSSink one) so retry tests run instantly."""
    for module in (
        "_socket", "clickhouse", "eventhubs", "firehose", "kinesis", "mongodb",
        "postgres", "rabbitmq", "redis", "sns", "sqs",
    ):
        if hasattr(importlib.import_module(f"log_foundry.sinks.{module}"), "wait"):
            monkeypatch.setattr(f"log_foundry.sinks.{module}.wait", lambda _delay, _stop=None: None)
    monkeypatch.setattr("log_foundry.sinks._retry.wait", lambda _delay, _stop=None: None)


class QuietSink:
    """A sink that takes everything and reports nothing — the pre-SPEC-026 interface."""

    def __init__(self) -> None:
        self.batches: list[list[dict[str, object]]] = []

    def emit(self, batch: list[dict[str, object]]) -> None:
        self.batches.append(list(batch))

    def close(self) -> None:
        pass


class CountingSink(QuietSink):
    """A sink that reports loss through the optional accessor."""

    def __init__(self, dropped: int = 0, failed: int = 0) -> None:
        super().__init__()
        self._losses = SinkLosses(dropped=dropped, failed=failed)

    def losses(self) -> SinkLosses:
        return self._losses


class BrokenLossesSink(QuietSink):
    def losses(self) -> SinkLosses:
        raise RuntimeError("accessor is broken")


class WrongShapeSink(QuietSink):
    def losses(self) -> object:
        return (1, 2)  # a plain tuple is not a SinkLosses


class DeadSink(QuietSink):
    """Delivers nothing, ever — the total-failure case."""

    def emit(self, batch: list[dict[str, object]]) -> None:
        raise SinkDeliveryError("delivered none")


class FailingReporter(QuietSink):
    """Fails *and* counts its own loss — what a sink satisfying SPEC-026 FR-001 does.

    ~~The case `MultiSink`'s per-child probe exists for: charging its events to the fan-out as
    well would report every one of them twice.~~ — superseded by SPEC-058 FR-007, which removed
    the probe. The fan-out now absorbs every raise it swallows, this child's included, so its
    events are in ``failed`` twice: once as its own count and once as the fan-out's. That is the
    upper-bound term, and FR-007 accepts the over-count there so that a child which raises
    *without* counting — every deferring sink — still leaves its events in some term.
    """

    def __init__(self) -> None:
        self._failed = 0

    def emit(self, batch: list[dict[str, object]]) -> None:
        self._failed += len(batch)
        raise SinkDeliveryError("delivered none")

    def losses(self) -> SinkLosses | None:
        return SinkLosses(dropped=0, failed=self._failed)


def _span(name: str) -> list[dict[str, object]]:
    return [{"event": name}]


# --- FR-002: read_losses is the single, total probe --------------------------------------


def test_read_losses_returns_the_snapshot() -> None:
    assert read_losses(CountingSink(dropped=2, failed=3)) == SinkLosses(dropped=2, failed=3)


def test_a_sink_without_the_accessor_reports_nothing() -> None:
    assert read_losses(QuietSink()) is None


def test_a_raising_accessor_is_absorbed() -> None:
    assert read_losses(BrokenLossesSink()) is None


def test_a_wrong_shaped_return_is_refused() -> None:
    """Two ints in a bare tuple would read fine positionally and lie about the contract."""
    assert read_losses(WrongShapeSink()) is None


def test_a_non_callable_losses_attribute_is_refused() -> None:
    sink = QuietSink()
    sink.losses = SinkLosses(dropped=1, failed=1)  # type: ignore[attr-defined]
    assert read_losses(sink) is None


# --- FR-003: health() carries the sink's snapshot ----------------------------------------


def test_health_reports_the_configured_sinks_losses() -> None:
    """SPEC-054 FR-005: the field reads the **configured** sink, on either delivery path.

    It was `worker.health().sink`, filled from `worker.sink`. The two differ after a declined
    swap and after any `configure()` on a retired worker, and the config is what
    `architecture.md` §12 names the authority for "installed" — so the sink is configured here
    rather than only handed to a worker.
    """
    sink = CountingSink(dropped=4, failed=5)
    log_foundry.configure(service="t", sink=sink)
    worker = Worker(sink, batch_size=1)
    install_worker(worker)
    try:
        assert log_foundry.health().sink == SinkLosses(dropped=4, failed=5)
    finally:
        worker.stop()


def test_health_sink_is_none_when_the_sink_reports_nothing() -> None:
    worker = Worker(QuietSink(), batch_size=1)
    install_worker(worker)
    try:
        assert log_foundry.health().sink is None
    finally:
        worker.stop()


def test_health_never_raises_on_a_broken_accessor() -> None:
    worker = Worker(BrokenLossesSink(), batch_size=1)
    install_worker(worker)
    try:
        health = log_foundry.health()
    finally:
        worker.stop()
    assert health.sink is None
    assert health.failed_batches == 0, "the rest of the snapshot is intact"


def test_health_sink_tracks_the_counters_live() -> None:
    sink = CountingSink()
    log_foundry.configure(service="t", sink=sink)
    worker = Worker(sink, batch_size=1)
    install_worker(worker)
    try:
        assert log_foundry.health().sink == SinkLosses(dropped=0, failed=0)
        sink._losses = SinkLosses(dropped=7, failed=0)
        assert log_foundry.health().sink == SinkLosses(dropped=7, failed=0)
    finally:
        worker.stop()


def test_no_sink_configured_reports_no_sink_losses() -> None:
    """The field is `None` because nothing is configured, not because no worker exists.

    Named for the causation since SPEC-054 FR-005: `health().sink` is filled from the
    **configured** sink on both delivery paths, so "no worker" stopped being the reason for a
    `None` here. The test below is the one that pins the path this used to describe.
    """
    import log_foundry

    assert log_foundry.health().sink is None


def test_health_reports_a_sinks_losses_with_no_worker_at_all() -> None:
    """SPEC-054 FR-005 AC-1 — probe 1, as a regression guard rather than as prose.

    The divergence that motivated the whole FR: against a `MultiSink` whose first child raises,
    one `info()` **inside** a span reported `SinkLosses(dropped=0, failed=N)` while the same call
    **outside** one reported `None`, with the sink's own `losses()` reading `failed=1`. That
    contradicts `docs/invariants.md` §2's observable — loss a sink absorbed is in `health().sink`
    — and it was the two-owner shape describing itself as the contract: `_worker_health`'s
    no-worker branch synthesized eight fields and not that one.

    Every other `health().sink` assertion in this file installs a worker, so **none of them
    discriminates**: reverting `_worker_health` to `sink=None` where no worker exists left the
    full suite green, measured. This one is on the orphan path with no worker built, and it
    asserts the sink's own `losses()` alongside, so the two cannot disagree silently again.
    """
    import log_foundry
    from log_foundry import _lifecycle
    from log_foundry.sinks.memory import MemorySink
    from log_foundry.sinks.multi import MultiSink

    class Raising(Sink):
        """A child that fails every batch, so the wrapper absorbs and counts one loss."""

        def emit(self, events: list[dict[str, object]]) -> None:
            """Fails, which `MultiSink` isolates and counts."""
            raise RuntimeError("this child is down")

        def close(self) -> None:
            """Releases nothing."""

    sink = MultiSink(Raising(), MemorySink())
    log_foundry.configure(service="t", sink=sink)
    log_foundry.info("outside a span, so no worker is ever built")

    assert _lifecycle._state.worker_exists() is None, (
        "the premise: this is the orphan path, where the field used to read None"
    )
    health = log_foundry.health()
    assert health.sink == SinkLosses(dropped=0, failed=1), (
        f"loss a sink absorbed is in health().sink on this path too — got {health.sink}"
    )
    assert health.sink == read_losses(sink), (
        "and it is the sink's own answer, not a second opinion"
    )
    assert health.orphan_lost == 0, (
        "the wrapper absorbed the child's failure, so nothing was lost to the caller"
    )


def test_health_sink_defaults_to_none_for_third_party_construction() -> None:
    assert Health(queued=0, dropped=0, failed_batches=0).sink is None


# --- FR-001: a sink that delivered nothing reaches the worker ----------------------------


def test_a_total_failure_reaches_failed_batches_and_flush() -> None:
    """Characterization, not a regression guard — ``DeadSink`` raises either way.

    The guard for the actual defect is ``test_a_dead_syslog_destination_now_reports_loss``
    below, against a shipped sink that used to absorb. This one pins the worker-side half of
    the contract: what a raising sink is supposed to produce.
    """
    worker = Worker(DeadSink(), batch_size=1, max_retries=0)
    try:
        worker.submit(_span("a"))
        assert not worker.flush(timeout=2.0)
        assert worker.health().failed_batches == 1
        assert worker.health().stopped_reason is None, "the drain thread survived"
    finally:
        worker.stop()


def test_the_worker_keeps_draining_after_a_total_failure() -> None:
    class FlakySink(QuietSink):
        def __init__(self) -> None:
            super().__init__()
            self.calls = 0

        def emit(self, batch: list[dict[str, object]]) -> None:
            self.calls += 1
            if self.calls == 1:
                raise SinkDeliveryError("first batch is dead")
            super().emit(batch)

    sink = FlakySink()
    worker = Worker(sink, batch_size=1, max_retries=0)
    try:
        worker.submit(_span("a"))
        worker.flush(timeout=2.0)
        worker.submit(_span("b"))
        assert worker.flush(timeout=2.0)
    finally:
        worker.stop()
    assert [e["event"] for batch in sink.batches for e in batch] == ["b"]


# --- FR-002: MultiSink aggregates the tree ------------------------------------------------


def test_multisink_sums_its_children() -> None:
    multi = MultiSink(CountingSink(dropped=1, failed=2), CountingSink(dropped=10, failed=20))
    assert multi.losses() == SinkLosses(dropped=11, failed=22)


def test_multisink_skips_children_that_report_nothing_or_break() -> None:
    multi = MultiSink(QuietSink(), BrokenLossesSink(), CountingSink(dropped=3, failed=4))
    assert multi.losses() == SinkLosses(dropped=3, failed=4)


def test_multisink_aggregation_nests() -> None:
    inner = MultiSink(CountingSink(dropped=1, failed=1), CountingSink(dropped=2, failed=2))
    assert MultiSink(inner, CountingSink(dropped=5, failed=0)).losses() == SinkLosses(dropped=8, failed=3)


def test_multisink_excludes_its_own_call_counter() -> None:
    """``MultiSink.failed`` still stays out of the sum, but the silent child no longer does.

    ~~adding it to a per-event sum has no unit~~ — the half of this that was right, kept
    (SPEC-036 FR-005 AC-4/AC-4a). ``failed`` counts child *calls*, so it is still excluded.
    What was wrong was the consequence: this test asserted ``failed=6``, the reporting child's
    figure alone, over a fan-out where a second destination had taken nothing at all. The dead
    child is now counted in the unit the field actually has — events — so the total is 7.
    """
    multi = MultiSink(DeadSink(), CountingSink(dropped=0, failed=6))
    multi.emit([{"a": 1}])  # a sibling took it, so a partial fan-out failure does not raise
    assert multi.failed == 1, "the child call that raised is still counted, in calls"
    assert multi.losses() == SinkLosses(dropped=0, failed=7), (
        "6 from the reporting child, 1 event from the silent one — not 6, and not 6 + a call"
    )


def test_a_fan_out_whose_children_all_report_nothing_reports_nothing() -> None:
    """A tree of silent children has not given a clean bill of health (FR-003).

    Unchanged by SPEC-036 FR-005: this pins the case where nothing has been *lost*, and the
    ``None`` there is still right. It is a silent child that has lost a batch which now reports,
    which is the test below.
    """
    assert MultiSink().losses() is None
    assert MultiSink(QuietSink(), QuietSink()).losses() is None
    assert MultiSink(QuietSink(), CountingSink()).losses() == SinkLosses(dropped=0, failed=0), (
        "one reporting child makes the total meaningful"
    )


# --- SPEC-036 FR-005: a permanently dead child is visible ---------------------------------


def test_a_permanently_dead_silent_child_reports_its_loss() -> None:
    """AC-1. Measured before the fix: 9 events on the good child, 0 on the dead one, all zeros.

    ``MultiSink.emit`` isolates the failing child and returns normally, which is right, so the
    worker never retried and ``flush()`` read truthy. The only channel that said anything was a
    stderr line per batch — the one surface this arc has repeatedly shown is not a monitor.
    """
    multi = MultiSink(QuietSink(), DeadSink())
    for _ in range(3):
        multi.emit([{"a": 1}, {"b": 2}])

    losses = multi.losses()
    assert losses is not None, "a fan-out losing every event to one child must not report None"
    assert losses.failed == 6, "three batches of two events, all lost at the silent child"


def test_a_healthy_fan_out_still_reports_zero() -> None:
    """AC-6. The counter must not move on the success path."""
    multi = MultiSink(QuietSink(), CountingSink(dropped=0, failed=0))
    multi.emit([{"a": 1}, {"b": 2}])
    assert multi.losses() == SinkLosses(dropped=0, failed=0)


def test_a_child_that_gains_losses_is_categorised_at_the_time_of_each_failure() -> None:
    """SPEC-036 AC-3, restated by SPEC-058 FR-007: there is no category left to decide.

    ~~Silence is decided per call by ``read_losses``, not cached at construction.~~ — superseded
    by SPEC-058 FR-007. The fan-out no longer asks whether a failing child reports: it counts
    every raise it swallows, in events, at the moment ``emit`` returns. So a child *gaining* a
    ``losses()`` still makes the total **rise**, for a simpler reason than before — the 3 the
    fan-out absorbed stay absorbed, and the child's own 1 is added on top. The figures are the
    same under both rules (3, then 4), which is why this test kept its name; what changed is
    that a raising child that reports from the start is now absorbed too, which the three tests
    below pin. The fall in the other direction, a child that *stops* reporting, is unchanged.
    """

    class LateReporter(QuietSink):
        """Silent until ``reporting`` is set, like a wrapper with no inner sink yet."""

        reporting = False

        def emit(self, batch: list[dict[str, object]]) -> None:
            raise SinkDeliveryError("delivered none")

        def losses(self) -> SinkLosses | None:
            return SinkLosses(dropped=0, failed=1) if self.reporting else None

    child = LateReporter()
    multi = MultiSink(QuietSink(), child)
    multi.emit([{"a": 1}, {"b": 2}, {"c": 3}])

    silent_total = multi.losses()
    assert silent_total is not None and silent_total.failed == 3, "counted while silent"

    child.reporting = True
    reporting_total = multi.losses()
    assert reporting_total is not None
    assert reporting_total.failed == 4, (
        "3 already accrued while it was silent, plus the 1 it now reports itself — a rise"
    )


def test_the_aggregate_can_fall_when_a_child_stops_reporting() -> None:
    """AC-3's recorded consequence, in the direction it is actually reachable.

    ``SinkLosses`` documents itself as cumulative for the sink's lifetime, and this total is not:
    a child that stops reporting takes its own figure out of the sum. Recorded rather than
    prevented, because the alternative is a category cached at construction.
    """

    class StopsReporting(QuietSink):
        reporting = True

        def losses(self) -> SinkLosses | None:
            return SinkLosses(dropped=0, failed=4) if self.reporting else None

    child = StopsReporting()
    multi = MultiSink(child, CountingSink(dropped=0, failed=1))
    before = multi.losses()
    assert before is not None and before.failed == 5, "4 from the child, 1 from its sibling"

    child.reporting = False
    after = multi.losses()
    assert after is not None and after.failed == 1, (
        "5 -> 1: the child took its own figure out of the sum, so a total that documents itself "
        "as cumulative for the sink's lifetime fell"
    )


def test_the_aggregate_does_not_double_count_a_reporting_child() -> None:
    """SPEC-036 AC-2, reversed in part by SPEC-058 FR-007: the reporting child is absorbed too.

    ~~The exact total, with one reporting child and one silent one: 4 the reporting child
    counted itself + 4 events at the silent one, 8 and not 12.~~ — superseded by SPEC-058
    FR-007. A deferring child raises having counted nothing, so trusting a reporting child to
    have counted its own loss left that loss in no term. The fan-out now absorbs every raise it
    swallows, and 12 is the accepted figure: the reporting child's 4 are in ``failed`` twice,
    once as its own count and once as the fan-out's. ``failed`` is the upper-bound term
    (``SinkLosses``), so this over-count is the documented cost; ``dropped``, the exact term, is
    still never counted twice, and the name keeps that half of its claim.
    """
    multi = MultiSink(QuietSink(), FailingReporter(), DeadSink())
    multi.emit([{"a": 1}, {"b": 2}, {"c": 3}, {"d": 4}])  # a sibling took it, so no total failure

    assert multi.losses() == SinkLosses(dropped=0, failed=12), (
        "4 the reporting child counted itself + 4 absorbed for it + 4 absorbed for the silent one"
    )
    assert multi.failed == 2, "and the call counter still counts calls, both of them"


def test_a_reporting_child_that_fails_is_absorbed_by_the_fan_out_too() -> None:
    """SPEC-058 FR-007 at the boundary: a swallowed raise is absorbed whatever the child reports.

    Renamed from ``..._is_never_charged_twice``, which stated the SPEC-036 claim FR-007
    reverses. The child's own 3 are in the sum, and the fan-out adds the batch it swallowed.
    """
    multi = MultiSink(QuietSink(), FailingReporter())
    multi.emit([{"a": 1}, {"b": 2}, {"c": 3}])

    assert multi.losses() == SinkLosses(dropped=0, failed=6), (
        "the child's own 3, plus the 3 the fan-out absorbed when it swallowed the raise"
    )


def test_a_reporting_child_that_does_not_self_count_is_absorbed_by_the_fan_out() -> None:
    """The premise SPEC-036 FR-005 rested on, and the reason SPEC-058 FR-007 removed it.

    Renamed from ``..._stays_invisible``. ~~The fix leaves a reporting child to report itself,
    which is only safe because a sink that raises also counts; a child implementing ``losses()``
    that raises without self-counting is therefore invisible.~~ — superseded by SPEC-058 FR-007.
    Every deferring sink is exactly such a child: under the deferral rule a raising ``emit``
    counts nothing, so the catcher above owns the batch, and when a sibling delivered the
    catcher is this fan-out. It therefore counts the swallowed batch for a reporting child as it
    always did for a silent one.
    """

    class ReportsNothingUseful(QuietSink):
        def emit(self, batch: list[dict[str, object]]) -> None:
            raise SinkDeliveryError("delivered none, and counts nothing")

        def losses(self) -> SinkLosses | None:
            return SinkLosses(dropped=0, failed=0)

    multi = MultiSink(QuietSink(), ReportsNothingUseful())
    multi.emit([{"a": 1}, {"b": 2}])

    assert multi.losses() == SinkLosses(dropped=0, failed=2), (
        "the child reported zero, but its raise was swallowed here, so its two events are absorbed"
    )


def test_a_failed_close_moves_no_event_counter() -> None:
    """AC-2, the other direction: ``close()`` has no batch, so it cannot move an events counter.

    A ``+1`` here would mix units in exactly the way that keeps ``failed`` out of the sum, and a
    client buffer lost to a failed close is of unknown size. Recorded as a decision because the
    obvious reading of "apply FR-005 to every failure path" gets this wrong.
    """

    class UncloseableSink(QuietSink):
        def close(self) -> None:
            raise SinkDeliveryError("close refused")

    multi = MultiSink(UncloseableSink())
    multi.close()

    assert multi.failed == 1, "the failed close is counted, in calls"
    assert multi.losses() is None, "but it invents no event count"


# --- FR-004: the contract is on the interface --------------------------------------------


def test_a_pre_spec026_sink_still_satisfies_the_protocol() -> None:
    """``losses()`` is optional: adding it to the Protocol would break third-party sinks."""
    assert isinstance(QuietSink(), Sink)
    assert not hasattr(Sink, "losses")


# --- FR-001 / FR-002: the socket transport ------------------------------------------------


class _HalfDeadSocket:
    """A socket that takes the first message and refuses every one after it."""

    def __init__(self) -> None:
        self.sent: list[bytes] = []

    def sendto(self, data: bytes, addr: tuple) -> None:
        if self.sent:
            raise OSError(111, "Connection refused")
        self.sent.append(data)

    def close(self) -> None:
        return None


def test_socket_transport_raises_when_nothing_was_sent(monkeypatch) -> None:
    from test_sinks_syslog import RefusingSocket

    monkeypatch.setattr(socket_mod, "_make_udp", lambda host: RefusingSocket())
    monkeypatch.setattr(_engine, "BACKOFF_BASE", 0.0)
    transport = socket_mod.SocketTransport(
        "h", 1, transport="udp", max_retries=0, frame=lambda e: e["raw"]
    )

    with pytest.raises(SinkDeliveryError):
        emit_via_deliver(transport, [{"raw": b"a"}, {"raw": b"b"}])
    assert transport.losses() == SinkLosses(dropped=0, failed=2)


def test_socket_transport_does_not_raise_on_a_partial_send(monkeypatch) -> None:
    """The worker's retry would re-send the message that already landed."""
    sock = _HalfDeadSocket()
    monkeypatch.setattr(socket_mod, "_make_udp", lambda host: sock)
    monkeypatch.setattr(_engine, "BACKOFF_BASE", 0.0)
    transport = socket_mod.SocketTransport(
        "h", 1, transport="udp", max_retries=0, frame=lambda e: e["raw"]
    )

    emit_via_deliver(transport, [{"raw": b"a"}, {"raw": b"b"}])  # must not raise

    assert sock.sent == [b"a"]
    assert transport.losses() == SinkLosses(dropped=0, failed=1)


def test_an_empty_send_is_not_a_total_failure(monkeypatch) -> None:
    monkeypatch.setattr(socket_mod, "_make_udp", lambda host: _HalfDeadSocket())
    transport = socket_mod.SocketTransport("h", 1, transport="udp")
    assert transport.deliver([]).outcomes == ()  # must not raise


def test_a_dead_syslog_destination_now_reports_loss(monkeypatch) -> None:
    """The measured reading SPEC-026 was written from: flush() True, health() all zeros."""
    from log_foundry.sinks.syslog import SyslogSink
    from test_sinks_syslog import RefusingSocket

    monkeypatch.setattr(socket_mod, "_make_udp", lambda host: RefusingSocket())
    monkeypatch.setattr(_engine, "BACKOFF_BASE", 0.0)
    sink = SyslogSink("loghost", transport="udp", max_retries=0)
    log_foundry.configure(service="t", sink=sink)
    worker = Worker(sink, batch_size=1, max_retries=0)
    install_worker(worker)
    try:
        worker.submit(_span("a"))
        assert not worker.flush(timeout=2.0)
        health = log_foundry.health()
    finally:
        worker.stop()
    assert health.failed_batches == 1
    assert health.sink == SinkLosses(dropped=0, failed=1)


# --- FR-001 / FR-002: HTTPSink and its platform subclasses --------------------------------


def test_every_platform_subclass_inherits_the_raise() -> None:
    """Each builds its own body and calls ``_send``, so the rule lives there, not in each emit.

    The list is tied to the derived HTTP-subclass population (SPEC-056 FR-005): a sink missing
    from it used to fail nothing, which is how `OpenSearchSink` went unbuilt here.
    """
    from log_foundry.sinks.datadog import DatadogSink
    from log_foundry.sinks.elasticsearch import ElasticsearchSink, OpenSearchSink
    from log_foundry.sinks.honeycomb import HoneycombSink
    from log_foundry.sinks.loki import LokiSink
    from log_foundry.sinks.newrelic import NewRelicSink
    from log_foundry.sinks.otlp import OTLPSink
    from log_foundry.sinks.splunk import SplunkHECSink
    from test_public_surface import _http_sink_subclasses
    from test_sinks_http import FakeOpener, FakeResponse

    builders = [
        lambda opener: HTTPSink("http://x", max_retries=0, opener=opener),
        lambda opener: DatadogSink("k", max_retries=0, opener=opener),
        lambda opener: SplunkHECSink("http://x", "t", max_retries=0, opener=opener),
        lambda opener: NewRelicSink("k", max_retries=0, opener=opener),
        lambda opener: HoneycombSink("k", "d", max_retries=0, opener=opener),
        lambda opener: LokiSink("http://x", max_retries=0, opener=opener),
        lambda opener: ElasticsearchSink("http://x", index="i", max_retries=0, opener=opener),
        lambda opener: OpenSearchSink("http://x", index="i", max_retries=0, opener=opener),
        lambda opener: OTLPSink(max_retries=0, opener=opener),
    ]
    built: set[str] = set()
    for build in builders:
        sink = build(FakeOpener([FakeResponse(503, b"down")]))
        with pytest.raises(SinkDeliveryError):
            sink.emit([{"a": 1}])
        assert sink.losses().failed == 1, type(sink).__name__
        built.add(type(sink).__name__)
    derived = {cls.name for _, cls in _http_sink_subclasses()}
    listed = built - {"HTTPSink"}
    assert listed == derived, f"the list and the population differ: {listed ^ derived}"


def test_http_losses_report_oversized_drops_separately() -> None:
    from test_sinks_http import FakeOpener

    sink = HTTPSink("http://x", opener=FakeOpener())
    sink.dropped_oversized = 2
    assert sink.losses() == SinkLosses(dropped=2, failed=0)


def test_elasticsearch_item_errors_are_partial_and_do_not_raise() -> None:
    import json as _json

    from log_foundry.sinks.elasticsearch import ElasticsearchSink
    from test_sinks_http import FakeOpener, FakeResponse

    body = _json.dumps(
        {"errors": True, "items": [{"index": {"error": "nope"}}, {"index": {}}]}
    ).encode("utf-8")
    sink = ElasticsearchSink(
        "http://x", index="i", opener=FakeOpener([FakeResponse(200, body)])
    )

    sink.emit([{"a": 1}, {"b": 2}])  # one item landed, so this must not raise

    assert sink.item_errors == 1
    assert sink.losses() == SinkLosses(dropped=0, failed=1)


def test_an_empty_http_batch_never_raises() -> None:
    from test_sinks_http import FakeOpener

    opener = FakeOpener()
    HTTPSink("http://x", opener=opener).emit([])
    assert opener.calls == []


# --- FR-001 / FR-002: SentrySink sends one envelope per event -----------------------------


def test_sentry_absorbs_a_per_event_failure_when_something_landed() -> None:
    from log_foundry.sinks.sentry import SentrySink
    from test_sinks_http import FakeOpener, FakeResponse

    opener = FakeOpener([FakeResponse(500, b""), FakeResponse(200, b"{}")])
    sink = SentrySink(
        "http://k@sentry.local/1", backend="http", max_retries=0, opener=opener
    )

    sink.emit([{"level": "ERROR"}, {"level": "ERROR"}])  # second one lands

    assert sink.sent == 1
    assert sink.losses() == SinkLosses(dropped=0, failed=1)


def test_sentry_raises_when_no_envelope_landed() -> None:
    from log_foundry.sinks.sentry import SentrySink
    from test_sinks_http import FakeOpener, FakeResponse

    sink = SentrySink(
        "http://k@sentry.local/1",
        backend="http",
        max_retries=0,
        opener=FakeOpener([FakeResponse(500, b"")]),
    )
    with pytest.raises(SinkDeliveryError):
        sink.emit([{"level": "ERROR"}, {"level": "ERROR"}])


def test_sentry_skipping_every_event_is_a_successful_emit() -> None:
    from log_foundry.sinks.sentry import SentrySink
    from test_sinks_http import FakeOpener

    sink = SentrySink("http://k@sentry.local/1", backend="http", opener=FakeOpener())
    sink.emit([{"level": "INFO"}, {"level": "DEBUG"}])  # below min_level: never meant for Sentry
    assert (sink.skipped, sink.sent) == (2, 0)
    assert sink.losses() == SinkLosses(dropped=0, failed=0), "a filter is not a loss"


# --- FR-002: LogstashSink delegates to whichever backend it holds -------------------------


def test_logstash_losses_follow_the_active_backend(monkeypatch) -> None:
    from log_foundry.sinks.logstash import LogstashSink
    from test_sinks_http import FakeOpener, FakeResponse
    from test_sinks_syslog import RefusingSocket

    http = LogstashSink(url="http://ls", max_retries=0, opener=FakeOpener([FakeResponse(500)]))
    with pytest.raises(SinkDeliveryError):
        http.emit([{"a": 1}])
    assert http.losses() == SinkLosses(dropped=0, failed=1)

    monkeypatch.setattr(socket_mod, "_make_tcp", lambda host, port, timeout: RefusingSocket())
    monkeypatch.setattr(_engine, "BACKOFF_BASE", 0.0)
    sock = LogstashSink(host="ls", port=5044, max_retries=0)
    with pytest.raises(SinkDeliveryError):
        sock.emit([{"a": 1}])
    assert sock.losses() == SinkLosses(dropped=0, failed=1)


# --- FR-002: the accessor is safe to call while emit is running ---------------------------


def test_losses_is_safe_to_call_concurrently_with_emit() -> None:
    """FR-002: ``health()`` is a poll, so it lands mid-emit routinely."""
    import threading

    started, release = threading.Event(), threading.Event()

    class SlowSink(QuietSink):
        def __init__(self) -> None:
            super().__init__()
            self.failed = 0

        def emit(self, batch: list[dict[str, object]]) -> None:
            started.set()
            release.wait(2.0)
            self.failed += len(batch)
            super().emit(batch)

        def losses(self) -> SinkLosses:
            return SinkLosses(dropped=0, failed=self.failed)

    sink = SlowSink()
    log_foundry.configure(service="t", sink=sink)
    worker = Worker(sink, batch_size=1)
    install_worker(worker)
    try:
        worker.submit(_span("a"))
        assert started.wait(2.0), "the emit is in flight"
        assert log_foundry.health().sink == SinkLosses(dropped=0, failed=0)
        release.set()
    finally:
        worker.stop()
    assert log_foundry.health().sink == SinkLosses(dropped=0, failed=1)


# --- review follow-ups: wrappers, the SDK path, an all-rejected bulk ----------------------


def test_filtering_and_transform_report_the_inner_sinks_losses() -> None:
    """A wrapper that reported nothing would hide the destination it wraps (FR-003)."""
    from log_foundry.sinks.filtering import FilteringSink
    from log_foundry.sinks.transform import TransformSink

    inner = CountingSink(dropped=2, failed=3)
    assert FilteringSink(inner, min_level="ERROR").losses() == SinkLosses(dropped=2, failed=3)
    assert TransformSink(inner, lambda e: e).losses() == SinkLosses(dropped=2, failed=3)


def test_a_wrapper_passes_an_unreporting_inner_sink_through_as_none() -> None:
    """FR-003 separates "reports nothing" from "reports no loss"; a wrapper must not flatten it."""
    from log_foundry.sinks.filtering import FilteringSink
    from log_foundry.sinks.transform import TransformSink

    assert FilteringSink(QuietSink()).losses() is None
    assert TransformSink(QuietSink(), lambda e: e).losses() is None
    assert Worker(FilteringSink(QuietSink()), batch_size=1).health().sink is None


def test_sentry_transport_errors_are_isolated_per_event() -> None:
    """A ``capture_event`` that raises mid-batch would duplicate what Sentry already took."""
    from log_foundry.sinks.sentry import SentrySink

    class FlakySDK:
        def __init__(self) -> None:
            self.calls = 0

        def capture_event(self, event: dict) -> str:
            self.calls += 1
            if self.calls == 1:
                raise RuntimeError("transport down")
            return "an-event-id"

    flaky = FlakySDK()
    sink = SentrySink(client=flaky)

    sink.emit([{"level": "ERROR"}, {"level": "ERROR"}])  # the second lands: must not raise

    assert (flaky.calls, sink.sent, sink.transport_errors) == (2, 1, 1)
    assert sink.losses() == SinkLosses(dropped=0, failed=1)


def test_sentry_sdk_raises_when_every_capture_failed() -> None:
    from log_foundry.sinks.sentry import SentrySink

    class DeadSDK:
        def capture_event(self, event: dict) -> None:
            raise RuntimeError("transport down")

    with pytest.raises(SinkDeliveryError):
        SentrySink(client=DeadSDK()).emit([{"level": "ERROR"}, {"level": "ERROR"}])


def _bulk(*errors: bool) -> bytes:
    import json as _json

    items = [{"index": {"error": "nope"} if bad else {}} for bad in errors]
    return _json.dumps({"errors": any(errors), "items": items}).encode("utf-8")


def test_elasticsearch_raises_when_the_bulk_response_rejected_every_item() -> None:
    """A 200 that indexed nothing is a total failure like any other (FR-001)."""
    from log_foundry.sinks.elasticsearch import ElasticsearchSink
    from test_sinks_http import FakeOpener, FakeResponse

    sink = ElasticsearchSink(
        "http://x", index="i", opener=FakeOpener([FakeResponse(200, _bulk(True, True))])
    )
    with pytest.raises(SinkDeliveryError):
        sink.emit([{"a": 1}, {"b": 2}])
    assert sink.item_errors == 2


def test_elasticsearch_partial_rejection_still_does_not_raise() -> None:
    from log_foundry.sinks.elasticsearch import ElasticsearchSink
    from test_sinks_http import FakeOpener, FakeResponse

    sink = ElasticsearchSink(
        "http://x", index="i", opener=FakeOpener([FakeResponse(200, _bulk(True, False))])
    )
    sink.emit([{"a": 1}, {"b": 2}])  # one landed: retrying would duplicate it
    assert sink.item_errors == 1


def test_an_unreadable_bulk_body_is_not_read_as_a_total_failure() -> None:
    from log_foundry.sinks.elasticsearch import ElasticsearchSink
    from test_sinks_http import FakeOpener, FakeResponse

    sink = ElasticsearchSink(
        "http://x", index="i", opener=FakeOpener([FakeResponse(200, b"not json")])
    )
    sink.emit([{"a": 1}])  # the request succeeded; an unparseable body is no evidence against it
    assert sink.item_errors == 0


def test_a_negative_max_retries_still_makes_one_attempt() -> None:
    """``Worker._emit`` floors its own for exactly this shape (SPEC-021)."""
    from test_sinks_http import FakeOpener, FakeResponse

    opener = FakeOpener([FakeResponse(500, b"")])
    sink = HTTPSink("http://x", max_retries=-1, opener=opener)
    with pytest.raises(SinkDeliveryError):
        sink.emit([{"a": 1}])
    assert len(opener.calls) == 1, "abandoned with no attempt made is a silent loss"
    assert sink.losses() == SinkLosses(dropped=0, failed=1)


# --- re-review follow-ups -----------------------------------------------------------------


class _RaisingOpener:
    """An opener whose Nth call raises something that is neither URLError nor OSError."""

    def __init__(self, fail_on: int, exc: Exception) -> None:
        self.calls = 0
        self._fail_on = fail_on
        self._exc = exc

    def __call__(self, request, timeout=None):
        from test_sinks_http import FakeResponse

        self.calls += 1
        if self.calls == self._fail_on:
            raise self._exc
        return FakeResponse(200, b"{}")


def test_sentry_absorbs_an_exception_http_sink_does_not_catch() -> None:
    """``HTTPSink`` retries URLError, OSError and HTTPException; an opener's RuntimeError is none.

    Since SPEC-070 FR-001 ``HTTPSink._send`` catches the ``RuntimeError`` too, but ``SentrySink``
    asks it (``count_unexpected=False``) to re-raise one it does not retry, uncounted, so it is
    still this sink's guard that counts it, on ``.transport_errors``.

    This used to raise ``IncompleteRead`` from the opener, which ``HTTPSink`` now catches as a
    pre-status protocol error, so it no longer reaches ``SentrySink``'s own guard.
    """
    from log_foundry.sinks.sentry import SentrySink

    opener = _RaisingOpener(3, RuntimeError("injected opener"))
    sink = SentrySink(
        "http://k@sentry.local/1", backend="http", max_retries=0, opener=opener
    )

    sink.emit([{"level": "ERROR"}] * 5)  # two already accepted: must not propagate

    assert (sink.sent, sink.transport_errors) == (4, 1)
    assert sink.losses() == SinkLosses(dropped=0, failed=1)


def test_sentry_counts_a_pre_status_protocol_error_as_abandoned(capsys) -> None:
    """A garbage status line is ``HTTPSink``'s connection error now: counted there, not here."""
    import http.client

    from log_foundry.sinks.sentry import SentrySink

    opener = _RaisingOpener(3, http.client.BadStatusLine("garbage"))
    sink = SentrySink("http://k@sentry.local/1", backend="http", max_retries=0, opener=opener)

    sink.emit([{"level": "ERROR"}] * 5)

    assert (sink.sent, sink.transport_errors) == (4, 0)
    assert sink.failed == 1
    assert sink.losses() == SinkLosses(dropped=0, failed=1)
    assert "connection error, BadStatusLine" in capsys.readouterr().err


def test_sentry_counts_an_unreadable_2xx_envelope_as_sent() -> None:
    """Sentry's status is its whole answer, so a 2xx whose body cannot be read was accepted."""
    import http.client

    from log_foundry.sinks.sentry import SentrySink
    from test_sinks_http import FakeOpener, FakeResponse

    class _Unreadable(FakeResponse):
        def read(self) -> bytes:
            raise http.client.IncompleteRead(b"")

    ok = FakeResponse(200, b"{}")
    opener = FakeOpener([ok, ok, _Unreadable(200, b""), ok, ok])
    sink = SentrySink("http://k@sentry.local/1", backend="http", max_retries=0, opener=opener)

    sink.emit([{"level": "ERROR"}] * 5)

    assert len(opener.calls) == 5
    assert (sink.sent, sink.transport_errors) == (5, 0)
    assert sink.losses() == SinkLosses(dropped=0, failed=0)


def test_a_longer_items_array_does_not_turn_a_partial_success_into_a_raise() -> None:
    """Reading a positional response that does not describe the batch is SPEC-018's rule."""
    from log_foundry.sinks.elasticsearch import ElasticsearchSink
    from test_sinks_http import FakeOpener, FakeResponse

    sink = ElasticsearchSink(
        "http://x",
        index="i",
        opener=FakeOpener([FakeResponse(200, _bulk(True, True, True))]),
    )
    sink.emit([{"a": 1}, {"b": 2}])  # 3 items for 2 events: unadjudicable, never a raise
    assert (sink.item_errors, sink.dropped_unadjudicated) == (0, 2)
    assert sink.losses() == SinkLosses(dropped=0, failed=2)


def test_a_short_items_array_is_not_read_as_a_partial_success() -> None:
    from log_foundry.sinks.elasticsearch import ElasticsearchSink
    from test_sinks_http import FakeOpener, FakeResponse

    sink = ElasticsearchSink(
        "http://x", index="i", opener=FakeOpener([FakeResponse(200, _bulk(True))])
    )
    sink.emit([{"a": 1}, {"b": 2}])  # 1 item for 2 events: the outcome is simply unknown
    assert sink.dropped_unadjudicated == 2


def test_socket_transport_floors_a_negative_max_retries(monkeypatch) -> None:
    from test_sinks_syslog import RefusingSocket

    sock = RefusingSocket()
    monkeypatch.setattr(socket_mod, "_make_udp", lambda host: sock)
    monkeypatch.setattr(_engine, "BACKOFF_BASE", 0.0)
    transport = socket_mod.SocketTransport("h", 1, transport="udp", max_retries=-1)

    with pytest.raises(SinkDeliveryError):
        emit_via_deliver(transport, [{"a": 1}])
    assert transport.losses() == SinkLosses(dropped=0, failed=1), "abandoned without a counter"


def _es(payload: bytes) -> object:
    from log_foundry.sinks.elasticsearch import ElasticsearchSink
    from test_sinks_http import FakeOpener, FakeResponse

    return ElasticsearchSink(
        "http://x", index="i", opener=FakeOpener([FakeResponse(200, payload)])
    )


def test_a_bulk_body_whose_items_cannot_be_read_is_not_read_as_success() -> None:
    """``errors: true`` plus nothing readable is "cannot tell", not "nothing failed"."""
    import json as _json

    unreadable = [
        _json.dumps({"errors": True, "items": ["x", "y"]}).encode("utf-8"),
        _json.dumps({"errors": True, "items": [{"index": "boom"}, {"index": "boom"}]}).encode(
            "utf-8"
        ),
        _json.dumps({"errors": True, "items": []}).encode("utf-8"),
        _json.dumps({"errors": True}).encode("utf-8"),
        # Heterogeneous: one readable rejection beside one unreadable entry. Without the shape
        # check this reads as a *partial* failure (item_errors=1, no raise) — the whole point of
        # routing it through ``usable_results`` rather than a bare ``isinstance(list)``.
        _json.dumps({"errors": True, "items": [{"index": {"error": "x"}}, "junk"]}).encode(
            "utf-8"
        ),
    ]
    for payload in unreadable:
        sink = _es(payload)
        sink.emit([{"a": 1}, {"b": 2}])  # never a raise: the request itself succeeded
        assert sink.dropped_unadjudicated == 2, payload
        assert sink.item_errors == 0, payload
        assert sink.losses() == SinkLosses(dropped=0, failed=2), payload


def test_an_error_under_a_second_action_key_is_still_an_error() -> None:
    """Reading only the first key would score a rejected item as indexed."""
    import json as _json

    payload = _json.dumps(
        {"errors": True, "items": [{"create": {}, "index": {"error": "nope"}}]}
    ).encode("utf-8")
    sink = _es(payload)
    with pytest.raises(SinkDeliveryError):
        sink.emit([{"a": 1}])  # the one event was rejected, so nothing was indexed
    assert sink.item_errors == 1


# ============================================================================================
# Phase 3 — the queue, stream and database sinks (SPEC-026 FR-001, FR-002)
# ============================================================================================


def _worker_sees(sink) -> tuple[int, bool]:
    """Drive one batch through a real Worker; return (failed_batches, flush_verdict)."""
    worker = Worker(sink, batch_size=1, max_retries=0)
    try:
        worker.submit(_span("a"))
        verdict = worker.flush(timeout=2.0)
        return worker.health().failed_batches, verdict
    finally:
        worker.stop()


def test_every_phase_3_sink_reaches_failed_batches_and_flush(monkeypatch) -> None:
    """The two assertions SPEC-026 was written from, against each shipped remote transport."""
    from log_foundry.sinks.clickhouse import ClickHouseSink
    from log_foundry.sinks.eventhubs import AzureEventHubsSink
    from log_foundry.sinks.firehose import FirehoseSink
    from log_foundry.sinks.kinesis import KinesisSink
    from log_foundry.sinks.postgres import PostgresSink
    from log_foundry.sinks.rabbitmq import RabbitMQSink
    from log_foundry.sinks.redis import RedisStreamsSink
    from log_foundry.sinks.sns import SNSSink
    from log_foundry.sinks.sqs import SQSSink
    from test_sinks_clickhouse import FakeClickHouse
    from test_sinks_eventhubs import FakeProducer
    from test_sinks_firehose import FakeFirehose
    from test_sinks_kinesis import FakeKinesis
    from test_sinks_mongodb import FakeCollection
    from test_sinks_mongodb import make_sink as make_mongo_sink
    from test_sinks_postgres import FakeConnection as FakePG
    from test_sinks_rabbitmq import FakeConnection as FakeAMQP
    from test_sinks_redis import FakeRedis
    from test_sinks_sns import FakeSNS
    from test_sinks_sqs_fifo import FaultingClient

    # EventData(body) -> body, so the fake producer sees raw bytes and no azure import is
    # attempted (the same seam test_sinks_eventhubs.py patches).
    monkeypatch.setattr(
        "log_foundry.sinks.eventhubs._event_data_cls", lambda: lambda body: body
    )
    body = json.dumps({"event": "a"}).encode("utf-8")
    # A Firehose record carries FR-005's delimiter; a Kinesis one does not.
    firehose_body = body + b"\n"
    sinks = [
        RedisStreamsSink("s", client=FakeRedis(fail=True), max_retries=0),
        PostgresSink("logs", connection=FakePG(fail_times=-1), max_retries=0),
        ClickHouseSink("logs", client=FakeClickHouse(fail_times=-1), max_retries=0),
        make_mongo_sink(
            FakeCollection(error=RuntimeError("down"), error_times=-1), max_retries=0
        ),
        RabbitMQSink(
            exchange="e", routing_key="r", connection=FakeAMQP(fail_channels=99), max_retries=0
        ),
        AzureEventHubsSink(producer=FakeProducer(fail=True), max_retries=0),
        SQSSink("https://q/x", client=FaultingClient(sender_fault=False), max_retries=0),
        SNSSink("arn", client=FakeSNS(always_fail={"0"}), max_retries=0),
        KinesisSink("s", client=FakeKinesis(always_fail={body}), max_retries=0),
        FirehoseSink("s", client=FakeFirehose(always_fail={firehose_body}), max_retries=0),
    ]
    for sink in sinks:
        failed_batches, delivered = _worker_sees(sink)
        assert failed_batches == 1, type(sink).__name__
        assert not delivered, type(sink).__name__
        losses = read_losses(sink)
        assert losses is not None and losses.failed >= 1, type(sink).__name__


def test_kafka_raises_only_when_every_produce_was_refused() -> None:
    from log_foundry.sinks.kafka import KafkaSink

    class Producer:
        def __init__(self, refuse_from: int = 0, error: Exception | None = None) -> None:
            self.calls = 0
            self.produced: list[bytes] = []
            self._refuse_from = refuse_from
            self._error = error or BufferError("local queue full")

        def produce(self, topic, value, key, callback) -> None:
            self.calls += 1
            if len(self.produced) >= self._refuse_from:
                raise self._error
            self.produced.append(value)

        def poll(self, _timeout) -> None:
            pass

        def flush(self, timeout: float | None = None) -> int:
            return 0

    refusing = Producer(refuse_from=0)
    sink = KafkaSink("t", producer=refusing)
    with pytest.raises(SinkDeliveryError):
        sink.emit([{"a": 1}, {"b": 2}])
    assert refusing.calls == 2, "the premise: both messages were offered and refused"
    assert sink.losses() == SinkLosses(dropped=0, failed=2), (
        "on the engine (SPEC-094 FR-001) the inline adapter counts a failed run's events in "
        "failed before it raises, as every engine sink's does"
    )

    partial = KafkaSink("t", producer=Producer(refuse_from=1, error=ValueError("serialization")))
    partial.emit([{"a": 1}, {"b": 2}])  # one was accepted: retrying would duplicate it
    assert partial.losses() == SinkLosses(dropped=1, failed=0), (
        "a refusal other than a full queue beside a hand-off is still dropped (SPEC-113 FR-001)"
    )


def test_pubsub_raises_only_when_every_publish_was_refused() -> None:
    from log_foundry.sinks.pubsub import GooglePubSubSink

    class Client:
        def __init__(self, refuse_from: int = 0) -> None:
            self.calls = 0
            self._refuse_from = refuse_from

        def publish(self, topic, data):
            self.calls += 1
            if self.calls > self._refuse_from:
                raise RuntimeError("no credentials")
            from concurrent.futures import Future

            future: Future[str] = Future()
            future.set_result("id")
            return future

    refusing = Client(refuse_from=0)
    sink = GooglePubSubSink("t", client=refusing)
    with pytest.raises(SinkDeliveryError):
        sink.emit([{"a": 1}, {"b": 2}])
    assert refusing.calls == 2, "the premise: both events were offered and refused"
    assert sink.losses() == SinkLosses(dropped=0, failed=2), (
        "on the engine (SPEC-094 FR-002) the inline adapter counts a failed run's events in "
        "failed before it raises, as every engine sink's does"
    )

    partial = GooglePubSubSink("t", client=Client(refuse_from=1))
    partial.emit([{"a": 1}, {"b": 2}])
    assert partial.losses() == SinkLosses(dropped=1, failed=0)


def test_a_partly_delivered_batch_never_raises() -> None:
    """A retry there re-delivers what already landed — worse than the counted loss."""
    from log_foundry.sinks.kinesis import KinesisSink
    from log_foundry.sinks.sns import SNSSink
    from test_sinks_kinesis import FakeKinesis
    from test_sinks_sns import FakeSNS

    first = json.dumps({"trace_id": "t1", "a": 1}).encode("utf-8")
    kinesis = KinesisSink("s", client=FakeKinesis(always_fail={first}), max_retries=0)
    kinesis.emit([{"trace_id": "t1", "a": 1}, {"trace_id": "t2", "a": 2}])
    assert kinesis.failed == 1

    sns = SNSSink("arn", client=FakeSNS(always_fail={"0"}), max_retries=0)
    sns.emit([{"a": 1}, {"b": 2}])
    assert sns.failed == 1


def test_an_all_oversized_batch_reports_drops_and_does_not_raise() -> None:
    """An event that can never fit has nothing to retry, so it is not a delivery failure."""
    from log_foundry.sinks.kinesis import KinesisSink
    from test_sinks_kinesis import FakeKinesis

    sink = KinesisSink("s", client=FakeKinesis())
    sink.emit([{"pad": "x" * (1024 * 1024 + 100)}])  # no chunk is produced at all
    assert sink.losses() == SinkLosses(dropped=1, failed=0)


def test_an_empty_batch_never_raises_on_any_phase_3_sink() -> None:
    from log_foundry.sinks.clickhouse import ClickHouseSink
    from log_foundry.sinks.kinesis import KinesisSink
    from log_foundry.sinks.redis import RedisStreamsSink
    from log_foundry.sinks.sqs import SQSSink
    from test_sinks_clickhouse import FakeClickHouse
    from test_sinks_kinesis import FakeKinesis
    from test_sinks_redis import FakeRedis
    from test_sinks_sqs_fifo import FaultingClient

    for sink in (
        RedisStreamsSink("s", client=FakeRedis(fail=True)),
        ClickHouseSink("logs", client=FakeClickHouse(fail_times=-1)),
        KinesisSink("s", client=FakeKinesis(always_fail={b"x"})),
        SQSSink("https://q/x", client=FaultingClient(sender_fault=False)),
    ):
        sink.emit([])  # must not raise: an empty batch has not failed to deliver


def test_a_negative_max_retries_still_makes_one_attempt_on_every_retry_loop() -> None:
    """``Worker._emit`` floors its own (SPEC-021); an unfloored loop reports silent success."""
    from log_foundry.sinks.clickhouse import ClickHouseSink
    from log_foundry.sinks.redis import RedisStreamsSink
    from test_sinks_clickhouse import FakeClickHouse
    from test_sinks_redis import FakeRedis

    redis_client = FakeRedis(fail=True)
    with pytest.raises(SinkDeliveryError):
        RedisStreamsSink("s", client=redis_client, max_retries=-1).emit([{"a": 1}])
    assert len(redis_client.pipelines) == 1

    ch_client = FakeClickHouse(fail_times=-1)
    with pytest.raises(SinkDeliveryError):
        ClickHouseSink("logs", client=ch_client, max_retries=-1).emit([{"a": 1}])
    assert len(ch_client.inserts) == 1


def test_an_unadjudicable_chunk_does_not_make_emit_raise() -> None:
    """SPEC-018 abandons it rather than re-sending; raising would be that re-send."""
    from log_foundry.sinks.firehose import FirehoseSink
    from log_foundry.sinks.kinesis import KinesisSink
    from test_sinks_firehose import MalformedFirehose
    from test_sinks_kinesis import MalformedKinesis

    kinesis = KinesisSink("s", client=MalformedKinesis(None))
    kinesis.emit([{"a": 1}])
    assert kinesis.losses() == SinkLosses(dropped=0, failed=1)

    firehose = FirehoseSink("s", client=MalformedFirehose(None))
    firehose.emit([{"a": 1}])
    assert firehose.losses() == SinkLosses(dropped=0, failed=1)


def test_nats_reports_its_losses_and_raises_only_on_a_total_failure() -> None:
    """NATS drives its own loop, so it sits outside the shared worker loop above."""
    from log_foundry.sinks.nats import NATSSink
    from test_sinks_nats import FakeNATS

    dead = NATSSink("logs", client=FakeNATS(fail=True))
    try:
        with pytest.raises(SinkDeliveryError):
            dead.emit([{"a": 1}, {"b": 2}])
        assert read_losses(dead) == SinkLosses(dropped=0, failed=2)
    finally:
        dead.close()

    live = NATSSink("logs", client=FakeNATS())
    try:
        live.emit([{"a": 1}])
        assert read_losses(live) == SinkLosses(dropped=0, failed=0)
    finally:
        live.close()


# --- Phase 3 review follow-ups -------------------------------------------------------------


def test_an_oversized_event_does_not_cause_a_phantom_eventhubs_send(monkeypatch) -> None:
    """The SDK returns immediately on an empty batch — that is not a delivery anyone made."""
    from log_foundry.sinks.eventhubs import AzureEventHubsSink
    from test_sinks_eventhubs import FakeBatch

    monkeypatch.setattr(
        "log_foundry.sinks.eventhubs._event_data_cls", lambda: lambda body: body
    )

    class SDKFaithfulProducer:
        """``send_batch`` short-circuits an empty batch, as azure-eventhub's does."""

        def __init__(self, max_bytes: int) -> None:
            self.sizes: list[int] = []
            self._max = max_bytes

        def create_batch(self) -> FakeBatch:
            return FakeBatch(self._max)

        def send_batch(self, batch: FakeBatch) -> None:
            self.sizes.append(len(batch))
            if len(batch) == 0:
                return  # the SDK never contacts the hub
            raise RuntimeError("hub is down")

        def close(self) -> None:
            pass

    producer = SDKFaithfulProducer(max_bytes=64)
    sink = AzureEventHubsSink(producer=producer, max_retries=0)

    with pytest.raises(SinkDeliveryError):
        sink.emit([{"pad": "x" * 200}, {"ok": 1}])  # oversized, then a normal event

    assert 0 not in producer.sizes, "an empty batch is never sent"
    assert sink.losses() == SinkLosses(dropped=0, failed=1), (
        "the raise discards the oversize drop (SPEC-059 FR-001); the worker's abandon line owns it"
    )


def test_a_sender_fault_chunk_does_not_mask_a_recoverable_one() -> None:
    """Suppressing FR-006's re-send must not silently drop a chunk the retry could recover."""
    from log_foundry.sinks.sqs import SQSSink

    class SplitFaultClient:
        """The first request is all sender faults; every later one is a retryable error."""

        def __init__(self) -> None:
            self.calls: list[list[dict]] = []

        def send_message_batch(self, *, QueueUrl: str, Entries: list[dict]) -> dict:
            self.calls.append([dict(e) for e in Entries])
            fault = len(self.calls) == 1
            return {
                "Successful": [],
                "Failed": [
                    {
                        "Id": e["Id"],
                        "SenderFault": fault,
                        "Code": "MissingParameter" if fault else "InternalError",
                    }
                    for e in Entries
                ],
            }

    client = SplitFaultClient()
    sink = SQSSink("https://q/x", client=client, max_retries=0)
    with pytest.raises(SinkDeliveryError):
        sink.emit([{"log_id": f"l{i}"} for i in range(11)])  # 10 + 1 chunks
    assert len(client.calls) == 2
    assert sink.losses() == SinkLosses(dropped=0, failed=11)


def test_a_batch_of_nothing_but_sender_faults_still_keeps_fr006() -> None:
    from log_foundry.sinks.sqs import SQSSink
    from test_sinks_sqs_fifo import FaultingClient

    client = FaultingClient(sender_fault=True)
    sink = SQSSink("https://q/x", client=client, max_retries=3)
    sink.emit([{"log_id": "a"}, {"log_id": "b"}])  # must not raise
    assert len(client.calls) == 1, "and must not be re-sent"


def test_a_wholly_rejected_mongo_bulk_write_raises(capsys) -> None:
    """A bulk write the server rejected every document of inserted nothing (FR-001)."""
    from test_sinks_mongodb import FakeCollection, make_sink

    class Rejecting(FakeCollection):
        def insert_many(self, documents, ordered: bool = True):
            self.inserted.append((list(documents), ordered))
            err = RuntimeError("bulk failed")
            # Each entry names its document's index: since SPEC-074 FR-003 an entry naming none
            # cannot be paired, which counts the documents as unknown rather than rejected.
            err.details = {  # type: ignore[attr-defined]
                "writeErrors": [{"index": i} for i in range(len(list(documents)))]
            }
            raise err

    sink = make_sink(Rejecting())
    with pytest.raises(SinkDeliveryError):
        sink.emit([{"a": 1}, {"b": 2}])
    assert sink.losses() == SinkLosses(dropped=0, failed=2)
    assert "none were inserted" in capsys.readouterr().err


def test_an_all_oversized_batch_never_raises_on_any_chunking_sink() -> None:
    from log_foundry.sinks.firehose import FirehoseSink
    from log_foundry.sinks.kinesis import KinesisSink
    from log_foundry.sinks.sns import SNSSink
    from log_foundry.sinks.sqs import SQSSink
    from test_sinks_firehose import FakeFirehose
    from test_sinks_kinesis import FakeKinesis
    from test_sinks_sns import FakeSNS
    from test_sinks_sqs_fifo import FaultingClient

    huge = {"pad": "x" * (1024 * 1024 + 100)}
    for sink in (
        KinesisSink("s", client=FakeKinesis(always_fail={b"never"})),
        FirehoseSink("s", client=FakeFirehose(always_fail={b"never"})),
        SNSSink("arn", client=FakeSNS(always_fail={"0"})),
        SQSSink("https://q/x", client=FaultingClient(sender_fault=False)),
    ):
        sink.emit([huge])  # no chunk is produced, so there is nothing to have failed
        losses = read_losses(sink)
        assert losses is not None and losses == SinkLosses(dropped=1, failed=0), (
            type(sink).__name__
        )


def test_an_empty_batch_never_raises_on_the_per_item_sinks(monkeypatch) -> None:
    """FR-001's ``emit([])`` rule, for the five sinks the chunking loop above does not reach."""
    from log_foundry.sinks.eventhubs import AzureEventHubsSink
    from log_foundry.sinks.kafka import KafkaSink
    from log_foundry.sinks.nats import NATSSink
    from log_foundry.sinks.pubsub import GooglePubSubSink
    from log_foundry.sinks.rabbitmq import RabbitMQSink
    from test_sinks_eventhubs import FakeProducer
    from test_sinks_nats import FakeNATS
    from test_sinks_rabbitmq import FakeConnection

    monkeypatch.setattr(
        "log_foundry.sinks.eventhubs._event_data_cls", lambda: lambda body: body
    )

    class Refusing:
        def produce(self, *a, **kw):
            raise BufferError("full")

        def publish(self, *a, **kw):
            raise RuntimeError("down")

        def poll(self, _t): ...
        def flush(self): ...

    nats = NATSSink("logs", client=FakeNATS(fail=True))
    try:
        for sink in (
            KafkaSink("t", producer=Refusing()),
            GooglePubSubSink("t", client=Refusing()),
            RabbitMQSink(
                exchange="e", routing_key="r", connection=FakeConnection(fail_channels=99)
            ),
            AzureEventHubsSink(producer=FakeProducer(fail=True)),
            nats,
        ):
            sink.emit([])  # an empty batch has not failed to deliver
    finally:
        nats.close()


def test_a_duplicate_id_in_the_failed_array_cannot_understate_what_landed() -> None:
    """Counting failures rather than matching them could turn a partial success into a raise."""
    from log_foundry.sinks.sqs import SQSSink

    class DuplicateIdClient:
        """Reports entry '0' as failed twice — a shape real SQS never sends."""

        def __init__(self) -> None:
            self.calls = 0

        def send_message_batch(self, *, QueueUrl: str, Entries: list[dict]) -> dict:
            self.calls += 1
            return {
                "Successful": [{"Id": e["Id"]} for e in Entries if e["Id"] != "0"],
                "Failed": [
                    {"Id": "0", "SenderFault": False, "Code": "InternalError"},
                    {"Id": "0", "SenderFault": False, "Code": "InternalError"},
                ],
            }

    sink = SQSSink("https://q/x", client=DuplicateIdClient(), max_retries=0)
    sink.emit([{"log_id": "a"}, {"log_id": "b"}])  # entry '1' landed: must not raise
    # Since SPEC-074 FR-002 a reply naming one Id twice adjudicates none of the chunk: both
    # entries are counted once, as an upper bound, and nothing is resent.
    assert sink.failed == 2


# --- FR-004: the contract is reachable from where a caller reads it -------------------------


def test_the_public_facade_exports_what_health_returns() -> None:
    """``health().sink`` is a ``SinkLosses``; a caller should not have to reach into ``sinks``."""
    import log_foundry

    assert log_foundry.SinkLosses is SinkLosses
    assert log_foundry.SinkDeliveryError is SinkDeliveryError
    assert {"SinkLosses", "SinkDeliveryError"} <= set(log_foundry.__all__)


def test_the_sink_protocol_documents_both_rules() -> None:
    """A third-party sink that absorbs silently reintroduces the whole defect (FR-004)."""
    doc = Sink.emit.__doc__ or ""
    assert "delivered nothing" in doc, "the raise-on-total-failure rule"
    assert "Do not raise on partial failure" in doc
    assert "no-op and never raises" in doc, "the empty-batch rule"


def test_the_sink_protocol_documents_the_post_close_rule_in_both_directions() -> None:
    """Both halves, because either one alone is a rule an implementer gets wrong (SPEC-032 FR-002).

    Three shipped sinks absorbed a post-close batch, and stating only that half would have led
    the stateless sinks to refuse batches they deliver perfectly well — the defect inverted.
    ``close()`` carries the other end of it: the flag it sets is what ``emit`` reads.
    """
    emit_doc = Sink.emit.__doc__ or ""
    assert "released or invalidated something, raise rather than absorb" in emit_doc
    assert "keeps accepting" in emit_doc, "the converse, for a sink holding nothing to release"
    assert "loss the library invented" in emit_doc, "why refusing is not the safe default"

    close_doc = Sink.close.__doc__ or ""
    assert "the one a later" in close_doc and "reads" in close_doc, "the two are one decision"
    assert "before* releasing anything" in close_doc, "the ordering an implementer must follow"


def test_pubsub_names_which_counter_moved(capsys) -> None:
    """``rejected`` and ``failed`` mean different things; the line is where an operator sees which."""
    from log_foundry.sinks.pubsub import GooglePubSubSink

    class RefusingClient:
        """Refuses the first publish and accepts the rest, so the refusal's emit returns."""

        def __init__(self) -> None:
            self.calls = 0

        def publish(self, topic, data):
            self.calls += 1
            if self.calls == 1:
                raise RuntimeError("no credentials")
            return object()

    class UnconfirmedClient:
        def publish(self, topic, data):
            return self

        def result(self):
            raise TimeoutError("never acked")

    GooglePubSubSink("t", client=RefusingClient()).emit([{"a": 1}, {"a": 2}])
    refused = capsys.readouterr().err
    assert "refused the publish" in refused

    sink = GooglePubSubSink("t", client=UnconfirmedClient())
    sink.emit([{"a": 1}])
    sink.close()
    unconfirmed = capsys.readouterr().err
    assert "publish unconfirmed" in unconfirmed
    assert "refused" not in unconfirmed, "the two paths must not read alike"


def _sends_with_a_client_call() -> dict[str, ast.FunctionDef]:
    """Every `_send` in `sinks/` whose body calls `self.client.<method>(...)`.

    Derived on **shape**, not from a module list: a hard-coded `{sqs, sns, kinesis, firehose}`
    would leave a fifth AWS-shaped sink green, which is the whole point of the criterion this
    roster serves (SPEC-048 FR-002 AC-6). The same lesson SPEC-033's four-site defect and
    SPEC-028's three missing sinks both taught — a roster in prose is not a roster the tests check.
    """
    import pathlib

    import log_foundry

    found: dict[str, ast.FunctionDef] = {}
    for path in sorted((pathlib.Path(log_foundry.__file__).parent / "sinks").glob("*.py")):
        tree = ast.parse(path.read_text())
        for node in ast.walk(tree):
            if not isinstance(node, ast.FunctionDef) or node.name != "_send":
                continue
            calls_client = any(
                isinstance(call.func, ast.Attribute)
                and isinstance(call.func.value, ast.Attribute)
                and call.func.value.attr == "client"
                and isinstance(call.func.value.value, ast.Name)
                and call.func.value.value.id == "self"
                for call in ast.walk(node)
                if isinstance(call, ast.Call)
            )
            if calls_client:
                found[path.stem] = node
    return found


def test_every_send_that_calls_a_client_guards_it() -> None:
    """SPEC-048 FR-002 AC-6. An unguarded client call makes the worker duplicate what landed.

    A `ClientError` on chunk N propagated out of `emit` after chunks 1..N-1 had landed, and the
    worker retries whole batches — measured at `duplicates=500` for a 1,000-record Kinesis batch,
    with `losses()` reading (0, 0) throughout.

    The floor matters as much as the check: a derived roster with no floor goes quiet the moment
    the derivation breaks, and this repo already floors its fork and concurrency rosters for that
    reason. Four is the shipped population; a fifth is a decision somebody takes, not a silence.
    """
    roster = _sends_with_a_client_call()
    assert len(roster) >= 4, (
        f"the derivation found {len(roster)} `_send`s calling a client, expected at least the "
        f"four AWS batch sinks; found {sorted(roster)}"
    )
    assert {"sqs", "sns", "kinesis", "firehose"} <= set(roster), sorted(roster)

    unguarded = []
    for module, node in sorted(roster.items()):
        guarded = any(
            any(
                isinstance(handler.type, ast.Name) and handler.type.id == "Exception"
                for handler in try_node.handlers
            )
            and any(
                isinstance(call.func, ast.Attribute)
                and isinstance(call.func.value, ast.Attribute)
                and call.func.value.attr == "client"
                for call in ast.walk(try_node)
                if isinstance(call, ast.Call)
            )
            for try_node in ast.walk(node)
            if isinstance(try_node, ast.Try)
        )
        if not guarded:
            unguarded.append(module)
    assert unguarded == [], (
        f"these sinks call a client from `_send` without catching Exception around it, so a "
        f"client fault mid-batch escapes `emit` and the worker's retry duplicates every chunk "
        f"that already landed: {unguarded}"
    )
