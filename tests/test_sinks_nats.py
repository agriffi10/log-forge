"""SPEC-010 — NATSSink: sync-driven publish, JetStream path, close-on-close (fake client)."""

from __future__ import annotations

import asyncio
import contextlib
import io
import json
import math
import os
import pathlib
import re
import sys
import threading
import time
from typing import TYPE_CHECKING, Any

import pytest

import log_foundry
import log_foundry.sinks.nats as nats_sink_module
from conftest import install_worker
from log_foundry.sinks.base import Sink, SinkDeliveryError, SinkLosses
from log_foundry.sinks.nats import (
    CALL_SLACK,
    DEFAULT_ACK_TIMEOUT,
    DEFAULT_PUBLISH_TIMEOUT,
    NATSSink,
)
from log_foundry.sinks.verdict import Outcome
from log_foundry.worker import Worker
from test_sinks_nats_liveness import _wait_until
from test_sinks_nats_matrix import NEXT_BOUND, ORPHAN_BUDGET

if TYPE_CHECKING:
    from collections.abc import Callable


class FakeJetStream:
    def __init__(self, owner: FakeNATS) -> None:
        self._owner = owner

    # `timeout` is keyword-only and recorded, because SPEC-047 FR-001 AC-3 asserts the value the
    # sink passes. A double that accepted **kwargs would swallow a wrong keyword name silently,
    # which is the failure `_publish_all` already hides by catching every per-event exception.
    # ASYNC109 wants `asyncio.timeout` instead, which does not apply: this signature MIRRORS
    # `JetStreamContext.publish`, so the parameter is the driver's API and not a design choice
    # of ours. Renaming it would stop the double catching a wrong keyword in the sink.
    async def publish(self, subject, payload, *, timeout=None, headers=None) -> None:  # noqa: ASYNC109
        self._owner.js_timeouts.append(timeout)
        self._owner.js_headers.append(headers)
        self._owner.js_published.append((subject, payload))


class FakeNATS:
    def __init__(self, fail: bool = False) -> None:
        self.published: list[tuple] = []
        self.js_published: list[tuple] = []
        self.js_timeouts: list[float | None] = []
        self.js_headers: list[dict[str, str] | None] = []
        self.drained = False
        self.closed = False
        self._fail = fail

    async def publish(self, subject, payload) -> None:
        if self._fail:
            raise RuntimeError("no responders")
        self.published.append((subject, payload))

    def jetstream(self) -> FakeJetStream:
        return FakeJetStream(self)

    async def drain(self) -> None:
        self.drained = True

    async def close(self) -> None:
        self.closed = True


def test_is_a_sink() -> None:
    sink = NATSSink("subject", client=FakeNATS())
    assert isinstance(sink, Sink)
    sink.close()


def test_publishes_one_message_per_event() -> None:
    client = FakeNATS()
    sink = NATSSink("logs", client=client)
    sink.emit([{"a": 1}, {"a": 2}])
    sink.close()
    assert client.published == [
        ("logs", json.dumps({"a": 1}).encode("utf-8")),
        ("logs", json.dumps({"a": 2}).encode("utf-8")),
    ]


def test_jetstream_path_publishes_via_jetstream() -> None:
    client = FakeNATS()
    sink = NATSSink("logs", client=client, jetstream=True)
    sink.emit([{"a": 1}])
    sink.close()
    assert client.js_published == [("logs", json.dumps({"a": 1}).encode("utf-8"))]
    assert client.published == []


def test_publish_errors_counted(capsys) -> None:
    client = FakeNATS(fail=True)
    sink = NATSSink("logs", client=client)
    with pytest.raises(SinkDeliveryError):
        sink.emit([{"a": 1}, {"a": 2}])  # nothing published (SPEC-026 FR-001)
    sink.close()
    assert sink.failed == 2
    assert capsys.readouterr().err.count("lost 1 event(s)") == 2


def test_close_leaves_an_injected_client_open_and_never_drains() -> None:
    # SPEC-061 FR-004: `close()` never calls the driver's `drain()`, whose `finally` flush runs to
    # its own 10 s whatever the caller's timeout (M7). ~~It drives `client.close()` itself under
    # its own deadline~~ superseded by SPEC-118 FR-001 (ruling Q10): an injected client is the
    # caller's, so it is left open. The fake models both so the choice is observable.
    client = FakeNATS()
    sink = NATSSink("logs", client=client)
    sink.close()
    assert client.closed is False
    assert client.drained is False
    assert not sink._thread.is_alive() and sink._loop.is_closed()
    sink.close()  # idempotent (the sink is already closed)


# -- SPEC-041 FR-004 AC-5: a disconnected client is reported, not absorbed --------------------


class DisconnectedNATS(FakeNATS):
    """A client that reports itself disconnected, as `nats-py` does while reconnecting."""

    is_connected = False


def test_a_disconnected_client_makes_emit_report_total_non_delivery() -> None:
    client = DisconnectedNATS()
    sink = NATSSink("subject", client=client)

    with pytest.raises(SinkDeliveryError):
        sink.emit([{"a": 1}, {"a": 2}])
    sink.close()

    # A core publish would have "succeeded" into the client's outbound buffer and been reported
    # as delivered -- measured against a real server as 1 of 6 events arriving with every counter
    # at zero. Nothing must reach the client at all.
    assert client.published == []


def test_refusing_moves_no_loss_counter() -> None:
    # SPEC-032's rule: a refusal is a failure REPORTED to the worker, which records it in
    # health().failed_batches, not one this sink absorbed. Counting it here reports it twice.
    sink = NATSSink("subject", client=DisconnectedNATS())

    with pytest.raises(SinkDeliveryError):
        sink.emit([{"a": 1}])
    sink.close()

    assert sink.losses().failed == 0
    assert sink.losses().dropped == 0


def test_a_client_that_says_nothing_about_connectedness_is_still_published_to() -> None:
    # The probe is by name because an injected client need not be `nats-py`. Assuming a silent
    # client is disconnected would fail batches that were going to succeed.
    client = FakeNATS()
    assert not hasattr(client, "is_connected")
    sink = NATSSink("subject", client=client)

    sink.emit([{"a": 1}])
    sink.close()

    assert len(client.published) == 1


def test_a_client_whose_probe_raises_is_treated_as_connected() -> None:
    class Hostile(FakeNATS):
        @property
        def is_connected(self):
            raise RuntimeError("driver fault")

    client = Hostile()
    sink = NATSSink("subject", client=client)

    sink.emit([{"a": 1}])  # a diagnostic probe must never be the reason a batch fails
    sink.close()

    assert len(client.published) == 1


# --- SPEC-047 FR-001: one deadline bounds the whole batch, not each event in it -------------


class SlowJetStream:
    """A JetStream double whose publish costs real time, so a per-event bound is visible."""

    def __init__(self, owner: SlowNATS) -> None:
        self._owner = owner

    # ASYNC109 wants `asyncio.timeout` instead, which does not apply: this signature MIRRORS
    # `JetStreamContext.publish`, so the parameter is the driver's API and not a design choice
    # of ours. Renaming it would stop the double catching a wrong keyword in the sink.
    async def publish(self, subject, payload, *, timeout=None, headers=None) -> None:  # noqa: ASYNC109
        self._owner.timeouts.append(timeout)
        self._owner.calls += 1
        await self._owner.spend()
        if self._owner.fail:
            raise RuntimeError("no responders")
        self._owner.published.append((subject, payload))


class SlowNATS:
    """A client double whose publishes cost ``per_event`` seconds each.

    ``hold_at`` names one publish (1-based) that first parks on ``held``, which no test sets: the
    publish is in flight at the deadline by construction rather than by a ratio of sleeps to
    budget -- a ratio a slow runner lands on the wrong side of -- and ``close`` cancels it. One
    test since SPEC-104 does set it, from the loop, so that a later batch meets that abandoned
    publish young and waits for it to finish.
    """

    def __init__(
        self, per_event: float = 0.05, fail: bool = False, hold_at: int | None = None
    ) -> None:
        if hold_at is not None and hold_at < 1:
            raise ValueError(f"hold_at counts publishes from 1, got {hold_at}")
        self.per_event = per_event
        self.fail = fail
        self.hold_at = hold_at
        self.held = asyncio.Event()
        self.calls = 0
        self.published: list[tuple] = []
        self.timeouts: list[float | None] = []
        self.is_connected = True

    async def spend(self) -> None:
        if self.calls == self.hold_at:
            await self.held.wait()
        await asyncio.sleep(self.per_event)

    async def publish(self, subject, payload) -> None:
        self.calls += 1
        await self.spend()
        if self.fail:
            raise RuntimeError("no responders")
        self.published.append((subject, payload))

    def jetstream(self) -> SlowJetStream:
        return SlowJetStream(self)

    async def drain(self) -> None:
        pass


class AlternatingNATS(SlowNATS):
    """Fails every other publish, so a batch is genuinely mixed rather than all-or-nothing."""

    def __init__(self) -> None:
        super().__init__(per_event=0.0)
        self._n = 0

    def jetstream(self) -> AlternatingJetStream:
        return AlternatingJetStream(self)


class AlternatingJetStream:
    def __init__(self, owner: AlternatingNATS) -> None:
        self._owner = owner

    async def publish(self, subject, payload, *, timeout=None, headers=None) -> None:  # noqa: ASYNC109
        self._owner.timeouts.append(timeout)
        self._owner.calls += 1
        self._owner._n += 1
        if self._owner._n % 2:
            raise RuntimeError("no responders")
        self._owner.published.append((subject, payload))


def test_a_whole_batch_is_bounded_not_each_event_in_it() -> None:
    # FR-001 AC-1. 100 events at 0.05 s each is 5 s of per-event cost; the batch budget is 0.3 s.
    # The generous 2.0 s assertion is deliberate -- this proves something IS bounded, so the gap
    # between bounded (0.3) and unbounded (5.0) is what carries the test, not a tight budget.
    client = SlowNATS(per_event=0.05)
    sink = NATSSink("logs", client=client, jetstream=True, publish_timeout=0.3)
    began = time.monotonic()
    sink.emit([{"n": i} for i in range(100)])
    elapsed = time.monotonic() - began
    sink.close()

    assert elapsed < 2.0, f"the batch was not bounded: {elapsed:.2f}s"
    # Not vacuous in either direction: something published (so it is not a no-op that returns
    # instantly) and not everything did (so the deadline, not the batch running out, ended it).
    assert 0 < len(client.published) < 100


def test_the_unbounded_implementation_fails_that_bound(monkeypatch) -> None:
    # FR-001 AC-2. The pre-SPEC-047 loop, replanted: no deadline, no per-event timeout argument.
    # A bound whose test passes without the bound is the vacuity this repo keeps measuring.
    #
    # Since SPEC-061 FR-001 the mutant can no longer run to its 5 s: a coroutine that ignores its
    # own deadline is exactly what the backstop exists for, so `emit` is refused at about
    # `0.3 + CALL_SLACK` and the sink closes itself. The claim is still "the mutant exceeds the
    # bound": it published something and not everything when the backstop cut it, where the real
    # loop returns inside 0.3 s and is still open afterwards.
    async def unbounded(self, batch, deadline):
        target = self._client.jetstream() if self._jetstream else self._client
        for event in batch:
            await target.publish(self._subject, json.dumps(event).encode("utf-8"))

    monkeypatch.setattr(NATSSink, "_publish_all", unbounded)
    client = SlowNATS(per_event=0.05)
    sink = NATSSink("logs", client=client, jetstream=True, publish_timeout=0.3)
    began = time.monotonic()
    with pytest.raises(SinkDeliveryError, match="wedged"):
        sink.emit([{"n": i} for i in range(100)])
    elapsed = time.monotonic() - began
    sink.close()

    assert 0.3 + CALL_SLACK <= elapsed < 0.3 + CALL_SLACK + 2.0, (
        f"the backstop, not the mutant, must be what ended the emit: {elapsed:.2f}s"
    )
    assert 0 < len(client.published) < 100


def test_the_per_publish_timeout_is_capped_by_the_ack_ceiling() -> None:
    # FR-001 AC-3, first end: with budget to spare, the ceiling binds and the driver never sees
    # a longer ack wait than its own default.
    client = SlowNATS(per_event=0.0)
    sink = NATSSink("logs", client=client, jetstream=True, publish_timeout=60.0)
    sink.emit([{"n": 1}, {"n": 2}])
    sink.close()

    assert client.timeouts == [DEFAULT_ACK_TIMEOUT, DEFAULT_ACK_TIMEOUT]


def test_the_per_publish_timeout_shrinks_as_the_budget_is_spent() -> None:
    # FR-001 AC-3, second end: once the remaining budget is under the ceiling, it is the budget
    # that binds -- which is what proves the deadline is actually decreasing rather than a
    # constant passed once.
    client = SlowNATS(per_event=0.02)
    sink = NATSSink("logs", client=client, jetstream=True, publish_timeout=0.3)
    sink.emit([{"n": i} for i in range(50)])
    sink.close()

    assert client.timeouts[0] <= 0.3
    assert client.timeouts[-1] < client.timeouts[0], client.timeouts


def test_a_large_batch_against_a_healthy_server_is_not_truncated() -> None:
    # FR-001 AC-4. A hard cap that truncates a slow-but-succeeding exit backlog would satisfy
    # every other criterion here; this is the one that refuses it -- and the ONLY thing in the
    # suite that pins DEFAULT_PUBLISH_TIMEOUT's value, since every other test passes an explicit
    # `publish_timeout=`. It takes the default deliberately.
    #
    # The per-event cost is load-bearing. With a free double the batch costs microseconds, so no
    # *time* budget could ever truncate it and the test refuses only a *count* cap -- measured,
    # the whole suite stayed green with the default mutated to 0.02 s. The precondition below is
    # the test asserting its own sensitivity (the SPEC-038 FR-004/FR-005 idiom): a batch that
    # cost no time proves nothing about a bound measured in time.
    client = SlowNATS(per_event=0.005)
    sink = NATSSink("logs", client=client, jetstream=True)
    began = time.monotonic()
    sink.emit([{"n": i} for i in range(200)])
    elapsed = time.monotonic() - began
    sink.close()

    assert elapsed > 0.5, f"the batch cost no time, so no budget could truncate it: {elapsed:.3f}s"
    assert len(client.published) == 200
    assert sink.losses() == SinkLosses(dropped=0, failed=0)


YOUNG_HELD_RELEASE = 0.3
"""Seconds into a batch's wait on a young abandoned publish at which the stop-signal test frees it.

Inside the one-second budget that test runs at, so the wait ends with the publish finished and the
batch has the rest of its budget to publish in.
"""


@pytest.mark.parametrize("abandoned", [False, True], ids=["clear", "young-abandoned"])
def test_the_sink_declares_no_stop_signal_and_a_set_one_does_not_shorten_a_batch(
    abandoned: bool,
) -> None:
    # FR-001 AC-5. `_lifecycle.offer_stop_signal` probes by hasattr, so the absence IS the opt-out
    # -- a shutdown shortens a wait and never skips work, and this per-event await is work.
    # The positive half cannot fail today because nothing reads the attribute: it is a regression
    # guard, verified by adding the read and watching it redden, not by passing.
    #
    # SPEC-104 FR-002 AC10: the young-abandoned case first abandons a publish, so the batch meets
    # it young and waits for it on the loop. That wait is work too and reads no stop signal. The
    # held publish is freed from inside the batch's own wait, so it is timed from where that wait
    # began, and the test asserts the batch did meet a pending abandoned publish.
    client = SlowNATS(per_event=0.0, hold_at=1 if abandoned else None)
    sink = NATSSink("logs", client=client, jetstream=True, publish_timeout=1.0)
    assert not hasattr(sink, "log_foundry_stop_signal")
    met_pending: list[bool] = []
    if abandoned:
        sink.emit([{"n": "abandoned"}])
        real = sink._await_stuck

        async def release_then_wait() -> bool:
            met_pending.append(sink._publish_stuck())
            asyncio.get_running_loop().call_later(YOUNG_HELD_RELEASE, client.held.set)
            return await real()

        sink._await_stuck = release_then_wait  # type: ignore[method-assign]

    signal = threading.Event()
    signal.set()
    sink.log_foundry_stop_signal = signal  # type: ignore[attr-defined]
    refused: SinkDeliveryError | None = None
    try:
        sink.emit([{"n": i} for i in range(20)])
    except SinkDeliveryError as exc:
        refused = exc
    sink.close()

    if abandoned:
        assert met_pending == [True], "the batch did not meet a pending abandoned publish"
        assert len(client.published) == 21, (
            f"a set stop event must not skip the wait or the work: {refused!r}"
        )
    else:
        assert len(client.published) == 20, f"a set stop event must not skip work: {refused!r}"


def test_an_expired_budget_with_nothing_published_books_only_what_it_attempted() -> None:
    # FR-001 AC-7, raising path. `Worker._emit` retries the whole batch on an exception, so
    # booking the never-attempted remainder here would report a loss that has not happened.
    #
    # Since SPEC-061 the publish in flight when the deadline passes is abandoned rather than
    # awaited (it may yet land, so it is counted as published and as unconfirmed, and the batch is
    # not sent back for a retry that could duplicate it). A fake whose publishes cost time
    # therefore usually straddles the deadline, and the raising path needs one whose failures are
    # instant: every attempt raises, nothing is in flight, and `emit` raises having booked only
    # the attempts. The straddling shape has its own test below, held open by construction.
    client = SlowNATS(per_event=0.0, fail=True)
    sink = NATSSink("logs", client=client, jetstream=True, publish_timeout=0.25)
    with pytest.raises(SinkDeliveryError):
        sink.emit([{"n": i} for i in range(30)])
    sink.close()

    assert client.calls == 30
    assert sink.failed == client.calls, "only the attempts that raised are booked"


def test_a_failing_publish_in_flight_at_the_deadline_is_abandoned_and_each_loss_counted_once() -> (
    None
):
    # SPEC-061's reading of the same batch: the slow failing publish the deadline interrupts is
    # abandoned, so `emit` returns, and the three populations -- the attempts that raised, the one
    # abandoned, the remainder never attempted -- add up to the batch exactly once.
    #
    # The 4th publish is held open until `close` cancels it, so it is in flight at the deadline
    # whatever the runner's speed. It used to rely on 3 x 0.08 s landing inside a 0.25 s budget, a
    # 10 ms margin a slow CI runner missed: the deadline fell between publishes, nothing was in
    # flight to abandon, and `emit` raised instead. The only timing left is three free publishes
    # against the whole budget.
    client = SlowNATS(per_event=0.0, fail=True, hold_at=4)
    sink = NATSSink("logs", client=client, jetstream=True, publish_timeout=0.5)
    sink.emit([{"n": i} for i in range(30)])
    calls_at_return = client.calls
    sink.close()

    assert calls_at_return == 4, "three raised, the fourth was in flight, the rest unattempted"
    assert sink.failed == 30, "raised once, abandoned once, unattempted once: never twice"


def test_an_expired_budget_with_something_published_books_the_remainder() -> None:
    # FR-001 AC-7, returning path. The worker will not retry a batch that returned, so the
    # unattempted remainder is a real loss and is counted.
    #
    # Held open as in the test above, so exactly three publish before the deadline and the 4th is
    # abandoned whatever the runner's speed, rather than however many 0.08 s sleeps fit in 0.25 s.
    client = SlowNATS(per_event=0.0, hold_at=4)
    sink = NATSSink("logs", client=client, jetstream=True, publish_timeout=0.5)
    sink.emit([{"n": i} for i in range(30)])
    # Read at the moment emit returned: since SPEC-061 the publish in flight at the deadline is
    # abandoned rather than awaited, so against a real server it could land after this; it is
    # counted as unconfirmed, an upper bound a late landing does not reduce. Here it never lands.
    published = len(client.published)
    sink.close()

    assert published == 3
    assert sink.failed == 30 - published, "every event not delivered when emit returned is counted"


def test_the_core_path_delivers_a_whole_batch_with_a_publish_timeout_set() -> None:
    # FR-001 AC-8. `Client.publish` accepts no timeout, so the core branch must pass none -- and
    # the deadline is checked between events only, which is all there is to check on a path that
    # writes into the client's outbound buffer and returns.
    client = SlowNATS(per_event=0.0)
    sink = NATSSink("logs", client=client, jetstream=False, publish_timeout=5.0)
    sink.emit([{"n": i} for i in range(50)])
    sink.close()

    assert len(client.published) == 50
    assert client.timeouts == [], "the core path must not pass a timeout the driver cannot take"


@pytest.mark.parametrize("bad", [0, -1.0, float("inf"), float("nan")])
def test_a_publish_timeout_that_bounds_nothing_falls_back_to_the_default(bad: float) -> None:
    # FR-001 AC-9.
    sink = NATSSink("logs", client=FakeNATS(), publish_timeout=bad)
    assert sink.publish_timeout == DEFAULT_PUBLISH_TIMEOUT, f"{bad!r} bounds nothing"
    sink.close()


def test_publish_timeout_applies_to_an_injected_client() -> None:
    # FR-001 AC-10. It is this sink's own bound over its own loop, not a connect-time request, so
    # it is deliberately NOT one of the arguments FR-002 refuses alongside `client=`.
    client = SlowNATS(per_event=0.05)
    sink = NATSSink("logs", client=client, jetstream=True, publish_timeout=0.2)
    began = time.monotonic()
    sink.emit([{"n": i} for i in range(100)])
    elapsed = time.monotonic() - began
    sink.close()

    assert elapsed < 2.0
    assert sink.publish_timeout == 0.2


def test_the_core_path_is_bounded_too_not_only_the_jetstream_one() -> None:
    # FR-001 AC-8, second clause. The first clause (a whole batch still delivers) cannot fail a
    # guard that skips the core path, so this is what pins it: measured, restricting the deadline
    # to `self._jetstream and remaining <= 0` left the whole suite green. `Client.publish` takes
    # no timeout and does not block, so what this defends is an injected `client=` that does.
    client = SlowNATS(per_event=0.05)
    sink = NATSSink("logs", client=client, jetstream=False, publish_timeout=0.3)
    sink.emit([{"n": i} for i in range(100)])
    sink.close()

    assert 0 < len(client.published) < 100, "the core path must honour the deadline too"


def test_a_mixed_batch_counts_each_failure_once_and_no_successes() -> None:
    # A batch where some publishes raise and some succeed, with the deadline NOT expired -- the
    # case no other test covers, and the reason a mutant moving `attempted += 1` into the success
    # branch survived the whole suite. That mutant makes `unattempted` count the failures a
    # second time, so five failures are reported as ten.
    client = AlternatingNATS()
    sink = NATSSink("logs", client=client, jetstream=True, publish_timeout=30.0)
    sink.emit([{"n": i} for i in range(10)])
    sink.close()

    assert len(client.published) == 5
    assert sink.failed == 5, "a failure is booked once, never again as an unattempted event"


def test_the_deadline_drop_is_announced_not_only_counted(capsys) -> None:
    # An absorbed loss that moves a counter silently is what `_diag` exists to prevent, and
    # deleting the announcement survived the whole suite: `capsys` was asserted only for the
    # per-event publish error, never for the deadline drop.
    client = SlowNATS(per_event=0.08)
    sink = NATSSink("logs", client=client, jetstream=True, publish_timeout=0.25)
    sink.emit([{"n": i} for i in range(30)])
    sink.close()

    err = capsys.readouterr().err
    assert "publish_timeout" in err, "the events the deadline skipped must be announced"
    announced = sum(
        int(line.split("lost ")[1].split()[0]) for line in err.splitlines() if "lost " in line
    )
    assert announced == sink.failed, "the announcements carry the count, not one line per event"


def test_an_unserializable_event_is_isolated_not_allowed_to_destroy_the_batch() -> None:
    # Per-event isolation covers SERIALIZATION, not only the publish. A revision of this file
    # hoisted `json.dumps` out of the `try` to build one payload for both branches, and measured
    # against main that turned 4-of-5 delivered into 2-of-5: the TypeError escaped `emit`, and
    # because it is not a SinkDeliveryError the worker retried the whole batch, delivering the
    # first two events four times each with every counter at zero -- duplicate delivery
    # (SPEC-018) and silent loss (SPEC-026) in one path.
    #
    # `build_event` makes this unreachable through `@trace`/`info` (SPEC-017), but `emit` is
    # public API and the docstring promises the isolation.
    client = SlowNATS(per_event=0.0)
    sink = NATSSink("logs", client=client, jetstream=True, publish_timeout=30.0)
    batch: list[dict[str, object]] = [{"n": 0}, {"n": 1}, {"bad": object()}, {"n": 3}, {"n": 4}]
    sink.emit(batch)  # must NOT raise: four of the five published
    sink.close()

    assert len(client.published) == 4
    assert sink.losses() == SinkLosses(dropped=0, failed=1)


# --- SPEC-047: the driver-facing claims, gated on the extras being installed (SPEC-043's idiom) ---

_EXTRAS_EXPECTED = os.environ.get("LOG_FOUNDRY_EXTRAS") == "1"
"""Whether the optional extras are expected to be importable.

`LOG_FOUNDRY_EXTRAS=1` makes the checks below **fail** rather than skip, which is the point:
CI's gating leg deliberately has no extras, and a check that silently skips there is a check that
never runs anywhere. SPEC-043 added this gate after four `SentrySink` tests were found green only
because the extra was never installed.
"""


def test_our_ack_ceiling_still_mirrors_the_drivers_own_default() -> None:
    # DEFAULT_ACK_TIMEOUT's docstring claims a divergence "can only ever make the per-publish
    # timeout smaller than the driver would have used, never larger". That claim depends on a
    # third-party constant, and nothing noticed if either side moved -- measured, mutating our
    # constant 5.0 -> 50.0 left the whole suite green, because every assertion about it is
    # expressed IN TERMS of it. This turns the prose into a gate.
    if not _EXTRAS_EXPECTED:
        pytest.importorskip("nats", reason="the `nats` extra is not installed")
    import inspect

    from nats.js.client import JetStreamContext

    driver_default = inspect.signature(JetStreamContext.__init__).parameters["timeout"].default
    assert driver_default >= DEFAULT_ACK_TIMEOUT, (
        f"our ceiling {DEFAULT_ACK_TIMEOUT} exceeds the driver's own {driver_default}, so a "
        "publish would get a LONGER ack wait than the driver would have chosen"
    )


def test_the_core_publish_still_takes_no_timeout() -> None:
    # The other half of the same premise: `_publish_all`'s core branch passes no `timeout=`
    # because `Client.publish` has no such parameter. If the driver gained one, passing it would
    # be the better behaviour and this test is where that is noticed -- `_publish_all` catches
    # every per-event exception, so a wrong keyword would otherwise look like a counted failure.
    if not _EXTRAS_EXPECTED:
        pytest.importorskip("nats", reason="the `nats` extra is not installed")
    import inspect

    from nats.aio.client import Client

    assert "timeout" not in inspect.signature(Client.publish).parameters


# --- SPEC-047 FR-002: the driver's connect bounds are reachable from the constructor ----------


class FakeNatsModule:
    """A stand-in for the `nats` module, capturing what `connect` was asked for.

    Nothing in this suite drove the constructor's *build* path before SPEC-047 -- every test
    injects `client=` -- so the kwargs it forwards were unobservable.
    """

    def __init__(self) -> None:
        self.calls: list[tuple[tuple, dict]] = []
        self.connected_on: threading.Thread | None = None

    async def _connect(self, *args, **kwargs):
        self.calls.append((args, kwargs))
        self.connected_on = threading.current_thread()
        return FakeNATS()

    def connect(self, *args, **kwargs):
        return self._connect(*args, **kwargs)


def _build(monkeypatch, **kwargs) -> FakeNatsModule:
    module = FakeNatsModule()
    monkeypatch.setitem(sys.modules, "nats", module)
    NATSSink("logs", servers="nats://example:4222", **kwargs).close()
    return module


def test_each_connect_bound_is_forwarded_to_the_driver(monkeypatch) -> None:
    # FR-002 AC-1.
    module = _build(
        monkeypatch,
        connect_timeout=1.5,
        max_reconnect_attempts=3,
        reconnect_time_wait=0.25,
        drain_timeout=4.0,
    )
    _, kwargs = module.calls[0]
    assert kwargs == {
        "connect_timeout": 1.5,
        "max_reconnect_attempts": 3,
        "reconnect_time_wait": 0.25,
        "drain_timeout": 4.0,
    }


def test_omitting_them_reproduces_todays_call_exactly(monkeypatch) -> None:
    # FR-002 AC-3. Asserted on the ABSENCE of the keys, not on their values: passing the driver's
    # own defaults explicitly would look identical in a value assertion while changing the call.
    module = _build(monkeypatch)
    args, kwargs = module.calls[0]
    assert args == ("nats://example:4222",)
    assert kwargs == {}


def test_a_falsy_connect_bound_is_still_forwarded(monkeypatch) -> None:
    # The omission test is `value is not None`, not truthiness, and zero is the case that tells
    # them apart. Both zeros reach the driver and change its behaviour, so dropping them is a
    # silent loss of what the caller asked for: `reconnect_time_wait=0` means retry immediately
    # (measured, dropping it made a failure 100x slower -- 2.03 s against 0.02 s), and
    # ~~`max_reconnect_attempts=0` makes the connect loop unbounded, which the constructor's
    # docstring warns about. Forwarding zero faithfully is the point either way -- this test is
    # about the boundary, not an endorsement of the value.~~
    #
    # **Superseded in part by SPEC-049 FR-004**, which architecture.md section 12 had already
    # named as this item's closure: `max_reconnect_attempts=0` is REFUSED now, because "forwarding
    # faithfully" forwarded a value that never terminates the connect loop. The reasoning above is
    # struck rather than deleted (SPEC-021) because the *boundary* it pins is still the point, and
    # `reconnect_time_wait=0` still demonstrates it -- that one works, so SPEC-049 FR-001's rule
    # leaves it alone. The refusal has its own test below.
    module = _build(monkeypatch, reconnect_time_wait=0)
    _, kwargs = module.calls[0]
    assert kwargs == {"reconnect_time_wait": 0}, (
        "a falsy value the driver can use is still forwarded, which is the boundary this pins"
    )


@pytest.mark.parametrize("bad", [0, -1])
def test_a_non_positive_reconnect_bound_is_refused(monkeypatch, bad: int) -> None:
    """SPEC-049 FR-004, closing the architecture.md section 12 item SPEC-047 opened.

    `nats-py` retires a server from its pool only under `max_reconnect_attempts > 0`, so a
    non-positive value never retires one and the connect loop does not terminate -- measured, both
    0 and -1 were still blocking at 30 s and one probe of 0 ran past 400 s. SPEC-047 forwarded it
    faithfully and documented the hazard; section 12 recorded that refusing it was "a small
    breaking change" waiting for a major version, and 1.0 is that version.
    """
    with pytest.raises(ValueError, match="max_reconnect_attempts must be positive"):
        _build(monkeypatch, max_reconnect_attempts=bad)


@pytest.mark.parametrize(
    "kwarg",
    ["connect_timeout", "max_reconnect_attempts", "reconnect_time_wait", "drain_timeout"],
)
def test_a_connect_bound_alongside_an_injected_client_is_refused(kwarg: str) -> None:
    # FR-002 AC-4. An injected client is already connected, so the argument can have no effect;
    # ignoring it would silently discard the caller's bound (SPEC-043's rule).
    with pytest.raises(ValueError, match=kwarg):
        NATSSink("logs", client=FakeNATS(), **{kwarg: 1})


def test_a_falsy_connect_bound_alongside_an_injected_client_is_also_refused() -> None:
    # The same `is not None` boundary on the refusal side: a truthiness test would accept
    # `reconnect_time_wait=0` against a client that cannot consume it, which is the silent ignore
    # SPEC-043 forbids.
    with pytest.raises(ValueError, match="reconnect_time_wait"):
        NATSSink("logs", client=FakeNATS(), reconnect_time_wait=0)


def test_publish_timeout_is_not_refused_alongside_an_injected_client() -> None:
    # FR-001 AC-10, as the counterpart to the rule above: publish_timeout is this sink's own
    # bound over its own loop, so it applies to any client. Every other test in this module
    # injects one, so folding it into the refusal set would break the whole file.
    sink = NATSSink("logs", client=FakeNATS(), publish_timeout=2.0)
    assert sink.publish_timeout == 2.0
    sink.close()


def test_a_refused_construction_creates_no_event_loop(monkeypatch) -> None:
    # The refusal is raised BEFORE `asyncio.new_event_loop()`, not after. Raising after it leaves
    # a loop nobody closes, which surfaces only as a PytestUnraisableExceptionWarning whenever the
    # GC happens to reach it -- a green run with a leak in it.
    #
    # Asserted by counting the CONSTRUCTOR CALL, not by counting live loop objects: a survey of
    # `gc.get_objects()` sees every other test's loops too, so its baseline moves depending on
    # what ran first -- measured, it passed alone and failed beside `test_sinks_kafka.py`. The
    # invariant is an ordering one, so the ordering is what the test observes.
    created = 0
    real = asyncio.new_event_loop

    def counting_new_event_loop():
        nonlocal created
        created += 1
        return real()

    monkeypatch.setattr(asyncio, "new_event_loop", counting_new_event_loop)
    with pytest.raises(ValueError):
        NATSSink("logs", client=FakeNATS(), connect_timeout=1.0)

    assert created == 0, "the refusal must come before the loop is built, or it leaks one"


def _forwarded_connect_kwargs() -> set[str]:
    """The kwarg names `NATSSink.__init__` actually forwards, read from its own source.

    Derived, never hand-listed. A literal list here is a second roster that rots: renaming the key
    in `nats.py` and the expectation in the forwarding test leaves a hand-written list still
    naming the old, valid name, so the check passes while every real construction raises
    `TypeError` -- measured, exactly that mutant was green across the whole file.
    """
    import ast

    source = pathlib.Path(nats_sink_module.__file__).read_text()
    tree = ast.parse(source)
    for node in ast.walk(tree):
        if isinstance(node, ast.FunctionDef) and node.name == "__init__":
            for sub in ast.walk(node):
                if isinstance(sub, ast.Dict) and any(
                    isinstance(k, ast.Constant) and k.value == "connect_timeout" for k in sub.keys
                ):
                    return {k.value for k in sub.keys if isinstance(k, ast.Constant)}
    raise AssertionError("could not locate the forwarded-options dict in nats.py")


def test_the_forwarded_kwarg_roster_is_derived_and_not_empty() -> None:
    # The guard on the guard, kept to one assertion: a resolver that silently returned an empty
    # set would make the driver check below vacuous in the quietest possible way.
    assert len(_forwarded_connect_kwargs()) == 4


def test_every_connect_kwarg_we_forward_is_one_the_driver_accepts() -> None:
    # FR-002's forwarding is asserted elsewhere against a FAKE module whose
    # `connect(*args, **kwargs)` swallows anything, so a wrong keyword name passes the whole
    # suite and raises TypeError at the first real construction. That is the SPEC-043 shape --
    # four SentrySink tests were green only because CI never installed the extra.
    if not _EXTRAS_EXPECTED:
        pytest.importorskip("nats", reason="the `nats` extra is not installed")
    import inspect

    from nats.aio.client import Client

    accepted = set(inspect.signature(Client.connect).parameters)
    unknown = _forwarded_connect_kwargs() - accepted
    assert not unknown, f"NATSSink forwards {unknown}, which nats.connect does not accept"


def test_servers_alongside_an_injected_client_is_refused() -> None:
    """SPEC-049 FR-004, closing the second architecture.md section 12 item SPEC-047 opened.

    `servers` was silently ignored beside `client=` — the same shape the four connect timeouts
    already refuse, in the same constructor. It is checked from a structure separate from the
    forwarded `supplied` dict, because `nats.connect(servers or ..., **supplied)` would otherwise
    receive it twice; this asserts the message names it beside a forwarded argument.
    """
    with pytest.raises(ValueError, match="cannot apply connect_timeout, servers to an injected"):
        NATSSink("logs", client=FakeNATS(), servers="nats://x:4222", connect_timeout=1.0)
    with pytest.raises(ValueError, match="cannot apply servers to an injected client"):
        NATSSink("logs", client=FakeNATS(), servers="nats://x:4222")


# --- SPEC-104 FR-003: through the library, a stall a little over one budget loses no batch -----


EXIT_BUDGET = 1.0
"""The ``publish_timeout`` of the transient-stall tests: the stalled publish takes 1.5 of it."""

EXIT_SPANS = 100
"""Traced calls the transient-stall tests log at once, two events each, 200 in all.

**Sizing rule: the backlog times the per-publish cost under load fits inside half a budget.** The
stalled publish ends half a budget before its window does, so the resend round that waited for it
has that half to publish the rest of the batch in. If it runs out mid-batch it abandons the 1 ms
publish in flight at its deadline, which is counted as a ``sink_lost`` of its own, and the test's
"at most one" is then false of correct code. The stalled batch holds :data:`EXIT_BATCH_SIZE`
submissions, 100 events, so its tail of 99 publishes at the double's 1 ms ack is a fifth of that
half budget unloaded, which leaves room for load to slow every publish several times over. A
larger backlog, or a larger first batch, has to be checked against this rule under concurrent load
before it is used.
"""

EXIT_BATCH_SIZE = 50
"""The ``batch_size`` of the exit-stall test, so its backlog leaves as two exit batches of 100.

Two, because with SPEC-102's resend a batch whose abandoned publish counts as landed settles, and
its refused tail is then ``sink_lost``, not ``batch_lost``: a latch that refused while any
abandoned publish was pending would lose the single batch of a one-batch backlog with
``batch_lost`` still 0. The second batch is the one that defect loses whole, so the test fails on
``batch_lost`` as FR-003 AC3 asks. The first exit batch has no measured rate behind it, so it holds
exactly ``batch_size`` submissions, and the stalled one is therefore 100 events, inside the sizing
rule above.
"""

STEADY_FIRST_SPANS = 25
"""Traced calls logged in the steady test before its stall begins, which bounds the stalled batch.

The rest, :data:`STEADY_REST_SPANS`, are logged while the drain thread waits on the stall, so the
batch the stall lands in holds at most these 50 events, well inside the half budget the sizing
rule above allows, and the later batches each have a whole budget for at most 150.
"""

STEADY_REST_SPANS = 75
"""Traced calls the steady test logs while its stall is under way."""

SLOW_BUDGET = 0.5
"""The ``publish_timeout`` of the slow-exit test, in which every publish after the stop takes 1.5."""

SLOW_SHUTDOWN = 2.0
"""The ``shutdown()`` budget of the slow-exit test, ``S`` in the exit bound it checks."""

LONG_STALL_SHUTDOWN_CEILING = 1.0
"""Seconds a ``shutdown()`` made after a long stall's window may take.

Every exit round is refused at once once the window has aged, so the correct exit takes about the
close alone. A round that instead waited on the abandoned publish for a budget of its own would
make every exit round cost :data:`test_sinks_nats_matrix.ORPHAN_BUDGET`, 1.5 s, past the ceiling.
"""


class _ExitStallJetStream:
    """The JetStream context of :class:`ExitStallClient`."""

    def __init__(self, owner: ExitStallClient) -> None:
        self._owner = owner

    async def publish(self, subject, payload, *, timeout=None, headers=None) -> None:  # noqa: ASYNC109
        await self._owner._publish(payload, headers)


class ExitStallClient:
    """An injected JetStream-shaped client in the shape of the SPEC-104 probe's misbehaviour.

    Once :attr:`trigger` reads true, a publish ignores the timeout it is handed and sleeps: in
    ``transient`` mode the first such publish sleeps 1.5 budgets, in ``long`` mode 15, and in
    ``slow`` mode every one sleeps 1.5. Every other publish acks after 1 ms.

    Attributes:
      trigger: Read by each publish; the stop event's ``is_set`` for an exit case, a test's own
        event's for a steady one.
      stalls: ``[start, end]`` of every stalled publish, ``end`` ``None`` until it acks.
      received: The payload of every publish that acked, in order; each event's bytes are its
        identity, and no two events here serialize alike. Since SPEC-114 the double models the
        server's de-duplication on ``Nats-Msg-Id``: a resend of a stalled publish that landed is
        acknowledged and counted in ``duplicates`` rather than received twice.
      duplicates: Copies discarded on their ``Nats-Msg-Id``.
    """

    def __init__(self, mode: str, budget: float) -> None:
        self.mode = mode
        self.budget = budget
        self.trigger: Callable[[], bool] = lambda: False
        self.stalls: list[list[float | None]] = []
        self.received: list[bytes] = []
        self.ids: set[str] = set()
        self.duplicates = 0
        self.is_connected = True

    def jetstream(self) -> _ExitStallJetStream:
        return _ExitStallJetStream(self)

    async def _publish(self, payload: bytes, headers: dict[str, str] | None = None) -> None:
        if self.trigger() and (self.mode == "slow" or not self.stalls):
            entry: list[float | None] = [time.monotonic(), None]
            self.stalls.append(entry)
            await asyncio.sleep((15 if self.mode == "long" else 1.5) * self.budget)
            entry[1] = time.monotonic()
        else:
            await asyncio.sleep(0.001)
        msg_id = None if headers is None else headers.get("Nats-Msg-Id")
        if msg_id is not None and msg_id in self.ids:
            self.duplicates += 1
            return
        if msg_id is not None:
            self.ids.add(msg_id)
        self.received.append(payload)

    async def flush(self) -> None:
        return None

    async def close(self) -> None:
        return None


@log_foundry.trace
def _traced() -> None:
    return None


def _lost_total(err: str) -> int:
    """The events every ``log-foundry: lost N event(s)`` line in ``err`` names, summed."""
    return sum(int(match.group(1)) for match in LOST_LINE.finditer(err))


LOST_LINE = re.compile(r"^log-foundry: lost (\d+) event\(s\)", re.MULTILINE)


def _stall_sink(mode: str, budget: float) -> tuple[ExitStallClient, NATSSink]:
    client = ExitStallClient(mode, budget)
    return client, NATSSink("logs", client=client, jetstream=True, publish_timeout=budget)


def _assert_no_batch_lost(client: ExitStallClient, health: Any, err: str) -> None:
    """FR-003's shared outcome for a transient stall: AC1, AC2, AC4 and AC7.

    ``batch_lost`` is asserted first, so the defect AC3 names, a latch that refuses while any
    abandoned publish is pending, fails here on the lost batch rather than on a later symptom.
    """
    events = health.events
    assert (events.batch_lost, health.failed_batches) == (0, 0), (events, health.failed_batches)
    assert len(client.stalls) == 1, f"expected one stall, saw {client.stalls}"
    assert client.stalls[0][1] is not None, "the stalled publish never acked"
    assert events.sink_lost <= 1, events
    assert len(set(client.received)) == len(client.received), "an event reached the double twice"
    assert events.accepted - 1 <= len(client.received) <= events.accepted, (
        f"{len(client.received)} of {events.accepted} accepted events reached the double"
    )
    assert events.unaccounted == 0, events
    lost = events.batch_lost + events.sink_lost + events.orphan_lost
    assert _lost_total(err) == lost, f"{lost} events lost, {_lost_total(err)} announced: {err}"


def test_a_transient_stall_at_the_stop_loses_no_batch(capsys) -> None:
    """FR-003 AC1, AC2, AC3 and AC7: the exit drain waits out a stall a little over one budget.

    Nothing drains before the stop, so the whole backlog is the exit drain's, in two batches. The
    first round's first publish stalls for 1.5 budgets and is abandoned; the resend round meets it
    young, waits for it, and publishes the rest, and the second batch then has a budget of its
    own. Reverting the age check to "any pending" refuses every round at once, at the stop's zero
    backoff, and loses the second batch whole.
    """
    client, sink = _stall_sink("transient", EXIT_BUDGET)
    worker = Worker(sink, batch_size=EXIT_BATCH_SIZE, flush_interval=3_600.0)
    client.trigger = worker._stop.is_set
    install_worker(worker)
    for _ in range(EXIT_SPANS):
        _traced()
    stopping = time.monotonic()
    log_foundry.shutdown(timeout=10)
    took = time.monotonic() - stopping
    health = log_foundry.health()
    err = capsys.readouterr().err

    assert took <= 10, f"shutdown(timeout=10) took {took:.2f}s"
    assert client.stalls and client.stalls[0][0] is not None and client.stalls[0][0] >= stopping, (
        "the stall began before the stop, so the exit drain never met it"
    )
    _assert_no_batch_lost(client, health, err)


def test_a_transient_stall_in_the_steady_drain_loses_no_batch(capsys) -> None:
    """FR-003 AC4 and AC7: the steady drain's resend round waits out the stall too."""
    trigger = threading.Event()
    client, sink = _stall_sink("transient", EXIT_BUDGET)
    client.trigger = trigger.is_set
    worker = Worker(sink, batch_size=50, flush_interval=0.05)
    install_worker(worker)
    trigger.set()
    for _ in range(STEADY_FIRST_SPANS):
        _traced()
    began = _wait_until(lambda: bool(client.stalls), within=5.0)
    for _ in range(STEADY_REST_SPANS):
        _traced()
    flushed = log_foundry.flush(timeout=10)
    health = log_foundry.health()
    err = capsys.readouterr().err
    log_foundry.shutdown(timeout=10)

    assert began, "the stall never began"
    _assert_no_batch_lost(client, health, err)
    assert flushed, flushed


def test_a_slow_exit_stays_inside_the_stated_bound(capsys) -> None:
    """FR-003 AC5 and AC7: every publish after the stop stalls, and the exit bound still holds.

    The bound is the ``shutdown()`` budget plus up to two ``publish_timeout``s, plus the
    backstop's :data:`~log_foundry.sinks.nats.CALL_SLACK`: each call's wait ends inside its own
    deadline, so no call costs more than it did before SPEC-104.
    """
    client, sink = _stall_sink("slow", SLOW_BUDGET)
    worker = Worker(sink, batch_size=10_000, flush_interval=3_600.0)
    client.trigger = worker._stop.is_set
    install_worker(worker)
    for _ in range(EXIT_SPANS):
        _traced()
    stopping = time.monotonic()
    log_foundry.shutdown(timeout=SLOW_SHUTDOWN)
    took = time.monotonic() - stopping
    health = log_foundry.health()
    err = capsys.readouterr().err

    assert took <= SLOW_SHUTDOWN + 2 * SLOW_BUDGET + CALL_SLACK, f"{took:.2f}s"
    assert client.stalls, "no publish stalled after the stop"
    events = health.events
    assert events.unaccounted == 0, events
    lost = events.batch_lost + events.sink_lost + events.orphan_lost
    assert _lost_total(err) == lost, f"{lost} events lost, {_lost_total(err)} announced: {err}"


def test_a_long_stall_costs_one_window_in_all(capsys) -> None:
    """FR-003 AC6 and AC7: a stall of fifteen budgets costs its callers one window, once.

    Every round and ``flush`` is timed through an instance wrapper; ``deliver`` reaches the
    round through ``self._round``, so the worker's rounds and the orphan path's are both seen. A
    call that begins inside the window ends by its end plus ``CALL_SLACK``; one that begins after
    it is refused before the lock within ``NEXT_BOUND``, with the latch's error or every event
    ``RETRYABLE``. A ``shutdown()`` made after the window is refused round by round at once.
    """
    trigger = threading.Event()
    client, sink = _stall_sink("long", ORPHAN_BUDGET)
    client.trigger = trigger.is_set
    rounds: list[tuple[float, float, Any]] = []
    flushes: list[tuple[float, float, BaseException | None]] = []
    real_round = sink._round
    real_flush = sink.flush

    def timed_round(batch: list[dict[str, object]]) -> Any:
        began = time.monotonic()
        verdict = real_round(batch)
        rounds.append((began, time.monotonic(), verdict))
        return verdict

    def timed_flush() -> None:
        began = time.monotonic()
        try:
            real_flush()
        except BaseException as exc:
            flushes.append((began, time.monotonic(), exc))
            raise
        flushes.append((began, time.monotonic(), None))

    sink._round = timed_round  # type: ignore[method-assign]
    sink.flush = timed_flush  # type: ignore[method-assign]
    worker = Worker(sink, batch_size=10, flush_interval=0.05)
    install_worker(worker)
    trigger.set()
    for _ in range(5):
        _traced()
    assert _wait_until(lambda: bool(client.stalls), within=5.0), "the stall never began"
    stall_began = client.stalls[0][0]
    assert stall_began is not None
    assert _wait_until(
        lambda: any(r[0] <= stall_began <= r[1] for r in rounds), within=5.0
    )
    stalled_end = next(r[1] for r in rounds if r[0] <= stall_began <= r[1])
    window_end = stalled_end + ORPHAN_BUDGET
    for _ in range(5):
        _traced()
    log_foundry.info("orphan, in the window")
    log_foundry.flush(timeout=5)
    while time.monotonic() < window_end:
        time.sleep(0.005)
    for _ in range(5):
        _traced()
    log_foundry.info("orphan, after the window")
    log_foundry.flush(timeout=5)
    stopping = time.monotonic()
    log_foundry.shutdown(timeout=10)
    took = time.monotonic() - stopping
    health = log_foundry.health()
    err = capsys.readouterr().err

    later = [r for r in rounds if r[0] > stall_began]
    inside = [r for r in later if r[0] < window_end]
    after = [r for r in later if r[0] >= window_end]
    assert inside and after, f"rounds inside the window {len(inside)}, after it {len(after)}"
    for _began, ended, _verdict in inside:
        assert ended <= window_end + CALL_SLACK, f"a round ended {ended - window_end:.2f}s late"
    for began, ended, verdict in after:
        assert ended - began < NEXT_BOUND, f"a round after the window took {ended - began:.3f}s"
        assert set(verdict.outcomes) == {Outcome.RETRYABLE}, verdict
    flushes_after = [f for f in flushes if f[0] >= window_end]
    assert flushes_after, flushes
    for began, ended, error in flushes:
        if began < window_end:
            assert ended <= window_end + CALL_SLACK, f"a flush ended {ended - window_end:.2f}s late"
            continue
        assert ended - began < NEXT_BOUND, f"a flush after the window took {ended - began:.3f}s"
        assert isinstance(error, SinkDeliveryError), error
        assert "abandoned at an earlier" in str(error), error
    assert took <= LONG_STALL_SHUTDOWN_CEILING, f"shutdown(timeout=10) took {took:.2f}s"
    assert len(client.stalls) == 1 and client.stalls[0][1] is None, client.stalls
    events = health.events
    assert events.unaccounted == 0, events
    lost = events.batch_lost + events.sink_lost + events.orphan_lost
    assert _lost_total(err) == lost, f"{lost} events lost, {_lost_total(err)} announced: {err}"


# --- SPEC-114 FR-001: every keyed JetStream publish carries Nats-Msg-Id, <subject>:<log_id> ------


class _HeaderJetStream:
    def __init__(self, owner: HeaderClient) -> None:
        self._owner = owner

    async def publish(self, subject, payload, **kwargs) -> None:
        self._owner.calls.append(("js", json.loads(payload), dict(kwargs)))


class HeaderClient:
    """A ``nats-py``-shaped client recording every publish's decoded body and keyword arguments.

    It takes ``**kwargs`` on purpose, unlike the doubles above: these tests assert the exact set
    of keywords the sink passed, which is the stricter check, so a wrong name still fails here.
    """

    def __init__(self) -> None:
        self.calls: list[tuple[str, dict[str, object], dict[str, object]]] = []
        self.is_connected = True
        self.pending_data_size = 0
        self.stats = {"reconnects": 0}

    async def publish(self, subject, payload, **kwargs) -> None:
        self.calls.append(("core", json.loads(payload), dict(kwargs)))

    def jetstream(self) -> _HeaderJetStream:
        return _HeaderJetStream(self)

    async def flush(self, timeout=None) -> None:  # noqa: ASYNC109
        return None

    async def close(self) -> None:
        return None


def _header_sink(owned: bool, jetstream: bool) -> tuple[NATSSink, HeaderClient]:
    """A sink over a :class:`HeaderClient`, injected or connected through the harness's stub."""
    import nats_engine_matrix_harness as harness

    client = HeaderClient()
    if not owned:
        return NATSSink("logs", client=client, jetstream=jetstream), client
    case = harness.Case(("ok",), ("ok",), jetstream, True)
    return harness._build(case, client), client  # type: ignore[arg-type]


@pytest.mark.parametrize("owned", [False, True], ids=["injected", "owned"])
def test_a_keyed_jetstream_publish_carries_its_log_id_as_nats_msg_id(owned: bool) -> None:
    """SPEC-114 FR-001 AC1: the driver's own ``headers=``, ``<subject>:<log_id>`` of the body's.

    The subject prefix is Andrew's amendment to ruling Q9 (2026-11-30): JetStream de-duplicates per
    stream, so a bare ``log_id`` dropped a fan-out to two subjects of one stream.
    """
    sink, client = _header_sink(owned, jetstream=True)
    ids = ["0123456789abcdef0123456789abcdef", "fedcba9876543210fedcba9876543210"]
    try:
        sink.emit([{"n": i, "log_id": log_id} for i, log_id in enumerate(ids)])
    finally:
        sink.close()

    assert [kind for kind, _, _ in client.calls] == ["js", "js"]
    for (_, body, kwargs), log_id in zip(client.calls, ids, strict=True):
        assert set(kwargs) == {"timeout", "headers"}, kwargs
        assert kwargs["headers"] == {"Nats-Msg-Id": f"logs:{log_id}"}
        assert kwargs["headers"] == {"Nats-Msg-Id": f"logs:{body['log_id']}"}


class _StrSubclass(str):
    """A ``str`` subclass: not an exact ``str``, so never a key."""

    __slots__ = ()


@pytest.mark.parametrize(
    "event",
    [
        {"n": 0},
        {"n": 0, "log_id": ""},
        {"n": 0, "log_id": 7},
        {"n": 0, "log_id": None},
        {"n": 0, "log_id": _StrSubclass("0123456789abcdef0123456789abcdef")},
    ],
    ids=["missing", "empty", "int", "none", "str-subclass"],
)
def test_an_event_without_a_usable_log_id_is_published_without_headers(
    event: dict[str, object],
) -> None:
    """SPEC-114 FR-001 AC2: an event that is not keyed is published with no ``headers`` keyword."""
    sink, client = _header_sink(False, jetstream=True)
    try:
        sink.emit([event])
    finally:
        sink.close()

    assert [(kind, set(kwargs)) for kind, _, kwargs in client.calls] == [("js", {"timeout"})]


def test_a_hostile_log_id_runs_none_of_its_code() -> None:
    """SPEC-114 FR-001 AC2: the key read runs no ``__eq__``, ``__hash__`` or ``__str__`` of it.

    Each probe's every hook records and raises while armed; the read must touch none of them, a
    ``str`` subclass whose every method is a spy included, and an object whose metaclass and
    ``__class__`` property are traps too.
    """
    from conftest import armed, object_probe, str_probe

    probes = [
        str_probe("0123456789abcdef0123456789abcdef", raising="all"),
        object_probe("Hostile", raising=frozenset({"__eq__", "__hash__", "__str__"})),
        object_probe("Meta", class_property="raise", meta=True),
    ]
    with armed() as calls:
        keys = [nats_sink_module._key_of({"n": 0, "log_id": probe}, "logs") for probe in probes]
    assert keys == [None, None, None]
    assert calls == []


@pytest.mark.parametrize("owned", [False, True], ids=["injected", "owned"])
def test_a_core_publish_never_carries_headers(owned: bool) -> None:
    """SPEC-114 FR-001 AC3: core NATS de-duplicates nothing, so a core publish is never keyed."""
    sink, client = _header_sink(owned, jetstream=False)
    try:
        sink.emit([{"n": 0, "log_id": "0123456789abcdef0123456789abcdef"}])
    finally:
        sink.close()

    assert [(kind, kwargs) for kind, _, kwargs in client.calls] == [("core", {})]


class _NoHeadersJetStream:
    """A JetStream context whose ``publish`` takes no ``headers``, as no nats-py client's does."""

    def __init__(self, owner: NoHeadersClient) -> None:
        self._owner = owner

    async def publish(self, subject, payload, *, timeout=None) -> None:  # noqa: ASYNC109
        self._owner.published.append(payload)


class NoHeadersClient:
    """An injected client whose JetStream ``publish`` refuses ``headers=``, on purpose."""

    def __init__(self) -> None:
        self.published: list[bytes] = []
        self.is_connected = True

    def jetstream(self) -> _NoHeadersJetStream:
        return _NoHeadersJetStream(self)

    async def close(self) -> None:
        return None


def test_a_jetstream_client_refusing_headers_fails_every_keyed_publish_unmarked(
    monkeypatch, capsys
) -> None:
    """SPEC-114 FR-001 AC4: the refusal is a raised publish, counted and named, and never marked.

    The ``TypeError`` comes from the call that builds the publish, before anything reaches the
    driver, so nothing is published, ``failed`` moves by one per publish per round as for any
    raised publish, and no mark is registered.
    """
    from log_foundry.sinks import _engine

    marked: list[object] = []
    original = _engine.RunContext.may_have_landed

    def spy(self: _engine.RunContext, indices: Any) -> None:
        found = list(indices)
        marked.extend(found)
        original(self, found)

    monkeypatch.setattr(_engine.RunContext, "may_have_landed", spy)
    client = NoHeadersClient()
    sink = NATSSink("logs", client=client, jetstream=True)
    try:
        with pytest.raises(SinkDeliveryError):
            sink.emit([{"n": i, "log_id": f"{i:032x}"} for i in range(3)])
    finally:
        sink.close()
    err = capsys.readouterr().err

    assert client.published == []
    assert sink.losses().failed == 3
    assert err.count("lost 1 event(s); NATSSink publish, TypeError") == 3
    assert marked == []
    assert sink.losses().resent == 0


# --- SPEC-114 FR-003: a round or flush left below a quarter of its budget after the wait --------

FLOOR_BUDGET = 2.0
"""The ``publish_timeout`` of the floor's unit cases.

At 1.995 budgets the round after the wait has 0.005 budget left plus however late the runner
starts it, and the floor is a quarter of the budget: the case holds while that start is under
0.245 budget late, 0.49 s here. At 1.5 budgets it has 0.5 left, less the same lateness, so it
publishes while the start is under 0.25 budget late. The tolerance is intrinsic to the rule, a
round refused by the floor must start within a quarter budget of the abandonment, so it is bought
with a larger budget. At 1.0 s one parallel run of about twenty failed these cases together with
the twin-paths port, and the failure did not recur in sixteen reruns, three of them under load;
its cause was not captured, so a late start is the likely reason rather than a measured one.
"""

ROUND_FLOOR_TEXT = re.compile(
    r"^NATSSink published none of 2 event\(s\): -?\d+\.\d{3}s of the 2\.0s budget was left after "
    r"waiting for a publish abandoned at an earlier deadline, below the resume floor of 0\.500s$"
)
FLUSH_FLOOR_TEXT = re.compile(
    r"^NATSSink cannot flush: -?\d+\.\d{3}s of the 2\.0s budget was left after waiting for a "
    r"publish abandoned at an earlier deadline, below the resume floor of 0\.500s$"
)


class _FirstStallJetStream:
    def __init__(self, owner: FirstStallClient) -> None:
        self._owner = owner

    async def publish(self, subject, payload, *, timeout=None, headers=None) -> None:  # noqa: ASYNC109
        await self._owner._publish(payload)


class FirstStallClient:
    """A JetStream client whose first publish takes ``stall`` budgets, every other 1 ms.

    Attributes:
      started: The decoded body of every publish, in the order the double saw them.
      flushes: How many times its ``flush`` was called.
    """

    def __init__(self, stall: float, budget: float) -> None:
        self.stall = stall
        self.budget = budget
        self.started: list[dict[str, object]] = []
        self.flushes = 0
        self.is_connected = True
        self.pending_data_size = 0
        self.stats = {"reconnects": 0}

    def jetstream(self) -> _FirstStallJetStream:
        return _FirstStallJetStream(self)

    async def _publish(self, payload: bytes) -> None:
        self.started.append(json.loads(payload))
        if len(self.started) == 1:
            await asyncio.sleep(self.stall * self.budget)
        else:
            await asyncio.sleep(0.001)

    async def publish(self, subject, payload) -> None:
        await self._publish(payload)

    async def flush(self, timeout=None) -> None:  # noqa: ASYNC109
        self.flushes += 1

    async def close(self) -> None:
        return None


def test_the_resume_floor_is_a_quarter_and_its_docstring_cites_its_measurements() -> None:
    """SPEC-114 FR-003 AC1: ``RESUME_FLOOR = 0.25``, its docstring citing P1's grid and M3."""
    import ast

    assert nats_sink_module.RESUME_FLOOR == 0.25
    tree = ast.parse(pathlib.Path(nats_sink_module.__file__).read_text(encoding="utf-8"))
    body = tree.body
    doc = next(
        body[i + 1].value.value  # type: ignore[attr-defined]
        for i, node in enumerate(body)
        if isinstance(node, ast.Assign)
        and [ast.unparse(t) for t in node.targets] == ["RESUME_FLOOR"]
    )
    flat = " ".join(doc.split())
    for clause in ("14 of 15", "6 of 15", "2 of 15", "0 of 15 at 0.25", "108 ms", "135 ms", "M3"):
        assert clause in flat, clause


def test_a_round_left_below_the_floor_after_the_wait_refuses_whole() -> None:
    """SPEC-114 FR-003 AC2: the first publish takes 1.995 budgets; the round after the wait refuses.

    The first emit abandons X at its deadline (an unkeyed event, so it settles as 1.x did). The next
    emit's round waits for X, which finishes with about 0.005 budget left: it is refused whole,
    ``RETRYABLE``, with nothing published, no counter moved and the floor's own text.
    """
    client = FirstStallClient(1.995, FLOOR_BUDGET)
    sink = NATSSink("logs", client=client, jetstream=True, publish_timeout=FLOOR_BUDGET)
    try:
        with contextlib.redirect_stderr(io.StringIO()):
            sink.emit([{"n": "X"}])
        before = sink.losses()
        verdict = sink.deliver([{"n": "Y"}, {"n": "Z"}])
        after = sink.losses()
        started = [event["n"] for event in client.started]
    finally:
        sink.close()

    assert set(verdict.outcomes) == {Outcome.RETRYABLE}
    assert started == ["X"], started
    assert after == before


def _timed_error(call: Callable[[], object]) -> BaseException | None:
    try:
        call()
    except Exception as err:
        return err
    return None


def test_a_round_refused_by_the_floor_carries_its_text() -> None:
    """SPEC-114 FR-003 AC2: the refusal ``emit`` raises is the floor's, with its numbers."""
    client = FirstStallClient(1.995, FLOOR_BUDGET)
    sink = NATSSink("logs", client=client, jetstream=True, publish_timeout=FLOOR_BUDGET)
    try:
        with contextlib.redirect_stderr(io.StringIO()):
            sink.emit([{"n": "X"}])
        error = _timed_error(lambda: sink.emit([{"n": "Y"}, {"n": "Z"}]))
    finally:
        sink.close()

    assert isinstance(error, SinkDeliveryError), error
    assert ROUND_FLOOR_TEXT.match(str(error)), str(error)
    assert [event["n"] for event in client.started] == ["X"], client.started


def test_a_round_left_above_the_floor_after_the_wait_publishes() -> None:
    """SPEC-114 FR-003 AC3: the first publish takes 1.5 budgets; the round after the wait publishes."""
    client = FirstStallClient(1.5, FLOOR_BUDGET)
    sink = NATSSink("logs", client=client, jetstream=True, publish_timeout=FLOOR_BUDGET)
    try:
        with contextlib.redirect_stderr(io.StringIO()):
            sink.emit([{"n": "X"}])
        verdict = sink.deliver([{"n": "Y"}, {"n": "Z"}])
    finally:
        sink.close()

    assert set(verdict.outcomes) == {Outcome.ACCEPTED}
    assert [event["n"] for event in client.started] == ["X", "Y", "Z"]


def test_a_flush_left_below_the_floor_after_the_wait_raises_and_touches_nothing(
    monkeypatch,
) -> None:
    """SPEC-114 FR-003 AC4: ``flush()`` after such an abandonment raises the floor's text.

    The client is the sink's own, so ``flush()`` would otherwise confirm through ``_confirm`` and
    the client's ``flush``: neither is called, and ``_probe`` is the object it was.
    """
    import nats_engine_matrix_harness as harness

    client = FirstStallClient(1.995, FLOOR_BUDGET)
    case = harness.Case(("ok",), ("ok",), True, True)
    sink = harness._build(case, client)  # type: ignore[arg-type]
    sink.publish_timeout = FLOOR_BUDGET
    confirms: list[object] = []
    real_confirm = sink._confirm

    async def watched(deadline: float, *, arm: bool) -> bool:
        confirms.append(deadline)
        return await real_confirm(deadline, arm=arm)

    try:
        with contextlib.redirect_stderr(io.StringIO()):
            sink.emit([{"n": "X"}])
        flushes = client.flushes
        probe = sink._probe
        sink._confirm = watched  # type: ignore[method-assign]
        error = _timed_error(sink.flush)
        unchanged = sink._probe is probe
        flushed = client.flushes - flushes
        confirmed = list(confirms)
    finally:
        sink.close()

    assert isinstance(error, SinkDeliveryError), error
    assert FLUSH_FLOOR_TEXT.match(str(error)), str(error)
    assert flushed == 0
    assert confirmed == []
    assert unchanged


class _FactorStallClient(ExitStallClient):
    """:class:`ExitStallClient`'s ``transient`` shape with the stall's length a parameter.

    Its first publish after :attr:`trigger` sleeps ``factor`` budgets, as
    ``spec104_nats_twin_paths.py``'s ``Client`` does for a numeric stall.
    """

    def __init__(self, factor: float, budget: float) -> None:
        super().__init__("transient", budget)
        self.factor = factor

    async def _publish(self, payload: bytes, headers: dict[str, str] | None = None) -> None:
        if self.trigger() and not self.stalls:
            entry: list[float | None] = [time.monotonic(), None]
            self.stalls.append(entry)
            await asyncio.sleep(self.factor * self.budget)
            entry[1] = time.monotonic()
            await self._land(payload, headers)
            return
        await asyncio.sleep(0.001)
        await self._land(payload, headers)

    async def _land(self, payload: bytes, headers: dict[str, str] | None) -> None:
        msg_id = None if headers is None else headers.get("Nats-Msg-Id")
        if msg_id is not None and msg_id in self.ids:
            self.duplicates += 1
            return
        if msg_id is not None:
            self.ids.add(msg_id)
        self.received.append(payload)


TWIN_BUDGET = 1.0
"""The port's ``P``. ``spec104_nats_twin_paths.py`` ran every stall at 0.4 s; the port runs at 1.0 s.

The claim is that only the stalled publish is abandoned, and at 0.4 s a loaded runner abandoned a
second, healthy one by load alone: one of ten parallel runs at a load average near 50 saw two
abandonments at ``m = 2.0``. The floor's arithmetic is the same at any budget, since every stall
is stated in budgets, and a whole second puts a publish that acks in 1 ms out of load's reach.
"""


@pytest.mark.parametrize("factor", [1.9, 1.95, 1.98, 1.995, 2.0])
def test_the_twin_paths_port_abandons_once_and_resends_once(factor: float, capsys) -> None:
    """SPEC-114 FR-003 AC5: ``spec104_nats_twin_paths.py bare steady <m>``, ported.

    A bare JetStream ``NATSSink`` under the steady drain; the first publish after the trigger
    stalls ``m`` budgets. ``_publish_bounded`` returns ``False`` once, the original abandonment:
    the round after the wait, left below the floor or refused at the window's end, publishes
    nothing into the sliver, and a later round resends the batch with a fresh budget.
    """
    client = _FactorStallClient(factor, TWIN_BUDGET)
    sink = NATSSink("logs", client=client, jetstream=True, publish_timeout=TWIN_BUDGET)
    abandoned: list[bool] = []
    real = sink._publish_bounded

    async def counted(*args: Any, **kwargs: Any) -> bool:
        result = await real(*args, **kwargs)
        if not result:
            abandoned.append(True)
        return result

    sink._publish_bounded = counted  # type: ignore[method-assign]
    trigger = threading.Event()
    client.trigger = trigger.is_set
    worker = Worker(sink, batch_size=50, flush_interval=0.05)
    install_worker(worker)
    trigger.set()
    for _ in range(25):
        _traced()
    began = _wait_until(lambda: bool(client.stalls), within=5.0)
    for _ in range(75):
        _traced()
    log_foundry.flush(timeout=10)
    health = log_foundry.health()
    log_foundry.shutdown(timeout=10)
    capsys.readouterr()

    assert began, "the stall never began"
    assert abandoned == [True], f"{len(abandoned)} publishes abandoned"
    assert sink.losses().resent == 1
    assert health.events.sink_lost == 0, health.events


# --- SPEC-118 FR-004: the three float doors, judged where they are written ---------------------

_FLOAT_DOORS = ("connect_timeout", "reconnect_time_wait", "drain_timeout")


@pytest.fixture
def no_loop(monkeypatch) -> list[int]:
    """Counts every event loop the sink would create, as the refusal tests above do.

    A stand-in ``nats`` module is installed too, so a refusal that regressed fails at once on
    the stand-in rather than reaching the network: with the ``nats`` extra installed, a ``nan``
    forwarded to a real ``nats.connect`` killed the loop thread on macOS and the constructor
    waited until the suite's 600 s hang guard ended the worker (measured by mutation).
    """
    monkeypatch.setitem(sys.modules, "nats", FakeNatsModule())
    created: list[int] = []
    real = asyncio.new_event_loop

    def counting_new_event_loop():
        created.append(1)
        return real()

    monkeypatch.setattr(asyncio, "new_event_loop", counting_new_event_loop)
    return created


def _loop_thread_count() -> int:
    return sum(1 for t in threading.enumerate() if t.name == "log-foundry-nats-loop")


@pytest.mark.parametrize("bad", ["2", b"2"], ids=["str", "bytes"])
@pytest.mark.parametrize("argument", _FLOAT_DOORS)
def test_a_float_door_given_a_non_number_is_refused_before_any_loop(
    argument: str, bad: object, no_loop: list[int]
) -> None:
    """FR-004 AC-1: a ``TypeError`` naming the sink and the argument, before any loop or thread."""
    threads = _loop_thread_count()
    with pytest.raises(TypeError) as info:
        NATSSink("logs", servers="nats://example:4222", **{argument: bad})
    assert str(info.value) == (
        f"NATSSink {argument} must be a number of seconds, not {type(bad).__name__}"
    )
    assert no_loop == [] and _loop_thread_count() == threads


@pytest.mark.parametrize(
    ("value", "shown"),
    [(0, "0"), (0.0, "0.0"), (-1, "-1"), (math.nan, "nan")],
    ids=["0", "0.0", "-1", "nan"],
)
def test_a_connect_timeout_that_never_connects_is_refused_before_any_loop(
    value: float, shown: str, no_loop: list[int]
) -> None:
    """FR-004 AC-2: measured, none of these ever connected; a ``nan`` killed the loop on macOS."""
    threads = _loop_thread_count()
    with pytest.raises(ValueError) as info:
        NATSSink("logs", servers="nats://example:4222", connect_timeout=value)
    assert str(info.value) == (
        f"NATSSink connect_timeout must be a positive number of seconds, not {shown}; "
        "no connection attempt completes within it"
    )
    assert no_loop == [] and _loop_thread_count() == threads


@pytest.mark.parametrize("value", [math.inf, 1e10], ids=["inf", "1e10"])
def test_an_unbounded_connect_timeout_forwards_nothing(monkeypatch, value: float) -> None:
    """FR-004 AC-3: floored to the driver's own default by forwarding nothing, as ``None`` does."""
    module = _build(monkeypatch, connect_timeout=value)
    assert "connect_timeout" not in module.calls[0][1]


class _LyingFloat(float):
    """A float whose comparisons and conversion claim another number."""

    def __gt__(self, other: object) -> bool:
        return False

    def __float__(self) -> float:
        return 99.0


@pytest.mark.parametrize(
    ("value", "expected", "kind"),
    [(1.5, 1.5, float), (True, 1, int), (_LyingFloat(2.5), 2.5, float)],
    ids=["1.5", "True", "float-subclass"],
)
def test_a_usable_connect_timeout_is_forwarded_exact(
    monkeypatch, value: float, expected: float, kind: type
) -> None:
    """FR-004 AC-3: forwarded as the exact builtin number it holds, a subclass read through."""
    module = _build(monkeypatch, connect_timeout=value)
    forwarded = module.calls[0][1]["connect_timeout"]
    assert forwarded == expected and type(forwarded) is kind


@pytest.mark.parametrize(
    ("value", "expected"),
    [(-1, 0), (math.nan, 0), (0, 0), (math.inf, None), (1e10, None), (0.25, 0.25)],
    ids=["-1", "nan", "0", "inf", "1e10", "0.25"],
)
def test_reconnect_time_wait_is_judged_where_it_is_written(
    monkeypatch, value: float, expected: float | None
) -> None:
    """FR-004 AC-4: negative and ``nan`` behave as ``0`` did, so ``0`` goes; unbounded goes not."""
    module = _build(monkeypatch, reconnect_time_wait=value)
    kwargs = module.calls[0][1]
    if expected is None:
        assert "reconnect_time_wait" not in kwargs
    else:
        assert kwargs["reconnect_time_wait"] == expected
        assert not math.isnan(kwargs["reconnect_time_wait"])


@pytest.mark.parametrize(
    "value", [0, -1, math.nan, math.inf, 1e10], ids=["0", "-1", "nan", "inf", "1e10"]
)
def test_a_drain_timeout_that_bounds_nothing_is_not_forwarded(monkeypatch, value: float) -> None:
    """FR-004 AC-5: the close deadline falls back, and the inert driver option is not sent."""
    from log_foundry.sinks.nats import DEFAULT_CLOSE_TIMEOUT

    module = FakeNatsModule()
    monkeypatch.setitem(sys.modules, "nats", module)
    sink = NATSSink("logs", servers="nats://example:4222", drain_timeout=value)
    deadline = sink._drain_timeout
    sink.close()
    assert "drain_timeout" not in module.calls[0][1]
    assert deadline == DEFAULT_CLOSE_TIMEOUT


@pytest.mark.parametrize("value", [0.3, 1.0], ids=["0.3", "1.0-equal-to-the-default"])
def test_a_drain_timeout_that_bounds_the_close_is_forwarded(monkeypatch, value: float) -> None:
    """FR-004 AC-5: forwarded and the close deadline; ``1.0`` equals the default and still goes."""
    module = FakeNatsModule()
    monkeypatch.setitem(sys.modules, "nats", module)
    sink = NATSSink("logs", servers="nats://example:4222", drain_timeout=value)
    deadline = sink._drain_timeout
    sink.close()
    assert module.calls[0][1]["drain_timeout"] is value
    assert deadline is value


@pytest.mark.parametrize(
    ("argument", "value"),
    [
        ("connect_timeout", math.inf),
        ("connect_timeout", 1e10),
        ("reconnect_time_wait", -1),
        ("reconnect_time_wait", math.nan),
        ("reconnect_time_wait", math.inf),
        ("drain_timeout", 0),
        ("drain_timeout", -1),
        ("drain_timeout", math.nan),
        ("drain_timeout", math.inf),
        ("drain_timeout", 1e10),
    ],
    ids=repr,
)
def test_a_floored_value_beside_an_injected_client_is_still_refused(
    argument: str, value: float
) -> None:
    """FR-004 AC-6: the conflict still tests the caller's raw value, so flooring hides nothing."""
    with pytest.raises(ValueError) as info:
        NATSSink("logs", client=FakeNATS(), **{argument: value})
    assert str(info.value).startswith(
        f"NATSSink cannot apply {argument} to an injected client;"
    ), str(info.value)


def test_the_float_doors_are_judged_after_max_reconnect_attempts_in_signature_order() -> None:
    """FR-004 *Order*: after ``max_reconnect_attempts``, each type before its value, all first."""
    with pytest.raises(TypeError, match="max_reconnect_attempts"):
        NATSSink("logs", max_reconnect_attempts="x", connect_timeout="y")  # type: ignore[arg-type]
    with pytest.raises(TypeError, match="connect_timeout"):
        NATSSink("logs", connect_timeout="2", reconnect_time_wait="2")  # type: ignore[arg-type]
    with pytest.raises(ValueError, match="connect_timeout must be a positive"):
        NATSSink("logs", connect_timeout=0, reconnect_time_wait="2")  # type: ignore[arg-type]
    with pytest.raises(TypeError, match="reconnect_time_wait"):
        NATSSink("logs", reconnect_time_wait="2", drain_timeout="2")  # type: ignore[arg-type]
    with pytest.raises(ValueError, match="connect_timeout must be a positive"):
        NATSSink("logs", client=FakeNATS(), connect_timeout=0)
