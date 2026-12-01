"""SPEC-114 FR-005 — ``NATSSink.emit`` runs one further round after a first that published.

``emit`` runs at most one further round, with no wait before it, when its first round published
something (an ``ok`` or ``abandoned`` fate) and left events ``RETRYABLE``. It is one engine run, so
a resend in it is counted in ``resent``; the worker's and the orphan path's runs, which call
``deliver``, keep their rounds. Every expected value is a literal from SPEC-114's text. Serves
invariants 2, 3, 4 and 6.
"""

from __future__ import annotations

import contextlib
import io
import threading
import time
from typing import Any

import pytest

import log_foundry.sinks.nats as nats_module
from log_foundry.sinks import _engine
from log_foundry.sinks.base import _ABSENT, SinkDeliveryError, _static_value
from log_foundry.sinks.filtering import FilteringSink
from log_foundry.sinks.nats import CALL_SLACK, NATSSink
from log_foundry.sinks.transform import TransformSink
from log_foundry.worker import Worker
from nats_engine_matrix_harness import LINE_PREFIX, Client, Script
from test_sinks_nats_keyed import KeyedClient, _key, _keyed, _resent_lines

TAIL_BUDGET = 0.2
"""The ``publish_timeout`` of the cases on the harness's frozen clock, where time never runs out."""

TIMEOUT_LINE = "log-foundry: lost {} event(s); NATSSink publish_timeout 0.2s"


def _lines(text: str) -> list[str]:
    return [line for line in text.splitlines() if line.startswith(LINE_PREFIX)]


class _Rounds:
    """Counts a sink's rounds, restarting the harness script's steps at each when asked to."""

    def __init__(self, sink: NATSSink, script: Script | None = None) -> None:
        self.count = 0
        self._real = sink._round
        self._script = script

    def __call__(self, batch: list[dict[str, object]]) -> Any:
        self.count += 1
        if self._script is not None:
            self._script.begin_call()
        return self._real(batch)


def _tail_sink(
    monkeypatch: pytest.MonkeyPatch, *, every_round: bool
) -> tuple[NATSSink, Script, _Rounds]:
    """An injected JetStream sink whose first publish of a round moves the clock past its deadline.

    The harness's ``late-ok`` step lands its publish and then puts the round past its deadline, so
    the events after it are left unattempted. With ``every_round`` the script restarts at each
    round, so every round publishes one event and leaves the rest; otherwise only the first does.
    """
    script = Script(["late-ok"])
    monkeypatch.setattr(nats_module, "time", script.clock)
    sink = NATSSink("logs", client=Client(script), jetstream=True, publish_timeout=TAIL_BUDGET)
    rounds = _Rounds(sink, script if every_round else None)
    sink._round = rounds  # type: ignore[method-assign]
    return sink, script, rounds


def test_emit_resends_an_unattempted_tail_in_a_second_round_with_no_wait(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """AC1: the first round publishes one and leaves four unattempted; the second delivers them.

    No engine wait runs before the further round: the one the run would otherwise make there,
    ``cycle_backoff(0)``, 0.01 s, is skipped.
    """
    waits: list[float] = []
    real_wait = _engine._wait

    def recorded(delay: float, stop: threading.Event | None) -> threading.Event | None:
        waits.append(delay)
        return real_wait(delay, stop)

    monkeypatch.setattr(_engine, "_wait", recorded)
    sink, script, rounds = _tail_sink(monkeypatch, every_round=False)
    stderr = io.StringIO()
    try:
        with contextlib.redirect_stderr(stderr):
            sink.emit([{"n": i} for i in range(5)])
    finally:
        sink.close()

    assert rounds.count == 2
    assert script.publishes == 5
    assert waits == []
    assert sink.losses().failed == 0
    assert _lines(stderr.getvalue()) == []


def test_emit_counts_a_timed_out_keyed_publish_it_resends() -> None:
    """AC2: ``[A, B]``, B's ack wait expiring in round 1 and B landing in round 2."""
    client = KeyedClient({1: ["timeout"]}, budget=1.0)
    sink = NATSSink("logs", client=client, jetstream=True, publish_timeout=1.0)
    stderr = io.StringIO()
    try:
        with contextlib.redirect_stderr(stderr):
            sink.emit(_keyed(2))
    finally:
        sink.close()

    assert sorted(client.stored) == [0, 1]
    assert sink.losses().resent == 1
    assert _resent_lines(_lines(stderr.getvalue())) == [1]
    assert sink.losses().failed == 0


ABANDON_BUDGET = 0.5
"""The budget of the never-returning publish's case: two rounds are a second of real time."""


def test_emit_of_a_batch_whose_first_publish_never_returns_raises_after_two_budgets() -> None:
    """AC3 and FR-002's bare-``emit`` row: ``[X, Y, Z]``, X's publish never returning.

    Round 1 abandons X at its deadline and leaves Y and Z unattempted; the further round waits for
    X until its window ends and is refused with the latch's error, which ``emit`` raises. Nothing
    is accepted, so the run fails: ``failed`` 0, since a refused event of a failed run is its
    catcher's, and ``resent`` 1, the further round's offer of X, refused unsent.
    """
    client = KeyedClient({0: ["hold"]}, budget=ABANDON_BUDGET)
    sink = NATSSink("logs", client=client, jetstream=True, publish_timeout=ABANDON_BUDGET)
    rounds = _Rounds(sink)
    sink._round = rounds  # type: ignore[method-assign]
    stderr = io.StringIO()
    error: BaseException | None = None
    try:
        with contextlib.redirect_stderr(stderr):
            began = time.monotonic()
            try:
                sink.emit(_keyed(3))
            except SinkDeliveryError as err:
                error = err
            elapsed = time.monotonic() - began
    finally:
        client.release()
        with contextlib.suppress(Exception):
            sink.close()

    assert rounds.count == 2
    assert 2 * ABANDON_BUDGET <= elapsed <= 2 * ABANDON_BUDGET + CALL_SLACK, f"{elapsed:.3f}s"
    assert str(error) == (
        "NATSSink published none of 3 event(s): a publish abandoned at an earlier 0.5s deadline "
        "is still blocked in the driver"
    ), error
    assert sink.losses().failed == 0
    assert sink.losses().resent == 1
    assert _resent_lines(_lines(stderr.getvalue())) == [1]


def test_emit_whose_first_round_published_nothing_runs_one_round() -> None:
    """AC4: every publish raises, so nothing was published, and ``emit`` raises after one round."""
    client = KeyedClient({0: ["maxpayload"], 1: ["maxpayload"]}, budget=1.0)
    sink = NATSSink("logs", client=client, jetstream=True, publish_timeout=1.0)
    rounds = _Rounds(sink)
    sink._round = rounds  # type: ignore[method-assign]
    try:
        with contextlib.redirect_stderr(io.StringIO()), pytest.raises(SinkDeliveryError):
            sink.emit(_keyed(2))
    finally:
        sink.close()

    assert rounds.count == 1


def test_emit_runs_no_third_round(monkeypatch: pytest.MonkeyPatch) -> None:
    """AC5: the script plays ``late-ok`` at the start of every round, so the second leaves three.

    Each round publishes its first event and runs out of budget, so the further round also leaves
    events ``RETRYABLE`` and asks for another; ``emit`` grants one, never two.
    """
    sink, script, rounds = _tail_sink(monkeypatch, every_round=True)
    stderr = io.StringIO()
    try:
        with contextlib.redirect_stderr(stderr):
            sink.emit([{"n": i} for i in range(5)])
    finally:
        sink.close()

    assert rounds.count == 2
    assert script.publishes == 2
    assert sink.losses().failed == 3
    assert _lines(stderr.getvalue()) == [TIMEOUT_LINE.format(3)]


def test_emit_runs_its_second_round_with_the_stop_signal_set(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """AC6: the further round is work, not a wait, so a set stop signal does not skip it."""
    sink, script, rounds = _tail_sink(monkeypatch, every_round=False)
    signal = threading.Event()
    signal.set()
    sink.log_foundry_stop_signal = signal  # type: ignore[attr-defined]
    try:
        with contextlib.redirect_stderr(io.StringIO()):
            sink.emit([{"n": i} for i in range(5)])
    finally:
        sink.close()

    assert rounds.count == 2
    assert script.publishes == 5


@pytest.mark.parametrize("shape", ["tail", "abandoned", "timed-out"])
def test_each_emit_returns_within_two_budgets_and_the_slack(shape: str) -> None:
    """AC7: on an uncontended sink each ``emit`` returns within ``2 * P + CALL_SLACK``."""
    budget = ABANDON_BUDGET
    plans = {
        "tail": {0: ["stall:0.6"], 1: ["stall:0.6"]},
        "abandoned": {0: ["hold"]},
        "timed-out": {0: ["timeout"]},
    }
    client = KeyedClient(plans[shape], budget=budget)
    sink = NATSSink("logs", client=client, jetstream=True, publish_timeout=budget)
    try:
        with contextlib.redirect_stderr(io.StringIO()):
            began = time.monotonic()
            with contextlib.suppress(SinkDeliveryError):
                sink.emit(_keyed(3))
            elapsed = time.monotonic() - began
    finally:
        client.release()
        with contextlib.suppress(Exception):
            sink.close()

    assert elapsed <= 2 * budget + CALL_SLACK, f"{shape}: {elapsed:.3f}s"


def test_the_further_round_reaches_no_budget_a_wrapper_or_the_worker_reads(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """AC8: the worker's run of a bare ``NATSSink`` makes exactly ``max_retries + 1`` rounds.

    Every round publishes its first event and leaves the rest ``RETRYABLE``, so each asks for a
    further round, which the worker's run never grants. ``NATSSink`` gains no ``max_retries`` the
    engine's static reader sees, and the wrappers copy none.
    """
    sink, _script, rounds = _tail_sink(monkeypatch, every_round=True)
    try:
        with contextlib.redirect_stderr(io.StringIO()):
            worker = Worker(sink, max_retries=2)
            try:
                worker._emit([[{"n": i} for i in range(5)]])
            finally:
                worker.stop()
        filtering = FilteringSink(sink)
        transform = TransformSink(sink, lambda event: event)
        wrapped = (vars(filtering)["max_retries"], vars(transform)["max_retries"])
    finally:
        sink.close()

    assert rounds.count == 3
    assert _static_value(sink, "max_retries") is _ABSENT
    assert wrapped == (None, None)


def test_a_bare_emit_whose_only_publish_was_abandoned_raises_the_latch_error() -> None:
    """FR-002 AC4, the bare-``emit`` row of its table: ``[X]``, the stall outlasting both rounds."""
    client = KeyedClient({0: ["hold"]}, budget=ABANDON_BUDGET)
    sink = NATSSink("logs", client=client, jetstream=True, publish_timeout=ABANDON_BUDGET)
    stderr = io.StringIO()
    error: BaseException | None = None
    try:
        with contextlib.redirect_stderr(stderr):
            try:
                sink.emit([{"n": 0, "log_id": _key(0)}])
            except SinkDeliveryError as err:
                error = err
    finally:
        client.release()
        with contextlib.suppress(Exception):
            sink.close()

    assert str(error) == (
        "NATSSink published none of 1 event(s): a publish abandoned at an earlier 0.5s deadline "
        "is still blocked in the driver"
    ), error
    assert sink.losses().failed == 0
    assert sink.losses().resent == 1
    assert _resent_lines(_lines(stderr.getvalue())) == [1]
