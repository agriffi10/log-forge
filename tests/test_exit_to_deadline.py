"""SPEC-120: the exit drain waits out an instant refusal, past its budget, until the deadline.

An exit batch of a shipped engine sink configured bare (its graph the package's own), run under a
``shutdown()`` deadline, makes its ``(s + 1) * (w + 1)`` budget rounds as before and then goes on,
waiting the continued backoff on the worker's private ``_exit_wake``, capped to the room the
deadline leaves, until a round is declined. The first block drives the engine on a fake clock; the
rest drives the worker on the real one, against an ``HTTPSink`` whose opener is a scripted double
(or a TCP ``SyslogSink`` against a refused port, for a sink whose ``close()`` refuses).

"Inside a past-budget wait" is observed through ``_Wake``, which replaces ``worker._exit_wake``
before the shutdown: the worker reads that attribute once per batch, so the run holds the
replacement. It records each wait and, when asked, holds the drain thread at the wait's start
until the test has made its overlapping call.
"""

from __future__ import annotations

import os
import re
import signal
import socket
import subprocess
import sys
import textwrap
import threading
import time
import types
import urllib.error
from typing import TYPE_CHECKING, Any

import pytest

import log_foundry
from conftest import cpu_window, install_worker, retire_process
from log_foundry import _lifecycle
from log_foundry import worker as worker_mod
from log_foundry.sinks import _engine
from log_foundry.sinks._factory import _FactorySink
from log_foundry.sinks.filtering import FilteringSink
from log_foundry.sinks.http import HTTPSink
from log_foundry.sinks.memory import MemorySink
from log_foundry.sinks.multi import MultiSink
from log_foundry.sinks.sqs import SQSSink
from log_foundry.sinks.syslog import SyslogSink
from log_foundry.sinks.transform import TransformSink
from log_foundry.sinks.verdict import Outcome, SinkCounters, Verdict
from log_foundry.worker import Worker
from test_fork_lifecycle import run_in_child
from test_sinks_http import FakeResponse

if TYPE_CHECKING:
    from collections.abc import Callable

_SPANS = 50
"""Submissions queued before each shutdown; one event each, all in one exit batch."""

_DEAD_TIMEOUT = 2.0
"""The dead case's ``shutdown()`` timeout (FR-001)."""

_DEAD_FLOOR = 1.7
"""The least the dead case may take: it waits until the deadline less the join margin."""

_DEAD_CEILING = 2.3
"""The most the dead case may take: its deadline, plus room for a loaded runner."""

_CPU_BOUND = 0.2
"""Seconds of CPU an idle past-budget wait may cost across the whole process (FR-002)."""

_DECLINED = re.compile(r"retry declined after (\d+) emit attempt\(s\)")
_UNATTEMPTED = re.compile(r"exit batch\(es\) declined unattempted")
_LOG_LINE = re.compile(r"^log-foundry: ", re.MULTILINE)
_PAUSE = 0.002


def _until(predicate: Callable[[], object], seconds: float = 20.0) -> None:
    """Waits until ``predicate()`` holds, counting pauses rather than reading a clock."""
    for _ in range(int(seconds / _PAUSE)):
        if predicate():
            return
        threading.Event().wait(_PAUSE)
    raise AssertionError(f"timed out waiting for {predicate}")


# --------------------------------------------------------------------------- engine, fake clock

_PAST_BUDGET_DELAYS = (0.02, 0.1, 0.2, 0.04, 0.1, 0.2, 0.08, 0.1, 0.2, 0.16, 0.1, 0.2, 0.32)
"""The schedule past a budget of ``max_retries=2`` and ``worker_retries=1``, written out.

Three rounds a cycle: a cycle boundary waits ``cycle_backoff`` (0.01 doubling, capped at 0.5),
every other round the sinks' backoff (0.1 doubling from the cycle's start). The budget is six
rounds, so the first wait past it is the boundary after cycle two, ``cycle_backoff(1)``.
"""


class _Clock:
    """A monotonic clock only the test's fakes move."""

    def __init__(self) -> None:
        self.now = 0.0

    def monotonic(self) -> float:
        """Returns the fake now."""
        return self.now


class _FakeWake(threading.Event):
    """A wake whose waits move the fake clock and are recorded; a hook may set it mid-wait."""

    def __init__(self, clock: _Clock) -> None:
        super().__init__()
        self.clock = clock
        self.waits: list[float] = []
        self.clears = 0
        self.during: Callable[[int], float] | None = None

    def wait(self, timeout: float | None = None) -> bool:
        """Records the wait; a hook may spend part of it and set the event, else all passes."""
        assert timeout is not None
        self.waits.append(timeout)
        if self.during is not None:
            spent = self.during(len(self.waits))
            if spent >= 0:
                self.clock.now += spent
                super().set()
                return True
        self.clock.now += timeout
        return False

    def clear(self) -> None:
        """Counts the clear, then clears."""
        self.clears += 1
        super().clear()


class _SetStop(threading.Event):
    """The run's ``stop``: set, as on the exit drain, recording each wait asked of it."""

    def __init__(self) -> None:
        super().__init__()
        self.waits: list[float] = []
        super().set()

    def wait(self, timeout: float | None = None) -> bool:
        """Records the wait and returns at once, as a set event does."""
        assert timeout is not None
        self.waits.append(timeout)
        return True


class _RefusingSink:
    """An engine sink whose every round answers ``RETRYABLE`` and costs 0.01 s on the clock.

    It delivers on round ``deliver_on`` when that is set, so a run that would go on for good
    ends. ``rounds`` records ``(round, last)`` for every round.
    """

    max_retries = 2

    def __init__(self, clock: _Clock, deliver_on: int | None = None) -> None:
        self.log_foundry_counters = SinkCounters()
        self.clock = clock
        self.deliver_on = deliver_on
        self.rounds: list[tuple[int, bool]] = []

    def emit(self, batch: list[dict[str, object]]) -> None:
        """Not reached: the engine runs ``deliver``."""
        raise AssertionError("emit is not this test's path")

    def deliver(self, batch: list[dict[str, object]]) -> Verdict:
        """Records the round and refuses it, or delivers it on ``deliver_on``."""
        context = _engine.run_context()
        self.rounds.append((context.round, context.last))
        self.clock.now += 0.01
        if self.deliver_on is not None and context.round >= self.deliver_on:
            return Verdict(outcomes=tuple(Outcome.ACCEPTED for _ in batch))
        return Verdict(outcomes=tuple(Outcome.RETRYABLE for _ in batch))


class _EngineRun:
    """One engine run to a fake deadline: its sink, clock, wake, stop, and the rooms asked."""

    def __init__(self, monkeypatch: pytest.MonkeyPatch, deadline: float = 1.005) -> None:
        self.clock = _Clock()
        monkeypatch.setattr(_engine, "time", types.SimpleNamespace(monotonic=self.clock.monotonic))
        self.deadline: float | None = deadline
        self.rooms: list[float | None] = []
        self.wake = _FakeWake(self.clock)
        self.stop = _SetStop()

    def room(self, longest: float) -> float | None:
        """The room before ``declines`` would refuse a round of ``longest``, recorded."""
        found = None if self.deadline is None else self.deadline - self.clock.now - 0.1 - longest
        self.rooms.append(found)
        return found

    def declines(self, longest: float) -> bool:
        """The worker's rule on the fake clock, refusing at the boundary itself."""
        return self.deadline is not None and self.clock.now + longest + 0.1 > self.deadline - 1e-9

    def run(
        self,
        sink: _RefusingSink,
        *,
        to_deadline: bool = True,
        decline: Callable[[float], bool] | None = None,
    ) -> _engine.Delivery:
        """Runs one event through the engine with a budget of six rounds."""
        delivery = _engine.run_delivery(
            sink,
            [{"message": "m"}],
            worker_retries=1,
            stop=self.stop,
            decline=self.declines if decline is None else decline,
            to_deadline=(
                _engine.ToDeadline(room=self.room, wake=self.wake) if to_deadline else None
            ),
        )
        assert delivery is not None
        return delivery


def test_past_the_budget_each_wait_is_the_delay_capped_to_the_room(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """FR-002 *The cap*: past the budget every taken wait is ``min(delay, room)``.

    The budget's five waits go to the set ``stop`` and none to the wake. Past it, each taken wait
    is the written-out schedule's delay or the room the run was given just before it, whichever
    is less, and the run ends declined after the wait the room capped.
    """
    run = _EngineRun(monkeypatch)
    sink = _RefusingSink(run.clock)
    delivery = run.run(sink)
    assert run.stop.waits == pytest.approx([0.1, 0.2, 0.01, 0.1, 0.2])
    taken = run.wake.waits
    assert len(taken) >= 3, taken
    for index, wait in enumerate(taken):
        room = run.rooms[index]
        assert room is not None and room > 0
        assert wait == pytest.approx(min(_PAST_BUDGET_DELAYS[index], room)), (index, taken)
    assert taken[-1] == pytest.approx(run.rooms[len(taken) - 1])
    assert taken[-1] < _PAST_BUDGET_DELAYS[len(taken) - 1]
    assert delivery.declined and delivery.failed


def test_last_is_true_from_the_budgets_last_round_on(monkeypatch: pytest.MonkeyPatch) -> None:
    """FR-002 *last*: ``False`` before the budget's last round, ``True`` from it on."""
    run = _EngineRun(monkeypatch)
    sink = _RefusingSink(run.clock)
    run.run(sink)
    assert len(sink.rounds) > 7, sink.rounds
    assert [last for _, last in sink.rounds[:5]] == [False] * 5
    assert all(last for _, last in sink.rounds[5:]), sink.rounds


def test_without_to_deadline_the_run_is_todays(monkeypatch: pytest.MonkeyPatch) -> None:
    """FR-003's fence at the engine: no ``to_deadline``, the budget's six rounds and no more.

    This is the run of every caller that passes none: ``run_delivery`` on the orphan path,
    ``emit_via_deliver``, and ``HTTPSink._send``'s direct ``_engine._run``.
    """
    run = _EngineRun(monkeypatch)
    sink = _RefusingSink(run.clock)
    delivery = run.run(sink, to_deadline=False)
    assert delivery.attempts == 6
    assert (delivery.past_budget, delivery.waited) == (0, 0.0)
    assert run.wake.waits == []
    assert [last for _, last in sink.rounds] == [False] * 5 + [True]


def test_a_spent_room_ends_the_run_even_when_decline_never_does(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """FR-002: a room of zero or less ends the run declined, without a wait or another round.

    The decline predicate here never refuses, so only the room can end the run; the sink
    delivers on round 200, which ends a run that has lost that check rather than hanging it.
    """
    run = _EngineRun(monkeypatch)
    sink = _RefusingSink(run.clock, deliver_on=200)
    delivery = run.run(sink, decline=lambda _longest: False)
    assert delivery.declined, delivery
    last_room = run.rooms[-1]
    assert last_room is not None and last_room <= 0, run.rooms
    assert len(sink.rounds) == 6 + len(run.wake.waits), (len(sink.rounds), run.wake.waits)


def test_a_room_of_none_ends_the_run_abandoned(monkeypatch: pytest.MonkeyPatch) -> None:
    """FR-002: once the deadline is replaced by none, no further round; the run is abandoned."""
    run = _EngineRun(monkeypatch)
    sink = _RefusingSink(run.clock)

    def during(count: int) -> float:
        """Drops the deadline during the second past-budget wait."""
        if count == 2:
            run.deadline = None
            return 0.0
        return -1.0

    run.wake.during = during
    delivery = run.run(sink)
    assert len(sink.rounds) == 7, sink.rounds
    assert not delivery.declined and delivery.failed
    assert delivery.attempts == 7


def test_a_wake_is_cleared_and_the_rest_of_the_delay_is_waited_under_the_new_room(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """FR-002: a woken wait clears the event and waits what is left of its delay, capped anew."""
    run = _EngineRun(monkeypatch, deadline=5.0)
    sink = _RefusingSink(run.clock)

    def during(count: int) -> float:
        """Spends 0.03 s of the second wait, then moves the deadline in, as a takeover does."""
        if count == 2:
            run.deadline = run.clock.now + 0.03 + 0.25
            return 0.03
        return -1.0

    run.wake.during = during
    run.run(sink)
    assert run.wake.clears == 1
    assert not run.wake.is_set()
    room = run.rooms[2]
    assert room is not None
    assert run.wake.waits[2] == pytest.approx(min(_PAST_BUDGET_DELAYS[1] - 0.03, room))


def test_past_budget_and_waited_report_the_rounds_and_waits_past_the_budget(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The ``Delivery`` fields: rounds made past the budget, and the seconds waited there."""
    run = _EngineRun(monkeypatch)
    sink = _RefusingSink(run.clock)
    delivery = run.run(sink)
    assert delivery.past_budget == delivery.attempts - 6 > 0
    assert delivery.waited == pytest.approx(sum(run.wake.waits))


# --------------------------------------------------------------------------- worker, real clock


class _Door:
    """An ``HTTPSink`` opener: refuses until it opens, optionally with a ``503`` and a hint.

    Attributes:
      calls: ``time.monotonic()`` at each request.
      opens_at: The instant from which it answers ``200``, or ``None`` for never.
      hint: The ``Retry-After`` a refusal carries as a ``503``, or ``None`` to refuse the
        connection (``URLError``).
      on_call: Called with the call's number before it is answered.
      signal_set: Per call, whether the sink's own stop signal read set.
    """

    def __init__(self, hint: str | None = None) -> None:
        self.calls: list[float] = []
        self.opens_at: float | None = None
        self.hint = hint
        self.on_call: Callable[[int], None] | None = None
        self.sink: HTTPSink | None = None
        self.signal_set: list[bool] = []

    def open_after(self, seconds: float) -> None:
        """Opens ``seconds`` from now."""
        self.opens_at = time.monotonic() + seconds

    def __call__(self, request: Any, timeout: float | None = None) -> FakeResponse:
        """Answers one request."""
        now = time.monotonic()
        self.calls.append(now)
        if self.sink is not None:
            signal_ = self.sink.log_foundry_stop_signal
            self.signal_set.append(signal_ is not None and signal_.is_set())
        if self.on_call is not None:
            self.on_call(len(self.calls))
        if self.opens_at is not None and now >= self.opens_at:
            return FakeResponse(200)
        if self.hint is not None:
            return FakeResponse(503, b"", {"Retry-After": self.hint})
        raise urllib.error.URLError("refused")


class _Wake(threading.Event):
    """The worker's exit wake, recording each wait and optionally holding at its start.

    Attributes:
      entered: Set as the first wait starts.
      waits: ``(timeout asked, seconds it took, woken)`` for each wait.
      hold: When set before the wait, the wait first waits on this for the test's word.
    """

    def __init__(self) -> None:
        super().__init__()
        self.entered = threading.Event()
        self.waits: list[tuple[float | None, float, bool]] = []
        self.hold: threading.Event | None = None

    def wait(self, timeout: float | None = None) -> bool:
        """Signals entry, holds if asked, then waits as an ``Event`` does, recording it."""
        self.entered.set()
        if self.hold is not None:
            hold, self.hold = self.hold, None
            assert hold.wait(30.0), "the test never released the held wait"
        started = time.monotonic()
        woken = super().wait(timeout)
        self.waits.append((timeout, time.monotonic() - started, woken))
        return woken


def _http(door: _Door, **kwargs: Any) -> HTTPSink:
    """A bare ``HTTPSink`` over ``door`` with no retries of its own."""
    kwargs.setdefault("max_retries", 0)
    sink = HTTPSink("http://127.0.0.1:1/x", opener=door, **kwargs)
    door.sink = sink
    return sink


def _closes(monkeypatch: pytest.MonkeyPatch, sink: Any) -> list[float]:
    """Records the instant of each ``close()`` of ``sink``, still running the real one."""
    times: list[float] = []
    real = sink.close

    def close() -> None:
        times.append(time.monotonic())
        real()

    monkeypatch.setattr(sink, "close", close)
    return times


def _worker(sink: Any, *, spans: int = _SPANS, **kwargs: Any) -> tuple[Worker, _Wake]:
    """Installs a worker over ``sink`` with ``spans`` queued and its exit wake replaced."""
    kwargs.setdefault("batch_size", 1_000)
    kwargs.setdefault("flush_interval", 3_600.0)
    kwargs.setdefault("max_retries", 0)
    worker = Worker(sink, **kwargs)
    wake = _Wake()
    worker._exit_wake = wake
    install_worker(worker)
    for seq in range(spans):
        worker.submit([{"message": "m", "seq": seq}])
    return worker, wake


def _timed_shutdown(timeout: float | None) -> float:
    """Runs the process's real shutdown and returns its wall time."""
    started = time.monotonic()
    retire_process(None, timeout)
    return time.monotonic() - started


class _Stopper(threading.Thread):
    """Runs the real shutdown on a thread, keeping its wall time."""

    def __init__(self, timeout: float | None) -> None:
        super().__init__(name="stopper")
        self.timeout = timeout
        self.elapsed: float | None = None

    def run(self) -> None:
        """Times the shutdown."""
        self.elapsed = _timed_shutdown(self.timeout)

    def finish(self, bound: float = 30.0) -> float:
        """Joins within ``bound`` and returns the shutdown's wall time."""
        self.join(bound)
        assert not self.is_alive(), "the shutdown did not return"
        assert self.elapsed is not None
        return self.elapsed


class _SQSClient:
    """An SQS client whose entries fail three calls running and are then accepted."""

    def __init__(self) -> None:
        self.calls: list[float] = []

    def send_message_batch(self, *, QueueUrl: str, Entries: list[dict[str, Any]]) -> dict:
        """Records the call's instant; fails every entry until the fourth call."""
        self.calls.append(time.monotonic())
        if len(self.calls) <= 3:
            return {
                "Successful": [],
                "Failed": [
                    {"Id": entry["Id"], "SenderFault": False, "Code": "Throttled"}
                    for entry in Entries
                ],
            }
        return {"Successful": [{"Id": e["Id"], "MessageId": "m"} for e in Entries], "Failed": []}


def test_the_budget_is_todays() -> None:
    """FR-001 *The budget is today's*: an entry refused three times is delivered in round 4.

    The four rounds are the budget's, so their waits are zero on the set stop: the client saw them
    within 0.35 s of each other, half the 0.1 + 0.2 + 0.4 s ``SQSSink``'s backoff would spread
    them by if they waited.
    """
    client = _SQSClient()
    sink = SQSSink("https://sqs.example/q", client=client)
    worker, wake = _worker(sink, spans=1, max_retries=3)
    retire_process(None, 0.4)
    assert len(client.calls) == 4, client.calls
    assert client.calls[-1] - client.calls[0] < 0.35, client.calls
    assert worker._batch_lost == 0
    assert wake.waits == []


def test_a_destination_back_before_the_deadline_takes_the_backlog(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """FR-001 *Recovers*: refused at once from the stop until 0.5 s after it, then delivered."""
    door = _Door()
    sink = _http(door)
    closes = _closes(monkeypatch, sink)
    worker, wake = _worker(sink)
    door.open_after(0.5)
    elapsed = _timed_shutdown(5.0)
    assert worker._delivered == _SPANS, worker._delivered
    assert worker._batch_lost == 0
    assert worker.failed_batches == 0
    assert len(closes) == 1
    assert elapsed < 2.0, elapsed
    assert wake.waits, "the run never waited past its budget"


def test_a_dead_destination_holds_the_shutdown_to_its_deadline(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    """FR-001 *Dead*: the shutdown takes its timeout, once, and counts every exit event."""
    door = _Door()
    sink = _http(door)
    closes = _closes(monkeypatch, sink)
    worker, _wake = _worker(sink)
    capsys.readouterr()
    start = time.monotonic()
    retire_process(None, _DEAD_TIMEOUT)
    elapsed = time.monotonic() - start
    err = capsys.readouterr().err
    assert _DEAD_FLOOR <= elapsed <= _DEAD_CEILING, elapsed
    assert worker.stopped_reason is None
    assert len(closes) == 1
    assert worker._batch_lost == _SPANS
    declined = [int(k) for k in _DECLINED.findall(err)]
    assert len(declined) == 1 and declined[0] > 1, err
    assert len(_UNATTEMPTED.findall(err)) <= 1, err


def test_a_dead_destination_costs_the_timeout_once_not_per_batch(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    """FR-001 *Once, not per batch*: every exit batch after the first is declined unattempted."""
    monkeypatch.setattr(worker_mod, "_BACKLOG_BATCH_CAP", 10)
    door = _Door()
    sink = _http(door)
    worker, _wake = _worker(sink, batch_size=10)
    capsys.readouterr()
    start = time.monotonic()
    retire_process(None, _DEAD_TIMEOUT)
    elapsed = time.monotonic() - start
    err = capsys.readouterr().err
    assert _DEAD_FLOOR <= elapsed <= _DEAD_CEILING, elapsed
    assert worker._exit_batches == 1, worker._exit_batches
    assert worker._declined_tally == (0, 0)
    assert re.search(r"lost 40 event\(s\); 4 exit batch\(es\) declined unattempted", err), err
    assert worker._batch_lost == _SPANS


@pytest.mark.parametrize("timeout", [1.0, 3.0])
def test_more_rounds_write_no_more_lines(
    timeout: float, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    """FR-001 *Lines do not grow with rounds*: three lines, whatever the timeout.

    The pending ``retrying`` line written as the run first passes its budget, the declined line,
    and ``HTTPSink``'s own ``lost 1 request(s)`` line, which it registers for the run's last round
    only. Each parameter is compared with the same count, so a timeout three times longer, with
    several times the rounds, writes the same lines.
    """
    door = _Door()
    sink = _http(door)
    _worker(sink)
    capsys.readouterr()
    retire_process(None, timeout)
    lines = _LOG_LINE.findall(capsys.readouterr().err)
    assert len(lines) == 3, lines
    assert len(door.calls) > 2


_RETRYING = re.compile(
    r"^log-foundry: retrying (\d+) event\(s\) to HTTPSink until the shutdown\(\) deadline, "
    r"(\d+\.\d)s away",
    re.MULTILINE,
)


def test_one_pending_line_names_what_an_exit_drain_is_still_retrying(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    """Invariant 2's announcement survives a kill inside the wait: one pending line, at once.

    Three exit batches of ten each pass their budget (the door refuses the first request of each
    and takes the next), yet the drain writes the ``retrying`` line once, naming the first
    batch's ten events and the deadline about 5 s away, and it is on stderr before the first
    past-budget wait ends, which is what a supervisor's kill would leave.
    """
    monkeypatch.setattr(worker_mod, "_BACKLOG_BATCH_CAP", 10)
    door = _Door()
    door.opens_at = 0.0
    seen_in_wait: list[str] = []

    def on_call(count: int) -> None:
        if count % 2 == 1:
            door.opens_at = None
        else:
            door.opens_at = 0.0

    door.on_call = on_call
    worker, wake = _worker(_http(door), spans=30, batch_size=10)
    real_wait = wake.wait

    def wait(timeout: float | None = None) -> bool:
        if not seen_in_wait:
            seen_in_wait.append(capsys.readouterr().err)
        return real_wait(timeout)

    monkeypatch.setattr(wake, "wait", wait)
    capsys.readouterr()
    retire_process(None, 5.0)
    err = seen_in_wait[0] + capsys.readouterr().err
    assert worker._exit_batches == 3 and worker._delivered == 30, (worker._exit_batches, err)
    assert len(wake.waits) >= 3, wake.waits
    found = _RETRYING.findall(err)
    assert len(found) == 1, err
    assert found[0][0] == "10" and 4.0 <= float(found[0][1]) <= 5.0, found
    assert _RETRYING.search(seen_in_wait[0]), "the line was not written before the wait"
    assert "lost" not in err, err


def test_a_run_delivered_within_its_budget_writes_no_pending_line(
    capsys: pytest.CaptureFixture[str],
) -> None:
    """The pending line is only for a run that passes its budget: a healthy exit writes none."""
    door = _Door()
    door.opens_at = 0.0
    worker, wake = _worker(_http(door))
    capsys.readouterr()
    retire_process(None, 5.0)
    assert worker._delivered == _SPANS
    assert wake.waits == []
    assert _LOG_LINE.findall(capsys.readouterr().err) == []


def _refused_port() -> int:
    """A local TCP port nothing listens on: bound by the test, then released."""
    probe = socket.socket()
    probe.bind(("127.0.0.1", 0))
    port = int(probe.getsockname()[1])
    probe.close()
    return port


def _syslog() -> SyslogSink:
    """A TCP ``SyslogSink`` against a refused port: ``RETRYABLE`` at once, final once closed."""
    return SyslogSink("127.0.0.1", _refused_port(), transport="tcp", max_retries=0)


def test_a_final_refusal_ends_the_run_at_once() -> None:
    """FR-001 *A final refusal ends it*: a closed sink is refused in one round, with no wait."""
    sink = _syslog()
    worker, wake = _worker(sink)
    sink.close()
    elapsed = _timed_shutdown(5.0)
    assert elapsed < 0.5, elapsed
    assert wake.waits == []
    assert worker._batch_lost == _SPANS


def _late_recovery(
    monkeypatch: pytest.MonkeyPatch,
) -> tuple[Worker, _Door, list[tuple[float, float]]]:
    """Two exit batches; the door opens 1.0 s after the stop, ``shutdown(timeout=1.8)``.

    The door records ``(_exit_rate, _target)`` at the first call of the second exit batch, which
    is after the first batch's bookkeeping and before the second records a rate of its own.
    """
    monkeypatch.setattr(worker_mod, "_BACKLOG_BATCH_CAP", 25)
    door = _Door()
    sink = _http(door)
    worker, _wake = _worker(sink, batch_size=25)
    seen: list[tuple[float, float]] = []

    def on_call(_count: int) -> None:
        if worker._exit_batches == 2 and not seen:
            seen.append((worker._exit_rate, worker._target))

    door.on_call = on_call
    door.open_after(1.0)
    retire_process(None, 1.8)
    return worker, door, seen


def test_a_late_recovery_does_not_decline_the_rest(monkeypatch: pytest.MonkeyPatch) -> None:
    """FR-001 *A late recovery does not decline the rest*: the second exit batch is attempted.

    The first batch delivers near 1.13 s after waits of 0.01 to 0.5 s; less those waits its time
    is a few milliseconds, so the second batch's start is predicted well inside 1.8 s. Timed
    whole it would read 1.13 s, predicting ``1.13 + 1.13 + 0.1 > 1.8``, and be declined.
    """
    worker, _door, _seen = _late_recovery(monkeypatch)
    assert worker._exit_batches == 2, worker._exit_batches
    assert worker._delivered == _SPANS


def test_a_run_past_its_budget_records_no_rate(monkeypatch: pytest.MonkeyPatch) -> None:
    """FR-001 *No rate from an outage*: the batch that recovered late records no rate.

    Read inside the second batch's first round: ``_exit_rate`` is still the 0.0 it was before
    the first batch, and the target no higher than the count trigger's zero.
    """
    _, _, seen = _late_recovery(monkeypatch)
    assert seen, "the second exit batch never reached the door"
    rate, target = seen[0]
    assert rate == 0.0, rate
    assert target <= 0.0, target


def test_a_hint_past_the_budget_is_capped_to_the_room(monkeypatch: pytest.MonkeyPatch) -> None:
    """FR-002 *The hint is capped too*: a ``Retry-After: 30`` is waited only to the room."""
    door = _Door(hint="30")
    sink = _http(door)
    closes = _closes(monkeypatch, sink)
    _, wake = _worker(sink)
    elapsed = _timed_shutdown(1.0)
    assert len(closes) == 1, "the join expired: the wait was not capped to the room"
    assert elapsed < 1.3, elapsed
    assert wake.waits and all(asked is not None and asked < 1.0 for asked, _, _ in wake.waits)


def test_the_wait_is_idle(monkeypatch: pytest.MonkeyPatch) -> None:
    """FR-002 *Idle*: the dead case spends under 0.2 s of CPU across the whole process."""
    door = _Door()
    sink = _http(door)
    _worker(sink)
    with cpu_window("process") as cpu:
        retire_process(None, _DEAD_TIMEOUT)
    assert cpu.spent < _CPU_BOUND, f"{cpu.spent:.3f}s of CPU: the wait is not idle"


def _takeover(
    monkeypatch: pytest.MonkeyPatch, door: _Door
) -> tuple[Worker, _Wake, list[float], list[int]]:
    """A steady batch whose round calls ``shutdown()`` on the drain thread, then the exit batch.

    The first request blocks until the test has queued the exit backlog, then calls
    ``log_foundry.shutdown()`` from inside the round (the join is then owed) and is refused.
    Every later request answers ``503`` with ``Retry-After: 10``, which past the budget is a 10 s
    wait capped to the room under the drain-thread caller's 30 s deadline. The ten exit spans are
    one exit batch. Returns once that batch is inside the wait, with the request count then.
    """
    sink = _http(door)
    closes = _closes(monkeypatch, sink)
    queued = threading.Event()

    def on_call(count: int) -> None:
        if count == 1:
            assert queued.wait(10.0)
            log_foundry.shutdown()

    door.on_call = on_call
    worker, wake = _worker(sink, spans=10, batch_size=10)
    _until(lambda: len(door.calls) == 1)
    for seq in range(10, 20):
        worker.submit([{"message": "m", "seq": seq}])
    queued.set()
    assert wake.entered.wait(10.0), "the exit batch never waited past its budget"
    return worker, wake, closes, [len(door.calls)]


def test_a_takeover_shortens_the_wait_and_the_clear_keeps_it_idle(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """FR-002 *The takeover shortens it, and the clear keeps it idle*.

    Inside the exit batch's 10 s wait, ``shutdown(timeout=1)`` from the test thread takes the
    owed join over and wakes the wait, which is sized again under the 1 s deadline: the call
    returns in time with the sink closed once, and the CPU bound, the binding assertion for the
    clear, holds. Without the takeover's set the 10 s wait runs on, the join expires and the sink
    is never closed. The round count is a sanity check only.
    """
    door = _Door(hint="10")
    worker, wake, closes, at_wait = _takeover(monkeypatch, door)
    start = time.monotonic()
    with cpu_window("process") as cpu:
        retire_process(None, 1.0)
    elapsed = time.monotonic() - start
    assert len(closes) == 1, "the join expired: the takeover did not wake the wait"
    assert elapsed < 1.3, elapsed
    assert worker.stopped_reason is None
    assert cpu.spent < _CPU_BOUND, f"{cpu.spent:.3f}s of CPU across the takeover"
    assert wake.waits[0][2], "the first past-budget wait was not woken"
    assert len(door.calls) - at_wait[0] <= 30, len(door.calls)


def test_a_takeover_with_no_deadline_ends_the_run_abandoned(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    """FR-002 *A takeover with no deadline*: no round past the wake; the run is abandoned.

    The door delivers any request after the wake, so a run that made one more round would
    deliver and end rather than hang: that round is what the mutant of ``_exit_room``'s ``None``
    makes, and the request count catches it. The takeover runs on a thread, joined within a bound.
    """
    door = _Door(hint="10")
    worker, _, _, at_wait = _takeover(monkeypatch, door)
    door.opens_at = time.monotonic()
    stopper = _Stopper(None)
    stopper.start()
    stopper.finish(20.0)
    err = capsys.readouterr().err
    assert len(door.calls) == at_wait[0], "a round was made past the wake with no deadline"
    assert "batch abandoned after" in err, err
    assert worker._batch_lost == 20, "the steady batch and the abandoned exit batch, ten each"


class _CallLog(threading.Event):
    """An event recording every ``wait``, ``set`` and ``clear`` with the calling thread."""

    def __init__(self) -> None:
        super().__init__()
        self.calls: list[tuple[str, str, float]] = []

    def _note(self, name: str) -> None:
        self.calls.append((name, threading.current_thread().name, time.monotonic()))

    def wait(self, timeout: float | None = None) -> bool:
        """Records, then waits."""
        self._note("wait")
        return super().wait(timeout)

    def set(self) -> None:
        """Records, then sets."""
        self._note("set")
        super().set()

    def clear(self) -> None:
        """Records, then clears."""
        self._note("clear")
        super().clear()


def test_no_past_budget_wait_touches_a_sink_event_or_the_workers_stop(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """FR-002 *Never a sink's event*: the past-budget rounds leave both stop events alone.

    The worker's stop event is installed in the process slot before the build, and the sink's own
    signal is built by the library's ``_new_signal``, replaced here to build a recording one.
    Between the first round past the budget and the end of the run the drain thread calls no
    ``wait``, ``set`` or ``clear`` on either, and both read set at every round.
    """
    stop = _CallLog()
    with _lifecycle._state._lock:
        _lifecycle._state._stop = stop
    signals: list[_CallLog] = []

    def new_signal() -> threading.Event:
        event = _CallLog()
        if _lifecycle._state._stops_running:
            event.set()
        signals.append(event)
        return event

    monkeypatch.setattr(_lifecycle, "_new_signal", new_signal)
    door = _Door()
    sink = _http(door)
    worker, wake = _worker(sink)
    stop_set: list[bool] = []

    def on_call(_count: int) -> None:
        stop_set.append(worker._stop.is_set())

    door.on_call = on_call
    retire_process(None, 1.0)
    assert signals, "the sink was handed no signal of the library's building"
    assert len(door.calls) > 2, door.calls
    first_past = door.calls[1]
    last = door.calls[-1]
    for event in (stop, *signals):
        touched = [
            call
            for call in event.calls
            if call[1] == "log-foundry-worker" and first_past <= call[2] <= last
        ]
        assert touched == [], touched
    assert wake.waits, "the run never waited on its private wake past the budget"
    assert all(stop_set) and all(door.signal_set), (stop_set, door.signal_set)


# --------------------------------------------------------------------------- FR-003 fences


class _CallerDead:
    """A sink of the caller's own that offers ``deliver`` and refuses every event."""

    max_retries = 0

    def __init__(self) -> None:
        self.log_foundry_counters = SinkCounters()
        self.rounds = 0

    def emit(self, batch: list[dict[str, object]]) -> None:
        """The 1.x surface, through the engine inline."""
        log_foundry.emit_via_deliver(self, batch)

    def deliver(self, batch: list[dict[str, object]]) -> Verdict:
        """Refuses every event."""
        self.rounds += 1
        return Verdict(outcomes=tuple(Outcome.RETRYABLE for _ in batch))


class _CallerEmitOnly:
    """A sink of the caller's own with no ``deliver``: the worker's 1.x loop."""

    def __init__(self) -> None:
        self.attempts = 0

    def emit(self, batch: list[dict[str, object]]) -> None:
        """Refuses."""
        self.attempts += 1
        raise ConnectionError("refused")


class _CallerWrapper:
    """A caller's wrapper offering ``deliver`` around a shipped sink."""

    max_retries = 0

    def __init__(self, inner: HTTPSink) -> None:
        self.inner = inner
        self.log_foundry_counters = inner.log_foundry_counters

    def emit(self, batch: list[dict[str, object]]) -> None:
        """Forwards."""
        self.inner.emit(batch)

    def deliver(self, batch: list[dict[str, object]]) -> Verdict:
        """Forwards one round."""
        return self.inner.deliver(batch)


class _CallersHTTPSink(HTTPSink):
    """A subclass of a shipped sink, which is not the package's own."""


def test_the_1x_loop_and_the_rulings_two_shapes_keep_todays_exit() -> None:
    """FR-003 *The 1.x loop, and the ruling's two shapes*: each keeps the 1.x exit.

    With ``max_retries=1`` the 1.x loop makes two attempts and its backoff is zero on the set
    stop: a sink with no ``deliver`` sees two calls, each of two dead ``HTTPSink``s under
    ``MultiSink`` two requests, and an ``HTTPSink`` built by a ``sink_factory`` (the
    ``_FactorySink`` ``configure(sink_factory=…)`` installs) two requests.
    """
    plain = _CallerEmitOnly()
    _worker(plain, max_retries=1)
    assert _timed_shutdown(5.0) < 0.5
    assert plain.attempts == 2

    left, right = _Door(), _Door()
    multi = MultiSink(_http(left), _http(right))
    _worker(multi, max_retries=1)
    assert _timed_shutdown(5.0) < 0.5
    assert (len(left.calls), len(right.calls)) == (2, 2)

    built = _Door()
    factory = _FactorySink(lambda: _http(built))
    _worker(factory, max_retries=1)
    assert _timed_shutdown(5.0) < 0.5
    assert len(built.calls) == 2


@pytest.mark.parametrize("shape", ["caller-sink", "subclass", "caller-wrapper"])
def test_a_sink_not_the_packages_own_keeps_the_budget(shape: str) -> None:
    """FR-003 *Not the package's own*: ``(s + 1) * (w + 1)`` rounds, no wait, under 0.5 s."""
    door = _Door()
    sink: Any
    if shape == "caller-sink":
        sink = _CallerDead()
    elif shape == "subclass":
        sink = _CallersHTTPSink("http://127.0.0.1:1/x", opener=door, max_retries=0)
    else:
        sink = _CallerWrapper(_http(door))
    _, wake = _worker(sink, max_retries=1)
    assert _timed_shutdown(5.0) < 0.5
    rounds = sink.rounds if shape == "caller-sink" else len(door.calls)
    assert rounds == 2, rounds
    assert wake.waits == []


@pytest.mark.parametrize("wrapper", ["filtering", "transform"])
def test_the_packages_own_wrappers_retry_to_the_deadline(
    wrapper: str, capsys: pytest.CaptureFixture[str]
) -> None:
    """FR-003 *The package's own wrappers are its own*: as FR-001's dead case."""
    door = _Door()
    inner = _http(door)
    sink = (
        FilteringSink(inner, min_level="debug")
        if wrapper == "filtering"
        else TransformSink(inner, lambda event: event)
    )
    worker, wake = _worker(sink)
    capsys.readouterr()
    start = time.monotonic()
    retire_process(None, _DEAD_TIMEOUT)
    elapsed = time.monotonic() - start
    assert _DEAD_FLOOR <= elapsed <= _DEAD_CEILING, elapsed
    assert wake.waits
    assert worker._batch_lost == _SPANS
    assert len(_DECLINED.findall(capsys.readouterr().err)) == 1


def test_no_deadline_keeps_the_budget() -> None:
    """FR-003 *No deadline*: ``shutdown(timeout=None)`` keeps the budget's rounds, no wait."""
    door = _Door()
    _, wake = _worker(_http(door), max_retries=1)
    stopper = _Stopper(None)
    stopper.start()
    assert stopper.finish(20.0) < 0.5
    assert len(door.calls) == 2
    assert wake.waits == []


def test_the_inline_adapter_is_unchanged() -> None:
    """FR-003 *Unchanged elsewhere*: ``emit_via_deliver`` runs its sink's own cycle, no more."""
    door = _Door()
    sink = _http(door, max_retries=2)
    signal_ = threading.Event()
    signal_.set()
    sink.log_foundry_stop_signal = signal_
    with pytest.raises(Exception):  # noqa: B017
        sink.emit([{"message": "m"}])
    assert len(door.calls) == 3


def test_the_orphan_path_is_unchanged() -> None:
    """FR-003 *Unchanged elsewhere*: a log outside a span runs the orphan path's own budget."""
    door = _Door()
    sink = _http(door, max_retries=1)
    log_foundry.configure(sink=sink)
    log_foundry.info("orphan")
    assert len(door.calls) == 2
    retire_process(None, 5.0)


def test_a_steady_batch_in_flight_at_the_stop_is_unchanged(monkeypatch: pytest.MonkeyPatch) -> None:
    """FR-003 *Unchanged elsewhere*: a steady batch the stop lands inside keeps its budget.

    ``exit_batch`` is read in ``_emit_pending`` before ``_emit``; the wrapper holds ``_emit`` at
    entry until the stop has been claimed, so this batch, taken as a steady one, runs with the
    deadline already set: two rounds, no past-budget wait.
    """
    door = _Door()
    worker = Worker(_http(door), batch_size=10, flush_interval=3_600.0, max_retries=1)
    wake = _Wake()
    worker._exit_wake = wake
    real = worker._emit
    held = threading.Event()

    def emit(event_lists: list[list[dict[str, object]]], *, exit_batch: bool = False) -> None:
        held.set()
        _until(lambda: worker._stopped)
        real(event_lists, exit_batch=exit_batch)

    monkeypatch.setattr(worker, "_emit", emit)
    install_worker(worker)
    for seq in range(10):
        worker.submit([{"message": "m", "seq": seq}])
    assert held.wait(10.0)
    stopper = _Stopper(5.0)
    stopper.start()
    stopper.finish()
    assert len(door.calls) == 2, door.calls
    assert wake.waits == []


def test_every_exit_batch_starts_with_the_sinks_signal_set(monkeypatch: pytest.MonkeyPatch) -> None:
    """FR-003 *The signal is still set*: read at the first round of each exit batch."""
    monkeypatch.setattr(worker_mod, "_BACKLOG_BATCH_CAP", 10)
    door = _Door()
    door.opens_at = 0.0
    worker, _wake = _worker(_http(door), spans=30, batch_size=10)
    retire_process(None, 5.0)
    assert worker._exit_batches == 3
    assert door.signal_set == [True, True, True], door.signal_set


class _SilentProducer:
    """A Kafka producer that takes every message and never reports one."""

    def __init__(self) -> None:
        self.held = 0

    def produce(self, topic: str, value: object = None, key: object = None, callback: Any = None):
        """Holds the message; its report never comes."""
        self.held += 1

    def poll(self, timeout: float) -> int:
        """Serves nothing."""
        return 0

    def flush(self, timeout: float | None = None) -> int:
        """Serves nothing for the slice asked, and reports what is still queued."""
        threading.Event().wait(min(timeout or 0.0, 0.05))
        return self.held


class _PendingFuture:
    """A Pub/Sub future that never resolves."""

    def done(self) -> bool:
        """Never."""
        return False

    def result(self, timeout: float | None = None) -> str:
        """Times out after the slice asked."""
        threading.Event().wait(min(timeout or 0.0, 0.05))
        raise TimeoutError("still in flight")


class _PendingPublisher:
    """A Pub/Sub publisher whose futures never resolve."""

    def publish(self, topic: str, data: bytes = b"", **attrs: object) -> _PendingFuture:
        """Hands out a pending future."""
        return _PendingFuture()


@pytest.mark.parametrize("family", ["kafka", "pubsub"])
def test_kafka_and_pubsub_settle_unknown_in_one_round(family: str) -> None:
    """FR-003 *No loop of the library's own*: a set signal ends their report wait in one round.

    Their unreported messages are ``UNKNOWN``, which no shipped sink resends, so the run is one
    round and the exit makes no past-budget wait.
    """
    sink: Any
    if family == "kafka":
        from log_foundry.sinks.kafka import KafkaSink

        sink = KafkaSink("t", producer=_SilentProducer(), flush_timeout=0.2)
    else:
        from log_foundry.sinks.pubsub import GooglePubSubSink

        sink = GooglePubSubSink(
            "projects/p/topics/t", client=_PendingPublisher(), overflow_timeout=0.2
        )
    worker, wake = _worker(sink, spans=5)
    assert _timed_shutdown(5.0) < 1.0
    assert wake.waits == []
    assert worker._exit_batches == 1
    assert worker._sink_lost == 5


class _FullProducer:
    """A Kafka producer whose local queue is always full: every ``produce`` raises."""

    def produce(self, topic: str, value: object = None, key: object = None, callback: Any = None):
        """Refuses, as librdkafka does with its queue full."""
        raise BufferError("Local: Queue full")

    def poll(self, timeout: float) -> int:
        """Serves nothing."""
        return 0

    def flush(self, timeout: float | None = None) -> int:
        """Holds nothing."""
        return 0


class _FullPublisher:
    """A Pub/Sub publisher whose flow controller refuses every publish."""

    def __init__(self, refusal: type[Exception]) -> None:
        self.refusal = refusal

    def publish(self, topic: str, data: bytes = b"", **attrs: object) -> Any:
        """Raises the client's full-queue error."""
        raise self.refusal("full")


@pytest.mark.parametrize("family", ["kafka", "pubsub"])
def test_a_full_local_queue_is_retried_until_the_deadline(
    family: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    """FR-003's census, corrected: a full local queue answers ``RETRYABLE`` and is retried.

    Unlike a down broker's unconfirmed batch, librdkafka's ``BufferError`` and Pub/Sub's
    ``FlowControlLimitError`` are transient by ruling Q6, so a bare sink's exit batch refused by
    one goes on past its budget until the deadline: the shutdown takes its timeout, the run
    waits past its budget more than once, and every exit event is counted lost.
    """
    import driver_standins as standins

    sink: Any
    if family == "kafka":
        from log_foundry.sinks.kafka import KafkaSink

        sink = KafkaSink("t", producer=_FullProducer(), flush_timeout=0.2)
    else:
        from log_foundry.sinks.pubsub import GooglePubSubSink

        module = standins.install(monkeypatch, standins.PUBSUB_PUBLISHER)
        sink = GooglePubSubSink(
            "projects/p/topics/t",
            client=_FullPublisher(module.FlowControlLimitError),
            overflow_timeout=0.2,
        )
    worker, wake = _worker(sink, spans=5)
    start = time.monotonic()
    retire_process(None, _DEAD_TIMEOUT)
    elapsed = time.monotonic() - start
    assert len(wake.waits) > 1, "the full queue was not retried past the budget"
    assert _DEAD_FLOOR <= elapsed <= _DEAD_CEILING, elapsed
    assert worker._batch_lost + worker._sink_lost == 5


# --------------------------------------------------------------------------- FR-004 overlaps


def _dead_in_a_held_wait(
    sink: Any, timeout: float = _DEAD_TIMEOUT
) -> tuple[Worker, _Wake, threading.Event, _Stopper]:
    """Starts the dead case's shutdown on a thread and returns once its first wait is held."""
    worker, wake = _worker(sink)
    release = threading.Event()
    wake.hold = release
    stopper = _Stopper(timeout)
    stopper.start()
    assert wake.entered.wait(10.0), "the exit batch never waited past its budget"
    return worker, wake, release, stopper


@pytest.mark.parametrize("shape", ["bare", "filtering"])
def test_configure_during_the_wait_returns_within_its_budget(
    shape: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    """FR-004 *configure()*: the swap cannot reassign the exit run's sink; it closes once, after.

    Each ``close()`` is timed against the run's last request: the drained sink, and for the
    ``FilteringSink`` row its inner sink too, closes once and only after the run returned.
    """
    door = _Door()
    inner = _http(door)
    sink: Any = inner if shape == "bare" else FilteringSink(inner, min_level="debug")
    inner_closes = _closes(monkeypatch, inner)
    outer_closes = inner_closes if shape == "bare" else _closes(monkeypatch, sink)
    memory = MemorySink()
    _, _, release, stopper = _dead_in_a_held_wait(sink)
    start = time.monotonic()
    log_foundry.configure(sink=memory)
    took = time.monotonic() - start
    release.set()
    elapsed = stopper.finish()
    assert took < worker_mod.DEFAULT_SWAP_TIMEOUT + 1.0, took
    assert memory.events == [], memory.events
    assert elapsed <= _DEAD_CEILING, elapsed
    assert len(inner_closes) == 1 and len(outer_closes) == 1, (inner_closes, outer_closes)
    assert inner_closes[0] >= door.calls[-1] and outer_closes[0] >= door.calls[-1]


def test_a_callers_close_during_the_wait_ends_the_run() -> None:
    """FR-004 *A caller's close()*: a closed ``SyslogSink`` refuses its next round; the run ends."""
    sink = _syslog()
    worker, wake, release, stopper = _dead_in_a_held_wait(sink, 5.0)
    sink.close()
    release.set()
    elapsed = stopper.finish()
    assert elapsed < 1.5, elapsed
    assert len(wake.waits) <= 2, wake.waits
    assert worker._batch_lost == _SPANS


def test_an_orphan_log_during_the_wait_returns_at_once(monkeypatch: pytest.MonkeyPatch) -> None:
    """FR-004 *An orphan log*: inline on its own thread, its own budget, and it returns."""
    door = _Door()
    sink = _http(door)
    closes = _closes(monkeypatch, sink)
    _, _, release, stopper = _dead_in_a_held_wait(sink)
    took: list[float] = []

    def log() -> None:
        start = time.monotonic()
        log_foundry.info("outside any span")
        took.append(time.monotonic() - start)

    logger = threading.Thread(target=log)
    logger.start()
    logger.join(10.0)
    release.set()
    elapsed = stopper.finish()
    assert took and took[0] < 0.5, took
    assert elapsed <= _DEAD_CEILING, elapsed
    assert len(closes) == 1
    assert log_foundry.health().events.unaccounted == 0


def test_flush_during_the_wait_answers_retired(monkeypatch: pytest.MonkeyPatch) -> None:
    """FR-004 *flush()*: falsy, ``reason == "retired"``, in under half its ``timeout=1``."""
    door = _Door()
    sink = _http(door)
    closes = _closes(monkeypatch, sink)
    _, _, release, stopper = _dead_in_a_held_wait(sink)
    start = time.monotonic()
    result = log_foundry.flush(timeout=1.0)
    took = time.monotonic() - start
    release.set()
    elapsed = stopper.finish()
    assert not result and result.reason == "retired", result
    assert took < 0.5, took
    assert elapsed <= _DEAD_CEILING, elapsed
    assert len(closes) == 1


def test_a_second_shutdown_during_the_wait_returns_within_its_own_budget() -> None:
    """FR-004 *A second shutdown()*: it loses the claim and returns within its 0.3 s."""
    door = _Door()
    worker, wake = _worker(_http(door))
    door.open_after(2.0)
    first = _Stopper(5.0)
    first.start()
    assert wake.entered.wait(10.0)
    second = _Stopper(0.3)
    second.start()
    assert second.finish() < 0.6
    first.finish()
    assert worker._delivered == _SPANS


_SIGNAL_CHILD = textwrap.dedent(
    """
    import os, signal, sys, threading, time, urllib.error
    sys.path.insert(0, {tests!r})
    import log_foundry
    from conftest import install_worker
    from log_foundry.sinks.http import HTTPSink
    from log_foundry.worker import Worker

    def opener(request, timeout=None):
        raise urllib.error.URLError("refused")

    class Wake(threading.Event):
        def wait(self, timeout=None):
            entered.set()
            return super().wait(timeout)

    entered = threading.Event()
    nested = []
    def handler(signum, frame):
        start = time.monotonic()
        log_foundry.shutdown(timeout=0.3)
        nested.append(time.monotonic() - start)
    signal.signal(signal.SIGTERM, handler)
    worker = Worker(HTTPSink("http://127.0.0.1:1/x", opener=opener, max_retries=0),
                    batch_size=1000, flush_interval=3600.0, max_retries=0)
    worker._exit_wake = Wake()
    install_worker(worker)
    for seq in range(50):
        worker.submit([{{"message": "m", "seq": seq}}])
    def kick():
        entered.wait(10.0)
        os.kill(os.getpid(), signal.SIGTERM)
    threading.Thread(target=kick, daemon=True).start()
    start = time.monotonic()
    log_foundry.shutdown(timeout=2.0)
    print(f"main={{time.monotonic() - start:.3f}} nested={{nested}}")
    """
)


def test_a_signal_handler_shutdown_during_the_wait_returns() -> None:
    """FR-004 *A signal handler*: its nested ``shutdown(timeout=0.3)`` returns; the main one ends.

    Run in a fresh interpreter under a watchdog, as ``tests/test_signal_handler_calls.py`` runs
    its rows, since the handler runs on the main thread inside the main call's join.
    """
    tests = os.path.dirname(os.path.abspath(__file__))
    done = subprocess.run(  # noqa: S603
        [sys.executable, "-c", _SIGNAL_CHILD.format(tests=tests)],
        capture_output=True,
        text=True,
        timeout=60,
        check=False,
    )
    assert done.returncode == 0, done.stderr
    found = re.search(r"main=([\d.]+) nested=\[([\d.e-]+)\]", done.stdout)
    assert found, (done.stdout, done.stderr)
    main, nested = float(found.group(1)), float(found.group(2))
    assert _DEAD_FLOOR <= main <= _DEAD_CEILING, done.stdout
    assert nested < 2.0, done.stdout


def test_a_child_forked_during_the_wait_neither_hangs_nor_waits() -> None:
    """FR-004 *A fork*: a child forked from the test thread during the wait shuts down in time.

    The parent's run then delivers on recovery. The in-round fork, from the drain thread itself,
    is FR-004's recorded trade and has no test.
    """
    door = _Door()
    worker, wake = _worker(_http(door))
    release = threading.Event()
    wake.hold = release
    door.open_after(1.0)
    stopper = _Stopper(5.0)
    stopper.start()
    assert wake.entered.wait(10.0)

    def work() -> str:
        start = time.monotonic()
        log_foundry.shutdown(timeout=1.0)
        return f"{time.monotonic() - start:.3f}"

    child = run_in_child(work, timeout=10)
    release.set()
    stopper.finish()
    assert os.WIFEXITED(child.status), child.status
    assert float(child.output) < 2.0, child.output
    assert worker._delivered == _SPANS


def test_no_lock_is_held_across_the_wait() -> None:
    """FR-004 *No lock held*: the three locks are free inside a past-budget wait of 2 s."""
    door = _Door(hint="2")
    worker, wake = _worker(_http(door))
    stopper = _Stopper(5.0)
    stopper.start()
    assert wake.entered.wait(10.0)
    taken: list[bool] = []
    for lock in (_lifecycle._state._lock, worker._lock, worker._queue.mutex):
        got = lock.acquire(timeout=0.5)
        taken.append(got)
        if got:
            lock.release()
    door.opens_at = time.monotonic()
    stopper.finish()
    assert taken == [True, True, True], taken


@pytest.fixture(autouse=True)
def _no_alarm() -> Any:
    """Keeps a stray ``SIGTERM`` handler from outliving a test."""
    previous = signal.getsignal(signal.SIGTERM)
    yield
    signal.signal(signal.SIGTERM, previous)
