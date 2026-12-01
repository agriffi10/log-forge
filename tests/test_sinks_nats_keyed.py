"""SPEC-114 FR-002 — a keyed JetStream publish that may have landed is resent, marked and counted.

Each JetStream publish of an event whose ``log_id`` is an exact, non-empty ``str`` carries it as
``Nats-Msg-Id`` (FR-001), so the server discards a second copy, and a publish that timed out or was
abandoned is resent by the engine's later rounds and counted in ``losses().resent`` rather than
lost or silently duplicated. The doubles here are injected JetStream clients scripted per event and
attempt, which model the server's de-duplication on the header. Every expected value is a literal
from SPEC-114's text, never derived from the production expression. Serves invariants 2, 6 and 7.
"""

from __future__ import annotations

import asyncio
import contextlib
import io
import json
import re
import time
from collections import Counter
from typing import Any

import pytest

import log_foundry
from conftest import install_worker
from log_foundry.sinks import _engine
from log_foundry.sinks.nats import NATSSink
from log_foundry.worker import Worker
from nats_engine_matrix_harness import CASES, run_case

try:
    from nats.errors import TimeoutError as AckTimeout
except ImportError:  # the gating leg runs without the `nats` extra
    AckTimeout = type(  # type: ignore[misc]
        "TimeoutError",
        (TimeoutError,),
        {"__doc__": "A stand-in for ``nats.errors.TimeoutError``, named as the driver's is."},
    )


class MaxPayloadError(Exception):
    """A stand-in for the driver's ``MaxPayloadError``: a raise that may have reached the server."""


LINE_PREFIX = "log-foundry:"
RESENT_LINE = re.compile(r"^log-foundry: resent (\d+) event\(s\)")


def _key(i: int) -> str:
    return f"{i:032x}"


def _keyed(n: int) -> list[dict[str, object]]:
    return [{"n": i, "log_id": _key(i)} for i in range(n)]


class _KeyedJetStream:
    def __init__(self, client: KeyedClient) -> None:
        self.client = client

    async def publish(
        self,
        subject: str,
        payload: bytes,
        *,
        timeout: float | None = None,  # noqa: ASYNC109
        headers: dict[str, str] | None = None,
    ) -> None:
        await self.client.publish_one(payload, headers, subject)


class KeyedClient:
    """An injected JetStream client whose publishes follow a script per event and attempt.

    Steps: ``"ok"``; ``"timeout"`` (an ack wait the driver expired, raised after the message was
    stored, as M2 measured); ``"maxpayload"`` and ``"refused"`` (a ``MaxPayloadError`` stand-in
    and ``ConnectionRefusedError``, neither stored); ``"hold"`` (never returns until
    :meth:`release`, then stores); ``"stall:<budgets>"`` (sleeps that many budgets, then stores).
    An attempt past an event's list is ``"ok"``. A message stored twice under one ``Nats-Msg-Id``
    is acknowledged and not kept, as the server's de-duplication does: per stream, whatever the
    subject, so one client shared by two sinks is one stream.

    Attributes:
      log: ``(event, "start" | "end", time.monotonic())`` for every publish.
      stored: The event numbers the stream holds, once each.
      by_subject: The event numbers the stream holds, by the subject each was published to.
      duplicates: Copies the stream discarded on their ``Nats-Msg-Id``.
      headers: The ``headers`` argument of every publish, in order.
    """

    def __init__(self, plan: dict[int, list[str]], budget: float) -> None:
        self.plan = plan
        self.budget = budget
        self.attempts: Counter[int] = Counter()
        self.log: list[tuple[int, str, float]] = []
        self.stored: list[int] = []
        self.ids: set[str] = set()
        self.duplicates = 0
        self.by_subject: dict[str, list[int]] = {}
        self.headers: list[dict[str, str] | None] = []
        self.gate: asyncio.Event | None = None
        self.loop: asyncio.AbstractEventLoop | None = None
        self.is_connected = True

    def jetstream(self) -> _KeyedJetStream:
        return _KeyedJetStream(self)

    def _store(self, n: int, headers: dict[str, str] | None, subject: str = "") -> None:
        msg_id = None if headers is None else headers.get("Nats-Msg-Id")
        if msg_id is not None and msg_id in self.ids:
            self.duplicates += 1
            return
        if msg_id is not None:
            self.ids.add(msg_id)
        self.stored.append(n)
        self.by_subject.setdefault(subject, []).append(n)

    async def publish_one(
        self, payload: bytes, headers: dict[str, str] | None, subject: str = ""
    ) -> None:
        n = json.loads(payload)["n"]
        self.headers.append(headers)
        steps = self.plan.get(n, [])
        attempt = self.attempts[n]
        self.attempts[n] += 1
        step = steps[attempt] if attempt < len(steps) else "ok"
        self.log.append((n, "start", time.monotonic()))
        try:
            if step == "timeout":
                self._store(n, headers, subject)
                raise AckTimeout("ack wait expired")
            if step == "maxpayload":
                raise MaxPayloadError("maximum payload exceeded")
            if step == "refused":
                raise ConnectionRefusedError("refused")
            if step == "hold":
                self.loop = asyncio.get_running_loop()
                self.gate = self.gate or asyncio.Event()
                await self.gate.wait()
            elif step.startswith("stall:"):
                await asyncio.sleep(float(step.split(":", 1)[1]) * self.budget)
            else:
                await asyncio.sleep(0.001)
            self._store(n, headers, subject)
        finally:
            self.log.append((n, "end", time.monotonic()))

    def release(self) -> None:
        if self.gate is not None and self.loop is not None and not self.loop.is_closed():
            self.loop.call_soon_threadsafe(self.gate.set)

    def starts_inside(self, n: int) -> list[tuple[int, float]]:
        """Publishes that started while event ``n``'s first publish was in flight."""
        start = next(t for e, kind, t in self.log if e == n and kind == "start")
        ends = [t for e, kind, t in self.log if e == n and kind == "end"]
        end = ends[0] if ends else float("inf")
        return [(e, t) for e, kind, t in self.log if kind == "start" and start < t < end]

    async def flush(self, timeout: float | None = None) -> None:  # noqa: ASYNC109
        return None

    async def close(self) -> None:
        return None


def _lines(text: str) -> list[str]:
    return [line for line in text.splitlines() if line.startswith(LINE_PREFIX)]


def _resent_lines(lines: list[str]) -> list[int]:
    return [int(m.group(1)) for line in lines if (m := RESENT_LINE.match(line))]


def _worker_run(
    client: KeyedClient, batch: list[dict[str, object]], *, max_retries: int = 3
) -> tuple[NATSSink, int, list[str], int]:
    """One batch through ``Worker(sink, max_retries)._emit``.

    Returns:
      The sink, ``failed_batches``, the ``log-foundry:`` lines and the rounds the sink ran.
    """
    sink = NATSSink("logs", client=client, jetstream=True, publish_timeout=client.budget)
    calls = [0]
    original = sink._round

    def counted(events: list[dict[str, object]]) -> Any:
        calls[0] += 1
        return original(events)

    sink._round = counted  # type: ignore[method-assign]
    stderr = io.StringIO()
    try:
        with contextlib.redirect_stderr(stderr):
            worker = Worker(sink, max_retries=max_retries)
            try:
                worker._emit([batch])
                failed_batches = worker.health().failed_batches
            finally:
                worker.stop()
    finally:
        client.release()
        with contextlib.redirect_stderr(io.StringIO()), contextlib.suppress(Exception):
            sink.close()
    return sink, failed_batches, _lines(stderr.getvalue()), calls[0]


def test_a_timed_out_publish_beside_landed_ones_is_resent_and_counted_once() -> None:
    """AC1: B's ack wait expires beside A and C, which landed; the next round resends B."""
    client = KeyedClient({1: ["timeout"]}, budget=1.0)
    sink, failed_batches, lines, calls = _worker_run(client, _keyed(3))

    assert sorted(client.stored) == [0, 1, 2], "every event is held once"
    assert client.duplicates == 1, "B's resend was the server's to discard"
    assert sink.losses().resent == 1
    assert sink.losses().failed == 0
    assert _resent_lines(lines) == [1]
    assert not [line for line in lines if "NATSSink publish" in line], lines
    assert (failed_batches, calls) == (0, 2)


def test_an_abandoned_keyed_publish_is_resent_after_it_finishes_and_never_overtaken() -> None:
    """AC2: B outlives the round's budget and is abandoned beside A, which landed.

    It finishes 1.5 budgets after it began, inside the window the next round waits out, and only
    then does that round resend it; no publish starts while it is in flight.
    """
    client = KeyedClient({1: ["stall:1.5"]}, budget=0.4)
    sink, failed_batches, lines, _calls = _worker_run(client, _keyed(2))

    assert client.starts_inside(1) == [], "a publish started while the abandoned one was pending"
    assert sorted(client.stored) == [0, 1]
    assert sink.losses().resent == 1
    assert sink.losses().failed == 0
    assert _resent_lines(lines) == [1]
    assert not [line for line in lines if "JetStream publish abandoned" in line], lines
    assert failed_batches == 0


def test_a_call_half_a_window_after_an_abandonment_publishes_nothing_while_it_is_pending(
    capsys: pytest.CaptureFixture[str],
) -> None:
    """Plan-review ruling 2 (G2): two direct calls, the second half a window after the abandonment.

    The first ``deliver`` abandons X at its deadline. The second is made 0.5 budget later, with X
    still pending when the window ends, so it must wait on the loop and then refuse: no publish
    starts while X is in flight. Without the re-read after the wait, the second call would publish
    its own events, and the keyed resend's ordering would break with nothing in a counter to show
    it, since the server would discard a duplicate.
    """
    budget = 0.4
    client = KeyedClient({0: ["hold"]}, budget=budget)
    sink = NATSSink("logs", client=client, jetstream=True, publish_timeout=budget)
    try:
        sink.deliver(_keyed(1))
        threading_wait(0.5 * budget)
        verdict = sink.deliver([{"n": 1, "log_id": _key(1)}])
    finally:
        client.release()
        with contextlib.suppress(Exception):
            sink.close()
    capsys.readouterr()

    assert [o.name for o in verdict.outcomes] == ["RETRYABLE"]
    assert client.starts_inside(0) == [], "a publish started while the abandoned one was pending"
    assert [e for e, kind, _ in client.log if kind == "start"] == [0]


def threading_wait(seconds: float) -> None:
    """Sleeps on an event nobody sets, as the suite's other waits do."""
    import threading

    threading.Event().wait(seconds)


def test_the_worked_example_counts_three_failures_and_three_resends() -> None:
    """AC3: ``[A, B]``, B timing out in all four rounds of the worker's default budget."""
    client = KeyedClient({1: ["timeout"] * 4}, budget=1.0)
    sink, failed_batches, lines, calls = _worker_run(client, _keyed(2))

    assert calls == 4
    assert sink.losses().failed == 3
    timeouts = [line for line in lines if line.endswith("NATSSink publish, TimeoutError")]
    assert timeouts == ["log-foundry: lost 1 event(s); NATSSink publish, TimeoutError"] * 3, lines
    assert sink.losses().resent == 3
    assert _resent_lines(lines) == [3]
    assert failed_batches == 0


def test_a_keyed_batch_whose_only_publish_was_abandoned_fails_on_the_worker_path(
    capsys: pytest.CaptureFixture[str],
) -> None:
    """AC4, the worker row of FR-002's table: ``[X]`` abandoned, the stall outlasting every round.

    Round 1 abandons X; round 2 waits for it until its window ends and is refused with the latch's
    error; rounds 3 and 4 are refused at once. The run fails: ``failed`` 0, ``resent`` 1 with its
    line, ``failed_batches`` 1, ``batch_lost`` 1, the worker's line, and a falsy ``flush()``.
    The lines are asserted whole: no sink line names X, and the last one is ``flush()``'s own,
    the sink's buffer flush refused by the latch, which is aged by then.
    """
    budget = 0.2
    client = KeyedClient({0: ["hold"]}, budget=budget)
    sink = NATSSink("logs", client=client, jetstream=True, publish_timeout=budget)
    worker = Worker(sink, batch_size=1, flush_interval=0.05)
    install_worker(worker)
    try:
        worker.submit([{"n": 0, "log_id": _key(0)}])
        flushed = log_foundry.flush(timeout=10)
        health = log_foundry.health()
    finally:
        client.release()
        log_foundry.shutdown(timeout=5)
    lines = _lines(capsys.readouterr().err)

    assert sink.losses().failed == 0
    assert sink.losses().resent == 1
    assert lines == [
        RESENT_ONE,
        "log-foundry: lost 1 event(s); batch abandoned after 4 emit attempts",
        (
            "log-foundry: absorbed a failure while flushing the sink's own buffer "
            "(SinkDeliveryError); its client still holds events"
        ),
    ], lines
    assert health.failed_batches == 1
    assert health.events.batch_lost == 1
    assert not flushed, flushed


RESENT_ONE = (
    "log-foundry: resent 1 event(s) a lost reply may have landed; they may be duplicated; NATSSink"
)


@pytest.mark.parametrize(
    "plan",
    [{0: ["hold"]}, {0: ["timeout"], 1: ["hold"]}],
    ids=["abandoned-then-unattempted", "timed-out-then-abandoned"],
)
def test_a_failed_run_ending_on_a_round_that_published_names_its_batch_once(
    plan: dict[int, list[str]],
) -> None:
    """SPEC-114 FR-002: a round whose only publish was abandoned can end a failed run.

    ``Worker(sink, max_retries=0)`` makes one round of a keyed ``[X, Y, Z]``. In the first shape X
    is abandoned and Y and Z are left unattempted; in the second X's ack wait expires and Y is
    abandoned. Either way the round published something but accepted nothing, so every event is
    ``RETRYABLE`` and the run fails on that round, and the worker's ``batch abandoned`` line names
    all three. The sink's lines for those events (the unattempted remainder's ``publish_timeout``,
    the timed-out publish's ``NATSSink publish, TimeoutError`` and the abandoned publish's
    ``JetStream publish abandoned``) are ``SETTLED_LAST``, written only when a run settles on their
    round, so none of them names the batch a second time. ``LAST`` would write each.
    """
    budget = 0.2
    client = KeyedClient(plan, budget=budget)
    sink = NATSSink("logs", client=client, jetstream=True, publish_timeout=budget)
    stderr = io.StringIO()
    try:
        with contextlib.redirect_stderr(stderr):
            worker = Worker(sink, max_retries=0)
            try:
                worker._emit([_keyed(3)])
                failed_batches = worker.health().failed_batches
            finally:
                worker.stop()
    finally:
        client.release()
        with contextlib.suppress(Exception):
            sink.close()

    assert failed_batches == 1
    assert _lines(stderr.getvalue()) == [
        "log-foundry: lost 3 event(s); batch abandoned after 1 emit attempts"
    ]


@pytest.mark.parametrize(
    ("step", "marked"),
    [("maxpayload", True), ("refused", False)],
    ids=["max-payload", "connection-refused"],
)
def test_a_raise_in_a_round_that_published_nothing_is_marked_unless_it_never_left(
    step: str, marked: bool
) -> None:
    """AC5: a lone keyed publish raises in round 1 and lands in round 2.

    A ``MaxPayloadError`` stand-in may have reached the server, so its next offer is counted in
    ``resent``; ``ConnectionRefusedError`` shows the request never left, so it is not.
    """
    client = KeyedClient({0: [step]}, budget=1.0)
    sink, _failed_batches, lines, calls = _worker_run(client, _keyed(1))

    assert calls == 2
    assert client.stored == [0]
    assert sink.losses().resent == (1 if marked else 0)
    assert _resent_lines(lines) == ([1] if marked else [])


def test_an_unencodable_keyed_event_is_not_marked() -> None:
    """AC5: a payload that cannot be encoded never reached the driver, so it is never marked."""
    client = KeyedClient({}, budget=1.0)
    sink, failed_batches, lines, calls = _worker_run(
        client, [{"n": 0, "log_id": _key(0), "blob": b"\x00raw"}], max_retries=2
    )

    assert calls == 3
    assert sink.losses().resent == 0
    assert _resent_lines(lines) == []
    assert failed_batches == 1


def test_a_non_timeout_raise_beside_a_landed_publish_is_rejected_unmarked() -> None:
    """AC6: B raises ``MaxPayloadError`` beside A, which landed; B is ``REJECTED``, never resent."""
    client = KeyedClient({1: ["maxpayload"]}, budget=1.0)
    sink, failed_batches, lines, calls = _worker_run(client, _keyed(2))

    assert calls == 1
    assert client.stored == [0]
    assert sink.losses().failed == 1
    assert sink.losses().resent == 0
    assert lines == ["log-foundry: lost 1 event(s); NATSSink publish, MaxPayloadError"]
    assert failed_batches == 0


def test_natssink_is_not_idempotent_and_its_run_resends_no_unknown() -> None:
    """AC7: the sink declares no ``log_foundry_idempotent``, and its run resends no ``UNKNOWN``."""
    client = KeyedClient({}, budget=1.0)
    sink = NATSSink("logs", client=client, jetstream=True, publish_timeout=1.0)
    seen: list[bool] = []
    original = sink._round

    def watched(batch: list[dict[str, object]]) -> Any:
        seen.append(_engine.run_context().resends_unknown(sink))
        return original(batch)

    sink._round = watched  # type: ignore[method-assign]
    try:
        _engine.run_delivery(sink, _keyed(1), worker_retries=0, stop=None)
    finally:
        sink.close()

    assert "log_foundry_idempotent" not in vars(NATSSink)
    assert "log_foundry_idempotent" not in vars(sink)
    assert seen == [False]


# --- the hostile exception class (D2: no other test covers a NATS driver-error read) -----------

_TRAPPED: list[str] = []
_ARMED = [False]


def _trap(name: str) -> None:
    if _ARMED[0]:
        _TRAPPED.append(name)
        raise RuntimeError(f"trap {name} ran")


class _HostileMeta(type):
    @property
    def __name__(cls) -> str:  # type: ignore[override]
        _trap("metaclass __name__")
        return "Renamed"


class HostileTimeout(TimeoutError, metaclass=_HostileMeta):
    """A driver ack timeout whose class and instance plant code where a read could reach it."""

    @property  # type: ignore[misc]
    def __class__(self) -> type:  # type: ignore[override]
        _trap("instance __class__")
        return TimeoutError

    def __str__(self) -> str:
        _trap("instance __str__")
        return "hostile"

    @property  # type: ignore[override]
    def args(self) -> tuple[object, ...]:
        _trap("instance args")
        return ()


class _HostileJetStream:
    def __init__(self, client: HostileClient) -> None:
        self.client = client

    async def publish(
        self,
        subject: str,
        payload: bytes,
        *,
        timeout: float | None = None,  # noqa: ASYNC109
        headers: dict[str, str] | None = None,
    ) -> None:
        self.client.calls += 1
        if json.loads(payload)["n"] == 1 and self.client.calls <= 2:
            raise HostileTimeout()


class HostileClient:
    def __init__(self) -> None:
        self.calls = 0
        self.is_connected = True

    def jetstream(self) -> _HostileJetStream:
        return _HostileJetStream(self)

    async def close(self) -> None:
        return None


def test_a_hostile_driver_exception_runs_none_of_its_code() -> None:
    """D2: a timeout whose metaclass ``__name__`` and instance ``__class__``, ``__str__`` and
    ``args`` each run code is classified, marked, resent and named with none of them running.

    The plan review's planted mutant, a fate named from ``type(err).__name__``, runs the
    metaclass's property and fails here (recorded in the build's mutation table).
    """
    client = HostileClient()
    sink = NATSSink("logs", client=client, jetstream=True, publish_timeout=1.0)
    stderr = io.StringIO()
    _TRAPPED.clear()
    _ARMED[0] = True
    try:
        with contextlib.redirect_stderr(stderr):
            delivery = _engine.run_delivery(sink, _keyed(2), worker_retries=1, stop=None)
    finally:
        _ARMED[0] = False
        sink.close()

    assert _TRAPPED == []
    assert delivery is not None and delivery.accepted == 2
    assert sink.losses().resent == 1
    assert _resent_lines(_lines(stderr.getvalue())) == [1]


# --- the keyed run of the engine matrix's JetStream cases -------------------------------------

REFUSED_TWO = (
    "log-foundry: lost 2 event(s); refused by NATSSink after others landed, SinkDeliveryError"
)
REFUSED_ONE = (
    "log-foundry: lost 1 event(s); refused by NATSSink after others landed, SinkDeliveryError"
)
ABANDONED_ONE = "log-foundry: lost 1 event(s); NATSSink unconfirmed, JetStream publish abandoned"

ADDED_RESENT: dict[str, int] = {
    "every-ack-wait-expiring": 6,
    "every-publish-raising": 6,
    "raise-after-the-deadline": 2,
    "an-abandoned-publish": 1,
}
"""The ``resent`` each case gains when keyed, from FR-002's table, the measured D1 correction
included: ``raise-after-the-deadline`` re-offers its one raised event in rounds 2 and 3, and the
spec's table said 1 (corrected in the completion ritual). Every other JetStream case gains none."""

JS_CASES = sorted(name for name in CASES if "-js-" in name)


@pytest.mark.parametrize("name", JS_CASES)
def test_a_keyed_case_departs_from_its_unkeyed_run_only_as_the_table_says(name: str) -> None:
    """AC10: each JetStream case of the matrix, keyed, on the worker path, against its unkeyed one."""
    case = CASES[name]
    plain = run_case(case, "worker")
    keyed = run_case(case, "worker", keyed=True)

    headers = keyed.pop("headers")
    resent = keyed.pop("resent")
    assert all(
        isinstance(h, dict)
        and set(h) == {"Nats-Msg-Id"}
        and re.fullmatch(r"logs:[0-9a-f]{32}", h["Nats-Msg-Id"])
        for h in headers
    ), headers
    family = next((key for key in ADDED_RESENT if name.startswith(key + "-")), None)
    added = 0 if family is None else ADDED_RESENT[family]
    assert resent == added
    lines = keyed.pop("lines")
    expected_lines = list(plain.pop("lines"))
    if family == "an-abandoned-publish":
        assert expected_lines == [REFUSED_ONE, ABANDONED_ONE], expected_lines
        expected_lines = [REFUSED_TWO]
    assert [line for line in lines if not RESENT_LINE.match(line)] == expected_lines
    assert _resent_lines(lines) == ([added] if added else [])
    assert keyed == plain


# --- Andrew's amendment to ruling Q9: a fan-out to two subjects of one stream keeps both -------


def test_a_fan_out_to_two_subjects_of_one_stream_keeps_every_event_on_both() -> None:
    """SPEC-114 FR-001, Andrew's amendment of 2026-11-30: the key is ``<subject>:<log_id>``.

    JetStream de-duplicates per stream, not per subject. Two JetStream ``NATSSink``s on two
    subjects of one stream, under ``MultiSink``, share one double that de-duplicates per stream on
    the whole ``Nats-Msg-Id``, as the server does. Each subject must hold every event, with
    nothing lost and nothing resent. With the bare ``log_id`` as the key, the second sink's copy
    of each event was discarded as a duplicate while both sinks counted it delivered.
    """
    from log_foundry.sinks.multi import MultiSink

    client = KeyedClient({}, budget=1.0)
    first = NATSSink("logs.all", client=client, jetstream=True, publish_timeout=1.0)
    second = NATSSink("logs.errors", client=client, jetstream=True, publish_timeout=1.0)
    multi = MultiSink(first, second)
    stderr = io.StringIO()
    try:
        with contextlib.redirect_stderr(stderr):
            multi.emit(_keyed(5))
    finally:
        first.close()
        second.close()

    assert client.by_subject == {"logs.all": [0, 1, 2, 3, 4], "logs.errors": [0, 1, 2, 3, 4]}
    assert client.duplicates == 0
    assert (first.losses().failed, second.losses().failed) == (0, 0)
    assert (first.losses().resent, second.losses().resent) == (0, 0)
    assert multi.failed == 0
    assert _lines(stderr.getvalue()) == []
