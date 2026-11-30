"""SPEC-113 FR-001 — a full client queue is resent after a backoff, on Kafka and Pub/Sub.

Andrew's ruling Q6: a full client queue is transient. ``KafkaSink`` read a ``produce()`` raising
``BufferError`` beside a hand-off that worked as ``DROPPED``, counted in ``rejected`` and never
retried; ``GooglePubSubSink`` read ``FlowControlLimitError`` on a future as ``REJECTED``. Both are
now ``RETRYABLE`` in every round, with a ``LAST`` line, so the engine resends them and the line
appears only when no later round lands them. The client never sent such a message, so its resend
counts nothing in ``resent``. Each client here refuses by the event it is handed, never by call
number, so a test says which event is refused in which round. Serves invariants 2, 6 and 7.
"""

from __future__ import annotations

import json
from collections.abc import Callable
from typing import TYPE_CHECKING, Any

import pytest

import driver_standins as standins
from log_foundry.sinks.base import SinkLosses
from log_foundry.sinks.kafka import KafkaSink
from log_foundry.sinks.pubsub import GooglePubSubSink
from log_foundry.worker import Worker

if TYPE_CHECKING:
    import types

Refuse = Callable[[int, int], BaseException | None]
"""Given an event's ``i`` and the round it is offered in, the refusal, or ``None`` to accept."""

_THREE = [{"i": i} for i in range(3)]


@pytest.fixture(autouse=True)
def _no_wait(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr("log_foundry.sinks._retry.wait", lambda _delay, _stop=None: None)


@pytest.fixture
def pubsub(monkeypatch: pytest.MonkeyPatch) -> types.ModuleType:
    return standins.install(monkeypatch, standins.PUBSUB_PUBLISHER)


class _Producer:
    """A confluent-kafka-shaped producer refusing ``produce`` as ``refuse`` says, by event."""

    def __init__(self, refuse: Refuse) -> None:
        self.refuse = refuse
        self.offers: list[int] = []
        self.landed: list[int] = []
        self._seen: dict[int, int] = {}

    def produce(self, topic: str, value: Any = None, key: Any = None, callback: Any = None) -> None:
        i = json.loads(value)["i"]
        self._seen[i] = self._seen.get(i, 0) + 1
        self.offers.append(i)
        error = self.refuse(i, self._seen[i])
        if error is not None:
            raise error
        self.landed.append(i)
        callback(None, None)

    def poll(self, timeout: float = 0) -> int:
        return 0

    def flush(self, timeout: float | None = None) -> int:
        return 0


class _Future:
    """A settled Pub/Sub future: a message id, or the error it carries."""

    def __init__(self, error: BaseException | None) -> None:
        self._error = error

    def done(self) -> bool:
        return True

    def result(self, timeout: float | None = None) -> str:
        if self._error is not None:
            raise self._error
        return "message-id"


class _Publisher:
    """A Pub/Sub client whose refusal is raised by ``publish`` or set on its future, by event."""

    def __init__(self, refuse: Refuse, *, raised: bool) -> None:
        self.refuse = refuse
        self.raised = raised
        self.offers: list[int] = []
        self.landed: list[int] = []
        self._seen: dict[int, int] = {}

    def publish(self, topic: str, data: Any = None, **attrs: Any) -> _Future:
        i = json.loads(data)["i"]
        self._seen[i] = self._seen.get(i, 0) + 1
        self.offers.append(i)
        error = self.refuse(i, self._seen[i])
        if error is not None and self.raised:
            raise error
        if error is None:
            self.landed.append(i)
        return _Future(error)


def _kafka(refuse: Refuse) -> tuple[KafkaSink, _Producer]:
    producer = _Producer(refuse)
    return KafkaSink("logs", producer=producer), producer


def _pubsub(refuse: Refuse, *, raised: bool = False) -> tuple[GooglePubSubSink, _Publisher]:
    client = _Publisher(refuse, raised=raised)
    return GooglePubSubSink("projects/p/topics/t", client=client), client


def _worker_run(sink: Any) -> bool:
    """One batch of three through a real worker, four attempts; whether ``flush()`` was truthy."""
    worker = Worker(sink, batch_size=3, max_retries=3)
    try:
        worker.submit([dict(event) for event in _THREE])
        delivered = bool(worker.flush(timeout=30.0))
    finally:
        worker.stop()
    return delivered


def _lines(err: str) -> list[str]:
    return [line for line in err.splitlines() if line.startswith("log-foundry:")]


def test_a_full_queue_beside_a_hand_off_is_resent_and_lands(
    capsys: pytest.CaptureFixture[str],
) -> None:
    """AC1: event 1 refused for a full queue in round one, beside two produced, lands in round two."""
    sink, producer = _kafka(
        lambda i, n: BufferError("Local: Queue full") if i == 1 and n == 1 else None
    )
    delivered = _worker_run(sink)
    assert delivered
    assert producer.offers == [0, 1, 2, 1], "the refused message alone is offered again"
    assert sorted(producer.landed) == [0, 1, 2]
    assert sink.rejected == 0
    assert sink.losses() == SinkLosses(dropped=0, failed=0)
    assert _lines(capsys.readouterr().err) == []


@pytest.mark.parametrize("raised", [False, True], ids=["on-the-future", "raised-by-publish"])
def test_a_flow_control_refusal_is_resent_and_lands(
    raised: bool, pubsub: types.ModuleType, capsys: pytest.CaptureFixture[str]
) -> None:
    """AC2: a ``FlowControlLimitError`` on a future, or raised by ``publish()``, is resent."""
    full = pubsub.FlowControlLimitError
    sink, client = _pubsub(lambda i, n: full("full") if i == 1 and n == 1 else None, raised=raised)
    delivered = _worker_run(sink)
    assert delivered
    assert client.offers == [0, 1, 2, 1]
    assert sorted(client.landed) == [0, 1, 2]
    assert sink.losses() == SinkLosses(dropped=0, failed=0)
    err = capsys.readouterr().err
    assert "publish refused" not in err
    assert _lines(err) == []


def test_a_full_queue_beside_a_hand_off_in_every_round_is_one_failed_message(
    capsys: pytest.CaptureFixture[str],
) -> None:
    """AC3: refused beside produced messages in round one, then alone, is counted once in failed.

    Round one takes the mixed branch (two produced, one refused) and rounds two to four the
    all-refused one, so this holds that the two branches' ``LAST`` lines describe one loss once.
    """
    sink, producer = _kafka(lambda i, _n: BufferError("Local: Queue full") if i == 1 else None)
    delivered = _worker_run(sink)
    assert delivered, "two of three landed, so the run settled"
    assert producer.offers == [0, 1, 2, 1, 1, 1]
    assert sink.rejected == 0
    assert sink.losses() == SinkLosses(dropped=0, failed=1)
    assert _lines(capsys.readouterr().err) == [
        "log-foundry: lost 1 message(s); KafkaSink produce, 4 attempt(s), BufferError"
    ]


def test_a_flow_control_future_beside_a_publish_in_every_round_is_one_failed_event(
    pubsub: types.ModuleType, capsys: pytest.CaptureFixture[str]
) -> None:
    """AC3 on Pub/Sub's real form: the future carries ``FlowControlLimitError`` in every round."""
    full = pubsub.FlowControlLimitError
    sink, client = _pubsub(lambda i, _n: full("full") if i == 1 else None)
    delivered = _worker_run(sink)
    assert delivered
    assert client.offers == [0, 1, 2, 1, 1, 1]
    assert sink.rejected == 0
    assert sink.losses() == SinkLosses(dropped=0, failed=1)
    assert _lines(capsys.readouterr().err) == [
        "log-foundry: lost 1 event(s); GooglePubSubSink publish, 4 attempt(s), FlowControlLimitError"
    ]


def test_a_batch_of_full_queue_refusals_alone_fails_the_run_on_kafka(
    capsys: pytest.CaptureFixture[str],
) -> None:
    """AC3: nothing but full-queue refusals in every round fails as a run, ``flush()`` false.

    The sink's one line names the refusal's type; the second is the worker's, for the batch it
    abandoned, which any failed run writes.
    """
    sink, _ = _kafka(lambda _i, _n: BufferError("Local: Queue full"))
    delivered = _worker_run(sink)
    assert not delivered
    assert sink.rejected == 0
    assert sink.losses() == SinkLosses(dropped=0, failed=3)
    assert _lines(capsys.readouterr().err) == [
        "log-foundry: lost 3 message(s); KafkaSink produce, 4 attempt(s), BufferError",
        "log-foundry: lost 3 event(s); batch abandoned after 4 emit attempts",
    ]


def test_a_batch_of_flow_control_futures_alone_fails_the_run_on_pubsub(
    pubsub: types.ModuleType, capsys: pytest.CaptureFixture[str]
) -> None:
    """AC3: every future carrying ``FlowControlLimitError`` in every round fails the run."""
    full = pubsub.FlowControlLimitError
    sink, client = _pubsub(lambda _i, _n: full("full"))
    delivered = _worker_run(sink)
    assert not delivered
    assert client.offers == [0, 1, 2] * 4
    assert sink.losses() == SinkLosses(dropped=0, failed=3)
    assert _lines(capsys.readouterr().err) == [
        "log-foundry: lost 3 event(s); GooglePubSubSink publish, 4 attempt(s), FlowControlLimitError",
        "log-foundry: lost 3 event(s); batch abandoned after 4 emit attempts",
    ]


@pytest.mark.parametrize("name", ["kafka", "pubsub-future", "pubsub-raised"])
def test_a_full_queue_resend_counts_nothing_in_resent(
    name: str, pubsub: types.ModuleType, capsys: pytest.CaptureFixture[str]
) -> None:
    """AC4: the client never sent the message, so its resend is not a possible duplicate."""
    if name == "kafka":
        sink: Any
        sink, _ = _kafka(lambda i, n: BufferError("full") if i == 0 and n <= 2 else None)
    else:
        full = pubsub.FlowControlLimitError
        refuse: Refuse = lambda i, n: full("full") if i == 0 and n <= 2 else None  # noqa: E731
        sink, _ = _pubsub(refuse, raised=name == "pubsub-raised")
    delivered = _worker_run(sink)
    assert delivered
    assert sink.losses().resent == 0
    assert sink.log_foundry_counters.resent_events == 0
    assert "may be duplicated" not in capsys.readouterr().err
