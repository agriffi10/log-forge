"""SPEC-041 FR-001 — RabbitMQSink against a real broker.

The queue is declared before the sink publishes, and that is not setup noise. `RabbitMQSink`
publishes to the default exchange with a routing key and declares nothing itself, so AMQP
silently discards a message routed to a queue that does not exist -- a test that skipped the
declaration would pass while delivering nothing.
"""

from __future__ import annotations

import contextlib
import json
import threading
import uuid
from typing import TYPE_CHECKING

import pika
import pytest

from log_foundry.sinks.base import SinkDeliveryError
from log_foundry.sinks.rabbitmq import RabbitMQSink
from test_fork_lifecycle import run_in_child

if TYPE_CHECKING:
    from integration.conftest import Endpoint


def test_a_batch_lands_on_the_declared_queue(services_are_up: dict[str, Endpoint]) -> None:
    url = f"amqp://guest:guest@{services_are_up['rabbitmq'].url_host}/"
    queue = f"lf-{uuid.uuid4().hex[:8]}"

    connection = pika.BlockingConnection(pika.URLParameters(url))
    connection.channel().queue_declare(queue=queue, durable=True)
    connection.close()

    sink = RabbitMQSink(exchange="", routing_key=queue, url=url)
    sink.emit([{"n": 1}, {"n": 2}, {"n": 3}])
    sink.close()

    connection = pika.BlockingConnection(pika.URLParameters(url))
    channel = connection.channel()
    bodies = []
    for _ in range(3):
        _, _, body = channel.basic_get(queue=queue, auto_ack=True)
        if body is not None:
            bodies.append(json.loads(body))
    channel.queue_delete(queue=queue)
    connection.close()

    assert [message["n"] for message in bodies] == [1, 2, 3]


def test_a_confirmed_sink_delivers_a_batch(services_are_up: dict[str, Endpoint]) -> None:
    """SPEC-093 FR-004: with publisher confirms on, every publish the broker acked lands."""
    url = f"amqp://guest:guest@{services_are_up['rabbitmq'].url_host}/"
    queue = f"lf-{uuid.uuid4().hex[:8]}"

    connection = pika.BlockingConnection(pika.URLParameters(url))
    connection.channel().queue_declare(queue=queue, durable=True)
    connection.close()

    sink = RabbitMQSink(exchange="", routing_key=queue, url=url, confirm=True)
    sink.emit([{"n": 1}, {"n": 2}, {"n": 3}])
    assert sink.losses().failed == 0
    sink.close()

    connection = pika.BlockingConnection(pika.URLParameters(url))
    channel = connection.channel()
    bodies = []
    for _ in range(3):
        _, _, body = channel.basic_get(queue=queue, auto_ack=True)
        if body is not None:
            bodies.append(json.loads(body))
    channel.queue_delete(queue=queue)
    connection.close()

    assert [message["n"] for message in bodies] == [1, 2, 3]


@pytest.mark.parametrize("confirm", [False, True], ids=["confirm-off", "confirm-on"])
def test_a_borrowed_connection_outlives_the_sink_that_published_on_it(
    services_are_up: dict[str, Endpoint], confirm: bool
) -> None:
    """SPEC-107 FR-003: ``close()`` ends the sink's channel and leaves the caller's connection.

    The batch is read back on the same connection after the close, which is what an application
    sharing its connection with the sink does next, and what a closed connection cannot do.
    """
    url = f"amqp://guest:guest@{services_are_up['rabbitmq'].url_host}/"
    queue = f"lf-{uuid.uuid4().hex[:8]}"

    connection = pika.BlockingConnection(pika.URLParameters(url))
    connection.channel().queue_declare(queue=queue, durable=True)
    connection.close()

    borrowed = pika.BlockingConnection(pika.URLParameters(url))
    try:
        sink = RabbitMQSink(exchange="", routing_key=queue, connection=borrowed, confirm=confirm)
        sink.emit([{"n": 1}, {"n": 2}, {"n": 3}])
        used = sink._channel
        assert used is not None, "the sink opened a channel, or its close proves nothing"
        sink.close()

        assert borrowed.is_open is True, "close() closed a connection the caller passed in"
        assert used.is_closed is True

        reader = borrowed.channel()
        bodies = []
        for _ in range(3):
            _, _, body = reader.basic_get(queue=queue, auto_ack=True)
            if body is not None:
                bodies.append(json.loads(body))
        reader.queue_delete(queue=queue)
    finally:
        if borrowed.is_open:
            borrowed.close()

    assert [message["n"] for message in bodies] == [1, 2, 3]


def test_an_unroutable_confirmed_publish_is_rejected_and_counted(
    services_are_up: dict[str, Endpoint], capfd: pytest.CaptureFixture[str]
) -> None:
    """SPEC-093 FR-004: ``mandatory`` makes a publish no queue takes ``REJECTED``, counted.

    The default exchange routes by queue name and no queue has this one, so the broker returns the
    message and then acks it, and pika raises ``UnroutableError``. Without ``mandatory`` the broker
    drops it in silence and the sink reads it as delivered, which this test's re-plant shows.
    """
    url = f"amqp://guest:guest@{services_are_up['rabbitmq'].url_host}/"
    routing_key = f"lf-nowhere-{uuid.uuid4().hex[:8]}"
    sink = RabbitMQSink(exchange="", routing_key=routing_key, url=url, confirm=True)
    capfd.readouterr()
    with pytest.raises(SinkDeliveryError):
        sink.emit([{"n": 1}])
    sink.close()
    assert sink.losses().failed == 1
    lines = [line for line in capfd.readouterr().err.splitlines() if "lost" in line]
    assert any("RabbitMQSink, 1 attempt(s), UnroutableError" in line for line in lines), lines


@pytest.mark.parametrize("mode", ["owned", "borrowed"])
def test_a_forked_childs_close_leaves_the_parents_channel_publishing(
    services_are_up: dict[str, Endpoint], mode: str
) -> None:
    """SPEC-118 FR-003: a child's ``close()`` of an inherited sink sends nothing to the broker.

    One ``emit`` in the parent, then a fork; the child calls ``close()`` twice and leaves through
    ``os._exit`` under ``run_in_child``'s bound. On Linux at ``a92095fc`` the child's close ended
    the parent's channel on the broker: with a borrowed connection the parent's next unconfirmed
    publish was lost uncounted and the broker closed the caller's connection, and with an owned
    one the parent's next ``emit`` hung (M4). macOS showed no harm in the same runs, so this test
    reddens only on Linux.

    The parent's next ``emit`` runs on a daemon thread joined under 10 s, so the old code fails
    the test rather than hanging the job. A join that expires fails at once without closing the
    sink: the stuck thread holds the sink's guard lock, so a ``close()`` would hang too.
    """
    url = f"amqp://guest:guest@{services_are_up['rabbitmq'].url_host}/"
    queue = f"lf-{uuid.uuid4().hex[:8]}"
    setup = pika.BlockingConnection(pika.URLParameters(url))
    setup.channel().queue_declare(queue=queue, durable=True)
    setup.close()

    borrowed = pika.BlockingConnection(pika.URLParameters(url)) if mode == "borrowed" else None
    sink = (
        RabbitMQSink(exchange="", routing_key=queue, url=url)
        if borrowed is None
        else RabbitMQSink(exchange="", routing_key=queue, connection=borrowed)
    )
    sink.emit([{"n": 1}])

    def work() -> str:
        sink.close()
        sink.close()
        return "closed"

    child = run_in_child(work, timeout=10)
    assert child.status == 0 and child.output == "closed", child.output

    after = threading.Thread(target=sink.emit, args=([{"n": 2}],), daemon=True)
    after.start()
    after.join(10)
    if after.is_alive():
        pytest.fail("the parent's emit after the child's close was still blocked after 10 s")
    losses = sink.losses()
    sink.close()
    if borrowed is not None:
        assert borrowed.is_open, "the broker closed the caller's connection"
        borrowed.close()

    reader = pika.BlockingConnection(pika.URLParameters(url))
    channel = reader.channel()
    bodies = []
    for _ in range(3):
        _, _, body = channel.basic_get(queue=queue, auto_ack=True)
        if body is not None:
            bodies.append(json.loads(body))
    channel.queue_delete(queue=queue)
    reader.close()

    assert [message["n"] for message in bodies] == [1, 2], "the parent's event reached the queue"
    assert losses.failed == 0


def test_the_caller_opens_a_channel_after_a_borrowed_childs_failed_publish(
    services_are_up: dict[str, Endpoint],
) -> None:
    """SPEC-118 FR-003, Andrew's ruling of 2026-12-01: the caller's connection survives the child.

    A borrowed sink publishes once, then a forked child's publish fails and it emits again. At
    ``46252042`` that second ``emit`` opened channel 2 over the parent's socket; the parent's pika
    still believed 2 free, so the caller's own next ``channel()`` sent a second ``channel.open``
    for it and the broker closed the caller's connection (``504 CHANNEL_ERROR``), losing the
    caller's publish and the sink's next event. Now the child refuses instead of opening a
    channel, the caller's channel opens, and the queue holds the parent's first event, the
    caller's message and the sink's next event. The sink's next ``emit`` runs on a daemon thread
    under a 10 s join, as in the test above.
    """
    url = f"amqp://guest:guest@{services_are_up['rabbitmq'].url_host}/"
    queue = f"lf-{uuid.uuid4().hex[:8]}"
    setup = pika.BlockingConnection(pika.URLParameters(url))
    setup.channel().queue_declare(queue=queue, durable=True)
    setup.close()

    borrowed = pika.BlockingConnection(pika.URLParameters(url))
    sink = RabbitMQSink(exchange="", routing_key=queue, connection=borrowed, max_retries=0)
    sink.emit([{"n": 1}])

    def work() -> str:
        channel = sink._channel
        real = channel.basic_publish

        def fail_once(*args: object, **kwargs: object) -> None:
            channel.basic_publish = real
            raise pika.exceptions.StreamLostError("the child's publish failed")

        channel.basic_publish = fail_once
        for n in ("child-1", "child-2"):
            with contextlib.suppress(SinkDeliveryError):
                sink.emit([{"n": n}])
        return f"{sink.losses().failed}"

    child = run_in_child(work, timeout=10)
    assert child.status == 0, child.output

    caller_error: BaseException | None = None
    try:
        mine = borrowed.channel()
        mine.basic_publish(exchange="", routing_key=queue, body=b'{"n": "caller"}')
        borrowed.process_data_events(time_limit=0.5)
    except Exception as err:
        caller_error = err
    assert caller_error is None, f"the caller's own channel failed: {caller_error!r}"
    assert borrowed.is_open, "the broker closed the caller's connection"

    after = threading.Thread(target=sink.emit, args=([{"n": 2}],), daemon=True)
    after.start()
    after.join(10)
    if after.is_alive():
        pytest.fail("the parent's emit after the child was still blocked after 10 s")
    losses = sink.losses()
    sink.close()
    borrowed.close()

    reader = pika.BlockingConnection(pika.URLParameters(url))
    channel = reader.channel()
    bodies = []
    for _ in range(5):
        _, _, body = channel.basic_get(queue=queue, auto_ack=True)
        if body is not None:
            bodies.append(json.loads(body))
    channel.queue_delete(queue=queue)
    reader.close()

    assert [message["n"] for message in bodies] == [1, "caller", 2]
    assert losses.failed == 0
    assert child.output == "2", "the child's failed publish and its refused one are both counted"
