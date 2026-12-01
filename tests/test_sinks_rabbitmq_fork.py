"""SPEC-118 FR-003 — a forked child closes no RabbitMQ connection it did not open, nor its channels.

The rule, the coordinator's ruling in SPEC-118's plan review of 2026-12-01: a process sends close
frames only on a connection it opened itself. ``RabbitMQSink`` records ``_conn_pid``, the process
that opened the connection it holds (the constructing process, or the one whose ``_active_channel``
reconnected), and ``_reset`` closes the channel, and an owned connection, only in that process;
elsewhere it drops its references without closing. ``close()`` returns before the guard in any other
process. On Linux a child's close of the inherited channel ended the parent's channel on the broker:
the parent's next unconfirmed publish was lost uncounted on a borrowed connection, and its next
``emit`` hung on an owned one (M4).

**And a child opens no channel on a connection it did not open** (Andrew's ruling of 2026-12-01,
after the second diff review): a borrowed sink's child keeps publishing on the channel it inherited
until its first failed publish, and after that every publish is refused, counted and never resent;
an owned sink's child reconnects with a connection of its own. Each process's copy of a pika
connection numbers its channels on its own, so a channel the child opened took the number the
parent would open next, and the broker closed the caller's connection on the parent's second
``channel.open`` of it (``504 CHANNEL_ERROR``, measured on Linux against a real broker).

**Why the doubles write to shared files.** A real channel's frames in a child go out over the
socket the parent shares, to the one broker both talk to. A double recording into the child's
copy of memory would never show the parent anything, so "no call made in the child" would hold
whatever the child did. Each call here is one ``os.write`` of ``"<pid> <label> <method>"`` on an
``O_APPEND`` descriptor, read by the parent once the child is reaped; the child also writes a
``marker`` line, so a child that wrote nothing at all cannot pass as one that closed nothing. The
broker's side is a second shared file, :class:`Broker`: each ``channel.open`` and ``close`` of a
channel number on a connection, so a second open of a number already open, from whichever
process, closes that connection for every process, as the real broker's 504 does. Each process's
:class:`Connection` allocates the lowest number its own copy believes free, as pika's does.

Every child runs under ``test_fork_lifecycle.run_in_child``: collected before the fork, bounded by
``signal.alarm`` and a parent deadline, reporting through a pipe and leaving through ``os._exit``.
No sink here is handed to ``configure()``, so the fork repair never replaces its guard's locks.
Serves invariants 5 and 12.
"""

from __future__ import annotations

import contextlib
import io
import os
import threading
import time
from typing import TYPE_CHECKING, Any

import pytest

import sink_rigs
from log_foundry.sinks.base import SinkDeliveryError
from log_foundry.sinks.rabbitmq import RabbitMQSink
from test_fork_lifecycle import run_in_child

if TYPE_CHECKING:
    from pathlib import Path

pytestmark = pytest.mark.skipif(not hasattr(os, "fork"), reason="needs os.fork")


def _append(path: Path, line: str) -> None:
    fd = os.open(path, os.O_WRONLY | os.O_APPEND | os.O_CREAT, 0o600)
    try:
        os.write(fd, f"{line}\n".encode())
    finally:
        os.close(fd)


class SharedLog:
    """One line per call, written atomically to a file every process of the test appends to."""

    def __init__(self, path: Path) -> None:
        self.path = path
        self.broker = Broker(path.with_name("broker.log"))

    def write(self, label: str, method: str) -> None:
        _append(self.path, f"{os.getpid()} {label} {method}")

    def lines(self, pid: int | None = None) -> list[tuple[str, str]]:
        """``(label, method)`` per line, of one process when ``pid`` is given, in order."""
        if not self.path.exists():
            return []
        found: list[tuple[str, str]] = []
        for line in self.path.read_text().splitlines():
            owner, label, method = line.split(" ")
            if pid is None or int(owner) == pid:
                found.append((label, method))
        return found


class ConnectionClosedByBrokerError(ConnectionError):
    """What every process's next use of a connection the broker closed raises."""


class Broker:
    """The broker's view of each connection: its open channel numbers, and whether it is closed."""

    def __init__(self, path: Path) -> None:
        self.path = path

    def _events(self, conn: str) -> list[str]:
        if not self.path.exists():
            return []
        return [
            line.split(" ", 1)[1]
            for line in self.path.read_text().splitlines()
            if line.split(" ", 1)[0] == conn
        ]

    def state(self, conn: str) -> tuple[set[int], bool]:
        """The numbers open on ``conn``, and whether the broker has closed it."""
        open_numbers: set[int] = set()
        for event in self._events(conn):
            kind, _, number = event.partition(" ")
            if kind == "dead":
                return open_numbers, True
            if kind == "open":
                open_numbers.add(int(number))
            elif kind == "close":
                open_numbers.discard(int(number))
        return open_numbers, False

    def check(self, conn: str, number: int) -> None:
        """A publish on ``number``: a number the broker does not hold open closes the connection.

        Measured against a real broker (pika 1.4.4, 2026-12-01): a publish on a channel number the
        broker has closed is answered ``504 CHANNEL_ERROR - expected 'channel.open'`` and the
        connection is closed for every process on it.
        """
        open_numbers, dead = self.state(conn)
        if dead:
            raise ConnectionClosedByBrokerError(f"{conn} was closed by the broker")
        if number not in open_numbers:
            _append(self.path, f"{conn} dead")
            raise ConnectionClosedByBrokerError(
                f"504 CHANNEL_ERROR - expected 'channel.open' for {number} on {conn}"
            )

    def open(self, conn: str, number: int) -> None:
        """``channel.open``: a number already open on the connection closes it for everyone."""
        open_numbers, dead = self.state(conn)
        if dead:
            raise ConnectionClosedByBrokerError(f"{conn} was closed by the broker")
        if number in open_numbers:
            _append(self.path, f"{conn} dead")
            raise ConnectionClosedByBrokerError(
                f"504 CHANNEL_ERROR - second 'channel.open' seen for {number} on {conn}"
            )
        _append(self.path, f"{conn} open {number}")

    def close(self, conn: str, number: int) -> None:
        if not self.state(conn)[1]:
            _append(self.path, f"{conn} close {number}")

    def dead(self, conn: str) -> bool:
        return self.state(conn)[1]


class Channel:
    """A pika channel: ``basic_publish`` can fail once on demand, or park on a gate."""

    def __init__(self, connection: Connection, number: int) -> None:
        self.connection = connection
        self.log = connection.log
        self.number = number
        self.label = f"{connection.label}/ch{number}"
        self.fail_next = False
        self.gate: threading.Event | None = None
        self.entered = threading.Event()

    def basic_publish(
        self, *, exchange: str, routing_key: str, body: bytes, properties: Any
    ) -> None:
        self.log.write(self.label, "basic_publish")
        self.entered.set()
        if self.gate is not None:
            self.gate.wait(30)
        self.log.broker.check(self.connection.label, self.number)
        if self.fail_next:
            self.fail_next = False
            raise ConnectionResetError("the peer reset the connection")

    def close(self) -> None:
        self.log.write(self.label, "close")
        self.connection.numbers.discard(self.number)
        self.log.broker.close(self.connection.label, self.number)


class Connection:
    """A pika connection: ``channel()`` takes the lowest number this process's copy thinks free."""

    channel_cls: type[Channel] = Channel

    def __init__(self, log: SharedLog, label: str) -> None:
        self.log = log
        self.label = label
        self.numbers: set[int] = set()

    def channel(self) -> Channel:
        number = next(n for n in range(1, 2048) if n not in self.numbers)
        self.numbers.add(number)
        self.log.write(self.label, "channel")
        self.log.broker.open(self.label, number)
        return self.channel_cls(self, number)

    def close(self) -> None:
        self.log.write(self.label, "close")

    @property
    def is_open(self) -> bool:
        return not self.log.broker.dead(self.label)


EVENT = {"log_id": "fork", "level": "INFO", "message": "m"}


@pytest.fixture
def log(tmp_path: Path) -> SharedLog:
    return SharedLog(tmp_path / "calls.log")


def _build(
    mode: str, log: SharedLog, monkeypatch: pytest.MonkeyPatch, prefix: str = "conn"
) -> RabbitMQSink:
    """An owned sink, whose ``_connect`` opens ``<prefix>1``, ``<prefix>2``, or a borrowed one."""
    sink_rigs._no_wait(monkeypatch)
    if mode == "borrowed":
        return RabbitMQSink(
            exchange="x", routing_key="k", connection=Connection(log, f"{prefix}1"), max_retries=0
        )
    opened = [0]

    def connect(self: RabbitMQSink) -> Connection:
        opened[0] += 1
        log.write(f"{prefix}{opened[0]}", "connect")
        return Connection(log, f"{prefix}{opened[0]}")

    monkeypatch.setattr(RabbitMQSink, "_connect", connect)
    return RabbitMQSink(exchange="x", routing_key="k", url="amqp://x", max_retries=0)


def _emit(sink: RabbitMQSink) -> None:
    with contextlib.suppress(SinkDeliveryError):
        sink.emit([dict(EVENT)])


def _child(work: Any) -> tuple[int, str]:
    """Runs ``work`` in a bounded child; returns the child's pid and what it reported."""

    def wrapped() -> str:
        return f"{os.getpid()}|{work()}"

    child = run_in_child(wrapped, timeout=10)
    assert child.status == 0, child.output
    pid, _, output = child.output.partition("|")
    return int(pid), output


def _parent_finishes(sink: RabbitMQSink, log: SharedLog, mode: str) -> None:
    """AC-4: after the child, the parent delivers, then closes what it holds, each once."""
    before = len(log.lines(os.getpid()))
    _emit(sink)
    assert sink.losses().failed == 0, "the parent's publish after the child delivered"
    sink.close()
    sink.close()
    after = log.lines(os.getpid())[before:]
    assert after[0] == ("conn1/ch1", "basic_publish"), after
    closes = [line for line in after if line[1] == "close"]
    expected = [("conn1/ch1", "close")] + ([("conn1", "close")] if mode == "owned" else [])
    assert closes == expected, after


@pytest.mark.parametrize("mode", ["owned", "borrowed"])
def test_a_childs_close_touches_nothing_it_inherited(
    mode: str, log: SharedLog, monkeypatch: pytest.MonkeyPatch
) -> None:
    """AC-1 and AC-4: the child's two ``close()`` calls return ``None`` and touch nothing."""
    sink = _build(mode, log, monkeypatch)
    _emit(sink)
    assert log.lines(os.getpid())[-2:] == [("conn1", "channel"), ("conn1/ch1", "basic_publish")]

    def work() -> str:
        log.write("child", "marker")
        first = sink.close()
        second = sink.close()
        return f"{first!r},{second!r}"

    pid, output = _child(work)
    assert output == "None,None"
    assert log.lines(pid) == [("child", "marker")], "the child made no call on the transport"
    _parent_finishes(sink, log, mode)


@pytest.mark.parametrize("mode", ["owned", "borrowed"])
def test_a_childs_close_returns_while_a_parent_thread_holds_the_guard(
    mode: str, log: SharedLog, monkeypatch: pytest.MonkeyPatch
) -> None:
    """AC-2: a parent thread in a round holds the guard's lock at the fork; the child is not stuck.

    The sink is not handed to ``configure()``, so the fork repair does not replace the guard's
    locks and the held lock is still held in the child. Without the pid test before the guard the
    child's ``close()`` waits on that lock for ever, and the child's alarm ends it.
    """
    sink = _build(mode, log, monkeypatch)
    _emit(sink)
    channel = sink._channel
    channel.gate = threading.Event()
    channel.entered.clear()
    round_thread = threading.Thread(target=_emit, args=(sink,), daemon=True)
    round_thread.start()
    try:
        assert channel.entered.wait(10), "the parent's round reached the publish"

        def work() -> str:
            began = time.monotonic()
            sink.close()
            return f"{time.monotonic() - began:.3f}"

        pid, output = _child(work)
        assert float(output) < 1.0, f"the child's close took {output}s"
        assert log.lines(pid) == []
    finally:
        channel.gate.set()
        round_thread.join(10)
    assert not round_thread.is_alive()
    channel.gate = None
    _parent_finishes(sink, log, mode)


def test_a_childs_failed_publish_closes_only_the_connection_it_opened(
    log: SharedLog, monkeypatch: pytest.MonkeyPatch
) -> None:
    """AC-3 (owned) under the ruling: the child closes C2, its own, and nothing it inherited.

    In the child: a failed publish on the inherited channel (dropped, not closed), an ``emit``
    that reconnects as ``conn2``, a second failure (``conn2``'s channel and ``conn2`` closed,
    since the child opened them), then ``close()``.
    """
    sink = _build("owned", log, monkeypatch)
    _emit(sink)

    def work() -> str:
        log.write("child", "marker")
        sink._channel.fail_next = True
        _emit(sink)
        _emit(sink)
        sink._channel.fail_next = True
        _emit(sink)
        sink.close()
        return "done"

    pid, output = _child(work)
    assert output == "done"
    assert log.lines(pid) == [
        ("child", "marker"),
        ("conn1/ch1", "basic_publish"),
        ("conn2", "connect"),
        ("conn2", "channel"),
        ("conn2/ch1", "basic_publish"),
        ("conn2/ch1", "basic_publish"),
        ("conn2/ch1", "close"),
        ("conn2", "close"),
    ]
    _parent_finishes(sink, log, "owned")


def test_a_childs_failed_publish_on_a_borrowed_connection_closes_and_opens_nothing(
    log: SharedLog, monkeypatch: pytest.MonkeyPatch
) -> None:
    """AC-3 (borrowed), under Andrew's ruling of 2026-12-01: after a failure, no ``channel()``."""
    sink = _build("borrowed", log, monkeypatch)
    _emit(sink)

    def work() -> str:
        log.write("child", "marker")
        sink._channel.fail_next = True
        _emit(sink)
        _emit(sink)
        _emit(sink)
        sink.close()
        return "done"

    pid, output = _child(work)
    assert output == "done"
    assert log.lines(pid) == [
        ("child", "marker"),
        ("conn1/ch1", "basic_publish"),
    ], "no channel opened and nothing closed: the borrowed connection belongs elsewhere"
    _parent_finishes(sink, log, "borrowed")


def test_a_parent_opens_a_channel_after_a_borrowed_childs_failed_publish(
    log: SharedLog, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Diff review frame 2: the caller's connection survives the child, and the sink delivers.

    At ``46252042`` the child's next publish opened channel 2 over the parent's socket; the
    parent's copy still believed 2 free, so the caller's next ``channel()`` opened it a second
    time and the broker closed the caller's connection, losing the caller's publish and the
    sink's next event.
    """
    sink = _build("borrowed", log, monkeypatch)
    _emit(sink)
    caller = sink._connection

    def work() -> str:
        sink._channel.fail_next = True
        _emit(sink)
        _emit(sink)
        return "done"

    _child(work)
    mine = caller.channel()
    mine.basic_publish(exchange="", routing_key="q", body=b"caller", properties=None)
    assert caller.is_open, "the caller's connection survived the child"
    _parent_finishes(sink, log, "borrowed")


def test_a_borrowed_child_with_no_failure_keeps_delivering(
    log: SharedLog, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The ruling's other half: until a publish fails, the child publishes on what it inherited."""
    sink = _build("borrowed", log, monkeypatch)
    _emit(sink)

    def work() -> str:
        _emit(sink)
        _emit(sink)
        return str(sink.losses().failed)

    pid, output = _child(work)
    assert output == "0"
    assert log.lines(pid) == [("conn1/ch1", "basic_publish")] * 2
    _parent_finishes(sink, log, "borrowed")


def test_after_a_failure_a_borrowed_childs_publishes_are_refused_and_counted(
    log: SharedLog, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Andrew's ruling: refused, counted in ``failed``, announced, not resent, no ``channel()``."""
    sink = _build("borrowed", log, monkeypatch)
    _emit(sink)

    def work() -> str:
        err = io.StringIO()
        with contextlib.redirect_stderr(err):
            sink._channel.fail_next = True
            _emit(sink)
            _emit(sink)
            _emit(sink)
        lost = [
            line for line in err.getvalue().splitlines() if line.startswith("log-foundry: lost")
        ]
        return f"{sink.losses().failed};{len(lost)};{lost[-1] if lost else ''}"

    pid, output = _child(work)
    failed, lines, last = output.split(";", 2)
    assert (failed, lines) == ("3", "3"), output
    assert last.startswith("log-foundry: lost 1 message(s); RabbitMQSink"), last
    assert ("conn1", "channel") not in log.lines(pid)
    _parent_finishes(sink, log, "borrowed")


@pytest.mark.parametrize("mode", ["owned", "borrowed"])
def test_a_sink_built_in_the_child_closes_and_resets_there(
    mode: str, log: SharedLog, monkeypatch: pytest.MonkeyPatch
) -> None:
    """AC-5: a sink the child built (``sink_factory=``, say) closes and resets normally there."""

    def work() -> str:
        sink = _build(mode, log, monkeypatch, prefix="kid")
        _emit(sink)
        sink._channel.fail_next = True
        _emit(sink)
        _emit(sink)
        sink.close()
        return "done"

    pid, output = _child(work)
    assert output == "done"
    closes = [line for line in log.lines(pid) if line[1] == "close"]
    if mode == "owned":
        assert closes == [
            ("kid1/ch1", "close"),
            ("kid1", "close"),
            ("kid2/ch1", "close"),
            ("kid2", "close"),
        ], log.lines(pid)
    else:
        assert closes == [("kid1/ch1", "close"), ("kid1/ch1", "close")], log.lines(pid)


def test_the_double_closes_a_connection_on_a_second_open_of_one_number(
    log: SharedLog,
) -> None:
    """The double against the broker: a child's channel takes the number the parent opens next.

    As measured with pika 1.4.4 against a real broker: each process's copy numbers its channels
    on its own, so the child's ``channel()`` and the parent's next ``channel()`` both pick 2, and
    the broker closes the connection for both processes on the second ``channel.open``.
    """
    connection = Connection(log, "conn1")
    first = connection.channel()

    def work() -> str:
        return str(connection.channel().number)

    _, output = _child(work)
    assert output == "2"
    with pytest.raises(ConnectionClosedByBrokerError, match=r"second 'channel\.open'"):
        connection.channel()
    assert not connection.is_open
    with pytest.raises(ConnectionClosedByBrokerError):
        first.basic_publish(exchange="", routing_key="q", body=b"x", properties=None)


class ConfirmChannel(Channel):
    """A confirming pika channel, whose ``confirm_delivery`` can be made to fail in one process."""

    fail_confirm_in: int | None = None

    def basic_publish(self, **kwargs: Any) -> None:
        kwargs.pop("mandatory", None)
        super().basic_publish(**kwargs)

    def confirm_delivery(self) -> None:
        self.log.write(self.label, "confirm_delivery")
        if ConfirmChannel.fail_confirm_in == os.getpid():
            raise ConnectionResetError("the connection went while confirming")


class ConfirmConnection(Connection):
    """A borrowed pika connection whose channels are confirming ones."""

    channel_cls = ConfirmChannel


def test_a_childs_failed_confirm_on_a_borrowed_channel_closes_nothing(
    log: SharedLog, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Diff review frame 1, MINOR-1: a child never closes, or opens, a channel on a borrowed link.

    ``confirm_delivery`` raising used to close the fresh channel at once, sending a close frame
    over the parent's socket from a process that did not open the connection; since Andrew's
    ruling of 2026-12-01 the child opens no channel there at all, so no confirm is ever asked.
    """
    sink_rigs._no_wait(monkeypatch)
    monkeypatch.setattr(ConfirmChannel, "fail_confirm_in", None)
    sink = RabbitMQSink(
        exchange="x",
        routing_key="k",
        connection=ConfirmConnection(log, "conn1"),
        max_retries=0,
        confirm=True,
    )
    _emit(sink)

    def work() -> str:
        ConfirmChannel.fail_confirm_in = os.getpid()
        log.write("child", "marker")
        sink._channel.fail_next = True
        _emit(sink)
        _emit(sink)
        return "done"

    pid, output = _child(work)
    assert output == "done"
    lines = log.lines(pid)
    assert lines == [("child", "marker"), ("conn1/ch1", "basic_publish")], lines
    _parent_finishes(sink, log, "borrowed")


def test_a_borrowed_child_with_no_inherited_channel_opens_none(
    log: SharedLog, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A parent that never published leaves the child no channel, and the child opens none.

    Its first ``channel()`` would take number 1 over the parent's socket, the number the parent's
    own first publish opens next, so the child refuses as it does after a failure.
    """
    sink = _build("borrowed", log, monkeypatch)

    def work() -> str:
        _emit(sink)
        return str(sink.losses().failed)

    pid, output = _child(work)
    assert output == "1"
    assert log.lines(pid) == []
    _emit(sink)
    assert sink.losses().failed == 0
    assert log.lines(os.getpid()) == [("conn1", "channel"), ("conn1/ch1", "basic_publish")]
    sink.close()


def test_a_childs_close_refuses_every_later_round_there(
    log: SharedLog, monkeypatch: pytest.MonkeyPatch
) -> None:
    """SPEC-076 FR-002 in a child: after ``close()``, a later ``emit`` is refused with no I/O.

    ``close()`` returns before the guard in a child, so the guard never reaches ``CLOSED`` there;
    at ``558af8b1`` the child's later ``emit`` published on the inherited channel. The per-process
    mark refuses it, as the closed guard did at ``a92095fc``, before any ``channel()`` or
    ``basic_publish``, with the child's own reason, since SPEC-076's roster keeps the closed
    message to the guard's refused branch.
    """
    sink = _build("borrowed", log, monkeypatch)
    _emit(sink)

    def work() -> str:
        log.write("child", "marker")
        sink.close()
        try:
            sink.emit([dict(EVENT)])
        except SinkDeliveryError as err:
            return f"refused:{'a forked child closed it' in str(err)}:{sink._closed}"
        return "published"

    pid, output = _child(work)
    assert output == "refused:True:True", output
    assert log.lines(pid) == [("child", "marker")], "nothing reached the transport"
    _parent_finishes(sink, log, "borrowed")


def test_an_owned_child_with_no_inherited_channel_opens_none_on_the_parents_connection(
    log: SharedLog, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The owned twin of the no-inherited-channel case: the child reconnects with its own.

    Without the reset in ``_active_channel`` the child would open channel 1 on the parent's
    connection, the number the parent's own first publish opens next, and against a real broker
    the parent's next ``channel()`` met the 504.
    """
    sink = _build("owned", log, monkeypatch)

    def work() -> str:
        _emit(sink)
        return str(sink.losses().failed)

    pid, output = _child(work)
    assert output == "0"
    assert ("conn1", "channel") not in log.lines(pid), log.lines(pid)
    assert ("conn2", "connect") in log.lines(pid), log.lines(pid)
    before = len(log.lines(os.getpid()))
    _emit(sink)
    assert sink.losses().failed == 0
    assert log.lines(os.getpid())[before : before + 2] == [
        ("conn1", "channel"),
        ("conn1/ch1", "basic_publish"),
    ]
    assert not log.broker.dead("conn1")
    sink.close()


def test_the_double_closes_a_connection_on_a_publish_on_a_closed_number(log: SharedLog) -> None:
    """The double against the broker: a stale channel's publish ends the connection for everyone.

    As measured with pika 1.4.4 against a real broker: once channel 1 is closed, a publish on it
    from another process's stale copy is answered ``504 CHANNEL_ERROR - expected
    'channel.open'``, and the connection is closed.
    """
    connection = Connection(log, "conn1")
    channel = connection.channel()
    channel.close()
    with pytest.raises(ConnectionClosedByBrokerError, match=r"expected 'channel\.open'"):
        channel.basic_publish(exchange="", routing_key="q", body=b"x", properties=None)
    assert not connection.is_open
