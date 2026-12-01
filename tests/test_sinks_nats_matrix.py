"""SPEC-061 FR-005 AC-9 — NATSSink's wait and latch matrix, one parametrized cell per row.

Every cell is one row of the sibling sweep diff review frame 3 ran: a client the sink connected
or an injected one, core or JetStream, the call made (``emit`` of one event or of three,
``flush``, ``close``) and the point where the budget expires (the probe, the first publish, a
mid-batch publish, the confirmation, an already-spent deadline, a JetStream ack wait), plus the
degenerate rows. A cell asserts the outcome (a return or the exception type and its words), the
exact ``losses()`` counts, every announcement line in order, and for a stall the latency of the
next caller (made while another thread holds the lock, so only the check before the lock can
refuse it) and of a caller queued on the lock behind the stalled call. The expectations are
derived from the spec, not read off the code, and the module is gated by mutation: every SPEC-061
guard in ``nats.py``'s wait and latch sites turns at least one cell red on its stated reason.

Since SPEC-104 the abandoned-publish latch ages as the probe's does. The next caller of an
abandoned-publish cell is made once the window, one ``publish_timeout`` from the abandonment, has
aged, and must then be refused before the lock by ``emit``, ``deliver`` and ``flush`` alike. A
caller queued behind the abandoning call waits out the rest of the window on the loop before it
is refused, so those four cells carry :data:`STUCK_QUEUED_BOUND`. The young-window column
(``*-emit1-young-window``) makes a call half way through the window, which must be refused before
the abandoned publish is released; the cells assert that refusal only, not how long the call
waited, because a call the runner makes late finds less of the window left, and a timing floor
would then redden correct code.

Of SPEC-104's guards the matrix gates four, each on its stated reason. The age comparison turned to
``<``, and an age that never reaches the window, leave the aged next caller to queue on the held
lock ("next caller" about 1.5 s). A wait bounded by the caller's own deadline instead of the
window's end, and a wait that skips its re-check, both publish once the publish is released or the
window ends ("young caller not refused: None"). Two more are gated elsewhere and turn no cell red
here: a latch that refuses while any abandoned publish is pending, and an abandonment dated from
the start of the call whose budget it spent. Those fail
``test_sinks_nats_liveness.py::test_a_young_abandoned_publish_is_not_refused_before_the_lock_and_an_aged_one_is``,
``test_sinks_nats_liveness.py::test_a_publish_finishing_inside_its_window_is_waited_for`` and
``test_sinks_nats.py``'s ``test_a_transient_stall_at_the_stop_loses_no_batch`` and
``test_a_transient_stall_in_the_steady_drain_loses_no_batch``, on ``batch_lost``.
"""

from __future__ import annotations

import ast
import asyncio
import contextlib
import pathlib
import re
import threading
import time
from dataclasses import dataclass, field
from typing import TYPE_CHECKING, Any

import pytest

import log_foundry
import log_foundry.sinks.nats as nats_sink_module
from log_foundry.sinks.base import SinkDeliveryError, SinkLosses
from log_foundry.sinks.nats import (
    CALL_SLACK,
    DEFAULT_CLOSE_TIMEOUT,
    DEFAULT_PUBLISH_TIMEOUT,
    LOOP_JOIN_TIMEOUT,
    NATSSink,
)
from log_foundry.sinks.verdict import Outcome
from test_sinks_nats_liveness import (
    CounterlessFakeNATS,
    FlushlessFakeNATS,
    HostileCounterNATS,
    LiveFakeNATS,
    _build,
    _on_loop,
    _timed,
    _wait_for_monotonic,
    _wait_until,
)

if TYPE_CHECKING:
    from collections.abc import Callable

P = 0.4
"""The ``publish_timeout`` every stall cell runs under: small enough to keep the corpus fast."""

D = 0.3
"""The ``drain_timeout`` the close cells pass, so a close against a stall costs 0.3 s, not 1 s."""

FLOOR_PONG_DELAY = 1.0
"""Seconds the floor-budget test holds the probe's PONG, the wait a refusal at the floor skips.

A sink that refuses at a ``1e-9`` budget returns in well under a millisecond; one that waits for
the probe instead returns no sooner than this. The test's bound is half of it, so a CI stall of a
few hundred milliseconds cannot fail it (it took 123 ms against the old shared 0.1 s bound on PR
317's first integration run, job 42575871091) while the wait it guards against still does.
"""

HOLD = 1.5
"""Seconds the lock-holding thread keeps the lock, the cost a missing pre-lock refusal pays."""

NEXT_BOUND = HOLD / 2
"""Seconds the next caller may take to be refused while another thread holds the lock.

A refusal made before the lock takes microseconds; a caller that reaches the lock instead waits
for the holder, which releases after :data:`HOLD` seconds. The bound is half of that, so a CI
stall of a few hundred milliseconds cannot fail it while the lock wait it guards against does.
"""

CAPABILITY_BUDGET = DEFAULT_CLOSE_TIMEOUT
"""Seconds of budget each call in the missing-capability test runs under.

The test passes it as ``publish_timeout``, the budget of ``emit`` and ``flush``, and leaves
``drain_timeout`` at its default, which is this same value, because an injected client refuses
the option. A sink that treats a capability the client never claimed as one it must wait for (a
pending counter it polls to zero, a PONG it waits on, a closing round trip) waits out the call's
own budget, so each call costs this much against that defect. A sink that does not wait returns
in milliseconds, and the test's bound is half the budget, so a CI stall cannot fail it.
"""

QUEUED_BOUND = 1.5 * P
"""Seconds a caller queued on the lock behind a stalled call may take, from its own start.

It waits out the stalled call, at most ``P``, and is then refused at once; a caller that instead
spends its own budget takes ``2 * P``. The bound sits half a budget clear of both.
"""

STUCK_QUEUED_BOUND = 2.5 * P
"""Seconds a caller queued behind an abandoning call may take, from its own start (SPEC-104).

It waits out the abandoning call, at most ``P``, then finds the abandoned publish younger than one
window and waits on the loop until that window ends, about ``2 * P`` in all; one that then spent
its own budget as well would take ``3 * P``. The bound sits half a budget clear of both.

Since SPEC-114 FR-004 it is also the bound of a caller queued behind an undrained core batch: the
probe that batch's confirmation leaves behind is dated from its send, so the queued caller finds it
younger than one window, reuses it and waits on it until the window ends, the same ``2 * P``.
"""

YOUNG_ENTRY = P / 2
"""Seconds after the abandoning call returns that a young-window cell makes its next call.

The window ends at most ``P`` after that return, since the abandonment is at or before it, so the
call meets a publish at most half a window old and waits at most half a budget for its end.
"""

YOUNG_RELEASE = 0.75 * P
"""Seconds after the young call's wait begins on the loop that its cell releases the publish.

Armed from inside the wait, so it is measured from where the young coroutine actually started,
however late the runner made it. The correct wait ends at the window's end, at most half a budget
after it began, so it refuses first. A wait bounded by the caller's own deadline is still waiting
here and sees the publish finish, and a wait without its re-check has already gone on to publish;
both return normally, which is the cell's stated failure.
"""

ORPHAN_BUDGET = 2 * NEXT_BOUND
"""The ``publish_timeout`` of the orphan-path test, so its ``NEXT_BOUND`` ceiling is half of it.

A level call made once the window has aged is refused before the lock at once; a round that waited
to its own deadline instead would take this whole budget, twice the ceiling.
"""

UNATTEMPTED = f"NATSSink publish_timeout {P}s"

REFUSED_BEHIND = "refused by NATSSink after others landed, SinkDeliveryError"
"""The line that names an ``emit``'s unattempted tail since SPEC-114 FR-005.

``emit`` now follows a first round that published something and left events ``RETRYABLE`` with
one further round, which here meets the publish the first round abandoned, waits out its window
and is refused; the engine then names the tail with this line, where the first round's
:data:`UNATTEMPTED` line named it before. The counts are unchanged.
"""
NO_PONG = "NATSSink unconfirmed, no PONG after the batch"
ABANDONED = "NATSSink unconfirmed, publish abandoned"
JS_ABANDONED = "NATSSink unconfirmed, JetStream publish abandoned"
ACK_RAISED = "NATSSink publish, TimeoutError"
STUCK_OR_LATCHED = "abandoned|has not answered a PING"


class StarvedJetStream:
    """A JetStream context whose ack never comes: the driver's ``wait_for(reply, timeout)``."""

    def __init__(self, owner: MatrixFake) -> None:
        self._owner = owner

    async def publish(self, subject: str, payload: bytes, *, timeout=None, headers=None) -> None:  # noqa: ASYNC109
        self._owner._record("publish")
        self._owner.publish_entered.set()
        never = asyncio.get_running_loop().create_future()
        await asyncio.wait_for(never, timeout)


class MatrixFake(LiveFakeNATS):
    """One configurable ``nats-py``-shaped client for every row of the matrix.

    Attributes:
      silent_after: How many PINGs the server answers before it falls silent; None answers all.
      block_at: The zero-based publish that blocks in the driver's force-flush, its bytes
        already queued as ``_send_command`` queues them, until :attr:`release` is set.
      hold_at: The zero-based publish that parks before queueing anything until :attr:`release`
        is set, so it is in flight at the deadline by construction while the buffer reads drained.
      starve: Whether a JetStream ack never arrives, so the driver's own ack timeout raises.
      first_pong_delay: Seconds before the first PING's PONG arrives, the rest as configured.
      cancelled_flushes: How many of this client's ``flush`` calls were cancelled.
      release: The event that lets a blocked publish finish.
    """

    def __init__(
        self,
        *,
        silent_after: int | None = None,
        block_at: int | None = None,
        hold_at: int | None = None,
        park: bool = False,
        starve: bool = False,
        hold_close: bool = False,
        first_pong_delay: float = 0.0,
    ) -> None:
        super().__init__()
        self.silent_after = silent_after
        self.block_at = block_at
        self.hold_at = hold_at
        self.flusher_parked = park
        self.starve = starve
        self.cancelled_flushes = 0
        self.first_pong_delay = first_pong_delay
        self.release: asyncio.Event | None = None
        if hold_close:
            self.close_gate = asyncio.Event()

    async def flush(self, timeout: float = 10) -> None:  # noqa: ASYNC109
        if self.silent_after is not None and self.calls.count("flush") >= self.silent_after:
            self.answering = False
        if self.first_pong_delay and not self.calls.count("flush"):
            self.answering = False
            asyncio.get_running_loop().call_later(self.first_pong_delay, self.deliver_pong)
        try:
            await super().flush(timeout)
        except asyncio.CancelledError:
            self.cancelled_flushes += 1
            raise

    def jetstream(self) -> Any:
        return StarvedJetStream(self) if self.starve else super().jetstream()

    async def _enter_publish(self, payload: bytes) -> None:
        index = self.calls.count("publish")
        self._record("publish")
        self.publish_entered.set()
        if index == self.hold_at:
            self.release = asyncio.Event()
            await self.release.wait()
        if index == self.block_at:
            self._add_pending(len(payload))
            self.release = asyncio.Event()
            await self.release.wait()
            self.published.append(payload)
            self._kick_flusher()
            return
        self.published.append(payload)
        self._add_pending(len(payload))
        self._kick_flusher()


@dataclass(frozen=True)
class Cell:
    """One row of the matrix: its configuration and everything it must observe."""

    owned: bool
    js: bool
    call: str
    fake: dict[str, Any] = field(default_factory=dict)
    raises: type[BaseException] | None = None
    match: str = ""
    failed: int = 0
    lines: tuple[tuple[int, str], ...] = ()
    prelude: bool = False
    next_refused: str | None = None
    queued_refused: bool = False
    queued_bound: float = QUEUED_BOUND
    young_refused: str | None = None
    released_accepts: bool = False
    pings: int | None = None
    ceiling: float | None = None


def _cells() -> dict[str, Cell]:
    """The matrix, keyed by cell id; every expectation is written from the spec's rules."""
    cells: dict[str, Cell] = {}

    def add(cell_id: str, **kw: Any) -> None:
        cells[cell_id] = Cell(**kw)

    for js in (False, True):
        mode = "js" if js else "core"
        for owned in (True, False):
            who = "owned" if owned else "injected"
            base = {"owned": owned, "js": js}
            stem = f"{who}-{mode}"
            add(f"{stem}-emit1-healthy", call="emit1", **base)
            add(f"{stem}-emit3-healthy", call="emit3", **base)
            add(f"{stem}-flush-healthy", call="flush", pings=1 if owned else None, **base)
            add(f"{stem}-close-healthy", call="close", pings=1 if owned else 0, **base)
            abandoned = JS_ABANDONED if js else (NO_PONG if owned else ABANDONED)
            # An owned core client's stuck publish also leaves its buffer undrained, so the probe
            # left behind latches too, from the call's start; which refusal a later caller meets
            # depends on whether that PING's PONG has landed, and both are the correct refusal.
            stuck = STUCK_OR_LATCHED if owned and not js else "abandoned"
            add(
                f"{stem}-emit1-first-publish",
                call="emit1",
                fake={"block_at": 0},
                failed=1,
                lines=((1, abandoned),),
                next_refused=stuck,
                queued_refused=True,
                queued_bound=STUCK_QUEUED_BOUND,
                released_accepts=True,
                **base,
            )
            add(
                f"{stem}-emit1-young-window",
                call="emit1",
                fake={"block_at": 0},
                failed=1,
                lines=((1, abandoned),),
                young_refused=stuck,
                released_accepts=True,
                **base,
            )
            add(
                f"{stem}-emit3-first-publish",
                call="emit3",
                fake={"block_at": 0},
                failed=3,
                lines=((2, REFUSED_BEHIND), (1, abandoned)),
                next_refused=stuck,
                **base,
            )
            second = 2 if owned and not js else 1
            add(
                f"{stem}-emit3-mid-batch",
                call="emit3",
                fake={"block_at": 1},
                failed=1 + second,
                lines=((1, REFUSED_BEHIND), (second, abandoned)),
                next_refused=stuck,
                **base,
            )
            # The second publish is held open before it queues a byte, so the deadline passes with
            # it in flight and the buffer drained: an owned core confirmation then meets a spent
            # deadline (AC-3), not mid-batch's undrained buffer.
            add(
                f"{stem}-emit3-deadline-spent",
                call="emit3",
                fake={"hold_at": 1},
                failed=1 + second,
                lines=((1, REFUSED_BEHIND), (second, abandoned)),
                **base,
            )
            add(
                f"{stem}-flush-after-stuck",
                call="flush",
                fake={"block_at": 0},
                prelude=True,
                raises=SinkDeliveryError,
                match=stuck,
                failed=1,
                pings=0 if owned else None,
                **base,
            )
            add(
                f"{stem}-close-after-stuck",
                call="close",
                fake={"block_at": 0},
                prelude=True,
                failed=1,
                pings=0,
                **base,
            )
        add(
            f"owned-{mode}-emit1-probe",
            owned=True,
            js=js,
            call="emit1",
            fake={"silent_after": 0},
            raises=SinkDeliveryError,
            match="no PONG",
            next_refused="has not answered a PING",
            queued_refused=True,
        )
        add(
            f"owned-{mode}-emit3-probe",
            owned=True,
            js=js,
            call="emit3",
            fake={"silent_after": 0},
            raises=SinkDeliveryError,
            match="no PONG",
            next_refused="has not answered a PING",
        )
        add(
            f"owned-{mode}-flush-probe",
            owned=True,
            js=js,
            call="flush",
            fake={"silent_after": 0},
            raises=SinkDeliveryError,
            match="no PONG",
            pings=1,
            next_refused="has not answered a PING",
            queued_refused=True,
        )
        add(
            f"owned-{mode}-close-probe",
            owned=True,
            js=js,
            call="close",
            fake={"silent_after": 0},
            raises=TimeoutError,
            match="closing PING",
            pings=1,
        )
        for owned in (True, False):
            who = "owned" if owned else "injected"
            add(
                f"{who}-js-emit1-ack-starved",
                owned=owned,
                js=True,
                call="emit1",
                fake={"starve": True},
                raises=SinkDeliveryError,
                match="delivered none of 1",
                failed=1,
                lines=((1, ACK_RAISED),),
            )
            add(
                f"{who}-js-emit3-ack-starved",
                owned=owned,
                js=True,
                call="emit3",
                fake={"starve": True},
                ceiling=0.05,
                raises=SinkDeliveryError,
                match="delivered none of 3",
                failed=3,
                lines=((1, ACK_RAISED), (1, ACK_RAISED), (1, ACK_RAISED)),
            )
    for size in (1, 3):
        add(
            f"owned-core-emit{size}-confirmation",
            owned=True,
            js=False,
            call=f"emit{size}",
            fake={"silent_after": 1},
            failed=size,
            lines=((size, NO_PONG),),
            next_refused="has not answered a PING",
            queued_refused=size == 1,
        )
        add(
            f"owned-core-emit{size}-undrained-silent",
            owned=True,
            js=False,
            call=f"emit{size}",
            fake={"silent_after": 1, "park": True},
            failed=size,
            lines=((size, NO_PONG),),
            next_refused="has not answered a PING",
            queued_refused=size == 1,
            queued_bound=STUCK_QUEUED_BOUND,
        )
        add(
            f"owned-js-emit{size}-confirmation",
            owned=True,
            js=True,
            call=f"emit{size}",
            fake={"silent_after": 1},
        )
        add(
            f"injected-core-emit{size}-silent-server",
            owned=False,
            js=False,
            call=f"emit{size}",
            fake={"silent_after": 0},
        )
    add(
        "owned-core-emit1-slow-probe-then-undrained",
        owned=True,
        js=False,
        call="emit1",
        fake={"first_pong_delay": 2 * P / 3, "silent_after": 1, "park": True},
        failed=1,
        lines=((1, NO_PONG),),
        pings=2,
        next_refused="has not answered a PING",
        queued_refused=True,
        queued_bound=STUCK_QUEUED_BOUND,
    )
    add(
        "owned-core-emit1-undrained-answering",
        owned=True,
        js=False,
        call="emit1",
        fake={"park": True},
        failed=1,
        lines=((1, NO_PONG),),
        pings=2,
    )
    add(
        "owned-core-flush-undrained-answering",
        owned=True,
        js=False,
        call="flush",
        fake={"park": True},
        prelude=True,
        raises=SinkDeliveryError,
        match="no PONG confirmed",
        failed=1,
        pings=1,
    )
    add(
        "owned-core-close-undrained-answering",
        owned=True,
        js=False,
        call="close",
        fake={"park": True},
        prelude=True,
        raises=TimeoutError,
        match="closing PING",
        failed=1,
        pings=0,
    )
    add(
        "owned-core-close-undrained-silent",
        owned=True,
        js=False,
        call="close",
        fake={"park": True, "silent_after": 1},
        prelude=True,
        failed=1,
        pings=0,
    )
    add(
        "owned-core-flush-undrained-silent",
        owned=True,
        js=False,
        call="flush",
        fake={"park": True, "silent_after": 1},
        prelude=True,
        raises=SinkDeliveryError,
        match="has not answered a PING",
        failed=1,
        pings=0,
    )
    add(
        "injected-core-flush-silent-server",
        owned=False,
        js=False,
        call="flush",
        fake={"silent_after": 0},
        raises=SinkDeliveryError,
        match="did not return",
    )
    return cells


CELLS = _cells()


def _make(cell: Cell, monkeypatch: pytest.MonkeyPatch, **kwargs: Any) -> tuple[NATSSink, Any]:
    """Builds the cell's sink, through the fake ``nats`` module or with the client injected."""
    options = {"publish_timeout": P, "jetstream": cell.js, **kwargs}
    if cell.owned:
        sink, fake, _ = _build(
            monkeypatch, factory=lambda: MatrixFake(**cell.fake), drain_timeout=D, **options
        )
        return sink, fake
    fake = MatrixFake(**cell.fake)
    return NATSSink("logs", client=fake, **options), fake


def _run(sink: NATSSink, call: str) -> Callable[[], object]:
    """Returns the cell's call as a no-argument callable."""
    if call == "emit1":
        return lambda: sink.emit([{"n": 0}])
    if call == "emit3":
        return lambda: sink.emit([{"n": i} for i in range(3)])
    if call == "flush":
        return sink.flush
    return sink.close


def _lost_lines(err: str) -> list[str]:
    """The announcement lines a run wrote, in order."""
    return [line for line in err.splitlines() if line.startswith("log-foundry: lost ")]


def _refused_while_locked(
    sink: NATSSink, cell: Cell, returned: float
) -> dict[str, tuple[float, object]]:
    """Calls ``emit``, ``deliver`` and ``flush`` while another thread holds the sink's lock.

    Only a check made before the lock can refuse them there. For an abandoned-publish cell it
    first waits until one ``P`` has passed since the stalled call returned, which is at or after
    the abandonment, so the window has aged: a wait on the clock alone, which no mutated age
    comparison can bend (SPEC-104). For a probe cell it waits for the latch to read held, since the
    probe a stalled call leaves behind is aged from the start of the call whose budget it spent
    and holds by the call's return: measured at ``c810333d``, the wait returned within a
    millisecond on every cell, so its default bound costs nothing and no CI stall can cut it
    short. A sink whose latch never holds fails the calls' own assertions instead, after
    :data:`HOLD` seconds.

    Returns, per call, its duration and what it raised, or for ``deliver`` its verdict.
    """
    assert cell.next_refused is not None
    if "abandoned" in cell.next_refused:
        _wait_for_monotonic(returned + P)
    else:
        _wait_until(lambda: sink._latched() or sink._publish_stuck())
    holding = threading.Event()
    release = threading.Event()

    def hold() -> None:
        with sink._lock:
            holding.set()
            release.wait(HOLD)

    holder = threading.Thread(target=hold)
    holder.start()
    assert holding.wait(2.0)
    verdicts: list[object] = []
    try:
        emitted = _timed(lambda: sink.emit([{"n": "next"}]))
        delivered = _timed(lambda: verdicts.append(sink.deliver([{"n": "a"}, {"n": "b"}])))
        flushed = _timed(sink.flush)
    finally:
        release.set()
        holder.join(5.0)
    return {
        "emit": emitted,
        "deliver": (delivered[0], delivered[1] or (verdicts[0] if verdicts else None)),
        "flush": flushed,
    }


def _young_call(sink: NATSSink, fake: MatrixFake, returned: float) -> BaseException | None:
    """Makes the young-window cell's call half way through the window and returns what it raised.

    The release of the abandoned publish is armed on the loop from inside the call's own wait,
    :data:`YOUNG_RELEASE` after it begins, through an instance wrapper on ``_await_stuck``. A call
    the runner made late is therefore measured from its own start, and a call refused before it
    reaches the loop arms nothing, so the cell's release step releases the publish instead.
    """
    real = sink._await_stuck

    async def armed() -> bool:
        assert fake.release is not None
        asyncio.get_running_loop().call_later(YOUNG_RELEASE, fake.release.set)
        return await real()

    _wait_for_monotonic(returned + YOUNG_ENTRY)
    sink._await_stuck = armed  # type: ignore[method-assign]
    try:
        return _timed(lambda: sink.emit([{"n": "young"}]))[1]
    finally:
        del sink._await_stuck


def _close_quietly(sink: NATSSink) -> None:
    with contextlib.suppress(Exception):
        sink.close()


@pytest.mark.parametrize("cell_id", sorted(CELLS))
def test_matrix_cell(cell_id: str, monkeypatch, capsys) -> None:
    cell = CELLS[cell_id]
    if cell.ceiling is not None:
        monkeypatch.setattr(nats_sink_module, "DEFAULT_ACK_TIMEOUT", cell.ceiling)
    sink, fake = _make(cell, monkeypatch)
    try:
        if cell.prelude:
            sink.emit([{"n": "prelude"}])
            if cell.fake.get("park") and cell.fake.get("silent_after") is None:
                assert _wait_until(lambda: sink._probe is None or sink._probe[0].done())
            else:
                assert _wait_until(lambda: sink._latched() or sink._publish_stuck()), (
                    f"{cell_id}: the prelude left neither latch held"
                )
        capsys.readouterr()
        pings_before = fake.calls.count("flush")
        queued: list[tuple[float, BaseException | None]] = []
        waiter = None
        if cell.queued_refused:
            outcome: list[tuple[float, BaseException | None]] = []
            returned_at: list[float] = []

            def stalled() -> None:
                outcome.append(_timed(_run(sink, cell.call)))
                returned_at.append(time.monotonic())

            caller = threading.Thread(target=stalled)
            caller.start()
            assert _wait_until(
                lambda: bool(fake.calls[pings_before:]) or fake.calls.count("publish") > 0
            )
            waiter = threading.Thread(
                target=lambda: queued.append(_timed(lambda: sink.emit([{"n": "queued"}])))
            )
            waiter.start()
            caller.join(10.0)
            waiter.join(10.0)
            elapsed, error = outcome[0]
            returned = returned_at[0]
        else:
            elapsed, error = _timed(_run(sink, cell.call))
            returned = time.monotonic()
        losses = sink.losses()
        pings = fake.calls.count("flush") - pings_before
        cancelled = fake.cancelled_flushes
        lines = _lost_lines(capsys.readouterr().err)

        if cell.raises is None:
            assert error is None, f"{cell_id}: {error!r}"
        else:
            assert isinstance(error, cell.raises), f"{cell_id}: {error!r}"
            assert re.search(cell.match, str(error)), f"{cell_id}: {error}"
            assert "wedged" not in str(error), f"{cell_id}: the backstop fired: {error}"
        assert losses == SinkLosses(dropped=0, failed=cell.failed), f"{cell_id}: {losses}"
        assert lines == [f"log-foundry: lost {n} event(s); {why}" for n, why in cell.lines], lines
        if cell.pings is not None:
            assert pings == cell.pings, f"{cell_id}: {pings} PING(s), {fake.calls}"
        assert elapsed <= P + 1.0 or cell.call == "close", f"{cell_id}: {elapsed:.2f}s"
        if cell.call == "close":
            assert elapsed <= D + LOOP_JOIN_TIMEOUT + 0.5, f"{cell_id}: close {elapsed:.2f}s"
            if cell.owned:
                assert "close" in fake.calls
            else:
                assert "close" not in fake.calls, f"{cell_id}: SPEC-118 FR-001, left open"
            assert not sink._thread.is_alive(), f"{cell_id}: the loop thread outlived close()"
        else:
            assert cancelled == 0, f"{cell_id}: the sink cancelled a PONG wait"
        if cell.queued_refused:
            q_elapsed, q_error = queued[0]
            assert isinstance(q_error, SinkDeliveryError), f"{cell_id}: queued {q_error!r}"
            assert q_elapsed <= cell.queued_bound, f"{cell_id}: queued caller {q_elapsed:.2f}s"
        if cell.next_refused is not None:
            nexts = _refused_while_locked(sink, cell, returned)
            n_elapsed, n_error = nexts["emit"]
            assert isinstance(n_error, SinkDeliveryError), f"{cell_id}: next {n_error!r}"
            assert re.search(cell.next_refused, str(n_error)), f"{cell_id}: next {n_error}"
            assert n_elapsed < NEXT_BOUND, f"{cell_id}: next caller {n_elapsed:.3f}s"
            d_elapsed, verdict = nexts["deliver"]
            outcomes = getattr(verdict, "outcomes", None)
            assert outcomes == (Outcome.RETRYABLE,) * 2, f"{cell_id}: next deliver {verdict!r}"
            assert d_elapsed < NEXT_BOUND, f"{cell_id}: next deliver {d_elapsed:.3f}s"
            f_elapsed, f_error = nexts["flush"]
            assert isinstance(f_error, SinkDeliveryError), f"{cell_id}: next flush {f_error!r}"
            assert re.search(cell.next_refused, str(f_error)), f"{cell_id}: next flush {f_error}"
            assert f_elapsed < NEXT_BOUND, f"{cell_id}: next flush {f_elapsed:.3f}s"
        if cell.young_refused is not None:
            young = _young_call(sink, fake, returned)
            assert isinstance(young, SinkDeliveryError), (
                f"{cell_id}: young caller not refused: {young!r}"
            )
            assert re.search(cell.young_refused, str(young)), f"{cell_id}: young {young}"
        if cell.released_accepts:

            async def release() -> None:
                assert fake.release is not None
                fake.release.set()

            _on_loop(sink, release())
            assert _wait_until(lambda: not sink._publish_stuck()), f"{cell_id}: latch held"
            assert _wait_until(lambda: sink._stuck == ()), (
                f"{cell_id}: a finished publish was left in the latch's record, which then grows "
                "by one task per abandoned publish for the life of an outage"
            )
            fake.answering = True
            fake.silent_after = None
            after = _timed(lambda: sink.emit([{"n": "after"}]))[1]
            assert after is None, f"{cell_id}: not accepted after the release: {after!r}"
    finally:
        if waiter is not None:
            waiter.join(5.0)
        _close_quietly(sink)


# --- Degenerate rows -----------------------------------------------------------------------------


@pytest.mark.parametrize("value", [0, -1, float("inf"), float("nan")], ids=repr)
def test_matrix_publish_timeout_that_bounds_nothing_falls_back(monkeypatch, value) -> None:
    sink, _fake, _ = _build(monkeypatch, publish_timeout=value)
    try:
        assert sink.publish_timeout == DEFAULT_PUBLISH_TIMEOUT
        sink.emit([{"n": 0}])
        assert sink.losses() == SinkLosses(dropped=0, failed=0)
    finally:
        sink.close()


@pytest.mark.parametrize("js", [False, True], ids=["core", "js"])
def test_matrix_publish_timeout_at_its_floor_refuses_and_counts_nothing(
    monkeypatch, capsys, js: bool
) -> None:
    # The smallest positive budget leaves no time for the probe's PONG: a refusal, reported to
    # the worker and counted nowhere, never a publish the sink then has to guess about. The PONG
    # is held for FLOOR_PONG_DELAY, so a sink that waited for the probe instead of refusing at
    # once takes at least that long, and the bound sits half of it clear of both outcomes.
    sink, fake, _ = _build(
        monkeypatch,
        factory=lambda: MatrixFake(first_pong_delay=FLOOR_PONG_DELAY),
        publish_timeout=1e-9,
        jetstream=js,
    )
    try:
        elapsed, error = _timed(lambda: sink.emit([{"n": 0}]))
        assert elapsed < FLOOR_PONG_DELAY / 2, (
            f"the refusal took {elapsed:.3f}s: it waited for the probe's PONG"
        )
        assert isinstance(error, SinkDeliveryError) and "wedged" not in str(error), error
        assert sink.losses() == SinkLosses(dropped=0, failed=0)
        assert "publish" not in fake.calls
        assert _lost_lines(capsys.readouterr().err) == []
    finally:
        _close_quietly(sink)


@pytest.mark.parametrize("value", [0, -1, float("inf"), float("nan")], ids=repr)
def test_matrix_drain_timeout_that_bounds_nothing_falls_back(monkeypatch, value) -> None:
    sink, _fake, module = _build(
        monkeypatch, factory=lambda: MatrixFake(silent_after=0), drain_timeout=value
    )
    assert sink._drain_timeout == DEFAULT_CLOSE_TIMEOUT
    assert "drain_timeout" not in module.calls[0][1], "SPEC-118 FR-004: a fallback is not sent"
    elapsed, error = _timed(sink.close)
    assert isinstance(error, TimeoutError) and "closing PING" in str(error), error
    assert elapsed <= DEFAULT_CLOSE_TIMEOUT + LOOP_JOIN_TIMEOUT + 0.5, f"{elapsed:.2f}s"
    assert not sink._thread.is_alive()


class NoCloseNoFlushNATS:
    """A client offering ``publish`` alone."""

    def __init__(self) -> None:
        self.calls: list[str] = []

    async def publish(self, subject: str, payload: bytes) -> None:
        self.calls.append("publish")


@pytest.mark.parametrize("owned", [True, False], ids=["owned", "injected"])
@pytest.mark.parametrize(
    "factory",
    [CounterlessFakeNATS, HostileCounterNATS, FlushlessFakeNATS, NoCloseNoFlushNATS],
    ids=["no-pending-counter", "pending-counter-raises", "no-flush", "no-flush-no-close"],
)
def test_matrix_a_client_missing_a_capability_is_never_refused_for_it(
    monkeypatch, capsys, factory, owned: bool
) -> None:
    # The sink does not invent a loss or a refusal for a capability the client never claimed:
    # every call returns, nothing is counted, nothing is announced, and the loop thread ends.
    if owned:
        sink, client, _ = _build(monkeypatch, factory=factory, publish_timeout=CAPABILITY_BUDGET)
    else:
        client = factory()
        sink = NATSSink("logs", client=client, publish_timeout=CAPABILITY_BUDGET)
    assert sink._drain_timeout == CAPABILITY_BUDGET, "the close runs under the same budget"
    outcomes = [
        _timed(lambda: sink.emit([{"n": i} for i in range(3)])),
        _timed(sink.flush),
        _timed(sink.close),
    ]
    for elapsed, error in outcomes:
        assert error is None, error
        assert elapsed < CAPABILITY_BUDGET / 2, f"{elapsed:.3f}s"
    assert client.calls.count("publish") == 3
    assert sink.losses() == SinkLosses(dropped=0, failed=0)
    assert _lost_lines(capsys.readouterr().err) == []
    assert not sink._thread.is_alive()


def test_matrix_backstop_expiry_on_a_finished_future_still_closes(monkeypatch) -> None:
    # The backstop's bounded wait can report expiry for a coroutine that finished on the last
    # tick; close() must take the outcome, mark the sink closed and stop the loop, so a second
    # close() does not reach the client again.
    real_submit = NATSSink._submit

    class ExpiredButDone:
        def __init__(self, inner: Any) -> None:
            self._inner = inner
            self.first = True

        def result(self, timeout: float | None = None) -> Any:
            if timeout is not None and self.first:
                self.first = False
                self._inner.result(timeout)
                raise TimeoutError("the bound expired on a finished future")
            return self._inner.result(timeout)

        def done(self) -> bool:
            return self._inner.done()

    monkeypatch.setattr(
        NATSSink, "_submit", lambda self, coro: ExpiredButDone(real_submit(self, coro))
    )
    sink, fake, _ = _build(monkeypatch)
    error = _timed(sink.close)[1]
    assert error is None, f"a finished close() read as a wedged loop: {error!r}"
    assert sink._closed and not sink._thread.is_alive()
    sink.close()
    assert fake.calls.count("close") == 1


def test_matrix_a_client_close_that_swallows_a_cancel_ends_inside_the_sequence(
    monkeypatch,
) -> None:
    # Step two's cancel must be delivered before step three cancels again: two cancels made before
    # a task next runs coalesce, and a client that swallows one (the driver's `_close` does)
    # would then be ended only by the loop's stop.
    ended_in_sequence: list[bool] = []
    real_close_on_loop = NATSSink._close_on_loop

    async def spy(self: NATSSink) -> Any:
        outcome = await real_close_on_loop(self)
        ended_in_sequence.append(self._client.close_ended)
        return outcome

    monkeypatch.setattr(NATSSink, "_close_on_loop", spy)
    sink, fake, _ = _build(
        monkeypatch, factory=lambda: MatrixFake(hold_close=True), drain_timeout=D
    )
    elapsed, error = _timed(sink.close)
    assert error is None, error
    assert elapsed <= D + LOOP_JOIN_TIMEOUT + 0.5, f"{elapsed:.2f}s"
    assert fake._cancels_swallowed == 1
    assert ended_in_sequence == [True], "step three's cancel merged into step two's"


def test_matrix_a_liveness_ping_never_confirms_the_buffer(monkeypatch) -> None:
    # A PING sent over an undrained buffer may have overtaken the publishes. Here the buffer then
    # drains and that PING's PONG lands during a flush: the flush takes it as liveness only and
    # confirms with a fresh PING sent after the drain. The probe an undrained emit leaves behind
    # is already a budget old, so the young one is sent through the sink's own `_send_probe` on
    # the loop, over the still-parked buffer, once the left-behind one is answered.
    sink, fake, _ = _build(
        monkeypatch, factory=lambda: MatrixFake(silent_after=1, park=True), publish_timeout=P
    )
    try:
        sink.emit([{"n": 1}])
        assert fake.pubs_at_ping == [0, 0]

        async def young_liveness_probe() -> None:
            assert sink._probe is not None
            fake.deliver_pong()
            await asyncio.wait({sink._probe[0]}, timeout=2.0)
            assert sink._outstanding_probe() is None
            sink._send_probe()

        _on_loop(sink, young_liveness_probe())
        assert fake.pubs_at_ping == [0, 0, 0]

        async def drain_and_answer_late() -> None:
            fake.flusher_parked = False
            fake._run_flusher()
            fake.silent_after = None
            fake.answering = True
            asyncio.get_running_loop().call_later(0.1, fake.deliver_pong)

        _on_loop(sink, drain_and_answer_late())
        error = _timed(sink.flush)[1]
        assert error is None, error
        assert fake.pubs_at_ping == [0, 0, 0, 1], "the confirmation must be sent after the drain"
    finally:
        _close_quietly(sink)


def test_matrix_an_abandoned_injected_flush_is_not_cancelled_and_does_not_latch() -> None:
    # The injected flush is a PONG wait: abandoned at the budget, left running, and the sink stays
    # open and accepts the next emit, because nothing queues behind a PONG wait.
    fake = MatrixFake(silent_after=0)
    sink = NATSSink("logs", client=fake, publish_timeout=P)
    try:
        elapsed, error = _timed(sink.flush)
        _on_loop(sink, asyncio.sleep(0.01))
        assert isinstance(error, SinkDeliveryError) and "did not return" in str(error), error
        assert P <= elapsed < P + 0.5, f"{elapsed:.2f}s"
        assert fake.cancelled_flushes == 0, "the sink cancelled the injected flush's PONG wait"
        assert _timed(lambda: sink.emit([{"n": 1}]))[1] is None
    finally:
        _close_quietly(sink)


# --- The timing rule, held on the source ---------------------------------------------------------


def test_every_driver_timeout_ends_inside_the_sinks_wait_or_outlives_it_by_design() -> None:
    """``DRIVER_DEADLINE_MARGIN``'s rule, checked on the AST rather than trusted.

    Every ``timeout=`` the sink hands a driver call is either ``_driver_timeout(...)`` (an expiry
    the driver must raise inside the sink's wait) or :data:`PROBE_FLUSH_TIMEOUT` (a PONG wait that
    must outlive it). The sink's own waits (``asyncio.wait``) are the other side of the rule and
    may take any bound. The roster of driver sites is pinned, so a new one fails here until it is
    routed and added.
    """
    source = pathlib.Path(nats_sink_module.__file__).read_text(encoding="utf-8")
    sites = []
    for node in ast.walk(ast.parse(source)):
        if not isinstance(node, ast.Call):
            continue
        callee = ast.unparse(node.func)
        for keyword in node.keywords:
            if keyword.arg != "timeout" or callee == "asyncio.wait":
                continue
            value = ast.unparse(keyword.value)
            assert value == "PROBE_FLUSH_TIMEOUT" or value.startswith("_driver_timeout("), (
                f"{callee}(timeout={value}) does not route through the timing rule"
            )
            sites.append((callee, value.split("(")[0]))
    assert sorted(sites) == [
        ("self._client.flush", "PROBE_FLUSH_TIMEOUT"),
        ("target.publish", "_driver_timeout"),
    ], sites


@pytest.mark.parametrize("remaining", [1e-9, 1e-3, 0.05, 0.1, 0.4, 10.0])
def test_a_driver_timeout_is_positive_and_strictly_inside_what_remains(remaining: float) -> None:
    timeout = nats_sink_module._driver_timeout(remaining, nats_sink_module.DEFAULT_ACK_TIMEOUT)
    assert 0 < timeout < remaining
    assert timeout <= nats_sink_module.DEFAULT_ACK_TIMEOUT
    if remaining >= 2 * nats_sink_module.DRIVER_DEADLINE_MARGIN:
        assert remaining - timeout >= nats_sink_module.DRIVER_DEADLINE_MARGIN - 1e-12


def test_matrix_an_orphan_level_call_waits_out_a_young_window_and_is_refused_at_once_after_it(
    capsys,
) -> None:
    """FR-002 AC9 (SPEC-104): the orphan path, on the application's thread, meets the same rule.

    A level call with no span reaches the sink on the caller's own thread. Made in the young
    window it waits for the window's end and is refused there; made after it, it is refused
    before the lock at once. Each refused call is one ``orphan_lost``, and the ledger balances.

    **SPEC-114 FR-002 moved the abandoning call's count.** Its event is keyed (assembly mints a
    ``log_id``), so its abandoned JetStream publish is answered ``RETRYABLE`` and marked rather
    than an ``UNKNOWN`` that settles: the orphan path's one round then ends with nothing accepted
    and the run fails, so that call is an ``orphan_lost`` too, where before SPEC-114 it settled and
    the sink counted it. Three ``orphan_lost`` in all, where SPEC-104 saw two.
    """
    fake = MatrixFake(block_at=0)
    sink = NATSSink("logs", client=fake, jetstream=True, publish_timeout=ORPHAN_BUDGET)
    log_foundry.configure(sink=sink)
    try:
        log_foundry.info("abandoning")
        stalled_returned = time.monotonic()
        log_foundry.info("young")
        young_returned = time.monotonic()
        _wait_for_monotonic(stalled_returned + ORPHAN_BUDGET)
        aged_elapsed = _timed(lambda: log_foundry.info("aged"))[0]
        health = log_foundry.health()
    finally:

        async def release() -> None:
            if fake.release is not None:
                fake.release.set()

        _on_loop(sink, release())
        _close_quietly(sink)
    capsys.readouterr()

    assert young_returned - stalled_returned <= ORPHAN_BUDGET + CALL_SLACK, (
        f"the young call returned {young_returned - stalled_returned:.2f}s after the abandoning one"
    )
    assert aged_elapsed < NEXT_BOUND, f"the aged call took {aged_elapsed:.3f}s"
    assert health.orphan_lost == 3, health
    assert health.events.unaccounted == 0, health.events


def _stall_cells() -> list[str]:
    """The cells whose next, queued or young caller carries a bound (for the module docstring)."""
    return [
        k for k, c in CELLS.items() if c.next_refused or c.queued_refused or c.young_refused
    ]


def test_the_matrix_covers_each_axis() -> None:
    # A guard on the corpus itself: a refactor that silently drops a dimension shows here.
    calls = {c.call for c in CELLS.values()}
    assert calls == {"emit1", "emit3", "flush", "close"}
    assert {(c.owned, c.js) for c in CELLS.values()} == {
        (True, False),
        (True, True),
        (False, False),
        (False, True),
    }
    assert len(_stall_cells()) >= 15
