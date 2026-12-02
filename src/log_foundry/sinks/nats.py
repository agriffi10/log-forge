"""NATSSink — publish events to a NATS subject, optionally via JetStream (arch §8, SPEC-010)."""

from __future__ import annotations

import asyncio
import json
import os
import threading
import time
from typing import TYPE_CHECKING, Any, NamedTuple, TypeVar

from log_foundry import _diag
from log_foundry.sanitize import _int_text
from log_foundry.sinks import _engine
from log_foundry.sinks._args import refuse_with_injected
from log_foundry.sinks._classify import may_have_landed
from log_foundry.sinks._engine import When, emit_via_deliver, run_context
from log_foundry.sinks._extras import import_extra
from log_foundry.sinks._refusal import final_refusal
from log_foundry.sinks._retry import exact_int, exact_seconds, seconds_text, usable_timeout
from log_foundry.sinks.base import SinkDeliveryError, SinkLosses
from log_foundry.sinks.verdict import Outcome, SinkCounters, Verdict

if TYPE_CHECKING:
    import concurrent.futures
    from collections.abc import Callable, Coroutine

__all__ = ["NATSSink"]

T = TypeVar("T")

DEFAULT_PUBLISH_TIMEOUT = 10.0
"""Seconds one whole :meth:`NATSSink.emit` may spend publishing (SPEC-047 FR-001).

A budget for the **batch**, not for an event. Under JetStream each publish awaits an ack bounded by
the driver's own timeout, and applying that per item is ``n x timeout``, which is not a bound --
measured, five events against a stalled server cost 25.01 s, and ~~``Worker._final_drain`` hands
the process's exit backlog over as a single batch (SPEC-038 measured 5,980 events)~~ — since
SPEC-090 FR-002 ``Worker._final_drain`` sends the exit backlog in batches by the steady drain's
rule, none above 1,000 events unless it holds at most ``batch_size`` submissions, and a batch of
up to 1,000 events is still a batch whose acks a per-item bound would multiply.

**Since SPEC-114 FR-005 it bounds one round, and** ``emit`` **makes up to two.** The worker
never calls ``emit`` on this sink, so the arithmetic below holds for a ``NATSSink`` the worker
holds bare or under ``FilteringSink`` or ``TransformSink``. Under ``MultiSink``, and under
``configure(sink_factory=)``, whose ``_FactorySink`` offers no ``deliver``, the worker calls
``emit``, so each attempt there can take two ``publish_timeout``s and the exit can overrun the
``shutdown()`` budget by up to four, beside the other children's time.

It is spent inside ``_lifecycle.DEFAULT_SHUTDOWN_TIMEOUT`` (30.0): ``Worker.shutdown`` joins the
drain thread against that deadline and ~~``_final_drain``'s single emit runs~~ ``_final_drain``'s
exit batches run on that thread, and an expired join leaves the sink **open** by SPEC-027 FR-004,
so ``close()`` never drains the client's outbound buffer.

**The exit drain fits the join, and the arithmetic is stated rather than assumed.** Qualified
(SPEC-105): the headline holds for this sink because one ``publish_timeout`` bounds a whole call,
which the arithmetic below rests on. The worker's exit budget alone does not make it true of every
sink: it predicts each attempt from the longest seen and, since SPEC-105, holds a later exit
batch to what the last delivered one's rate fits in the time left, so a sink that slows during the
exit, a retry after a call that failed at once, and a first exit batch longer than the budget can
still overrun it (``architecture.md`` §13, "The exit drain predicts an attempt from the longest it has
seen…"). ``Worker._emit`` retries a failing batch up to ``max_retries + 1`` times -- four at
the default -- and its inter-attempt wait returns immediately once the stop event is set, which it
is for the whole of the exit drain. This deadline deliberately does not consult that event (a
shutdown shortens a wait and never skips work), so on its own the sequence would cost
``(max_retries + 1) x publish_timeout``, 40 s against a 30 s join. Since SPEC-062 the worker
declines a retry predicted to end after the ``shutdown()`` deadline, so the exit drain's worst
case is bounded by the
``shutdown()`` budget plus up to two ``publish_timeout``s -- the emit in flight when the budget
runs out, and the first attempt of ~~a tail batch~~ the exit drain's first batch, which is never
declined -- and at these defaults the third attempt is declined at 20 s and ``close()`` runs. Since
SPEC-090 FR-003 the exit drain sends several batches, and only its first batch's first attempt is
never declined: a later batch's first attempt is made only when the longest attempt any exit batch
has made predicts it fits, and one that outlasts that prediction is itself the emit in flight when
the budget runs out, so the bound stands. That rests on one emit costing at most
``publish_timeout``, which SPEC-061 keeps: its liveness and confirmation round trips and each
publish are waited under the emit's one deadline. The only overrun is :data:`CALL_SLACK`, the
backstop for a loop a driver has wedged, and it fires once: the sink then closes itself, so every
later attempt is refused at once. Ten is chosen on
the size of the improvement: the same path was *unbounded* before this bound, 8.3 hours for a
5,980-event backlog at 5 s an event.
"""

DEFAULT_ACK_TIMEOUT = 5.0
"""Ceiling on any one JetStream publish's ack wait, in seconds (SPEC-047 FR-001).

A constant of this module's own rather than a value read from the driver: the sink builds its
context with a bare ``self._client.jetstream()``, so ``JetStreamContext``'s ``timeout`` is its
constructor default and is not readable back off the object. It mirrors that default, and every
publish is given ~~``min(DEFAULT_ACK_TIMEOUT, remaining budget)``~~ the lesser of this and the
remaining budget less :data:`DRIVER_DEADLINE_MARGIN` (:func:`_driver_timeout`, diff review frame
3) -- so a divergence can only ever make the per-publish timeout smaller than the driver would
have used, never larger.
"""

DEFAULT_CLOSE_TIMEOUT = 1.0
"""Seconds :meth:`NATSSink.close` gives its own sequence when no ``drain_timeout`` was passed.

Chosen so that this plus :data:`LOOP_JOIN_TIMEOUT` equals ``_lifecycle.DEFAULT_CLOSER_GRACE``
(2.0): a close that fits the grace is not cut by the exit, and a longer one would be. Nothing
uncounted rides on the round trip this deadline bounds, because SPEC-061 FR-003 leaves every core
batch either confirmed or counted before ``emit`` returns, so an expired close loses no event that
``losses()`` does not already report. A caller who passes a larger ``drain_timeout`` accepts a
close the exit may cut (SPEC-061 FR-004).
"""

PROBE_FLUSH_TIMEOUT = 600.0
"""Seconds the driver's own ``wait_for`` inside a probe may run before it cancels the PONG future.

The sink never cancels a PONG wait the server may still answer (SPEC-061 M3): a late PONG landing
on a cancelled future raises inside the driver's reader and ends it while the status stays
CONNECTED, after which every ``flush()`` returns without a round trip. The probe runs the driver's
public ``flush(timeout=...)``, whose only cancellation is its own inner ``wait_for``, so this value
must **exceed** ``ping_interval x (max_outstanding_pings + 1)``: the loop time by which the
driver's ping task has declared a silent connection stale and ended it, 120 s x (2 + 1) = 360 s
at the driver's defaults (M1). A PONG can only arrive on the connection its PING left on, and that
connection ends no later than 360 s into a stall, so by the time this inner bound could cancel the
future there is no PONG left that could arrive for it. An injected client built with a longer
``ping_interval`` falls outside the argument, and an injected client is never probed.
"""

CALL_SLACK = 1.0
"""Seconds the backstop adds to a bound the coroutine already enforces on itself (SPEC-061 FR-001).

A caller never waits on the loop without a limit. ``emit`` and ``flush`` wait ``publish_timeout``
plus this, ``close`` waits its deadline plus this, and each coroutine honours its own deadline well
inside that, so the margin only has to cover loop scheduling. When it expires the loop is treated
as wedged by a driver and is not recovered: the sink marks itself closed, stops the loop and joins
the thread under :data:`LOOP_JOIN_TIMEOUT`, because a hung application thread is the one outcome
this library must never produce and a duplicate publish is the safer error beside it.
"""

LOOP_JOIN_TIMEOUT = 1.0
"""Seconds :meth:`NATSSink.close` and the backstop wait for the loop thread to end (SPEC-061).

Enough for the cancellation callbacks the close scheduled to run and the loop to stop, and no
more: the close coroutine has already waited for the client under its own deadline, so a join
that waited longer would defeat FR-004's bound. A thread still alive when the join expires is
abandoned as a daemon and its loop is left unclosed, since a running loop cannot be closed. The
stated worst case for a close is its deadline plus :data:`CALL_SLACK` plus this.
"""

PENDING_POLL = 0.005
"""Seconds between reads of the driver's ``pending_data_size`` while a round trip waits for zero.

The driver writes a PING straight to the transport while publishes wait in its pending buffer
for the flusher, so a PING sent while that buffer is non-empty overtakes the publishes and its
PONG confirms nothing about them (SPEC-061, review finding 1: reproduced on CPython 3.12.12, the
server had parsed 133 of 400 publishes when it answered). Before a confirming round trip the sink
therefore waits, inside its deadline, until the counter reads zero, polling at this step on a
timed yield rather than a busy spin. Small enough that the wait adds at most this to a healthy
round trip; large enough that a 10 s budget is a few thousand reads, not a spin.
"""

DRIVER_DEADLINE_MARGIN = 0.05
"""Seconds by which a timeout the sink hands the driver ends before the sink's own wait on it.

**The one timing rule every wait in this module follows, stated here and applied through
:func:`_driver_timeout`.** When the sink waits on a driver call that carries a timeout of its own,
and the driver's expiry is meant to be *reported* -- a JetStream ack wait raises, the publish is
counted as raised, and a batch in which nothing landed goes back to the worker for its retry --
the driver's timeout must end strictly inside the sink's wait. Two timers due at the same instant
are decided by the order they were armed, and the sink arms its ``asyncio.wait`` before the
driver's task has even started, so a driver timeout *equal* to the sink's remaining budget loses
the tie every time: the driver's raise is never seen, and the publish reads as one that never
returned (diff review frame 3, finding 1: against a real server at ``publish_timeout=1.0``, 0 of 4
ack-starved emits raised, where before SPEC-061 all did). The margin only has to cover the loop
scheduling between the two timers. Its mirror is :data:`PROBE_FLUSH_TIMEOUT`, a driver timeout
that deliberately *outlives* every sink wait, because a PONG wait must never be cancelled.

~~The second half of the rule is for latches: each ages from the start of the call whose budget
the stall spent, not from when the sink noticed it (:meth:`NATSSink._confirm`), so the latch holds
for the very next caller and a stall costs one caller one budget.~~ **Superseded by SPEC-114
FR-004:** the second half of the rule is for latches, and every latch ages from the instant its
evidence was left: the abandoned-publish latch from the abandonment (below), and the PING latch
from the instant its PING was sent, the probe :meth:`NATSSink._confirm` leaves behind included. So
a call made within one ``publish_timeout`` of that instant waits on the evidence, for at most the
rest of the window, and only a call made after the window is refused at once: a stall costs its
callers one window in all, not one budget each. M1, against a real server whose peer stopped
reading, on 3.12.12: a stall of 1.2 budgets lost 163 to 173 of 900 events with the left-behind
probe dated from the start of its call, and none dated from its send.

**The first latch to age from its evidence, the abandoned-publish latch** (SPEC-104 FR-001): it
ages from the instant the publish was abandoned, not from the start of the call whose budget it
spent. An abandonment happens
at that call's deadline, so a latch dated from the call's start would already be one window old
the instant it was armed and would refuse the very next caller at once, which is what lost a whole
batch to a stall only a little longer than one budget: the worker's rounds of a batch are 0.01 to
0.04 s apart, and none at the stop. Dated from the abandonment, a call made within one
``publish_timeout`` of it waits on the loop for that publish until the window ends
(:meth:`NATSSink._await_stuck`), and only a call made after the window is refused at once, so a
stall still costs its callers one window in all rather than one budget each.
"""

RESUME_FLOOR = 0.25
"""Fraction of ``publish_timeout`` a round or flush needs left after waiting (SPEC-114 FR-003).

When :meth:`NATSSink._await_stuck` actually waited, because a publish abandoned at an earlier
deadline was still pending, and that publish finished, the call goes on with what remains of its
own deadline. A round left with less than this fraction of its budget is refused whole,
``RETRYABLE``, with nothing published and no counter moved, and a ``flush()`` raises rather than
attempting the client's flush or a confirmation; the worker's next round resends the batch with a
fresh budget. Without it a round that waited into the last milliseconds of its budget published
into that sliver and abandoned its next healthy publish too. It also keeps the ordering the latch
exists for: such a second abandonment is a publish pending when the next round would publish.

P1's grid (an injected JetStream double, a 0.4 s budget, the first publish taking 1.9 to 2.0
budgets, three runs a cell): a second, false ``JetStream publish abandoned`` line in 14 of 15 runs
with no floor, 6 of 15 at 0.05 of the budget, 2 of 15 at 0.1, and 0 of 15 at 0.25, with no
measurable cost in any cell. Against a real server a healthy round after the wait costs about
1 ms at the median, 108 ms at worst and 135 ms end to end, at load averages of 60 to 79 on 10
cores (M3), so at the 10 s default the floor, 2.5 s, is far above a healthy round. A refused round
costs no time beyond the wait SPEC-104 already makes, and ends inside the call's own deadline.
"""

_LOOP_THREAD_NAME = "log-foundry-nats-loop"
"""The name of the daemon thread that runs a sink's event loop for the sink's whole life."""


def _judge_connect_timeout(value: float | None) -> float | None:
    """Judges ``connect_timeout``: refuses one that never connects, floors an unbounded one.

    nats-py gives each connection attempt this long through ``asyncio.wait_for`` (SPEC-118 FR-004,
    measured as M1 against a real server). ``0``, a negative and ``nan`` never connected to a
    healthy server, and on macOS 3.13 a ``nan`` killed the sink's loop thread inside ``kqueue``,
    after which the constructor waited without end; so they are refused. ``inf``, or a value above
    ``threading.TIMEOUT_MAX``, connected to a healthy server and waited without end on one that
    accepted the connection and never answered; so it is floored. A floored value is not
    forwarded, and the driver applies its own default exactly as for ``None``: the sink keeps no
    copy of a nats-py constant that could drift. The test is ``not exact > 0`` so that ``nan``,
    which compares false to everything, is refused rather than slipping through.

    Args:
      value: The caller's ``connect_timeout``, or ``None``.

    Returns:
      The exact number to forward, or ``None`` to forward nothing.

    Raises:
      TypeError: Through :func:`~log_foundry.sinks._retry.exact_seconds`, for a non-number.
      ValueError: For ``0``, a negative or ``nan``.
    """
    if value is None:
        return None
    exact = exact_seconds(value, "connect_timeout", "NATSSink")
    if not exact > 0:
        raise ValueError(
            f"NATSSink connect_timeout must be a positive number of seconds, not "
            f"{seconds_text(exact)}; no connection attempt completes within it"
        )
    if exact > threading.TIMEOUT_MAX:
        return None
    return exact


def _judge_reconnect_time_wait(value: float | None) -> float | None:
    """Judges ``reconnect_time_wait``: floors a negative or ``nan`` to ``0``, an unbounded one away.

    nats-py sleeps this long before retrying a server it tried recently, only when ``now <
    last_attempt + wait`` (``aio/client.py:1572``), so a negative and ``nan`` behaved exactly as
    the documented ``0`` (M1: 0.05 s and 0.06 s against 0.06 s for ``0``, against an unreachable
    server). They are floored to that ``0``, which is forwarded, as ``RotatingFileSink`` floors
    ``max_bytes=-1`` to ``0``; flooring to the driver's 2 s default instead would change how a
    working configuration behaves. ``inf``, or a value above ``threading.TIMEOUT_MAX``, made the
    constructor wait without end against an unreachable server whatever
    ``max_reconnect_attempts`` said, so it is floored and not forwarded (SPEC-118 FR-004).

    Args:
      value: The caller's ``reconnect_time_wait``, or ``None``.

    Returns:
      The exact number to forward, ``0`` for a negative or ``nan``, or ``None`` to forward
      nothing.

    Raises:
      TypeError: Through :func:`~log_foundry.sinks._retry.exact_seconds`, for a non-number.
    """
    if value is None:
        return None
    exact = exact_seconds(value, "reconnect_time_wait", "NATSSink")
    if not exact >= 0:
        return 0
    if exact > threading.TIMEOUT_MAX:
        return None
    return exact


def _judge_drain_timeout(value: float | None) -> float | None:
    """Judges ``drain_timeout``: the close's own deadline, forwarded only when it bounds it.

    nats-py reads this option only in ``Client.drain()``, which the sink has not called since
    SPEC-061, and it is refused beside ``client=``, so the forwarded value bounds nothing and
    every value of the type works (SPEC-118 FR-004). What it does bound is the sink's own close
    deadline, through :func:`~log_foundry.sinks._retry.usable_timeout`, called here by name and
    exactly once. A value that call replaces with :data:`DEFAULT_CLOSE_TIMEOUT` (``0``, a
    negative, ``nan``, ``inf`` or one above ``threading.TIMEOUT_MAX``) is floored and no longer
    forwarded. The test is identity, ``judged is exact``, not equality, so a caller's ``1.0``,
    equal to the default, is still forwarded: ``usable_timeout`` returns the very number it was
    given when it keeps it.

    Args:
      value: The caller's ``drain_timeout``, or ``None``.

    Returns:
      The exact number to forward and use as the close deadline, or ``None`` for neither.

    Raises:
      TypeError: Through :func:`~log_foundry.sinks._retry.exact_seconds`, for a non-number.
    """
    if value is None:
        return None
    exact = exact_seconds(value, "drain_timeout", "NATSSink")
    judged = usable_timeout(exact, DEFAULT_CLOSE_TIMEOUT)
    return exact if judged is exact else None


def _driver_timeout(remaining: float, ceiling: float) -> float:
    """Returns the timeout to give the driver for a wait the sink bounds by ``remaining``.

    The lesser of ``ceiling`` and ``remaining`` less :data:`DRIVER_DEADLINE_MARGIN`, so the
    driver's expiry lands, and is raised, before the sink's own wait gives up on the call. Below
    twice the margin the margin shrinks to half of what remains, which keeps the result positive
    and below ``remaining`` at every value: a fixed floor could not, since a floor at or above a
    tiny remainder hands the driver the tie the margin exists to avoid. A budget that small no
    longer holds a scheduling gap either, so there the ordering is likely rather than assured.

    Args:
      remaining: Seconds the sink will wait on the call.
      ceiling: The most the driver may be given, such as :data:`DEFAULT_ACK_TIMEOUT`.

    Returns:
      A timeout strictly between zero and ``remaining``, at most ``ceiling``.

    Raises:
      None.
    """
    return min(ceiling, remaining - min(DRIVER_DEADLINE_MARGIN, remaining / 2))


def _retrieve(task: asyncio.Task[Any]) -> None:
    """Retrieves a finished task's outcome so asyncio never logs it as unretrieved.

    A done callback for every task the sink creates and may not wait for: an abandoned publish
    and a probe discarded on a reconnect both end on their own, and an exception nobody read
    would otherwise be logged as "Task exception was never retrieved" at collection.

    Args:
      task: The task that finished.

    Returns:
      None.

    Raises:
      None.
    """
    if not task.cancelled():
        task.exception()


class _LoopWedgedError(TimeoutError):
    """The backstop bound expired on a coroutine that had not finished (SPEC-061 FR-001).

    A private subclass so ``emit``, ``flush`` and ``close`` can tell the backstop's expiry from a
    ``TimeoutError`` a driver raised inside the coroutine, which the future carries and which is
    not evidence of a wedged loop.
    """


class _PublishRaisedError(Exception):
    """A publish the driver was handed raised from its awaited task (SPEC-114 FR-002).

    :meth:`NATSSink._publish_bounded` wraps only the raise of the task it awaited, so
    :meth:`NATSSink._publish_all` can tell a publish that reached the driver from one whose
    encoding or whose call raised before anything was handed over, which is never marked as
    possibly landed. The driver's exception is held as it was raised and never read here.

    Attributes:
      error: The driver's exception.
    """

    def __init__(self, error: Exception) -> None:
        """Holds the driver's exception without reading it.

        Args:
          error: What the awaited publish raised.

        Returns:
          None.

        Raises:
          None.
        """
        super().__init__()
        self.error = error


class _Published(NamedTuple):
    """What one round's publishes did, per event, as :meth:`NATSSink._publish_all` saw them.

    Attributes:
      fates: Per event, ``("ok", "")``, ``("raised", <type name>)``, ``("abandoned", "")`` or
        ``("unattempted", "")``.
      abandoned_counted: Whether an abandoned publish is unconfirmed where it was abandoned —
        JetStream, an injected client, a client without ``flush`` — rather than judged by the
        confirming round trip (SPEC-061 FR-001).
      kind: ``"JetStream publish"`` or ``"publish"``, for the abandoned line.
      keyed: The indices whose JetStream publish was handed to the driver carrying a
        ``Nats-Msg-Id`` of the sink's subject and the event's ``log_id`` (SPEC-114 FR-001).
      timed_out: The keyed indices whose awaited publish raised a subclass of the builtin
        ``TimeoutError`` (SPEC-114 FR-002).
      reached: The keyed indices whose awaited publish raised an exception
        :func:`~log_foundry.sinks._classify.may_have_landed` does not clear (SPEC-114 FR-002).
    """

    fates: list[tuple[str, str]]
    abandoned_counted: bool
    kind: str
    keyed: frozenset[int] = frozenset()
    timed_out: frozenset[int] = frozenset()
    reached: frozenset[int] = frozenset()


class _Report(NamedTuple):
    """What one round's coroutine learnt, for :meth:`NATSSink._round` to map (SPEC-074 FR-004).

    Attributes:
      refused: The refusal before the first publish — a disconnected client, an unanswered
        probe — or ``None``.
      published: The publishes, when there was no refusal.
      unconfirmed: Whether a core batch's confirming round trip went unanswered.
    """

    refused: SinkDeliveryError | None = None
    published: _Published | None = None
    unconfirmed: bool = False


def _key_of(event: object, subject: str) -> str | None:
    """Returns the ``Nats-Msg-Id`` a keyed event's JetStream publish carries (SPEC-114 FR-001).

    An event is keyed when it is a ``dict`` whose ``"log_id"`` is an exact, non-empty ``str``: the
    UUID4 hex string assembly mints for every event, which the published body carries too. The
    value is read with ``dict``'s own ``get``, past any override a subclass makes, and judged by
    its exact type and the exact ``str``'s own length, so no ``__eq__``, ``__hash__``,
    ``__str__`` or other code of the value runs. A ``str`` subclass is refused rather than
    converted, since converting it would run its code. No key is minted for an event without one:
    a key minted per round would differ on the resend, which is the one thing a de-duplication key
    must not do.

    **The key is** ``<subject>:<log_id>``, the sink's own subject, a colon, then the event's
    ``log_id`` (Andrew's amendment to ruling Q9, 2026-11-30). JetStream de-duplicates per stream,
    not per subject, so a bare ``log_id`` made the server discard a fan-out: one event sent by two
    ``NATSSink``s to two subjects of one stream, under ``MultiSink``, was stored once, and the
    second sink's copy was acknowledged as a duplicate and counted delivered. Prefixed by the
    subject, the key is still identical on every resend of the event by one sink.

    Args:
      event: One event of the batch.
      subject: The sink's subject.

    Returns:
      ``<subject>:<log_id>``, or ``None`` when the event is not keyed.

    Raises:
      None.
    """
    if not _diag.is_a(event, dict):
        return None
    value = dict.get(event, "log_id")
    if type(value) is not str or not value:
        return None
    return f"{subject}:{value}"


def _verdict_of(
    published: _Published, unconfirmed: bool
) -> tuple[tuple[Outcome, ...], frozenset[int]]:
    """Maps one round's publishes to outcomes and its sink-counted indices; pure (SPEC-074 FR-004).

    The round's outcome follows the one fact 1.x's ``emit`` acted on: whether anything was
    published, an abandoned publish counting as published. **Nothing published**: 1.x's ``emit``
    raised and the worker resent the whole batch, so every event is ``RETRYABLE`` and marked
    sink-counted — the round registers 1.x's own counts and lines, which this function does not.
    **Something published**: 1.x's ``emit`` returned, so a publish that raised ~~and an event the
    deadline left unattempted are~~ is ``REJECTED``; an abandoned publish counted where it was
    abandoned is ``UNKNOWN``, never resent; an unanswered confirmation makes every published
    event ``UNKNOWN``; the rest are ``ACCEPTED``. **SPEC-102 FR-001:** an event the deadline left
    unattempted is ``RETRYABLE`` and not sink-counted, so the run's later rounds resend it. It is a
    definitive non-delivery: :meth:`NATSSink._publish_all` never handed it to the driver, so no
    attempt wrote it and a resend cannot duplicate it, and its cause is a spent budget the next
    round renews, not a refusal every attempt would meet again. That covers the events after a
    publish abandoned at the deadline too: ~~the abandoned-publish latch refuses every later round
    ``RETRYABLE`` while that publish is pending~~ no later round publishes while that publish is
    pending, since SPEC-104 because each waits for it until its window ends and refuses
    ``RETRYABLE`` if it is still pending then, so a resend never overtakes it. Kept free of
    registrations so a test can plant a wrong verdict here without also removing the counts.

    **SPEC-114 FR-002:** in a round that published something, a keyed JetStream publish that may
    have landed is ``RETRYABLE`` rather than lost: one whose awaited publish raised a subclass of
    the builtin ``TimeoutError`` (an ack wait the driver expired), and one abandoned at the
    deadline. The server discards a second copy with the same ``Nats-Msg-Id``, so the engine's
    later rounds resend it, and :func:`_marked_of` marks it so each resend is counted in
    ``resent``. Neither is sink-counted. Every other raise stays ``REJECTED``, and a core publish
    or an event that is not keyed keeps every fate above.

    Args:
      published: The round's publishes.
      unconfirmed: Whether the confirming round trip went unanswered.

    Returns:
      The outcomes, one per event, and the indices marked sink-counted.

    Raises:
      None.
    """
    states = [state for state, _ in published.fates]
    if not any(state in ("ok", "abandoned") for state in states):
        return (Outcome.RETRYABLE,) * len(states), frozenset(range(len(states)))
    outcomes: list[Outcome] = []
    for index, state in enumerate(states):
        if state == "ok":
            outcomes.append(Outcome.UNKNOWN if unconfirmed else Outcome.ACCEPTED)
        elif state == "abandoned":
            if index in published.keyed:
                outcomes.append(Outcome.RETRYABLE)
                continue
            judged = published.abandoned_counted or unconfirmed
            outcomes.append(Outcome.UNKNOWN if judged else Outcome.ACCEPTED)
        elif state == "unattempted" or index in published.timed_out:
            outcomes.append(Outcome.RETRYABLE)
        else:
            outcomes.append(Outcome.REJECTED)
    return tuple(outcomes), frozenset()


def _published_something(published: _Published) -> bool:
    """Reports whether a round published something, read from its fates (SPEC-114).

    An ``ok`` or an ``abandoned`` fate is a publish the driver was handed and may have taken. This
    is read from the fates and never from the verdict's outcomes, because a keyed abandoned
    publish's outcome is ``RETRYABLE``, as an unattempted event's is.

    Args:
      published: The round's publishes.

    Returns:
      True when any fate is ``ok`` or ``abandoned``.

    Raises:
      None.
    """
    return any(state in ("ok", "abandoned") for state, _ in published.fates)


def _marked_of(published: _Published) -> frozenset[int]:
    """Returns the indices one round marks as possibly landed; pure (SPEC-114 FR-002).

    **A round that published nothing** answers every event ``RETRYABLE``, so the mark is the keyed
    JetStream publishes whose awaited publish raised an exception
    :func:`~log_foundry.sinks._classify.may_have_landed` does not clear: the rule *A resend after a
    send that may have landed is counted…* gives every sink, a deterministic raise such as the
    driver's ``MaxPayloadError`` included, which over-counts ``resent`` as that decision accepts.
    A raise from encoding the payload or from building the publish call never reached the driver
    and is not marked. **A round that published something** marks the keyed publishes
    :func:`_verdict_of` answers ``RETRYABLE`` because they may have landed: a timed-out one and an
    abandoned one. A core publish and an event that is not keyed are never marked, since core NATS
    de-duplicates nothing and only a keyed resend is one the server can discard.

    Args:
      published: The round's publishes.

    Returns:
      The indices to mark.

    Raises:
      None.
    """
    if not _published_something(published):
        return published.reached
    abandoned = frozenset(
        index
        for index, (state, _) in enumerate(published.fates)
        if state == "abandoned" and index in published.keyed
    )
    return published.timed_out | abandoned


class NATSSink:
    """A :class:`~log_foundry.sinks.base.Sink` that publishes events to a NATS subject.

    This is a durable-buffer sink on ``nats-py``, the optional ``nats`` extra, imported lazily.
    The driver is async, so the sink owns a private event loop ~~and drives each publish to
    completion from the synchronous ``emit``, which therefore returns only after the batch is
    handed off~~ **superseded by SPEC-061 FR-001**: the loop runs on one daemon thread the sink
    owns from construction to :meth:`close`, so the driver's reader, ping and reconnect tasks
    receive CPU between calls, and ``emit``, ``flush`` and ``close`` each submit one coroutine to
    it and wait under a bound. With JetStream enabled it publishes through JetStream for durable
    acknowledgement.

    **Retry and the worst-case delay** (SPEC-041 FR-004, SPEC-047 FR-001). This sink adds no retry
    loop and needs none: ~~a core ``publish()`` writes into the client's outbound buffer and
    returns without waiting — measured at 0.00 s for fifty publishes — so it never holds the
    worker's single drain thread and there is no backoff for a shutdown to cut short.~~
    **Superseded by SPEC-061 FR-002 and FR-003**: a core ``emit`` now waits for the server twice,
    for a round trip before its first publish and for a second one after its last, both inside
    the one ``publish_timeout``, so the hand-off is no longer free and the wait is bounded rather
    than absent. SPEC-027's guarantee is met because the wait is bounded.

    > ~~Under JetStream ``publish()`` awaits an ack bounded by the driver's own timeout (5 s by
    > default) and does not retry.~~ **Superseded by SPEC-047 FR-001.** True per *event* and false
    > per *batch*: the awaits are sequential and nothing bounded how many there were, so the cost
    > was ``n x 5 s`` on the drain thread — measured at 25.01 s for five events against a stalled
    > server, and ``Worker._final_drain`` hands the exit backlog over as one batch. One
    > :data:`DEFAULT_PUBLISH_TIMEOUT` now bounds the whole :meth:`emit`.

    **Superseded in part by SPEC-090 FR-002**: ``Worker._final_drain`` no longer hands the exit
    backlog over as one batch; it sends it in batches by the steady drain's rule.

    The worst case is therefore ``publish_timeout`` per ~~emit~~ round — SPEC-061's two round
    trips and every publish, a JetStream ack wait included, spend that one deadline; since SPEC-114
    FR-005 an ``emit`` makes up to two rounds, while the worker's ``deliver`` makes one per
    attempt as before — and across the exit drain
    the ``shutdown()`` budget plus up to two ``publish_timeout``s — the emit in flight when the
    budget runs out and the first attempt of the exit drain's first batch — since
    ``Worker._emit`` declines a retry predicted to end after that deadline (SPEC-062) and
    ~~a batch's first attempt is always made~~ only the first exit batch's first attempt is always
    made: SPEC-090 FR-003 declines a later exit batch, unattempted, once the longest attempt any
    exit batch has made predicts it would overrun. Before that it was
    ``(max_retries + 1) x publish_timeout``, which exceeded the join at the defaults;
    ``architecture.md`` section 12 records the closure.

    **A disconnected client is reported, not absorbed** (FR-004 AC-5). That non-blocking publish
    is exactly what made this sink report success for events that had not left the process: with
    the server stopped, five successive emits each returned in 0.00 s with ``losses()`` reading
    all zeros, and when the client's reconnect budget (60 attempts × 2 s by default) ran out
    first, **one of six events reached the destination with every counter still at zero**. That
    is SPEC-026 FR-001's shape — a sink the worker believes, so its retry never engages and
    ``failed_batches`` never moves. ``emit`` now refuses a batch while the client reports itself
    disconnected.

    ~~The limit is stated rather than overclaimed: ``is_connected`` does not flip the instant the
    server dies, so a batch in the window before the client notices is still accepted and still
    buffered. Measured, one of five emits landed in that window. **Corrected by SPEC-047
    FR-004:** the window is wider than that reading suggests — the flag was still ``True``
    **40 s after the server was stopped**, which is a lower bound on the window rather than the
    window, because ``nats-py`` notices through a 120 s ping interval or a failed write.~~
    **Superseded by SPEC-061 FR-002:** the flag is no longer what guards a publish. For a client
    the sink connected itself, ``emit`` sends a PING and publishes only after the server's PONG
    arrives, so a stalled server is refused within ``publish_timeout`` rather than after the
    driver's ping task notices it. When that happens is derived, not measured: the driver's own
    ping arithmetic puts it at between 240 and 360 s of loop time, and never while the loop ran
    only inside a call. What SPEC-061 measured was 75 of 75 emits accepted over 148 s of such a
    stall. The flag stays in front of the round trip as the cheap refusal. Refusing moves no
    ``losses()`` counter, per SPEC-032: it is a failure *reported* to the worker rather than one
    absorbed, and counting both would report one loss twice.

    **A publish the driver never returns from is abandoned at the deadline, counted, and latches
    the sink** (SPEC-061 FR-001). It is counted where no confirmation will judge it -- the
    JetStream path, an injected client -- and ~~every later ``emit`` and ``flush`` is refused at
    once while it is still pending, since each would only queue behind the same blocked
    force-flush~~ **superseded by SPEC-104 FR-001 and FR-002**: a later round or ``flush`` made
    within one ``publish_timeout`` of the abandonment waits for that publish on the loop until the
    window ends, never cancelling it, and goes on with what remains of its own deadline if the
    publish finished. One that finds it still pending at the window's end, or that is made after
    the window, is refused, since it would only queue behind the same blocked force-flush; nothing
    publishes while an abandoned publish is pending. A stall a little longer than one budget then
    loses no batch, and a longer one costs the callers one window in all rather than one budget
    each. The wait is work, so it reads no stop signal and a round of the exit drain waits too,
    and it ends inside its call's own deadline, so the exit bound above stands.

    **Superseded by SPEC-114 FR-002 for a keyed event:** every JetStream publish of an event whose
    ``log_id`` is an exact, non-empty ``str`` carries ``Nats-Msg-Id`` ``<subject>:<log_id>``, so
    the server discards a second copy within its stream's ``duplicate_window``, while two sinks
    sending the event to two subjects of one stream each keep theirs, and both endings below now take the
    same route: a timed-out or abandoned keyed publish is answered ``RETRYABLE``, marked as
    possibly landed, resent by the engine's later rounds and counted in ``losses().resent``. The
    sink is not declared ``log_foundry_idempotent``, because it cannot see the stream's window
    and ``publish_timeout`` has no upper cap. An event that is not keyed, and every core publish,
    keeps the fates the next paragraph describes.

    **A JetStream event with no ack is retried or not depending on how the wait ended**, and the
    asymmetry is recorded rather than removed (``docs/invariants.md``, invariant 2). An ack wait
    that expires -- and every ack wait the budget caps does, inside the sink's own wait, by
    :data:`DRIVER_DEADLINE_MARGIN` -- raises in the driver, so the event is counted as a raised
    publish and a batch in which nothing landed goes back to the worker, which retries it
    (SPEC-047's behaviour); a publish the driver never returns from (a force-flush into a peer
    that stopped reading, or a driver ignoring its own timeout) is abandoned, counted as
    unconfirmed and never retried. Both mean the same thing -- no ack, and the event may have been
    persisted -- so the first can duplicate and the second can lose. What closes it is the
    ``Nats-Msg-Id`` deduplication item in ``architecture.md`` section 12, which makes a retry safe.
    Since SPEC-102 the first also happens in a round that resends a batch's unattempted tail: a
    resend round that publishes nothing is answered whole, like any such round, so a publish
    that raised in it is resent by the next round and counted once per round it raised in. That
    reaches a raise in either mode: for an expired JetStream ack wait it is the duplicating half
    above, and for any other raise, a deterministic one such as the driver's ``MaxPayloadError``
    included, it is an over-count of ``failed`` alone, which is 1.x's own per-call count
    (``docs/invariants.md``, invariant 2).

    **This sink keeps its own closed state** rather than the closed guard the other transport
    sinks share (SPEC-076 FR-005). Its closed state is read from the event loop and from
    SPEC-061's closing and closed flags; its pid check runs **before** its lock, because that lock
    may be one the fork repair never reached; its wedged-loop backstop marks it closed from a
    waiting caller; and its ``close()`` raises ``TimeoutError``. None of that is a guarded section
    or a release, and SPEC-061 owns it. A closed or closing ``deliver`` still answers as every
    guarded engine sink does: ``RunContext.refuse`` with its 1.x error and ``REJECTED``.
    """

    def __init__(
        self,
        subject: str,
        *,
        client: Any = None,
        jetstream: bool = False,
        servers: str | None = None,
        publish_timeout: float = DEFAULT_PUBLISH_TIMEOUT,
        connect_timeout: float | None = None,
        max_reconnect_attempts: int | None = None,
        reconnect_time_wait: float | None = None,
        drain_timeout: float | None = None,
    ) -> None:
        """Binds the sink to a subject, starts its loop thread, and connects if no client was given.

        The loop thread is started before the connect, so that ``nats.connect`` runs as a coroutine
        on the loop that will drive the client for its whole life (SPEC-061 M10: a client connected
        on one loop cannot be flushed from another). Construction waits for the connect with no
        bound of the sink's own: ``connect_timeout`` and ``max_reconnect_attempts`` govern it, as
        they did before SPEC-061. A connect that raises stops the thread and closes the loop before
        the driver's exception is re-raised unchanged, and so does a missing ``nats`` extra.

        Args:
          subject: The subject to publish to.
          client: A ``nats-py``-shaped client to borrow, or ``None`` to connect one. A borrowed
            client is never probed, confirmed or drained, because the sink cannot drive a loop it
            did not connect it on (SPEC-061, M10), and since SPEC-118 FR-001 it is never closed
            either: :meth:`close` leaves it open for the caller to manage, as every other sink
            leaves an injected client.
          jetstream: Whether to publish through JetStream.
          servers: The server URL used when connecting.
          publish_timeout: Seconds one whole :meth:`emit` may spend, floored by
            :func:`~log_foundry.sinks._retry.usable_timeout` as ``KafkaSink`` floors its flush
            (SPEC-047 FR-001). It applies to an injected ``client=`` too: it is this sink's own
            bound over its own loop, not a request made of the driver at connect time. **Since
            SPEC-118 FR-006** a value above ``threading.TIMEOUT_MAX`` is floored to the default
            as ``inf`` is. **Since
            SPEC-114** it bounds each round, and ``emit`` makes up to two (FR-005). The floored
            value is also declared, privately, as ``_log_foundry_call_budget``, which the worker
            reads to cap a backlog batch at half of one round at the rate it measured (FR-006);
            a later assignment to ``publish_timeout`` is not seen there.
          connect_timeout: Seconds the driver may spend on one connection attempt, or ``None``
            to pass nothing and leave the driver's own default (SPEC-047 FR-002). **Judged
            since SPEC-118 FR-004** by :func:`_judge_connect_timeout`: ``0``, a negative or
            ``nan`` is refused, since no connection attempt completes within it, and ``inf`` or
            a value above ``threading.TIMEOUT_MAX`` is floored, forwarding nothing, as ``None``
            does. Any other number is forwarded as the exact number it holds.
          max_reconnect_attempts: Attempts the driver makes before giving up, or ``None`` to
            pass nothing. This is what governs the *initial* connect too, which is why the
            constructor blocked for a measured 120.17 s against a dead server at the driver's
            defaults (60 attempts x 2 s) before this argument existed. **``0`` and negative
            values do not mean "give up immediately" — they block forever.** ``nats-py`` retires
            a server from its pool only under ``if max_reconnect_attempts > 0``, so a
            non-positive value never retires one and the connect loop does not terminate;
            measured, both ``0`` and ``-1`` were still blocking at 30 s and one probe of ``0``
            ran past 400 s. The smallest value that bounds anything is ``1`` (measured 2.02 s
            against a dead server).

            ~~Passed through rather than corrected here, because overriding a driver's documented
            behaviour would surprise a caller who knows it.~~ **Superseded by SPEC-049 FR-004**,
            which ``architecture.md`` §12 had already named as this item's closure: a non-positive
            value is now **refused**. Refusing is not the overriding that sentence rejected — the
            caller is told rather than quietly given different behaviour — and 1.0 is the major
            version §12 said the change was waiting for. ``reconnect_time_wait=0`` is untouched:
            it works, and is on the floor side of SPEC-049 FR-001's rule.

            A value that is not an ``int`` is refused with ``TypeError`` (SPEC-066 FR-003), before
            the positivity check, which then runs on the exact ``int``: ``2.5``, ``nan`` and
            ``inf`` passed ``<= 0`` and were forwarded to ``nats-py`` as given. A ``bool`` or
            ``int`` subclass is read as the ``int`` it holds, and that exact ``int`` is what the
            driver receives.
          reconnect_time_wait: Seconds between reconnect attempts, or ``None`` to pass nothing.
            **Judged since SPEC-118 FR-004** by :func:`_judge_reconnect_time_wait`: a negative
            or ``nan`` is floored to ``0``, the documented value it already behaved as, and
            ``0`` is forwarded; ``inf`` or a value above ``threading.TIMEOUT_MAX`` is floored and
            forwards nothing.
          drain_timeout: ~~Seconds ``Client.drain`` may spend, or ``None`` to pass nothing. It is
            forwarded because it does bound the driver's subscription drain, but it is **not**
            what bounds :meth:`close`: ``drain()`` ends with a ``flush()`` carrying the driver's
            own 10 s default, and that is what fired in both measured cases (10.00 s against a
            stalled server, 0.00 s against a stopped one). Recorded in ``architecture.md``
            section 12.~~ **Superseded by SPEC-061 FR-004:** this is now the deadline of the
            sink's own :meth:`close` sequence, :data:`DEFAULT_CLOSE_TIMEOUT` when ``None``, and a
            value that bounds nothing (zero, negative, ``inf``, ``NaN``) falls back to that default
            through :func:`~log_foundry.sinks._retry.usable_timeout`. ~~The raw value is still
            forwarded to ``nats.connect`` exactly as SPEC-047 FR-002 requires~~ **Superseded by
            SPEC-118 FR-004:** a value that falls back is no longer forwarded, and any other is
            forwarded and is the close deadline (:func:`_judge_drain_timeout`). The driver
            option it sets no longer bounds anything the sink calls, because the sink no longer
            calls ``drain()``.

        Returns:
          None.

        Raises:
          ValueError: If a connect-time argument is passed alongside ``client=``, which cannot
            consume it — SPEC-043's rule that an argument no backend can use is an error rather
            than a silent ignore. ``servers`` joins that set in SPEC-049 FR-004, closing the last
            of the §12 items. The refusal names all five in its own literal (SPEC-071 FR-003)
            rather than reading ``options``, which stays the forwarded set, so
            ``nats.connect(servers or …, **supplied)`` never receives ``servers`` twice.
            ``publish_timeout`` is deliberately outside the set: it is this sink's own bound and
            applies to any client. Also if ``max_reconnect_attempts`` is non-positive, or
            ``connect_timeout`` is ``0``, negative or ``nan`` (SPEC-118 FR-004). The judged
            arguments are judged before the conflict with ``client=``, which still tests the
            caller's raw values, so a floored value beside ``client=`` is refused as before.
          TypeError: If ``max_reconnect_attempts`` is given and is not an ``int`` (SPEC-066),
            judged first, before the conflict with ``client=`` and before any loop is created.
            Likewise, after it and in signature order, if ``connect_timeout``,
            ``reconnect_time_wait`` or ``drain_timeout`` is given and is not an ``int`` or a
            ``float`` (SPEC-118 FR-004), each type judged before its value.
          ImportError: If the ``nats`` extra is not installed.
          Exception: Whatever the driver raises when connecting.
        """
        if max_reconnect_attempts is not None:
            max_reconnect_attempts = exact_int(
                max_reconnect_attempts, "max_reconnect_attempts", "NATSSink"
            )
        if max_reconnect_attempts is not None and max_reconnect_attempts <= 0:
            raise ValueError(
                f"NATSSink max_reconnect_attempts must be positive, not "
                f"{_int_text(max_reconnect_attempts)}: nats-py retires a server from its pool "
                f"only under `max_reconnect_attempts > 0`, so a non-positive value never "
                f"terminates the connect loop (measured: 0 and -1 both still blocking at 30 s, "
                f"one probe past 400 s). 1 is the smallest value that bounds anything."
            )
        connect = _judge_connect_timeout(connect_timeout)
        reconnect_wait = _judge_reconnect_time_wait(reconnect_time_wait)
        drain = _judge_drain_timeout(drain_timeout)
        options: dict[str, object] = {
            "connect_timeout": connect,
            "max_reconnect_attempts": max_reconnect_attempts,
            "reconnect_time_wait": reconnect_wait,
            "drain_timeout": drain,
        }
        supplied = {name: value for name, value in options.items() if value is not None}
        refuse_with_injected(
            "NATSSink",
            "client",
            client,
            {
                "connect_timeout": connect_timeout,
                "max_reconnect_attempts": max_reconnect_attempts,
                "reconnect_time_wait": reconnect_time_wait,
                "drain_timeout": drain_timeout,
                "servers": servers,
            },
        )
        self._subject = subject
        self._jetstream = jetstream
        self.publish_timeout = usable_timeout(publish_timeout, DEFAULT_PUBLISH_TIMEOUT)
        self._log_foundry_call_budget = self.publish_timeout
        self._drain_timeout = DEFAULT_CLOSE_TIMEOUT if drain is None else drain
        self.log_foundry_counters = SinkCounters()
        self._lock = threading.Lock()
        self._pid = os.getpid()
        self._closing = False
        self._closed = False
        self._owns_client = client is None
        self._abandoned: set[asyncio.Task[Any]] = set()
        self._stuck: tuple[tuple[asyncio.Task[Any], float], ...] = ()
        self._probe: tuple[asyncio.Task[Any], float, int] | None = None
        self._loop = asyncio.new_event_loop()
        self._thread = threading.Thread(target=self._serve, name=_LOOP_THREAD_NAME, daemon=True)
        self._thread.start()
        try:
            if client is None:
                client = self._submit(
                    import_extra("nats", "nats").connect(
                        servers or "nats://localhost:4222", **supplied
                    )
                ).result()
        except BaseException:
            self._closed = True
            self._stop_loop()
            raise
        self._client = client

    def _serve(self) -> None:
        """Runs the sink's event loop on the loop thread until :meth:`_stop_loop` stops it.

        Args:
          None.

        Returns:
          None.

        Raises:
          None.
        """
        asyncio.set_event_loop(self._loop)
        self._loop.run_forever()

    def _submit(self, coro: Coroutine[Any, Any, T]) -> concurrent.futures.Future[T]:
        """Schedules one coroutine on the loop thread and returns the future to wait on.

        The single site that hands work to the loop, so ``emit``, ``flush``, ``close`` and the
        connect all reach it the same way (SPEC-061 FR-001 AC-13).

        Args:
          coro: The coroutine to run on the loop.

        Returns:
          The ``concurrent.futures.Future`` that completes with the coroutine's outcome.

        Raises:
          None.
        """
        return asyncio.run_coroutine_threadsafe(coro, self._loop)

    def _run(self, coro: Coroutine[Any, Any, T], bound: float) -> T:
        """Runs one coroutine on the loop thread and waits for it under a bound (SPEC-061 FR-001).

        Called with ``self._lock`` held, so calls stay serialized across the submit and the wait
        exactly as SPEC-028 requires. The bound is a backstop over a deadline the coroutine already
        enforces on itself; **on expiry the loop is treated as wedged and is not recovered**. The
        future is deliberately not cancelled, because cancelling it would cancel the coroutine on
        the loop, and a coroutine may be inside a PONG wait the server can still answer (SPEC-061
        M3). The loop is abandoned instead: the sink marks itself closed, schedules a cancel of
        every task and a stop, and joins the thread under :data:`LOOP_JOIN_TIMEOUT`.

        A future that completed at the moment the bound expired is not a wedged loop: its result
        is returned, or its exception raised, exactly as if the wait had ended a moment sooner, so
        a ``close()`` that finished on the last tick still marks the sink closed and stops the loop.

        **The wait is capped at ``threading.TIMEOUT_MAX``** (SPEC-118 FR-006). Every caller adds
        :data:`CALL_SLACK` to a judged timeout, and a judged timeout may be the bound itself, so
        without the cap ``publish_timeout=threading.TIMEOUT_MAX`` made this wait raise
        ``OverflowError`` on every round, ``flush`` and ``close`` (measured at ``a92095fc``: the
        emit counted as raised, ``flush`` raising, and a ``drain_timeout`` there leaving the
        loop thread running and the sink unclosed). One site covers all three callers.

        Args:
          coro: The coroutine to run.
          bound: Seconds to wait for it, the coroutine's own deadline plus :data:`CALL_SLACK`;
            waited for at most ``threading.TIMEOUT_MAX``.

        Returns:
          Whatever the coroutine returned.

        Raises:
          _LoopWedgedError: The bound expired; the sink is now closed.
          Exception: Whatever the coroutine raised, a driver's ``TimeoutError`` included.
        """
        future = self._submit(coro)
        try:
            return future.result(min(bound, threading.TIMEOUT_MAX))
        except TimeoutError as err:
            if future.done():
                return future.result()
            self._abandon_loop()
            raise _LoopWedgedError(
                f"NATSSink: no answer from the loop within {bound}s; the sink is now closed"
            ) from err

    def _abandon_loop(self) -> None:
        """Gives up on a loop the backstop found wedged (SPEC-061 FR-001).

        Called with ``self._lock`` held. Marks the sink closed, schedules a cancel of every task
        and then a stop on the loop, and joins the thread under :data:`LOOP_JOIN_TIMEOUT`. A
        wedged loop never runs the callbacks, so the thread is normally still alive when the join
        expires and is abandoned as a daemon with its loop unclosed; if the blocking call ends
        later, the scheduled callbacks stop the loop and the thread exits on its own.

        Args:
          None.

        Returns:
          None.

        Raises:
          None.
        """
        self._closed = True
        self._stop_loop()

    def _stop_loop(self) -> None:
        """Stops the loop, joins its thread under a bound, and closes the loop if the thread ended.

        Scheduled through ``call_soon_threadsafe``, the one way a thread may touch a loop it does
        not run: a callback on the loop thread cancels every task still pending, which lets each
        one take one cancellation step, then stops the loop. A thread still alive when the join
        expires is abandoned as a daemon, and its loop is left unclosed because a running loop
        cannot be closed. Safe to call on a loop already stopped and closed.

        Args:
          None.

        Returns:
          None.

        Raises:
          None.
        """
        if self._loop.is_closed():
            return
        self._loop.call_soon_threadsafe(self._cancel_then_stop)
        self._thread.join(LOOP_JOIN_TIMEOUT)
        if not self._thread.is_alive():
            self._loop.close()

    def _cancel_then_stop(self) -> None:
        """Cancels every task on the loop and stops it after their cancellations have run once.

        Runs on the loop thread. ``cancel()`` schedules each task's next step, and scheduling the
        stop after them rather than calling it here is what gives those steps one iteration to
        run before the loop exits, so nothing is left "destroyed but pending" on a loop that is
        closed next.

        Args:
          None.

        Returns:
          None.

        Raises:
          None.
        """
        for task in asyncio.all_tasks(self._loop):
            task.cancel()
        self._loop.call_soon(self._loop.stop)

    @property
    def _counter_lock(self) -> threading.Lock:
        """The counters' lock, which every commit and ``losses()`` read takes.

        Assigning it replaces the counters' lock, so a test installing a counting lock here
        counts every acquisition the engine makes (SPEC-074 FR-001).

        Args:
          None.

        Returns:
          The lock.

        Raises:
          None.
        """
        return self.log_foundry_counters._counter_lock

    @_counter_lock.setter
    def _counter_lock(self, lock: threading.Lock) -> None:
        """Replaces the counters' lock.

        Args:
          lock: The new lock.

        Returns:
          None.

        Raises:
          None.
        """
        self.log_foundry_counters._counter_lock = lock

    @property
    def failed(self) -> int:
        """Events not confirmed, the engine's ``failed_events``; assignable, as 1.x's attribute was.

        Each lost event once per run (SPEC-074 FR-001), not once per worker attempt.

        Args:
          None.

        Returns:
          The count.

        Raises:
          None.
        """
        return self.log_foundry_counters.failed_events

    @failed.setter
    def failed(self, value: int) -> None:
        """Sets the count, under the counter lock, as assigning the 1.x attribute did.

        Args:
          value: The new count.

        Returns:
          None.

        Raises:
          None.
        """
        with self._counter_lock:
            self.log_foundry_counters.failed_events = value

    def emit(self, batch: list[dict[str, object]]) -> None:
        """Delivers the batch through the engine inline, keeping the 1.x ``emit`` contract.

        ``NATSSink`` takes no ``max_retries``, so the adapter makes one round, as 1.x made one
        publish pass per ``emit``: against a stalled server it still takes one ``publish_timeout``
        and raises with ``losses()`` unchanged (SPEC-074 FR-004). **SPEC-114 FR-005:** it runs at
        most one further round, with no wait before it, when its first round published something
        (an ``ok`` or ``abandoned`` publish) and left events ``RETRYABLE``: the tail the deadline
        left unattempted, and a keyed JetStream publish that timed out or was abandoned. The
        further round is part of the same run, so a resend in it is counted in ``resent``; it
        reads no stop signal, since it is work rather than a wait, and a first round that
        published nothing is not followed, so against a server that refuses every publish
        ``emit`` still raises after one round. Each round keeps its own one-``publish_timeout``
        deadline, so on an uncontended sink ``emit`` returns within two ``publish_timeout``s plus
        :data:`CALL_SLACK`; each round takes the lock on its own, so one queued behind another
        caller's round also waits for that round. A batch whose only publish was abandoned and
        whose stall outlasts the window makes ``emit`` raise after those two rounds (SPEC-114
        FR-002), where 1.x returned. The worker reaches this only through ``MultiSink`` or the
        ``_FactorySink`` that ``configure(sink_factory=)`` installs, which call ``emit``; with the
        sink bare or under ``FilteringSink`` or ``TransformSink`` it calls :meth:`deliver`.

        Args:
          batch: The events to publish. An empty batch is a no-op.

        Returns:
          None.

        Raises:
          SinkDeliveryError: When none of the events landed, with the engine's message; and, by
            identity, SPEC-061's own error when the sink is closed or closing, in a forked child,
            while either latch holds (an unanswered probe, or a publish abandoned at an earlier
            deadline, still pending, and either one ``publish_timeout`` old or still pending when
            this call's wait on it ended, SPEC-104), when the client is disconnected or the probe
            went unanswered, or when the backstop bound expired and the sink closed itself.
        """
        emit_via_deliver(self, batch)

    def deliver(self, batch: list[dict[str, object]]) -> Verdict:
        """Runs one round and reports each event's fate by index (SPEC-074 FR-004).

        Args:
          batch: The events.

        Returns:
          The round's verdict.

        Raises:
          None. A ``BaseException`` from the loop propagates.
        """
        return _engine.one_round(self._round, batch)

    def _round(self, batch: list[dict[str, object]]) -> Verdict:
        """Runs SPEC-061's coroutine for one round on the loop thread, and maps what it learnt.

        ~~The driver requirement satisfied (SPEC-028 FR-002): an ``asyncio`` event loop is
        single-entry.~~ **Superseded by SPEC-061 FR-001:** nothing enters the loop; each round
        submits one coroutine and waits on its future. The lock stays, held across the submit
        and the wait, so the loop still runs one caller's coroutine at a time and the driver sees
        publishes in the order callers made them.

        The guards run in a fixed order, and the order is the point. The pid is compared before
        the lock, because a lock a caller thread held at fork time stays held in the child
        (invariant 12). The closing flag is read before the lock and again after acquiring it,
        so a ``close()`` queued behind a stream of rounds is not starved by a lock that is not
        FIFO. Each refusal SPEC-061 makes before the first publish is a refusal round carrying
        SPEC-061's own ``SinkDeliveryError`` (SPEC-074 FR-001): ``REJECTED`` for a forked child, a
        closed or a closing sink; ``RETRYABLE`` for either latch, a disconnected client and an
        unanswered probe, each of which a later round can pass. Since SPEC-104 the
        abandoned-publish latch refuses before the lock and under it only once the publish has
        been pending one ``publish_timeout`` since its abandonment; a round that meets a younger
        one waits for it on the loop, as the first step of :meth:`_round_on_loop`, and is refused
        ``RETRYABLE`` with the same error if the window ends with it still pending. The
        wedged-loop backstop is a
        ``REJECTED`` refusal carrying SPEC-061's error: the sink has just closed itself, so no
        later round can pass — the one refusal marker used after events may have reached the
        transport (SPEC-074 FR-004's adjudication). Otherwise :func:`_verdict_of` maps the
        publishes and :meth:`_register` registers 1.x's counts and lines, except that since
        SPEC-102 the events a round's deadline left unattempted beside a published one are resent
        by the run's later rounds, and their line is written only by the round that ends the run.

        **SPEC-114 FR-005:** a round that published something, read from its fates, and left
        events ``RETRYABLE`` asks its run for one further round through the private
        ``RunContext._want_further``. Only the inline adapter behind :meth:`emit` grants it, so
        ``emit`` takes at most two rounds and the worker's and the orphan path's runs are
        unchanged.

        Args:
          batch: The events this round is offered.

        Returns:
          A verdict with one outcome per event of ``batch``.

        Raises:
          None. A ``BaseException`` from the loop propagates.
        """
        context = run_context()
        prefix = f"NATSSink published none of {len(batch)} event(s)"
        refusal = self._refusal_outside_the_lock(prefix)
        if refusal is not None:
            context.refuse(refusal[1])
            return Verdict.uniform(refusal[0], len(batch))
        with self._lock:
            refusal = self._refusal_under_the_lock(prefix)
            if refusal is not None:
                context.refuse(refusal[1])
                return Verdict.uniform(refusal[0], len(batch))
            try:
                report = self._run(self._round_on_loop(batch), self.publish_timeout + CALL_SLACK)
            except _LoopWedgedError as err:
                wedged = final_refusal(
                    self,
                    f"NATSSink published none of {len(batch)} event(s) within "
                    f"{self.publish_timeout + CALL_SLACK}s: the loop is wedged and the sink is "
                    "now closed"
                )
                wedged.__cause__ = err
                context.refuse(wedged)
                return Verdict.uniform(Outcome.REJECTED, len(batch))
        if report.refused is not None or report.published is None:
            context.refuse(report.refused or SinkDeliveryError(prefix))
            return Verdict.uniform(Outcome.RETRYABLE, len(batch))
        outcomes, counted = _verdict_of(report.published, report.unconfirmed)
        self._register(report.published, report.unconfirmed)
        context.sink_counted(counted)
        context.may_have_landed(_marked_of(report.published))
        if _published_something(report.published) and Outcome.RETRYABLE in outcomes:
            context._want_further()
        return Verdict(outcomes=outcomes)

    def _register(self, published: _Published, unconfirmed: bool) -> None:
        """Registers the counts and lines 1.x's ``emit`` made for this round, each under its rule.

        ~~Registers, ``ALWAYS``, the counts and lines 1.x's ``emit`` made for this round.~~
        **Superseded in part by SPEC-102 FR-002**: the unattempted remainder of a round where
        something was published is registered ``LAST``, below.

        Nothing published: one ``failed_events`` count and one ``NATSSink publish, <Type>`` line
        per publish that raised, in order — 1.x counted each as it happened and then raised. The
        round's events are sink-counted, so the engine adds nothing, and an event the deadline
        left unattempted is its catcher's when the run fails, as in 1.x. A run can still settle
        on such a round — an idempotent run resending an ``UNKNOWN`` after an earlier round
        landed something, or a wrapper that accepts part of its batch itself — and a settled run
        has no catcher, so the unattempted remainder is counted and announced here,
        ``SETTLED_LAST``: only when the run settles on this round, since a later round resends
        it. Before, nothing counted or named it. Every line of such a round names only events it
        marked sink-counted, so each is registered ``counted_only`` and owns no other loss of the
        round — a wrapper's own losses beside it are still the engine's to name. Something
        published: the engine counts the ``REJECTED`` and ``UNKNOWN`` events, and this registers
        1.x's lines in 1.x's order — each raised publish, the unattempted remainder, an abandoned
        publish counted where it was abandoned, and an unanswered confirmation. The last two
        announce ``UNKNOWN`` events, so they are ``LAST`` rather than ``ALWAYS`` in a run that
        resends an ``UNKNOWN`` (``RunContext.resends_unknown``), announcing each event once per
        run. **SPEC-102 FR-002:** the unattempted remainder's ``NATSSink publish_timeout <t>s``
        line is ``LAST``, not ``ALWAYS``, because :func:`_verdict_of` now answers those events
        ``RETRYABLE`` and a later round resends them: it is written only when the run ends on this
        round with them still unresolved, and the engine counts them then, once, through
        ``unresolved``, since a run in which something was accepted or unknown settles. When the
        run ends on a later round, that round names what it left; if the abandoned-publish latch
        refused it, at once once the window has aged or at the window's end after waiting for the
        abandoned publish (SPEC-104), the engine's ``refused by NATSSink after others landed`` line
        names the refused events instead. A detached round, a direct ``deliver`` outside any run,
        is its own last, so it still writes the line at once.

        **SPEC-114 FR-002:** in a round that published something, the line of a keyed JetStream
        publish that timed out (``NATSSink publish, <Type>``) and of a keyed one abandoned at the
        deadline (``NATSSink unconfirmed, JetStream publish abandoned``) is not ``ALWAYS``:
        :func:`_verdict_of` answers those events ``RETRYABLE``, so the run's later rounds resend
        them, and the line is written only when the run ends on this round with them unresolved,
        when the engine counts them through ``unresolved``. It is ``SETTLED_LAST``, and so is the
        unattempted remainder's line, which SPEC-102 made ``LAST``: a round whose only publish is
        a keyed abandoned one answers every event ``RETRYABLE``, so it can end a run that fails,
        and a failed run's catcher names its events (the worker's ``batch abandoned`` or ``retry
        declined`` line, or the raise ``emit`` makes), which a ``LAST`` line would have named a
        second time. Before SPEC-114 no round that published something could end a failed run,
        since its published events were ``ACCEPTED`` or ``UNKNOWN``, so for every such round
        ``SETTLED_LAST`` and ``LAST`` write the same lines. A round that published nothing keeps
        1.x's per-round count and ``ALWAYS`` line for every raise.

        Args:
          published: The round's publishes.
          unconfirmed: Whether the confirming round trip went unanswered.

        Returns:
          None.

        Raises:
          None.
        """
        context = run_context()
        states = [state for state, _ in published.fates]
        landed = _published_something(published)
        for index, (state, kind) in enumerate(published.fates):
            if state != "raised":
                continue
            if not landed:
                context.count(self.log_foundry_counters, "failed_events", 1, when=When.ALWAYS)
            resent = landed and index in published.timed_out
            context.announce(
                _publish_line(kind),
                when=When.SETTLED_LAST if resent else When.ALWAYS,
                counted_only=not landed,
            )
        unattempted = states.count("unattempted")
        timeout = self.publish_timeout
        if not landed:
            if unattempted:
                context.count(
                    self.log_foundry_counters,
                    "failed_events",
                    unattempted,
                    when=When.SETTLED_LAST,
                )
                context.announce(
                    lambda: _diag.lost(
                        "event", unattempted, f"NATSSink publish_timeout {timeout}s"
                    ),
                    when=When.SETTLED_LAST,
                    counted_only=True,
                )
            return
        if unattempted:
            context.announce(
                lambda: _diag.lost("event", unattempted, f"NATSSink publish_timeout {timeout}s"),
                when=When.SETTLED_LAST,
            )
        unknown = When.LAST if context.resends_unknown(self) else When.ALWAYS
        abandoned = states.count("abandoned")
        if abandoned and published.abandoned_counted:
            what = published.kind
            keyed = any(
                state == "abandoned" and index in published.keyed
                for index, state in enumerate(states)
            )
            context.announce(
                lambda: _diag.lost("event", abandoned, f"NATSSink unconfirmed, {what} abandoned"),
                when=When.SETTLED_LAST if keyed else unknown,
            )
        if unconfirmed:
            sent = states.count("ok") + (0 if published.abandoned_counted else abandoned)
            context.announce(
                lambda: _diag.lost("event", sent, "NATSSink unconfirmed, no PONG after the batch"),
                when=unknown,
            )

    def _refusal_outside_the_lock(self, prefix: str) -> tuple[Outcome, SinkDeliveryError] | None:
        """Returns the refusal for a call that must not even take the lock (SPEC-061 FR-001).

        Args:
          prefix: The start of the message, naming what the call would have done.

        Returns:
          ``REJECTED`` with SPEC-061's error in a forked child or while the sink is closing or
          closed; ``RETRYABLE`` with it while the outstanding probe is known to be unanswered
          (the latch, SPEC-061 FR-002) or a publish abandoned at an earlier deadline is still
          blocked in the driver and was abandoned at least ``publish_timeout`` ago (SPEC-104
          FR-001; a younger one is waited for on the loop instead); else ``None``.

        Raises:
          None.
        """
        if os.getpid() != self._pid:
            return Outcome.REJECTED, final_refusal(
                self,
                f"{prefix}: a forked child acquired no connection"
            )
        if self._closed:
            return Outcome.REJECTED, final_refusal(self, f"{prefix}: the sink is closed")
        if self._closing:
            return Outcome.REJECTED, final_refusal(self, f"{prefix}: the sink is closing")
        if self._latched():
            return Outcome.RETRYABLE, SinkDeliveryError(
                f"{prefix}: the server has not answered a PING, and the stall it measures has "
                f"lasted more than {self.publish_timeout}s"
            )
        stuck = self._stuck_refusal(prefix)
        return None if stuck is None else (Outcome.RETRYABLE, stuck)

    def _refuse_outside_the_lock(self, prefix: str) -> None:
        """Raises the refusal :meth:`_refusal_outside_the_lock` finds, for :meth:`flush`.

        Args:
          prefix: The start of the message, naming what the call would have done.

        Returns:
          None.

        Raises:
          SinkDeliveryError: In a forked child, while the sink is closing or closed, while the
            outstanding probe is known to be unanswered, or while a publish abandoned at an
            earlier deadline is still blocked in the driver and was abandoned at least
            ``publish_timeout`` ago.
        """
        refusal = self._refusal_outside_the_lock(prefix)
        if refusal is not None:
            raise refusal[1]

    def _stuck_refusal(self, prefix: str) -> SinkDeliveryError | None:
        """Returns the abandoned-publish latch's refusal, or ``None`` (SPEC-061, aged by SPEC-104).

        The second latch, for every client, the sink's own and an injected one alike. A publish
        is abandoned only when the driver did not return from it within the budget, which for a
        core publish means its force-flush into a peer that stopped reading, and for a JetStream
        one the same force-flush or an ack wait that outlived the budget. The next publish would
        only queue behind the same blocked flush, so it is ~~refused at once instead of spending a
        budget of its own; a stall then costs one caller one budget, as the probe's latch makes it
        for a silent server~~ **superseded by SPEC-104 FR-001**: refused at once only once the
        abandoned publish has been pending one ``publish_timeout`` since its abandonment
        (:meth:`_stuck_aged`). A call that meets a younger one passes this check and waits for it
        on the loop until that window ends (:meth:`_await_stuck`), so a stall a little longer than
        one budget no longer refuses every round of a batch in turn, and a stall that outlives the
        window costs its callers that one window in all, as the probe's latch makes a silent
        server cost. Read before the lock and again after it, from one tuple the loop thread
        replaces whole, so this read never waits; it clears when the abandoned task finishes,
        which its done callback records. The error is :meth:`_stuck_error`'s, the one a wait that
        ends with the publish still pending refuses with too.

        Args:
          prefix: The start of the message, naming what the call would have done.

        Returns:
          The refusal while an abandoned publish has not finished and was abandoned at least
          ``publish_timeout`` ago, else ``None``.

        Raises:
          None.
        """
        if self._stuck_aged():
            return self._stuck_error(prefix)
        return None

    def _stuck_error(self, prefix: str) -> SinkDeliveryError:
        """Builds the abandoned-publish latch's error, the one text every refusal of it carries.

        One builder for the latch's refusal before the lock, under it, and after a wait that ended
        with the publish still pending (:meth:`_await_stuck`), so the three cannot drift apart.

        Args:
          prefix: The start of the message, naming what the call would have done.

        Returns:
          The error.

        Raises:
          None.
        """
        return SinkDeliveryError(
            f"{prefix}: a publish abandoned at an earlier {self.publish_timeout}s deadline "
            "is still blocked in the driver"
        )

    def _stuck_aged(self) -> bool:
        """Reports whether a pending abandoned publish has been pending one window (SPEC-104).

        One read of ``self._stuck``, a tuple the loop thread replaces whole, so any thread may
        call it without a lock. Each entry carries the ``time.monotonic()`` instant its publish was
        abandoned, and the window is ``publish_timeout`` from that instant: dated from the
        abandonment rather than from the start of the call whose budget the stall spent, because
        the abandonment happens at that call's deadline and a latch dated from its start would be
        one window old the instant it was armed (:data:`DRIVER_DEADLINE_MARGIN` states the rule
        and this exception).

        Args:
          None.

        Returns:
          True while an abandoned publish has not finished and was abandoned at least
          ``publish_timeout`` ago.

        Raises:
          None.
        """
        now = time.monotonic()
        return any(
            not task.done() and now - since >= self.publish_timeout
            for task, since in self._stuck
        )

    async def _await_stuck(self) -> bool:
        """Waits on the loop for a pending abandoned publish until its window ends (SPEC-104).

        The first step of :meth:`_round_on_loop` and :meth:`_flush_on_loop`. With nothing pending
        it returns at once without awaiting, so a healthy call takes no extra trip through the
        loop. Otherwise it waits with ``asyncio.wait`` on the pending task until the window's end,
        its abandonment plus ``publish_timeout``, and **never cancels it**: a cancelled driver wait
        the server may still answer is worse than a late one (SPEC-061). That end always falls
        inside the calling coroutine's own deadline, because the lock serialises the coroutines and
        the publish was abandoned before this one started. The wait is work, as the ack wait it
        continues is, so it reads no stop signal: a round of the exit drain waits too.

        After the wait it re-reads whether the abandoned publish is still pending, and that
        re-read is what the caller refuses on. **It is the guard whose failure would be silent**:
        without it a call would publish while the abandoned publish is still in the driver, and
        SPEC-102's ordering, which the latch keeps, would break with no refusal or line to show
        it. Written over the whole record, although at most one entry is pending at a time,
        because nothing publishes while one is.

        Args:
          None.

        Returns:
          True when no abandoned publish is pending afterwards, so the call may go on with what
          remains of its deadline; False when one still is, and the call refuses.

        Raises:
          None.
        """
        pending = [(task, since) for task, since in self._stuck if not task.done()]
        if not pending:
            return True
        end = min(since for _, since in pending) + self.publish_timeout
        await asyncio.wait({task for task, _ in pending}, timeout=max(0.0, end - time.monotonic()))
        return not self._publish_stuck()

    def _below_floor(self, deadline: float, prefix: str) -> str | None:
        """Returns the resume floor's refusal text when too little budget is left (SPEC-114 FR-003).

        Called only after :meth:`_await_stuck` actually waited and the abandoned publish finished.
        The round's and the flush's texts share this one builder, so their numbers cannot drift:
        ``left`` and the floor each to three decimals, the budget as every other message prints
        it.

        Args:
          deadline: The ``time.monotonic()`` instant the call's own budget ends.
          prefix: The start of the message, naming what the call would have done.

        Returns:
          The refusal's text when less than :data:`RESUME_FLOOR` of the budget is left, else
          ``None``.

        Raises:
          None.
        """
        left = deadline - time.monotonic()
        floor = RESUME_FLOOR * self.publish_timeout
        if left >= floor:
            return None
        return (
            f"{prefix}: {left:.3f}s of the {self.publish_timeout}s budget was left after waiting "
            f"for a publish abandoned at an earlier deadline, below the resume floor of "
            f"{floor:.3f}s"
        )

    def _publish_stuck(self) -> bool:
        """Reports whether a publish abandoned at an earlier deadline is still pending.

        One read of ``self._stuck``, a tuple the loop thread replaces whole, so any thread may
        call it without a lock. Whatever the publish's age: :meth:`close` reads this to skip its
        round trip, and so does the re-check after :meth:`_await_stuck`'s wait, while the latch's
        refusal reads :meth:`_stuck_aged` (SPEC-104).

        Args:
          None.

        Returns:
          True while any abandoned publish has not finished.

        Raises:
          None.
        """
        return any(not task.done() for task, _ in self._stuck)

    def _refusal_under_the_lock(self, prefix: str) -> tuple[Outcome, SinkDeliveryError] | None:
        """Re-reads the closing flags and the stuck latch once the lock is held (SPEC-061 FR-001).

        A ``close()`` can set its flag while this call was waiting for the lock, and a call that
        then published would land after the closer believed the sink quiet. The abandoned-publish
        latch is read again for the same reason: callers that queued on the lock before the
        publish ahead of them was abandoned would otherwise each spend a budget behind it.
        **Refined by SPEC-104 FR-001**: the latch refuses only once the abandoned publish is one
        window old. The first caller queued behind the abandoning round takes the lock while the
        publish is still young, passes this read and waits on the loop until the window ends, so
        its call takes about ``2 * publish_timeout`` from its own start; every caller queued
        behind it takes the lock after the window has aged and is refused here, putting nothing
        on the loop.

        Args:
          prefix: The start of the message, naming what the call would have done.

        Returns:
          ``REJECTED`` with SPEC-061's error when the sink closed or began closing while the call
          waited; ``RETRYABLE`` with it while an abandoned publish is still blocked and was
          abandoned at least ``publish_timeout`` ago; else ``None``.

        Raises:
          None.
        """
        if self._closed:
            return Outcome.REJECTED, final_refusal(self, f"{prefix}: the sink is closed")
        if self._closing:
            return Outcome.REJECTED, final_refusal(self, f"{prefix}: the sink is closing")
        stuck = self._stuck_refusal(prefix)
        return None if stuck is None else (Outcome.RETRYABLE, stuck)

    def _refuse_under_the_lock(self, prefix: str) -> None:
        """Raises the refusal :meth:`_refusal_under_the_lock` finds, for :meth:`flush`.

        Args:
          prefix: The start of the message, naming what the call would have done.

        Returns:
          None.

        Raises:
          SinkDeliveryError: The sink closed or began closing while the call waited, or a
            publish abandoned at an earlier deadline is still blocked in the driver and was
            abandoned at least ``publish_timeout`` ago.
        """
        refusal = self._refusal_under_the_lock(prefix)
        if refusal is not None:
            raise refusal[1]

    async def _round_on_loop(self, batch: list[dict[str, object]]) -> _Report:
        """The coroutine behind one round, run on the loop thread (SPEC-061 FR-002, SPEC-074).

        **Its first step is the wait on a young abandoned publish** (SPEC-104 FR-002,
        :meth:`_await_stuck`), before the connected flag and the probe. A publish that finishes
        inside its window lets the round go on with what remains of its one deadline, which may be
        nothing; one still pending when the window ends refuses the round with the latch's error,
        nothing published and no counter moved. The PING latch is not read here: it is read
        before the lock only, and a probe still outstanding is waited on by :meth:`_await_probe`.
        **SPEC-114 FR-003:** a round that did wait, and whose publish finished with less than
        :data:`RESUME_FLOOR` of its budget left, is refused the same way, by the floor's own
        error, rather than publishing into the sliver. Whether it waited is read before the wait,
        with the same read :meth:`_await_stuck` makes, on the loop thread with no await between.

        For a client the sink connected itself, a publish is made only after the server answers a
        round trip inside the round's one ``publish_timeout`` deadline, in both core and JetStream
        modes. The driver's flag stays in front of the round trip as the cheap refusal and is read
        again once the round trip is answered, immediately before the first publish. No answer
        means a refusal with nothing published and no counter moved (SPEC-032's rule: a failure
        reported to the worker is not also counted).

        **A core batch is then confirmed, or reported unconfirmed** (SPEC-061 FR-003). A core
        ``publish`` returns once its bytes are in the driver's pending buffer, which the driver's
        flusher task writes to the transport, while a PING is written to the transport directly.
        So the second round trip is sent only once the driver's public ``pending_data_size`` reads
        zero, waited for inside what remains of the deadline (:meth:`_drained`): then every
        publish is in the transport ahead of the PING, a single connection is processed in order,
        and an answered PONG means the server processed every publish before it. No answer,
        including when the buffer has not drained by the deadline, the deadline is already spent,
        or the client has become disconnected, makes every event published ``UNKNOWN`` and is
        announced once, never resent: the bytes are in flight to a server that may yet process
        them (M6), so a resend could deliver them twice, SPEC-018's rule for an unadjudicable
        batch. The next call is refused by the probe or its latch, so the stall is still
        reported. JetStream mode has no such step, since each publish already awaited its ack,
        and an injected client has none either. The second round trip is sent only while the
        client still reports itself connected. When the buffer does not drain, a probe is left
        outstanding (:meth:`_confirm`), ~~aged from the start of this call, so the latch already
        holds when this call returns~~ aged from when it was sent (SPEC-114 FR-004), so a call
        within one window of it waits on it and a call after the window is refused at once.

        Nothing is counted on the loop thread: the round's counts and lines are registered on the
        caller's thread from the report this returns, so none depends on a context reaching the
        loop, and a coroutine the backstop abandoned cannot register into a run that has ended.

        Args:
          batch: The events to publish.

        Returns:
          The round's report.

        Raises:
          None.
        """
        deadline = time.monotonic() + self.publish_timeout
        refusal = f"NATSSink published none of {len(batch)} event(s)"
        waited = self._publish_stuck()
        if not await self._await_stuck():
            return _Report(self._stuck_error(refusal))
        short = self._below_floor(deadline, refusal) if waited else None
        if short is not None:
            return _Report(SinkDeliveryError(short))
        if not self._is_connected():
            return _Report(SinkDeliveryError(f"{refusal}: the client is disconnected"))
        probing = self._probing()
        if probing:
            if not await self._await_probe(deadline):
                return _Report(
                    SinkDeliveryError(
                        f"{refusal}: no PONG from the server within {self.publish_timeout}s"
                    )
                )
            if not self._is_connected():
                return _Report(SinkDeliveryError(f"{refusal}: the client is disconnected"))
        published = await self._publish_all(batch, deadline)
        sent = any(state in ("ok", "abandoned") for state, _ in published.fates)
        unconfirmed = False
        if probing and not self._jetstream and sent:
            confirmed = self._is_connected() and await self._confirm(deadline, arm=True)
            unconfirmed = not confirmed
        return _Report(published=published, unconfirmed=unconfirmed)

    async def _drained(self, deadline: float) -> bool:
        """Waits until the driver's pending buffer is empty, so a PING cannot overtake it.

        The driver's ``pending_data_size`` counts bytes queued for its flusher task, and a PING
        bypasses that queue (the driver writes a PING to the transport directly and only bumps
        the counter, which the flusher's next run resets with the rest). A counter left non-zero by
        an outstanding probe's PING therefore clears as soon as the flusher runs, which on a
        connection that is draining at all it does; the only way it stays non-zero to the deadline
        is a peer that has stopped reading, and that batch is exactly the one that must be counted
        rather than confirmed. Polled on a timed yield at :data:`PENDING_POLL` rather than awaited
        on a driver future, because every driver future here is one the sink must not cancel. A
        client that does not publish the counter, or whose attribute raises, is treated as
        drained: the sink does not invent a loss for a client that never claimed the capability.

        Args:
          deadline: The ``time.monotonic()`` instant this call's own budget ends.

        Returns:
          True once the counter read zero, False when the deadline passed first.

        Raises:
          None.
        """
        while True:
            if self._pending_bytes() == 0:
                return True
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                return False
            await self._pause(min(PENDING_POLL, remaining))

    def _pending_bytes(self) -> int:
        """Reads the driver's public ``pending_data_size``, or zero when it cannot be read.

        Args:
          None.

        Returns:
          The bytes still queued for the driver's flusher, zero for a client without the counter.

        Raises:
          None.
        """
        try:
            return int(getattr(self._client, "pending_data_size", 0))
        except Exception:
            return 0

    async def _pause(self, seconds: float) -> None:
        """Yields the loop for a bounded time without a driver future and without cancelling one.

        A fresh never-resolved future waited with ``asyncio.wait`` and a timeout: the wait's own
        timer ends it, and a cancellation of the surrounding task is delivered cleanly, with no
        callback left to fire on a finished future.

        Args:
          seconds: How long to yield.

        Returns:
          None.

        Raises:
          None.
        """
        await asyncio.wait({self._loop.create_future()}, timeout=seconds)

    def _probing(self) -> bool:
        """Reports whether this client is one the sink asks the server about (SPEC-061 FR-002).

        Only a client the sink connected itself, because the sink cannot drive a client bound to
        another loop (M10), and only one that offers ``flush``: the sink does not invent a
        refusal for a client that never claimed the capability, the reason :meth:`_is_connected`
        gives for its own default.

        Args:
          None.

        Returns:
          True when the probe, the confirmation and the close's round trip apply.

        Raises:
          None.
        """
        return self._owns_client and getattr(self._client, "flush", None) is not None

    def _reconnects(self) -> int:
        """Reads the driver's reconnect counter, the public sign that its PONG queue was reset.

        Args:
          None.

        Returns:
          ``stats["reconnects"]``, or 0 when it cannot be read: an unreadable counter is a
          constant, so it can never look like a reconnect.

        Raises:
          None.
        """
        try:
            return int(self._client.stats["reconnects"])
        except Exception:
            return 0

    def _latched(self) -> bool:
        """Reports whether the outstanding probe is known to be unanswered (SPEC-061 FR-002).

        Read by caller threads **before** they take the lock and without one, so once the probe's
        window has passed every later caller is refused at once instead of queueing on the lock
        for its own ``publish_timeout`` — which on the orphan path is the
        application's thread (invariant 4). It is a pure function of one reference load:
        ``self._probe`` is replaced only by whole-tuple assignment on the loop thread, so a load
        sees the old tuple or the new one and never a mix, and nothing here mutates. A stale load
        can only refuse a caller whose probe was in fact still pending at the load; it can never
        let one through, because a caller that passes still runs the full answer check on the
        loop. The latch clears when the task finishes for any reason, when a reconnect moves the
        counter, or when the next call discards and re-sends.

        The probe it ages is whichever PING is outstanding: one a caller waited on, or one
        :meth:`_confirm` left behind when the driver's pending buffer did not drain by the
        deadline, which is how a stall that shows as a buffer that is not moving, rather than as
        an unanswered PING, arms the latch too. A publish the driver never returned from is the
        other latch's (:meth:`_stuck_refusal`), which since SPEC-104 ages from the abandonment
        rather than from the start of the call whose budget it spent
        (:data:`DRIVER_DEADLINE_MARGIN`).

        Args:
          None.

        Returns:
          True while the outstanding probe has gone unanswered for at least ``publish_timeout``
          since it was sent (since SPEC-114 FR-004 for the probe :meth:`_confirm` leaves behind
          too, which was dated from the start of the call whose budget it spent) and the driver
          has not reconnected since.

        Raises:
          None.
        """
        probe = self._probe
        if probe is None:
            return False
        task, sent_at, reconnects = probe
        return (
            not task.done()
            and time.monotonic() - sent_at >= self.publish_timeout
            and self._reconnects() == reconnects
        )

    async def _await_probe(self, deadline: float) -> bool:
        """Sends or reuses the one outstanding round trip and waits for it (SPEC-061 FR-002).

        The probe is a task running the driver's public ``flush(timeout=PROBE_FLUSH_TIMEOUT)``,
        and the sink waits on it with ``asyncio.wait`` and **never cancels it**, because a late
        PONG landing on a cancelled future kills the driver's reader while the status stays
        CONNECTED (M3). The rules, in the order the code applies them:

        A probe that finished before this call began is not evidence about now: its outcome was
        retrieved by its done callback, it is discarded, and a fresh PING is sent. A probe still
        pending is discarded only when the driver has reset its PONG queue, which its reconnect
        counter shows; the orphaned task is left to end on its own inner timeout, harmlessly,
        since its future is no longer in the driver's queue. Otherwise the pending probe is
        **reused**: this call waits on the same task, for at most the lesser of its own remaining
        deadline and ``publish_timeout`` less the probe's age, and a second PING is never stacked
        behind it, so at most one probe is outstanding.

        A probe is answered only if all three hold: the task completed without raising, the
        client reports itself connected when checked, and the reconnect counter still equals the
        value recorded when the PING was sent. The second and third exist because the driver's
        ``flush`` returns without a PONG when its reader or flusher task is done, which is the
        case while it is reconnecting (M9).

        Args:
          deadline: The ``time.monotonic()`` instant this call's own budget ends.

        Returns:
          True when the server answered during this call's wait, else False.

        Raises:
          None.
        """
        probe = self._outstanding_probe()
        if probe is None:
            probe = self._send_probe()
        task, sent_at, reconnects = probe
        now = time.monotonic()
        wait = min(deadline - now, self.publish_timeout - (now - sent_at))
        await asyncio.wait({task}, timeout=max(0.0, wait))
        if not task.done() or task.cancelled() or task.exception() is not None:
            return False
        return self._is_connected() and self._reconnects() == reconnects

    def _outstanding_probe(self) -> tuple[asyncio.Task[Any], float, int] | None:
        """Returns the probe still pending on the current connection, discarding any other.

        A probe that has finished is discarded, because its answer says nothing about now, and so
        is one still pending after the driver's reconnect counter moved, because the driver reset
        the PONG queue its future was in (SPEC-061 FR-002, rules 3 and 4). Runs on the loop thread,
        the only writer of ``self._probe``.

        Args:
          None.

        Returns:
          The pending probe's ``(task, sent_at, reconnects)``, or None when there is none.

        Raises:
          None.
        """
        probe = self._probe
        if probe is not None and (probe[0].done() or probe[2] != self._reconnects()):
            self._probe = probe = None
        return probe

    def _send_probe(self) -> tuple[asyncio.Task[Any], float, int]:
        """Sends one PING through the driver's public ``flush`` and records it as the probe.

        The caller has established that no probe is outstanding, so at most one ever is. The tuple
        is assigned whole, which is what lets :meth:`_latched` read it without a lock. Its second
        field is the instant the latch ages it from, ~~which is when the PING is sent unless the
        caller dates it earlier (:meth:`_confirm` dates it from the start of the call whose budget
        the stall spent)~~ which since SPEC-114 FR-004 is always when the PING is sent, the probe
        :meth:`_confirm` leaves behind included (:data:`DRIVER_DEADLINE_MARGIN` states the rule).

        Args:
          None.

        Returns:
          The new probe's ``(task, sent_at, reconnects)``.

        Raises:
          None.
        """
        task = self._loop.create_task(self._client.flush(timeout=PROBE_FLUSH_TIMEOUT))
        task.add_done_callback(_retrieve)
        probe = (task, time.monotonic(), self._reconnects())
        self._probe = probe
        return probe

    async def _confirm(self, deadline: float, *, arm: bool) -> bool:
        """Confirms the outbound buffer with a PING sent after it drained (SPEC-061 FR-003).

        Waits for the driver's pending buffer to read zero (:meth:`_drained`), then asks the
        server. **A PING sent before the buffer drained is liveness evidence only, never a
        confirmation**: it may have overtaken the publishes it would confirm. So a probe still
        outstanding at that point, one this call did not send, is waited out first as a liveness
        answer, and only then is a fresh PING sent, which is the one that confirms; at most one
        probe is ever outstanding, because the fresh one goes out only once the old one finished.

        When the buffer does not drain by the deadline nothing can confirm it, and with ``arm`` a
        probe is left outstanding without being waited for, so :meth:`_latched` has a PING to age.
        ~~That probe is aged from the start of the call whose budget it spent, ``deadline -
        publish_timeout``, not from when it was sent, so the latch holds for the very next caller
        (diff review frame 3, finding 2).~~ **Superseded by SPEC-114 FR-004:** it is aged from the
        instant it is sent. Dated from the start of the call, it was one window old the instant it
        was sent, so the very next caller was refused at once, and a stall a little longer than one
        budget lost a batch on an owned core client where every other client keeps it (M1: 163 to
        173 of 900 events at a 1.2-budget stall, none with send-time dating). Now a caller within
        that window reuses the probe and waits on it, for at most the rest of the window, and
        publishes if the server answers; one after the window is refused at once, as before. In a
        dead stall that costs the next caller one extra wait of up to a budget (M1: 0.99 s), after
        which both datings refuse at once. Only ``emit`` and ``flush`` arm. That PING is sent over
        the undrained buffer, and the rule above is what keeps it from ever confirming anything.
        ``close()`` passes ``arm=False``, since no call follows it.

        Args:
          deadline: The ``time.monotonic()`` instant this call's own budget ends.
          arm: Whether to leave a probe outstanding when the buffer does not drain.

        Returns:
          True when a PING sent after the buffer drained was answered within the deadline.

        Raises:
          None.
        """
        if not await self._drained(deadline):
            if arm and self._outstanding_probe() is None:
                self._send_probe()
            return False
        if self._outstanding_probe() is not None and not await self._await_probe(deadline):
            return False
        return await self._await_probe(deadline)

    def _is_connected(self) -> bool:
        """Reports whether the client can currently put anything on the wire (FR-004 AC-5).

        Probed by name, as ``flush`` is, because this sink is written against a driver it does not
        own and accepts an injected ``client=``. A client that does not publish the attribute is
        assumed connected: the guard exists to convert a *known* non-delivery into a reported one,
        and inventing a refusal for a client that never claimed to be disconnected would fail
        batches that were going to succeed. Since SPEC-061 FR-002 it is the cheap refusal in front
        of the server round trip rather than the only guard, and it is read again after the round
        trip is answered, immediately before the first publish.

        Args:
          None.

        Returns:
          True when the client reports itself connected, or says nothing about it.

        Raises:
          None. A driver whose attribute access raises is treated as connected, so a probe can
            never be the reason a batch fails.
        """
        try:
            connected = getattr(self._client, "is_connected", True)
        except Exception:
            return True
        return bool(connected)

    def losses(self) -> SinkLosses:
        """Reports events whose publish raised or went unconfirmed (SPEC-026 FR-002).

        The engine's totals (SPEC-074 FR-001). Read without the counters' lock in a forked child,
        where a lock a parent thread held at fork time may stay held; the child's counters can
        only be the inherited values, since the child publishes nothing.

        Args:
          None.

        Returns:
          The counters.

        Raises:
          None.
        """
        if os.getpid() != self._pid:
            return _unlocked(self.log_foundry_counters)
        return self.log_foundry_counters.losses()

    def close(self) -> None:
        """Closes the client under the sink's own deadline, then stops the loop thread (SPEC-061).

        Sets the closing flag **before** taking the lock, so emits queued on the lock are refused
        rather than served first (``threading.Lock`` is not FIFO, and a closer behind a stream of
        emits could otherwise wait indefinitely). A call already inside its coroutine finishes
        under its own bound. In a forked child this returns without touching the client, the loop
        or the thread, because the child acquired none of them (invariant 12); a second call, or
        one after the backstop closed the sink, returns without touching anything.

        **The sequence is the sink's own, not the driver's ``drain()``** (SPEC-061 FR-004).
        ``drain()`` cannot be bounded from outside: it swallows a cancellation and its ``finally``
        flush runs to the driver's own 10 s, measured at 12.00 s under a 2 s ``wait_for`` once a
        JetStream client holds its response-inbox subscription (M7). So under one deadline, the
        ``drain_timeout`` the caller passed or :data:`DEFAULT_CLOSE_TIMEOUT`, the loop thread runs
        a round trip through the FR-002 probe, sent once the driver's pending buffer has drained
        (:meth:`_drained`) so it confirms the outbound buffer rather than overtaking it, then
        ``client.close()`` as a task cancelled on expiry, then stops the loop. The round trip is
        skipped when the client is injected, has no ``flush``, reports itself disconnected, has a
        probe latched as unanswered, or has a publish abandoned and still pending, young or old
        (diff review frame 3: the drained wait then spent the whole deadline behind the blocked
        flush and the close raised about a PING it never sent), and a skipped round trip raises
        nothing: ~~emits were refused throughout~~ no emit published past either latch, since a
        call that meets a young abandoned publish waits for it rather than publishing while it is
        pending (SPEC-104), so nothing uncounted rides on it. One that **ran** and went unanswered
        raises ``TimeoutError`` after the loop is stopped, keeping the contract that the loop is
        closed regardless of what the flush raised; the probe's own exception is re-raised the same
        way.
        A failure of ``client.close()``, including the ``TypeError`` M8 measured while
        reconnecting, is absorbed rather than raised.

        ~~An injected client is not drained: its subscriptions are closed rather than drained, and
        whatever its own ``close()`` flushes is all that is flushed (M10).~~ **Superseded by
        SPEC-118 FR-001** (ruling Q10): an injected client is left open. The sink makes no call on
        it at all during ``close()``, no ``close``, ``flush`` or ``drain``, and still cancels and
        settles every task it left on its own loop, stops the loop, joins the thread and marks
        itself closed. Closing it lost an event: with a real client the caller connected on its
        own loop, a core event still in the client's buffer never reached a subscriber, and
        nothing counted it (M5).

        Args:
          None.

        Returns:
          None.

        Raises:
          TimeoutError: The round trip ran and went unanswered within the deadline, or the
            backstop bound expired on a wedged loop; the sink is closed either way.
          Exception: The round trip's own exception, when the driver's ``flush`` raised.
        """
        if os.getpid() != self._pid:
            return
        self._closing = True
        with self._lock:
            if self._closed:
                return
            try:
                answered, failure = self._run(
                    self._close_on_loop(), self._drain_timeout + CALL_SLACK
                )
            except _LoopWedgedError as err:
                raise TimeoutError(
                    f"NATSSink close: the loop did not answer within "
                    f"{self._drain_timeout + CALL_SLACK}s and was abandoned"
                ) from err
            self._closed = True
            self._stop_loop()
        if failure is not None:
            raise failure
        if answered is False:
            raise TimeoutError(
                f"NATSSink close: the server did not answer the closing PING within "
                f"{self._drain_timeout}s; the client is closed and the loop stopped"
            )

    async def _close_on_loop(self) -> tuple[bool | None, BaseException | None]:
        """The coroutine behind :meth:`close`, run on the loop thread (SPEC-061 FR-004).

        Step one is the round trip, when it applies (see :meth:`close`), waited for at most the
        whole deadline. Step two runs ``client.close()`` as a task under what remains of the
        deadline, cancelling it on expiry and absorbing any failure from it; a client without a
        ``close`` attribute skips it, and so, since SPEC-118 FR-001, does a client the caller
        injected, which is the caller's to close. The task's first step runs even when the
        deadline is already spent, because ``create_task`` schedules it before ``asyncio.wait``
        arms its timer and both land in the same loop iteration. Step three cancels every task
        still pending on the loop, the probe among them now that no PONG can arrive, and gives
        the cancellations half the join budget to run, so the loop is stopped with nothing
        "destroyed but pending". The driver's own ``_close`` swallows one cancellation of its own
        while it waits on its reconnection task, which is why step three cancels again rather
        than trusting step two's.
        Step two yields one loop iteration after its cancel, because two ``cancel()`` calls made
        before the task next runs coalesce into a single delivered cancellation: without the
        yield, step three's cancel would merge into step two's, the driver would swallow the one
        it received, and the close task would park through step three's wait to be ended only by
        the loop's stop.

        Neither an expired nor a failed step two skips step three, and the outcome is returned
        rather than raised so :meth:`close` decides the raise after the loop is stopped.

        Args:
          None.

        Returns:
          A pair: whether the round trip was answered (``None`` when it was skipped), and the
          round trip's own exception if it raised.

        Raises:
          None.
        """
        end = time.monotonic() + self._drain_timeout
        answered: bool | None = None
        failure: BaseException | None = None
        if (
            self._probing()
            and not self._latched()
            and not self._publish_stuck()
            and self._is_connected()
        ):
            try:
                answered = await self._confirm(end, arm=False)
            except Exception as err:
                failure = err
            probe = self._probe
            if probe is not None and probe[0].done() and not probe[0].cancelled():
                failure = probe[0].exception() or failure
        close = getattr(self._client, "close", None) if self._owns_client else None
        if close is not None:
            task = self._loop.create_task(close())
            done, _ = await asyncio.wait({task}, timeout=max(0.0, end - time.monotonic()))
            if not done:
                task.cancel()
                await self._pause(0)
            elif not task.cancelled():
                close_failure = task.exception()
                if close_failure is not None:
                    _diag.absorbed("closing the NATS client", close_failure)
        await self._settle_pending_tasks()
        return answered, failure

    async def _settle_pending_tasks(self) -> None:
        """Cancels every other task on the loop and lets the cancellations run (SPEC-061 FR-001).

        Args:
          None.

        Returns:
          None.

        Raises:
          None.
        """
        current = asyncio.current_task()
        pending = {task for task in asyncio.all_tasks(self._loop) if task is not current}
        for task in pending:
            task.cancel()
        if pending:
            await asyncio.wait(pending, timeout=LOOP_JOIN_TIMEOUT / 2)

    async def _publish_all(self, batch: list[dict[str, object]], deadline: float) -> _Published:
        """Publishes each event under one deadline for the whole batch (SPEC-047 FR-001).

        Per-event isolation stays because a partial batch must not be retried wholesale: the
        events that published would be delivered twice. What changes is that the *batch* is
        bounded rather than each event in it — applying the driver's ack timeout per item is
        ``n x timeout``, and ~~``Worker._final_drain`` hands the exit backlog over as one
        batch~~ a batch holds up to 1,000 events under a backlog, at exit as in the steady drain,
        since SPEC-090 FR-002 sends the exit backlog by the steady drain's rule.

        The two paths take the bound differently because the driver offers different handles. A
        JetStream publish accepts a ``timeout`` and is given ~~``min(DEFAULT_ACK_TIMEOUT,
        remaining)``~~ :func:`_driver_timeout` of the remainder (diff review frame 3: the bare
        remainder tied with this sink's own wait, which won, so every ack wait the budget capped
        read as abandoned instead of raised) — never the bare remainder, which would also hand
        the first event of a fresh budget a longer ack wait than the driver's own default. ~~A core publish accepts none and
        writes into the client's outbound buffer without waiting, so the deadline is checked
        between events, which is all there is to check.~~ **Corrected by SPEC-061 FR-001:** a
        publish can block without limit, because the driver force-flushes once its pending buffer
        passes 2 MiB and its flush timeout defaults to ``None``, so against a stalled peer the
        await never returns. The force-flush fires on the **cumulative** pending size, so several
        JetStream publishes into a peer that stopped reading reach it too, not only a single
        oversized payload. Every publish on either path therefore runs as a task waited under what
        remains of the deadline and **never cancelled** (the driver swallows the cancellation, and
        bytes already in its buffer may yet land, SPEC-061 M3 and M6). One that outlives the
        deadline is abandoned with a reference kept until close, counted as published so the batch
        is not sent back for a retry that could duplicate it, and the events after it as
        unattempted. For a core client the sink probes, FR-003's confirmation then decides whether
        the batch is confirmed or counted: the abandoned publish's bytes are already queued ahead of
        any PING it sends, so its answer judges them too. Wherever no confirmation will run --
        the JetStream path, an injected client, a client without ``flush`` -- the abandoned
        publish is counted as unconfirmed here and announced; before frame-2 finding 1 an injected
        core client's was counted nowhere, so a batch of one returned with ``failed`` at zero. An
        abandoned publish also arms the abandoned-publish latch (:meth:`_stuck_refusal`) until it
        finishes, aged from the instant it was abandoned (SPEC-104).

        Nothing is counted here (SPEC-074 FR-004): each event's fate is returned — published,
        raised (with the exception's type), abandoned or never attempted — and the round maps
        them. An event whose publish **raised** is a driver failure; ~~an event **never
        attempted** because the budget expired is a loss only when something else in the round
        was published, since otherwise the round is resent whole, as 1.x's raise sent the batch
        back to the worker — the rule :meth:`~log_foundry.sinks.kafka.KafkaSink.flush` applies to
        its own queued remainder.~~ **Superseded by SPEC-102 FR-001:** an event **never
        attempted** because the budget expired, or because a publish before it was abandoned, is
        resendable whatever else the round did. When nothing was published the round is resent
        whole, as 1.x's raise sent the batch back to the worker; when something was, the event is
        ``RETRYABLE`` and the run's later rounds resend it, since it never reached the driver and
        a resend cannot duplicate it. It is counted and announced only if it is still unresolved
        when the run ends, by the round that ended it.

        **SPEC-114 FR-001 and FR-002:** each JetStream publish of a keyed event (:func:`_key_of`)
        carries ``Nats-Msg-Id`` ``<subject>:<log_id>``, and its index is recorded as keyed once the
        publish was handed to the driver. A raise from the awaited publish arrives wrapped in
        :class:`_PublishRaisedError`, so it is told apart from a raise while encoding the payload or
        building the call, which never reached the driver: only the first records the keyed index
        as timed out (a subclass of the builtin ``TimeoutError``, read through the type's MRO with
        :func:`~log_foundry._diag.is_a`) or reached (not cleared by
        :func:`~log_foundry.sinks._classify.may_have_landed`). Neither read runs any code of the
        exception's class. A core publish is never keyed.

        Args:
          batch: The events to publish.
          deadline: The ``time.monotonic()`` instant the whole emit must finish by.

        Returns:
          Each event's fate, in batch order.

        Raises:
          None.
        """
        target = self._client.jetstream() if self._jetstream else self._client
        fates: list[tuple[str, str]] = []
        keyed: set[int] = set()
        timed_out: set[int] = set()
        reached: set[int] = set()
        for index, event in enumerate(batch):
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                break
            key = _key_of(event, self._subject) if self._jetstream else None
            try:
                payload = json.dumps(event).encode("utf-8")
                if not await self._publish_bounded(target, payload, remaining, key):
                    fates.append(("abandoned", ""))
                    if key is not None:
                        keyed.add(index)
                    break
            except _PublishRaisedError as raised:
                error = raised.error
                fates.append(("raised", _diag.type_name(error)))
                if key is not None:
                    keyed.add(index)
                    if _diag.is_a(error, TimeoutError):
                        timed_out.add(index)
                    if may_have_landed(error):
                        reached.add(index)
            except Exception as err:
                fates.append(("raised", _diag.type_name(err)))
            else:
                fates.append(("ok", ""))
                if key is not None:
                    keyed.add(index)
        fates.extend([("unattempted", "")] * (len(batch) - len(fates)))
        kind = "JetStream publish" if self._jetstream else "publish"
        return _Published(
            fates,
            self._jetstream or not self._probing(),
            kind,
            frozenset(keyed),
            frozenset(timed_out),
            frozenset(reached),
        )

    async def _publish_bounded(
        self, target: Any, payload: bytes, remaining: float, key: str | None = None
    ) -> bool:
        """Runs one publish as a task and waits for it under the remaining budget.

        A JetStream publish is also given the driver's ``timeout`` for its ack wait, through
        :func:`_driver_timeout`: the lesser of :data:`DEFAULT_ACK_TIMEOUT` and the remainder less
        :data:`DRIVER_DEADLINE_MARGIN`, so an ack wait the budget caps expires in the driver, which
        raises it, rather than tying with this wait and reading as abandoned. A JetStream publish
        abandoned here therefore means the driver ignored its own timeout. A core publish takes
        no timeout. The task is
        never cancelled (see :meth:`_publish_all`); one that outlives the budget is kept in
        ``self._abandoned`` so it is neither collected mid-flight nor left with an unretrieved
        exception, and is cancelled at close with every other pending task. It is also recorded
        in ``self._stuck``, the abandoned-publish latch, beside the ``time.monotonic()`` instant it
        was abandoned, which the latch ages from (SPEC-104 FR-001), until its done callback clears
        it.

        **SPEC-114 FR-001:** a JetStream publish of a keyed event passes ``headers={"Nats-Msg-Id":
        key}``, the driver's own argument, so the server discards a second copy it has already
        stored within its stream's ``duplicate_window``; an event that is not keyed, and every
        core publish, passes no ``headers`` at all. An injected client whose ``publish`` refuses
        the argument raises ``TypeError`` at the call that builds the publish, before anything
        reaches the driver, and that raise propagates as it is. Only a raise from the awaited
        task is wrapped in :class:`_PublishRaisedError`, which is how :meth:`_publish_all` knows the
        driver was handed the publish.

        Args:
          target: The client or JetStream context to publish on.
          payload: The encoded event.
          remaining: Seconds left in the batch's deadline.
          key: The ``Nats-Msg-Id``, ``<subject>:<log_id>``, for a keyed JetStream publish, else
            ``None``.

        Returns:
          True when the publish completed within the budget, False when it was abandoned.

        Raises:
          _PublishRaisedError: Holding whatever the awaited publish raised.
          Exception: Whatever building the publish call raised, unwrapped.
        """
        if self._jetstream:
            keyed: dict[str, dict[str, str]] = (
                {} if key is None else {"headers": {"Nats-Msg-Id": key}}
            )
            publish = target.publish(
                self._subject,
                payload,
                timeout=_driver_timeout(remaining, DEFAULT_ACK_TIMEOUT),
                **keyed,
            )
        else:
            publish = target.publish(self._subject, payload)
        task = self._loop.create_task(publish)
        task.add_done_callback(_retrieve)
        done, _ = await asyncio.wait({task}, timeout=remaining)
        if not done:
            self._abandoned.add(task)
            task.add_done_callback(self._abandoned.discard)
            self._stuck = (*self._stuck, (task, time.monotonic()))
            task.add_done_callback(self._unstick)
            return False
        try:
            task.result()
        except Exception as err:
            raise _PublishRaisedError(err) from err
        return True

    def _unstick(self, task: asyncio.Task[Any]) -> None:
        """Clears a finished abandoned publish from the latch; a done callback on the loop thread.

        Replaces the tuple whole rather than mutating it, so a caller thread reading it without a
        lock sees the old tuple or the new one and never a set changing size under its iteration.
        Each entry is a ``(task, abandoned_at)`` pair since SPEC-104, and the finished task's pair
        is the one dropped.

        Args:
          task: The abandoned publish that finished.

        Returns:
          None.

        Raises:
          None.
        """
        self._stuck = tuple(entry for entry in self._stuck if entry[0] is not task)

    def flush(self) -> None:
        """Pushes the client's outbound buffer onto the wire without closing (SPEC-036 FR-002).

        Core ``publish()`` writes into the client's own outbound buffer and returns; the network
        write happens on the driver's flusher task. That is why ``log_foundry.flush()`` could not
        reach a published-but-unwritten event before this hook. Under JetStream ``publish()``
        awaits an ack, so there is nothing pending and this costs a round trip at worst.

        For a client the sink connected itself this is the FR-002 probe, bounded by
        ``publish_timeout`` and by the latch, and it raises ``SinkDeliveryError`` when the round
        trip goes unanswered or the client reports itself disconnected (SPEC-061 FR-004). The
        driver's 10 s ``FlushTimeoutError`` can no longer escape from it, and this never cancels a
        PONG wait; the driver still cancels futures of its own, so this is narrower than the claim
        that the M3 hazard is gone. It counts nothing. An injected client, or one with no
        ``flush``, keeps the bare driver call and whatever it raises, run as a task waited under
        ``publish_timeout`` and never cancelled (M3 again, on the injected client): a flush that
        outlives the budget is abandoned and reported as ``SinkDeliveryError``, and the sink stays
        usable, where before this bound a slow injected flush reached the backstop and closed the
        sink for good.

        Takes the same lock :meth:`emit` does and runs the same guards in the same order, for the
        reasons recorded there, and since SPEC-104 it waits for a young abandoned publish first,
        as a round does (:meth:`_flush_on_loop`).

        Args:
          None.

        Returns:
          None.

        Raises:
          SinkDeliveryError: The sink is closed or closing, this is a forked child, either latch
            holds (the abandoned-publish one once its publish is one ``publish_timeout`` old, or
            when that publish is still pending at the end of this call's wait on it), that
            publish finished with less than :data:`RESUME_FLOOR` of the budget left (SPEC-114
            FR-003), the round trip went unanswered or the client is disconnected, or the
            backstop bound expired.
          Exception: Whatever an injected client's driver raises while flushing.
        """
        self._refuse_outside_the_lock("NATSSink cannot flush")
        with self._lock:
            self._refuse_under_the_lock("NATSSink cannot flush")
            try:
                self._run(self._flush_on_loop(), self.publish_timeout + CALL_SLACK)
            except _LoopWedgedError as err:
                raise final_refusal(
                    self,
                    f"NATSSink cannot flush: no answer within {self.publish_timeout + CALL_SLACK}s,"
                    " the loop is wedged and the sink is now closed"
                ) from err

    async def _flush_on_loop(self) -> None:
        """The coroutine behind :meth:`flush`, run on the loop thread.

        Its first step, for every client, is :meth:`_await_stuck`, as for a round (SPEC-104
        FR-002): an abandoned publish still pending when its window ends refuses the flush with
        the latch's error before anything reaches the driver, and one that finished lets the
        flush go on under what remains of its deadline. **SPEC-114 FR-003:** when it did wait and
        less than :data:`RESUME_FLOOR` of the budget is left, the flush raises the floor's error
        instead of attempting the client's flush or :meth:`_confirm` with what is left, so a
        refused flush leaves no probe behind and arms no latch (P1: a 5 ms injected flush right
        after such an abandonment raised "did not return" with about 3 ms left).

        Args:
          None.

        Returns:
          None.

        Raises:
          SinkDeliveryError: A probed client is disconnected or did not answer the round trip, an
            abandoned publish was still pending when its window ended, or it finished with less
            than the resume floor of the budget left.
          Exception: Whatever an injected client's driver raises while flushing.
        """
        deadline = time.monotonic() + self.publish_timeout
        waited = self._publish_stuck()
        if not await self._await_stuck():
            raise self._stuck_error("NATSSink cannot flush")
        short = self._below_floor(deadline, "NATSSink cannot flush") if waited else None
        if short is not None:
            raise SinkDeliveryError(short)
        if not self._probing():
            await self._flush_client(deadline)
            return
        if not self._is_connected():
            raise SinkDeliveryError("NATSSink cannot flush: the client is disconnected")
        if not await self._confirm(deadline, arm=True):
            raise SinkDeliveryError(
                f"NATSSink cannot flush: no PONG confirmed the outbound buffer within "
                f"{self.publish_timeout}s"
            )

    async def _flush_client(self, deadline: float) -> None:
        """Flushes an injected client if it offers a flush, probed by name, under the deadline.

        Probed by name because the sink is written against a driver it does not own, and a client
        without the method has nothing buffered to push. The call runs as a task waited with
        ``asyncio.wait`` and never cancelled, because an injected ``nats-py`` client's flush is a
        PONG wait too (M3); one that outlives the deadline is kept in ``self._abandoned`` and
        reported, and the sink stays open.

        Args:
          deadline: The ``time.monotonic()`` instant this call's own budget ends.

        Returns:
          None.

        Raises:
          SinkDeliveryError: The flush did not return within the deadline.
          Exception: Whatever the driver raises while flushing.
        """
        flush = getattr(self._client, "flush", None)
        if flush is None:
            return
        task = self._loop.create_task(flush())
        task.add_done_callback(_retrieve)
        done, _ = await asyncio.wait({task}, timeout=max(0.0, deadline - time.monotonic()))
        if not done:
            self._abandoned.add(task)
            task.add_done_callback(self._abandoned.discard)
            raise SinkDeliveryError(
                f"NATSSink cannot flush: the client's flush did not return within "
                f"{self.publish_timeout}s"
            )
        task.result()


def _publish_line(kind: str) -> Callable[[], None]:
    """Returns SPEC-061's line for one publish that raised, naming its exception's type.

    Args:
      kind: The exception's type name, never its text (invariant 11).

    Returns:
      The line, as a no-argument callable for the run context.

    Raises:
      None.
    """
    return lambda: _diag.lost("event", 1, f"NATSSink publish, {kind}")


def _unlocked(counters: SinkCounters) -> SinkLosses:
    """Reads a forked child's inherited counters without the lock a parent thread may hold.

    Args:
      counters: The sink's counters.

    Returns:
      The totals as a ``SinkLosses``.

    Raises:
      None.
    """
    return SinkLosses(
        dropped=counters.dropped_events,
        failed=counters.failed_events,
        resent=counters.resent_events,
    )
