"""Sink-lifecycle facilities shared by both delivery paths (SPEC-033 FR-005)."""

from __future__ import annotations

import atexit
import collections
import contextlib
import dataclasses
import enum
import functools
import gc
import os
import queue
import sys
import threading
import weakref
from itertools import islice
from time import monotonic
from typing import TYPE_CHECKING, Protocol, cast

from log_foundry import _diag, _fork, _sink_arg

if TYPE_CHECKING:
    from collections.abc import Callable, Iterable, Iterator, Mapping, Sequence
    from types import FrameType

    from log_foundry.results import FlushResult
    from log_foundry.sinks.base import Sink
    from log_foundry.worker import EventLedger, Health, Worker, _FlushMarker, _Reading

DEFAULT_SHUTDOWN_TIMEOUT = 30.0
"""Seconds :meth:`Worker.stop` will wait for the drain thread (SPEC-027 FR-004).

Generous, because the ordinary case is a fast drain and expiring early would abandon events
that were about to be delivered. Bounded at all, because ``shutdown()`` runs from ``atexit``
and an unbounded join there is a hung process.

It lives here rather than in ``worker.py`` because the lifecycle owner binds it as a **def-time**
default (SPEC-040 FR-001), and a def-time default cannot come from the function-local import this
module uses to stay off ``worker``'s import path. ``worker.py`` re-exports it, so
``log_foundry.worker.DEFAULT_SHUTDOWN_TIMEOUT`` and the public ``log_foundry`` export are
unchanged.
"""

DEFAULT_SWAP_TIMEOUT = 5.0
"""Seconds a late ``configure(sink=...)`` will spend draining the previous sink (SPEC-030 FR-003).

Shorter than the shutdown budget on purpose: this runs on the caller's thread inside a
configuration call, where a long stall is a startup that appears to hang, and what is at risk
is a sink swap rather than the tail of the whole process.

Here rather than in ``worker.py`` for the reason :data:`DEFAULT_SHUTDOWN_TIMEOUT` is, and
re-exported the same way.
"""

DEFAULT_CLOSER_GRACE = 2.0
"""Seconds a shutdown gives an outstanding swapped-out close to finish.

Deliberately much smaller than the shutdown budget it is carved from. This is a last chance for
a close that is *nearly* done, not a second full attempt: it already had the swap's whole budget
(``DEFAULT_SWAP_TIMEOUT``) before ``shutdown`` was ever called, so one still running here is far
more likely stuck than slow, and every second spent on it is a second the process does not exit.
"""


class State(enum.Enum):
    """The process's lifecycle state, stored by the runtime and checked by every call (SPEC-078).

    SPEC-077 introduced it as an observer, derived from the flags and deciding nothing. SPEC-078
    makes it the authority: the settled part is stored in :attr:`Runtime._current`, written only
    by :meth:`Runtime._move` inside critical sections the calls already take, and the lifecycle
    calls take the answer the transition table gives for the column they find on entry
    (:meth:`Runtime._column`). The two transient states are read off the token sets, which is
    what keeps both writes free of a new lock acquisition.

    **``CLOSED`` keeps three arrows out, by decision** (SPEC-078 FR-004). After a ``shutdown()``
    that built no worker, a ``@trace`` call builds a live worker, delivers and reads ``RUNNING``
    (SPEC-044 FR-001 refused a permanent retirement fence). After a ``shutdown()`` that stopped a
    worker, the same call is counted in ``submitted_after_shutdown`` and the state stays
    ``CLOSED`` (SPEC-019, SPEC-030: reported, not restarted). An orphan log after either reaches
    the configured sink and arms it again (SPEC-032). Making ``CLOSED`` terminal would turn the
    first case's delivered events into ``submitted_after_shutdown``, which a minor release may not
    do. ``SWAPPING`` is entered from ``CLOSED`` as well as ``RUNNING``, when something is owed.

    The values are ``enum.auto()`` because nothing reads them, and a literal ``"draining"`` would
    be filed by ``tests/test_worker_predicate_roster.py`` as a worker question, its sentinel
    vocabulary including that word.

    Attributes:
      UNCONFIGURED: Nothing owed, built or retired. Stored, it is also the dispatch column of a
        process whose configured sink has resolved, which :attr:`Runtime.state` reports as
        ``RUNNING``.
      RUNNING: A live worker, or a sink owed a close, and not retired.
      SWAPPING: ``_swap_sink`` is inside its work.
      DRAINING: ``_shutdown_worker`` is inside its body, ``shutdown()`` and the exit drain alike.
      CLOSED: Retired, with no live worker.
    """

    UNCONFIGURED = enum.auto()
    RUNNING = enum.auto()
    SWAPPING = enum.auto()
    DRAINING = enum.auto()
    CLOSED = enum.auto()


class _Op(enum.Enum):
    """The six lifecycle calls the transition table has a row for (SPEC-078 FR-004).

    The values are ``enum.auto()`` for :class:`State`'s reason: a literal would be filed by the
    predicate roster if it ever matched one of its sentinel words.

    Attributes:
      BUILD: A span needs a worker and none exists (``_get_worker``'s inner check).
      ARM: An orphan log reaches a sink not owed (``_note_orphan_emit``'s locked branch).
      SWAP: ``configure(sink=...)``, through :func:`_swap_sink`.
      FLUSH: ``flush()``, through :func:`_flush_worker`.
      STOP: ``shutdown()`` or the exit drain, through :func:`_shutdown_worker`.
      FORK: A forked child's entry, :func:`_clear_after_fork`.
    """

    BUILD = enum.auto()
    ARM = enum.auto()
    SWAP = enum.auto()
    FLUSH = enum.auto()
    STOP = enum.auto()
    FORK = enum.auto()


class _Rule(enum.Enum):
    """How one close in flight is run and waited for (SPEC-078 FR-002).

    Today's three rules, gathered rather than changed: SPEC-030 keeps the live sink's close on the
    calling thread, SPEC-046 joins a shutdown's fan-out in full because a daemon that exit kills
    loses what it was flushing, and SPEC-030 FR-003 detaches a swapped-out close and grants it
    only the closer grace, since it already had the swap's whole budget.

    Attributes:
      INLINE: Closed on the calling thread.
      JOINED: A shutdown's fan-out thread, joined in full.
      GRACED: Detached; joined to the swap's budget by the swap, then to the shutdown's one grace.
    """

    INLINE = enum.auto()
    JOINED = enum.auto()
    GRACED = enum.auto()


class _Operation:
    """The slow half of a ``SWAP`` or a ``STOP``, and the token that holds its state (SPEC-078).

    Built once per call, before that call's first critical section, and added to
    :attr:`Runtime._swaps_running` or :attr:`Runtime._stops_running` inside it; discarded in the
    call's ``finally`` by one lock-free ``set.discard`` (SPEC-077 FR-002). Its ``deadline`` is
    computed here and nowhere else, and every slow step of the call reads what remains of it.

    It is built **before** the lock rather than inside it so that a call blocked behind
    ``Worker(_ensure_sink())``, which runs under ``_state._lock``, does not have its budget start
    only after that wait: the deadline is the instant the caller asked, as it was when the call
    computed a local.

    ``budget`` is the caller's timeout as given, kept only so :meth:`Worker.stop` can render it in
    its expiry line. The stop's join does not read it: it ends at the deadline
    :meth:`Worker.claim_stop` recorded from this operation.

    ``grace_end`` is written only by :meth:`_CloseRegistry._open_grace`, at the first graced wait
    of a ``STOP``, and every later graced wait of the same call ends at it, which is what makes
    the closer grace spent once per call (FR-002).

    ``drained`` records that a ``STOP`` has made its **last take** of the owed record, and it is
    what bounds the one changed cell of the transition table: a swap during a drain with no live
    worker declines only while some drain still has a take ahead of it, because only then does
    the drain own every owed close. It is written under ``_state._lock``, in the critical section
    where the last take becomes known — the final pass's take; the first pass's, when no
    bystander was waited on, no sink was passed over for another thread's mark (SPEC-116 FR-003),
    no late worker can still be registered and the take did not decline; or the section that
    reads the late worker, when there is none, nothing was waited on and no take declined — and
    read by :meth:`Runtime._take_ahead` under the same lock.
    ``late_possible`` is whether a worker built now would still be registered as this call's late
    worker: true from a no-worker shutdown's entry until the section that lowers
    ``_shutdown_running``.

    ``publishing_worker`` is the worker a take of this ``STOP`` declined for
    (:func:`_take_declines`): the current signal was that worker's unset event, published by its
    build after the call's entry, so the take took nothing and left the worker to the call.
    :func:`_shutdown_worker` sets that worker's event, takes again, joins the worker, and clears
    this before the final pass. While it is set the call still has a take ahead after a join, so
    no section marks the call ``drained``, as through a late worker's join. It is read and written only on the call's own
    thread; ``drained``, which other threads read, stays under ``_state._lock``. The name carries
    ``worker`` on purpose: ``tests/test_worker_predicate_roster.py`` finds a guard by the tokens
    it names, and every test of this attribute is a question about a worker.

    ``decided`` is what a ``STOP`` waits on for a ``SWAP`` in flight (the fix after SPEC-079 for a
    shutdown landing mid-swap). A swap with a live worker retargets it and then, in a second
    critical section, arms the sink it installed and releases the one it displaced (where a
    stop's take already took the installed sink, :attr:`withheld` below, its arm is a withheld
    one or none); a shutdown
    taking the owed record between the two closed the displaced sink and left the installed one
    unarmed, so ``shutdown()`` returned with it open. :func:`_swap_sink` sets the event once its
    last critical section has run, before it joins its closers, and again in its ``finally``, so
    no exit leaves it unset. ``thread`` is the ``threading.get_ident()`` of the call that built
    the token, which lets a shutdown on the swap's own thread skip its own token rather than
    wait on itself. ``grace_spent`` is how long a ``STOP`` waited on those events, which
    :meth:`_CloseRegistry._open_grace` deducts so the call still spends one closer grace at most.

    Attributes:
      kind: ``_Op.SWAP`` or ``_Op.STOP``.
      deadline: The ``time.monotonic()`` instant the caller's budget expires, or ``None``.
      budget: The caller's timeout as given, for a diagnostic only.
      grace_end: The instant every graced wait of this call ends, once one has started.
      drained: Whether this ``STOP`` has made its last take of the owed record.
      late_possible: Whether a worker built now would be this ``STOP``'s late worker.
      decided: Set once a ``SWAP`` has taken its decision, so a ``STOP`` may take after it.
      thread: The ident of the thread that built this token.
      grace_spent: Seconds this ``STOP`` spent waiting on swaps to decide, carved from its grace.
      unsettled: The swaps this ``STOP`` gave up waiting on and had not seen decide by its last
        take, for the not-decided lines :func:`_announce_unsettled` chooses between per swap.
      publishing_worker: The worker whose unset event made a take of this ``STOP`` decline,
        until the call has stopped it, or ``None``.
      installing: The sink a ``SWAP`` published before its config write installs, until the
        change ends (SPEC-097 FR-001); ``None`` for a ``STOP`` and once the change has ended.
      withheld: Whether a ``_close_owed`` take took ``installing`` since the config named it,
        so the change does not arm that sink ordinarily again: it arms nothing where nothing can
        write it afterwards (with no worker, where the take saw the worker it retargets retired,
        :attr:`withheld_saw`, or after a ``declined`` retarget), unless the deciding section
        cedes a kept sink into that sink's graph (SPEC-108 FR-001), and wherever it arms it
        records a withheld arm, which owes the sink no close of its own until something writes
        it (SPEC-119 FR-001); written and read under ``_state._lock``.
      withheld_saw: The worker the marking take read, recorded only when it had already retired,
        else ``None`` (SPEC-108 FR-001); each marking take overwrites it. Written and read under
        ``_state._lock``.
      withheld_entry: The in-flight entry the marking take's take of ``installing`` returned,
        recorded beside :attr:`withheld_saw` and overwritten as it is (SPEC-119 FR-001). The
        withheld arm keeps it, and a discharge of it with no performed close turns that arm
        ordinary (:meth:`_CloseRegistry.unclosed`).
      detach: Whether this ``STOP`` runs a sink change's deferred stops (SPEC-097 FR-002), so
        every close it takes is detached onto a closer thread and none runs inline.
      change: The ``config._change_sink`` frame that published this ``SWAP`` (SPEC-097 FR-002),
        until that change ends; ``None`` for every other operation. What it published counts as
        in flight only while this frame is on its thread's stack (:func:`_on_stack`).
      deferred: The deadlines of the stops deferred to this change while it is the registered
        taker (:attr:`Runtime._deferred_taker`), taken by the change's own end.
      exiting: Whether this ``STOP`` is the exit drain, set in its entry section from
        :func:`_shutdown_worker`'s ``exiting`` (SPEC-116 FR-004): its final take then closes a
        sink another thread is still inside, where a ``shutdown()``'s leaves it owed.
      first_take: Whether this ``STOP`` has made a take that handed a sink to a closer, set in
        that take's section (SPEC-116 FR-005); from then on an orphan log records what it reaches.
      took: The sinks this ``STOP``'s takes handed to a closer, by ``id`` with the sink held,
        written in the takes' sections; a sink put back is not among them, including one the
        pass-over beneath a sink left in the record sets aside, popped once that is known.
      reached: The sinks an orphan log reached after :attr:`first_take`, by ``id`` with the sink
        held, written by :func:`_note_orphan_emit` on both of its branches with no new lock; one
        not in :attr:`took` makes :func:`_shutdown_worker` run its final pass for it (#21).
    """

    def __init__(self, kind: _Op, timeout: float | None) -> None:
        """Fixes the call's deadline from the caller's timeout, once.

        Args:
          kind: Which call this is the slow half of.
          timeout: The caller's timeout in seconds, or ``None`` for an unbounded call.

        Returns:
          None.

        Raises:
          None.
        """
        self.kind = kind
        self.budget = timeout
        self.deadline: float | None = None if timeout is None else monotonic() + timeout
        self.grace_end: float | None = None
        self.drained = False
        self.late_possible = False
        self.decided = threading.Event()
        self.thread = threading.get_ident()
        self.grace_spent = 0.0
        self.unsettled: list[_Operation] = []
        self.publishing_worker: Worker | None = None
        self.installing: Sink | None = None
        self.withheld = False
        self.withheld_saw: Worker | None = None
        self.withheld_entry: _Close | None = None
        self.detach = False
        self.change: FrameType | None = None
        self.deferred: list[float | None] = []
        self.exiting = False
        self.first_take = False
        self.took: dict[int, Sink] = {}
        self.reached: dict[int, Sink] = {}


class _CallsHere(threading.local):
    """What the calling thread has in flight on the command path (SPEC-097).

    A ``threading.local`` subclass whose defaults live on the class, so a thread that never set
    one reads it through a plain attribute load, which calls nothing; ``getattr`` with a default
    would add a call to every wrapped public call (the pattern ``_diag._Window`` uses). It is per
    OS thread rather than a ``contextvars`` value on purpose: what it records is a call on this
    thread's stack, a sink change in flight here, and a task or thread the call starts is not
    inside it.

    Attributes:
      published: The sink change this thread published before its config write and has not yet
        handed to :func:`_swap_sink`, or ``None`` (FR-001).
      waiting: The lifecycle calls held on this thread while it was inside a library lock
        section, in the order they were made, or ``None`` (FR-004).
      flushing: How deep this thread is in its own ``flush()``'s wait on its marker (FR-004).
    """

    published: _Operation | None = None
    waiting: list[Callable[[], object]] | None = None
    flushing: int = 0


class _Close:
    """One close in flight: the event a bystander waits on, its rule and its thread (SPEC-078).

    It holds **no sink**, as ``_Closing`` did not: an owned object holding a sink would hand any
    route by which the fork walk reached it superseded sinks to run fork hooks on. Since SPEC-079
    the walk does not reach :data:`_state` at all, and the child's :func:`_clear_after_fork`
    drops every in-flight entry, this event with it, so nothing in a child repairs or waits on it.
    The thread is not this package's, so holding it is safe.

    **It counts its participants.** A release that finds a close of the same sink already in
    flight joins that entry rather than starting a second (a wrapper forwarding the close of a
    child a swap is closing detached, say). The entry leaves the registry, and its event is set,
    only when the last participant finishes. Discharging it at the first finish would drop a
    still-running detached thread out of the shutdown's graced wait and out of
    ``health().closing_sinks`` while that close was still going on.

    Attributes:
      event: Set when the last participant in this close has finished, however it finished.
      rule: Which rule runs and waits for it.
      threads: Every thread performing it, one per detached participant, in the order they
        started; empty for an inline close and until one starts. A list rather than one slot so
        that a second participant's thread never overwrites the first's: the full join, the
        graced wait and ``health().closing_sinks`` each see all of them.
      participants: How many releases are performing this close; guarded by the registry's lock.
      unclosed: Whether a participant discharged it without performing the close, set by
        :meth:`_CloseRegistry.unclosed` before the discharge (SPEC-119 FR-001), so a sink change
        that a take holding this entry withheld, and that decides only afterwards, arms its sink
        ordinarily rather than withheld.
    """

    def __init__(self, rule: _Rule) -> None:
        """Builds an unset event for one close.

        Args:
          rule: Which rule runs and waits for this close.

        Returns:
          None.

        Raises:
          None.
        """
        self.event = threading.Event()
        self.rule = rule
        self.threads: list[threading.Thread] = []
        self.participants = 1
        self.unclosed = False


def _weak_or_strong(sink: object) -> object:
    """Returns a weak reference to *sink*, or the sink itself when its type refuses one.

    No callback, for :class:`_Entry`'s reason: a callback runs inside the collector, on whatever
    thread allocates. Creating the reference runs none of the sink's code. A sink stored as itself
    is held for as long as the record holding it keeps the entry, as ``_Entry`` holds such a sink
    for life.

    Args:
      sink: The sink a record is about to hold.

    Returns:
      A ``weakref.ref`` to it, or the sink when it cannot be weakly referenced.

    Raises:
      None.
    """
    try:
        return weakref.ref(sink)
    except TypeError:
        return sink


class _Member:
    """One sink the library closes after a caller's wrapper that holds it (SPEC-101).

    A **persistent** member has ``closing`` ``None``: it was attached at a ``configure()``, or by a
    forward a keep spared, and it stays attached for as long as its holder lives, so the library
    closes it after every close of the holder it makes. It is held weakly where its type allows,
    so the record keeps no sink alive. An **ordered** member carries the in-flight entry of the
    take that removed it from the owed record (FR-002): it is held strongly, closed once after the
    holder, and dropped; until then its entry stays in flight, so a bystander waits for it. The two
    kinds sit side by side on one holder, and an ordered member never replaces a persistent one.

    Attributes:
      ref: The member, or a weak reference to it for a persistent member whose type allows one.
      closing: The ordered member's taken entry, or ``None`` for a persistent member.
    """

    __slots__ = ("closing", "ref")

    def __init__(self, member: Sink, closing: _Close | None) -> None:
        """Records one member, weakly when it is persistent and its type allows.

        Args:
          member: The sink closed after its holder.
          closing: The entry of the take that ordered it, or ``None`` for a persistent member.

        Returns:
          None.

        Raises:
          None.
        """
        self.ref: object = member if closing is not None else _weak_or_strong(member)
        self.closing = closing

    def referent(self) -> Sink | None:
        """Returns the member while it is alive.

        Args:
          None.

        Returns:
          The member, or ``None`` once a weakly held member was collected.

        Raises:
          None.
        """
        return cast("Sink | None", _referent(self.ref))


class _CloseRegistry:
    """Every close the library owes and every close in flight, with the moves between them.

    SPEC-078 FR-001. A close passed through three facts held in four places: **owed**
    (``Runtime._owed``), **in flight** (``_closing_now`` under its own leaf lock) and, for a
    detached close, **its thread** (``_closers`` under another), plus the fan-out threads
    :func:`_close_owed` kept in a local list. The moves between them were written out at each
    site, and the rule all of them keep — no instant at which a sink taken to be closed is
    neither owed nor in flight (SPEC-054 FR-003) — was restated at each. Here :meth:`take` removes
    a sink from ``owed`` and records its entry in one call made under ``_state._lock``, so the rule
    has one home.

    **Four moves, and one of them closes nothing** (SPEC-087 FR-001). A sink leaves the record by a
    :meth:`take`, whose taker closes it, or a take the closer's guard passes over, which ends in a
    :meth:`put_back` and is closed by a later call; or by :meth:`cede`, which closes nothing,
    because the sink is kept by the graph a swap installs and that graph's own forward closes it.
    A ceded sink is neither owed nor in flight, by design: its holder is owed. That is why a sink
    change a stop's take withheld still arms the sink it installs when its section cedes into that
    sink's graph (SPEC-108 FR-001), and since SPEC-119 that arm is a withheld one.

    **Two more moves, for a withheld arm** (SPEC-119). :meth:`arm_withheld` records, where a
    withheld change would have armed the sink it installs, that the sink is owed but owes no close
    of its own until something writes it, with the kept sinks the change ceded into it
    (:attr:`withheld`). :meth:`settle` is what a take does with such a sink: it discharges the
    take's entry with no close and takes the recorded members in its place. An ordinary
    :meth:`arm` ends the arm, and so does :meth:`unclosed`, the one discharge of a marking take's
    entry with no performed close.

    **Two locks guard it, by half.** ``owed`` is guarded by ``Runtime._lock``, which every caller
    that arms, takes, cedes or puts back already holds. The in-flight half is guarded by :attr:`_lock`, a
    leaf: :meth:`Runtime.held` is asked with ``_state._lock`` held and reads it, and closer threads discharge it without ``_state._lock``. That leaf replaces two
    (``_closing_now_lock`` and ``_closers_lock``), which were both leaves under ``_state._lock``
    and never nested with each other, so no acquisition order changes. It is held across a dict
    read or a single mutation, never across a ``close()`` or a join.

    **An entry nothing discharges is permanent**, and two questions suffer from it: the closer
    never takes the sink because :meth:`Runtime.held` stays true, and every later bystander waits
    out the whole grace on an event nobody will set. (A third, the signal refresh skipping the sink
    forever, went with the refresh in SPEC-098.)
    So every exit discharges, including a refused release and a closer thread that never started.
    A fork breaks the bracket — the child inherits entries whose ``finally`` no thread will run —
    so :func:`_clear_after_fork` empties the in-flight half in the child.

    **Two more records sit beside the in-flight half, under its leaf** (SPEC-101): ``_written``,
    every sink this process armed, and ``_after``, by caller's wrapper, the members the library
    closes after it (:class:`_Member`). Both are written and read only under :attr:`_lock`, each
    entry is dropped lazily once its sink is collected, and no method here calls :meth:`finish`
    or :meth:`put_back` while holding it.

    **A latch beside them, ``foreign``** (SPEC-112 condition 5): set, under the leaf, the first
    time this process begins a close of a sink that is not the package's own
    (:func:`_the_packages_own`, :meth:`note_release`). Such a sink's ``close()`` is the caller's
    code, which may reach a handed sink through a closure, a bound method or a helper object no
    read can see, and it may
    have run and its sink been collected long before the exit, so the exit's closes of handed
    sinks cannot rely on finding it alive; they fail closed on the latch instead. It is never
    cleared but by a forked child and the test isolation reset.

    Attributes:
      owed: Every sink the library owes a close, by ``id``; guarded by ``_state._lock``.
      withheld: By ``id``, each sink under a withheld arm, the members recorded with it and the
        entries of the takes that marked a change installing it; guarded by ``_state._lock``, as
        ``owed`` is, and the sink is owed while its entry stands (SPEC-119 FR-001).
      foreign: Whether this process has begun closing a sink that is not the package's own;
        written under :attr:`_lock`.
    """

    _FORK_SKIP = ("owed", "_written", "_after", "withheld")
    """Keeps the records that hold sinks, which pin superseded sinks, out of the repair walk.

    ``_written`` and ``_after`` (SPEC-101) hold a sink strongly where its type refuses a weak
    reference, and ``_after`` holds an ordered member strongly while its close is in flight, so
    they are opted out for the owed record's reason below; a forked child clears both in
    :func:`_clear_after_fork`. ``withheld`` (SPEC-119) holds each sink under a withheld arm and
    its recorded members strongly while the arm stands, for the same reason, and a forked child
    clears it in the same section.

    It strongly references every sink still owed a close (SPEC-044 FR-005, SPEC-054 FR-002),
    including sinks the process abandoned several ``configure()`` calls ago. Without the opt-out the
    walk reaches them and runs their fork hooks: measured, a child of ``configure(A)`` → ``info()``
    → ``configure(B)`` ran ``reacquire_after_fork()`` on both, and a ``FileSink`` in that place would
    have its file re-opened on every fork. A live target is still reached through the config and
    through ``worker.sink``. ``_fork._skipped_names`` reads the opt-out off the holder of the
    attribute, which is this object since SPEC-078 moved the record here from
    :attr:`Runtime._FORK_SKIP`; a class attribute, for the reason that one is. Since SPEC-079 the
    walk starts from the runtime's live roots and :data:`_state` is not one, so this guards a
    route the walk does not take; the owed sinks seed the marking frontier instead, never hooked.
    """

    def __init__(self) -> None:
        """Builds an empty registry.

        Args:
          None.

        Returns:
          None.

        Raises:
          None.
        """
        self.owed: dict[int, Sink] = {}
        self._in_flight: dict[int, _Close] = {}
        self._written: dict[int, object] = {}
        self._after: dict[int, tuple[object, list[_Member]]] = {}
        self.withheld: dict[int, tuple[Sink, list[Sink], list[_Close]]] = {}
        self._lock = threading.RLock()
        self.foreign = False

    def arm(self, sink: Sink) -> None:
        """Records that the library owes *sink* a close; the caller holds ``_state._lock``.

        It also records the sink as **written** (SPEC-101 FR-001), under the leaf, which is the
        lock order every caller already keeps: ``_state._lock``, then the leaf. A first record of a
        sink prunes every entry whose sink was collected, so the record holds only live sinks and
        at most the dead ones since the last first record.

        **An ordinary arm ends every withheld arm it touches** (SPEC-119 FR-002): the sink's own,
        since it now owes a close of its own whose forward or after-holder close carries the
        members ceded into it, and its place as a member of any other, since the record now owes it
        as a root and a settle that took it again would close it twice. The common path pays one
        truthiness test of :attr:`withheld`.

        Args:
          sink: The sink something has delivered to, or will.

        Returns:
          None.

        Raises:
          None.
        """
        self.owed[id(sink)] = sink
        if self.withheld:
            self._unrecord(sink)
        with self._lock:
            known = self._written.get(id(sink))
            if known is not None and _referent(known) is sink:
                return
            for key, ref in list(self._written.items()):
                if _referent(ref) is None:
                    del self._written[key]
            self._written[id(sink)] = _weak_or_strong(sink)

    def note_release(self, sink: object) -> None:
        """Sets :attr:`foreign` when a release about to close *sink* finds it not the package's own.

        :func:`release` calls this once :func:`releasable` has passed and before the sink's
        ``close()`` runs, inline or on a closer thread, so a close this process makes of a sink
        whose ``close()`` is not entirely the package's sets the latch, and a forked child's
        refused take of an inherited one does not. Arming does not set it: a written sink of the
        caller's that the library never closes runs none of its code, and one still owed at exit is
        a live holder the selection reads.

        Args:
          sink: The sink about to be closed.

        Returns:
          None.

        Raises:
          None.
        """
        if self.foreign or not _not_the_packages_own(sink):
            return
        with self._lock:
            self.foreign = True

    def was_written(self, sink: object) -> bool:
        """Whether this process has armed *sink* as a root since it last forked (SPEC-101).

        Args:
          sink: The sink asked about.

        Returns:
          Whether the written record holds this very object.

        Raises:
          None.
        """
        with self._lock:
            known = self._written.get(id(sink))
            return known is not None and _referent(known) is sink

    def attach_member(self, holder: Sink, member: Sink, closing: _Close | None = None) -> None:
        """Attaches *member* to the caller's wrapper *holder*, to be closed after it (SPEC-101).

        A persistent member (``closing`` ``None``) already attached to the holder is not added
        twice; an ordered one is always added, beside any persistent record of the same sink,
        which outlives it. Writing an entry prunes every entry whose holder was collected and
        carries no ordered member, and every persistent member collected.

        Args:
          holder: The caller's wrapper.
          member: The sink the library closes after it.
          closing: The entry of the take that ordered it (FR-002), or ``None``.

        Returns:
          None.

        Raises:
          None.
        """
        with self._lock:
            for key, (ref, members) in list(self._after.items()):
                members[:] = [
                    m for m in members if m.closing is not None or m.referent() is not None
                ]
                if not members or (
                    _referent(ref) is None and all(m.closing is None for m in members)
                ):
                    del self._after[key]
            entry = self._after.get(id(holder))
            if entry is None or _referent(entry[0]) is not holder:
                entry = (_weak_or_strong(holder), [])
                self._after[id(holder)] = entry
            if closing is None and any(
                m.closing is None and m.referent() is member for m in entry[1]
            ):
                return
            entry[1].append(_Member(member, closing))

    def detach_member(self, holder: object, member: object) -> None:
        """Drops *member*'s persistent attachment to *holder*, when it has one (SPEC-101).

        Args:
          holder: The caller's wrapper it was attached to.
          member: The member that moves elsewhere.

        Returns:
          None.

        Raises:
          None.
        """
        with self._lock:
            entry = self._after.get(id(holder))
            if entry is None or _referent(entry[0]) is not holder:
                return
            entry[1][:] = [
                m for m in entry[1] if m.closing is not None or m.referent() is not member
            ]
            if not entry[1]:
                del self._after[id(holder)]

    def members_of(self, holder: object, ordered: list[tuple[Sink, _Close]]) -> list[Sink]:
        """Returns *holder*'s live persistent members and takes its ordered ones, in one section.

        The ordered members leave the record here, so of two releases of one holder only one
        closes them, and each entry is discharged once. The persistent ones stay. With no holder
        attached at all it costs one dictionary read and no lock.

        **The ordered members are added to the caller's own list**, in the statement after the
        record drops them and with no call between, rather than returned: an interrupt landing
        after this returns, before a returned value is bound, would lose every taken entry, and
        the caller's list is what :func:`_release_after` puts back from.

        Args:
          holder: The sink whose close has just returned or raised.
          ordered: The caller's list, which receives each ordered member with its taken entry.

        Returns:
          The persistent members still alive.

        Raises:
          None.
        """
        if not self._after:
            return []
        with self._lock:
            entry = self._after.get(id(holder))
            if entry is None or _referent(entry[0]) is not holder:
                return []
            persistent: list[Sink] = []
            taken: list[tuple[Sink, _Close]] = []
            kept: list[_Member] = []
            for m in entry[1]:
                member = m.referent()
                if m.closing is None:
                    if member is not None:
                        persistent.append(member)
                        kept.append(m)
                elif member is not None:
                    taken.append((member, m.closing))
            entry[1][:] = kept
            ordered.extend(taken)
            if not kept:
                del self._after[id(holder)]
            return persistent

    def take_ordered(self, holder: object) -> list[tuple[Sink, _Close]]:
        """Takes *holder*'s ordered members, leaving its persistent ones attached (SPEC-101).

        Args:
          holder: A holder whose ordered members are put back, or released on their own.

        Returns:
          Each ordered member with its taken entry.

        Raises:
          None.
        """
        if not self._after:
            return []
        with self._lock:
            entry = self._after.get(id(holder))
            if entry is None or _referent(entry[0]) is not holder:
                return []
            ordered: list[tuple[Sink, _Close]] = []
            for m in entry[1]:
                member = m.referent()
                if m.closing is not None and member is not None:
                    ordered.append((member, m.closing))
            entry[1][:] = [m for m in entry[1] if m.closing is None]
            if not entry[1]:
                del self._after[id(holder)]
            return ordered

    def owes(self, sink: Sink) -> bool:
        """Whether the record owes *sink* a close right now; the caller holds ``_state._lock``.

        Identity rather than ``in`` or equality: the record is keyed by ``id``, and an ``id`` is
        reusable once its object dies, so only the stored object being this one says it is this
        sink that is owed.

        Args:
          sink: The sink a caller is about to take.

        Returns:
          Whether the record holds this very object.

        Raises:
          None.
        """
        return self.owed.get(id(sink)) is sink

    def take(self, sink: Sink, rule: _Rule) -> _Close:
        """Moves *sink* from owed to in flight in one call; the caller holds ``_state._lock``.

        Every caller takes only a sink it found owed, under the same lock: :func:`_close_owed`
        and the swap's stale loop take from the record's own values, and the swap's fenced
        branch asks :meth:`owes` first. The one exception is :meth:`settle` (SPEC-119), which
        takes a withheld sink's recorded members in its place: a ceded member is out of the
        record by design, held by the sink being settled, and the settle passes over one the
        record owes as a root or that :meth:`Runtime.held` answers for. A sink the record no longer owes was taken by somebody
        else, and its close is theirs. Taking one anyway is how a ``shutdown()`` landing between
        a swap's retarget and its decision had the displaced sink closed twice, once inline by
        the shutdown and once detached by the swap.

        **Every caller reads the marks after this returns** (SPEC-116 FR-002), in the same
        critical section and before any close is handed off, and puts back a sink a mark names
        (:meth:`put_back`). The order is the requirement: an orphan log writes its mark before its
        owed check, so a mark written before that read is seen and the sink put back, and one
        written after it belongs to a log whose owed check follows this withdrawal, misses, and
        arms the sink again. A test stands between the withdrawal and the read by wrapping this.

        Args:
          sink: The sink whose close the caller has decided to perform.
          rule: How that close is run and waited for.

        Returns:
          The in-flight entry the close discharges.

        Raises:
          None.
        """
        self.owed.pop(id(sink), None)
        return self._enter(sink, rule)

    def cede(self, sink: Sink, folded: list[Sink]) -> None:
        """Takes a kept sink out of the record with no close; the caller holds ``_state._lock``.

        The one route out of the record that closes nothing (SPEC-087 FR-001). A ``configure()``
        whose installed graph still holds an owed sink would otherwise release it while it is the
        live destination, and a sink that has released its transport refuses every later event.
        So :func:`_swap_sink` cedes such a sink here instead, and only in the critical section
        that arms the sink holding it: the sink is then a member of that graph and nothing else,
        closed when its holder is released, by the holder's forward. A ceded sink is neither owed
        nor in flight, by design, because its holder is owed, and a withheld change records a
        withheld arm of that holder for exactly this whenever its section cedes, though a stop's
        take already closed it (SPEC-108 FR-001, SPEC-119 FR-001).

        **A withheld sink ceded leaves its arm to its new holder** (SPEC-119 FR-001). A later
        swap whose installed graph keeps a sink under a withheld arm cedes it: the entry is
        dropped and its recorded members are added to *folded*, for the caller to cede into the
        same holder and attach (FR-004), and the sink is then a member of the new graph like any
        other, closed by its holder's release. A ceded sink is also stripped from every other
        entry's members (FR-002), since its new holder now carries it.

        It is not left in the record as a root, because five readers decide by the identity of
        the worker's top-level sink (:meth:`Runtime.held`, ``Worker.holds_unfenced``,
        :func:`_inline_close_choice` and the swap's stale loop; :meth:`Runtime.in_flight`, the
        fifth, went with SPEC-098's hand machinery), and to
        each of them such a root is a sink nothing is using while the drain thread is inside it
        through the wrapper. Identity rather than ``in``, for :meth:`owes`'s reason.

        Args:
          sink: A sink the record owes that the graph being armed holds.
          folded: The caller's list, which receives a withheld sink's recorded members.

        Returns:
          None.

        Raises:
          None.
        """
        if self.owed.get(id(sink)) is sink:
            del self.owed[id(sink)]
        if self.withheld:
            entry = self.withheld.get(id(sink))
            if entry is not None and entry[0] is sink:
                folded.extend(entry[1])
                del self.withheld[id(sink)]
            self._unrecord(sink, own=False)

    def owed_ordinarily(self, sink: Sink) -> bool:
        """Whether the record owes *sink* a close of its own: owed, and under no withheld arm.

        Read without any lock, as :func:`owes_close` reads the record: one dictionary read and
        one truthiness test of :attr:`withheld` on the common path, so a writer that finds its sink
        owed ordinarily takes no lock (SPEC-119 FR-002). A stale answer is the most it can be, and a
        miss is re-checked under ``_state._lock`` by :func:`rearm_if_released`.

        Args:
          sink: The sink a writer is about to write.

        Returns:
          Whether the record holds this very object and no withheld arm of it stands.

        Raises:
          None.
        """
        return self.owed.get(id(sink)) is sink and not (self.withheld and id(sink) in self.withheld)

    def arm_withheld(
        self, sink: Sink, members: Sequence[Sink], marking: _Close | None, folded: list[Sink]
    ) -> None:
        """Records a withheld arm of the sink a withheld change installs; the caller holds the lock.

        SPEC-119 FR-001. Where a sink change a stop's take withheld would have armed the sink it
        installs, it records this instead. The record still owes the sink, so every reader of "in
        use" keeps its answer (``Runtime.held``'s callers, the stale loop's ``in_use`` and
        :func:`_lies_beneath`, the closer's pass-over), but the sink owes no close of its own until
        something writes it, because the marking take already closed it. The kept sinks the
        section cedes are recorded with it, so a take that takes the sink while the arm stands
        closes them in its place (:meth:`settle`).

        **A sink already owed with no withheld entry records nothing.** Either a writer armed it
        since the take, or the marking take put it back (:meth:`unclosed`): either way it owes a
        close of its own, which carries its members, so the members are ceded as an ordinary arm
        cedes them. **Nor does a sink whose marking entry was discharged with no close**
        (:attr:`_Close.unclosed`): a refused or spared release, or a closer thread that never
        started, leaves the sink neither owed nor closed, so it is owed again here, ordinarily, and its members
        ceded into it. Otherwise the sink is owed, stripped from every other entry's
        members since it now carries its own record, and its entry is created or extended with the
        members, what their cedes folded out of entries of their own, and the marking entry. It
        never calls :meth:`arm` and never records the sink as written: nothing has written it
        since the take that closed it.

        Args:
          sink: The sink the withheld change installs.
          members: The kept sinks its section cedes into that sink's graph.
          marking: The entry of the take that marked the change withheld, or ``None``.
          folded: The caller's list, which receives every member a cede folded out of a withheld
            entry, for the caller to attach (FR-004).

        Returns:
          None.

        Raises:
          None.
        """
        key = id(sink)
        entry = self.withheld.get(key)
        standing = entry is not None and entry[0] is sink
        if marking is not None and marking.unclosed:
            self.owed[key] = sink
            self._unrecord(sink)
            for member in members:
                self.cede(member, folded)
            return
        if self.owed.get(key) is sink and not standing:
            for member in members:
                self.cede(member, folded)
            return
        self.owed[key] = sink
        self._unrecord(sink, own=False)
        if entry is None or not standing:
            entry = (sink, [], [])
            self.withheld[key] = entry
        start = len(folded)
        for member in members:
            self.cede(member, folded)
        entry[1].extend([*members, *folded[start:]])
        if marking is not None:
            entry[2].append(marking)

    def _unrecord(self, sink: Sink, *, own: bool = True) -> None:
        """Strips *sink* from the withheld record: its own entry, and its place as anyone's member.

        The one home of SPEC-119 FR-002's member rule: every move that makes the record owe a
        sink as a root, or cedes it, calls this, so no settle takes again a sink the record owes
        on its own or a holder already carries. The caller holds ``_state._lock``.

        Args:
          sink: The sink that moved.
          own: Whether to drop the sink's own entry as well.

        Returns:
          None.

        Raises:
          None.
        """
        if own:
            entry = self.withheld.get(id(sink))
            if entry is not None and entry[0] is sink:
                del self.withheld[id(sink)]
        for _holder, members, _marking in list(self.withheld.values()):
            if any(member is sink for member in members):
                members[:] = [member for member in members if member is not sink]

    def unclosed(self, sink: Sink, close: _Close | None) -> None:
        """Discharges a taken entry whose close was never performed, ending a withheld arm on it.

        SPEC-119 FR-001's rule, its one home: a withheld arm stands only while the marking take's
        close of the sink ran or is in flight. Every discharge of an entry with no performed close
        comes here — :meth:`put_back`, and :func:`release`'s refused, spared and no-thread
        branches — and when *close* is one of the sink's marking entries, the sink's withheld entry
        is dropped, so the sink is owed ordinarily again and a later take closes it. Measured
        before the rule: a ``GRACED`` take whose closer thread never started left the sink open,
        unowed and out of flight.

        **The entry is marked first** (:attr:`_Close.unclosed`), so a change that decides only
        after this discharge, when no withheld entry names the entry yet, finds it marked and arms
        its sink ordinarily (:meth:`arm_withheld`): the sink is no longer owed or in flight then,
        and nothing else would close it.

        **It takes ``_state._lock`` to drop the entry**, and only when the record holds a withheld
        arm at all, since :attr:`withheld` is written under that lock and :func:`release` reaches
        here on closer threads holding none. The lock is re-entrant, so :meth:`put_back` and the
        swap's sections, which hold it, take nothing new; no caller holds the registry's leaf or a
        worker lock here, so the order ``_state._lock``, then the leaf, holds. The discharge runs
        after the section, as every :meth:`finish` does.

        Args:
          sink: The sink whose close was not performed.
          close: The entry its take returned, or ``None``.

        Returns:
          None.

        Raises:
          None.
        """
        if close is not None:
            close.unclosed = True
            if self.withheld:
                with _state._lock:
                    entry = self.withheld.get(id(sink))
                    if entry is not None and entry[0] is sink and any(m is close for m in entry[2]):
                        del self.withheld[id(sink)]
        self.finish(sink, close)

    def settle(
        self,
        sink: Sink,
        close: _Close,
        pairs: list[tuple[Sink, _Close]],
        *,
        rule: Callable[[Sink], _Rule],
        held: Callable[[Sink], bool],
        root: Callable[[Sink], bool] | None,
        rooted: list[Sink],
    ) -> None:
        """Settles a taken sink's withheld arm: its members in its place, the sink not closed.

        SPEC-119 FR-003. The caller holds ``_state._lock`` and has taken *sink* in this section,
        its pair in *pairs*, the take's own list of what it has not yet handed off or put back,
        and has read the marks after the withdrawal. Each recorded member is taken into *pairs*
        under *rule*, except one this take already took or one owed as a root, which the record
        already holds; one *held* answers for, whose close is in flight or that a live drain thread
        may be inside, which stays recorded; and one *root* answers for, which goes back to the
        record as a root, stripped from every entry, and is appended to *rooted*. With a held
        member left, the sink goes back owed and still withheld, recording only those.

        **The entry and the pair leave with no call between them**, and the discharge follows, so
        an interrupt after this returns finds the sink neither owed nor in flight with no entry,
        and one inside the member loop finds the sink's pair and entry intact, which the caller's
        handler puts back as a later take's entry, keeping the arm. The pair's index and the key
        are computed first for that reason.

        Args:
          sink: The taken sink whose withheld arm stands.
          close: The entry this take returned for it.
          pairs: The take's own list, which gains the members' pairs and loses the sink's.
          rule: The rule each member's take is made under.
          held: Whether a member may still be in use, read as ``Runtime.held(marks=False)``.
          root: Whether a member goes back to the record as a root, or ``None`` for none.
          rooted: The caller's list, which receives each member *root* sent back.

        Returns:
          None.

        Raises:
          None.
        """
        key = id(sink)
        entry = self.withheld[key]
        index = next(i for i, pair in enumerate(pairs) if pair[1] is close)
        already = {id(taken) for taken, _ in pairs}
        waiting: list[Sink] = []
        for member in list(entry[1]):
            if id(member) in already or self.owed.get(id(member)) is member:
                continue
            if held(member):
                waiting.append(member)
            elif root is not None and root(member):
                self.owed[id(member)] = member
                self._unrecord(member, own=False)
                rooted.append(member)
            else:
                pairs.append((member, self.take(member, rule(member))))
                already.add(id(member))
        if waiting:
            self.owed[key] = sink
            entry[1][:] = waiting
        elif self.withheld.get(key) is entry:
            del self.withheld[key]
        del pairs[index]
        self.finish(sink, close)

    def put_back(self, sink: Sink, close: _Close) -> None:
        """Re-arms a sink whose close was never handed off, and discharges its entry.

        ``setdefault`` rather than assignment, so a re-arm that landed meanwhile keeps its own
        entry. The caller holds ``_state._lock``. Its callers, through :func:`_put_back_ordered`
        or directly: :func:`_close_owed`'s put-back of what it passed over or an interrupt cut off,
        and, since SPEC-116, the take sites' second read of the marks (FR-002), which puts back a
        sink a call on some thread is inside, in the take's own critical section, before any close
        is handed off — :func:`_close_owed`'s take, the swap's stale loop and its fenced branch.

        **Two put-backs differ for a withheld arm** (SPEC-119 FR-003). A later take's put-back,
        made before that take settles the sink, keeps the arm: the sink is owed and still withheld.
        The marking take's own put-back means no close reached the sink, so it turns the arm
        ordinary, through :meth:`unclosed`, the rule's one home. Either way the sink goes back owed
        as a root, so it is stripped from every other entry's members (FR-002): otherwise an
        interrupt between a later take's member takes and its settle leaves a member both a root
        and recorded, and once another take closes it as a root, the settle takes it again.

        Args:
          sink: The sink a take removed and no closer received.
          close: The entry that take made.

        Returns:
          None.

        Raises:
          None.
        """
        if self.withheld:
            self._unrecord(sink, own=False)
        self.owed.setdefault(id(sink), sink)
        self.unclosed(sink, close)

    def register(self, sink: Sink, rule: _Rule) -> _Close:
        """Records a close with no take, which is how a wrapper's forwarded release reaches here.

        Args:
          sink: The sink about to be closed.
          rule: How that close is run and waited for.

        Returns:
          The in-flight entry the close discharges.

        Raises:
          None.
        """
        return self._enter(sink, rule)

    def _enter(self, sink: Sink, rule: _Rule) -> _Close:
        """Adds an in-flight entry, or joins the one already there as a further participant.

        A close already registered keeps its entry rather than gaining a second: two deciders
        cannot take one sink, because a take is under ``_state._lock`` and asks
        :meth:`Runtime.held` first, but a wrapper's forwarded release of a child can arrive while
        that child's own close is in flight. That release becomes a participant, so the entry
        outlives it while the first close is still running.

        Args:
          sink: The sink whose close is starting.
          rule: The rule for a new entry; an existing entry keeps its own.

        Returns:
          The entry this close discharges.

        Raises:
          None.
        """
        with self._lock:
            existing = self._in_flight.get(id(sink))
            if existing is not None:
                existing.participants += 1
                return existing
            close = _Close(rule)
            self._in_flight[id(sink)] = close
            return close

    def finish(self, sink: Sink, close: _Close | None) -> None:
        """Discharges one participant in a close, and the entry with the last of them.

        The entry is removed only when it is still the one this caller was handed, so a sink
        re-armed and re-closed inside the window cannot have the wrong close discharged for it,
        and a forked child's clear followed by the forking thread's own late discharge removes
        nothing. Setting the event outside the lock is deliberate: a waiter woken by it goes on to
        take ``_state._lock``, and holding the leaf across that would invert the lock order.

        Args:
          sink: The sink whose close has ended, however it ended.
          close: The entry this participant was handed, or ``None`` for a caller with none.

        Returns:
          None.

        Raises:
          None.
        """
        if close is None:
            return
        with self._lock:
            close.participants -= 1
            done = close.participants <= 0
            if done and self._in_flight.get(id(sink)) is close:
                del self._in_flight[id(sink)]
        if done:
            close.event.set()

    def in_flight(self, sink: Sink) -> bool:
        """Whether a close of *sink* is in flight on some thread right now.

        Args:
          sink: The sink whose close is in question.

        Returns:
          Whether an entry for it is registered.

        Raises:
          None.
        """
        with self._lock:
            return id(sink) in self._in_flight

    def in_flight_ids(self) -> set[int]:
        """The ids of every sink whose close is in flight, for ``_repin``'s strong set (SPEC-081).

        One acquisition of the leaf, taken with no other library lock held, so the re-pin never
        nests it under the record lock.

        Args:
          None.

        Returns:
          A snapshot of the in-flight ids.

        Raises:
          None.
        """
        with self._lock:
            return set(self._in_flight)

    def attach(self, close: _Close, thread: threading.Thread, holder: object | None = None) -> None:
        """Records a thread performing a close, once it has started, beside any already there.

        Appended, never assigned: a detached release that joins an entry another participant is
        already performing on a thread of its own must not overwrite that thread, or the full
        join, the graced wait and ``health().closing_sinks`` would stop seeing a close that is
        still running.

        **The holder's ordered members get the thread too** (SPEC-101), in the same section, when
        the caller names the holder: each is closed on that thread after the holder, so the
        graced wait and ``health().closing_sinks`` see its close as they see the holder's. The
        starter calls this once the thread has started, and the thread calls it again first
        thing (:func:`_close_guarded`), before its release can take a member out of the record:
        a holder whose ``close()`` returns at once would otherwise have its members taken before
        the starter's call reached them, leaving their entries with no thread to count. A thread
        already on an entry is not added a second time, so whichever call comes second adds
        nothing.

        Args:
          close: The entry the thread discharges.
          thread: The started thread.
          holder: The sink the thread closes; ``None`` for a caller with no holder to name.

        Returns:
          None.

        Raises:
          None.
        """
        with self._lock:
            if thread not in close.threads:
                close.threads = [*close.threads, thread]
            entry = None if holder is None else self._after.get(id(holder))
            if entry is not None and _referent(entry[0]) is holder:
                for m in entry[1]:
                    if m.closing is not None and thread not in m.closing.threads:
                        m.closing.threads = [*m.closing.threads, thread]

    def bystanders(self, mine: set[int]) -> list[_Close]:
        """Every close in flight that the caller did not take, for its bystander wait.

        Captured at the take, in the caller's critical section, rather than after its own closes:
        SPEC-050 FR-002's rule is that a caller waits for a close somebody else had in flight when
        it arrived, and a re-read later would also wait on closes that started afterwards.

        Args:
          mine: The ids of the sinks the caller took.

        Returns:
          The entries the caller must wait for.

        Raises:
          None.
        """
        with self._lock:
            return [close for key, close in self._in_flight.items() if key not in mine]

    def join_joined(self, closes: list[_Close]) -> None:
        """Joins every ``JOINED`` close's thread **in full** (SPEC-046).

        Not capped by the grace: SPEC-046 built the capped version and measured it losing data —
        four owed 2-second closes against ``shutdown(timeout=1.0)`` completed one — so a
        shutdown's own closes cost the slowest of them and none is abandoned to a daemon that exit
        kills. ``architecture.md`` §13 records the unbounded wait.

        Args:
          closes: The entries whose threads the caller started.

        Returns:
          None.

        Raises:
          None.
        """
        for close in closes:
            for thread in close.threads:
                thread.join()

    def _open_grace(self, op: _Operation) -> float:
        """Fixes the instant every graced wait of *op* ends, at its first graced wait.

        The one writer of :attr:`_Operation.grace_end`. At ``fda134a`` two waits computed the grace
        independently — the bystander wait and ``join_closers`` — and a swapped-out close the
        shutdown did not take was waited on by both: ``shutdown(timeout=30)`` measured 4.00 s
        against a 2.0 s grace. Fixed once per call, the second wait gets only what is left.

        **What the call already spent waiting on swaps is deducted**, :attr:`_Operation.grace_spent`
        (see :func:`_await_swap_decisions`). That wait runs before the drain and comes out of
        the same grace, so a call that waited on a swap and then on a detached close still spends
        one grace at most (SPEC-078 FR-002). It is deducted here rather than by opening the grace
        before the drain, because an end fixed then would charge the drain's own time to it and
        starve the graced waits that follow; a call that waited on no swap deducts nothing.

        Args:
          op: The ``STOP`` whose graced waits share one end.

        Returns:
          That end, as a ``time.monotonic()`` instant.

        Raises:
          None.
        """
        if op.grace_end is None:
            left = max(0.0, closer_grace(op.deadline) - op.grace_spent)
            op.grace_end = monotonic() + left
        return op.grace_end

    def wait_graced(self, op: _Operation, closes: list[_Close] | None) -> None:
        """Waits on closes the caller did not perform, all ending at the call's one grace.

        Two callers. :func:`_close_owed` passes the bystander entries it captured at its take —
        closes somebody else had in flight, whatever their rule. :func:`_shutdown_worker` passes
        ``None`` at its end, which means every ``GRACED`` close in flight with a thread still
        alive; that is the last chance a detached close gets before the process exits. A list with
        nothing in it spends no grace and sets no ``grace_end``.

        **Every wait is on the entry's event, never on a thread.** The event is set when the
        **last** participant finishes, so a close a forwarded release is still performing after
        the detached thread has ended is still waited for; joining the thread returned through
        it.

        Args:
          op: The ``STOP`` this wait belongs to.
          closes: The entries to wait on, or ``None`` for every live ``GRACED`` close.

        Returns:
          None.

        Raises:
          None. A wait that expires abandons the close to its daemon, which is the contract of a
            detached close, not a failure.
        """
        if closes is None:
            with self._lock:
                closes = [
                    close
                    for close in self._in_flight.values()
                    if close.rule is _Rule.GRACED
                    and any(thread.is_alive() for thread in close.threads)
                ]
        if not closes:
            return
        end = self._open_grace(op)
        for close in closes:
            close.event.wait(max(0.0, end - monotonic()))

    def graced_alive(self) -> int:
        """Counts the detached closes running right now, backing ``Health.closing_sinks``.

        A live fact rather than an inference from a timeout: an expired join reports nothing, since
        a slow close and a stuck one cannot be told apart at that moment, so this gauge is what an
        operator reads instead. ``JOINED`` fan-out closes are not counted, as they never were.

        Args:
          None.

        Returns:
          The number of ``GRACED`` entries with a thread still alive.

        Raises:
          None.
        """
        with self._lock:
            return sum(
                1
                for close in self._in_flight.values()
                if close.rule is _Rule.GRACED and any(thread.is_alive() for thread in close.threads)
            )


def _remaining(deadline: float | None) -> float | None:
    """What is left of a deadline, as a timeout, or ``None`` for an unbounded one.

    Args:
      deadline: A ``time.monotonic()`` instant, or ``None``.

    Returns:
      The seconds until it, never negative, or ``None``.

    Raises:
      None.
    """
    return None if deadline is None else max(0.0, deadline - monotonic())


class _Entry:
    """One ownership-record entry: who acquired a sink, and how the record holds it (SPEC-081).

    Written under :attr:`Runtime._owned_lock` and read through a snapshot. The entry holds its sink
    **strongly** only while the library still holds the sink — the sink is reachable from a live
    delivery root, owed a close, or being closed — and **weakly** afterwards, so a superseded sink
    is collected once the application drops it (FR-001). An entry naming another process, which in
    a child is every inherited one, is held strongly for the child's life (FR-004).

    **Its shape never tears.** ``weak`` is created once, when the entry is written, carries no
    callback (a callback runs inside the collector, on whatever thread allocates), and is kept for
    the entry's life; only ``strong`` toggles between the sink and ``None``. A fork landing in the
    middle of a write can therefore see a stale ``strong``, never an entry with neither reference.
    A sink whose type cannot be weakly referenced — no ``__weakref__`` slot, a ``weakref.proxy``
    among them — has ``weak`` ``None`` and is held strongly for life; creating the reference runs
    none of the sink's code either way.

    **A dead entry answers for nothing** (FR-003): an ``id`` is free for reuse the moment its
    object dies, so an entry whose :meth:`referent` is gone, or is not the object asked about, is
    read as absent by every reader and overwritten by every writer, and pruned by ``_repin``.

    **``closing`` counts the releases of the sink under way** (SPEC-112 FR-001): raised by
    :func:`_begin_close` in the section that reads the epoch, before the close is registered in
    flight, and lowered by :func:`_settle_close` in the section that sets ``closed``. So from a
    release's epoch read to its settle the entry reads as released, and a hand-back in either
    window is refused (:func:`_released_at`). A count rather than a flag, because two releases of
    one sink can be under way at once, a forward joining a detached close.

    Attributes:
      pid: ``os.getpid()`` at the write, or ``_FOREIGN``.
      strong: The sink while the record pins it, otherwise ``None``.
      weak: A weak reference to the sink, or ``None`` when it cannot be weakly referenced.
      closed: Whether a close this process performed on the sink has finished, returned or raised.
      closing: How many performed releases of the sink have read its epoch and not yet settled.
      captured: Whether the capture before a demotion wrote this entry, rather than a stamp, a
        reclaim or the fork walk.
      epoch: ``Runtime._owned_clock`` at this entry's last stamp or reclaim.
      given: Whether ``configure(sink=…)`` was given the sink as its root (SPEC-112 FR-002); not
        ``handed``, which names a ledger count.
    """

    __slots__ = ("captured", "closed", "closing", "epoch", "given", "pid", "strong", "weak")

    pid: int
    strong: object | None
    weak: weakref.ReferenceType[object] | None
    closed: bool
    closing: int
    captured: bool
    epoch: int
    given: bool

    def __init__(
        self, sink: object, pid: int, epoch: int, *, strong: bool, captured: bool = False
    ) -> None:
        """Records one sink, weakly where its type allows and strongly when asked or forced to.

        Args:
          sink: The sink being recorded.
          pid: The acquiring process, or ``_FOREIGN``.
          epoch: The record's epoch at this write.
          strong: Whether the record pins the sink now; a sink that cannot be weakly referenced is
            pinned whatever this says.
          captured: Whether the capture before a demotion is writing it.

        Returns:
          None.

        Raises:
          None.
        """
        weak: weakref.ReferenceType[object] | None
        try:
            weak = weakref.ref(sink)
        except TypeError:
            weak = None
        self.weak = weak
        self.strong = sink if strong or weak is None else None
        self.pid = pid
        self.epoch = epoch
        self.closed = False
        self.closing = 0
        self.captured = captured
        self.given = False

    def referent(self) -> object | None:
        """Returns the recorded sink while it is alive, the strong reference first.

        Args:
          None.

        Returns:
          The sink, or ``None`` once a weakly held sink has died.

        Raises:
          None.
        """
        if self.strong is not None:
            return self.strong
        weak = self.weak
        return None if weak is None else weak()


class _Mark:
    """One call on the caller's thread inside a sink; new per call, compared by identity (SPEC-116).

    :func:`_enter_orphan` makes one for every orphan delivery and every sink flush
    :func:`_flush_live_sink` makes on the caller's thread, and stores it in that thread's tuple in
    :attr:`Runtime._inside` until :func:`_leave_orphan` removes it. A new object per call, so two
    calls to one sink are told apart: a waiting stop waits for the marks it saw, by identity, and a
    later call's new mark does not extend its wait (FR-003).

    Attributes:
      sink: The sink the call is inside.
    """

    __slots__ = ("sink",)

    def __init__(self, sink: Sink) -> None:
        """Records the sink the call is inside.

        Args:
          sink: The sink the call is about to deliver to or flush.

        Returns:
          None.

        Raises:
          None.
        """
        self.sink = sink


class Runtime:
    """The process's delivery lifecycle: one owner, one state, three locks (SPEC-040, SPEC-078).

    The state below lived as seven loose module globals in ``decorator.py``, and seven pieces of
    shipped work came out of that one fact — SPEC-030, SPEC-031 FR-006, SPEC-033, two SPEC-035
    regressions, SPEC-035 FR-002's roster, and SPEC-039's forked-child rebuild. Every one asked
    the same thing at a different site: *who owns the worker or the sink at this instant, and what
    may this path therefore do?*

    **The states.** A process is in exactly one :class:`State`, and the fields that decide it are
    named. SPEC-040's four ownership states are the settled three of these, by the same fields:

    - ``UNCONFIGURED`` (SPEC-040's **cold**) — ``_worker is None``, nothing owed and nothing
      retired. Nothing has been logged, no thread exists, no sink is owed a close; a sink handed
      to ``configure(sink=…)`` and never written to is still closed at exit, though never owed
      (SPEC-112 FR-002). ``configure()``
      alone does not leave it as far as the runtime is concerned: it runs ``_ensure_sink()``
      unconditionally, so a resolved sink is not evidence anything was written to it (SPEC-031
      FR-006). :attr:`state` reports such a process as ``RUNNING``, because the config has a sink
      to deliver to; the stored value and the dispatch column stay ``UNCONFIGURED``, because the
      config is not the runtime's to read under its lock.
    - ``RUNNING`` — either **orphan-only** (the owed record names every sink a level call with no
      span reached, and ``_worker`` is still ``None``; the ``atexit`` drain handler is armed by
      the emit that landed rather than by the sink existing, and ``configure(sink=…)`` registers a
      close-only handler only while no library handler exists, SPEC-112 FR-002), or
      **worker-backed** (``_worker`` holds a
      live process worker, which owns the drain; the sink's close and the stop signal are this
      owner's on both paths, SPEC-054). A mixed process passes through orphan-only first, and one
      record is what keeps that exactly one ``close()``.
    - ``CLOSED`` (SPEC-040's **retired**) — ``retirements`` is above zero and no worker is live:
      every worker built before the last ``shutdown()`` reads as no longer live with it. A retired
      worker never restarts: a later log through it is accepted, reported and refused at the
      closed sink rather than prevented (SPEC-030). Retirement is not terminal for the process,
      though: a ``@trace`` after a ``shutdown()`` that found no worker builds a live worker
      (SPEC-044 FR-001), so ``CLOSED`` returns to ``RUNNING`` — the decision :class:`State`
      records.
    - ``SWAPPING`` and ``DRAINING`` — a :func:`_swap_sink` with work, or :func:`_shutdown_worker`,
      is inside its body; read off the token sets.

    **The transitions** are the table SPEC-078 FR-004 states, six calls by five states.
    ``_get_worker`` builds once, under the lock, from any settled state. ``_note_orphan_emit``
    arms a sink. ``_swap_sink`` retargets within whichever state holds and re-points the record
    rather than clearing it, because clearing leaks the new sink in a process that swaps and
    exits; during a drain with no live worker it declines, because the drain owns every owed close.
    ``_shutdown_worker`` takes any state to ``CLOSED``; a later call closes what was armed since
    and stops a worker built since, so it is repeatable rather than idempotent. A forked
    child re-enters in the state its parent held — a retired parent forks a retired child.
    :attr:`_current` is moved by :meth:`_move` alone, at the end of the four critical sections
    that can change it.

    **The questions** (``architecture.md`` §9.2) are the methods below, one each, and a
    caller *selects* one rather than composing a predicate. Answering with the wrong one is this
    codebase's most repeated defect: three reviewers each named a different site, each was fixed,
    and a fourth shipped broken. The moment question, :meth:`held`, also reads the marks a call on
    a caller's thread leaves while it is inside a sink (SPEC-116), and :meth:`marked_by` says
    whose they are, which the closer needs to tell its own thread's mark from another's.

    **None of the questions takes the lock**, and that is load-bearing rather than an omission.
    :func:`_get_worker`'s inner check, :func:`_close_owed` and :func:`_swap_sink` all hold
    ``_lock`` when they ask, so a non-reentrant
    acquire inside a question would deadlock them; and :func:`_get_worker`'s **outer** check is
    deliberately unlocked on the ``@trace`` hot path, where a lock would serialize every span
    flush in the process. Each read is a single reference load, which is atomic — a caller
    needing consistency across two reads takes ``_lock`` itself. :attr:`state` is a reader under
    the same rule; :meth:`_column` and :meth:`_move` are asked with ``_lock`` held. The marks are
    read the same way: each thread's tuple in :attr:`_inside` is replaced whole by one store, and
    a reader copies the dictionary's items to a tuple in one C-level pass before it looks.

    **Three locks, not one.** :attr:`_lock` guards the worker, the owed record, the count and
    the stop event; the close registry's leaf lock guards the closes in flight, and
    :attr:`_owned_lock` the ownership record. SPEC-078 merged two leaves into the registry's one
    (``_closing_now_lock`` and ``_closers_lock`` never nested with each other), which changed no
    acquisition order. Folding the leaf into ``_lock`` would deadlock :meth:`held`, which is
    asked with ``_lock`` held and takes that leaf by design, and closer
    threads discharge it without ``_lock``. The order is ``_lock`` then ``_config_lock`` then
    ``_owned_lock``, and ``_lock`` then ``Worker._lock``, the registry's lock and the worker
    queue's mutex as leaves, with nothing acquiring ``_lock`` beneath any of them. The mutex joined
    at SPEC-117 FR-001: the claim that wins a worker's stop queues the shutdown sentinel inside
    ``Worker._lock``, and on the ``shutdown()`` route it claims under ``_lock``, so the mutex is
    taken under both, ``_lock`` then ``Worker._lock`` then the mutex; every holder of the mutex
    runs only queue internals inside it, and takes neither. ``config._sink_lock`` sits above them
    all: a ``configure()`` that changes the sink holds it from the config write to the end of
    :func:`_swap_sink`, and nothing holding any of these takes it.

    **The record's lock is re-entrant, the only one of the three that is** (SPEC-081 FR-003).
    Since an entry holds a sink the library no longer holds only weakly, a collection can run a
    sink's finalizer on a thread inside a record section, and a finalizer that forwards a close
    into a library wrapper reaches :func:`releasable` and :func:`release` on that same thread. Each
    section under it iterates a snapshot, so a re-entrant write is safe. Since SPEC-098 no such
    path takes ``_lock`` with ``_owned_lock`` held: the declined hand a close's discharge used to
    pay is gone with the rest of the hand machinery.

    **No sink's stop-signal setter runs under any library lock.** A setter is the sink's own code
    and may call back into the library on the same thread, which a non-reentrant lock turns into
    a self-deadlock: measured at ``624d817f``, a setter calling ``configure()``, ``info()``,
    ``flush()`` or ``shutdown()`` hung the process on every path that handed a signal. A sink
    holds one event of its own (SPEC-098), so each path arms under the lock and offers after
    releasing it (:func:`offer_once`); a first offer takes :attr:`_owned_lock` only to find or
    create the sink's entry, and releases it before the setter runs.

    Args:
      None.

    Returns:
      None.

    Raises:
      None.
    """

    _FORK_SKIP = ("_owned", "_signals", "_signal_events", "_inside", "_mark_waiters")
    """Keeps the ownership record and the stop-signal table out of the repair walk's descent.

    **The marks and the waiters too** (SPEC-116 FR-001). :attr:`_inside` holds, per thread, the
    :class:`_Mark` of each call that thread is inside, and each mark holds its sink strongly; a
    walk into it would reach a superseded sink a parent thread was writing at the fork and run its
    fork hooks. :attr:`_mark_waiters` holds each waiting stop's private queue. A child keeps only
    the forking thread's marks and no waiter (:func:`_clear_after_fork`), so nothing the walk must
    repair is behind either.

    The table (:attr:`_signals`) holds a sink that cannot be weakly referenced strongly, and the
    event set (:attr:`_signal_events`) holds every event the library made; a walk into either would
    reach superseded sinks and run their fork hooks, or replace an event the seed keeps in place
    (SPEC-098 FR-003). The seed (:func:`_seed_signals_after_fork`) repairs both before the walk.

    ``_owned`` references every sink this process acquired that is still alive (SPEC-042 FR-001,
    SPEC-081), strongly while the library holds it and weakly after, and in a forked child it
    holds every inherited one strongly, including sinks the parent abandoned several
    ``configure()`` calls before the fork. Without the opt-out the walk
    reaches them and calls their fork hooks — measured, a child of ``configure(A)`` → ``info()`` →
    ``configure(B)`` ran ``reacquire_after_fork()`` on both, a child announced a buffer discard for
    a superseded sink, and a ``FileSink`` in that place would have its file re-opened on every fork
    forever. A **live** target is still reached by the walk through the config and through
    ``worker.sink``, so nothing the child must repair is hidden by this. The owed record, the
    other one that pins such sinks, moved to the close registry in SPEC-078 and carries its own
    opt-out, :attr:`_CloseRegistry._FORK_SKIP`, because ``_fork._skipped_names`` reads the opt-out
    off **the holder of the attribute**, statically, so it must be declared where the record
    lives.

    **Since SPEC-079 it guards a route the walk does not take.** The child's one walk starts
    from the runtime's live roots, and :data:`_state` is not one: its primitives are on
    ``_fork._GLOBAL_PRIMITIVES``. It stays as the guard for any other route by which the walk
    might reach :data:`_state`. A **class** attribute deliberately, read through
    ``sinks.base._static_value``, which finds a class attribute as ``getattr`` would.

    Marking is not narrowed: :func:`_record_seeds` reads the ownership and owed records directly,
    so the marking frontier still reaches an inherited superseded sink that is still a seed, never
    hooked, and it is still refused (SPEC-042 FR-001) — on the stamp ``configure()`` left, since
    :func:`_walk_after_fork` leaves an existing live record alone rather than writing ``_FOREIGN``
    over it — or on ``_FOREIGN``, for a sink held inside it that the bounded stamp walk never
    reached.
    """

    def __init__(self) -> None:
        """Builds the process's one lifecycle owner, in the cold state.

        Every primitive is assigned to ``self`` rather than built at module scope, which is what
        lets a forked child replace it (SPEC-039 FR-002): since SPEC-079 the four this instance
        holds are on ``_fork._GLOBAL_PRIMITIVES``, which writes back at an instance attribute,
        and an AST lint enforces that shape.

        Args:
          None.

        Returns:
          None.

        Raises:
          None.
        """
        self._worker: Worker | None = None
        self._lock = threading.RLock()
        self._atexit_registered = False
        self._exit_closes_registered = False
        self._handed_closes_ran = False
        self._stop = threading.Event()
        self.retirements = 0
        self._shutdown_running = 0
        self._late_worker: Worker | None = None
        self._current = State.UNCONFIGURED
        """The settled state the runtime owns: ``RUNNING``, ``CLOSED`` or ``UNCONFIGURED``.

        SPEC-077's rules 3 to 6 without the configured-sink term, written only by :meth:`_move`
        under :attr:`_lock`. A forked child inherits it as the parent held it, which is exact:
        the fields it is a function of are inherited too.
        """
        self._closes = _CloseRegistry()
        """Every close the library owes and every close in flight (SPEC-078 FR-001).

        Replaces ``_owed``, ``_closing_now``, ``_closing_now_lock``, ``_closers`` and
        ``_closers_lock``. Walked by the fork repair as an owned holder: its leaf lock and every
        entry's event are replaced, and its owed record is opted out by
        :attr:`_CloseRegistry._FORK_SKIP`.
        """
        self._offering_here = threading.local()
        """The stop signals this thread is offering a sink right now, as ``offers`` (SPEC-083).

        A list of ``(id(sink), event)``, innermost last, pushed by :func:`offer_stop_signal`
        before its ``hasattr`` probe and popped in its ``finally``, so it covers every setter the
        library runs, and read by it so a setter that logs to its own sink, or builds the worker on
        it, on the thread already offering it that sink is not offered it again, which would run
        the setter inside itself. A wrapper's own setter that assigns an inner sink's setter
        directly runs inside the outer offer, which covers it. It holds the ``id`` rather than the
        sink, so a child that never pops the entry keeps no sink alive.

        A ``threading.local`` rather than the ``contextvars`` ``python.md`` §13 prefers, because
        what it records is a call on this thread's stack: an offer is synchronous and never crosses
        an ``await`` or a context copy, so the question is "is this thread inside that call right
        now", not context propagation. A context variable would also be inherited by a task or
        thread started from inside the setter, which is not inside the offer.

        **Never reset**, in a child included: a forked child inherits the forking thread's record
        as that thread left it, which is what the seed reads to mark the sinks being offered at the
        fork as handed (:func:`_seed_signals_after_fork`, SPEC-083 FR-004). A child that unwinds
        out of the offer pops the entries in that thread's own ``finally``; a child that leaves
        through ``os._exit``, as a fork-context ``multiprocessing.Process`` started from a setter
        does, keeps them for life, and that is deliberate: the child's code runs from the setter's
        frame, so clearing them in the fork handler made the child's first log run the setter
        inside the setter call that forked. Measured at ``53b68203`` with a setter holding its own
        ``threading.Lock`` across its body, the child returned with the record kept and hung on
        the sink's own lock with it cleared.
        """
        self._ledger_announced = 0
        """The ``unaccounted`` count the shutdown check last announced (SPEC-088 FR-003).

        A warm container may call ``shutdown()`` on every invocation, so the check writes again
        only when the number differs from this one. Zero in a process that has announced nothing,
        and reset by :func:`_restart_ledger_after_fork`, whose child's ledger restarts.
        """
        self._releasing_here = threading.local()
        """How many performed releases this thread is inside, as ``depth`` (SPEC-081 FR-001).

        Read by :func:`release` so that only the outermost one on a thread re-pins the ownership
        record: a release a wrapper forwards from inside another release's ``close()`` leaves the
        re-pin to it. Per thread, for :attr:`_offering_here`'s reason: what it records is a call
        on this thread's stack. A forked child starts at zero (:func:`_clear_after_fork`): a child
        forked from inside a ``close()`` — a fork-context ``multiprocessing.Process`` started there
        — may leave through ``os._exit`` without unwinding, and an inherited depth would then keep
        it from ever re-pinning. A forking thread that does unwind in the child restores each
        level's saved depth on the way out, so it still ends at zero.
        """
        self._freeze_floor = gc.get_freeze_count() if sys.version_info < (3, 13) else 0
        """The freeze count of a process that never called ``gc.freeze()`` (SPEC-081 FR-005).

        :func:`_mark_heap` reads a heap as frozen only above it. On CPython 3.12 the collector moves
        immortal objects into the permanent generation, so ``gc.get_freeze_count()`` reads a few
        hundred with no freeze anywhere — measured 375 tuples, unchanged by later imports, fifty
        collections, allocation churn and collections on eight threads, back to the same value
        after ``gc.unfreeze()`` and one collection, and about 27,000 after a real ``gc.freeze()``.
        So 3.12 reads its floor once, when this module is imported. On 3.13 and later the count is
        zero without a freeze, so the floor is zero and every freeze is seen. What 3.12 cannot see
        is a freeze made **before** this package was imported, which the floor then absorbs: a
        tripped child of such a process scans a heap that hides the frozen objects (a recorded
        residual, ``architecture.md`` §13). Inherited by a child as it stands.
        """
        self._building_here = threading.local()
        """The sink-factory builds whose factory is running on this thread, as ``yielders``.

        Each entry is a factory wrapper's way to release the threads waiting on that build
        (:func:`building`, :func:`yielding`). Per thread, for the reason :attr:`_offering_here`
        gives: what it records is a call on this thread's stack, the factory call, and a thread or
        task the factory starts is not inside it. A forked child keeps the forking thread's
        entries. A child that unwinds out of the factory removes them in that thread's own
        ``finally``; a child that leaves through ``os._exit``, forked from inside a
        ``sink_factory`` callable, keeps the factory build's entry for life, and that is harmless
        (SPEC-083 FR-005; measured at ``53b68203``). The child's ``flush()`` and ``shutdown()``
        each yield the parent's build, so its ``yielded`` count goes from 0 to 2, but nothing in
        the child waits on that build. A wrapper the child reaches claims a new build over it,
        because the claim's owner pid is the parent's. And with another parent thread holding the
        old wrapper's ``_build_lock`` across the fork, the child reads that lock as unlocked,
        because the fork repair replaced it, and its ``flush()`` returns ok.
        """
        self._marking_failed = False
        """Whether this child cannot tell what it inherited, so it trusts no unrecorded sink.

        Set when the child's walk raised, or when its marking tripped :data:`_MARKING_CEILING` and
        the heap scan that falls back for it failed or met a frozen heap (SPEC-081 FR-005, FR-006).
        An unrecorded sink in such a child may be one it missed rather than one it built, so
        :func:`releasable` refuses an unrecorded sink, and :func:`stamp` records a sink it is
        handed that has no record as ``_FOREIGN``, unless it is a root the library built: a leaked handle rather than a closed
        transport, the direction SPEC-042 FR-001 requires a gap to fail in. Inherited by a
        grandchild, whose walk then scans its heap and clears the flag when that scan succeeds.
        """
        self._owned: dict[int, _Entry] = {}
        """Which sinks this process acquired, keyed by ``id``, with the pid that acquired each.

        **No record means refused** (FR-001), and that default is the whole mechanism: a sink the
        library was never handed was never its to release, so every gap fails toward a leaked handle
        rather than toward closing a transport another process is still using.

        **An entry pins its sink only while the library still holds it** (SPEC-081 FR-001): while
        the sink is reachable from a live delivery root, owed a close or being closed. After a
        performed close, or a supersession with nothing owed, the entry keeps only a weak reference,
        so a superseded sink is collected once the application drops it; before it goes weak, the
        sinks beneath it are recorded (``_capture``). The two reasons the reference used to be
        strong for life are kept another way. An ``id`` is reusable the moment its object dies, so
        an entry whose sink is dead, or is not the object asked about, answers for nothing
        (:func:`_entry_for`) and is pruned by ``_repin``. A collected sink can close itself from a
        finalizer, which in a forked child would be a destructive close, so a child pins every
        inherited entry whose sink is alive before anything else runs (``_pin_inherited``).
        """
        self._owned_lock = threading.RLock()
        """Guards :attr:`Runtime._owned`, and is the **last** lock in the process's order.

        ``_state._lock`` → ``_config_lock`` → this, never the reverse in any pair (FR-001 AC-12).
        The three-term form is the real one: ``_get_worker`` calls ``config._ensure_sink()`` while
        holding ``_state._lock``, and ``_ensure_sink``'s construction branch takes ``_config_lock``
        before it can stamp. The criterion states the two-term version, which is true but skips the
        middle term.

        **Re-entrant** (SPEC-081 FR-003): a sink the record holds only weakly can be collected
        while a thread is inside a section, and a finalizer forwarding a close into a library
        wrapper then reaches :func:`releasable` and :func:`release` on that thread; with a plain
        ``Lock`` that thread hung. Every section iterates a snapshot of :attr:`_owned`, so a
        re-entrant write during it is safe. On the roster, where ``_fork._fresh_primitive`` mints
        an ``RLock`` for it.

        The orphan logging path is the opposite constraint and takes **no** lock at all: it reaches
        ``_ensure_sink``'s fast-path return once per event, which must never stamp (AC-10).
        """
        self._signals: dict[int, tuple[object, threading.Event, bool]] = {}
        """Each sink the library delivers to, by ``id``, with its one stop signal (SPEC-098 FR-001).

        A value is ``(ref, event, handed)``: ``ref`` is a weak reference to the sink, or the sink
        itself when it cannot be weakly referenced, so a reused ``id`` is told apart from the sink
        by identity; ``event`` is the sink's own event, created at its first offer and never
        replaced; ``handed`` is whether a setter given that event has **returned** since the last
        ``configure()`` that installed the sink (:func:`reinstall_signals`). Which form ``ref`` is
        is read as ``type(ref) is weakref.ref`` (:func:`_referent`), never by calling it, so a
        strongly stored sink that happens to be callable is never called. Written under
        :attr:`_owned_lock`.

        **Read without the lock by** :func:`offer_once`, one ``dict.get`` of a builtin ``dict``,
        which CPython performs atomically: the deliberate ``python.md`` §13 exception
        :attr:`_swaps_running` documents. A stale read is safe in both directions, because the
        unhanded answer takes the lock and re-reads, and a handed answer was true at some instant
        after the sink's last install. Dead entries are pruned when a sink gets its first entry
        (:func:`_stable_signal`), so the table holds at most one entry whose sink was collected
        since then. A sink that cannot be weakly referenced is pinned for the process's life.
        Opted out of the repair walk (:attr:`_FORK_SKIP`); a forked child inherits it as it stands.
        """
        self._signal_events: weakref.WeakSet[threading.Event] = weakref.WeakSet()
        """Every stop signal the library made and that is still alive (SPEC-098 FR-002, FR-003).

        A stop's entry sets every member (:func:`_set_every_signal`) and a forked child's seed
        re-initialises every member in place (:func:`_seed_signals_after_fork`). It is the events,
        not the table, that both walk: a released wrapper's event can outlive the wrapper's entry
        while a member it forwarded the event to still holds it. Written under
        :attr:`_owned_lock`, and rebuilt fresh by the seed in a child. Opted out of the repair walk.
        """
        self._owned_clock = 0
        """Bumped by every :func:`stamp` and :func:`reclaim`, and written on the entries they touch.

        ``_repin`` reads it when it begins and demotes only an entry whose epoch is no later, so a
        sink handed over while a re-pin is walking is never demoted by it; :func:`release` compares
        an entry's epoch across a close, so a sink stamped again during its own close is left
        unclosed in the record (SPEC-081 FR-001). Since SPEC-112 a ``configure(sink=…)`` hand-back
        of a sink whose release has begun is refused (:func:`_begin_close` marks it), so that guard
        now covers a stamp the library makes of a sink it built and :func:`reclaim` in a child.
        Inherited by a child as it stands.
        """
        self._stamp_refusal_announced = False
        """Whether the line for a ``sink=`` a last-resort child refused was written (FR-006).

        Once per process: reset by :func:`_walk_after_fork` in each child.
        """
        self._capture_announced = False
        """Whether the line for a capture that stopped short was written (SPEC-081 FR-002).

        Once per process, for a trip and a raise together: reset by :func:`_walk_after_fork`.
        """
        self._repin_announced = False
        """Whether the line for a re-pin that raised was written (SPEC-081 FR-001).

        Once per process: reset by :func:`_walk_after_fork` in each child.
        """
        self._swaps_running: set[_Operation] = set()
        """One token per ``_swap_sink`` call inside its work; non-empty reads ``SWAPPING``.

        A set of tokens rather than a counter or a flag, for ``_shutdown_running``'s reason: two
        swaps can still be inside at once, and a boolean cleared by the first to finish would
        misreport the second. ``config._sink_lock`` serializes two ``configure(sink=...)``
        calls, but a call whose wait for it outlasted its budget proceeds alongside the
        holder. A token is the call's
        :class:`_Operation` (SPEC-078; a bare ``object()`` before it), **added**
        under ``_lock`` in a critical section the call already has and **discarded without the
        lock** in its ``finally`` — one ``set.discard``, which CPython performs atomically, where an
        ``int -= 1`` outside the lock is a read-modify-write that can lose a decrement. That is
        what keeps the observer from adding a lock acquisition to any call (SPEC-077 FR-002).
        ``python.md`` §13 says not to rely on a builtin's atomicity across threads; this is the
        deliberate exception. Since SPEC-078 a library call does read the stop tokens — the swap's
        decline asks :meth:`_take_ahead` under ``_lock`` — and a discard that lagged would make it
        see a drain that had already made its last take, which ``drained`` already answers. A
        forked child empties it in :func:`_clear_after_fork`.
        """
        self._deferred_taker: _Operation | None = None
        """The one sink change registered to take deferred stops (SPEC-097 FR-002).

        Set by :func:`open_command_swap` when no live change is registered, and read only through
        :func:`_live_taker`, which counts it only while its change's frame is on its thread's
        stack, so a change an interrupt unwound before its end deregistered it reads as no taker,
        and the next change replaces it. The deadlines deferred to it are on the operation
        (:attr:`_Operation.deferred`), so a dead taker's are never taken by another change. A
        forked child clears it: the change is the parent's.
        """
        self._deferred_lock = threading.RLock()
        """Makes a stop's decision to defer, and a change's end, one section each (SPEC-097 FR-002).

        A leaf: nothing is called under it but list and token-set operations, a read of the
        threads' stacks and the holder's clear, so it is never held while another library lock is
        taken. It is in the ownership oracle (:func:`_library_locks`): a signal handler that
        interrupts one of its sections and calls ``shutdown()`` is held until the interrupted call
        returns. Outside it, the handler's whole stop ran inside the change's end section and
        waited on a drain thread that was itself waiting for this lock (the execution review's
        ``p2_handler_stop.py``).
        """
        self._calls_here = _CallsHere()
        """This thread's command-path state: the sink change it published (SPEC-097).

        A forked child replaces it (:func:`_clear_after_fork`): whatever the forking thread had
        in flight was the parent's call, and its other half is not in the child (FR-006).
        """
        self._stops_running: set[_Operation] = set()
        """One token per ``_shutdown_worker`` call inside its body; non-empty reads ``DRAINING``.

        The same mechanism as :attr:`_swaps_running`, for two concurrent ``shutdown()`` calls; the
        exit drain is the same function with the same default budget, so it is the same state.
        """
        self._inside: dict[int, tuple[_Mark, ...]] = {}
        """Each thread's marks, innermost last: the calls it is inside on its own thread (SPEC-116).

        Keyed by ``threading.get_ident()``. Only the owning thread writes its key, and every write
        replaces the tuple whole in one store (:func:`_enter_orphan`, :func:`_leave_orphan`), so a
        reader on another thread sees a whole tuple, old or new. No lock is taken to write or read
        it, which is what keeps the accept path free of one. A reader copies the items to a tuple
        first. A forked child keeps only the forking thread's entry (:func:`_clear_after_fork`).
        """
        self._mark_waiters: dict[int, queue.SimpleQueue[None]] = {}
        """The private queue of each stop waiting on marks, keyed by ``id`` of its operation.

        Written only by :func:`_wait_for_marks`, which registers before it re-reads the marks and
        removes its entry in a ``finally``; read with no lock by :func:`_leave_orphan`, which puts
        one wake on each queue after it has written its tuple. A ``SimpleQueue``, because its
        ``put`` is reentrant (SPEC-116 FR-001). A forked child empties it.
        """

    def worker_exists(self) -> Worker | None:
        """Existence — is there a worker at all, and therefore anything to do (arch §9.2).

        The weakest of the four: it says only that this process built a worker, never that the
        worker still delivers or that it owns any particular sink. A retired worker is still the
        process worker, which is why rebuilding one would fight a process trying to exit
        (SPEC-019) and why :func:`_shutdown_worker`, :func:`_flush_worker` and
        :func:`_worker_health` all answer from it rather than from :meth:`live_worker`.

        Takes no lock; see the class docstring for why that is a requirement rather than a
        default.

        Its own definition is the one of the four the roster does not file, because the body is a
        bare ``return self._worker`` and ``_boolean_positions`` excludes a plain return by design
        — the value is handed to a caller who asks their own question. That is not a hole: every
        rewrite that would change this question's category introduces a boolean the walker does
        see, an ``IfExp`` test or a call to :meth:`live_worker`.

        Args:
          None.

        Returns:
          The process worker if one was ever built, retired or not, otherwise ``None``.

        Raises:
          None.
        """
        return self._worker

    def live_worker(self) -> Worker | None:
        """Liveness — who *performs* an action, and a retired worker performs nothing (arch §9.2).

        Reading the retirement count in order to *report* it, as :func:`_worker_health` does, is
        this same question asked for a different purpose rather than a fifth category.

        A worker is live while :attr:`retirements` has not moved past its ``_epoch`` — the count
        as it stood at that worker's build (SPEC-054 FR-001). Spelled ``>`` here and at the five
        reads in ``worker.py``, deliberately one way: ``!=`` is equivalent **only** because the
        count is monotonic, and the only thing making it monotonic is that this module contains
        one ``= 0`` at init and two ``+= 1`` in :func:`_shutdown_worker`. That is a property of
        the current source rather than of the design, so the comparison does not rest on it. A **count** rather than a latch, because a
        latch changes what ``submitted_after_shutdown`` means: a worker built after a
        ``shutdown()`` returned still delivers (SPEC-044 FR-001), and against a latched boolean
        every event it delivered would be counted as queued where nothing will drain it. Against
        the count, that worker's epoch equals the count until the *next* ``shutdown()`` moves it,
        which is exactly when its submissions start being stranded.

        A retired worker holds its sink forever — :meth:`Worker.retarget` declines once
        shut down — so keying on a worker merely existing hands the swap to something that will
        do nothing with it, and the sink adopted afterwards is closed by no one: measured,
        ``configure(A)`` → ``@trace`` → ``shutdown()`` → ``configure(B)`` → ``info()`` →
        ``configure(C)`` left B unclosed with its event undelivered and every counter clean
        (SPEC-033 FR-002).

        :func:`_close_owed` deliberately does **not** decide its take by this: there a retired
        worker's thread being *alive* is exactly what must make the take decline, since an
        expired shutdown leaves it possibly still inside that sink's ``emit``. That is
        :meth:`held`, not liveness. It does ask this once per take section, after the take is
        decided, only to record :attr:`_Operation.withheld_saw` (SPEC-108 FR-001) on every
        change that section marks: whether the worker a withheld change retargets had already
        retired, and so can never write the taken sink again.

        Takes no lock. :func:`_swap_sink` and :func:`_close_owed` ask it under ``_lock``;
        :func:`_flush_live_sink` asks it under no lock at all, which is sound because it consumes
        the answer immediately and holds nothing across it.

        Args:
          None.

        Returns:
          The worker while it is still delivering, or ``None`` when there is none or it retired.

        Raises:
          None.
        """
        worker = self._worker
        return None if worker is None or self.retirements > worker._epoch else worker

    def refresh_stop_signal(self) -> threading.Event:
        """Returns the worker's stop event, replacing it first if it is already set.

        The worker's own event, which wakes its drain thread and which the delivery engine waits
        on for the worker path; since SPEC-098 no sink is handed it, since each sink holds one
        event of its own (:attr:`_signals`), set by every stop. An ``Event`` is set once here and
        never cleared, so a worker built after a ``shutdown()`` returned takes a **fresh** one:
        it delivers, and a set event would end its drain loop and collapse its retry waits to zero
        (SPEC-027's contract is "cut short by a shutdown", not "never wait again"). It is one
        object for the process (SPEC-054 FR-001), handed to a worker at its build rather than
        built by it, so the stop's entry sets the live worker's event by setting this. A worker already
        holding the set event keeps it, since a retired worker is never restarted (SPEC-019), so
        the replacement can only ever reach a later deliverer. **One worker holding a set event
        is restarted** (SPEC-068 FR-005): a worker stopped by a direct ``Worker.stop()`` never
        moved the retirement count, so a child forked from it is resumed, and its
        ``_reinit_after_fork`` takes its event from here exactly as a freshly built worker does.
        Without that, the resumed drain loop found the inherited event set and exited at once.

        It is a method rather than a rebind at the call site because the replacement must be a
        ``self`` attribute assignment: the child's repair, which since SPEC-079 reaches this
        event through ``_fork._GLOBAL_PRIMITIVES``, writes back at a module global or an instance
        attribute, and ``tests/test_fork_lifecycle.py``'s shape lint enforces that the source
        says so (SPEC-039 FR-002).

        Callers hold ``_lock``, with one exception: ``Worker._reinit_after_fork`` calls it from the
        fork handler without it, for the reason :func:`_rebuild_worker_after_fork` gives for not
        taking it — the child's only thread, its locks re-initialised moments earlier.

        Args:
          None.

        Returns:
          A stop event that is not set, for a worker's build or its resume in a forked child.

        Raises:
          None.
        """
        if self._stop.is_set():
            self._stop = threading.Event()
        return self._stop

    def held(self, sink: Sink, *, marks: bool = True) -> bool:
        """Moment, for the close — may anything still be inside this sink (arch §9.2).

        Thread **liveness** rather than ``draining``: after an expired ``shutdown()`` the drain
        thread is alive inside ``emit`` with the drain marked settled, and the closer must treat
        that as still inside so the sink is left open for a later call (SPEC-027 FR-004;
        SPEC-033 FR-002 measured the close under a live writer). The moment category had a second
        predicate, ``in_flight``, which asked the opposite of the same state for the signal
        refresh; SPEC-098 deleted it with the refresh, since a sink now holds one event for its
        installation.

        The worker's own answer is :meth:`Worker.may_be_inside`, which covers its live sink and
        any sink swapped out without a confirmed fence (SPEC-050 FR-004). A registered release
        counts too, so a second caller finding a close already running leaves the sink alone
        rather than closing it twice.

        **A call on a caller's thread counts too** (SPEC-116 FR-002): an orphan delivery, or a
        sink flush ``flush()`` makes, leaves a mark while it is inside the sink
        (:meth:`marked_by`), and a sink so marked is not taken, so it is never closed under that
        call. The swap asks it that way, with the marks. That read is an economy: what closes the
        late write is every take's second read of the marks after it has withdrawn the sink,
        which this earlier read cannot replace. With ``marks`` false it answers the question it
        answered before SPEC-116, which every pass of :func:`_close_owed` asks, reading the marks
        itself through :meth:`marked_by`, because whose mark it is decides what that take does.

        Takes no ``_lock``, which is the class docstring's rule and is what lets
        :func:`_close_owed` and :func:`_swap_sink` ask it under that lock. It does take the close
        registry's leaf lock through :meth:`_CloseRegistry.in_flight`, a leaf, so nothing acquires
        ``_lock`` beneath it. The marks are read with no lock.

        Args:
          sink: The sink the closer is deciding whether to take.
          marks: Whether a mark left by a call on a caller's thread counts.

        Returns:
          Whether a live drain thread may be inside it, a close of it is registered, or (with
          ``marks``) a call on some thread is inside it.

        Raises:
          None.
        """
        worker = self._worker
        if worker is not None and worker.may_be_inside(sink):
            return True
        if self._closes.in_flight(sink):
            return True
        return marks and bool(self.marked_by(sink))

    def marked_by(self, sink: Sink) -> tuple[tuple[int, _Mark], ...]:
        """Moment, for the close — which threads are inside *sink* on their own thread (SPEC-116).

        Every ``(ident, mark)`` pair whose mark names this sink, read from a ``tuple`` copy of
        :attr:`_inside`'s items, made in one C-level pass that runs no Python code, so another
        thread's store cannot change the dictionary's size under it. Takes no lock, for the class
        docstring's reason. The closer reads it after it has withdrawn a sink from the owed record
        (FR-002), and :meth:`held` reads it before.

        Args:
          sink: The sink the closer is deciding about.

        Returns:
          The ``(thread ident, mark)`` pairs of the calls inside it, by identity of the sink.

        Raises:
          None.
        """
        return tuple(
            (ident, mark)
            for ident, marks in tuple(self._inside.items())
            for mark in marks
            if mark.sink is sink
        )

    def _move(self) -> None:
        """Re-settles :attr:`_current` from the worker, the count and the owed record (SPEC-078).

        The one writer of the stored state outside ``__init__``, and the caller holds ``_lock``.
        It evaluates SPEC-077's rules 3 to 6 **without** rule 5's configured-sink term: a live
        worker is ``RUNNING``; otherwise a retirement is ``CLOSED``; otherwise something owed is
        ``RUNNING``; otherwise ``UNCONFIGURED``. The config is left out because it is not the
        runtime's: ``configure()`` writes it without entering the runtime and must not take this
        lock, so a stored value that read it could go stale the instant ``configure()`` returned.

        **Where it is called is decided by whether removing the call would be observable.** It is
        the last statement of the four critical sections that can change the value — the build in
        :func:`_get_worker` (a worker, and the record armed from empty), the locked branch of
        :func:`_note_orphan_emit` (the record armed from empty), and :func:`_shutdown_worker`'s
        entry and late-worker sections (the retirement count). No other section calls it, because
        none can change the value, and a call there would be an equivalent mutant:
        :func:`_close_owed`'s take and put-back run only after the shutdown has moved the count,
        after which rule 3 or 4 decides and the record is not read; :func:`_swap_sink` arms a sink
        only when one is already owed or a worker is live; and :func:`_clear_after_fork` changes
        none of the fields it reads.

        Args:
          None.

        Returns:
          None.

        Raises:
          None.
        """
        live = self.live_worker()
        retirements = self.retirements
        if live is not None:
            self._current = State.RUNNING
        elif retirements > 0:
            self._current = State.CLOSED
        elif self._closes.owed:
            self._current = State.RUNNING
        else:
            self._current = State.UNCONFIGURED

    def _column(self) -> State:
        """The column of the transition table a lifecycle call takes its answer from (SPEC-078).

        The token sets first, then the stored state: ``DRAINING`` while a ``shutdown()`` or the
        exit drain is inside its body, else ``SWAPPING`` while a swap is inside its work, else
        :attr:`_current`. It never reads the config, so a ``SWAP`` or an ``ARM`` from cold is in
        the ``UNCONFIGURED`` column although :attr:`state` already reports ``RUNNING`` there.
        The caller holds ``_lock``; the reads are each one reference load or one ``bool`` of a
        builtin set, so the answer is exact for the section that asks.

        **Only** :func:`_swap_sink` **consults it**, and that is the table rather than an omission.
        Five of its six rows give the same code in every column: ``BUILD`` and ``ARM`` build and
        arm wherever they are; ``BUILD`` × ``DRAINING`` is split by ``_shutdown_running``, which is
        kept on purpose because its window is narrower than the state's (a worker built after the
        drain lowered it must not be registered where nothing stops it); ``FLUSH`` moves nothing;
        ``STOP`` × ``DRAINING`` is the second caller ``Worker.claim_stop`` already answers; and the
        ``FORK`` entry only empties the token sets. A read whose value decided nothing at those
        entries would be a dead binding. ``SWAP`` × ``DRAINING`` with no live worker is the one
        cell whose answer differs — it declines — and that is where this is read.

        Args:
          None.

        Returns:
          The column the calling entry is in.

        Raises:
          None.
        """
        if self._stops_running:
            return State.DRAINING
        if self._swaps_running:
            return State.SWAPPING
        return self._current

    def _take_ahead(self) -> bool:
        """Whether some drain in progress still has a take of the owed record ahead of it.

        The bound of the one changed cell (SPEC-078 FR-004): a swap during a drain with no live
        worker declines only while this is true, because only then does the drain own every owed
        close — it will take what is owed when it gets there. After a drain's last take, a sink
        armed since (an orphan log re-arming it) is taken by nothing in that call, and declining a
        swap then left that sink owed and open after the shutdown returned, where the swap's own
        no-worker branch releases it. The one exception is a sink an orphan log first reached
        after the call's first take and the call did not take, which the final pass takes (SPEC-116
        FR-005). A no-worker stop is not drained before that pass; on the worker branch the first
        pass sets ``drained`` in the same section that sets ``first_take``, so a stop there reads
        as drained while that pass is still ahead. The caller holds ``_lock``; each flag is
        written under it.

        A stop whose take declined for a worker built since its entry (:func:`_take_declines`)
        is not drained until its final pass, after that worker's join, so this stays true
        through the join, as it does through a late worker's. Nor is a no-worker stop drained
        before the final pass it runs for a sink an orphan log first reached during its closes
        (SPEC-116 FR-005).

        The token set is copied into a tuple before it is read: its discard runs without the
        lock, and the copy is one C-level pass that runs no Python code, so it cannot see the set
        change size under it.

        Args:
          None.

        Returns:
          Whether any ``STOP`` in :attr:`_stops_running` has not yet made its last take.

        Raises:
          None.
        """
        return any(not op.drained for op in tuple(self._stops_running))

    @property
    def state(self) -> State:
        """The lifecycle state: the token sets, then the stored state; takes no lock (SPEC-078).

        Each input is read once into a local before any rule is tested — the two token sets, the
        stored state and whether the configured sink has resolved — and the rules are then tested
        in this order, the first that holds deciding:

        1. a token in :attr:`_stops_running` is ``DRAINING`` — ``shutdown()`` or the exit drain is
           inside :func:`_shutdown_worker`;
        2. a token in :attr:`_swaps_running` is ``SWAPPING``;
        3. a stored ``UNCONFIGURED`` with a configured sink resolved is ``RUNNING``: the one input
           the runtime does not own, read through the config because it is the recorded authority
           for the installed sink (``architecture.md`` §12), and what makes ``configure()`` leave
           ``UNCONFIGURED`` as a caller sees it;
        4. otherwise the stored :attr:`_current`.

        **Lock-free**, beside the four questions and for their reason: it must answer while
        another thread holds ``_lock``, and several guards hold that lock, which a non-reentrant
        acquire here would deadlock. The answer is a snapshot. Nothing in ``src/`` reads it: the
        library's own calls read :meth:`_column` under the lock they already hold, so this is the
        reporting view, read by tests.

        Args:
          None.

        Returns:
          The state the process is in.

        Raises:
          None.
        """
        stopping = bool(self._stops_running)
        swapping = bool(self._swaps_running)
        current = self._current
        resolved = _live_config_sink() is not None
        if stopping:
            return State.DRAINING
        if swapping:
            return State.SWAPPING
        if current is State.UNCONFIGURED and resolved:
            return State.RUNNING
        return current


_state = Runtime()
"""The process's one lifecycle owner.

A module global rather than a lazily-built singleton, so a forked child's repair resolves it
without having to know it might not exist yet. It is **not** a root of the child's one walk
(SPEC-079): its four primitives — the state lock, the stop event, the record lock and the close
registry's lock — are listed in ``_fork._GLOBAL_PRIMITIVES`` and replaced first, and its records
are not live state. The owed and ownership records seed the marking frontier instead, never
hooked, and :attr:`Runtime._FORK_SKIP` and :attr:`_CloseRegistry._FORK_SKIP` stay as the guard
for any other route by which the walk might reach it.
"""


def _clear_after_fork() -> None:
    """Drops what no thread will finish in a child, and re-settles its state (SPEC-078, SPEC-079).

    An entry is discharged by a ``finally`` on the thread performing the close — and a
    forked child has only the thread that called ``fork()``, so every inherited entry is one
    nothing will ever clear. Left in place, the closer in the child would never take that sink,
    since :meth:`Runtime.held` reads an entry as a close in flight, and a bystander in the child
    would wait out the grace for a close that can never finish. (Before SPEC-098 an inherited entry
    also made the signal refresh skip the sink for good, leaving it on a set event; the refresh is
    gone.)

    Registered with ``_fork`` rather than reached for by it, the inversion SPEC-039 FR-006
    requires so that ``_fork`` imports nothing but ``_diag``. It takes the registry's own leaf
    lock, which the roster re-initialised moments earlier, and writes the in-flight half
    directly rather than through a method, so the inventory gate's reset check sees the write in
    the registered handler itself. A detached close's thread lived in that half since SPEC-078
    (it was ``_closers``, read as dead in a child and pruned), so it is dropped with its entry.
    The owed record is not touched: the child inherits it, as it always has.

    **The withheld record is cleared with the written and after-holder records** (SPEC-119
    FR-003), and each sink under a withheld arm stays in the inherited owed record as an ordinary
    owed sink. An inherited withheld arm is the parent's: in the child the sink is either one the
    repair walk reacquired, which the child must close once, or an inherited one
    :func:`releasable` refuses, and keeping the arm withheld would leave a reacquired transport
    open in the child unless something wrote it.

    It runs **after** :func:`_reclaim_after_fork` and before :func:`_rebuild_worker_after_fork`, and
    the placement is free rather than load-bearing: the in-flight half holds ``int`` ids, and no
    handler reads it.

    The process-wide orphan-close count and its idle gate were reset here too and are gone
    (SPEC-054 FR-006): with a per-sink registration there is no second thing that can be left
    inconsistent, and the in-flight events are dropped here with their entries.

    **It is the transition table's ``FORK`` entry** (SPEC-078 FR-003), and since SPEC-079 it is
    the fifth site that calls :meth:`Runtime._move`. The fields :attr:`Runtime._current` is a
    function of are inherited with it, which made the stored state exact — unless the fork landed
    inside one of the four sections, between a field write and that section's ``_move``. A parent
    thread holds ``_state._lock`` there, the roster gives the child a fresh one, and the child
    sees the fields written up to the fork point and the state from before them. So the handler
    re-settles: it takes ``_state._lock``, which the roster replaced, and calls ``_move`` over
    the fields as they are. That is not an equivalent mutant of SPEC-078's "inherited, so exact":
    measured, a child forked inside ``_get_worker``'s section read a stored state that differed
    from the derived one.

    **The same fork inside ``_get_worker`` left a live worker's sink unowed**, between
    ``_state._worker = worker`` and the arm. A re-acquired ``FileSink`` the child then owned was
    never closed by the child's ``shutdown()``, which closes only owed sinks. So the handler arms
    the live worker's sink when the owed record lacks it, which in an unbroken fork it never does.

    **It resets the no-worker shutdown count and the late worker** (SPEC-079 FR-004).
    ``_shutdown_running`` counts the no-worker ``shutdown()`` calls inside their body, and no such
    call survived the fork; inherited, every worker the child built was registered as
    ``_late_worker`` for a shutdown that would never come (SPEC-077's measurement).
    ``_late_worker`` is the count's pair. The inherited worker keeps the liveness its epoch gives
    it, so a child forked inside the ``_shutdown_running`` window inherits that worker as its live
    worker either way.

    **It also empties the two token sets** (SPEC-077 FR-002), for the same reason as the
    registry: a token is discarded by a ``finally`` in the ``_swap_sink`` or ``_shutdown_worker``
    call that added it, and that call's thread did not survive the fork, so an inherited token
    would leave the child reading ``SWAPPING`` or ``DRAINING`` forever. Under the registry's lock
    only because this is the critical section the handler already has; the sets themselves need
    none.

    **It zeroes the release depth** (SPEC-081): :attr:`Runtime._releasing_here` counts the
    performed releases a thread is inside, and a child forked from inside one's ``close()`` that
    leaves through ``os._exit`` never unwinds them, so an inherited depth would stop that child
    from ever re-pinning its ownership record.

    **It keeps no stop-signal state of its own** (SPEC-098 FR-003). Every event the library made
    was re-initialised in place, and the sinks the forking thread was being offered marked handed,
    by the seed that runs before the repair walk (:func:`_seed_signals_after_fork`), so no sink's
    code runs here and the child's first delivery assigns nothing.

    **It clears the written record and the after-holder record** (SPEC-101 FR-003), in the
    section that clears the in-flight half, so the fork roster gains no lock. A child never runs
    an after-holder close for an inherited holder, since :func:`releasable` refuses that holder
    first; an ordered member's entry is in the in-flight half dropped here, and the sinks the
    child itself arms from now on are the only ones it has written. It clears the ``foreign``
    latch in the same section (SPEC-112): the latch records closes this process makes of a
    caller's sink, and the child makes none of the parent's, since it never releases an inherited
    sink; it sets the latch again the first time it closes a caller's sink of its own.

    **A child keeps only the forking thread's marks, and no waiter** (SPEC-116 FR-001). Every other
    thread's mark in :attr:`Runtime._inside` names a call whose thread is not in the child, and no
    ``finally`` will ever clear it, so a ``shutdown()`` in the child would wait out its grace for
    it and leave the sink owed. The forking thread's own entry is real: a sink that forks from
    inside its own orphan delivery is still inside it in the child, under the same
    ``threading.get_ident()``, and the child's ``finally`` clears it. The waiter table is emptied:
    a stop waiting on marks was a parent thread's. A child forked by a sink's own ``emit`` that
    calls ``shutdown()`` there passes its own thread's mark over, as the parent would; one that
    waits on another thread's mark in a child can meet only marks the forking thread makes later,
    and its wait is bounded by its closer grace.

    **A child inherits no command** (SPEC-097 FR-006). The deferred stops would wait for a sink
    change whose other half, the parent's drain and closers, is not in the child, and the forking
    thread's command-path state belongs to the parent's call, so both are dropped.
    ``config._sink_holder`` is reset to ``None`` even when the forking thread was the holder: an
    inherited holder read as a change in flight, so a forking closer or drain thread's
    ``shutdown()`` in the child deferred itself to it and the child ended ``RUNNING`` with its span
    undelivered (two forker cells, ``ChildBroken:state``, on the prototype).

    Args:
      None.

    Returns:
      None.

    Raises:
      None.
    """
    with _state._lock:
        with _state._closes._lock:
            _state._closes._in_flight.clear()
            _state._closes._written.clear()
            _state._closes._after.clear()
            _state._closes.withheld.clear()
            _state._closes.foreign = False
            _state._swaps_running.clear()
            _state._stops_running.clear()
        _state._shutdown_running = 0
        _state._late_worker = None
        _state._releasing_here = threading.local()
        _state._calls_here = _CallsHere()
        _state._deferred_taker = None
        _state._handed_closes_ran = False
        mine = _state._inside.get(threading.get_ident())
        _state._inside.clear()
        if mine:
            _state._inside[threading.get_ident()] = mine
        _state._mark_waiters.clear()
        from log_foundry import config

        config._sink_holder = None
        worker = _state.live_worker()
        if worker is not None and id(worker.sink) not in _state._closes.owed:
            _state._closes.arm(worker.sink)
        _state._move()


_FOREIGN = -1
"""The pid a record carries when the sink belongs to some earlier process.

Never a real pid, so it can never match :func:`os.getpid`, which is what gives "this process did
not acquire it" a **terminal** state. A forked child lays it over each inherited sink its walk
reaches that the parent never recorded; **when** that happens is :func:`_walk_after_fork`'s to
state, and this docstring defers rather than restating it (SPEC-053 FR-003). The restatement that
stood here was one of the twelve sites PR #218 had to correct, and it drifted out of step with a
function in its own module.

Without it the record protects nothing where it is empty: ``stamp`` is write-once, and write-once
defends only a record that already exists, so a child could ``configure()`` its way into *owning*
a sink the parent never recorded and then close it entirely legitimately. Measured before this
existed — a child claimed a connection sink held behind a third-party wrapper and closed it,
destroying the parent's transport. Unrecorded has to be unclaimable, not merely unreleasable.
"""

_MARKING_CEILING = 100_000
"""Objects the child's marking walk may visit before it stops and marks the heap instead.

**A cap is right here where SPEC-039 rejected one, and the difference is the fallback.** That
spec declined to bound its repair walk because an unfound lock is a child that hangs with no
safe degradation — a cap would trade a certain hazard for an uncertain one. This walk has one:
a trip marks the sink-shaped objects on the child's inherited heap instead (:func:`_mark_heap`,
SPEC-081 FR-005), and where that scan cannot run, :attr:`Runtime._marking_failed` refuses every
unrecorded sink, a leaked handle rather than a closed transport, the direction FR-001 requires.
Past a trip the walk neither repairs nor hooks what it did not reach; the heap scan only marks.

The exposure is also larger than the repair frontier's. That frontier enters containers only
from owned holders and one level deep; the marking frontier enters every container reachable
through arbitrary third-party objects, and a ``list`` subclass with a non-terminating
``__iter__`` once took a child to **5.7 GB RSS in nine minutes**, unkillable by its parent
because the parent was being starved. Since SPEC-079 a subclass's own iteration is never run,
but a genuinely large graph still exists, and exhausting memory in a child that has not returned
from ``fork`` is worse than the leak the cap causes.

It counts the marking frontier's own visits, across both of its groups, bounds every
container read in either frontier, and bounds the objects ``_capture`` enters beneath the sinks
one re-pin demotes (SPEC-081 FR-002). Set far above any real graph — a sink's is on the order of
hundreds — and above the ~24,000 a module escape once reached before the marking stopped
descending into modules. Before SPEC-081 the record pinned every sink ever handed over and seeded
the marking with all of them, so a process that reconfigured about 500 times tripped it in every
child; the record now seeds only what is alive and not a closed shipped sink (:func:`_record_seeds`).
"""


def _may_be_a_sink(value: object) -> bool:
    """Whether a value is worth asking the structural question about at all.

    Tested against ``_fork._PLAIN_TYPE_IDS`` by the exact type's id, so a ``class MySink(dict)``
    is still asked and no metaclass ``__hash__`` or ``__eq__`` of the value's type runs. Skipping
    the plain builtins is the single largest term in the walk's cost, because a buffering sink's
    contents are almost entirely these: it took a ``MemorySink`` holding 100k events from
    1,109 ms to 279 ms before the descent was bounded at all (SPEC-042 FR-001 AC-11).

    Args:
      value: Any object reached by the walk.

    Returns:
      Whether its exact type is something other than a plain builtin.

    Raises:
      None.
    """
    return id(type(value)) not in _fork._PLAIN_TYPE_IDS


def _bounded_children(container: object) -> list[object]:
    """Reads at most :data:`_MARKING_CEILING` members of one container, without materialising it.

    **The per-object ceiling in the walk cannot save a walk stuck inside one call**, which is
    where the module-wide walk SPEC-079 deleted put it: its helper did ``list(container)``, and a
    ``list`` subclass with a non-terminating ``__iter__`` never returns from that. Measured — a
    child reached 5.7 GB RSS in nine minutes and its parent's own timeout could not kill it,
    because the parent was being starved. So the bound has to be on the *read*, not only on the
    loop around it.

    **The members are read through the builtin base type's own iteration**, never the
    subclass's (SPEC-079 FR-002): ``dict.keys`` and ``dict.values`` for a mapping, and the base's
    unbound ``__iter__`` otherwise, so a subclass's own ``__iter__``, ``keys`` or ``values`` never
    runs and a non-terminating one is never entered. What is read is the container's real storage.

    Args:
      container: Any value ``_fork._is_container`` accepted.

    Returns:
      Its members, keys included for a mapping, truncated at the ceiling.

    Raises:
      None. A container that raises while being read contributes nothing, as it does in
        ``_fork``; what it holds is then unmarked. It keeps whatever ``stamp`` recorded, and
        where nothing did it is unrecorded — refused through a recorded wrapper, and §13 item
        7's residual otherwise, since absorbing here leaves :attr:`Runtime._marking_failed` clear.
    """
    try:
        return _read_members(container)
    except Exception as exc:
        _diag.absorbed(
            "reading a container while marking a forked child's sinks",
            exc,
            "what it holds is not marked by this child",
        )
        return []


def _read_members(container: object) -> list[object]:
    """Reads at most :data:`_MARKING_CEILING` members of one container, letting a fault propagate.

    The read :func:`_bounded_children` guards, through the builtin base type's own iteration so no
    code of a subclass runs. ``_capture`` calls it directly, so a container that raises in the
    parent is announced under the capture's own line rather than the marking's (SPEC-081 FR-002).

    Args:
      container: Any value ``_fork._is_container`` accepted.

    Returns:
      Its members, keys included for a mapping, truncated at the ceiling.

    Raises:
      Exception: Whatever reading the container's storage raises.
    """
    members: list[object] = []
    for storage in _fork._storage_iterators(container):
        members.extend(islice(storage, _MARKING_CEILING))
    return members


def _reachable_sinks(root: object, *, after_fork: _fork._Repair | None = None) -> list[object]:
    """Returns every sink reachable from one object, and in a forked child repairs the way there.

    A wrapper is handed over *with* its children, so the same act acquires them and the record
    has to reach the whole graph — a first draft stamped only what ``configure()`` was given, and
    a structural sink inside a ``MultiSink`` was then neither stamped nor reachable by
    ``_fork``'s mark, which is the object a forked child closed twice.

    **Reaching the graph is a descent question, not an ownership one**, and that distinction is
    what keeps this inside SPEC-039's boundary. The walk enters library objects and plain
    containers as that module's predicates already define, and *records* any sink-shaped member
    it meets even where it will not descend into it. Recording runs nothing of the object: an
    ``id``, a reference, and ``_fork._sink_shaped``'s static read of ``emit`` and ``close``, which
    like every predicate here reads the real type's MRO and namespaces and never calls a hook of
    the value, its class or its metaclass (SPEC-079 FR-002).
    "Do not reach into third-party state" (SPEC-039 FR-003 AC-2) forbids mutating and traversing
    a foreign object, not noticing one.

    **A container is scanned one level and never recursed into**, which is a bound chosen with a
    measurement in hand (FR-001 AC-11). A sink is never inside *caller data*: it is an owned
    object's attribute, or a member of a container an owned object holds directly, which is what
    ``MultiSink._sinks`` is. Unbounded descent enters every event dict a buffering sink holds and
    measured 279 ms on a ``MemorySink`` with 100k events against 2 ms for this; both return an
    identical set for every shape the library ships or ``README.md`` documents. What the bound
    gives up is a sink two container hops below an owned holder, which is then unrecorded,
    therefore refused, therefore **leaked rather than destructively closed** — the one direction
    FR-001 permits a gap to fail in.

    **Sink-shaped is tested before container-shaped**, and the order is load-bearing. A sink
    whose class subclasses a builtin container — ``class MySink(dict)``, or anything built on a
    ``NamedTuple`` — satisfies both tests, and with the container branch first it was read as a
    bag of members and never recorded. Held as a bare attribute that is exactly
    ``FilteringSink._inner``, so ``FilteringSink(MySink()).close()`` silently closed nothing:
    measured, a regression against the unguarded release this replaced, needing no fork at all.
    ``MultiSink`` escaped only by accident of position, its children arriving through the
    container branch. A plain ``tuple`` or ``list`` is not sink-shaped, so the wrapper case still
    takes the container branch as it must.

    **The order is a trade, not a free win.** A value satisfying *both* tests is pushed as a
    holder, and for ``stamp`` this walk's holder loop has no container branch, so an owned
    non-sink container subclass and a container-subclass sink's own members both lose reach.
    Neither is a destructive close — the marking frontier of :func:`_walk_after_fork` reads them
    in a child — and no shipped sink holds either shape; the residual is an own-process leak,
    which is the direction FR-001 permits, taken in exchange for closing a live silent one.

    **With ``after_fork``, the same walk is the forked child's repair frontier** (SPEC-079
    FR-002). It shares the ``_Repair``'s ``seen`` set with every other call and with the marking
    frontier, so no object is visited twice in one fork. On each package-owned holder it
    replaces the holder's own locks and events through ``_Repair.repair`` (minus its
    ``_FORK_SKIP`` names, which are neither replaced, entered, pushed nor forwarded), collects
    the holder for the ``reacquire_after_fork`` step when it offers the hook, and, when the holder
    is also a container, reads its members too. It forwards to the marking frontier every value
    it neither pushes nor drops as plain: each container, after its one-level read, and each
    object that is neither a sink nor a package object. On a sink-shaped holder this package does
    not own it replaces nothing and forwards that holder's own namespace and members, because
    the holder is already in the shared ``seen`` set when the marking frontier reaches it, so
    nothing beneath it would otherwise be visited. The repair frontier has no visit cap, for
    SPEC-039's reason: a cap there would be a lock it could not promise to find.

    Args:
      root: The object ``configure()`` or ``_ensure_sink()`` was handed, or one of the runtime's
        live roots in a forked child.
      after_fork: The fork's shared repair state, or ``None`` for ``stamp``'s read-only walk.

    Returns:
      The sinks reached, each once, in the order the walk met them.

    Raises:
      None. The reads are the ones ``_fork`` already guards, and a graph that cannot be walked
        fully leaves the unreached sinks unrecorded — refused, which is the safe default.
    """
    seen: set[int] = set() if after_fork is None else after_fork.seen
    found: list[object] = []
    stack: list[object] = [root]
    while stack:
        holder = stack.pop()
        if id(holder) in seen or not _may_be_a_sink(holder):
            continue
        seen.add(id(holder))
        if _fork._sink_shaped(holder):
            found.append(holder)
        if not _fork._is_owned(holder):
            target = _fork._super_target(holder)
            if target is not None:
                stack.append(target)
            elif after_fork is not None:
                _forward_foreign(holder, after_fork)
            continue
        if after_fork is None:
            items = _fork._namespace_items(holder)
        else:
            items = after_fork.repair(holder)
            if _fork._offers_reacquire(holder):
                after_fork.hooked.append(holder)
            if _fork._is_container(holder):
                _push_members(holder, stack)
        positional = _positional_sinks(holder, items)
        found.extend(positional)
        stack.extend(positional)
        for _name, value in items:
            if _is_candidate(value):
                stack.append(value)
            elif _fork._is_container(value):
                _push_members(value, stack)
                if after_fork is not None:
                    after_fork.forwarded.append(value)
            elif after_fork is not None and _may_be_a_sink(value):
                after_fork.forwarded.append(value)
    return found


def _positional_sinks(
    holder: object,
    items: list[tuple[str, object]],
    read: Callable[[object], list[object]] = _bounded_children,
) -> list[object]:
    """Returns the sinks a package holder holds in its declared child-sink slots, by position.

    Read from ``_fork._CHILD_SINK_SLOTS``: a value in such a slot was handed to the library as a
    sink, so it is recorded unconditionally, as ``stamp`` records its root, and pushed so its own
    graph is walked (SPEC-079). Nothing of the value runs: a ``one`` slot contributes its value, a
    ``many`` slot the members of its container, read through ``_bounded_children``.

    Args:
      holder: A package-owned object the walk entered.
      items: Its namespace pairs, as the walk read them.
      read: How a ``many`` slot's container is read: :func:`_bounded_children` for the walks,
        :func:`_read_members` for ``_capture``, which announces a fault under its own line.

    Returns:
      The sinks in its declared slots, ``None`` dropped.

    Raises:
      Exception: Only what ``read`` lets through; the walks' default raises nothing.
    """
    slots = _fork._child_sink_slots(holder)
    if not slots:
        return []
    sinks: list[object] = []
    for name, value in items:
        kind = slots.get(name)
        if kind == "one":
            sinks.append(value)
        elif kind == "many":
            sinks.extend(read(value))
    return [sink for sink in sinks if sink is not None and not _sink_arg.unpatchable(sink)]


def _push_members(container: object, stack: list[object]) -> None:
    """Pushes a container's candidate members, one level, onto the walk's stack.

    Members are pushed the same way in both modes of :func:`_reachable_sinks`; what the repair
    frontier forwards is the container itself, which the marking frontier reads again for what
    this level did not push.

    Args:
      container: A value ``_fork._is_container`` accepted.
      stack: The walk's stack.

    Returns:
      None.

    Raises:
      None.
    """
    stack.extend(member for member in _bounded_children(container) if _is_candidate(member))


def _forward_foreign(holder: object, after_fork: _fork._Repair) -> None:
    """Hands what a foreign sink-shaped holder holds to the marking frontier, replacing nothing.

    The holder is in the shared ``seen`` set once the repair frontier has visited it, so the
    marking frontier would never enter it; without this, nothing beneath a third-party wrapper is
    repaired, hooked or marked (SPEC-079 FR-002).

    Args:
      holder: A sink-shaped object this package does not own, on the repair frontier.
      after_fork: The fork's shared repair state.

    Returns:
      None.

    Raises:
      None.
    """
    after_fork.forwarded.extend(_holder_members(holder))


def _holder_members(holder: object) -> list[object]:
    """Returns what a foreign holder holds: its namespace values and, for a container, its members.

    Read with ``_fork._namespace_items`` and :func:`_bounded_children`, so none of the holder's
    code runs, and filtered to what the marking frontier would visit at all.

    Args:
      holder: A sink-shaped object this package does not own, or any object the marking
        frontier entered.

    Returns:
      The values worth visiting, in namespace order, then the container members.

    Raises:
      None.
    """
    target = _fork._super_target(holder)
    if target is not None:
        return [target]
    skip = _fork._skipped_names(holder)
    members = [
        value
        for name, value in _fork._namespace_items(holder)
        if name not in skip and _worth_visiting(value)
    ]
    if _fork._is_container(holder):
        members.extend(member for member in _bounded_children(holder) if _worth_visiting(member))
    return members


def _worth_visiting(value: object) -> bool:
    """Whether the marking frontier visits a value at all: a container, or not a plain builtin.

    A plain scalar can hold nothing, so it is never queued and never counts as a visit.

    Args:
      value: A member or attribute just read.

    Returns:
      Whether it is a container or something other than a plain builtin.

    Raises:
      None.
    """
    return _fork._is_container(value) or _may_be_a_sink(value)


def _is_candidate(value: object) -> bool:
    """Whether the walk pushes this value onto its stack.

    Args:
      value: A member or attribute the walk has just read.

    Returns:
      Whether it is either sink-shaped or an object this package defines.

    Raises:
      None.
    """
    return _may_be_a_sink(value) and (_fork._sink_shaped(value) or _fork._is_owned(value))


def _live_roots() -> list[object]:
    """Returns the runtime's live delivery targets, the roots of a forked child's repair frontier.

    The config's sink, the live worker and the late worker, each when it exists. A worker is a
    package-owned holder, so its sink and its own locks are reached through it. ``_state`` is not
    a root: its primitives are on ``_fork._GLOBAL_PRIMITIVES``, and its records are not live
    state (SPEC-079 FR-002). A patchable seam rather than inline, so a test can make the roots
    raise and watch the walk fail safe.

    **A sink reachable from none of these is not thereby safe**, and saying so was worse than
    saying nothing. A parent that builds a connection sink in application state and never hands
    it to the library — ``sink = SocketSink(...)`` at import in a gunicorn master — leaves
    nothing for the walk to find, and a child whose ``post_fork`` calls
    ``configure(sink=that_object)`` is the *first* process to hand it over, so it acquires it
    legitimately and closes the parent's transport at shutdown. It is recorded as a constraint in
    ``architecture.md`` §13, and ``sink_factory=`` is the library's way to build the sink in the
    worker process instead.

    Args:
      None.

    Returns:
      The roots, ``None`` dropped.

    Raises:
      Exception: Whatever resolving the config raises; :func:`_walk_after_fork` absorbs it and
        fails safe.
    """
    from log_foundry import config

    worker = _state.worker_exists()
    candidates = (config._live_config().sink, worker, _state._late_worker)
    return [found for found in candidates if found is not None]


def _live_sinks() -> list[object]:
    """Returns the sinks the runtime delivers to, recorded by the walk whatever they look like.

    The configured sink, and the live and the late worker's ``sink``. A ``sink_factory`` wrapper's
    built sink is not listed here: the walk records it by position, from the wrapper's declared
    ``_inner`` slot. Recording one runs none of its code — an ``id`` and a
    reference — so each is recorded unconditionally, beside what the walk's static sink-shape test
    finds (SPEC-079). Without it a ``weakref.proxy``, a ``super(Sub, inst)`` or a ``__getattr__``
    proxy configured as the sink, which no static read finds sink-shaped, could stay unrecorded in
    a child whose walk succeeded, and the child would then close the parent's transport.

    Args:
      None.

    Returns:
      The live delivery sinks, ``None`` dropped; a sink may appear twice.

    Raises:
      Exception: Whatever resolving the config raises; :func:`_walk_after_fork` absorbs it.
    """
    from log_foundry import config

    configured = config._live_config().sink
    sinks: list[object] = [configured]
    workers = (_state.worker_exists(), _state._late_worker)
    sinks.extend(worker.sink for worker in workers if worker is not None)
    return [sink for sink in sinks if sink is not None]


def _record_seeds() -> list[object]:
    """Returns the sinks the record holds, the marking frontier's second group of seeds.

    Every sink in ``_state._closes.owed``, then the sink of every entry in ``_state._owned``
    whose sink is alive, which are the only handles the library holds that the live roots may not
    reach. ``_owned`` is the load-bearing entry: it is the only one that reaches a sink held inside
    a **superseded** wrapper — one ``configure()`` replaced, so it is no live target, while the
    transport beneath it is still the parent's. Dropping it is a destructive close.

    **A closed sink of a shipped class exactly is left out** (SPEC-081 FR-004). It released its
    transport through the closed guard (SPEC-076), and what it held was stamped when it was handed
    over, so walking it buys nothing — and walking every closed, superseded ``MemorySink``'s events
    was the whole cost of a long-lived process's children tripping :data:`_MARKING_CEILING`. The
    test is the exact class (``_fork._defined_here``), never ``_fork._is_owned``: a caller's
    ``class Pool(Sink)`` or a subclass of a shipped sink satisfies that, while its ``close()`` is
    the caller's code and may have closed nothing beneath it, so such a sink, closed and kept, is
    still a seed — as a closed third-party sink is, whose transport may sit two containers down,
    deeper than ``_capture`` reads. A sink the capture recorded was never closed, so it is a seed
    while it lives.

    Args:
      None.

    Returns:
      The seeds, owed sinks first.

    Raises:
      None.
    """
    seeds: list[object] = list(_state._closes.owed.values())
    with _state._owned_lock:
        alive = [(entry.referent(), entry.closed) for entry in list(_state._owned.values())]
    seeds.extend(
        referent
        for referent, closed in alive
        if referent is not None and not (closed and _fork._defined_here(type(referent)))
    )
    return seeds


class _CeilingTripped(Exception):
    """The marking frontier passed :data:`_MARKING_CEILING` visits."""


def _mark_frontier(
    frontier: collections.deque[object],
    repair: _fork._Repair,
    found: list[object],
    *,
    hook: bool,
    visits: int,
) -> int:
    """Visits one group of the marking frontier's seeds, first in first out, within the ceiling.

    **First in, first out** (SPEC-079 FR-003), so every seed of the group is visited before any
    of their members: a forwarded ``FileSink`` behind a third-party wrapper cannot lose its
    repair and its hook to the caller data of a large container forwarded beside it. It skips
    modules and reads as the marking always read: a container through :func:`_bounded_children`,
    a container subclass both ways, and any other object that is not a plain builtin, third-party
    ones included, through ``_fork._namespace_items``. On a package-owned holder it replaces the
    primitives as the repair frontier does, and collects ``reacquire_after_fork`` only when
    ``hook`` is set: from forwarded seeds, which are part of a live target's graph and must be
    stranded (the stranding decision), never from record seeds, whose superseded sinks must not
    be re-acquired (SPEC-044 FR-005). Names in a holder's ``_FORK_SKIP`` are not visited.

    Args:
      frontier: The group's seeds; members are appended as the frontier reads them.
      repair: The fork's shared repair state; its ``seen`` set is the repair frontier's.
      found: Where each sink-shaped object visited is recorded.
      hook: Whether a holder reached here is collected for the hook step.
      visits: The visits both groups have made so far.

    Returns:
      The visits made so far, this group's included.

    Raises:
      _CeilingTripped: When the next visit would pass :data:`_MARKING_CEILING`; the frontier still
        holds what was left.
    """
    while frontier:
        if visits >= _MARKING_CEILING:
            raise _CeilingTripped
        holder = frontier.popleft()
        if id(holder) in repair.seen or _fork._is_module(holder):
            continue
        repair.seen.add(id(holder))
        visits += 1
        if not _may_be_a_sink(holder):
            frontier.extend(
                member for member in _bounded_children(holder) if _worth_visiting(member)
            )
            continue
        if _fork._sink_shaped(holder) or _fork._is_weak_proxy(holder):
            found.append(holder)
        if not _fork._is_owned(holder):
            frontier.extend(_holder_members(holder))
            continue
        if _fork._is_container(holder):
            frontier.extend(
                member for member in _bounded_children(holder) if _worth_visiting(member)
            )
        if hook and _fork._offers_reacquire(holder):
            repair.hooked.append(holder)
        items = repair.repair(holder)
        positional = _positional_sinks(holder, items)
        found.extend(positional)
        frontier.extend(positional)
        frontier.extend(value for _name, value in items if _worth_visiting(value))
    return visits


def _repair_live_counters(repair: _fork._Repair) -> None:
    """Repairs every live ``SinkCounters``, read from its registry without an import.

    ``sinks.verdict._LIVE_COUNTERS`` holds each counters object the process built that is still
    alive, so a third-party engine sink's counters lock is repaired whatever holds it — a sink
    the walk never enters, or a wrapper that keeps only that sink's bound ``emit``, which no
    reading walk reaches (SPEC-079 FR-002). The module comes from ``sys.modules``: a process that
    never loaded it built no counters, and a child must not import. A member already in ``seen``
    was repaired by the walk, so each is repaired at most once.

    Args:
      repair: The fork's shared repair state.

    Returns:
      None.

    Raises:
      None.
    """
    module = sys.modules.get(f"{_fork._PACKAGE}.sinks.verdict")
    if module is None or not _fork._is_module(module):
        return
    registry = _fork._MODULE_DICT(module).get("_LIVE_COUNTERS")
    if type(registry) is not weakref.WeakSet:
        return
    for counters in list(registry):
        if id(counters) in repair.seen:
            continue
        repair.seen.add(id(counters))
        repair.repair(counters)


_LAST_RESORT = (
    "this child cannot tell what it inherited and will close only a sink the library built "
    "itself; configure sink_factory= to build one"
)
"""The detail a child writes when it cannot tell what it inherited (SPEC-081 FR-006)."""


def _walk_after_fork(repair: _fork._Repair) -> None:
    """The one walk a forked child runs: repair from the live roots, then mark (SPEC-079).

    Registered with ``_fork.register_walk`` and run by ``_fork._reinit_after_fork`` after the
    inherited record is pinned and the roster of global primitives is replaced, and before any
    handler, with the ``_Repair`` that carries the roster's memo, so the worker's ``_stop`` stays
    the one ``Event`` the roster put at ``_state._stop``. A sink's ``log_foundry_stop_signal`` is
    its own event since SPEC-098, and the walk's first step, the seed, enters every such event
    in that memo as its own replacement, so whatever holds it keeps the same object.

    1. **The repair frontier**: :func:`_reachable_sinks` from each of :func:`_live_roots`, with
       ``after_fork``, then every live ``SinkCounters`` from its registry.
    2. **The marking frontier**, visited only once the repair frontier is empty, bounded by
       :data:`_MARKING_CEILING` visits across both of its groups and by the same per-read bound on
       every container: first the forwarded seeds, whose package holders are hooked, then
       :func:`_record_seeds`, whose holders never are. The groups share the repair frontier's
       ``seen`` set, so an object reachable from both is visited through the first.
    3. **The heap fallback** (SPEC-081 FR-005), when the marking frontier tripped the ceiling or
       this child inherited :attr:`Runtime._marking_failed` from an ancestor whose own marking
       failed: :func:`_mark_heap` adds the sink-shaped objects on the inherited heap to what the
       frontiers recorded. It runs inside the at-fork walk, before any handler and before the
       application resumes, so whatever it finds was inherited.
    4. **The record write**: each object recorded above that has no live entry
       (:func:`_entry_for`) gets a strong ``_FOREIGN`` one, so a sink the parent stamped keeps the
       parent's pid, a dead entry on a reused ``id`` is overwritten, and a recorded sink with no
       record becomes unclaimable. What no frontier and no scan recorded stays unrecorded, and is
       refused unless this child can tell what it inherited.
    5. **The verdict.** A scan that succeeded clears :attr:`Runtime._marking_failed` — a trip
       writes one ``pending`` line saying the heap was marked instead, while a scan run only for
       an inherited flag writes nothing. A scan that raised, or met a frozen heap
       (``gc.freeze``), sets it and writes the last-resort line (FR-006).

    It first resets the three once-only announcement flags, so each child announces for itself.

    **Marking is what makes "no record" terminal in a child** (SPEC-042 FR-001). Without it, a
    child that re-wraps an inherited object the parent never recorded stamps it with its own pid
    and then closes the parent's transport; the marking frontier keeps the reach that prevents it
    for a sink behind a third-party wrapper and for one two containers down, and the heap scan
    keeps it past a trip.

    Args:
      repair: The fork's shared repair state.

    Returns:
      None.

    Raises:
      None. An exception escaping the walk itself sets :attr:`Runtime._marking_failed` with no
        heap scan and writes the last-resort line, after which this child refuses an unrecorded
        sink rather than trusting it, and records a ``sink=`` it is handed as ``_FOREIGN``.
        Every read below is static, so that guard is for a fault in resolving the roots or the
        seeds. The hooks collected before a raise still run, and ``_reclaim_after_fork`` runs
        either way.
    """
    inherited_failed = _state._marking_failed
    _state._capture_announced = False
    _state._stamp_refusal_announced = False
    _state._repin_announced = False
    scanned: bool | Exception | None = None
    tripped = False
    try:
        _seed_signals_after_fork(repair)
    except Exception as exc:
        _diag.absorbed(
            "keeping the stop signals a forked child inherited",
            exc,
            "a sink's backoff in this child may not be cut short by its shutdown()",
        )
    try:
        found: list[object] = _live_sinks()
        for root in _live_roots():
            found.extend(_reachable_sinks(root, after_fork=repair))
        _repair_live_counters(repair)
        frontier: collections.deque[object] = collections.deque(repair.forwarded)
        try:
            visits = _mark_frontier(frontier, repair, found, hook=True, visits=0)
            frontier = collections.deque(_record_seeds())
            _mark_frontier(frontier, repair, found, hook=False, visits=visits)
        except _CeilingTripped:
            tripped = True
        if tripped or inherited_failed:
            try:
                scanned = _mark_heap(found)
            except Exception as exc:
                scanned = exc
        with _state._owned_lock:
            epoch = _state._owned_clock
            for inherited in found:
                if _entry_for(inherited) is None:
                    _state._owned[id(inherited)] = _Entry(inherited, _FOREIGN, epoch, strong=True)
    except Exception as exc:
        _state._marking_failed = True
        _diag.absorbed("marking the sinks a forked child inherited", exc, _LAST_RESORT)
        return
    if _diag.is_a(scanned, Exception):
        _state._marking_failed = True
        _diag.absorbed("marking the sinks a forked child inherited", scanned, _LAST_RESORT)
    elif scanned is False:
        _state._marking_failed = True
        _diag.pending(f"the heap is frozen (gc.freeze); {_LAST_RESORT}")
    elif scanned is True:
        _state._marking_failed = False
        if tripped:
            _diag.pending(
                f"the walk marking a forked child's inherited sinks passed {_MARKING_CEILING} "
                f"objects; this child marked the unrecorded sinks on its heap instead and closes "
                f"none of them, even if configured, unless re-acquired"
            )


def _heap_objects() -> list[object]:
    """Returns every object the collector tracks, the seam a test makes raise (SPEC-081 FR-006).

    Args:
      None.

    Returns:
      ``gc.get_objects()``.

    Raises:
      Exception: Whatever the collector raises; :func:`_walk_after_fork` absorbs it.
    """
    return gc.get_objects()


def _mark_heap(found: list[object]) -> bool:
    """Adds the sink-shaped objects on a forked child's heap to what its walk found (FR-005).

    Andrew's decision of 2026-11-12, for a child whose marking tripped :data:`_MARKING_CEILING`:
    rather than trust nothing, it marks what it can see. Each object :func:`_heap_objects` returns
    is judged only by the static predicates the walk already uses — skipped when its exact type is
    a plain builtin, kept when ``_fork._sink_shaped`` or ``_fork._is_weak_proxy`` says so — so no
    object's code runs, and a class is never kept. Every instance of a Python class is tracked by
    the collector, so what it misses is a C-extension sink type without GC support, as the walk
    does.

    **A frozen heap is a failed scan.** After ``gc.freeze()`` the permanent generation is out of
    ``gc.get_objects()``'s reach, so a scan there would miss every frozen sink; it reads nothing
    and reports failure, sending the child to the last resort. "Frozen" is a freeze count above
    :attr:`Runtime._freeze_floor`, not above zero: CPython 3.12 keeps a few hundred immortal tuples
    in the permanent generation with no ``gc.freeze()`` at all, so a zero test sent every tripped
    child on 3.12 to the last resort. Unfreezing to scan was rejected: it
    would change the application's collector state behind its back.

    The cost is paid once, in a scanning child only: measured about 2 ms to list 71k objects and
    52 ms for 2.5M, then about 0.65 s per million to classify them, and a copy of every page holding
    an inherited tracked object, since taking a reference writes its count.

    Args:
      found: What the walk recorded; each object kept is appended.

    Returns:
      ``True`` when the heap was read, ``False`` when it was frozen and nothing was read.

    Raises:
      Exception: Whatever :func:`_heap_objects` raises.
    """
    if gc.get_freeze_count() > _state._freeze_floor:
        return False
    for candidate in _heap_objects():
        if not _may_be_a_sink(candidate):
            continue
        if _fork._sink_shaped(candidate) or _fork._is_weak_proxy(candidate):
            found.append(candidate)
    return True


def _reclaim_after_fork() -> None:
    """Records each sink whose re-acquisition hook returned, the first handler in a child.

    The half of the old marking handler that was not a walk (SPEC-042 FR-005): a sink that
    returned from ``reacquire_after_fork`` provably holds its own transport, so :func:`reclaim`
    overrides whatever the walk wrote. It runs after the marks are written and
    before any other handler, and it runs whether or not the walk failed.

    Args:
      None.

    Returns:
      None.

    Raises:
      None.
    """
    for reacquired in _fork.reacquired_in_child:
        reclaim(reacquired)


def reclaim(sink: object) -> None:
    """Records that a sink re-acquired its transport in this process (SPEC-042 FR-005).

    The one write that **overrides** an existing record, and it has to be: an inherited sink
    **the marking walk reached** carries another process's pid by the time the hook roster is
    read — the parent's own stamp, or the ``_FOREIGN`` :func:`_walk_after_fork` writes where the
    parent recorded nothing — so a write-once here would leave a sink that provably
    holds its own descriptor refused forever. Where the walk did *not* reach it the record is
    empty and this write is the one that fills it — a walk can miss a sink with no exception at
    all, and the loop calling this sits outside that walk's ``try`` so it also runs when the walk
    ended badly.

    **It re-stamps the sink that re-acquired, and nothing above it** (FR-005 AC-8). A child
    inheriting ``MultiSink(FileSink, FileSink)`` re-stamps the two children — only they implement
    the hook — while the wrapper keeps the parent's mark and stays refused, which leaves the
    re-acquired children reachable only through a wrapper nothing will release. That is a leak
    and loses nothing, since a ``FileSink`` holds no buffer and every write call it makes hands
    its bytes to the operating system (SPEC-082), but it is stated rather than discovered.

    It writes a fresh strong entry naming this process and bumps :attr:`Runtime._owned_clock`
    onto it, as :func:`stamp` does, so a re-pin already walking cannot demote it (SPEC-081).

    Args:
      sink: The sink whose hook returned normally.

    Returns:
      None.

    Raises:
      None.
    """
    pid = os.getpid()
    with _state._owned_lock:
        _state._owned_clock += 1
        _state._owned[id(sink)] = _Entry(sink, pid, _state._owned_clock, strong=True)


_STAMP_REFUSAL = (
    "configure(sink=...) in a forked child that could not tell what it inherited: this child "
    "will not close that sink; configure sink_factory= so each process builds a sink of its own"
)
"""The detail of a last-resort child's first refused ``sink=`` (SPEC-081 FR-006)."""


_RELEASED_ROOT = (
    "sink has already been closed by the library, or is being closed; build a new sink, "
    "or pass sink_factory= to build one in each process"
)
"""The ``ValueError`` text for a ``sink=`` the record marks released (SPEC-112 FR-001)."""

_RELEASED_MEMBER = (
    "sink holds a sink the library has already closed, or is closing; build a new sink, "
    "or pass sink_factory= to build one in each process"
)
"""The ``ValueError`` text for a ``sink=`` whose graph holds a released sink (SPEC-112 FR-001)."""


def _refusal_graph(sink: object) -> list[object]:
    """Returns a handed sink and every sink the graph read beneath it finds, for FR-001's check.

    The read is :func:`_walk_beneath`, the one :func:`_installed_graph` makes and that SPEC-087's
    keep and SPEC-101's ordering use: what the library treats as held by a sink (SPEC-112 FR-001).
    It reaches every sink the stamp walk reaches and the members of a caller's wrapper with no
    package base class too, which the stamp walk stops at, so a released sink reachable through
    any object beneath a handed sink is found. It writes no stderr line: a trip or a raise keeps
    what it had found, because the line ``_installed_graph`` writes names a shared-sink risk, not
    a refusal. Every read is static and runs none of a sink's code.

    Args:
      sink: The sink ``configure(sink=…)`` was handed.

    Returns:
      The sink first, then each sink found beneath it.

    Raises:
      None.
    """
    found, _visits, _tripped, _exc = _walk_beneath([sink], ceiling=_MARKING_CEILING, read=_beneath)
    return [sink, *found]


def _released_at(found: Sequence[object], in_flight: set[int], pid: int) -> int | None:
    """FR-001's rule, its one home: the index of the first released sink; the caller holds the lock.

    A sink is **released** when this process's record shows a close it took for the sink: a close
    in flight (its ``id`` in the registry's in-flight half, read by the caller before taking the
    record lock, never under it), or an entry naming this process that is ``closed`` or has a
    release under way (``closing``, :func:`_begin_close`). An entry naming another process says
    nothing: a forked child judges only the closes it performed itself. Identity is read through
    :func:`_entry_for`, and an ``id`` in flight is that sink's, because a sink is alive while its
    close is in flight.

    Args:
      found: The sinks to judge, the handed root first.
      in_flight: The ids of the closes in flight, read before the record lock was taken.
      pid: This process's id.

    Returns:
      The index of the first released sink, ``0`` for the root, or ``None`` when none is.

    Raises:
      None.
    """
    for index, sink in enumerate(found):
        if id(sink) in in_flight:
            return index
        entry = _entry_for(sink)
        if entry is not None and entry.pid == pid and (entry.closed or entry.closing > 0):
            return index
    return None


def released(sink: object) -> bool:
    """Whether the record marks a sink released: closed by this process, or being closed by it.

    The in-flight half is read first, alone, then the record in one section of its lock, so the
    registry's leaf is never taken under the record lock (SPEC-112 FR-001).

    Args:
      sink: The sink asked about.

    Returns:
      Whether :func:`_released_at` finds it released.

    Raises:
      None.
    """
    in_flight = _state._closes.in_flight_ids()
    pid = os.getpid()
    with _state._owned_lock:
        return _released_at([sink], in_flight, pid) is not None


def refuse_released(sink: object, graph: list[object] | None = None) -> list[object]:
    """Refuses a ``sink=`` that is, or holds, a sink this process has closed or is closing.

    SPEC-112 FR-001, the validation-time check, made by ``configure()`` beside ``require_sink``
    and only outside a library lock section: a signal handler's or a finalizer's call is held, and
    re-runs ``configure()`` in full, this check with it, when it runs. Raised inside the section it
    interrupted, the refusal would leave a take section with a sink taken and not handed off. A
    sink that released its transport refuses every later event (invariant 7), so a hand-back lost
    every event written after it; the refusal is invariant 13's, widened by Andrew's ruling Q1 of
    2026-11-30, and it refuses a sink that keeps accepting after ``close()`` too. It reads the
    library's own record by ``id`` and identity and runs none of the sink's code. The graph read
    is :func:`_refusal_graph`; the in-flight half is read first, alone, then the record. The check
    :func:`stamp` makes where it writes covers a release that starts after this one. The graph is
    returned so ``configure()`` hands it to :func:`stamp`, which re-judges the record against it
    rather than reading the graph again under ``config._sink_lock``.

    Args:
      sink: The sink ``configure(sink=…)`` was handed.
      graph: The graph already read beneath it, or ``None`` to read it here.

    Returns:
      The graph judged, the sink first.

    Raises:
      ValueError: When the sink, or a sink its graph holds, is released.
    """
    if graph is None:
        graph = _refusal_graph(sink)
    in_flight = _state._closes.in_flight_ids()
    pid = os.getpid()
    with _state._owned_lock:
        index = _released_at(graph, in_flight, pid)
    if index is not None:
        raise ValueError(_RELEASED_ROOT if index == 0 else _RELEASED_MEMBER)
    return graph


def stamp(
    sink: object,
    *,
    built: bool = False,
    handed: bool = False,
    graph: list[object] | None = None,
) -> None:
    """Records that this process acquired a sink, and everything reachable from it (FR-001).

    Called at the one moment ownership is knowable — when the library is *handed* a sink, by
    ``configure(sink=…)`` or by ``_ensure_sink()`` building the lazy default — and never on
    ``_ensure_sink``'s fast-path return, which runs once per orphan event (AC-10).

    **Write-once per object.** A stamp naming another process is never overwritten, so a forked
    child cannot claim an inherited sink by configuring its way back to it, and the answer
    survives a second fork. Overwriting on every ``configure()`` satisfies every other criterion
    in FR-001 and fails AC-4. "Per object" is checked through :func:`_entry_for`, so an entry whose
    sink is dead, left on an ``id`` a new sink now occupies, is overwritten rather than kept
    (SPEC-081 FR-003). An entry this process already holds for the sink is made strong again and
    its epoch bumped, and on a stamp the library makes of a sink it built its ``closed`` is cleared
    too: a factory may return a sink it already built, and :func:`release` then leaves a close
    still running unclosed in the record.

    **A handed sink the record marks released is refused** (SPEC-112 FR-001). With ``handed`` —
    passed only by ``config._change_sink``, for a ``sink=`` root — the record is checked in the same
    section that would write it, before any write: the root and every sink :func:`_refusal_graph`
    finds are judged by :func:`_released_at`, the in-flight half having been read just before the
    section, never under it. A released one raises ``ValueError`` with nothing written, no epoch
    bumped. That covers a release that started after ``configure()``'s own check
    (:func:`refuse_released`). The gap it leaves is a hand-back racing the release itself: a
    stamp whose in-flight read precedes a take, and whose section precedes the release's
    :func:`_begin_close`, writes the entry, and the release that follows reads the new epoch,
    closes the sink just installed and marks it closed. That is a stop closing a live sink, which
    is what a stop does, and the next hand-back of it is refused.

    The walk runs **outside** the lock and only the record write takes it, so an arbitrary
    object graph is never traversed while holding a process-wide lock.

    **The root is recorded whether or not it reads as sink-shaped** (SPEC-079). Being handed it
    is what declares it a sink, and recording it runs none of its code: an ``id`` and a reference.
    The walk below it is static, so a sink whose members only a C type's own lookup can reach — a
    ``weakref.proxy``, a ``super(Sub, inst)``, a ``__getattr__`` proxy — does not read as
    sink-shaped there; left unrecorded, a forked child found it unrecorded with its walk
    succeeded and closed the parent's transport at its ``shutdown()``.

    **In a child that cannot tell what it inherited** (:attr:`Runtime._marking_failed`), every
    sink it finds that has no live entry is recorded ``_FOREIGN`` (SPEC-081 FR-006): such a sink
    may be one the walk missed rather than one this process made, and recording it as this
    process's would let the child close a parent's transport. The one exception is a root the
    library built itself — ``built=True``, passed only by ``config._ensure_sink``,
    ``config._change_sink`` for a ``sink_factory=`` wrapper, ``_FactorySink._checked`` and
    :func:`_adopt_factory_after_fork` — which is recorded as this process's, so the lazy default
    and a factory's sink are still closed. The first ``configure(sink=…)`` whose root is refused
    this way writes one ``pending`` line per process. Where the flag is clear, ``built`` changes
    nothing.

    Args:
      sink: The sink being installed, whose reachable graph is acquired with it.
      built: Whether the library constructed this root, which a last-resort child still owns.
      handed: Whether ``configure(sink=…)`` was handed this root, which is refused when released.
      graph: With ``handed``, the graph ``configure()`` already read beneath the root
        (:func:`refuse_released`), re-judged here against the record; ``None`` reads it here, as
        a held change does.

    Returns:
      None.

    Raises:
      ValueError: With ``handed``, when the sink or a sink its graph holds is released. No other
        fault raises: this runs inside ``configure()``, which must not fail an application's
        startup over a bookkeeping step; an unrecorded sink is a refused one, which leaks rather
        than closes.
    """
    reachable: list[object] = [sink]
    try:
        reachable.extend(_reachable_sinks(sink))
    except Exception as exc:
        _diag.absorbed("recording which sinks this process owns", exc, "they will not be closed")
    if graph is None:
        graph = _refusal_graph(sink) if handed else []
    in_flight = _state._closes.in_flight_ids() if handed else set()
    pid = os.getpid()
    refused = False
    released_at: int | None = None
    with _state._owned_lock:
        if handed:
            released_at = _released_at(graph, in_flight, pid)
        if released_at is None:
            failed = _state._marking_failed
            _state._owned_clock += 1
            epoch = _state._owned_clock
            for index, found in enumerate(reachable):
                entry = _entry_for(found)
                if entry is None:
                    own = not failed or (built and index == 0)
                    _state._owned[id(found)] = _Entry(
                        found, pid if own else _FOREIGN, epoch, strong=True
                    )
                    refused = refused or (index == 0 and not own)
                elif entry.pid == pid:
                    entry.strong = found
                    if not handed:
                        entry.closed = False
                    entry.captured = False
                    entry.epoch = epoch
            root = _entry_for(sink) if handed else None
            if root is not None and root.pid == pid:
                root.given = True
            if handed and not (_state._atexit_registered or _state._exit_closes_registered):
                atexit.register(_exit_closes)
                _state._exit_closes_registered = True
    if released_at is not None:
        raise ValueError(_RELEASED_ROOT if released_at == 0 else _RELEASED_MEMBER)
    if refused:
        announced, _state._stamp_refusal_announced = _state._stamp_refusal_announced, True
        if not announced:
            _diag.pending(_STAMP_REFUSAL)


def releasable(sink: object, *, owner: object = None) -> bool:
    """Whether this process may close a sink (FR-001).

    A recorded sink answers for itself: releasable exactly when the record names this process.
    That is the whole mechanism for the defect — in a child, an inherited sink's record does not
    name this process, so the child refuses the object it inherited. What it names instead
    differs: the parent's own stamp where ``configure()`` left one, and ``_FOREIGN`` where
    :func:`_walk_after_fork` wrote it, which is no real pid. The one sanctioned exception is
    :func:`reclaim`, which re-stamps a sink whose ``reacquire_after_fork()`` returned for *this*
    process — measured, such a sink reads releasable in the child while one without the hook
    reads refused beside it.

    **An *unrecorded* sink inherits the answer from whatever is releasing it**, and that is a
    correction to FR-001's flat "no record means refused". Every lifecycle path stamps: a sink
    reaches the worker or the orphan record only through ``config._ensure_sink()``, which the
    two acquisition points cover. So "no record" never occurs on a path the fork defect travels
    — it occurs when a **user** calls ``close()`` on a wrapper the library was never handed, and
    refusing there turns a documented public API into a silent no-op, which is the failure mode
    this whole arc exists to remove. ``FilteringSink(inner).close()`` must still close ``inner``.

    The wrapper is what makes the two distinguishable, so it is asked:

    - Neither recorded — a graph nothing in the record reaches. The caller owns it; honour the
      close.
    - The child recorded elsewhere — the inherited sink, or one :func:`_walk_after_fork` marked
      ``_FOREIGN``. Refused however it was reached, which is what closes the wrapper route
      (FR-002 AC-3).
    - The wrapper recorded, the child not — the sink added to a wrapper *after* ``configure()``
      walked it. Refused, per FR-001 AC-6: the library holds this graph, so a member it has no
      record of is one it must not assume is this process's. The consequence is a leak, recorded
      in §13.

    **"Unrecorded is the caller's" is only sound because a fork makes it false first.** In a
    child, :func:`_walk_after_fork` records every inherited sink **its walk reaches** that the
    parent did not record as ``_FOREIGN``, *before* any other handler runs — one the parent *did*
    record keeps that stamp and is refused on it. What the walk reached is therefore stamped or
    ``_FOREIGN``; what it missed stays unrecorded and is the §13 item 7 residual, not a case this
    closes — measured, a sink built before the fork behind a container that raises is unrecorded
    in the child, releasable, and closed. A walk that tripped :data:`_MARKING_CEILING` marks the
    sink-shaped objects on the child's heap instead (SPEC-081 FR-005). If the walk could not
    finish *at all*, or the heap scan failed, :attr:`Runtime._marking_failed` withdraws the
    assumption entirely and an unrecorded sink is refused.

    **An entry whose sink is dead answers for nothing** (SPEC-081 FR-003), for the sink and for
    its ``owner`` alike: an ``id`` is free for reuse once its object dies, and a new object of the
    same type lands on it almost every time (measured 99.93%), so a dead entry read as a record
    would refuse a fresh sink or lend it a dead sink's verdict. :func:`_entry_for` reads it as
    absent. A closed sink the caller still holds keeps its entry, weakly, so it answers exactly as
    before: recorded, and releasable again by the process that closed it.

    Identity is still re-checked against a strong reference rather than trusting the ``id``. While
    the reference stands an id collision is impossible, so this can only fail if that invariant
    breaks — and answering ``False`` there is the safe direction.

    Args:
      sink: The sink a caller is about to close.
      owner: The wrapper forwarding the close, when one is. ``None`` from the three lifecycle
        sites, which hold the sink directly.

    Returns:
      Whether this process may close it.

    Raises:
      None.
    """
    pid = os.getpid()
    with _state._owned_lock:
        at_id = _state._owned.get(id(sink))
        record = _entry_for(sink)
        owner_record = None if owner is None else _entry_for(owner)
    if at_id is not None and at_id.strong is not None and at_id.strong is not sink:
        return False
    if record is not None:
        return record.pid == pid
    return owner_record is None and not _state._marking_failed


def _entry_for(sink: object) -> _Entry | None:
    """Returns the record's live entry for this very object; the caller holds the record lock.

    The one reader of an entry (SPEC-081 FR-003). An entry whose sink has died, or whose sink is
    not this object, is read as absent: an ``id`` is free for reuse once its object dies, so such
    an entry describes some other object entirely. Every writer overwrites what this reads as
    absent, and ``_repin`` prunes it. Nothing here runs an object's code: a dictionary lookup by an
    ``int`` and a weak-reference dereference.

    Args:
      sink: The object asked about.

    Returns:
      The entry, or ``None`` when there is none, its sink is dead, or its sink is another object.

    Raises:
      None.
    """
    entry = _state._owned.get(id(sink))
    if entry is None or entry.referent() is not sink:
        return None
    return entry


def release(
    sink: Sink,
    *,
    detached: bool = False,
    owner: object = None,
    closing: _Close | None = None,
    keeping: _Keep | None = None,
) -> threading.Thread | None:
    """Closes a sink on the library's behalf — the one path by which it ever does (SPEC-042 FR-002).

    Eight sites closed a sink directly before this existed, and guarding only the three the
    lifecycle owns was measurably insufficient: a forked child that wraps an **inherited** sink in
    a ``MultiSink`` of its own reaches the inner sink through the wrapper, so the parent's
    structural sink was closed twice with all three lifecycle sites guarded. Routing every
    library closer through one function is what gives the ownership question one home.

    **The guard moves here; the error handling does not.** This propagates whatever ``close()``
    raises, because the callers do not agree today and must not be made to: four absorb, under
    three distinct ``_diag`` texts naming the site (SPEC-029), ``MultiSink`` also increments its
    ``failed`` counter, and ``FilteringSink``/``TransformSink``/``LogstashSink`` propagate under
    a documented ``Raises:``. Folding the ``try/except`` in here would drop absorbed close
    failures out of ``Health.sink.failed`` — a SPEC-026 regression — and falsify those three.

    **A sink this process did not acquire is skipped, not failed** (FR-001, FR-002). A forked
    child inherits the parent's sink object, and closing it sends a real protocol goodbye on a
    connection the parent is still using — measured, the parent's next write failed with
    ``ECONNRESET``. Refusing here is a **skip**: nothing is counted as lost, nothing is retried,
    and every caller's control flow is unchanged, so ``MultiSink.close`` still isolates and
    continues, ``shutdown()`` still returns, and a swap still installs its new sink. The sink is
    left **open**, which is the trade SPEC-027 FR-004 and SPEC-030 already made twice: a leaked
    resource in an exiting process beats a corrupt write.

    Only the *release* is refused. Every **drain** is untouched (FR-003), so a child still gets
    its own events out through the sink it inherited.

    **A performed close settles the record** (SPEC-081 FR-001), after the entry is discharged, so
    no lifecycle lock is held, and whether ``close()`` returned or
    raised: the sink's entry is marked ``closed`` — unless a stamp bumped the entry's epoch past
    the one read just before the close, which a ``configure(sink=…)`` hand-back no longer can,
    being refused once the release has begun (SPEC-112 FR-001) — and
    ``_repin`` runs, demoting what the library no longer holds, once per outermost release on the
    thread (:func:`_settle_close`). Neither raises, so neither can
    replace what ``close()`` raised. A refused release and a detached one perform no close here;
    the detached one's thread comes back through this inline path. **From its epoch read to its
    settle the release is marked under way** on the sink's entry (:func:`_begin_close`), before the
    close is registered in flight and until after it is discharged, so ``configure(sink=…)`` reads
    the sink as released at both ends and refuses it (SPEC-112 FR-001).

    **A forwarded release asks the decision's keep before it closes** (SPEC-087 FR-002). A
    decision — one :func:`_swap_sink` call, or one take in :func:`_close_owed` — passes its
    :class:`_Keep` as ``keeping``, carried to a detached close's thread by :func:`_start_closer`,
    and this holds it on :attr:`Runtime._releasing_here` beside the depth for the length of
    ``sink.close()``. A shipped wrapper's ``close()`` forwards ``release(member, owner=self)``,
    which reads that keep from the thread, so no wrapper's ``close()`` changes and one rule here
    covers every shipped wrapper, the ``sink_factory`` wrapper included. A forward whose sink the
    keep spares — kept by the graph a swap installs, lying beneath a sink still in the record, or
    already closed by the same decision — performs no close, registers none and returns as a
    refused release does; the wrapper's other members are still closed. The skip comes **after**
    :func:`releasable`, so a sink this process may not release is refused first, as before. A
    forward nested inside a forward inherits the keep of the release that encloses both, and a
    forward outside any release the library started finds none, so a caller closing a wrapper
    themselves still closes every member. A finalizer that the collector runs on a thread inside a
    library release inherits that release's keep too; every sink it would then skip is live or
    closed by another owner, so the skip is in the safe direction.

    **A release that performs no close discharges through** :meth:`_CloseRegistry.unclosed`
    (SPEC-119 FR-001): the refused branch, the spared forward and a detached release whose closer
    thread never starts. A withheld arm stands only while the marking take's close of its sink ran
    or is in flight, so one of these discharging that take's entry turns the arm ordinary, and the
    sink is closed by a later take. Measured before it: a ``GRACED`` take whose closer's
    ``start()`` failed left the sink open, neither owed nor in flight.

    **A member attached to the sink is closed after it** (SPEC-101). Once ``sink.close()`` has
    returned or raised, still inside this release's depth and before its entry is discharged,
    :func:`_release_after` closes on this thread the members the library attached to the sink
    as a caller's wrapper: those ordered behind it by the same take, always, and its persistent
    ones when a keep is active. A forward the keep spares attaches its sink to the caller's
    wrapper that should close it (:func:`_attach_skipped`). A take's release that performs no
    close, refused by :func:`releasable` or given no thread, releases the members ordered behind
    the sink on their own (:func:`_release_ordered_alone`), so each of their entries is
    discharged. An interrupt that reaches this release's own ``finally`` before
    :func:`_release_after` took the ordered members — one landing as it is entered, say — leaves
    them in the record, so that ``finally`` puts back whatever is still ordered behind the sink,
    each entry discharged, before it discharges the sink's own (:func:`_put_back_rest`). After a
    normal close nothing is left there, and the read costs one dictionary lookup.

    Args:
      sink: The sink to close.
      detached: Whether to close on a daemon thread rather than inline. Detached is for a sink
        the caller has stopped delivering to and must not block on (SPEC-030 FR-003).
      owner: The wrapper forwarding this close, when one is. The five shipped wrappers pass
        themselves; the lifecycle sites hold their sink directly and pass nothing. See
        :func:`releasable` for what the distinction decides.
      closing: The in-flight entry this close discharges, from :meth:`_CloseRegistry.take`, for
        a caller that took the sink before deciding who performs the close (SPEC-054 FR-003). It
        is discharged on **every** exit — a refused release and a closer thread that never
        started included, since either would otherwise leave an event nobody sets. ``None`` for a
        caller that did not take one, in which case one is registered here: ``GRACED`` before a
        detached thread starts, so the thread is attached to it and counted, and ``INLINE``
        around an inline close, which is how a wrapper's forwarded release reaches the registry.
      keeping: The deciding call's keep, passed by :func:`_swap_sink` and :func:`_close_owed`
        and by the closer threads they start; ``None`` for a forward, which reads the keep of the
        release it is inside, and for every other caller.

    Returns:
      The started closer thread for a detached release, or ``None`` — for a refused release, for
      a completed inline close, and when the platform would not give the process another thread.
      A caller needing to tell those apart consults :func:`releasable`, which it already has.

    Raises:
      Exception: Whatever an inline ``close()`` raised. A refused release raises nothing, and
        neither does a detached one: its thread body absorbs, since there is no caller left to
        hand it to. An ``Exception`` from a member closed after the sink is absorbed.
      BaseException: A ``KeyboardInterrupt`` or ``SystemExit`` from ``close()``, or from the close
        of a member closed after the sink, or released on its own after a refused take
        (SPEC-101 FR-003), once every ordered member not yet closed is put back.
    """
    if not releasable(sink, owner=owner):
        _state._closes.unclosed(sink, closing)
        if closing is not None:
            _release_ordered_alone(sink, keeping, detached=detached)
        return None
    active = keeping if keeping is not None else (_active_keep() if owner is not None else None)
    if owner is not None and active is not None:
        spared = active.spares(sink)
        if spared is not None:
            _state._closes.unclosed(sink, closing)
            _attach_skipped(active, sink, spared, owner)
            return None
    _state._closes.note_release(sink)
    if detached:
        entry = closing if closing is not None else _state._closes.register(sink, _Rule.GRACED)
        closer = _start_closer(sink, entry, keeping=active)
        if closer is None:
            _state._closes.unclosed(sink, entry)
            if closing is not None:
                _release_ordered_alone(sink, active, detached=True)
        return closer
    begun, epoch = _begin_close(sink)
    depth = _release_depth()
    registration = closing if closing is not None else _state._closes.register(sink, _Rule.INLINE)
    prior = _active_keep()
    try:
        _state._releasing_here.depth = depth + 1
        _state._releasing_here.keep = active
        try:
            sink.close()
        finally:
            _release_after(sink, active)
    finally:
        _state._releasing_here.depth = depth
        _state._releasing_here.keep = prior
        try:
            try:
                _put_back_rest(_state._closes.take_ordered(sink))
            finally:
                _state._closes.finish(sink, registration)
        finally:
            _settle_close(sink, begun, epoch, repin=depth == 0)
    return None


def _release_depth() -> int:
    """How many performed releases this thread is inside right now, for :func:`_settle_close`.

    Args:
      None.

    Returns:
      The depth, zero outside every one.

    Raises:
      None.
    """
    depth: int = getattr(_state._releasing_here, "depth", 0)
    return depth


def _begin_close(sink: object) -> tuple[_Entry | None, int | None]:
    """Reads a sink's epoch just before its close and marks the release under way, in one section.

    The mark is the entry's ``closing`` count (SPEC-112 FR-001), raised in the same section of the
    record lock as the epoch read and before :func:`release` registers the close in flight. So a
    stamp is ordered wholly before or wholly after it: a hand-back stamped after it finds the entry
    released and is refused, and one stamped before it bumped the epoch this read sees, so the
    release closes the sink just installed and marks it closed. Without the mark, a forwarded
    release read the epoch, then registered, and a hand-back checked between the two passed and
    bumped the epoch, so the settle never marked the sink: #2 again, in a race.

    An interrupt landing after this returns and before :func:`release`'s ``try`` leaves the count
    raised for good, so the sink is refused at a later hand-back though it was never closed. It is
    the same few-bytecode window in which the in-flight registration beside it leaks, and it fails
    in the refusing direction.

    Args:
      sink: The sink about to be closed.

    Returns:
      Its live entry and that entry's epoch, or ``(None, None)`` when it has no live entry.

    Raises:
      None.
    """
    with _state._owned_lock:
        entry = _entry_for(sink)
        if entry is None:
            return None, None
        entry.closing += 1
        return entry, entry.epoch


def _settle_close(sink: object, begun: _Entry | None, epoch: int | None, *, repin: bool) -> None:
    """Marks a sink this process closed as closed, then re-pins the record (SPEC-081 FR-001).

    The entry is marked only when it is still the live entry naming this process **at the epoch
    read before the close**. A stamp that bumped the epoch while the close ran has made the entry
    strong again, and marking it then would leave a sink the library holds again looking finished
    — so it is left as that stamp made it. Since SPEC-112 a ``configure(sink=…)`` hand-back is
    refused once :func:`_begin_close` has marked the release, so what the guard still covers is a
    stamp the library makes of a sink it built (a factory returning a sink it already built, which
    FR-001 does not refuse), and :func:`reclaim` in a forked child.

    **The mark of the release under way is dropped in the same section as ``closed`` is set**
    (SPEC-112 FR-001), on the entry :func:`_begin_close` raised it on, so a replaced entry never has
    another's count lowered. The close was discharged from the in-flight half just before this, so
    from the epoch read to here the entry reads as released throughout, at both ends.

    **Only the outermost performed release on a thread re-pins.** A wrapper's ``close()`` forwards
    a release for each of its children, and a re-pin walks the live graph, whose cost grows with
    what the live sink holds, so one re-pin per child multiplied a wrapper's close by its member
    count (``tests/test_ownership_record.py`` records the measurement). A release nested inside
    another's ``close()`` on the same thread therefore marks its sink and leaves the re-pin to the
    release that encloses it, which runs after every child has settled, so a library-driven
    wrapper close re-pins once. A wrapper the caller closes directly has no enclosing release, so
    each child's release re-pins, as before.

    Args:
      sink: The sink whose close has just ended, returned or raised.
      begun: The entry :func:`_begin_close` marked, or ``None`` when it found none.
      epoch: What :func:`_begin_close` read before the close.
      repin: Whether this release is the outermost on its thread, and so re-pins.

    Returns:
      None.

    Raises:
      None. ``_repin`` absorbs its own faults, so the exception ``close()`` raised is never
        replaced from here.
    """
    pid = os.getpid()
    with _state._owned_lock:
        entry = _entry_for(sink)
        if entry is not None and entry.pid == pid and entry.epoch == epoch:
            entry.closed = True
        if begun is not None and begun.closing > 0:
            begun.closing -= 1
    if repin:
        _repin()


def _repin() -> None:
    """Holds strongly what the library still holds, and weakly the rest (SPEC-081 FR-001).

    Run on every exit of :func:`_swap_sink` and at the end of every :func:`release` that performed
    a close and is not nested inside another on its thread (:func:`_settle_close`). It works out which sinks the library still holds — reachable by the stamp walk from a
    live delivery root (:func:`_delivering_sinks`), owed a close, or being closed — promotes this
    process's entries for them, demotes this process's other entries to weak after recording the
    sinks beneath them (``_capture``), and prunes every entry whose sink has died. Entries naming
    another process are never promoted or demoted: in a child those are what it inherited.

    **It never raises.** A fault is absorbed and announced once per process
    (:attr:`Runtime._repin_announced`): a swap must still install its sink, and a release must
    still raise what ``close()`` raised.

    Args:
      None.

    Returns:
      None.

    Raises:
      None.
    """
    try:
        _repin_record()
    except Exception as exc:
        announced, _state._repin_announced = _state._repin_announced, True
        if not announced:
            _diag.absorbed(
                "re-pinning the ownership record",
                exc,
                "sinks this process no longer holds may stay in memory until a later swap or close",
            )


def _repin_record() -> None:
    """The work of :func:`_repin`: three short sections under the record lock, the walks outside.

    1. The epoch is read under the lock, so an entry written at or before it is a whole write.
    2. With no lock held, the sinks the library still holds are worked out: the stamp walk from
       each of :func:`_delivering_sinks`, the owed record's snapshot (read unlocked, as
       :func:`_record_seeds` reads it) and the ids of the closes in flight. A take landing
       between those two reads can be missed by both; that is benign, because the closing
       thread holds the sink alive and its own release re-pins after the close.
    3. Under the lock, over a snapshot: a dead entry is pruned (no weak-reference callback does
       it, since a callback runs inside the collector on any thread); this process's entry for a
       held sink is made strong; this process's strong entry for any other sink, when its sink
       can be weakly referenced and its epoch is no later than the one read in step 1, is put on
       a local list that holds the sink. The epoch test here only saves a capture beneath a sink
       stamped while the walks ran; step 5's is the binding one.
    4. With no lock held, ``_capture`` records what lies beneath the sinks on that list.
    5. Under the lock, the captured sinks with no live entry are written weakly, naming this
       process — or ``_FOREIGN`` in a child that cannot tell what it inherited — and each listed
       entry is demoted only while its epoch is still no later than step 1's: a sink handed over
       again during the capture has had its entry made strong and its epoch bumped by that stamp,
       and demoting it would leave a sink the library holds again weakly recorded. The list goes out of scope only after that section,
       so the last strong reference to a demoted sink drops with no library lock held and any
       finalizer it runs meets none of them.

    A finalizer that re-enters here on a thread already inside a section (FR-003) runs the whole
    body re-entrantly, its capture included; the record lock is an ``RLock`` and each section
    iterates its own snapshot.

    Args:
      None.

    Returns:
      None.

    Raises:
      Exception: Whatever resolving the roots or reading the registry raises; :func:`_repin`
        absorbs it.
    """
    pid = os.getpid()
    with _state._owned_lock:
        start = _state._owned_clock
    pinned: set[int] = set()
    for root in _delivering_sinks():
        pinned.add(id(root))
        pinned.update(id(found) for found in _reachable_sinks(root))
    owed = list(_state._closes.owed.values())
    pinned.update(id(sink) for sink in owed)
    pinned.update(_state._closes.in_flight_ids())
    demoted: list[tuple[int, _Entry, object]] = []
    with _state._owned_lock:
        for key, entry in list(_state._owned.items()):
            referent = entry.referent()
            if referent is None:
                if _state._owned.get(key) is entry:
                    del _state._owned[key]
            elif entry.pid != pid:
                continue
            elif key in pinned:
                entry.strong = referent
            elif entry.strong is not None and entry.weak is not None and entry.epoch <= start:
                demoted.append((key, entry, referent))
    captured, _visits = _capture([sink for _key, _entry, sink in demoted])
    writer = _FOREIGN if _state._marking_failed else pid
    with _state._owned_lock:
        epoch = _state._owned_clock
        for sink in captured:
            if _entry_for(sink) is None:
                _state._owned[id(sink)] = _Entry(sink, writer, epoch, strong=False, captured=True)
        for key, entry, sink in demoted:
            if _state._owned.get(key) is entry and entry.epoch <= start and entry.strong is sink:
                entry.strong = None


def _delivering_sinks() -> list[object]:
    """Returns the sinks the library delivers to now: the roots of the re-pin's walk.

    The configured sink, the **live** worker's sink and the late worker's sink, each when it
    exists. Not :func:`_live_sinks`, which counts a retired worker's sink too — a retired worker's
    closed sink is no longer held — and not :func:`_live_roots`, the fork walk's seam.

    Args:
      None.

    Returns:
      The sinks, ``None`` dropped.

    Raises:
      Exception: Whatever resolving the config raises; :func:`_repin` absorbs it.
    """
    from log_foundry import config

    sinks: list[object] = [config._live_config().sink]
    worker = _state.live_worker()
    if worker is not None:
        sinks.append(worker.sink)
    late_worker = _state._late_worker
    if late_worker is not None:
        sinks.append(late_worker.sink)
    return [sink for sink in sinks if sink is not None]


_CAPTURE_SHORT = (
    "recording the sinks beneath a superseded sink stopped short; a forked child may close one "
    "of them if it configures that sink itself"
)
"""The detail of the capture's once-only line (SPEC-081 FR-002)."""


def _capture(demoted: list[object]) -> tuple[list[object], int]:
    """Records what lies beneath sinks about to be demoted, so a child can still refuse it (FR-002).

    A strong entry is what kept a superseded wrapper alive, and a forked child's marking reached
    the sink beneath it from there. Once the wrapper can be collected, that sink needs an entry of
    its own, so before ``_repin`` demotes an entry this walks beneath its sink and returns every
    sink-shaped object and every ``weakref`` proxy it meets, the demoted sinks themselves left
    out; ``_repin`` records those that have no live entry.

    **Its reach** is the stamp walk's, extended into third-party holders. A holder this package
    owns (``_fork._is_owned``, which a ``Sink`` subclass satisfies) is entered as the stamp walk
    enters it: its namespace and its declared child-sink slots, a container read one level and
    only candidates pushed — so a ``MemorySink``'s plain event dicts are skipped. A third-party
    holder is read as the marking reads one: its namespace and its own container members, and one
    level into each plain container there; every object found that is not a plain builtin is
    entered in turn. A plain container is never entered, so a sink two containers below a
    third-party holder is not reached (the record keeps that holder as a seed while it lives).
    Every read is static; no code of a sink runs.

    **Its bound** is :data:`_MARKING_CEILING` objects entered; a plain member read and skipped is
    not one. A trip or a raise stops it with what it had found, and is announced once per process
    (:attr:`Runtime._capture_announced`), a trip through ``_diag.pending`` and a raise through
    ``_diag.absorbed``. It takes no lock: it runs between ``_repin``'s sections.

    **The loop is** :func:`_walk_beneath`, **shared with the swap's read of the graph it
    installs** (SPEC-087 FR-001), so there is one walk beneath a sink rather than two. The bound
    and the per-holder reader are passed here explicitly, read from this module when the call is
    made, so a test that lowers :data:`_MARKING_CEILING` still trips this capture; a default bound
    when the function was defined would not see it. The announcement stays this function's own:
    :func:`_announce_capture` and its once-per-process flag belong to the demotion alone.

    Args:
      demoted: The sinks whose entries are about to go weak.

    Returns:
      The objects to record, and how many objects it entered.

    Raises:
      None.
    """
    found, visits, tripped, exc = _walk_beneath(demoted, ceiling=_MARKING_CEILING, read=_beneath)
    if exc is not None:
        _announce_capture(exc)
    elif tripped:
        _announce_capture(None)
    return found, visits


def _beneath(holder: object, found: list[object]) -> list[object]:
    """Returns what ``_capture`` enters next beneath one holder, recording its positional sinks.

    Args:
      holder: An object ``_capture`` has just entered.
      found: Where a package holder's declared child-sink slots are recorded, by position.

    Returns:
      The members to enter.

    Raises:
      Exception: Whatever reading a container raises; ``_capture`` announces it.
    """
    target = _fork._super_target(holder)
    if target is not None:
        return [target]
    if _fork._is_owned(holder):
        items = _fork._namespace_items(holder)
        positional = _positional_sinks(holder, items, _read_members)
        found.extend(positional)
        members: list[object] = list(positional)
        for _name, value in items:
            if _is_candidate(value):
                members.append(value)
            elif _fork._is_container(value):
                members.extend(child for child in _read_members(value) if _is_candidate(child))
        return members
    skip = _fork._skipped_names(holder)
    direct = [value for name, value in _fork._namespace_items(holder) if name not in skip]
    if _fork._is_container(holder):
        direct.extend(_read_members(holder))
    members = []
    for value in direct:
        if _may_be_a_sink(value):
            members.append(value)
        elif _fork._is_container(value):
            members.extend(child for child in _read_members(value) if _may_be_a_sink(child))
    return members


def _announce_capture(exc: Exception | None) -> None:
    """Writes the capture's line once per process: a trip as ``pending``, a raise as ``absorbed``.

    Args:
      exc: What the capture raised, or ``None`` for a trip of the ceiling.

    Returns:
      None.

    Raises:
      None.
    """
    announced, _state._capture_announced = _state._capture_announced, True
    if announced:
        return
    if exc is None:
        _diag.pending(_CAPTURE_SHORT)
    else:
        _diag.absorbed("recording the sinks beneath a superseded sink", exc, _CAPTURE_SHORT)


def _walk_beneath(
    roots: list[object],
    *,
    ceiling: int = _MARKING_CEILING,
    read: Callable[[object, list[object]], list[object]] = _beneath,
) -> tuple[list[object], int, bool, Exception | None]:
    """Walks beneath some sinks: ``_capture``'s loop, factored out so the swap reads with it too.

    The reach and the bound are :func:`_capture`'s, which documents them: a holder this package
    defines is entered through its declared child-sink slots and its sink-shaped attributes, any
    other holder through its namespace and its own members, a plain container one level, every
    read static, and at most ``ceiling`` objects entered. A sink-shaped object or a ``weakref``
    proxy met beneath the roots is found; the roots themselves are not, unless a holder's declared
    slot names one. It announces nothing: :func:`_capture` writes its own once-per-process line,
    and :func:`_installed_graph` writes the swap's line, each time.

    Args:
      roots: The sinks to walk beneath.
      ceiling: The most objects to enter before stopping as tripped.
      read: What to enter next beneath one holder, recording its positional sinks into the list
        it is given; :func:`_beneath` everywhere but a test that faults the read.

    Returns:
      What it found, how many objects it entered, whether it tripped ``ceiling``, and what
      ``read`` raised, or ``None``. A trip or a raise keeps what had been found.

    Raises:
      None.
    """
    roots_ids = {id(sink) for sink in roots}
    seen: set[int] = set()
    stack: list[object] = list(roots)
    found: list[object] = []
    visits = 0
    tripped = False
    try:
        while stack:
            holder = stack.pop()
            if id(holder) in seen or not _may_be_a_sink(holder) or _fork._is_module(holder):
                continue
            if visits >= ceiling:
                tripped = True
                break
            seen.add(id(holder))
            visits += 1
            if id(holder) not in roots_ids and (
                _fork._sink_shaped(holder) or _fork._is_weak_proxy(holder)
            ):
                found.append(holder)
            stack.extend(read(holder, found))
    except Exception as exc:
        return found, visits, tripped, exc
    return found, visits, tripped, None


_SHARED_RISK = "a sink it shares with another may be closed while still in use"
"""What a read of a sink graph that stopped short means, ending both of its lines (SPEC-087)."""


def _installed_graph(
    root: object,
    *,
    ceiling: int = _MARKING_CEILING,
    read: Callable[[object, list[object]], list[object]] = _beneath,
) -> dict[int, object]:
    """Returns a sink and every sink :func:`_walk_beneath` finds beneath it, by ``id`` (FR-001).

    The one read of a sink graph the swap and the closer make (SPEC-087): the graph a
    ``configure()`` installs, the graphs of the sinks a take leaves in the record (FR-002's
    *remaining*), and the graph of each owed sink the swap's stale take asks about (FR-003's
    guard). Membership is tested by identity, ``graph.get(id(s)) is s``, never by equality.

    **A read that trips its bound or raises keeps what it had found**, and the caller goes on.
    It writes one line each time, naming no sink change because three different callers make
    it: a trip through ``_diag.pending``, a raise through ``_diag.absorbed`` naming the
    exception's type only. What the read did not reach is then decided as it was before
    SPEC-087, which may close a shared sink while it is still in use, and the line says so.
    Nothing is stored to make the line once-only, so it adds no state; :func:`_announce_capture`
    and its flag stay the demotion's.

    Args:
      root: The sink whose graph is read.
      ceiling: The most objects to enter; a test passes a small one to trip the read.
      read: The per-holder reader; a test passes one that raises to fault the read.

    Returns:
      The root and every sink found beneath it, keyed by ``id``.

    Raises:
      None.
    """
    found, _visits, tripped, exc = _walk_beneath([root], ceiling=ceiling, read=read)
    if exc is not None:
        _diag.absorbed(
            "reading the sinks beneath a sink",
            exc,
            f"it stopped short; {_SHARED_RISK}",
        )
    elif tripped:
        _diag.pending(f"reading the sinks beneath a sink stopped short; {_SHARED_RISK}")
    graph: dict[int, object] = {id(root): root}
    graph.update((id(sink), sink) for sink in found)
    return graph


_KEPT = "kept"
"""A forward is skipped because the graph the deciding swap installs keeps its sink."""

_REMAINING = "remaining"
"""A forward is skipped because its sink lies beneath a sink the record still holds."""

_CLAIMED = "closed"
"""A forward is skipped because the same decision already closes its sink."""


class _Keep:
    """What one release of one decision must not close through a wrapper's forward (FR-002).

    A **decision** is one :func:`_swap_sink` call or one take in :func:`_close_owed`. Every
    release it starts carries a keep, and a shipped wrapper's forwarded release made inside it,
    on the thread performing the release and at any depth of wrapper, asks :meth:`spares` before
    it closes. Each part answers a measured double close or a close of a live sink:

    - **kept**: the graph a swap installs, read once before its first critical section. Without
      it the outgoing wrapper's forward closed the sink the new graph still delivers to.
    - **remaining**: the sinks the record still holds once the section that starts the release
      has made its takes; their graphs are read on the first forward that asks, with no lock
      held, and never if none asks. Without it a ``shutdown()`` that took one wrapper closed a
      member a retired drain thread was still inside through another.
    - **closed**: the sinks this decision closes, one map shared by every release it starts. A
      take records its sink with the token ``None`` before any of the decision's closes start; a
      forward claims its sink with a token of its own and goes ahead only if the claim it reads
      back is that token, so of two forwards that race, one closes. Without it two owed wrappers
      sharing a member, taken in one pass, closed that member twice, overlapping.

    It holds no lock, which is safe here and is the deliberate exception ``python.md`` §13 asks to
    be named. A claim is one ``dict.setdefault`` on a builtin ``dict``, which CPython performs
    atomically, so of two threads claiming one sink exactly one reads back its own token. A take
    writes the map under ``_state._lock``: the first section's before any of its closes starts,
    and the second section's ``previous`` after the first section's closers may already be
    running, which is safe because ``previous`` is the worker's current sink at the first section
    and so in that section's *remaining*, so none of those closers' forwards can claim it. Two
    threads that both read the remaining graphs compute the same map from static reads, unless a
    remaining holder changes between them — a ``_FactorySink`` that builds its sink in between,
    FR-004's unbuilt-factory shape — in which case the later read can see a member the earlier
    did not, and the map last assigned wins. It holds the sinks strongly only for as long as the
    decision's releases hold it.

    Attributes:
      kept: The installed graph by ``id``; empty for the closer's take.
      remaining: The sinks the record still held after the section's takes.
      closed: By ``id``, each sink this decision closes and the token of the claim on it.
      root: The sink the deciding swap installs, whose graph ``kept`` is; ``None`` for the
        closer's take (SPEC-101). A member the keep spares as kept moves to its closest caller's
        wrapper in that graph.
    """

    def __init__(
        self,
        kept: Mapping[int, object],
        remaining: Sequence[Sink],
        closed: dict[int, tuple[object, object]],
        root: Sink | None = None,
    ) -> None:
        """Builds a keep from its parts, reading no graph yet.

        Args:
          kept: The installed graph, or an empty map for the closer's take.
          remaining: The sinks the record still holds after the section's takes.
          closed: The decision's one map of the sinks it closes, shared across its sections.
          root: The sink the deciding swap installs, or ``None`` for the closer's take.

        Returns:
          None.

        Raises:
          None.
        """
        self.kept = kept
        self.remaining = remaining
        self.closed = closed
        self.root = root
        self._remaining_graph: dict[int, object] | None = None

    def took(self, sink: object) -> None:
        """Records a sink the decision took, before any of its closes starts.

        Its token is ``None``, which no forward holds, so a forward of a sink this decision takes
        is skipped and the take performs the one close.

        Args:
          sink: The sink the decision took to close.

        Returns:
          None.

        Raises:
          None.
        """
        self.closed[id(sink)] = (sink, None)

    def remaining_graph(self) -> dict[int, object]:
        """Returns the remaining sinks and every sink beneath them, read once, with no lock held.

        The remaining sinks themselves are in it: a sink still in the record is closed by its own
        take, so a forward of it is skipped as well.

        Args:
          None.

        Returns:
          The union of :func:`_installed_graph` over the remaining sinks, by ``id``.

        Raises:
          None.
        """
        graph = self._remaining_graph
        if graph is None:
            graph = {}
            for sink in self.remaining:
                graph.update(_installed_graph(sink))
            self._remaining_graph = graph
        return graph

    def spares(self, sink: object) -> str | None:
        """Why a forwarded release of *sink* is skipped, or ``None``, claiming the sink then.

        The reason is what :func:`_attach_skipped` acts on (SPEC-101): a sink the installed graph
        keeps moves to its closest caller's wrapper there, one beneath a remaining sink is
        attached to its closest caller's wrapper among those, and one this decision already
        claimed stays claimed.

        Args:
          sink: The sink a wrapper is forwarding a release of.

        Returns:
          ``"kept"``, ``"remaining"`` or ``"closed"`` when the forward performs no close, and
          ``None`` when it performs one, having claimed the sink for this decision.

        Raises:
          None.
        """
        if self.kept.get(id(sink)) is sink:
            return _KEPT
        if self.remaining and self.remaining_graph().get(id(sink)) is sink:
            return _REMAINING
        token = object()
        claim = self.closed.setdefault(id(sink), (sink, token))
        return None if claim[0] is sink and claim[1] is token else _CLAIMED


def _lies_beneath(
    stale: object,
    in_use: list[Sink],
    graphs: Mapping[int, tuple[object, Mapping[int, object]]],
) -> bool:
    """Whether the swap's stale take passes *stale* over, as beneath a sink in use (FR-003).

    A kept sink can come back into the record as a root after the swap that ceded it, by two
    routes: a straddling orphan log that read the configured sink before the swap and arms it
    after, and :func:`rearm_if_released`, which arms the sink an emit is about to write to when a
    stop-signal setter released it. Either leaves it a root while the drain thread is inside it
    through its holder. Taking it there
    closed it under that thread. So a stale sink lying in the graph of an owed sink something may
    be inside stays owed, as a held one does, and a later swap or ``shutdown()`` closes it. A sink
    in use whose graph was not read — armed after the read — makes every stale sink pass over,
    because what lies beneath it is unknown. A stale sink armed after the read is never asked
    about: since SPEC-119 FR-005 the stale take takes only the sinks in its pre-section snapshot.

    Args:
      stale: An owed sink the stale take would release.
      in_use: The owed sinks something may be inside: the worker's current sink, or one
        :meth:`Runtime.held`.
      graphs: Each owed sink's graph by ``id``, read before the section, with the sink it was
        read from.

    Returns:
      Whether the take passes it over.

    Raises:
      None.
    """
    for sink in in_use:
        entry = graphs.get(id(sink))
        if entry is None or entry[0] is not sink:
            return True
        if entry[1].get(id(stale)) is stale:
            return True
    return False


def _active_keep() -> _Keep | None:
    """The keep of the release this thread is performing right now, or ``None`` outside one.

    Args:
      None.

    Returns:
      The keep :func:`release` set for the length of its ``close()`` on this thread.

    Raises:
      None.
    """
    keep: _Keep | None = getattr(_state._releasing_here, "keep", None)
    return keep


_AFTER_HOLDER = "closing a sink after the wrapper that holds it"
"""The ``_diag`` phrase of a member close after its holder that raised (SPEC-101 FR-001)."""


def _ships_close(holder: object) -> bool:
    """Whether the holder's ``close``, read statically, is defined in this package (SPEC-101).

    A holder whose ``close`` is not the package's is a **caller's wrapper**: a subclass of a
    shipped wrapper that overrides ``close`` is one, and a subclass that inherits it is not. The
    class defining ``close`` is read statically by ``_fork._member_defined_here``, through
    ``sinks.base._class_member`` and ``_fork._defined_here``, so no descriptor, metaclass
    ``__hash__`` or ``__eq__`` and no ``__module__`` property runs, and this module imports
    nothing new. A class that cannot be read, or has no ``close`` of its own along its MRO, is not
    shown to be the package's, so it is read as a caller's wrapper, and its member is closed after
    it rather than left unclosed.

    Args:
      holder: A sink whose graph reaches another sink.

    Returns:
      Whether its ``close`` is defined in this package.

    Raises:
      None.
    """
    return _fork._member_defined_here(holder, "close")


def _caller_graphs(candidates: Iterable[object]) -> list[tuple[object, Mapping[int, object]]]:
    """Reads the graph of each caller's wrapper among *candidates*, with no lock held.

    Args:
      candidates: Sinks that may hold a member: a graph's sinks, or a keep's.

    Returns:
      Each candidate whose ``close`` is not the package's, with its graph.

    Raises:
      None.
    """
    return [(sink, _installed_graph(sink)) for sink in candidates if not _ships_close(sink)]


def _closest_caller_holder(
    sink: object, holders: Sequence[tuple[object, Mapping[int, object]]]
) -> object | None:
    """Returns the caller's wrapper closest above *sink*: the smallest graph that reaches it.

    Args:
      sink: The member.
      holders: Caller's wrappers with their graphs, from :func:`_caller_graphs`.

    Returns:
      The holder whose graph reaches the sink and is smallest, or ``None`` when none reaches it.

    Raises:
      None.
    """
    best: object | None = None
    size = 0
    for holder, graph in holders:
        if holder is sink or graph.get(id(sink)) is not sink:
            continue
        if best is None or len(graph) < size:
            best, size = holder, len(graph)
    return best


def _cede_holders(
    root: Sink, graph: Mapping[int, object]
) -> list[tuple[object, Mapping[int, object]]]:
    """Reads the caller's wrappers in an installed graph, with their graphs, before any section.

    SPEC-119 FR-004. Every cede the swap makes attaches its written member to the closest caller's
    wrapper above it in the installed graph, inside the cede's own critical section, so the graphs
    are read here, once, before the first section and with no lock held: a member armed after this
    read is attached all the same, which SPEC-101's attach at the swap's start could not do. A
    graph of the root alone has nothing beneath a wrapper, so it reads nothing. The root's own
    graph is the installed graph already read, and is reused rather than read again.

    Args:
      root: The sink the change installs.
      graph: Its installed graph, by ``id``.

    Returns:
      Each caller's wrapper in the graph with its graph, from :func:`_caller_graphs`.

    Raises:
      None.
    """
    if len(graph) <= 1:
        return []
    holders: list[tuple[object, Mapping[int, object]]] = []
    if not _ships_close(root):
        holders.append((root, graph))
    holders.extend(_caller_graphs(sink for sink in graph.values() if sink is not root))
    return holders


def _attach_written(
    root: Sink,
    graph: Mapping[int, object],
    holders: Sequence[tuple[object, Mapping[int, object]]],
) -> None:
    """Attaches every written sink in an installed graph to its closest caller's wrapper.

    SPEC-101 FR-001's attach, made at every ``configure(sink=…)`` before its first critical
    section, with no lock held but the registry's leaf for each read and write. A sink with no
    caller's wrapper above it is attached to nothing, because a shipped holder's forward closes
    it, and the root is above everything. Since SPEC-119 the caller's wrappers and their graphs
    are read once by :func:`_cede_holders`, for this attach and for every cede's
    (:func:`_attach_ceded`), whenever the installed graph holds anything beneath its root; a
    configure of a fresh sink still reads no extra graph.

    Args:
      root: The sink the change installs.
      graph: Its installed graph, by ``id``.
      holders: The caller's wrappers in that graph with their graphs, from :func:`_cede_holders`.

    Returns:
      None.

    Raises:
      None.
    """
    written = [
        sink for sink in graph.values() if sink is not root and _state._closes.was_written(sink)
    ]
    for sink in written:
        holder = _closest_caller_holder(sink, holders)
        if holder is not None:
            _state._closes.attach_member(cast("Sink", holder), cast("Sink", sink))


def _attach_ceded(
    ceded: Sequence[Sink], holders: Sequence[tuple[object, Mapping[int, object]]]
) -> None:
    """Attaches each ceded member the library wrote to its closest caller's wrapper (SPEC-119).

    FR-004: every cede the swap makes, ordinary or into a withheld arm, attaches each ceded sink
    that lies beneath a caller's wrapper in the installed graph to its closest one, where the
    written record shows this process wrote it (:meth:`_CloseRegistry.was_written`). Being owed is
    not enough: a forked child clears the written record and keeps the owed one, so an inherited
    owed sink is one this process never wrote. Called in the cede's own critical section; the
    graphs were read before the first section (:func:`_cede_holders`), the choice is pure, and
    :meth:`_CloseRegistry.attach_member` takes only the registry's leaf, the order every arm
    keeps. Without it a member armed after the swap's graph read was ceded unattached, and a
    caller's wrapper that does not close it left it written and never closed (§12 #38).

    Args:
      ceded: The sinks the section ceded, with every member a cede folded out of a withheld entry.
      holders: The caller's wrappers in the installed graph with their graphs.

    Returns:
      None.

    Raises:
      None.
    """
    for sink in ceded:
        if not _state._closes.was_written(sink):
            continue
        holder = _closest_caller_holder(sink, holders)
        if holder is not None:
            _state._closes.attach_member(cast("Sink", holder), sink)


def _attach_skipped(keep: _Keep, sink: object, reason: str, owner: object) -> None:
    """Attaches a member whose forwarded release the keep spared, by the reason it spared it.

    SPEC-101 FR-001. A member the graph the deciding swap installs keeps **moves**: it leaves
    the caller's wrapper that forwarded it, when that wrapper is one, for its closest caller's
    wrapper in the installed graph. A member beneath a sink the record still holds is attached to
    its closest caller's wrapper among those sinks, where a shipped holder's forward would have
    closed it but a caller's wrapper's close need not. A member the same decision already claimed
    stays claimed and is attached to nothing. Called with no lock held, from :func:`release`'s
    spared exit, which never runs under ``_state._lock``.

    Args:
      keep: The deciding call's keep.
      sink: The member it spared.
      reason: What :meth:`_Keep.spares` returned.
      owner: The wrapper whose forward or after-holder close released it.

    Returns:
      None.

    Raises:
      None.
    """
    if reason == _KEPT:
        _state._closes.detach_member(owner, sink)
        candidates: Iterable[object] = keep.kept.values() if keep.root is not None else ()
    elif reason == _REMAINING:
        candidates = keep.remaining_graph().values()
    else:
        return
    holder = _closest_caller_holder(sink, _caller_graphs(candidates))
    if holder is not None:
        _state._closes.attach_member(cast("Sink", holder), cast("Sink", sink))


def _order_after(
    taken: Sequence[Sink], graphs: Mapping[int, tuple[object, Mapping[int, object]]] | None
) -> dict[int, Sink]:
    """Picks, for each taken sink beneath a taken caller's wrapper, the wrapper it closes after.

    SPEC-101 FR-002. Among the taken caller's wrappers whose graph reaches the sink and that the
    sink's own graph does not reach, the closest is the one with the smallest graph. A holder whose
    ``close`` is the package's is never chosen: its forward already skips a member the decision
    took, and ordering behind it would only delay the member to its slowest close. Since graphs
    are read transitively, a sink never ends up ordered behind itself through a chain.

    :func:`_close_owed` passes ``None`` and the graphs are read here, with no lock held. The
    swap's stale take decides under ``_state._lock``, so it passes the graphs it read before its
    first section. Since SPEC-119 FR-005 that take takes only sinks in its pre-section snapshot of
    the record, and the read covers the members recorded with each withheld sink in it, which a
    settle takes in that sink's place, so every sink it orders has a pre-read graph; a sink armed
    after the read is left owed for a later call, which reads its graph. The fenced branch passes
    the same graphs for a settled sink's members.

    Args:
      taken: The sinks one take is about to close.
      graphs: Pre-read graphs by ``id``, each with the sink it was read from, or ``None`` to read.

    Returns:
      By the member's ``id``, the caller's wrapper it is closed after.

    Raises:
      None.
    """
    if len(taken) < 2:
        return {}
    holders = [sink for sink in taken if not _ships_close(sink)]
    if not holders:
        return {}
    read: dict[int, Mapping[int, object]] = {}
    for sink in taken:
        if graphs is None:
            read[id(sink)] = _installed_graph(sink)
            continue
        entry = graphs.get(id(sink))
        if entry is not None and entry[0] is sink:
            read[id(sink)] = entry[1]
    order: dict[int, Sink] = {}
    for sink in taken:
        own = read.get(id(sink))
        if own is None:
            continue
        best: Sink | None = None
        size = 0
        for holder in holders:
            graph = read.get(id(holder))
            if holder is sink or graph is None or graph.get(id(sink)) is not sink:
                continue
            if own.get(id(holder)) is holder:
                continue
            if best is None or len(graph) < size:
                best, size = holder, len(graph)
        if best is not None:
            order[id(sink)] = best
    return order


def _put_back_ordered(pairs: Sequence[tuple[Sink, _Close]]) -> None:
    """Puts back taken sinks and, transitively, every member ordered behind them.

    SPEC-101 FR-003. A holder put back keeps its persistent members; a member ordered behind it
    is put back with its taken entry, which :meth:`_CloseRegistry.put_back` discharges, and so is
    every member ordered behind that one in turn, until none remain. Each entry is discharged
    once, however many routes reach it. The caller holds ``_state._lock``, and the registry's leaf
    is taken and released once per step, never held across a put-back.

    Args:
      pairs: Taken sinks with their entries, none of them handed to a closer.

    Returns:
      None.

    Raises:
      None.
    """
    seen: set[int] = set()
    stack = list(pairs)
    while stack:
        sink, closing = stack.pop()
        if id(closing) in seen:
            continue
        seen.add(id(closing))
        _state._closes.put_back(sink, closing)
        stack.extend(_state._closes.take_ordered(sink))


def _put_back_rest(pairs: list[tuple[Sink, _Close]]) -> None:
    """Puts back the ordered members a caller took and did not hand to a release (SPEC-101).

    The list is emptied **before** the put-back, so of the two handlers that may reach one list
    for one interrupt — :func:`_release_ordered`'s and :func:`_release_after`'s — only the first
    puts anything back, and no entry is discharged twice. A second interrupt landing inside the
    put-back would leave the rest unreturned rather than discharge an entry twice, which is the
    safer of the two: a second discharge could set the event of a close another participant is
    still performing. ``_state._lock`` is taken only when something is left, and it is re-entrant,
    so a caller already holding it, the swap's stale take, takes nothing new.

    Args:
      pairs: The caller's list of taken ordered members not yet handed to a release.

    Returns:
      None.

    Raises:
      None.
    """
    rest = pairs[:]
    pairs.clear()
    if rest:
        with _state._lock:
            _put_back_ordered(rest)


def _release_ordered(
    pairs: list[tuple[Sink, _Close]], keep: _Keep | None, *, detached: bool
) -> None:
    """Releases ordered members in sequence, each with its taken entry (SPEC-101).

    An ``Exception`` from a member's close is absorbed with one ``_diag`` line, and the next is
    still closed. A ``BaseException`` reaches the caller, as an inline close's does (SPEC-025),
    once every member not yet released is put back with its entry discharged
    (:func:`_put_back_rest`), so it is owed when the call returns with no close of it in flight.

    **It consumes the caller's list**, each member leaving it as it is handed to its release, so
    the list holds exactly the members not yet handed off however the call leaves: an interrupt
    landing as this is entered, before its ``try`` opens, leaves the list whole for
    :func:`_release_after`'s own handler to put back. :func:`_release_ordered_alone` has no such
    handler, so that window stays open on its route.

    Args:
      pairs: The ordered members and their entries, emptied as each is released.
      keep: The deciding call's keep, handed on to each release.
      detached: Whether each member is released on a thread of its own.

    Returns:
      None.

    Raises:
      BaseException: A ``KeyboardInterrupt`` or ``SystemExit`` a member's close raised.
    """
    try:
        while pairs:
            member, closing = pairs.pop(0)
            try:
                release(member, detached=detached, closing=closing, keeping=keep)
            except Exception as exc:
                _diag.absorbed(_AFTER_HOLDER, exc, "it may still hold its resources")
    except BaseException:
        _put_back_rest(pairs)
        raise


def _release_ordered_alone(holder: Sink, keep: _Keep | None, *, detached: bool) -> None:
    """Releases the members ordered behind a holder whose take performed no close (SPEC-101).

    A take's release of a holder that :func:`releasable` refuses, or whose closer thread never
    started, closes nothing, so nothing closes after it. Its ordered members are released on their
    own here, in the same mode, so each entry is discharged: in a forked child each is refused in
    turn and closes nothing, and in a process out of threads each tries a thread of its own.

    Args:
      holder: The holder whose release performed no close.
      keep: The deciding call's keep.
      detached: Whether the holder's release was detached.

    Returns:
      None.

    Raises:
      BaseException: As :func:`_release_ordered` does.
    """
    pairs = _state._closes.take_ordered(holder)
    if pairs:
        _release_ordered(pairs, keep, detached=detached)


def _release_after(holder: Sink, keep: _Keep | None) -> None:
    """Closes the members attached to a holder, after its close returned or raised (SPEC-101).

    Called by :func:`release` on the thread that closed the holder, inside the release's depth,
    so each member's release is nested and the holder's re-pins once, and before the holder's
    entry is discharged. The members **ordered** behind the holder (FR-002) are closed first, each
    with its taken entry, and dropped. The **persistent** ones are closed only inside a decision,
    with its keep, and stay attached. A persistent member is skipped when the record owes it,
    since its own take closes it, or when a close of it is in flight; the one ``_state._lock``
    section that reads both is taken only when the holder has persistent members. Its release
    passes the holder as its owner, so it asks :func:`releasable` and the keep as a shipped
    wrapper's forward does: a member the keep spares is attached elsewhere
    (:func:`_attach_skipped`), and one a shipped forward of the same decision already closed stays
    claimed. The library does not ask whether the holder closed the member itself, because it
    cannot see that: a caller's wrapper that does gets a second close, in sequence.

    **An interrupt from the take of the ordered members to their release puts them back.** They
    leave the record at :meth:`_CloseRegistry.members_of` and are not handed off until
    :func:`_release_ordered`, and between the two sits the persistent read, whose
    ``_state._lock`` section an interrupt can land in whenever the holder is persistent and
    ordered at once — an unconfirmed swap into a caller's wrapper over the sink it displaced is
    exactly that. So one handler covers the take, the read and the hand-off, and puts back with
    its entry discharged every member still in the list (:func:`_put_back_rest`); measured before
    it, one interrupt there left the member owed by nobody and in flight forever, and every later
    ``shutdown()`` spent the whole grace waiting on it.

    Args:
      holder: The sink whose close has just returned or raised.
      keep: The release's keep, or ``None`` outside every decision.

    Returns:
      None.

    Raises:
      BaseException: A ``KeyboardInterrupt`` or ``SystemExit`` a member's close raised, after the
        ordered members not yet closed are put back. An ``Exception`` is absorbed.
    """
    ordered: list[tuple[Sink, _Close]] = []
    try:
        persistent = _state._closes.members_of(holder, ordered)
        if keep is None:
            persistent = []
        if not persistent and not ordered:
            return
        skip: set[int] = set()
        if persistent:
            with _state._lock:
                for member in persistent:
                    if _state._closes.owes(member) or _state._closes.in_flight(member):
                        skip.add(id(member))
        _release_ordered(ordered, keep, detached=False)
    except BaseException:
        _put_back_rest(ordered)
        raise
    for member in persistent:
        if id(member) in skip:
            continue
        try:
            release(member, owner=holder, keeping=keep)
        except Exception as exc:
            _diag.absorbed(_AFTER_HOLDER, exc, "it may still hold its resources")


def _pin_inherited() -> None:
    """Holds strongly every entry a forked child inherited whose sink is alive (SPEC-081 FR-004).

    Registered with ``_fork.register_pin`` and run **first** in the child's handler, before the
    roster replaces any lock and before anything else can drop a reference, so no sink the
    application stops referencing in the child is collected there and no finalizer sends a
    goodbye on the parent's transport: the second reason the record once held every sink strongly
    for life, kept for exactly what was alive at the fork. It takes no lock — the child is
    single-threaded until a handler starts a thread, and the record lock may still be a parent
    thread's — and reads a snapshot.

    Args:
      None.

    Returns:
      None.

    Raises:
      None.
    """
    for entry in list(_state._owned.values()):
        if entry.strong is None:
            entry.strong = entry.referent()


def _start_closer(
    sink: Sink, closing: _Close, *, keeping: _Keep | None = None
) -> threading.Thread | None:
    """Starts a daemon close of a sink no longer being delivered to (SPEC-030 FR-003).

    The thread is returned rather than joined, so a caller holding a lock can start under it and
    wait after releasing it — ``_swap_sink`` mutates its records under the process-wide
    ``_state._lock`` and must not hold that across a wait of the swap's whole budget (SPEC-033
    FR-002). Callers that hold no lock join it immediately and are equivalent to the single call
    this replaced.

    The thread is a **daemon**, and it is the shutdown's graced wait
    (:meth:`_CloseRegistry.wait_graced`) that makes that safe rather than merely available. A non-daemon thread was tried and is worse on its own: CPython joins
    non-daemon threads *before* running ``atexit``, so one hung close stops the exit drain from
    ever running and loses everything buffered in the **live** sink. A daemon alone is worse in
    the opposite case: a close that is slow but *succeeding* is killed at exit, losing whatever
    it was flushing.

    The started thread is attached to the close's entry, which is what the graced wait joins and
    ``health().closing_sinks`` counts, and to the entry of each member ordered behind the sink
    (SPEC-101), since the thread closes those after it.

    Args:
      sink: The sink that was swapped out.
      closing: The in-flight entry the thread discharges.
      keeping: The deciding call's keep, which the thread's release holds for its close.

    Returns:
      The started thread, or ``None`` when the platform would not give the process another one.

    Raises:
      None. ``Thread.start`` raises when the process is out of threads, and a swap that cannot
        spawn one must leave the sink open and say so rather than fall back to an inline close —
        the fallback would reintroduce the unbounded wait this exists to remove, in the one
        situation where the process is already under resource pressure.
    """
    closer = threading.Thread(
        target=_close_guarded,
        args=(sink, closing, keeping),
        name="log-foundry-sink-close",
        daemon=True,
    )
    try:
        closer.start()
    except Exception as exc:
        _diag.absorbed(
            "starting the thread that closes a swapped-out sink",
            exc,
            "it is left open and may still hold its resources",
        )
        return None
    _state._closes.attach(closing, closer, sink)
    return closer


def _close_guarded(sink: Sink, closing: _Close, keeping: _Keep | None = None) -> None:
    """Closes a swapped-out sink on its own thread, absorbing a failure.

    The guard is what makes the thread safe to leave unattended: an exception escaping here
    would reach CPython's thread bootstrap, which prints a full traceback carrying the
    exception's message — the user data arch §6 keeps out of anything the library says about
    itself. It goes back through :func:`release` rather than calling ``close()`` itself, so the
    thread body is one of the eight callers rather than a ninth close (SPEC-042 FR-002).

    The thread first attaches itself to its entry and to the entry of each member ordered behind
    the sink (:meth:`_CloseRegistry.attach`, SPEC-101), before its release can take those members:
    a holder whose ``close()`` returns at once has them taken before the starter's own attach
    runs, and a member's entry with no thread is neither counted by ``health().closing_sinks``
    nor waited on by the shutdown's graced wait in its own right.

    Args:
      sink: The sink to close.
      closing: The in-flight entry the close discharges.
      keeping: The deciding call's keep, handed on to :func:`release` (SPEC-087 FR-002).

    Returns:
      None.

    Raises:
      None.
    """
    _state._closes.attach(closing, threading.current_thread(), sink)
    try:
        release(sink, closing=closing, keeping=keeping)
    except Exception as exc:
        _diag.absorbed("closing a swapped-out sink", exc, "it may still hold its resources")


def closer_grace(deadline: float | None) -> float:
    """The one grace arithmetic: the smaller of the cap and what is left of the budget (FR-003).

    **The cap is the mechanism.** A wait on somebody else's close is the smaller of
    :data:`DEFAULT_CLOSER_GRACE` and what remains of the shutdown's own budget: capped so a stuck
    close cannot hold a process at exit for the whole shutdown budget, and carved from that budget
    so it cannot extend it either.

    Three copies of this stood in the tree before SPEC-054 FR-003 — ``worker._closer_grace``,
    ``_lifecycle._bystander_grace`` and an inline one inside ``join_closers`` — which is one
    arithmetic asked in three places about the same budget. Since SPEC-078 it is asked once per
    ``shutdown()`` call, by :meth:`_CloseRegistry._open_grace`, and every graced wait of that call
    ends at the instant it fixed.

    Args:
      deadline: The ``time.monotonic()`` instant the caller's budget expires, or ``None`` for an
        unbounded shutdown. ``None`` takes the cap rather than waiting indefinitely: an unbounded
        shutdown is a caller's choice about draining events, not a licence for a stuck close to
        hold the exit.

    Returns:
      Seconds to wait, never negative.

    Raises:
      None.
    """
    if deadline is None:
        return DEFAULT_CLOSER_GRACE
    return max(0.0, min(DEFAULT_CLOSER_GRACE, deadline - monotonic()))


def offer_stop_signal(sink: Sink, stop: threading.Event) -> None:
    """Gives a sink its own interruptible-wait signal, if it advertises somewhere to put one.

    The dependency stays one-way (SPEC-027 FR-002): ``sinks`` must not import ``worker``, so the
    holder of the event pushes rather than the sink pulling. It is probed with ``hasattr``, the
    same optional-protocol shape SPEC-026 uses for ``losses()`` — a sink without the attribute
    simply never gets one and backs off uninterruptibly, exactly as before.

    **The event is the sink's own, and** *stop* **is ignored** (SPEC-098 FR-001). It is found in
    :attr:`Runtime._signals`, created at the sink's first offer (:func:`_stable_signal`), and
    assigned once per installation: an offer of a sink already handed assigns nothing, and the
    sink is marked handed once a setter given that event has **returned**, so a setter that raises
    ``KeyboardInterrupt`` is offered again at the next delivery while one that raises an
    ``Exception``, absorbed here, is not. Two threads reaching a sink's first delivery at once may
    both assign, and assign the same object. The parameter stays so a caller's wrapper code and
    the factory wrapper's forward keep their shape; every event a stop sets is the sink's own.

    **Every offer is recorded on this thread for its length** (SPEC-083 FR-001): ``(id(sink),
    event)`` is pushed onto :attr:`Runtime._offering_here` before the probe and popped in a
    ``finally``, however the setter leaves, and a thread already inside an offer of the sink does
    not offer it again, so a setter that logs to its own sink never runs inside itself. A
    wrapper's setter that assigns an inner sink's directly runs inside this offer of the wrapper.
    A child forked from inside the setter inherits the entry, which is how its seed marks the sink
    handed (:func:`_seed_signals_after_fork`). The push and pop are a ``try``/``finally`` rather
    than a context manager, and they run no sink code.

    No library lock is held across the setter: :attr:`Runtime._owned_lock` is taken only to find
    or create the entry and to mark it, each released before the setter runs or after it returns.

    Args:
      sink: The sink to offer the signal to.
      stop: Ignored; the sink is handed its own event.

    Returns:
      None.

    Raises:
      BaseException: A ``KeyboardInterrupt`` or ``SystemExit`` from the sink's setter or its
        ``hasattr`` probe; only an ``Exception`` is absorbed. A sink whose
        ``log_foundry_stop_signal`` is a read-only property, or whose ``__setattr__`` objects,
        loses interruptibility rather than preventing the caller from proceeding.
    """
    event, handed = _stable_signal(sink)
    offers = _offers_here()
    if handed or any(key == id(sink) for key, _ in offers):
        return
    offers.append((id(sink), event))
    try:
        try:
            if hasattr(sink, "log_foundry_stop_signal"):
                sink.log_foundry_stop_signal = event
        except Exception as exc:
            _diag.absorbed(
                "handing the sink its stop signal", exc, "its backoff stays uninterruptible"
            )
        _signal_handed(sink, event)
    finally:
        offers.pop()


def _offers_here() -> list[tuple[int, threading.Event]]:
    """Returns this thread's record of the stop signals it is offering, innermost last.

    Args:
      None.

    Returns:
      The live list of ``(id(sink), event)`` pairs on :attr:`Runtime._offering_here`, created on
      first use.

    Raises:
      None.
    """
    local = _state._offering_here
    offers: list[tuple[int, threading.Event]] | None = getattr(local, "offers", None)
    if offers is None:
        offers = []
        local.offers = offers
    return offers


def _referent(ref: object) -> object | None:
    """Returns the sink a :attr:`Runtime._signals` entry names, or ``None`` once it was collected.

    The form is read off the type, never by calling ``ref``: a sink that cannot be weakly
    referenced is stored as itself, and a callable one would otherwise be called.

    Args:
      ref: The entry's first element, a ``weakref.ref`` or the sink itself.

    Returns:
      The sink, or ``None`` for a weak reference whose sink is gone.

    Raises:
      None.
    """
    return ref() if type(ref) is weakref.ref else ref


def _stable_signal(sink: object) -> tuple[threading.Event, bool]:
    """Returns the sink's one stop signal and whether it is handed, creating it the first time.

    Under :attr:`Runtime._owned_lock`, the leaf the process already takes last. A first entry
    prunes every entry whose sink was collected, so the table holds at most one dead entry
    since the last first entry, and creates the event **set** when a stop is running
    (:attr:`Runtime._stops_running`), so a sink first reached during a drain backs off on a set
    event, as a stop's set would have made it. The check and the add to
    :attr:`Runtime._signal_events` are one section, and a stop adds its token before its own
    section under this lock sets every event (:func:`_set_every_signal`): an event created before
    that section is set by it, and one created after it finds the token, so no event is made
    unset while a stop runs.

    **The event joins the set before the entry names it.** A ``KeyboardInterrupt`` between the two,
    a fork by another thread there, or a signal handler's ``shutdown()`` landing there (this lock
    is re-entrant) would otherwise leave an entry whose event no stop ever sets, handed to the
    sink at its next delivery (SPEC-098's second diff review, measured with an interrupt raised at
    the second statement). In this order an interrupted first offer leaves at most an event in the
    set that nothing names, which the set holds weakly and the next first offer replaces.

    Args:
      sink: The sink about to be offered its signal.

    Returns:
      Its event, and whether a setter given that event has returned since its last install.

    Raises:
      None.
    """
    key = id(sink)
    with _state._owned_lock:
        entry = _state._signals.get(key)
        if entry is not None and _referent(entry[0]) is sink:
            return entry[1], entry[2]
        for dead in [k for k, (ref, _, _) in _state._signals.items() if _referent(ref) is None]:
            del _state._signals[dead]
        event = _new_signal()
        try:
            ref: object = weakref.ref(sink)
        except TypeError:
            ref = sink
        _state._signal_events.add(event)
        _state._signals[key] = (ref, event, False)
        return event, False


def _new_signal() -> threading.Event:
    """Makes a sink's stop signal, set when a stop is running; the caller holds ``_owned_lock``.

    A function of its own so a test can park a first delivery between the creation of its event
    and the stop's entry while the lock is held (SPEC-098 FR-002).

    Args:
      None.

    Returns:
      A new event, already set when :attr:`Runtime._stops_running` is not empty.

    Raises:
      None.
    """
    event = threading.Event()
    if _state._stops_running:
        event.set()
    return event


def _signal_handed(sink: object, event: threading.Event) -> None:
    """Records that a setter given the sink's own event has returned (SPEC-098 FR-001).

    Marked only when the entry still holds *event*, so an entry a reused ``id`` replaced is never
    marked for another sink. The mark is made after the setter **returned**, never before it:
    marked first, a second thread's log reached the sink before it held any event (measured on
    the prototype, ``held=[False]`` on all three rows of
    ``test_another_thread_hands_the_signal_before_it_emits``).

    Args:
      sink: The sink whose setter returned.
      event: The event that setter was given.

    Returns:
      None.

    Raises:
      None.
    """
    with _state._owned_lock:
        entry = _state._signals.get(id(sink))
        if entry is not None and entry[1] is event:
            _state._signals[id(sink)] = (entry[0], event, True)


def _set_every_signal() -> None:
    """Sets every stop signal the library made; called inside a stop's entry section (FR-002).

    The caller holds ``_state._lock``, so the order is ``_lock`` then :attr:`Runtime._owned_lock`,
    the process's own. Only ``Event.set`` runs, on events the library made, so no sink code runs.

    Args:
      None.

    Returns:
      None.

    Raises:
      None.
    """
    with _state._owned_lock:
        for event in list(_state._signal_events):
            event.set()


def _no_stop_running() -> bool:
    """Whether no stop is running; asked inside the locked sections that clear or record signals.

    ~~asked by :func:`reinstall_signals` inside its locked section~~ — widened by SPEC-117 FR-003:
    :func:`record_factory_install` and :func:`reinstall_built_signals` ask it inside theirs too.
    A function of its own so a test can park the clear between this check and the clear itself,
    which is what tells "the check is inside the lock" apart from "the check is outside it"
    (SPEC-098 FR-002).

    Args:
      None.

    Returns:
      Whether :attr:`Runtime._stops_running` is empty.

    Raises:
      None.
    """
    return not _state._stops_running


def reinstall_signals(sink: object) -> int:
    """Clears the events of a sink a ``configure()`` installs again, and of its graph (FR-002).

    For the sink and every sink the stamp's graph walk (:func:`_reachable_sinks`) reaches from it
    that already has an entry, the event is cleared **in place** and the entry marked unhanded, so
    the next delivery offers that same object again. A sink the library never reached has no
    entry and is left alone. The graph is read outside every lock; a raise there is announced
    and the sink itself is still cleared.

    **What keeps it from racing a stop's set:** the check that no stop is running and the clear
    are one :attr:`Runtime._owned_lock` section. A stop adds its token to
    :attr:`Runtime._stops_running` before its own section under that lock sets every event, and
    discards it only when it returns, so a clear either finds the stop and clears nothing, or runs
    wholly before the stop's set, which sets the event again. SPEC-097's command gate does not
    carry this: a stop's wait for a change in flight is bounded, so the two can still overlap.

    Args:
      sink: The sink a ``configure()`` installs.

    Returns:
      How many entries were cleared.

    Raises:
      None.
    """
    graph: list[object] = [sink]
    try:
        graph.extend(_reachable_sinks(sink))
    except Exception as exc:
        _diag.absorbed(
            "reading the graph of the sink configure() installs again",
            exc,
            "only that sink's own stop signal is cleared",
        )
    cleared = 0
    seen: set[int] = set()
    with _state._owned_lock:
        if not _no_stop_running():
            return 0
        for member in graph:
            if id(member) in seen:
                continue
            seen.add(id(member))
            entry = _state._signals.get(id(member))
            if entry is None or _referent(entry[0]) is not member:
                continue
            entry[1].clear()
            _state._signals[id(member)] = (entry[0], entry[1], False)
            cleared += 1
    return cleared


class _FactoryRecord(Protocol):
    """The two fields of a ``sinks._factory._FactorySink`` the factory's clear reads and writes.

    A structural type rather than an import of that module, which ``_lifecycle`` stays off the
    import path of (SPEC-117 FR-003): :func:`_factory_record` narrows to it by the exact class.

    Attributes:
      _installed_at: The retirement count the installing ``configure()`` recorded, or ``None``.
      _signals_decided: Whether a hand already made the build's clear decision.
    """

    _installed_at: int | None
    _signals_decided: bool


def _factory_record(wrapper: object) -> _FactoryRecord | None:
    """Returns ``wrapper`` as a factory wrapper when it is exactly one, else ``None``.

    The class is read from ``sys.modules``, as :func:`_adopt_factory_after_fork` reads it: it is
    loaded whenever a factory was configured, and nothing here imports it. The test is the exact
    type, which runs no hook of the object's class.

    Args:
      wrapper: What the caller holds as the factory wrapper.

    Returns:
      ``wrapper``, typed as a :class:`_FactoryRecord`, or ``None`` for any other object or when
      the factory module is not loaded.

    Raises:
      None.
    """
    module = sys.modules.get(f"{_fork._PACKAGE}.sinks._factory")
    if module is None or not _fork._is_module(module):
        return None
    if type(wrapper) is not _fork._MODULE_DICT(module)["_FactorySink"]:
        return None
    return cast("_FactoryRecord", wrapper)


def retirement_count() -> int:
    """Returns how many stops have begun in this process, read without a lock.

    ``configure()`` reads it before its :func:`reinstall_signals` call and hands it to
    :func:`record_factory_install` (SPEC-117 FR-003). One attribute load of an ``int``, so an
    unlocked read is a whole count, never a torn one.

    Args:
      None.

    Returns:
      :attr:`Runtime.retirements`.

    Raises:
      None.
    """
    return _state.retirements


def record_factory_install(wrapper: object, seen: int) -> None:
    """Records on a factory wrapper the retirement count its ``configure()`` installed it at.

    SPEC-117 FR-003. ``configure()`` calls this right after its :func:`reinstall_signals`, only
    for a wrapper it built itself, passing ``seen``, the count it read **before** that call. In
    one :attr:`Runtime._owned_lock` section it reads :attr:`Runtime.retirements` **first**, then
    :func:`_no_stop_running`, and records the count only when it still equals ``seen`` and no stop
    is running, else ``None``, which never clears. **The order was the guarantee, and is kept.** A
    stop adds its token to :attr:`Runtime._stops_running` before it moves the count, in one
    ``_state._lock`` section, and these reads are not inside that lock: with the count read first,
    a stop entering between the two reads has added its token before the second, so it is seen
    running and ``None`` is recorded; read second without ``seen``, the count could be the stop's
    own beside a token-free first read, and the build after that stop would clear a sink the
    direct twin keeps set. Since ``seen`` is compared, such a stop also moves the count past
    ``seen`` and is caught either way, so the order is now one of two guards for that window
    rather than the only one; swapping the reads is an equivalent mutant. **The comparison with
    ``seen`` covers the window before this section** (SPEC-117's diff review, frame 2): a whole ``shutdown()`` run between ``configure()``'s clear and this record moves the
    count past ``seen``, and recording that moved count would let the build clear an event the
    stop set after the clear, where the direct twin keeps it set. So a stop anywhere from just
    before the clear to this record yields ``None``: a wrong answer can only keep an event set,
    never clear one. The record is made at the install rather than in the wrapper's constructor,
    which runs a few statements earlier, for the same reason (``_FactorySink.__init__``).

    Args:
      wrapper: The ``_FactorySink`` the ``configure()`` built; any other object is left alone.
      seen: :func:`retirement_count` as ``configure()`` read it before its clear.

    Returns:
      None.

    Raises:
      None.
    """
    record = _factory_record(wrapper)
    if record is None:
        return
    with _state._owned_lock:
        count = _state.retirements
        record._installed_at = count if count == seen and _no_stop_running() else None


def reinstall_built_signals(wrapper: object, built: object) -> int:
    """Clears in place the set events of the sink a factory built, when nothing stopped since.

    SPEC-117 FR-003, called by the wrapper's hand before its offer. A factory configured after a
    ``shutdown()`` may return a sink that stop set the event of; :func:`reinstall_signals` ran on
    the wrapper, whose graph could not reach a sink not yet built, and the offer finds it handed
    and assigns nothing, so its backoffs collapsed (``architecture.md`` §12). This is the clear
    that ``configure()`` would have made, made at the build.

    The built sink's graph is read outside every lock (:func:`_reachable_sinks`); a raise there is
    announced, and the built sink itself is still cleared. Then, in one
    :attr:`Runtime._owned_lock` section, the decision is made once per wrapper and recorded on it:
    the events are cleared only when the wrapper's ``_installed_at`` is not ``None``,
    :attr:`Runtime.retirements` still equals ``_installed_at`` **and** no stop is running. A stop
    entering between the reads is caught by its token or its moved count; one entering after them
    sets the events only after this section releases the lock. The count is read before the
    tokens, as :func:`record_factory_install` reads them, so a test parked in
    :func:`_no_stop_running` has both reads behind it, which is what tells a decision inside the
    lock from one made before it. The token check is not redundant with the count: a stop's token
    is added before its count moves, and ``atexit``'s close-only exit adds a token and moves no
    count at all. The count condition is the stop signal's
    decision: a wrapper installed before a ``shutdown()``, or while one ran, that first builds
    after it was not installed by a configure after the stop, and its event stays set.

    **The clear leaves each entry's handed mark as it is**, unlike :func:`reinstall_signals`, which
    also marks the entry unhanded so the sink's setter runs again. A handed sink's attribute
    already holds that same event, so clearing it in place is all a rebuilt sink needs, and the
    mark a forked child's seed set on a sink whose setter the forking thread was inside is kept,
    so ``offer_once`` never re-runs that setter in the child (SPEC-083 FR-004; the spec's
    adjudication). The one divergence from the direct twin: a sink that reset its own attribute
    after its first hand keeps that attribute through a factory rebuild.

    Args:
      wrapper: The ``_FactorySink`` handing ``built``; any other object clears nothing.
      built: The sink the factory built.

    Returns:
      How many entries' events were cleared; 0 when the events were kept, or when this wrapper's
      decision was already made.

    Raises:
      None.
    """
    record = _factory_record(wrapper)
    if record is None or record._signals_decided:
        return 0
    graph: list[object] = [built]
    try:
        graph.extend(_reachable_sinks(built))
    except Exception as exc:
        _diag.absorbed(
            "reading the graph of the sink a sink_factory built",
            exc,
            "only that sink's own stop signal is cleared",
        )
    cleared = 0
    seen: set[int] = set()
    with _state._owned_lock:
        if record._signals_decided:
            return 0
        record._signals_decided = True
        installed = record._installed_at
        if installed is None or _state.retirements != installed or not _no_stop_running():
            return 0
        for member in graph:
            if id(member) in seen:
                continue
            seen.add(id(member))
            entry = _state._signals.get(id(member))
            if entry is None or _referent(entry[0]) is not member:
                continue
            entry[1].clear()
            cleared += 1
    return cleared


def offer_once(sink: object) -> bool:
    """Hands a sink its own stop signal unless a setter given it already returned (FR-001).

    The one offer site on every delivery path. The check is lock-free — one ``dict.get`` and one
    identity test — so a sink already handed costs no acquisition, and only a first hand reaches
    :func:`offer_stop_signal`, which takes :attr:`Runtime._owned_lock` to find or create the
    entry. The lock-free read is :attr:`Runtime._signals`' documented exception.

    Args:
      sink: The sink about to be reached.

    Returns:
      Whether this call ran the offer, ``False`` for a sink already handed.

    Raises:
      BaseException: A ``KeyboardInterrupt`` or ``SystemExit`` from the sink's setter, which
        :func:`offer_stop_signal` does not absorb.
    """
    entry = _state._signals.get(id(sink))
    if entry is not None and entry[2]:
        ref = entry[0]
        if (ref() if type(ref) is weakref.ref else ref) is sink:
            return False
    offer_stop_signal(sink, _state._stop)  # type: ignore[arg-type]
    return True


def _seed_signals_after_fork(repair: _fork._Repair) -> None:
    """Keeps every stop signal in a forked child, re-initialised in place, before the walk (FR-003).

    Prunes the dead table entries, then re-initialises each live event in
    :attr:`Runtime._signal_events` with ``threading.Event._at_fork_reinit``, CPython's own after-fork
    method, which keeps the flag and replaces the condition a parent thread may have held at the
    fork, and enters it in the walk's memo as its own replacement, so the repair walk leaves every
    attribute that holds it pointing at that same object. It walks the event set, not the table:
    seeded by the table, an event a released wrapper had forwarded onto a member it no longer has
    an entry for was dropped, and in a child nothing set it (``orphanwrap.py``'s child rows read
    4.7 s). The set is rebuilt as a fresh ``WeakSet`` of its live members, so a child never
    inherits a parent's iteration guard. No setter runs: a sink keeps its event and its handed mark.

    **A sink the forking thread was being offered is marked handed.** The mark is made when a
    setter returns, and a child forked inside a sink's first setter call is inside that call for
    life when it leaves through ``os._exit``; another thread of the child offering the sink then
    ran the setter inside itself, which hangs a setter holding its own lock (SPEC-083 FR-004). The
    seed runs on the forking thread, so :func:`_offers_here` is exactly the offers in flight at
    the fork, read from that thread's stack, and each one's entry is marked if it still holds the
    event offered.

    Runs on the child's only thread, before the walk, with the roster's locks already replaced,
    so it takes none.

    Args:
      repair: The fork's shared repair state, whose memo the walk reads.

    Returns:
      None.

    Raises:
      None. :func:`_walk_after_fork` absorbs what it raises.
    """
    for key in [k for k, (ref, _, _) in _state._signals.items() if _referent(ref) is None]:
        del _state._signals[key]
    fresh: weakref.WeakSet[threading.Event] = weakref.WeakSet()
    for event in list(_state._signal_events):
        event._at_fork_reinit()  # type: ignore[attr-defined]
        repair.memo[id(event)] = event
        repair.keepalive.append(event)
        fresh.add(event)
    _state._signal_events = fresh
    for key, offered in _offers_here():
        entry = _state._signals.get(key)
        if entry is not None and entry[1] is offered:
            _state._signals[key] = (entry[0], offered, True)


def _get_worker() -> Worker:
    """Returns the process worker, creating it lazily from the configured sink (FR-006).

    The graceful drain is registered via ``atexit`` exactly once, on first creation, so a
    program that logs and exits immediately still flushes its buffered events. The
    double-checked lock makes concurrent first-flushes create exactly one worker.

    The two imports are function-local because ``config`` and ``worker`` both reach this module,
    and they sit **inside** the outer existence check rather than at the top of the function: at
    the top they run on every call, including the fast path this takes on every span close —
    measured 164-179 ns there against 22-24 ns here. Neither of *these two* runs under the lock,
    since both precede the ``with``; ``_ensure_sink()`` inside it may still cold-import a sink
    module, which is unchanged from before the move and is not what this placement is about.

    The fast path is ~11 ns slower than the bare global read it replaced, which is the cost of
    asking :meth:`Runtime.worker_exists` rather than reading a module attribute. Against an
    ~18.5 µs traced call that is 0.06%, and end-to-end timing is identical either side.

    **The orphan record is not discarded without deciding who closes it** (SPEC-044 FR-002).
    ``configure()`` writes ``_config.sink`` *before* it takes this lock, so a ``configure(sink=B)``
    blocked here leaves ``_ensure_sink()`` returning B while the record still names A — which has
    events and has never been closed. Clearing unconditionally lost A's close entirely, with
    ``incomplete_swaps`` at zero because every field of ``Health`` describes a worker and the
    worker was fine (natural rate 6/400). ~~Where the new worker did not adopt the recorded sink,
    this transition owns that close: latch it and release it detached.~~ — struck (SPEC-054
    FR-002). **The build arms its sink and releases nothing.** A sink this build did not adopt
    simply stays owed, and is released by the ``configure()`` that superseded it — a swap always
    follows the config write that made the build see a different sink — or at exit. That is a
    behaviour that disappeared, recorded here rather than left to be discovered.

    **A worker built while a ``shutdown()`` is running is registered for it** (SPEC-044 FR-001).
    ``_shutdown_worker`` raises a depth counter and reads the worker in one critical section, so a
    worker built after that read is registered here and drained by that same call rather than
    left running with nothing to stop it. ~~``sink_released`` covers the ordering where the
    orphan branch already closed this sink.~~ — struck (SPEC-054 FR-002): the flag is retired,
    because this build arms its sink and :func:`_close_owed`'s second pass closes it **after**
    that worker's drain. Where the worker registers before the first pass takes anything, that is
    the sink's only close; where it is built *during* the first pass's close, the sink is closed
    a second time, after the events that worker delivered into it — one close per write-epoch
    (SPEC-045 FR-002) rather than a double.
    The registration is gated on the counter, which is what keeps this off the **sequential**
    ``shutdown()`` → ``@trace`` path, where a fresh worker still delivers by the decision
    :func:`_worker_health` records. A worker built after a no-worker stop lowered the counter but
    before its final pass's take — the few bytecodes between the two — is registered nowhere,
    yet is stopped by that stop all the same: its build published its unset event as the current
    signal, so the take declines for it and the stop retires, sets and stops it
    (:func:`_take_declines`). The boundary of "a worker this stop retires" is therefore the
    stop's last take, not the end of the registration window; a worker built a moment earlier
    already got that outcome as the late worker. A build after the last take still delivers.

    **The worker sweeps open spans** (SPEC-091 FR-002): this build passes
    ``decorator._sweep_registered`` as ``sweep=``, the one caller that does, so the drain thread
    takes every open span's buffered events about once a flush interval. Since SPEC-091 the first
    caller is a span's open (``decorator._begin``), not its close; ~~it is a span closing, or a
    ``flush()`` sweeping one, that builds it~~.

    **The sink is handed its stop signal after the lock is released**, not by ``Worker.__init__``
    inside it: a setter is the sink's own code, and one that logs or calls ``configure()`` on
    this thread waited on the lock its own thread held. The hand is :func:`offer_once`, the
    sink's own event (SPEC-098), made only by the call that built; a sink already handed assigns
    nothing. Another thread reaching the sink before this offer lands offers it itself, on the
    orphan path, ``flush()`` or the drain thread's batch, so no sink is reached before it holds its
    event. A build during a stop's close of the sink hands the sink its own event, which that
    stop's entry set, so the close is not held by the hand; before SPEC-098 the build handed the
    worker's fresh unset event and declined into a mark the close's discharge paid.

    Args:
      None.

    Returns:
      The process-wide worker.

    Raises:
      Exception: Whatever constructing the sink or worker raises.
      BaseException: What the sink's setter raised that :func:`offer_stop_signal` does not absorb,
        during the build's hand.
    """
    worker = _state.worker_exists()
    if worker is None:
        from log_foundry.config import _ensure_sink
        from log_foundry.decorator import _sweep_registered
        from log_foundry.worker import Worker

        sink: Sink | None = None
        with _state._lock:
            worker = _state.worker_exists()
            if worker is None:
                _register_exit_handler()
                sink = _ensure_sink()
                worker = Worker(sink, offer_signal=False, sweep=_sweep_registered)
                _state._worker = worker
                if _state._shutdown_running > 0:
                    _state._late_worker = worker
                _state._closes.arm(sink)
                _state._move()
        if sink is not None:
            offer_once(sink)
    return worker


def _register_exit_handler() -> None:
    """Registers the one ``atexit`` handler that covers both delivery paths (SPEC-031 FR-006).

    One registration, not two, and one flag guarding it. :func:`_shutdown_worker` handles the
    worker path *and* the orphan path, so an orphan log arming this does not cost a later
    ``@trace`` its exit drain — which reusing a worker-only registration flag would. Two
    handlers would be worse still: ``atexit`` runs LIFO, so the second would close a sink the
    first had already closed. What is made once-only is the *close*, not the registration.

    **It binds** :func:`_exit_drain` (SPEC-112 FR-002), which runs :func:`_shutdown_worker` and then
    the exit's closes of handed sinks nothing wrote to. The flag is read and set, and the handler
    registered, in one section of the record lock, which ``stamp`` also takes to register the
    close-only handler (:func:`_exit_closes`) only while neither flag is set: so the close-only
    handler, where there is one, was registered first, and ``atexit``, last in first out, runs the
    drain before it. Callers hold ``_state._lock``, so the order is ``_lock`` then the record lock,
    the one the process already uses; the section is taken once per process, behind the unlocked
    check.

    Args:
      None.

    Returns:
      None.

    Raises:
      None.
    """
    if not _state._atexit_registered:
        with _state._owned_lock:
            if not _state._atexit_registered:
                atexit.register(_exit_drain)
                _state._atexit_registered = True


def _exit_drain() -> None:
    """What the drain handler binds: the exit's drain, then the handed sinks' closes (SPEC-112).

    :func:`_register_exit_handler` registers this at the five sites and under the flag the drain
    always had, so its place among a caller's ``atexit`` handlers is unchanged. It runs
    :func:`_shutdown_worker` with ``exiting``, which closes the handed sinks nothing wrote to after
    its own closes and inside its one closer grace (:func:`_close_handed`), then
    :func:`_exit_closes`, which does nothing once those closes have run and runs them if the drain
    returned early. A daemon thread of the caller's still inside ``shutdown()`` when the process
    exits does not make the drain merge into that stop: :func:`_merged_or_deferred` merges only a
    stop made on a running stop's own thread or on a ``log-foundry-`` thread, and the exiting
    thread is neither. The drain runs alongside that stop instead: it finds the owed record that
    stop already took, waits within its own closer grace for the close that stop has in flight,
    and then runs these closes itself (measured with a written sink whose close takes 1 s: one
    close, made by the daemon's stop). What keeps that sink, and every member its forward reaches,
    out of these closes is the record: the release marks each one's entry closing when it begins
    and closed when it ends (:func:`_begin_close`, :func:`_settle_close`), and the selection reads
    both marks, so a close that ended while the drain waited is no more forgotten than one still
    running.

    Args:
      None.

    Returns:
      None.

    Raises:
      BaseException: What :func:`_shutdown_worker` raises.
    """
    _shutdown_worker(exiting=True)
    _exit_closes()


def _exit_closes() -> None:
    """The close-only handler: the exit's closes of handed sinks nothing wrote to (SPEC-112 FR-002).

    ``configure(sink=…)`` registers this only while no library handler exists, in ``stamp``'s
    record section, which :func:`_register_exit_handler` also takes to register the drain, so the
    close-only handler is always registered before the drain handler and ``atexit`` runs it after.
    A process that never wrote anything has only this one. It takes the shape of the drain's
    closes from the default ``shutdown()`` budget: the configured sink inline, any other within one
    closer grace.

    **Its operation is published as a running stop** while the closes run, as the drain's is, with
    ``drained`` set since it takes nothing from the owed record: a ``shutdown()`` that a handed
    sink's own ``close()`` makes, on this thread or on a closer thread, then merges into it and
    returns at once rather than waiting out a closer grace on the close it is inside. The token is
    added and discarded lock-free, as every stop token is discarded.

    Args:
      None.

    Returns:
      None.

    Raises:
      BaseException: A ``KeyboardInterrupt`` or ``SystemExit`` from an inline ``close()``.
    """
    op = _Operation(_Op.STOP, DEFAULT_SHUTDOWN_TIMEOUT)
    op.drained = True
    _state._stops_running.add(op)
    try:
        if _close_handed(op):
            _state._closes.wait_graced(op, None)
    finally:
        _state._stops_running.discard(op)


_HANDED_CLOSE = "closing a sink configure() was given and nothing wrote to, at exit"
"""The ``_diag`` phrase of a fault in the exit's closes of handed sinks (SPEC-112 FR-002)."""

_HANDED_SHORT = (
    "closing the sinks configure() was given and nothing wrote to, at exit, stopped: reading what "
    "they hold passed its bound or failed, so none of them is closed"
)
"""The ``_diag`` line of an exit whose graph reads passed their one budget, or failed on a holder."""

_HANDED_HIDDEN = (
    "closing the sinks configure() was given and nothing wrote to, at exit, stopped: a sink of "
    "yours the library closes may reach them unseen, so none of them is closed"
)
"""The ``_diag`` line of an exit with a live holder outside the candidates that is the caller's own.

Such a holder is one the library writes to, has closed or will close, so its ``close()``, the
caller's code, runs or ran; a member it reaches through a closure, a bound method or a helper is
invisible to the read, and a candidate it closed that way would be closed a second time.
"""


def _close_handed(op: _Operation) -> bool:
    """Closes, once per process, each handed sink nothing wrote to, at exit (SPEC-112 FR-002).

    A sink is closed only once the library has armed it, so one handed to ``configure(sink=…)``
    and never written to was closed in some orders of calls and left open in others, and an
    unused ``FileSink`` kept its descriptor (Andrew's rulings Q2 and Q16 of 2026-11-30). At exit,
    after the drain's own closes, this closes the **candidates** :func:`_handed_selection` accepts.
    A candidate is a sink X for which all of these hold:

    1. X was passed as a ``sink=`` root (``_Entry.given``) before these closes ran; the lazy
       default and a ``sink_factory=`` wrapper are not;
    2. X is alive, so the record stays bounded;
    3. this process never armed X (:meth:`_CloseRegistry.was_written`);
    4. the record does not mark X released (:func:`_released_at`'s rule), and this process may
       release it (:func:`releasable`), so a forked child never closes a sink it inherited.

    **Condition 5 is one rule over the whole graph** (:func:`_handed_selection`), stated there.
    Its principle: the exit closes only the package's own sinks (Andrew's ruling of 2026-11-30),
    whose members are closed through the shipped forward under one keep, and a sink some live
    holder reaches is that holder's to close, so no forward this decision makes may reach one.

    **No sink's code runs in the selection**: a sink is tested by identity and ``is not None``
    alone, never by truth. **A fault about one candidate costs that candidate only**; a read that
    fails or passes the budget on any other holder fails closed, as the budget does: none of
    these sinks is closed, and one line says so.

    **The bound is the exit's** (invariant 3): the configured sink, if accepted, is closed inline
    first, as the live sink's close is, so a log a detached close makes meets it closed; then every
    other accepted sink is released detached, a ``GRACED`` entry the caller's graced wait collects
    and abandons at the call's one ``grace_end``. The selection's reads cost at most the budget;
    a shipped wrapper's forward made on a closer thread reads the keep's remaining graph there
    (``_Keep.remaining_graph``), outside it. **Once:** the latch is read and set in the first
    record section, so whichever library handler runs first performs these closes and the other
    does nothing. A sink handed after it, from a caller's ``atexit`` handler that runs later, or by
    a held ``configure(sink=…)`` that a signal handler made during the exit drain and that runs at
    the drain's end, is not closed.

    Args:
      op: The exit's ``STOP``, whose one closer grace bounds the detached closes.

    Returns:
      Whether these closes ran in this call: ``False`` once they have run before.

    Raises:
      BaseException: A ``KeyboardInterrupt`` or ``SystemExit`` from an inline ``close()``.
    """
    pid = os.getpid()
    with _state._owned_lock:
        if _state._handed_closes_ran:
            return False
        _state._handed_closes_ran = True
        snapshot = [
            (key, entry.referent(), entry.given, entry.closed, entry.closing)
            for key, entry in list(_state._owned.items())
            if entry.pid == pid
        ]
    try:
        chosen, keep = _handed_selection(snapshot)
    except Exception as exc:
        _diag.absorbed(_HANDED_CLOSE, exc, "none of them is closed")
        return True
    if chosen:
        _release_handed(chosen, keep)
    return True


class _GraphReads:
    """The selection's graph reads: one budget for the whole exit, each sink read at most once.

    Each read is :func:`_walk_beneath`, the swap's read, static and running none of a sink's code.
    The budget is :data:`_MARKING_CEILING` objects entered in all, read when the reads begin.

    Attributes:
      failed: Whether a read passed the budget, so the selection must fail closed.
    """

    def __init__(self) -> None:
        """Starts the budget at :data:`_MARKING_CEILING` with nothing read.

        Args:
          None.

        Returns:
          None.

        Raises:
          None.
        """
        self.budget = _MARKING_CEILING
        self.failed = False
        self._graphs: dict[int, tuple[object, dict[int, object] | None]] = {}

    def graph(self, sink: object) -> dict[int, object] | None:
        """Returns a sink's graph by ``id``, itself included, or ``None`` when its read failed.

        A read that raises, or returns an exception it absorbed, gives ``None`` for that sink; a
        read that passes the budget sets :attr:`failed` and gives ``None`` too. Each sink is read
        at most once.

        Args:
          sink: The sink whose graph is wanted.

        Returns:
          The graph, or ``None`` when the read failed or the budget ran out.

        Raises:
          None.
        """
        known = self._graphs.get(id(sink))
        if known is not None and known[0] is sink:
            return known[1]
        graph: dict[int, object] | None = None
        if not self.failed:
            try:
                found, visits, tripped, exc = _walk_beneath(
                    [sink], ceiling=self.budget, read=_beneath
                )
            except Exception as raised:
                _diag.absorbed(_HANDED_CLOSE, raised, "reading what that sink holds failed")
            else:
                self.budget -= visits
                if tripped:
                    self.failed = True
                elif exc is not None:
                    _diag.absorbed(_HANDED_CLOSE, exc, "reading what that sink holds failed")
                else:
                    graph = {id(sink): sink}
                    graph.update((id(member), member) for member in found)
        self._graphs[id(sink)] = (sink, graph)
        return graph


def _the_packages_own(sink: object) -> bool:
    """Whether the exit may close *sink* as the package's own (Andrew's ruling of 2026-11-30).

    It is when its ``close`` is the package's (:func:`_ships_close`: a shipped class, or a subclass
    that inherits ``close``), it is not a ``weakref.proxy``, its ``close`` calls no callable the
    caller handed it (:func:`_fork._close_runs_a_hook`, a ``CallbackSink`` with ``on_close``), and
    it holds no client, producer or connection the caller injected
    (:func:`_fork._holds_an_injected_client`), whose ``close`` or ``flush`` its own runs. The
    ruling stops the exit's closes there because a static read cannot see everything a caller's
    code reaches: a member held through a helper object, a nested container, a bound method, a
    closure or a proxy is invisible to it, and closing such a sink closed that member a second time.

    Args:
      sink: A sink in a candidate's graph, the candidate included.

    Returns:
      Whether it is the package's own, all of it read statically.

    Raises:
      Exception: What reading the instance's namespace raises, for the caller to absorb.
    """
    if _fork._is_weak_proxy(sink):
        return False
    return (
        _ships_close(sink)
        and not _fork._close_runs_a_hook(sink)
        and not _fork._holds_an_injected_client(sink)
    )


def _not_the_packages_own(sink: object) -> bool:
    """Whether *sink* is not the package's own, a read that fails counting as not (the latch).

    Args:
      sink: A sink being armed or released.

    Returns:
      Whether :func:`_the_packages_own` rejects it, or raised reading it.

    Raises:
      None.
    """
    try:
        return not _the_packages_own(sink)
    except Exception:
        return True


def _closed_by_its_guard(sink: object) -> bool:
    """Whether a shipped sink's closed guard already reads closing or closed, read statically.

    The eleven sinks that release a transport hold a :class:`~log_foundry.sinks._guard.ClosedGuard`
    at ``_guard`` (SPEC-076): ``FileSink``, ``RotatingFileSink``, ``SQLiteSink``, ``PostgresSink``,
    ``RabbitMQSink``, ``ClickHouseSink``, ``EventHubsSink``, ``KafkaSink``, ``MongoDBSink``,
    ``RedisSink`` and the socket transport ``SyslogSink`` and ``LogstashSink`` hold, which this
    reads one level down. A guard past ``OPEN`` means the caller closed the sink itself, so the
    exit skips it rather than close it again. Read from instance namespaces only, so no attribute
    dispatch and none of the sink's code runs; the state is read without the guard's lock, a stale
    read that at worst closes a sink whose own close is racing the exit. A sink with no guard — a
    ``MemorySink``, ``StdoutSink``, ``NullSink``, ``CallbackSink``, ``LoggingSink``, ``NATSSink``,
    the HTTP and cloud sinks and every wrapper — gives nothing to read, which the exceptions to
    invariant 5 record.

    Args:
      sink: A candidate.

    Returns:
      Whether a guard it holds, or its transport holds, is no longer ``OPEN``.

    Raises:
      Exception: What reading a namespace raises, for the caller to absorb.
    """
    from log_foundry.sinks import _guard, _socket

    for _name, value in _fork._namespace_items(sink):
        guards: list[object] = []
        if type(value) is _guard.ClosedGuard:
            guards.append(value)
        elif type(value) is _socket.SocketTransport:
            guards.extend(
                inner
                for _inner_name, inner in _fork._namespace_items(value)
                if type(inner) is _guard.ClosedGuard
            )
        for guard in guards:
            for field, state in _fork._namespace_items(guard):
                if field == "_state" and state is not _guard._State.OPEN:
                    return True
    return False


def _handed_selection(
    snapshot: list[tuple[int, object | None, bool, bool, int]],
) -> tuple[list[Sink], _Keep | None]:
    """Chooses :func:`_close_handed`'s sinks from its snapshot of the record (condition 5).

    **Only the package's own** (Andrew's ruling of 2026-11-30): a candidate is closed only when
    every sink its graph read finds, itself included, is :func:`_the_packages_own`, and the read
    neither passed its bound nor raised. A candidate of a caller's own class, or over one, or over
    a proxy, is not closed, as in 1.3.1: it is the caller's to close. Its graph joins U, since it
    is a live holder the exit leaves alone.

    **The reach that is not this decision's**, U: every sink the record marks released, every
    sink owed, every close in flight (one that ended while the drain waited is marked closed in
    the record), and everything the graph of a live holder outside the qualifying candidates
    reaches —
    the configured sink, a worker's, an owed or in-flight sink the record holds, a handed sink the
    library armed or released, a candidate that is not the package's own — itself included. **A
    holder outside the candidates whose graph is not all the package's own fails the exit
    closed**: the library writes to, has closed or will close it, so its ``close()``, the caller's
    code, runs, and what it reaches through a closure, a bound method or a helper object no read
    can see (a written caller's sink whose ``close`` called ``x.close`` through a closure had ``x``
    closed again at exit). Since such a sink may have run its ``close()`` and been collected long
    before the exit, the registry's ``foreign`` latch, set when the library first began closing
    one, fails the exit closed too. **A candidate whose closed guard reads closed is skipped**
    (:func:`_closed_by_its_guard`): the caller closed it. A qualifying candidate in U is its
    holder's to close. Every other qualifying candidate is closed,
    each by its own take under one keep seeded with U as already claimed: a shipped wrapper's
    forward skips a sink another owner holds, and skips a candidate this decision takes, which its
    own take closes; a member two of them share is closed once, by whichever forward claims it
    first. No candidate is left to a holder's forward, since a package sink that holds another
    through anything but a declared slot never forwards to it.

    A read that fails costs its candidate only; one that fails on any other holder, or passes the
    budget, fails closed, so nothing is chosen. Every sink is tested by identity and ``is not
    None`` alone, never by truth.

    Args:
      snapshot: This process's live entries: their key, sink, ``given``, ``closed``, ``closing``.

    Returns:
      The sinks to close, and the one keep their closes share, or ``None`` when none is chosen.

    Raises:
      Exception: What reading the configuration or the registry raises, for the caller to absorb.
    """
    in_flight = _state._closes.in_flight_ids()
    alive = {key: sink for key, sink, _given, _closed, _closing in snapshot if sink is not None}
    released = [
        sink
        for key, sink, _given, closed, closing in snapshot
        if sink is not None and (closed or closing > 0 or key in in_flight)
    ]
    handed = [
        sink for _key, sink, given, _closed, _closing in snapshot if given and sink is not None
    ]
    reach: dict[int, object] = {id(sink): sink for sink in released}
    candidates: dict[int, object] = {}
    for sink in handed:
        if reach.get(id(sink)) is sink:
            continue
        try:
            if _state._closes.was_written(sink) or not releasable(sink):
                continue
            if _closed_by_its_guard(sink):
                continue
        except Exception as exc:
            _diag.absorbed(_HANDED_CLOSE, exc, "that sink is not closed")
            continue
        candidates[id(sink)] = sink
    if not candidates:
        return [], None
    if _state._closes.foreign:
        _diag.pending(_HANDED_HIDDEN)
        return [], None
    owed_map = dict(_state._closes.owed)
    outside: dict[int, object] = {}
    for holder in [
        *_live_sinks(),
        *owed_map.values(),
        *(alive[key] for key in in_flight if key in alive),
        *handed,
    ]:
        if candidates.get(id(holder)) is not holder:
            outside.setdefault(id(holder), holder)
    reads = _GraphReads()
    for holder in outside.values():
        graph = reads.graph(holder)
        if graph is None:
            _diag.pending(_HANDED_SHORT)
            return [], None
        if not all(_the_packages_own(member) for member in graph.values()):
            _diag.pending(_HANDED_HIDDEN)
            return [], None
        reach.update(graph)
    reach.update(owed_map)
    own: dict[int, dict[int, object]] = {}
    for key, sink in candidates.items():
        graph = reads.graph(sink)
        if reads.failed:
            _diag.pending(_HANDED_SHORT)
            return [], None
        if graph is None:
            continue
        try:
            packages = all(_the_packages_own(member) for member in graph.values())
        except Exception as exc:
            _diag.absorbed(_HANDED_CLOSE, exc, "reading what that sink holds failed")
            packages = False
        if packages:
            own[key] = graph
        else:
            reach.update(graph)
    chosen = [cast("Sink", candidates[key]) for key in own if reach.get(key) is not candidates[key]]
    if not chosen:
        return [], None
    claimed: dict[int, tuple[object, object]] = {
        key: (member, None) for key, member in reach.items()
    }
    keep = _Keep({}, list(owed_map.values()), claimed)
    for sink in chosen:
        keep.took(sink)
    return chosen, keep


def _release_handed(chosen: list[Sink], keep: _Keep | None) -> None:
    """Closes :func:`_close_handed`'s accepted sinks: the configured one inline, then the others.

    The configured sink is closed first, on this thread, so a log that a detached close then makes
    meets it closed and is refused, counted and announced (Andrew's ruling Q15), rather than
    landing in it while it closes.

    Args:
      chosen: The sinks the selection accepted.
      keep: The keep their closes share.

    Returns:
      None.

    Raises:
      BaseException: A ``KeyboardInterrupt`` or ``SystemExit`` from an inline ``close()``.
    """
    try:
        configured: object = _live_config_sink()
    except Exception as exc:
        _diag.absorbed(_HANDED_CLOSE, exc, "the configured sink is closed detached")
        configured = None
    for sink in chosen:
        if sink is not configured:
            continue
        try:
            release(sink, keeping=keep)
        except Exception as exc:
            _diag.absorbed(_HANDED_CLOSE, exc, "it may still hold its resources")
    for sink in chosen:
        if sink is configured:
            continue
        try:
            release(sink, detached=True, keeping=keep)
        except Exception as exc:
            _diag.absorbed(_HANDED_CLOSE, exc, "it may still hold its resources")


def _enter_orphan(sink: Sink) -> _Mark:
    """Marks *sink* as inside a call on this thread, with no lock (SPEC-116 FR-001).

    ``api._log``'s orphan branch calls it after ``_ensure_sink()`` and before
    :func:`_note_orphan_emit`, so the mark is written **before** the owed check, which is the order
    a closer's take relies on (FR-002): either the take's second read of the marks sees this one and
    puts the sink back, or this call's owed check follows the take's withdrawal, misses, and arms
    the sink again, so this call's write is owed a second close after it (invariant 5), though it
    may overlap the close the take handed off (the SPEC-030/045 race). :func:`_flush_live_sink`
    calls it around each sink flush it makes on the caller's thread. The caller clears it with
    :func:`_leave_orphan` in a ``finally``.

    The thread's tuple is replaced whole by one store, so a reader on another thread sees the old
    tuple or the new one, never a partial one, and a nested call on the same thread (a sink whose
    ``emit`` logs outside a span) appends a mark of its own.

    **A leaked mark, excluded.** An asynchronous exception, a ``KeyboardInterrupt`` from a signal
    handler say, landing between this store and the caller's ``try`` leaves the mark for good. A
    later ``shutdown()`` on the thread that leaked it passes the sink over as its own and leaves it
    owed; one on any other thread waits out its closer grace for it and leaves it owed. The exit
    closes the sink: at once for a mark leaked on the exit's own thread, the main thread, where
    signals are delivered and whose every frame has unwound by then, so the exit ignores marks on
    its own thread; after its grace for a mark leaked on another thread. The window is the few
    bytecodes between the store and the ``try``, with no call in it, and it is excluded rather
    than closed, as :func:`_shutdown_worker`'s docstring excludes its own.

    Args:
      sink: The sink this call is about to deliver to or flush.

    Returns:
      The mark, which the caller hands to :func:`_leave_orphan`.

    Raises:
      None.
    """
    mark = _Mark(sink)
    ident = threading.get_ident()
    _state._inside[ident] = (*_state._inside.get(ident, ()), mark)
    return mark


def _leave_orphan(mark: _Mark) -> None:
    """Clears a mark :func:`_enter_orphan` made, then wakes every waiting stop (SPEC-116 FR-001).

    The tuple is written first, then the waiter table is read with no lock: a stop registers its
    queue before it re-reads the marks (:func:`_wait_for_marks`), so either this read finds it and
    the wake reaches it, or its re-read finds the mark already gone. A missing key or a missing
    entry returns quietly, since a forked child's handler or the suite's per-test reset may have
    cleared it. The innermost mark is sliced off, which is the common case and cheaper than
    rebuilding the tuple; a mark that is not innermost is filtered out.

    **The wake is** ``SimpleQueue.put`` **, which is reentrant**: the standard library documents
    that a ``put`` interrupted by another ``put`` on the same thread neither deadlocks nor
    corrupts the queue. A ``threading.Event.set`` takes a non-reentrant ``Condition(Lock())``, so a
    signal handler or finalizer logging outside a span while it held that lock would re-enter
    here, call ``set`` on the same event and hang. No wake is made while no stop waits, so the
    accept path takes no lock and makes no call beyond the store (SPEC-098 FR-001's criterion).

    **A leaked mark, excluded.** An asynchronous exception landing between this read of the tuple
    and the store that clears it leaves the mark for good, with :func:`_enter_orphan`'s cost: a
    later ``shutdown()`` on the leaking thread leaves the sink owed at once, one on any other
    waits out its grace for the mark and leaves it owed, and the exit closes it, at once for a
    mark on its own thread and after its grace for one on another. The window has no call in it and is excluded rather than closed.

    Args:
      mark: The mark this thread's call made.

    Returns:
      None.

    Raises:
      None.
    """
    ident = threading.get_ident()
    marks = _state._inside.get(ident)
    if not marks:
        return
    if marks[-1] is mark:
        rest = marks[:-1]
    elif any(other is mark for other in marks):
        rest = tuple(other for other in marks if other is not mark)
    else:
        return
    if rest:
        _state._inside[ident] = rest
    else:
        _state._inside.pop(ident, None)
    waiters = _state._mark_waiters
    if waiters:
        for waiter in tuple(waiters.values()):
            waiter.put(None)


def _note_orphan_emit(sink: Sink) -> None:
    """Records which sink a level call with no span reached (SPEC-031 FR-006, SPEC-033 FR-001).

    This arms the exit-time close, and it is deliberately keyed on an event having *landed*
    rather than on a sink existing: ``configure()`` runs ``_ensure_sink()`` unconditionally, so a
    bare ``configure(service=…)`` has already built a ``StdoutSink``, and keying on that would
    close a sink nothing was ever written to. (A sink handed as ``sink=`` and never written to is
    closed at exit all the same, by the exit's own closes, not by this arm: SPEC-112 FR-002.)

    It records the sink **object**, not a flag. ``configure()`` assigns ``_config.sink`` before
    it calls the swap, so by the time anything could close the previous sink the config no longer
    names it — a boolean cannot say which one is owed. A sink written to after its close is
    armed again, and closed again (SPEC-045, invariant 5).

    **The owed check reads "owed and not withheld"** (SPEC-119 FR-002), in both of its reads. A
    sink owed only under a withheld arm owes no close of its own, because the stop that withheld
    the change installing it already closed it, so a log about to write it takes the locked branch
    and arms it ordinarily, which drops the withheld arm, as a log arms a sink nothing owed.

    The unlocked check is a stale read, never an invalid one: a reference read is atomic, and a
    stale miss takes the lock and re-checks. A stale hit, a sink a take withdraws just after this
    read found it owed, no longer lets the write land after the close (SPEC-116 FR-002): the
    caller marked the sink before this check (:func:`_enter_orphan`), and every take reads the
    marks after its withdrawal and puts a marked sink back, so the take hands off no sink this
    call was inside when the take read the marks. A call that marks after that read misses the
    owed record here and arms the sink again: its write may overlap the close the take handed off
    (the SPEC-030/045 race), and it is owed a second close after it.

    **A sink reached while a stop is running is recorded for it** (SPEC-116 FR-005). Each
    ``STOP`` that has made a take records, in :attr:`_Operation.reached`, every sink an orphan log
    reaches after it: the locked branch writes inside its section, and the fast path tests
    :attr:`Runtime._stops_running` first, with no lock, and only when a stop is running copies the
    set to a tuple and stores the sink, one atomic dictionary store per stop. A sink already
    reached is stored again rather than appended, so the record stays as small as the set of sinks
    reached. :func:`_shutdown_worker` then closes such a sink it did not take, which a sink first
    written by a log made inside the call's own close used to leave for the exit (#21).

    **Then the sink is offered its own stop signal, once** (SPEC-098 FR-001, :func:`offer_once`),
    keyed on the *sink* rather than on the record (SPEC-033 FR-004), so a sink latched closed
    and still being emitted to is handed too. A sink already armed and handed takes **no lock**:
    one dictionary read for the record and one for the signal table (FR-001's criterion counts 0
    acquisitions across 1,000 such calls). The offer runs after the section, with no library lock
    held, because a setter is the sink's own code and one that logs, flushes, shuts down or calls
    ``configure()`` on this thread waited on the lock its own thread held (measured at
    ``624d817f``, every such call hung). Before SPEC-098 this branch decided which event to hand,
    refreshed a set one and opened a hand token; a sink now holds one event for its installation,
    so there is nothing left to decide.

    **A sink a setter released is armed again.** A setter runs inside this call's mark, so a
    setter's ``shutdown()`` or sink change passes this sink over and leaves it owed (SPEC-116
    FR-003): that route releases nothing now. The re-arm stays for the cede route, a kept sink an
    orphan log then writes as a root, whose write after the cede makes it owed a close again
    (invariant 5). :func:`rearm_if_released` reads the record without the lock and takes it only
    on a miss, so a first hand costs no acquisition beyond its own.

    Args:
      sink: The sink this call is about to emit to.

    Returns:
      None.

    Raises:
      BaseException: A ``KeyboardInterrupt`` or ``SystemExit`` from the sink's setter at its first
        delivery, which :func:`offer_stop_signal` does not absorb.
    """
    closes = _state._closes
    if id(sink) not in closes.owed or (closes.withheld and id(sink) in closes.withheld):
        with _state._lock:
            if id(sink) not in closes.owed or (closes.withheld and id(sink) in closes.withheld):
                _register_exit_handler()
                _state._closes.arm(sink)
                _state._move()
            for stop in tuple(_state._stops_running):
                if stop.first_take:
                    stop.reached[id(sink)] = sink
    elif _state._stops_running:
        for stop in tuple(_state._stops_running):
            if stop.first_take:
                stop.reached[id(sink)] = sink
    if offer_once(sink):
        rearm_if_released(sink)


def _adopt_factory_after_fork() -> None:
    """Gives a forked child a sink factory wrapper of its own, so it builds its own sink.

    Registered after :func:`_clear_after_fork` and before :func:`_rebuild_worker_after_fork`
    (SPEC-079 FR-006). When the inherited config carries a ``sink_factory``, it builds a new
    ``_FactorySink`` for it — which calls no factory — stamps it for this child, rebinds the
    child's config to it, and when a worker exists points the worker at it and arms it in the owed
    record, under ``_state._lock``, which the roster replaced. The worker rebuild that follows
    offers it its own stop signal, a first offer, since the wrapper is new. The child's first emit then builds the child's own sink,
    which the child owns and closes; the parent's wrapper and whatever it built stay inherited,
    owed, refused their close and sent nothing.

    It calls no factory, does no I/O and waits on nothing, so it cannot delay ``fork``. With a
    worker present the stored state follows the worker, so the arm changes no state and no
    ``_move`` is needed; without one, nothing is armed until the child's first orphan emit. The
    wrapper class is read from ``sys.modules``: it is loaded whenever a factory was configured,
    and a child must not import.

    **The adopted wrapper keeps the parent's install record** (SPEC-117 FR-003): it takes the
    ``_installed_at`` of the ``_FactorySink`` the inherited config names, ``None`` included, and
    ``None`` when the config names none, since the ``configure()`` that installed it was the
    parent's. The child inherits the retirement count with it, so its build clears a sink's set
    event only when the parent installed the factory after its last stop and the child has not
    stopped since; for a child forked after its parent's ``shutdown()`` the event otherwise stays
    set until the child configures the sink again.

    Args:
      None.

    Returns:
      None.

    Raises:
      None. A failure is absorbed by ``_fork`` like any handler's.
    """
    from log_foundry import config

    factory = config._live_config().sink_factory
    if factory is None:
        return
    module = sys.modules.get(f"{_fork._PACKAGE}.sinks._factory")
    if module is None or not _fork._is_module(module):
        return
    cls = _fork._MODULE_DICT(module)["_FactorySink"]
    adopted = cls(factory)
    inherited = config._live_config().sink
    adopted._installed_at = (
        cast("_FactoryRecord", inherited)._installed_at if type(inherited) is cls else None
    )
    stamp(adopted, built=True)
    config._rebind(sink=adopted)
    worker = _state.worker_exists()
    if worker is not None:
        with _state._lock:
            worker.sink = adopted
            _state._closes.arm(adopted)


def _rebuild_worker_after_fork() -> None:
    """Gives a forked child a drain thread of its own, or a retired worker (SPEC-039 FR-002).

    Registered with ``_fork`` at import rather than reached for by it, which is what keeps that
    module free of an import of this one (FR-006). It runs on the child's only thread, after the
    locks are its own again, so it may take them.

    The predicate is deliberately **not** ``_state.live_worker()``, even though the two agree today.
    What is being asked is whether to start a thread, and the answer must survive a later
    reading of liveness — so it is hoisted into ``resume`` and passed, where the roster files
    it as its own decision rather than as a call whose category a reader has to chase.

    ``_state._lock`` is deliberately **not** taken. There is one thread here by construction,
    and the lock was re-initialised moments ago: a child that took it would be taking a lock no
    other thread can contend for, at the one moment in the process's life when that is provably
    true.

    Args:
      None.

    Returns:
      None.

    Raises:
      None. ``_fork`` absorbs and announces a handler's failure, so a child whose worker cannot
        be rebuilt still has working locks.
    """
    worker = _state.worker_exists()
    if worker is None:
        return
    resume = _state.live_worker() is not None
    worker._reinit_after_fork(resume=resume)


def _builds_here() -> list[tuple[Callable[[], None], Callable[[], None]]]:
    """Returns this thread's stack of factory builds in progress, as their yield callbacks.

    Args:
      None.

    Returns:
      The live list of ``(start, end)`` pairs, innermost build last.

    Raises:
      None.
    """
    local = _state._building_here
    stack: list[tuple[Callable[[], None], Callable[[], None]]] | None = getattr(
        local, "yielders", None
    )
    if stack is None:
        stack = []
        local.yielders = stack
    return stack


@contextlib.contextmanager
def building(start: Callable[[], None], end: Callable[[], None]) -> Iterator[None]:
    """Marks this thread as running a sink factory for the length of the block.

    The factory wrapper runs its factory inside this, with no lock held, so a call the factory
    makes back into the library can find the build and release the threads waiting on it
    (:func:`yielding`).

    Args:
      start: Called by :func:`yielding` as a yield begins: threads waiting on this build stop
        waiting and refuse their emit, and threads arriving at it refuse too.
      end: Called as that yield ends, so threads arriving afterwards wait for the build again.

    Returns:
      A context manager; the mark is removed when the block exits, however it exits.

    Raises:
      None.
    """
    stack = _builds_here()
    entry = (start, end)
    stack.append(entry)
    try:
        yield
    finally:
        stack.remove(entry)


@contextlib.contextmanager
def yielding() -> Iterator[None]:
    """Releases the threads waiting on any factory build this thread is running, for the block.

    ``flush()``, ``shutdown()`` and a ``configure()`` that changes the sink wrap the part of
    themselves that can wait on the drain thread in this. Called from inside a sink factory, that
    wait may be on a drain thread that is itself waiting for the factory to finish, which is a
    cycle no lock order breaks: the factory must not finish before the call returns, and the drain
    thread cannot run before the factory finishes. So for the length of the call every thread
    waiting on this thread's builds, and every thread arriving at one, refuses its emit as a
    delivery failure instead of waiting; the worker retries the batch under ``max_retries`` and
    the orphan path counts it lost. When the call returns, threads arriving at the build wait for
    it again. Outside a factory the stack is empty and this is one thread-local read.

    Each build's ``end`` runs for exactly the builds whose ``start`` ran, innermost first, however
    the block exits.

    Args:
      None.

    Returns:
      A context manager.

    Raises:
      None.
    """
    stack = getattr(_state._building_here, "yielders", None)
    if not stack:
        yield
        return
    started: list[Callable[[], None]] = []
    try:
        for start, end in list(stack):
            start()
            started.append(end)
        yield
    finally:
        for end in reversed(started):
            end()


def owes_close(sink: object) -> bool:
    """Whether the owed-close record names *sink* right now, read without the lock.

    One atomic dict lookup, so a stale answer is the most it can be; the factory wrapper's build
    reads it at entry to know whether a release during its hand is one it must answer.

    Args:
      sink: The sink to look up.

    Returns:
      Whether the library owes it a close at this instant.

    Raises:
      None.
    """
    return id(sink) in _state._closes.owed


def rearm_if_released(sink: Sink) -> None:
    """Arms *sink* again when a stop-signal setter released it before this call writes to it.

    A setter that swaps the configured sink or shuts down could close the sink its own hand is
    for, and the emit that followed the hand then wrote to a sink already closed, which invariant 5
    makes owed a second close (SPEC-045). Since SPEC-116 that route re-arms nothing: the setter
    runs inside the orphan call's mark (:func:`_enter_orphan`), so its ``shutdown()`` or sink
    change passes this sink over and leaves it owed (FR-003). It stays for the cede route: a kept
    sink leaves the record with no close (SPEC-087), and an orphan log that then writes it as a
    root makes it owed again. The record is read without the lock, so a hand that released
    nothing costs no acquisition; only a miss takes the lock and arms.

    **A miss includes a sink owed only under a withheld arm** (SPEC-119 FR-002): the record owes
    it, but no close of its own, so a write must arm it ordinarily first
    (:meth:`_CloseRegistry.owed_ordinarily`). The worker is a caller too, on every attempt that
    writes a sink (``Worker._emit``), from the drain thread holding no library lock, so the drain
    thread reaches ``_state._lock`` through this one existing section; on its common path, a sink
    owed ordinarily, it takes nothing.

    It does not call :meth:`Runtime._move`, because the arm cannot change the stored state: a
    setter releases an owed sink only through a swap, which arms the sink it installs (a swap
    that arms nothing is one a shutdown's take withheld, and that shutdown moved the count), or
    through a shutdown, which moves the retirement count, so the record is never armed here from
    empty in a process with no retirement and no live worker. The worker's call is made on a live
    worker's drain thread, or after a retirement moved the count, and a withheld arm keeps its sink
    in the record, so turning it ordinary arms nothing from empty either. A call would be the
    equivalent mutant :meth:`Runtime._move`'s docstring excludes.

    Args:
      sink: The sink about to be written to.

    Returns:
      None.

    Raises:
      None.
    """
    if _state._closes.owed_ordinarily(sink):
        return
    with _state._lock:
        if _state._closes.owed_ordinarily(sink):
            return
        _register_exit_handler()
        _state._closes.arm(sink)


def _close_taken(sink: Sink, closing: _Close, keeping: _Keep | None = None) -> None:
    """Closes one sink the closer took, absorbing whatever the close raised (SPEC-046).

    Factored out so the inline close and the threaded ones are provably the same call, and
    because a thread body must not raise: an exception escaping one reaches CPython's bootstrap,
    which prints a traceback carrying the message arch §6 keeps out of anything the library says
    about itself. It is the same guard :func:`_close_guarded` applies for a swapped-out sink, with
    the ``_diag`` text of the site it actually is (SPEC-029).

    It records nothing of its own, and needs to: :func:`_close_owed` takes the sink out of the
    owed record and records its close in flight **in one call**, :meth:`_CloseRegistry.take`,
    under ``_state._lock``, which is what stops two callers performing the same close (SPEC-054
    FR-002, FR-003). Handing the entry down rather than making one here is what lets a caller take
    a sink before deciding who performs the close, detached closes included.

    Args:
      sink: The sink to close.
      closing: The in-flight entry to discharge, whatever the close does.
      keeping: The take's keep, handed on to :func:`release` (SPEC-087 FR-002).

    Returns:
      None.

    Raises:
      None. ``Exception``, never ``BaseException`` — the SPEC-025 line. On the calling thread that
        keeps a ``KeyboardInterrupt`` or ``SystemExit`` reaching the caller as that decision
        requires; on a fan-out thread it cannot, because there is no caller to reach. CPython's
        ``threading.excepthook`` announces an interrupt itself and discards a ``SystemExit``, so
        one raised by a threaded close is reported by the runtime rather than by this library and
        does not propagate. That is :func:`_close_guarded`'s shipped behaviour too; it is stated
        here rather than left to be discovered.
    """
    try:
        release(sink, closing=closing, keeping=keeping)
    except Exception as exc:
        _diag.absorbed("closing the sink", exc, "it may still hold its resources")


def _live_config_sink() -> Sink | None:
    """Returns the configured sink, for callers that must not import config at module scope.

    Args:
      None.

    Returns:
      The sink the config names, or None when none is set.

    Raises:
      None.
    """
    from log_foundry.config import _live_config

    return _live_config().sink


def _inline_close_choice(owed: list[Sink], worker: Worker | None) -> Sink:
    """Picks the owed sink whose close stays on the calling thread (SPEC-046 FR-001).

    Ordered: the **worker's own sink** where a worker holds one of these, then the **configured**
    sink where it is among those owed, then the most recently armed. Keeping the live sink inline
    is what preserves SPEC-030's decision that ``shutdown()``'s own close runs on the thread that
    called it, and the worker's sink comes first because the two can differ — after a declined
    swap the config names B while the worker still delivers to A (SPEC-035 FR-003), and putting
    A's close on a fan-out thread would expose it to the SPEC-028 objection: a bystander returning
    after the grace lets the interpreter exit through a daemon mid-``commit()``. The last
    fallback is what keeps the single-owed-sink case free of a thread it does not need.

    Membership is by **identity**, never ``in``. ``list.__contains__`` is ``x is e or x == e``, so
    a sink with a value ``__eq__`` — a dataclass, say, which ``Sink`` permits and no shipped sink
    happens to be — would match an object the record never armed: the inline close would then run
    against a sink that was never latched, and every genuinely owed sink would go to a thread.

    It shares :func:`_delivering_to_an_inherited_sink`'s **config** term and adds one ahead of
    it, which is the whole difference between the two questions: that function asks which sink is
    *installed*, and this one asks which close must stay on the calling thread. After a declined
    swap those differ — the config names the new sink while the worker still delivers to the old
    one — and it is the worker's that must not go to a fan-out thread (SPEC-028's objection).

    Args:
      owed: The sinks this closer took, in arming order and never empty.
      worker: The process worker, or ``None`` where none was built.

    Returns:
      The one to close on the calling thread.

    Raises:
      None.
    """
    live = None if worker is None else worker.sink
    for sink in owed:
        if sink is live:
            return sink
    configured = _live_config_sink()
    for sink in owed:
        if sink is configured:
            return sink
    return owed[-1]


def _close_owed(
    op: _Operation | None = None,
    *,
    bystander_wait: bool = True,
    only: frozenset[int] | None = None,
) -> bool:
    """Closes every owed sink nothing is holding — the one closer, for every exit (FR-003).

    It replaces four functions that each closed sinks on one path: ``Worker._close_if_owed``,
    ``Worker._close_sink``, ``_close_orphan_sink`` and the per-sink ``_close_owed``. There is one
    owed-close record now (FR-002), so there is one thing to take from and one place that decides
    who performs a close.

    **The take, under** ``_state._lock``. Every owed sink that is not :meth:`Runtime.held` goes
    through :meth:`_CloseRegistry.take`, which removes it from the record and records its close in
    flight **in one call**, so there is no instant at which a sink this call takes to close is
    neither owed nor in flight — a gap a preempted orphan emit re-arms and a racing
    ``shutdown()`` then closes alongside (SPEC-054 FR-003). Each take names the entry's rule (SPEC-078 FR-002): ``GRACED`` for a sink
    the worker holds unfenced whose thread has since ended (SPEC-050 FR-004), ``JOINED`` for every
    other. A sink left behind is either inside a live drain thread or already being closed by
    somebody else, and the two are answered differently below.

    **The closes, with the lock released.** SPEC-046's shape: :func:`_inline_close_choice` runs on
    this thread, its entry's rule rebound to ``INLINE`` just before the close, and the rest on
    threads joined in full in a ``finally``, so a ``KeyboardInterrupt`` delivered mid-fan-out
    reaches the caller with every started close joined rather than four abandoned mid-write. The
    choice is made **after** the take, inside the ``try``, so an interrupt there is an interrupt
    between a take and its close and is put back below. A ``GRACED`` entry is released detached
    rather than joined: it already had the swap's whole budget, so it is far more likely stuck
    than slow, and joining it would let one stuck swapped-out sink hold the exit where the graced
    wait at the end of :func:`_shutdown_worker` costs it only what is left of the grace.

    **The wait, and why it is on the in-flight half rather than on the record.** A caller waits on
    every close that was in flight when it took and that is not **its own**
    (:meth:`_CloseRegistry.bystanders`) — SPEC-050's rule that a second caller waits for a close
    rather than returning through it. The trigger is deliberately not "an owed sink was left
    behind": by the time a bystander arrives, the caller inside the close has already
    **discharged** that sink from the record, so the record is empty and the wait would never fire.
    Measured on the shipped reproduction —
    ``tests/test_worker.py::test_a_second_shutdown_waits_for_an_inline_close_it_did_not_claim``,
    with a 0.6 s close — the record-keyed version returned through it at ``closed == 0``, which
    is the defect SPEC-050 FR-002 exists to prevent, re-introduced.

    The wait ends at the call's **one** grace, :attr:`_Operation.grace_end`, which this wait fixes
    if it is the call's first graced wait (SPEC-078 FR-002). The graced join at the end of
    :func:`_shutdown_worker` then gets only what is left of it rather than a second grace:
    measured at ``fda134a``, two independently computed waits made ``shutdown(timeout=30)`` take
    4.00 s against a 2.0 s grace. A sink held only by a *drain thread* — an expired ``shutdown()``,
    or a late worker mid-drain — costs no grace, because it has no entry to wait on. Run
    unconditionally, a second pass defeats SPEC-050 FR-002's two-caller criterion: the first
    caller, just out of its own inline close, re-takes the re-armed sink before the bystander
    returns from its wait.

    **A sink this call did not hand off is put back and its entry discharged**, however the call
    leaves (:meth:`_CloseRegistry.put_back`): a sink the guard below passed over, and a sink an
    interrupt cut off. A ``KeyboardInterrupt`` delivered between the take
    and a close would otherwise leave an entry nobody sets — that sink is then never taken by a
    later closer, and every later bystander waits out the whole grace on it. Discharging alone is not enough: the take has already removed the sink from
    the record, so an interrupt there left it **owed by nobody**. Measured with an interrupt
    injected at :func:`_inline_close_choice`: three sinks, ``closes=[0, 0, 0]``, the record empty.

    Each entry is dropped from that set immediately **before** its close is handed off, and the
    ``try`` opens on the line after the take rather than after the inline choice — an interrupt
    inside :func:`_inline_close_choice` leaked every entry the take had just made. The residual
    window runs from the drop to the ``try`` inside the release that discharges the entry: the
    hand-off, and then ``release()``'s preamble, which runs calls and can wait on a contended lock.
    An interrupt that lands there leaves the entry in flight for good, neither owed nor closed, and
    a later exit waits out its grace on it. That is a recorded limit (``architecture.md`` §13, the
    entry on an exception raised into library code from a signal handler, a finalizer or an audit
    hook, case 6).

    **The take declines while the current signal is an unset event the worker built since the
    stop's entry published** (:func:`_take_declines`). It then takes nothing, records the worker
    as :attr:`_Operation.publishing_worker` for :func:`_shutdown_worker` to stop, and leaves
    ``op.drained`` and ``op.unsettled`` untouched, because no take was made: a take is still
    ahead, so a swap still declines, and a swap that decides before the retake still has its
    sink closed by it. It still snapshots the
    closes somebody else has in flight and waits on them as before, since a decline changes
    nothing about a close this call did not make. The caller sets the worker's event, which is
    the current signal, and takes again after that worker is stopped and draining on a set
    event. That retake is the call's first real take, so it **waits on the closes somebody
    else has in flight, as a first pass does** (SPEC-050 FR-002): another stop entering between
    the decline and the retake can take an owed sink first, and a retake that did not wait
    returned through that close with the sink still open — measured, with a 1 s close, at 0.00 s
    and ``closes=0``. Its wait ends at the call's one ``grace_end``, so no second grace is spent,
    and the retake still leaves ``op.drained`` alone, because the final pass follows the join.

    **It records the call's last take** (SPEC-078 FR-004): in the take's own critical section,
    ``op.drained`` is set when no further take of this call can follow — the final pass, or a
    first pass that waits on nobody once no late worker can still be registered for the call —
    and never while :attr:`_Operation.publishing_worker` is set, because the call's final pass
    still follows that worker's join, and the take :func:`_shutdown_worker` makes at once after
    setting the worker's event is not its last. That is what bounds the declining swap. In the
    same section it drops from :attr:`_Operation.unsettled` every swap the call gave up waiting
    on that has decided since: that swap's arm landed before this take, so the sink it installed
    is closed here (or, withheld, it armed nothing, or armed it withheld, because a take already
    took that sink), and
    :func:`_announce_unsettled` writes no line for it. A swap still undecided here stays, and the
    announce gives it one of its two lines by the record as it stands then.

    **One take is one decision, and its closes carry a keep** (SPEC-087 FR-002). The section
    records every sink it takes in the keep's *closed* map before any close starts, and the sinks
    the take left in the record as its *remaining*, so a shipped wrapper's forwarded release
    closes no member that this call also took, that another forward of this call already closed,
    or that lies beneath a sink still in the record — a retired drain thread may still be inside
    that one, through the wrapper.

    **No sink lying beneath one the take left in the record is handed to a closer** (SPEC-087
    FR-003). A kept sink is out of the record and a member of the graph that holds it, but two
    routes arm it again as a root — a log with no span that read the configured sink before a swap
    kept it and arms it after, and :func:`rearm_if_released` — where :meth:`Runtime.held` cannot
    see the drain thread inside it through its holder.
    So once the take has left something behind, and before any close starts, this reads the
    graphs of what it left (the keep's *remaining*, read eagerly here and reused by every forward
    of the call), and a taken sink lying in one of them is passed over: it stays among the sinks
    the call did not hand off, the put-back below returns it to the record and discharges its
    entry, and a later call closes it once nothing holds it. That adds no lock and no lock site:
    the put-back section was reached only after an interrupt before, and is now reached on a call
    that passed a sink over too. Until the put-back the sink reads as having a close in flight,
    for about the length of this call's inline close, so a swap passes it over meanwhile and a
    second ``shutdown()`` counts it among the closes it waits for, which ends no later than this
    call's own closes. The read is made with no lock held and inside the ``try``, so an interrupt
    during it is put back like any other.

    **A taken sink beneath a taken caller's wrapper is closed after that wrapper** (SPEC-101
    FR-002). After the pass-over, with no lock held and inside the ``try``, :func:`_order_after`
    reads the graphs of what the take took, and each taken sink lying beneath a taken caller's
    wrapper is attached to the closest such wrapper with its entry, left out of the inline choice
    and the fan-out, and dropped from the sinks this call must still hand off: the wrapper's
    release closes it after the wrapper's own close, so a wrapper that closes its member and the
    take's own close never overlap. A member ordered behind a ``GRACED`` wrapper is ``GRACED``
    too, so the graced wait and ``health().closing_sinks`` count it with the wrapper's thread.
    The put-back below returns each put-back sink's ordered members with it, transitively, and
    discharges every entry once (:func:`_put_back_ordered`).

    **The take reads the marks twice, and the second read is the one that matters** (SPEC-116
    FR-002). The first is this function's own, in its decision: it asks :meth:`Runtime.held` with
    ``marks=False`` and reads the marks itself through :meth:`Runtime.marked_by`, because whose mark
    it is decides what the take does (below); it keeps a sink a call on some thread is inside out of
    the take, an economy. The second follows the :meth:`_CloseRegistry.take` calls, in the same
    section: every taken sink a mark names is put back (:func:`_put_back_ordered`) before the keep
    is built, so it counts among the sinks the take left in the record and the pass-over below
    passes over any taken sink lying beneath it. The order is the requirement. An orphan log writes
    its mark before its owed check, so either this read sees the mark and the sink goes back, or the
    log's owed check follows the withdrawal, misses, and arms the sink again behind this section, a
    write after a close owed a second close (invariant 5). Read the other way round, as before
    SPEC-116, a log could mark after the read and find the sink still owed, and the close ran under
    its write: §12's orphan late write.

    **Whose mark decides what the take does** (SPEC-116 FR-003, FR-004). A sink marked by the
    thread making this call (:attr:`_Operation.thread`) — a ``shutdown()`` made from that sink's
    own ``emit``, stop-signal setter or ``flush()`` on the caller's thread — is passed over and
    left owed, never waited for: its mark cannot clear while this call runs, and a later
    ``shutdown()`` or the exit closes it once, after the call returned. A sink marked only by
    other threads is passed over by a first pass (``bystander_wait``), which after its own closes
    and its bystander wait waits for **the marks it saw** to clear (:func:`_wait_for_marks`),
    idly and within the call's one grace, and then returns ``True`` so the final pass follows and
    retakes the sink. Such a first pass does not set ``drained``, as one that waited on a
    bystander does not. The final pass never waits: a ``shutdown()``'s passes such a sink over and
    leaves it owed, and the exit drain's (:attr:`_Operation.exiting`) takes it and closes it, by
    Andrew's ruling of 2026-12-01, accepting that the other thread may still be writing to it.
    **At exit the call's own thread is ignored:** the exit runs on the main thread after every
    frame of it has unwound, so a mark it holds can only be a leaked one, which never clears; such
    a sink is taken in the first pass as an unmarked one, with no wait (the first diff review).

    **SPEC-097 adds two things to the take.** A take that takes the sink a published sink change
    installs marks that change ``withheld`` (FR-001), in the same section, so the change does not
    arm a sink this stop is closing. **SPEC-108 FR-001 keys that mark**: the same loop records in
    :attr:`_Operation.withheld_saw` the worker this section read, only when
    :meth:`Runtime.live_worker` says it has already retired, else ``None``, and a later marking
    take overwrites it. A retired worker was claimed in the section that retired it, so it can
    never write the taken sink again, and its change may arm nothing; a worker that exists but
    is unretired may, so the change records a withheld arm (SPEC-119 FR-001). Existence is not
    enough: in a forked child
    continuing a stop, ``_clear_after_fork`` emptied ``_stops_running``, the take does not
    decline, and it takes the sink while the child's worker is unretired and will still write
    it. And a ``detach`` stop, the one a change runs for the stops
    deferred during it, takes every sink ``GRACED`` and chooses none to close inline (FR-002), so
    no ``close()`` runs on the changing thread past its budget. SPEC-119 records the marking
    take's entry beside the key (:attr:`_Operation.withheld_entry`), so a withheld arm stands only
    while that take's close of the sink ran or is in flight.

    **A taken sink under a withheld arm is settled, not closed** (SPEC-119 FR-003). After the
    second read of the marks and before ``took``, the marking, the keep and the order, each taken
    sink whose withheld entry stands is settled (:meth:`_CloseRegistry.settle`): its take is
    discharged with no close, since the stop that withheld its change already closed it, and the
    members recorded with it are taken in its place. Those members' marks are then read by the
    same rule as the second read, and a marked one is put back as a root; the rest pass through
    the pass-over, the order and the keep as any taken sink does. A settled sink is not counted in
    ``took``, but it **marks a change that installs it** as a take of it would, so that change
    records a withheld arm rather than an ordinary one (the second diff review: unmarked, a change
    in flight armed the sink ordinarily and the next ``shutdown()`` closed it a second time at one
    write count). The entry recorded on the change is the sink's own last marking entry, not the
    settle's discharged one: the sink's close was performed by that marking take, and the settle
    performs none, so the change must not read the arm as unclosed. The block has its own interrupt handler, which puts back every
    entry the section has not yet handed off, so an interrupt after a settle finds the settled sink
    neither owed nor in flight and its members owed as roots; it is reached only when the record
    holds a withheld arm, so the common path pays one truthiness test.

    Args:
      op: The ``STOP`` this closer runs for, whose deadline bounds the grace and which carries the
        call's one ``grace_end``. ``None`` only for a direct call from a test, which gets an
        unbounded operation of its own, as the old ``deadline=None`` default gave it.
      bystander_wait: Whether to wait on closes somebody else had in flight. ``False`` for
        :func:`_shutdown_worker`'s final pass, which runs only when there is something for it to
        do and must never wait a second time; the retake after a decline waits, as a first pass
        does, since it is the call's first take that takes anything.
      only: The ``id`` of every sink this take may consider, or ``None`` for every owed sink.
        :func:`_shutdown_worker` passes the sinks an orphan log first reached during the call
        when its final pass runs for them alone (SPEC-116 FR-005).

    Returns:
      Whether it waited on a close it did not perform or on another thread's mark, which is what
      tells its caller a second pass has something to look at.

    Raises:
      BaseException: Whatever the inline close raised, after every fan-out close it started has
        been joined. ``Exception`` from a close is absorbed by :func:`_close_taken`; what reaches
        here is the SPEC-025 pair a caller is owed.
    """
    operation = _Operation(_Op.STOP, None) if op is None else op
    joined: list[_Close] = []
    entries: list[tuple[Sink, _Close]] = []
    with _state._lock:
        worker = _state.worker_exists()
        declined = _take_declines(operation, worker)
        if declined:
            operation.publishing_worker = worker
        final = not bystander_wait
        seen: list[tuple[int, _Mark]] = []
        taken: list[Sink] = []
        for sink in [] if declined else list(_state._closes.owed.values()):
            if only is not None and id(sink) not in only:
                continue
            if _state.held(sink, marks=False):
                continue
            inside = _state.marked_by(sink)
            if operation.exiting:
                inside = tuple(pair for pair in inside if pair[0] != operation.thread)
            if not inside:
                taken.append(sink)
            elif any(ident == operation.thread for ident, _ in inside):
                continue
            elif final and operation.exiting:
                taken.append(sink)
            elif not final:
                seen.extend(inside)
        for sink in taken:
            rule = _Rule.JOINED
            if operation.detach or (worker is not None and worker.holds_unfenced(sink)):
                rule = _Rule.GRACED
            entries.append((sink, _state._closes.take(sink, rule)))
        marked: list[tuple[Sink, _Close]] = []
        for sink, close in entries:
            inside = _state.marked_by(sink)
            if operation.exiting:
                inside = tuple(pair for pair in inside if pair[0] != operation.thread)
            if not inside:
                continue
            own = any(ident == operation.thread for ident, _ in inside)
            if not own and final and operation.exiting:
                continue
            marked.append((sink, close))
            if not own and not final:
                seen.extend(inside)
        if marked:
            _put_back_ordered(marked)
            back = {id(sink) for sink, _ in marked}
            entries = [(sink, close) for sink, close in entries if id(sink) not in back]
            taken = [sink for sink in taken if id(sink) not in back]
        settled: list[tuple[Sink, _Close | None]] = []
        if _state._closes.withheld:
            try:
                for sink, close in list(entries):
                    standing = _state._closes.withheld.get(id(sink))
                    if standing is None or standing[0] is not sink:
                        continue
                    settled.append((sink, standing[2][-1] if standing[2] else None))
                    _state._closes.settle(
                        sink,
                        close,
                        entries,
                        rule=lambda member: (
                            _Rule.GRACED
                            if operation.detach
                            or (worker is not None and worker.holds_unfenced(member))
                            else _Rule.JOINED
                        ),
                        held=lambda member: _state.held(member, marks=False),
                        root=None,
                        rooted=[],
                    )
                first = {id(sink) for sink in taken}
                returning: list[tuple[Sink, _Close]] = []
                for sink, close in entries:
                    if id(sink) in first:
                        continue
                    inside = _state.marked_by(sink)
                    if operation.exiting:
                        inside = tuple(pair for pair in inside if pair[0] != operation.thread)
                    if not inside:
                        continue
                    own = any(ident == operation.thread for ident, _ in inside)
                    if not own and final and operation.exiting:
                        continue
                    returning.append((sink, close))
                    if not own and not final:
                        seen.extend(inside)
                if returning:
                    back = {id(sink) for sink, _ in returning}
                    entries = [(sink, close) for sink, close in entries if id(sink) not in back]
                    _put_back_ordered(returning)
                taken = [sink for sink, _ in entries]
            except BaseException:
                _put_back_ordered(entries)
                raise
        for sink in taken:
            operation.took[id(sink)] = sink
        if taken:
            operation.first_take = True
        saw = worker if _state.live_worker() is None else None
        for swap in tuple(_state._swaps_running):
            installing = swap.installing
            if installing is None:
                continue
            for sink, marking in (*entries, *settled):
                if sink is installing:
                    swap.withheld = True
                    swap.withheld_saw = saw
                    swap.withheld_entry = marking
        keep = _Keep({}, list(_state._closes.owed.values()), {})
        for sink in taken:
            keep.took(sink)
        mine = {id(sink) for sink in taken}
        if not declined:
            operation.unsettled = [
                swap for swap in operation.unsettled if not swap.decided.is_set()
            ]
        waiting = _state._closes.bystanders(mine) if bystander_wait else []
        if (
            operation.publishing_worker is None
            and not seen
            and (not bystander_wait or not (waiting or operation.late_possible))
        ):
            operation.drained = True
    undischarged = {id(sink): (sink, close) for sink, close in entries}
    try:
        passed = (
            {id(sink) for sink in taken if keep.remaining_graph().get(id(sink)) is sink}
            if keep.remaining
            else set()
        )
        taken = [sink for sink in taken if id(sink) not in passed]
        for key in passed:
            operation.took.pop(key, None)
        order = _order_after(taken, None)
        if order:
            rules = {id(sink): close.rule for sink, close in entries}
            for sink, close in entries:
                holder = order.get(id(sink))
                if holder is None:
                    continue
                if rules[id(holder)] is _Rule.GRACED:
                    close.rule = _Rule.GRACED
                _state._closes.attach_member(holder, sink, close)
                del undischarged[id(sink)]
            taken = [sink for sink in taken if id(sink) not in order]
        inline = _inline_close_choice(taken, worker) if taken and not operation.detach else None
        for sink, close in entries:
            if sink is inline or id(sink) in passed or id(sink) in order:
                continue
            del undischarged[id(sink)]
            if close.rule is _Rule.GRACED:
                release(sink, detached=True, closing=close, keeping=keep)
                continue
            closer = threading.Thread(
                target=_close_taken,
                args=(sink, close, keep),
                name="log-foundry-owed-close",
                daemon=True,
            )
            try:
                closer.start()
            except Exception as exc:
                _diag.absorbed(
                    "starting the thread that closes an owed sink",
                    exc,
                    "it is closed inline instead",
                )
                _close_taken(sink, close, keep)
            else:
                _state._closes.attach(close, closer)
                joined.append(close)
        for sink, close in entries:
            if sink is inline:
                close.rule = _Rule.INLINE
                del undischarged[id(sink)]
                _close_taken(sink, close, keep)
    finally:
        if undischarged:
            with _state._lock:
                _put_back_ordered(list(undischarged.values()))
        _state._closes.join_joined(joined)
    if waiting:
        _state._closes.wait_graced(operation, waiting)
    if seen:
        _wait_for_marks(operation, seen)
    return bool(waiting or seen)


def _wait_for_marks(op: _Operation, seen: Sequence[tuple[int, _Mark]]) -> None:
    """Waits, idly and within the call's one grace, for the marks a first pass saw to clear.

    SPEC-116 FR-003. A ``shutdown()`` or the exit drain whose first pass passed a sink over because
    another thread is inside it waits for **the marks it saw**, by identity, so a later call's new
    mark does not extend the wait. The wait ends at :attr:`_Operation.grace_end`, shared with
    every other graced wait of the call (:meth:`_CloseRegistry._open_grace`, SPEC-078 FR-002),
    so the call still spends one closer grace at most; the final pass then retakes the sink.

    **The order is what makes no wake lost.** The stop's own ``queue.SimpleQueue`` is registered
    in :attr:`Runtime._mark_waiters` by a subscript store **before** the marks are re-read, and
    :func:`_leave_orphan` writes its tuple **before** it reads the table. So either the emitter's
    read finds this queue and its ``put`` wakes the wait, or this re-read finds the mark already
    gone; a ``put`` landing between the re-read and the ``get`` stays in the queue. After a wake the
    queue is drained, so one wait per change in the marks. The queue is private to this stop:
    nothing else reads it, and it is removed in a ``finally``.

    No lock is taken, and the wait is a blocking ``get`` with a timeout, never a spin.

    Args:
      op: The ``STOP`` whose first pass saw the marks.
      seen: The ``(thread ident, mark)`` pairs that pass saw on sinks it passed over.

    Returns:
      None.

    Raises:
      None.
    """
    if not seen:
        return
    end = _state._closes._open_grace(op)
    wake: queue.SimpleQueue[None] = queue.SimpleQueue()
    key = id(op)
    _state._mark_waiters[key] = wake
    try:
        while any(
            any(other is mark for other in _state._inside.get(ident, ())) for ident, mark in seen
        ):
            left = end - monotonic()
            if left <= 0:
                return
            try:
                wake.get(timeout=left)
            except queue.Empty:
                return
            while True:
                try:
                    wake.get_nowait()
                except queue.Empty:
                    break
    finally:
        _state._mark_waiters.pop(key, None)


def _swaps_to_await() -> list[_Operation]:
    """Every swap in flight a shutdown entering now must let decide; the caller holds ``_lock``.

    Read in the shutdown's entry critical section, after the retirement count has moved and the
    stop signal is set, and that placement is what makes the snapshot complete. A swap that is not
    in it reads the worker in a later section, after the retirement, so it finds no live worker
    and meets the drain at its own entry (SPEC-078 FR-004); a swap that is in it read a live
    worker, and its retarget, which re-checks the count after its drain, declines unless it had
    already reassigned. Either way the snapshot holds every swap whose decision may still be
    ahead of it. No lock acquisition is added: this runs inside a section the call
    already takes, so the pinned counts hold.

    **A re-entrant shutdown waits on nothing it could be holding up.** On the drain thread — a
    sink's ``emit``, which a retarget's flush may be waiting on — every swap is skipped, since an
    undecided swap may be waiting on this very thread. On the swap's own thread — a stop-signal
    setter run by the retarget, or a signal handler interrupting ``configure()`` — its own token
    is skipped by ``thread``. Either wait would last the whole closer grace, or until the process
    is killed with a large one. The rule is written as ``config._change_sink``'s prefix,
    ``log-foundry-``, so it also covers a closer thread; that half is harmless rather than needed,
    because a swap joins its closers only after it has set ``decided``, and a decided swap is
    never in the snapshot.

    **Since SPEC-097 the skips are a backstop, not the path.** A re-entrant ``shutdown()`` rarely
    reaches this section: :func:`_merged_or_deferred` merges one made on a stop's own thread or a
    ``log-foundry-`` thread during a stop, and defers one made on the changing thread (the holder
    of ``config._sink_lock``) or a ``log-foundry-`` thread during a change to that change's end,
    and :func:`in_section` holds one a signal handler or finalizer made inside a library lock
    section. The call that still reaches the skip by ``thread`` is a sink's own code on the thread
    of a change that proceeded without the lock, its wait having outlasted its budget, so it is not
    the holder. That stop drains and returns with the sink the change installs not yet owed; the
    change then arms it, so the exit or a later ``shutdown()`` closes it, and no line says so. The
    displaced sink is still closed once, because the swap releases only what the record owes.

    The token set is copied into a tuple first, for :meth:`Runtime._take_ahead`'s reason: its
    discard runs without the lock.

    Args:
      None.

    Returns:
      The tokens of the swaps whose decisions the shutdown waits for, possibly none.

    Raises:
      None.
    """
    if threading.current_thread().name.startswith("log-foundry-"):
        return []
    me = threading.get_ident()
    return [
        swap
        for swap in tuple(_state._swaps_running)
        if swap.thread != me and not swap.decided.is_set()
    ]


def _await_swap_decisions(op: _Operation, swaps: list[_Operation]) -> None:
    """Waits for each swap in flight to take its decision, all ending within the closer grace.

    The fix after SPEC-079 for a shutdown landing between a swap's retarget and its decision: the
    sink the swap installed is the worker's but not yet owed there, so the shutdown drained into
    it and returned with it open, and invariant 5 failed (measured at ``624d817f``, 5 of 5
    forced runs). Waiting here, before the drain and the take, means the installed sink is owed
    by the time the record is read (or was taken already by a stop's take, which withheld the
    swap's arm), and the displaced one has been released or left owed by the swap's own rules.

    **Bounded by the closer grace, computed now**, because a swap whose retarget is slow to
    notice the stop is somebody else's slow step, which is what the grace exists to cap: an
    unbounded ``shutdown(None)`` must not hang on a stuck swap. What it actually waited is
    recorded as :attr:`_Operation.grace_spent`, in a ``finally`` so an interrupt records it too,
    and :meth:`_CloseRegistry._open_grace` deducts it: one grace per call at most (SPEC-078
    FR-002), without charging the drain to it. A swap not decided in time is proceeded past; the
    displaced sink is still closed once, because the swap releases only a sink the record still
    owes. The swaps given up on are recorded as :attr:`_Operation.unsettled` rather than
    announced here: one may still decide during the drain, and its arm then lands before this
    call's take, which closes the sink it installed — measured with a swap stuck in its first
    flush behind a 3 s ``emit``, whose decline armed B in time for the call to close it while a
    line written at this point said B might be left open. :func:`_close_owed` narrows the record
    at each take and :func:`_announce_unsettled` writes the line for each swap still in it after
    the last, one of two by whether a take that saw the worker retired took that swap's sink and
    the record no longer owes it (SPEC-111). An empty
    list waits on nothing and records nothing, so an uncontended shutdown is unchanged.

    **Not the** ``config._sink_lock`` **barrier.** Holding that lock for the shutdown broke six
    shipped tests and regressed a backoff cut short by the stop signal; passing it as a barrier
    waited out the swap's slow displaced closes, since the lock is held through the swap's closer
    join. The shutdown needs only that no swap is between its retarget and its decision when it
    takes, so it waits on exactly that.

    Args:
      op: The ``STOP`` doing the waiting, whose deadline caps the grace.
      swaps: The tokens :func:`_swaps_to_await` read at the call's entry.

    Returns:
      None.

    Raises:
      None.
    """
    if not swaps:
        return
    started = monotonic()
    end = started + closer_grace(op.deadline)
    try:
        for swap in swaps:
            swap.decided.wait(max(0.0, end - monotonic()))
    finally:
        op.grace_spent = monotonic() - started
    op.unsettled = [swap for swap in swaps if not swap.decided.is_set()]


_NOT_DECIDED = (
    "shutdown() could not wait for a sink change in flight to take effect; the sink it "
    "installs may be left open until the process exits"
)
"""The not-decided line for every unsettled swap that does not get :data:`_TAKEN_FIRST`.

1.3.1's text, unchanged by SPEC-111.
"""

_TAKEN_FIRST = (
    "shutdown() could not wait for a sink change in flight to take effect; the sink that change "
    "installs was taken for closing; a sink the change keeps from the one it replaces may be left "
    "open until exit"
)
"""The not-decided line for a swap a retired-worker take withheld, its sink no longer owed.

Its "was taken for closing" clause states what :func:`_announce_unsettled` reads, and is passive
and names no actor, because ``withheld`` and ``withheld_saw`` stay set after the take that marked
them: a later ``shutdown()``, or the exit drain after one, that gives up on the same change
writes this line though it took nothing itself. It says "taken for closing", never "closed",
because the announce runs before the graced wait, so a close the take detached may still be
running and ``shutdown()`` can return before it ends. Its "a sink the change keeps … may be left
open until exit" clause is a hedge the condition does not read: whether the change will keep a
sink is decided after the announce. It stays within ``_diag._MAX_DETAIL``, or ``_diag.pending``
would cut it.
"""


def _announce_unsettled(op: _Operation) -> None:
    """Writes the not-decided lines, each at most once, for the swaps the last take left unsettled.

    Called by :func:`_shutdown_worker` after its last take of the owed record. What is left in
    :attr:`_Operation.unsettled` is a swap that had still not decided when the call last took, in
    that take's own critical section. A swap that decided in time for a take was dropped from the
    list there, and its sink was closed by this call, so no line is written for it. The residual
    window runs from the end of a swap's decision section to its ``decided.set()``, a few
    bytecodes with no call in them, and a swap caught there writes a line that was not needed,
    which is the safe direction.

    **Each unsettled swap gets one of two lines** (SPEC-111 FR-002). A swap that a take withheld
    (:attr:`_Operation.withheld`), whose marking take saw the worker already retired
    (:attr:`_Operation.withheld_saw` not ``None``), and whose installed sink the owed record no
    longer holds, gets :data:`_TAKEN_FIRST`: a take, this call's or an earlier or concurrent
    stop's, took that sink for closing, and since that take saw the worker retired the change arms
    nothing unless it cedes (SPEC-108 FR-001), and then only withheld (SPEC-119 FR-001). The line
    names no actor, because the marks cannot
    say which stop made them. Every other swap keeps :data:`_NOT_DECIDED`, unchanged since 1.3.1:
    one not withheld, one whose take saw no worker or saw it unretired, one whose sink is owed
    again (put back by a take that passed it over, or armed again), and one whose
    :attr:`_Operation.installing` is ``None`` because the change has already ended. Up to 1.3.1
    the one line was written in the first case too, saying the sink may be left open where the
    change armed nothing and the take had the sink.

    ``withheld_saw is not None`` is enough, rather than matching the worker the change retargets,
    because a process has one worker: :func:`_get_worker` builds one only while none exists and
    nothing clears it. The ``withheld`` term never changes the result, since ``withheld_saw`` is set
    only beside it, and ``installing is not None`` would not either, but only because
    ``owes(None)`` happens to read ``True`` (``owed.get(id(None)) is None``); both stay so the
    condition says what it means rather than resting on that accident.

    **The record is read here, at the announce**, not at the take: ``withheld`` only ever becomes
    true and ``withheld_saw`` stays set once a take saw the worker retired, but ``owes`` moves both
    ways after the last take, through a put-back, a re-arm or a cede's arm, and the line reports
    the sink's state when it is written. The reads sit in one ``_state._lock`` section, with
    ``installing`` read once per swap, and both lines are written after it, today's first; one call
    writes at most two lines, one of each kind. An empty list returns before any lock, so a stop
    with no swap given up on takes no more acquisitions than before.

    **What each line can still overstate**, reasoned from the code rather than measured. Today's
    line, for a withheld swap whose take saw no retired worker: if the change's first section runs
    after that take and reads no live worker, it arms nothing unless it cedes (and then only
    withheld, SPEC-119), and the sink stays closed; that needs the stop's grace to expire while the change sits between its publication
    and :func:`_swap_sink`'s first section. Today's line, for a swap whose ``installing`` is
    ``None``: the change decided after the last take, armed nothing and ended before the announce.
    The new line, where another stop's take entry is put back: between that take and its put-back
    the sink reads as not owed, so an announce in that window says it was taken for closing and the
    put-back then returns it to the record. :func:`_close_owed`'s ``finally`` puts back what its
    take did not hand off, whether it passed the sink over or was interrupted before the hand-off,
    and a detached release puts back the ordered members it had not closed after a
    ``BaseException`` (:func:`_release_ordered`, :func:`_release_after`); each needs a concurrent
    stop. The new line, where a ``GRACED`` close's thread never starts: :func:`_start_closer`
    finishes the entry without closing the sink and writes its own "left open" line. An earlier
    stop's take is not an overstatement, since the line names no actor. And the new line,
    measured in ``test_a_withheld_change_whose_take_saw_the_worker_retired_arms_when_it_cedes``:
    a change that, released after the announce, keeps a sink from the one it replaces cedes it and
    arms the sink it installs again, which a later ``shutdown()`` or the exit then closes a second
    time; the line's "a sink the change keeps" clause names the kept sink, not that re-arm. Whether
    a change will cede cannot be read here, because it has not decided.

    Args:
      op: The ``STOP`` whose wait gave up on some swaps, or on none.

    Returns:
      None.

    Raises:
      None.
    """
    if not op.unsettled:
        return
    kept = taken = False
    with _state._lock:
        for swap in op.unsettled:
            installing = swap.installing
            if (
                swap.withheld
                and swap.withheld_saw is not None
                and installing is not None
                and not _state._closes.owes(installing)
            ):
                taken = True
            else:
                kept = True
    if kept:
        _diag.pending(_NOT_DECIDED)
    if taken:
        _diag.pending(_TAKEN_FIRST)


def caller_frame() -> FrameType | None:
    """Returns the frame of the function that called this one, or ``None`` when the read is refused.

    ``config._change_sink`` passes its own frame to :func:`open_command_swap` and
    :func:`end_command_swap` through this (SPEC-112 FR-004). ``sys._getframe`` raises an audit
    event, and a hook that refuses it made ``configure(sink=...)`` raise outside its ``Raises:``
    (measured at ``d00bc13c``); a refused read is now read as no frame. Only ``Exception`` is
    absorbed: a ``BaseException`` from a hook propagates, as every library guard lets it. The frame
    is returned, never bound to a local here, and the caller passes it inline, so no frame holds a
    reference to itself (the cycle the final execution review's ``p_cycle.py`` found).

    Args:
      None.

    Returns:
      The caller's frame, or ``None`` when an audit hook refused the read.

    Raises:
      BaseException: A ``KeyboardInterrupt`` or ``SystemExit`` an audit hook raised on the read.
    """
    try:
        return sys._getframe(1)
    except Exception:
        return None


def _on_stack(frame: FrameType | None, thread: int) -> bool:
    """Whether a frame is on a thread's stack now: the change it belongs to is still running.

    This is what makes the command path's state about the truth rather than about a slot that a
    later statement must reset (SPEC-097 FR-002). An interrupt can land between any two
    statements, so a slot set at a change's start and cleared at its end was left set three ways
    in three review rounds, and each left every later ``shutdown()`` deferring to a change that
    had already unwound. A frame is on its thread's stack exactly while its function runs, and the
    identity of a frame object held here cannot be reused by another call, so a change that
    another call at the same depth replaced does not read as running.

    **A read an audit hook refuses reads as "not on the stack"** (SPEC-112 FR-004). Both reads raise
    an audit event (``sys._getframe``, ``sys._current_frames``), and a hook may raise on either;
    let out, that exception left ``shutdown()`` from inside :func:`_live_taker`. Read as not on the
    stack, the taker is dropped and the stop being made runs where it was made, the behaviour
    before SPEC-097 FR-002, which is a stop all the same. Only ``Exception`` is absorbed: a
    ``BaseException`` from a hook propagates, as every library guard lets it (invariant 1).

    Args:
      frame: The frame, or ``None``, which is on no stack.
      thread: The ``threading.get_ident()`` of the thread whose stack is read.

    Returns:
      Whether the frame is that thread's current frame or one of its callers; ``False`` when the
      read was refused.

    Raises:
      None.
    """
    if frame is None:
        return False
    current: FrameType | None
    try:
        if thread == threading.get_ident():
            current = sys._getframe()
        else:
            current = sys._current_frames().get(thread)
    except Exception:
        return False
    while current is not None:
        if current is frame:
            return True
        current = current.f_back
    return False


def _live_taker() -> _Operation | None:
    """The registered taker of deferred stops, if its change is still running (SPEC-097 FR-002).

    Called with :attr:`Runtime._deferred_lock` held. A taker whose change is no longer on its
    thread's stack was unwound by an interrupt before its end deregistered it, and it is dropped
    here with the deadlines deferred to it: its thread took the interrupt, and the stop a later
    ``shutdown()`` or the exit drain makes is the one that runs. Read as registered, it made
    every later ``shutdown()`` defer to it and none run (the execution review's
    ``p8_real_sigint.py``, a real ``SIGINT`` as the registration's section ended).

    Args:
      None.

    Returns:
      The taker, or ``None`` when none is registered or its change has ended.

    Raises:
      None.
    """
    taker = _state._deferred_taker
    if taker is None or _on_stack(taker.change, taker.thread):
        return taker
    _state._deferred_taker = None
    taker.change = None
    taker.deferred = []
    return None


def _merged_or_deferred(deadline: float | None) -> bool:
    """Merges or defers a stop made from inside a running command (SPEC-097 FR-002).

    A call is made from inside a command when it runs on that command's own thread, or on one of
    the library's ``log-foundry-`` threads while the command is in flight, since the command may
    be waiting on that thread: a drain, a closer, or a close a stop runs inline.

    - **Merged.** A stop is running and this is its own thread, or a ``log-foundry-`` thread:
      the running stop has already moved the retirement count, set the stop signal and will close
      what is owed, so this call does nothing else. Waiting there instead waited out the closer
      grace on the very close it was inside (2.01 s in ``lifecycle/p3_reentry_from_close.py``).
    - **Deferred.** A sink change is registered as the taker of deferred stops and is still
      running (:func:`_live_taker`), and this is that change's thread (a stop-signal setter or an
      inline close the change runs), or a ``log-foundry-`` thread: the call records its own
      deadline on the taker (:attr:`_Operation.deferred`) and returns, and the taker runs one
      stop for every deferred call when it ends (:func:`run_deferred_stops`). A drain-thread stop
      made during a change used to take and close the sink the change installs, which the change
      then armed again (the ``installed-closed-twice`` cells).
    - **Otherwise** the call runs here, as before SPEC-097: with no running taker, during a
      re-entrant change on a library thread, say, or after an interrupt unwound a change before
      its end, nothing would ever take a deferral.

    The merge reads are lock-free loads of a token set and a thread's name. The deferral's read of
    the taker and its append are one section of :attr:`Runtime._deferred_lock`, the lock the
    taker's end holds while it deregisters and takes its deadlines (:func:`end_command_swap`). So
    a call either appends before the taker takes them, and the taker runs it, or finds no running
    taker and runs its own stop here. The routes that each left a deferral nobody took (a change
    that raised, a holder read outside the lock, a stop deferred to a re-entrant change, and an
    interrupt between a registration and its change's end) all deferred to state that a later
    statement had to reset; the taker now counts only while its change is on the stack.

    Args:
      deadline: The stop's own deadline, from its operation, or ``None`` when unbounded.

    Returns:
      Whether the stop was merged or deferred, so it must not run here.

    Raises:
      None.
    """
    me = threading.get_ident()
    library = threading.current_thread().name.startswith("log-foundry-")
    stops = tuple(_state._stops_running)
    if any(op.thread == me for op in stops) or (library and stops):
        return True
    with _state._deferred_lock:
        taker = _live_taker()
        if taker is not None and (taker.thread == me or library):
            taker.deferred.append(deadline)
            return True
    return False


def _library_locks() -> list[object]:
    """Returns the locks a lifecycle call takes on its own thread, the ownership oracle (FR-004).

    Each is a ``threading.RLock``, read through ``_is_owned``, the method ``threading.Condition``
    uses on a lock that has it: it exists on CPython's C ``RLock`` on every supported version but
    is not in the type stubs. A lifecycle call reads these and never re-enters one. The worker's two
    are those of the process worker when there is one. ``tests/test_lock_oracle.py`` holds the list
    to the source: every lock construction is in it or recorded with the reason it is not.

    Args:
      None.

    Returns:
      ``Runtime._lock``, ``_CloseRegistry._lock``, ``Runtime._deferred_lock``,
      ``config._config_lock``, ``decorator._sweep_lock``, ``decorator._loss_lock``, and the
      worker's ``_lock`` and queue ``mutex`` when a worker exists.

    Raises:
      None.
    """
    from log_foundry import config, decorator

    locks: list[object] = [
        _state._lock,
        _state._closes._lock,
        _state._deferred_lock,
        config._config_lock,
        decorator._sweep_lock,
        decorator._loss_lock,
    ]
    worker = _state._worker
    if worker is not None:
        locks += [worker._lock, worker._queue.mutex]
    return locks


def in_section() -> bool:
    """Whether this thread is inside a library lock section, or its own flush's marker wait (FR-004).

    That is what a signal handler or a finalizer that interrupted the library is: a lifecycle call
    made there would wait on a lock its own thread holds, or on a marker its own thread is waiting
    for. The test is decided on the calling thread alone, from locks it owns, which is why it is
    made before FR-002's test, which reads the sink change's holder.

    Args:
      None.

    Returns:
      Whether a ``shutdown()`` or ``configure()`` made here must be held, and a ``flush()``
      refused.

    Raises:
      None.
    """
    if _state._calls_here.flushing:
        return True
    return any(lock._is_owned() for lock in _library_locks())  # type: ignore[attr-defined]


def hold(call: Callable[[], object]) -> None:
    """Records a lifecycle call on this thread, to run once it holds no library lock (FR-004).

    Args:
      call: The held call, taking no arguments.

    Returns:
      None.

    Raises:
      None.
    """
    calls = _state._calls_here
    if calls.waiting is None:
        calls.waiting = []
    calls.waiting.append(call)


def _run_held() -> bool:
    """Runs this thread's held calls, in order, once it is inside no library section (FR-004).

    Called at the end of every public call that can take a library lock (:func:`runs_held`) and
    around a stop. A call held while these run is run too, after them. A held call that raises
    leaves the ones after it held, for the thread's next public call, and the exception propagates
    as the call's own would have.

    Args:
      None.

    Returns:
      Whether any held call ran.

    Raises:
      BaseException: What a held call raised.
    """
    calls = _state._calls_here
    ran = False
    while calls.waiting and not in_section():
        waiting = calls.waiting
        calls.waiting = []
        for index, call in enumerate(waiting):
            try:
                call()
            except BaseException:
                calls.waiting = waiting[index + 1 :] + (calls.waiting or [])
                raise
            ran = True
    return ran


def _run_held_unwinding() -> None:
    """Runs this thread's held calls while an exception unwinds the call, never replacing it.

    A public call that ends in an exception still runs the calls held inside it, so a signal
    handler that calls ``shutdown()`` and then raises ``SystemExit`` has its stop run as the
    interrupted call unwinds, even in a process's first log or traced call, before the exit drain
    is registered. The exception that is unwinding is the caller's and must reach it unchanged, so
    one a held call raises here is absorbed and announced instead of replacing it; the calls held
    after that one stay held for the thread's next public call.

    Args:
      None.

    Returns:
      None.

    Raises:
      None.
    """
    try:
        _run_held()
    except BaseException as exc:
        _diag.absorbed(
            "running a held lifecycle call while the call it interrupted unwound",
            exc,
            "the call's own exception propagates",
        )


def runs_held[**P, R](fn: Callable[P, R]) -> Callable[P, R]:
    """Marks a public call that runs its thread's held calls at its end (SPEC-097 FR-004).

    A ``shutdown()`` or ``configure()`` a handler made inside one of this call's lock sections is
    held, and runs here, at the end of the public call the thread was in, once it holds no library
    lock. Typed with a ``ParamSpec``: written untyped, the wrapper erased ``configure()``'s
    signature, and ``tests/test_typed_consumer.py``'s planted bad calls went unreported. The
    wrapper adds a frame around the whole call, never between a lock's acquire and the code it
    guards.

    Args:
      fn: The public call.

    Returns:
      The wrapped call, carrying ``__log_foundry_runs_held__``.

    Raises:
      None.
    """

    @functools.wraps(fn)
    def held_runner(*args: P.args, **kwargs: P.kwargs) -> R:
        """Makes the public call, then runs the calls held on this thread during it.

        Args:
          *args: The call's positional arguments.
          **kwargs: The call's keyword arguments.

        Returns:
          What the call returned.

        Raises:
          BaseException: What the call raised, unchanged, or what a held call raised once the
            call returned.
        """
        try:
            result = fn(*args, **kwargs)
        except BaseException:
            if _state._calls_here.waiting:
                _run_held_unwinding()
            raise
        if _state._calls_here.waiting:
            _run_held()
        return result

    held_runner.__log_foundry_runs_held__ = True  # type: ignore[attr-defined]
    return held_runner


def _run_held_stop(deadline: float | None) -> None:
    """Runs a ``shutdown()`` that was held, with what is left of its own deadline (FR-004).

    Args:
      deadline: The held call's deadline, from its operation, or ``None``.

    Returns:
      None.

    Raises:
      BaseException: What the stop raises; see :func:`_shutdown_worker`.
    """
    _shutdown_worker(_remaining(deadline))


def end_command_swap(op: _Operation | None, change: FrameType | None) -> list[float | None]:
    """Ends a sink change and, if it is the registered taker, takes its deferred stops (FR-002).

    One section of :attr:`Runtime._deferred_lock`. It ends the operation the change published
    (:func:`close_command_swap`) and, when the registered taker is this change, deregisters it
    and takes the deadlines deferred to it. Both are found by the change's frame (``change``) as
    well as by the local the change bound its operation to, so an interrupt between the
    publication and that binding still leaves this call the operation to end and the
    registration to take: ``op`` is ``None`` there, and reading it alone left the taker
    registered for good (the execution review's ``p4_sweep.py``, rows 31 and 32).
    :func:`_merged_or_deferred` appends only to a running taker, under the same lock, so every
    deferral is taken by the change it was deferred to. An interrupt inside this section leaves
    only state :func:`_live_taker` reads as ended once the change's frame is gone. The section
    drops each operation's reference to the frame, which would otherwise keep the change's frame
    and every sink it named alive for as long as the operation is. ``config._sink_holder`` is
    cleared by the change's own outer ``finally``, not here, so an interrupt in this section never
    leaves the holder set.

    **A frame an audit hook refused is ``None``, and ``None`` matches nothing** (SPEC-112 FR-004).
    An operation that has ended has ``change`` ``None`` (this section clears it, and so does
    :func:`_live_taker`), so an unguarded identity test would end a stale operation and deregister
    a taker that is not this change's. With no frame, the change is still ended through the
    operation it bound, and the taker, when it is that operation, is still deregistered and its
    deferred stops taken, matched by the operation's identity; otherwise a ``shutdown()`` already
    deferred to the change would be dropped, never run. An operation published and never bound,
    with no frame, is found by neither and stays published: that residual needs a refused read and
    an interrupt in a window of a few bytecodes, and ``architecture.md`` §12 records it.

    Args:
      op: The change's published operation as the change bound it, or ``None`` when it published
        none (a re-entrant change) or was interrupted before binding it.
      change: The change's ``config._change_sink`` frame, or ``None`` when an audit hook refused
        the read (:func:`caller_frame`).

    Returns:
      The deadlines of the stops deferred to this change, for :func:`run_deferred_stops`; empty
      when it is not the taker.

    Raises:
      None.
    """
    deadlines: list[float | None] = []
    with _state._deferred_lock:
        published = _state._calls_here.published
        if (
            op is None
            and change is not None
            and published is not None
            and published.change is change
        ):
            op = published
        if op is not None:
            close_command_swap(op)
        taker = _state._deferred_taker
        if taker is not None and (
            (change is not None and taker.change is change) or (op is not None and taker is op)
        ):
            _state._deferred_taker = None
            taker.change = None
            deadlines, taker.deferred = taker.deferred, []
        if op is not None:
            op.change = None
    return deadlines


def run_deferred_stops(
    deadlines: list[float | None], until: float | None, *, unwinding: bool = False
) -> None:
    """Runs, on the changing thread, one stop for the calls deferred during its change (FR-002).

    Called by ``config._change_sink`` on every exit of a non-re-entrant change, after it has
    released ``config._sink_lock``, with the deadlines :func:`end_command_swap` took. The stop's
    timeout is what is left of the latest deadline among the deferred calls, or none if any of them
    was unbounded, cut at the end of the change's budget (``until``), so ``configure()`` keeps
    invariant 3's bound. It runs with ``detach``: a stop's timeout bounds its drain and its waits
    but never a ``close()``, so a deferred stop that closed a slow sink inline took ``configure()``
    to 10.01 s against a 5 s budget (the spec reviewer's ``fr002_bound.py``). A close that outlives
    the wait goes on on its closer thread and is counted in ``health().closing_sinks``; the next
    stop, or the exit drain, waits for it as a bystander.

    **A change that raises still runs them** (``unwinding``): a stop-signal setter that defers a
    ``shutdown()`` and then raises used to leave the deadline queued for the next, unrelated
    change, which then retired the library at once. While the change's exception unwinds, one the
    stop raises is absorbed and announced, never put in its place.

    Args:
      deadlines: The deferred calls' deadlines, ``None`` for an unbounded one.
      until: The ``time.monotonic()`` instant the change's budget ends, or ``None``.
      unwinding: Whether the change is ending in an exception.

    Returns:
      None.

    Raises:
      BaseException: What the stop raises, on a change that did not raise; see
        :func:`_shutdown_worker`.
    """
    if not deadlines:
        return
    bounded = [deadline for deadline in deadlines if deadline is not None]
    end = None if len(bounded) < len(deadlines) else max(bounded)
    if until is not None:
        end = until if end is None else min(end, until)
    timeout = None if end is None else max(0.0, end - monotonic())
    if not unwinding:
        _shutdown_worker(timeout, detach=True)
        return
    try:
        _shutdown_worker(timeout, detach=True)
    except BaseException as exc:
        _diag.absorbed(
            "running a shutdown() deferred to a sink change that raised",
            exc,
            "the change's own exception propagates",
        )


def _shutdown_worker(
    timeout: float | None = DEFAULT_SHUTDOWN_TIMEOUT, *, detach: bool = False, exiting: bool = False
) -> None:
    """Drains and closes every sink the library owes, backing ``shutdown()`` on both paths.

    The ``atexit`` drain handler binds :func:`_exit_drain`, which calls this function with
    ``exiting``, so the exit path gets the bounded form and its default (SPEC-027 FR-004) — an
    unbounded join in an ``atexit`` handler is a process that will not exit. With ``exiting`` it
    then closes, before its final graced wait and inside the same one closer grace, each sink handed
    to ``configure(sink=…)`` that nothing wrote to (:func:`_close_handed`, SPEC-112 FR-002); an
    explicit ``shutdown()`` never does. A later call closes what was armed since and stops a worker
    built since, on both paths.

    **One shape for both branches now** (SPEC-054 FR-003): move the count, stop whichever worker
    there is, run the closer, and grant the closer grace once at the end. The orphan branch and
    the worker branch used to reach two different closers and arrange the grace between them by
    hand, which is what let a worker-path ``shutdown()`` pay for an orphan close of a sink it
    never touched.

    ``_state.retirements`` is moved unconditionally and is the only latch, which is
    what makes ``health().retired`` truthful for a process that shut down without ever
    building a worker (SPEC-031 FR-006). No worker is created here to answer it: standing up a
    thread at exit to prove there is nothing to drain is pure cost, the same refusal
    :func:`_swap_sink` and :func:`_flush_worker` already make.

    ``_state._stop`` is set **before** delegating, so a sink parked in a backoff is released
    while :meth:`Worker.stop` is still draining rather than after it has given up waiting. A
    **late** worker holds a different event — its build refreshed the signal, because a set one
    would end its drain loop — so the section that retires it sets the event it actually holds,
    and ``stop`` sets it again. Measured without that: a 3 s backoff bounded the
    stop at 3.01 s, against 0.06 s with it.

    **The count and the worker read are one critical section** (SPEC-044 FR-001).
    Unlocked, a worker built between them sent this down the no-worker branch: the drain thread
    was never stopped and its sink never closed, while ``health()`` reported ``retired=True`` and
    later logs were delivered by a live worker with ``submitted_after_shutdown`` at zero.
    ``atexit`` recovered it in a process that exits; a frozen serverless container never does,
    which is the deployment this call exists for. Closing the read window alone only narrows it,
    so ``_shutdown_running`` stays raised for the whole of the no-worker branch and
    :func:`_get_worker` registers what it builds under the same lock — read and lowered in the
    last critical section, so there is no gap between the two.

    It is a **depth counter, not a flag**. Two concurrent ``shutdown()`` calls are documented as
    normal, and with a boolean the first to finish lowers it while the second is still running —
    measured, a worker built at that instant was registered nowhere and the second call returned
    having stopped nothing, which is the original defect verbatim.

    **Every wait of the worker's stop ends at this call's deadline** (SPEC-078 FR-005). A caller
    that won the claim passes its ``budget`` only for the expiry line; :meth:`Worker.stop` joins
    until the deadline :meth:`Worker.claim_stop` recorded. A caller that lost the claim passes
    what remains of its own deadline, which is what bounds its wait for the winner's drain, and
    a losing caller writes no expiry line, so no rendered text depends on it.

    **The stored state moves with the count** (SPEC-078 FR-003): :meth:`Runtime._move` is the
    last statement of the entry's critical section and of the count's move in the section that
    stops a worker built since the entry, the two sections of this call that change the
    retirement count.

    **The count moves a second time before a worker built since the entry is stopped**, under the
    same lock (FR-001), **when that worker is still live**. It recorded the already-incremented
    count at its build, so without the second move the call that stops it leaves it reading as
    *live*: delivering nothing, its next submission uncounted, and a later swap waiting a whole
    budget for a fence it cannot confirm. The move is conditional because two calls can now stop
    one worker — the stop that popped it as its late worker and another whose take declined for
    it — and the count moves once per worker as well as once per call: two concurrent no-worker
    ``shutdown()`` calls that meet one late worker leave ``retirements`` at 3, as they did before
    the decline existed. The same condition means a late worker an earlier call already retired
    is not counted again; :meth:`Runtime.live_worker` compares with ``>``, so nothing read the
    extra move.

    **A worker built since the entry is stopped in the worker branch's order: claim, retire and
    set at once, take, then join.** That is a late worker this call popped, or the
    :attr:`_Operation.publishing_worker` its take declined for (:func:`_take_declines`): the
    current signal was that worker's unset event. One critical section moves the count if the worker is still
    live, claims its stop with this call's deadline and sets its event, which is the current signal;
    after a decline the call then takes again at once, waiting on closes somebody else has in
    flight as a first pass does, so the owed sinks close on that set event **while the worker
    drains**, inside the call's budget, rather than after its join; then it joins the worker, and
    the final pass closes the worker's own sink, as the second pass always did. Joining first was
    measured: a 0.5 s close of the owed
    sink behind a late worker whose ``emit`` slept 3 s took ``shutdown(timeout=1)`` to 1.51 s,
    the close starting after the deadline, against 1.01 s in this order and 1.00 s to 1.01 s at
    ``864d71e5``, which closed that sink before stopping the worker. Setting the event in the
    section rather than inside :meth:`Worker.stop` is the same order as before, a few bytecodes
    earlier. The join passes the call's ``budget`` when
    it won the claim, as the worker branch does, so a late worker's expiry line names the
    caller's timeout rather than what was left of it. **No lock site and no** ``_move`` **site
    moved**: the section is the one that already retired a late worker, made conditional and
    reached by a decline too, so the pinned counts hold, and a shutdown that meets no build still
    takes in its first pass and pays three acquisitions, because a set signal never declines.
    An interrupt raised inside that section between the claim and the set leaves the event
    unset; it is a few bytecodes under ``_state._lock`` and is excluded rather than closed.

    **A final pass runs only when there is something for it to do** — the first waited on a close
    somebody else held or on another thread's mark (SPEC-116 FR-003), a worker built since the entry
    was stopped, or an orphan log reached a sink after the call's first take that the call did not
    take (SPEC-116 FR-005, #21) — and it never waits itself. A final pass run unconditionally
    defeats FR-002's two-caller criterion: the first caller, just out of its own inline close,
    re-takes the re-armed sink before the bystander returns from its wait. When only an orphan log's
    sink asks for the pass, it considers only those sinks, still owed and not held; a sink this call
    took that an orphan log then armed again stays owed, as before, and a sink a sink change armed
    that nothing wrote is the exit's (Andrew's ruling Q16). The pass runs once: a sink an orphan log
    reaches inside its own closes is left for a later call or the exit. The mark wait comes out of
    the same one closer grace as the bystander wait. The entry section records ``exiting`` on the
    operation, which is what lets the exit drain's final take close a sink another thread is still
    inside where a ``shutdown()``'s leaves it owed (FR-004), and lets the exit ignore marks on its
    own thread, which can only be leaked ones. **The loop runs at most two rounds.** A round with a worker
    to stop sets that worker's event, which is then ``_state._stop``; nothing replaces a set signal
    while a take is ahead (only a worker build refreshes it, and :func:`_get_worker` builds only
    while no worker exists) and nothing builds a second worker, so no later take of the call can
    decline. A round with none — the first pass only waited — can meet a decline in its final pass,
    from a worker built after the no-worker ``finally`` and before that take, and the second round
    then stops that worker. So a call makes at most four calls of :func:`_close_owed` — the first
    pass, a final pass that declines, the retake and the final pass, on that tail route — and at
    most one of them declines and takes nothing.

    **The closer grace is spent once per call** (SPEC-078 FR-002). Every graced wait of the call —
    the first pass's bystander wait and the graced join at the end — ends at the operation's one
    ``grace_end``, fixed by the first of them, after the inline close so SPEC-030's order holds.
    Two independently computed waits measured 4.00 s and 4.01 s against a 2 s grace at
    ``fda134a``. The graced join at the end runs on every path, as ``join_closers`` did, and spends
    nothing when no detached close is alive.

    **A live worker's stop is claimed here, before** ``_state._stop`` **is set** (SPEC-062
    FR-001). That event is the worker's own, and setting it is what cuts a backoff short, so the
    drain thread may wake and decide its next retry at once; :meth:`Worker.claim_stop` records
    this caller's deadline in the same decision that wins the once-only gate, inside this same
    critical section, so the wake finds the deadline and the join that follows belongs to the
    caller who recorded it. The verdict is passed to :meth:`Worker.stop`, which then joins or
    waits against this caller's own timeout. When the winner was the drain thread itself — a
    sink's ``emit`` calling ``shutdown()`` — it cannot join, so the next call from another thread
    takes the gate over in ``claim_stop`` with its own deadline and joins instead (SPEC-068
    FR-006). Nothing here changes for it: the closer leaves the sink a live drain thread may
    still be inside, which on that call is the caller's own thread, and the closer grace still
    applies, so that call can wait on a swapped-out sink's close though it never waits on its own
    thread. A worker built since the entry is claimed the same way, in the section that retires
    it, before that section sets the different event it holds, and the verdict is passed on.

    **The draining token** (SPEC-077 FR-002) is this call's :class:`_Operation`, added to
    :attr:`Runtime._stops_running` in the first critical section, before ``_stop`` is set, and
    discarded in the outer ``finally`` once the graced join has returned, so
    :attr:`Runtime.state` reads ``DRAINING`` for the whole body on both branches, the stop of a
    worker built since the entry and the later ``_close_owed`` passes included — and is never
    left there by an exception. The discard takes no lock: it is one ``set.discard``, so the
    token adds no acquisition to this call's pinned count.

    **Where it sets the signal it also sets every sink's own** (SPEC-098 FR-002,
    :func:`_set_every_signal`), in the same section, after its token is in
    :attr:`Runtime._stops_running`: every event the library made is set, a first offer made
    while the token is there creates its event set, and a ``configure()``'s clear of a sink's
    event, which checks the tokens under the same lock, either ran wholly before this set or
    finds the token and clears nothing. The section is the one both branches share, and the
    ``atexit`` drain runs this function, so every shutdown sets them, in a forked child the
    child's copies. Each stays set for whatever is delivered after the stop, until a
    ``configure()`` installs its sink again.

    **Before it drains, it waits for every swap in flight to take its decision**, within the
    closer grace (:func:`_await_swap_decisions`), from a snapshot read in the entry's critical
    section (:func:`_swaps_to_await`). A swap between its retarget and its decision has installed
    a sink it has not yet armed, and a drain there returned with that sink open. The wait sits
    at the head of each branch — on the worker branch before ``worker.stop``, on the no-worker
    branch as the first statement inside its ``try``, so an interrupt during the wait still
    lowers ``_shutdown_running``. A swap that starts after the entry finds the worker retired and
    meets the drain at its own entry (SPEC-078 FR-004); the one not covered is a swap that starts
    after the entry and retargets a late worker built during a no-worker shutdown, where the
    displaced sink is still closed once and the installed one may be left for the exit. A swap
    the wait gave up on is announced only after the call's last take, by
    :func:`_announce_unsettled`, and only if it had still not decided by then: one that decides
    during the drain has its sink closed by this call. Each swap announced gets one of two lines:
    that a take took the sink it installs for closing, where a take withheld it after seeing the
    worker retired and the record no longer owes that sink, or else that the sink may be left
    open until the process exits.

    **A stop made from inside a running command never waits on it** (SPEC-097 FR-002). At its
    entry :func:`_merged_or_deferred` decides whether this call runs at all: one made on a stop's
    own thread, or on a ``log-foundry-`` thread while a stop runs, is merged into that stop and
    returns at once; one made on the thread changing the sink, or on a ``log-foundry-`` thread
    while a change is in flight, is deferred to that change's end and returns at once. The change
    then runs one stop for every call deferred during it with ``detach``, so that stop closes
    nothing on the changing thread: every close it takes is detached and waited for only within
    its closer grace, which the change's budget bounds.

    **A stop made inside a library lock section is held** (SPEC-097 FR-004), and that test comes
    first: a signal handler or a finalizer that interrupted the library on this thread would wait
    on a lock the thread holds, for good. The call is recorded on the thread with its deadline
    and returns; it runs, with what is left of that deadline, at the end of the public call the
    thread was in. A stop runs every call held on its thread before it begins, so a held
    ``configure(sink=...)`` runs while the worker is still live and its sink is closed by this
    stop, never left after the drain it would race. The calls held during the stop run at the end
    of the first public call the stop's thread finishes: normally that is this stop, so they run
    once it is over, here as well as at the end of ``shutdown()``, because the exit drain runs this
    function directly; but a sink's own code that the stop runs on its thread, an inline ``close()``
    that logs, say, makes a public call of its own, and that call runs them while the stop is still
    in progress. No close pass follows them: the only held call that could arm a sink is a held
    ``configure(sink=...)``, and run after a stop it finds no live worker and nothing owed and arms
    nothing, as a plain ``configure(sink=...)`` after ``shutdown()`` does. Held during the exit
    drain, it runs after the exit's closes of handed sinks, so the sink it hands is not closed.

    Args:
      timeout: Seconds to wait for the drain, or ``None`` to wait indefinitely.
      detach: Whether this is the stop a sink change runs for the calls deferred during it: it
        is neither merged nor deferred, and every close it takes runs on a closer thread.
      exiting: Whether this is the exit drain (:func:`_exit_drain`), which then closes the handed
        sinks nothing wrote to (SPEC-112 FR-002).

    Returns:
      None.

    Raises:
      BaseException: A ``KeyboardInterrupt`` or ``SystemExit`` raised by an inline ``close()``
        (:func:`_close_owed`).
    """
    op = _Operation(_Op.STOP, timeout)
    if not detach:
        if in_section():
            hold(functools.partial(_run_held_stop, op.deadline))
            return
        if _merged_or_deferred(op.deadline):
            return
        _run_held()
    op.detach = detach
    claimed = False
    completed = False
    try:
        with _state._lock:
            _state._stops_running.add(op)
            _state.retirements += 1
            worker = _state.worker_exists()
            if worker is None:
                _state._shutdown_running += 1
                op.late_possible = True
            else:
                claimed = worker.claim_stop(op.deadline)
            op.exiting = exiting
            _state._stop.set()
            _set_every_signal()
            swaps = _swaps_to_await()
            _state._move()
        late_worker: Worker | None = None
        waited = False
        if worker is not None:
            _await_swap_decisions(op, swaps)
            worker.stop(op.budget if claimed else _remaining(op.deadline), claimed=claimed)
            waited = _close_owed(op)
        else:
            try:
                _await_swap_decisions(op, swaps)
                waited = _close_owed(op)
            finally:
                with _state._lock:
                    late_worker = _state._late_worker
                    _state._late_worker = None
                    _state._shutdown_running -= 1
                    op.late_possible = False
                    reached_untaken = any(key not in op.took for key in tuple(op.reached))
                    if (
                        late_worker is None
                        and not waited
                        and op.publishing_worker is None
                        and not reached_untaken
                    ):
                        op.drained = True
        stopping_worker = late_worker if late_worker is not None else op.publishing_worker
        asked = waited or stopping_worker is not None
        untaken = frozenset(key for key in tuple(op.reached) if key not in op.took)
        only = None if asked else untaken
        again = asked or bool(untaken)
        while again:
            if stopping_worker is not None:
                with _state._lock:
                    if _state.live_worker() is stopping_worker:
                        _state.retirements += 1
                        _state._move()
                    claimed = stopping_worker.claim_stop(op.deadline)
                    stopping_worker._stop.set()
                if op.publishing_worker is not None:
                    _close_owed(op)
                stopping_worker.stop(
                    op.budget if claimed else _remaining(op.deadline), claimed=claimed
                )
            op.publishing_worker = None
            _close_owed(op, bystander_wait=False, only=only)
            only = None
            stopping_worker = op.publishing_worker
            again = stopping_worker is not None
        _announce_unsettled(op)
        if exiting:
            _close_handed(op)
        _state._closes.wait_graced(op, None)
        _check_ledger()
        completed = True
    finally:
        _state._stops_running.discard(op)
        if not detach and _state._calls_here.waiting:
            if completed:
                _run_held()
            else:
                _run_held_unwinding()


def _check_ledger() -> None:
    """Reports, once per distinct count, events the ledger cannot place (SPEC-088 FR-003).

    It runs at the end of every ``shutdown()``, after the drain has been joined or the wait has
    expired and the closes have run, and it reports rather than raises: invariant 1 forbids an
    imbalance reaching the application, and a fault in the check itself is absorbed and announced
    by type. The number is ``unaccounted`` (:func:`log_foundry.worker._read_ledger`), the same
    number every ``health()`` call computes, and the line names counts only. It is written when
    the number is above zero and differs from the last one announced, since a warm container may
    shut down on every invocation and the same imbalance announced each time is noise.

    It asserts nothing about ``open_spans``: a ``shutdown()`` from inside a traced function, or a
    daemon thread inside one at interpreter exit, leaves events legitimately buffered.

    **The once-per-count decision is made under the ledger's registration lock** (diff review
    frame 1), the reading and the check-and-set of ``_ledger_announced`` together, so two
    ``shutdown()`` calls racing over one imbalance write one line between them; read and written
    without a lock, both could pass the check before either recorded the count. That lock is the
    leaf every reading already takes once per pass, and re-entrant, so the reading inside it
    takes it again; it is not on the accept path's fast case, which a thread holds only for its
    first credit. The line itself is written after the lock is released, so a wedged stderr holds
    no lock.

    **The count is a snapshot, so it passes ``running_total=True``** (SPEC-103 diff review frame
    2). A sink that calls ``shutdown()`` from its ``emit`` during the exit reaches this inside an
    exit fold window, where summing snapshots overstated the imbalance: measured, ``lost 123``
    folded from three lines against a true 42. ``tests/test_diag.py`` holds this site on the
    snapshot roster.

    Args:
      None.

    Returns:
      None.

    Raises:
      None.
    """
    from log_foundry import _ledger

    try:
        with _ledger._registry.lock:
            unaccounted = _ledger_reading().ledger.unaccounted
            if unaccounted <= 0 or unaccounted == _state._ledger_announced:
                return
            _state._ledger_announced = unaccounted
        _diag.lost(
            "event",
            unaccounted,
            "the event ledger does not balance at shutdown(): these are in no term; "
            "health().events.unaccounted counts them",
            running_total=True,
        )
    except Exception as exc:
        _diag.absorbed("checking the event ledger", exc)


def _restart_ledger_after_fork() -> None:
    """Starts a forked child's ledger as what the child holds (SPEC-088 FR-005).

    The child holds the events still buffered on the spans it inherited, and nothing else of the
    parent's: its worker starts a fresh queue and fresh counters, and a parent's loss is not the
    child's. So the ledger restarts with ``accepted`` and ``open_spans`` both at the parent's
    ``open_spans`` and every other term at zero, the two loss counters included, which until now
    a child reported as its own (``p15_fork_child_counters.py``). Spans that were open on other
    threads of the parent are in that count and nothing in the child will close them; that
    over-read is recorded in ``architecture.md`` §13.

    It runs on the child's only thread, before the worker is rebuilt, so no new drain thread can
    register a cell in the parent's registry first. It reads the inherited cells without the
    registration lock, which a parent thread may have held at the fork, as one immutable pair; the
    loss counters are zeroed under ``_loss_lock``, which the roster has already replaced in the
    child, so the write-site rule needs no shape of its own for it.

    Args:
      None.

    Returns:
      None.

    Raises:
      None.
    """
    from log_foundry import _ledger, decorator

    held = _ledger.open_spans_unlocked() - decorator._in_span_lost
    _ledger.restart_in_child(max(0, held))
    with decorator._loss_lock:
        decorator._orphan_lost = 0
        decorator._in_span_lost = 0
    _state._ledger_announced = 0


def _take_declines(op: _Operation, worker: Worker | None) -> bool:
    """Whether *op*'s take must first stop the worker whose unset event is the current signal.

    **A stop never takes the owed record while the process's current signal is an unset event
    published by the worker built since its entry.** :func:`_close_owed` takes nothing when this
    is true, records the worker as :attr:`_Operation.publishing_worker`, and
    :func:`_shutdown_worker` retires it, sets its event — the current signal — takes again while
    it drains, joins it, and makes its final pass. So a worker built in a stop's tail, before
    that stop's last take, is stopped by that stop rather than left delivering after it returns.

    **Its first reason is gone** (SPEC-098). It was written because a hand of "the current
    signal" — a settle, a ``flush()`` under another thread's hand token, a deferred payment —
    could deliver that unset event to a sink the take was about to close, and the close then
    waited on an event no stop had set (measured at ``864d71e5``, 4.00 s inside
    ``shutdown(timeout=1)``). No hand delivers the worker's event to any sink now: each sink holds
    its own, which the stop's entry set. What remains is the stop of the worker built since the
    entry; whether that still needs the decline is left to the spec that deletes the command
    path's other half (``docs/decisions/sink-lifecycle/``, "The command path's deletion half waits
    for a spec that needs it").

    At most one event is ever published after a stop's entry, because :func:`_get_worker` builds
    only while no worker exists and nothing but a fork resets the worker: the build's. Each term
    is needed:

    - ``op in _state._stops_running``: the take is a running stop's, in this process. A forked
      child empties the token set, so a stop continuing on a child's thread never declines and
      never stops the child's own worker; that continuation's closes may then meet the child's
      unset signal, which is excluded rather than closed.
    - ``not stop.is_set()``: an event set already cuts the close short, so nothing is owed. This
      is what keeps the decline off every ordinary shutdown, whose entry set the signal and which
      no build since has replaced.
    - ``worker is not None and worker._stop is stop``: the unset signal is the worker's own, so
      setting the worker's event sets the signal. Without it a take facing an unset signal some
      other writer published would decline, set an event that is not the signal, and decline
      again on every retake. No such writer exists today, since every refresh is gated off while
      a take is ahead; the term is the loop's termination guard rather than a filter that fires.

    Callers hold ``_state._lock``.

    Args:
      op: The ``STOP`` about to take.
      worker: The worker the take's section read, or ``None``.

    Returns:
      Whether the take must take nothing and leave the worker to the stop.

    Raises:
      None.
    """
    stop = _state._stop
    return (
        op in _state._stops_running
        and not stop.is_set()
        and worker is not None
        and worker._stop is stop
    )


def open_command_swap(
    budget: float | None, installing: Sink, change: FrameType | None
) -> _Operation:
    """Publishes a sink change in flight before its config write, taking no state lock (FR-001).

    ``config._change_sink`` writes the new sink to the config before :func:`_swap_sink` reaches
    its first critical section, and a ``shutdown()`` landing between the two used to read no
    swap in flight, take the sink an orphan log had just armed, and close it, after which the
    swap armed it again. Publishing the change's operation here makes that ``shutdown()`` meet it
    as it meets a swap today: it waits, within its closer grace, for the change to decide, and a
    ``_close_owed`` take that takes ``installing`` marks the change ``withheld``.

    The token is added by one ``set.add`` with no lock, as every token is discarded, so this adds
    no acquisition of ``_state._lock`` to ``configure()``'s pinned count
    (``tests/test_runtime_state.py``). :func:`_swap_sink` takes the same operation from this
    thread and sets its budget from what the wait for ``config._sink_lock`` left. The operation
    records the change's frame first and is published on this thread before its token is added,
    so an interrupt at any point leaves what was published findable by that frame
    (:func:`end_command_swap`).

    **The change registers as the taker of deferred stops** when no running change is registered
    (:func:`_live_taker`), in one section of :attr:`Runtime._deferred_lock` (FR-002). A
    ``shutdown()`` defers only to a running taker (:func:`_merged_or_deferred`), and only the
    taker's own end takes what was deferred to it. A change that is not the taker (a re-entrant
    one publishes nothing, and a second, unserialized change finds the first running) has no stop
    deferred to it: a ``shutdown()`` made there runs as it did before SPEC-097, inline or merged
    into a running stop.

    **A change with no frame is published and never registered** (SPEC-112 FR-004). An audit hook
    that refuses ``sys._getframe`` leaves ``change`` ``None``. Publication needs no frame, so the
    operation is still published and a ``shutdown()`` landing between the config write and the
    swap still waits for it (SPEC-097 FR-001). Only the registration is skipped, because a taker
    counts only while its frame is on its thread's stack: a ``shutdown()`` made inside such a
    change runs as before SPEC-097 FR-002, inline or merged into a running stop.

    Args:
      budget: The change's swap budget, replaced by :func:`_swap_sink` with what is left of it.
      installing: The sink the change installs.
      change: The change's ``config._change_sink`` frame, or ``None`` when an audit hook refused
        the read (:func:`caller_frame`).

    Returns:
      The operation, already in ``_swaps_running``.

    Raises:
      None.
    """
    op = _Operation(_Op.SWAP, budget)
    op.installing = installing
    op.change = change
    _state._calls_here.published = op
    _state._swaps_running.add(op)
    if change is not None:
        with _state._deferred_lock:
            if _live_taker() is None:
                _state._deferred_taker = op
    return op


def close_command_swap(op: _Operation) -> None:
    """Ends a sink change :func:`open_command_swap` published, and drops its sink (SPEC-097 FR-001).

    Sets the operation's ``decided`` event, so no ``shutdown()`` waits on a change that has
    returned, discards its token lock-free, and clears ``installing``, so a published operation
    never keeps a superseded sink alive after its ``configure()`` (SPEC-081 FR-001's bound).

    Args:
      op: The change's operation.

    Returns:
      None.

    Raises:
      None.
    """
    if _state._calls_here.published is op:
        _state._calls_here.published = None
    op.decided.set()
    _state._swaps_running.discard(op)
    op.installing = None


def _swap_sink(new_sink: Sink, timeout: float | None = DEFAULT_SWAP_TIMEOUT) -> None:
    """Retargets delivery at a new sink, backing a late ``configure(sink=...)``.

    **One function over one record** (SPEC-054 FR-003). It was two branches keeping two records
    in step, plus ``_adopt_declined_swap`` to re-home a sink the worker refused mid-swap; with
    one record the branches differ only in whether there is a drain to fence.

    With a live worker it calls :meth:`Worker.retarget`, which drains, reassigns and fences, and
    reports what it did. The owner then arms ``new_sink`` **whether or not the worker adopted
    it** — which is what ``_adopt_declined_swap`` was for, with nothing left to adopt — unless a
    stop's take withheld it, and decides the old sink. **A withheld change arms nothing where
    nothing can write** ``new_sink`` **again** (SPEC-108 FR-001): after a ``declined`` retarget,
    as since SPEC-097, and where the take that marked it saw the worker it retargets already
    retired (:attr:`_Operation.withheld_saw`), since that worker was claimed in the section that
    retired it and cannot write the sink the take closed. A take that saw no worker, or saw it
    unretired, keeps an arm, because that worker may still write it: a worker built after a
    no-worker stop's first take, or a forked child's worker in a stop the child continues. And
    a withheld change still arms ``new_sink`` whenever its section cedes a kept sink into that
    sink's graph, because a ceded sink is closed only through its owed holder. So no withheld
    decision leaves a live worker's sink owed by nothing, and every reader of "in use" that
    reads the owed record keeps its answer.

    **Wherever a withheld change arms, it records a withheld arm** (SPEC-119 FR-001,
    :meth:`_CloseRegistry.arm_withheld`). The take that withheld it already closed ``new_sink``,
    so an ordinary arm closed it a second time at one write count: the residual, where nothing
    wrote it again, and the cede cost, where the section ceded a kept sink into it. A withheld arm
    keeps ``new_sink`` owed, but owes it no close of its own until something writes it, and
    records the kept sinks the section cedes with it, so a take that takes it closes those in its
    place. Leaving ``new_sink`` unowed instead, with the worker re-arming it at its next write, was
    built and measured, and fails: a sink owed as a root beneath it was then closed under the
    worker's write through it, by the stale loop and by the closer's pass-over, both of which read
    "in use" from the owed record.

    - **fenced** — the worker confirmed its drain reached the new sink, so nothing *of the
      worker's* can still be inside the old one. Where :meth:`Runtime.held` also says nothing
      else is, it leaves the record and is released detached, joined to this call's budget — or,
      when the graph this call installs still holds it, it is ceded instead and closes nothing
      here (SPEC-087 FR-001).

      **The ``held`` term is not redundant with the fence**, and leaving it out is a second close
      running *concurrently* with a first. ``retarget`` takes the old sink out of the worker's
      own held set when it confirms the fence, and this branch then re-takes ``_lock``; in that
      gap the sink is owed and no longer held, so a concurrent ``shutdown()`` takes it, registers
      it and starts closing it. The registry hands this branch back that *same*
      registration — it is one per sink by design — so the detached release starts a second
      closer into a ``close()`` already in flight. Measured with an injected preemption point at
      two overlapping closes, and at 13 of 120 seeds unforced against a 2 ms ``close()``;
      ``sinks/base.py`` documents tolerance for a *sequential* second close, never two at once.

      **The** ``owes`` **term is the same gap's other half.** A shutdown in that gap whose take
      has already *finished* — it found the old sink owed and unheld, took it and closed it
      inline — leaves nothing in flight for ``held`` to see, and the take this branch used to
      make popped the absent sink with a default and released it a second time on
      ``log-foundry-sink-close`` (measured at ``624d817f``, 20 of 20 forced runs, and the same
      for the exit drain). So the old sink is released only while the record still owes it
      (:meth:`_CloseRegistry.owes`). Skipping the release cannot leave it owed by nobody. The
      worker's sink is always armed — the build arms it, this function arms what it installs
      unless a stop's take already took that sink (SPEC-108), a forked child re-arms
      ``worker.sink`` — and it leaves the record only by a take whose taker performs the close:
      the closer's guard passes over only a sink lying beneath one still in use and puts it back,
      and :meth:`_CloseRegistry.cede` is made only here, of a kept sink, in the section that arms
      the graph holding it (a withheld change arms it, withheld, whenever it cedes), which is never
      the worker's current sink. So "not owed" here means "taken", never "never armed".
    - **unfenced** — the drain could not be confirmed within the budget, so the old sink stays in
      the record and the worker keeps it among the sinks it may be inside. A later ``shutdown()``
      that finds the drain thread ended closes it (SPEC-050 FR-004); ``incomplete_swaps`` counts
      it, as before.
    - **declined** — the worker retired mid-swap and keeps its old sink forever (SPEC-033 FR-002),
      or retired after it had reassigned, when the shutdown that retired it had already taken
      the displaced sink from the record (:meth:`Worker.retarget`); a retirement after the
      reassign that left the displaced sink owed is reported ``unfenced``. Either way the old sink
      is left to the record — owed for the exit, or already taken by that shutdown — and the new
      one is armed anyway, because it is what ``configure()`` installed and the orphan path will
      deliver to it — SPEC-035 FR-003's guarantee that a declined sink is owned by *somebody*.
      ~~Armed anyway~~ — refined by SPEC-097 FR-001 and SPEC-108 FR-001: not where a stop's take
      already took it (``withheld``), unless the section cedes, since then nothing it owes is
      lost and the stop closed it; and where it cedes, armed withheld (SPEC-119 FR-001).

      Not arming it was tried and is wrong. It looks like the uniform rule — a sink is armed when
      something takes responsibility for delivering to it — and it satisfies FR-002's "never two
      for one write-epoch" at one reachable site: an orphan log arms the new sink while the swap
      is in flight, a racing ``shutdown()`` closes it, and arming it again on the decline buys a
      second close with nothing written in between. But it costs the guarantee outright, which
      three shipped tests hold: a declined sink that nothing arms is closed by nobody. So the
      redundant close stands, and it is the case FR-002 already enumerates — *a live target is
      closed at exit whether or not anything was written since it was installed*, which is the
      worker path's rule and the reason ``sinks/base.py`` asks for an idempotent ``close()``.

    Every **other** owed sink — neither the old one nor the new one, and not one
    :meth:`Runtime.held` says something may still be inside — is released detached and joined
    to the budget, on both branches. That is the swap superseding sinks nothing is delivering to
    any more.

    The ``held`` term is load-bearing and was not in the first draft of this function. Under one
    record a sink the worker swapped out **without a confirmed fence** is still owed *and* still
    among the sinks its thread may be inside, so a later ``configure()`` would find it "neither
    the old nor the new one" and release it under a live drain thread — which is SPEC-033
    FR-002's measured defect arriving at a new site. Two records hid it, because the stranded
    sink lived on the worker and this loop only ever saw the orphan one. Reproduced by
    ``tests/test_owed_closes.py::test_a_stranded_sink_re_armed_on_the_orphan_path_is_closed_once``
    at ``A.closes == 2``.

    With **no** worker there is no drain to fence, and ``new_sink`` is armed **only when something
    was owed**, and not when a stop's take withheld it, unless this section cedes a kept sink into
    its graph (SPEC-097 FR-001, SPEC-108 FR-001), in which case it is armed withheld (SPEC-119
    FR-001). A ``configure(A)`` then ``configure(B)`` with
    nothing ever written must arm nothing, which is FR-002's arming rule: a configured sink
    nothing wrote to is never owed a close. Such a sink, handed as ``sink=``, is closed at exit
    instead (SPEC-112 FR-002, :func:`_close_handed`). On the worker branch it is a worker's
    *adoption* that arms a sink, and there is no adoption here.

    Every discharge from the record and the registration that replaces it happen in **one**
    critical section under ``_state._lock``, so a preempted orphan emit cannot re-arm a sink this
    call takes in a gap where it is neither owed nor in flight (FR-003). The one sink that leaves
    the record with neither is a kept one, ceded in the section that arms the graph holding it,
    which is what owes its close (SPEC-087 FR-001); a withheld change arms that holder, withheld,
    whenever it cedes, for this reason (SPEC-108 FR-001, SPEC-119 FR-001).

    **During a drain with no live worker it declines at entry, while the drain still has a take
    ahead of it** (SPEC-078 FR-004, :meth:`Runtime._take_ahead`): no retarget, no close and no
    arm, from its first critical section. Until its last take the drain in progress owns every
    owed close, and at ``fda134a`` a swap landing there — after the worker's stop had retired it —
    released the worker's sink detached once its drain thread had ended (measured: A's close ran
    on ``log-foundry-sink-close``, a daemon joined only for the grace and killed at exit wherever
    it has reached, the SPEC-028 objection SPEC-030 and SPEC-046 keep the live sink's close inline
    to avoid) and armed the new sink, which the drain then closed though nothing had been written
    to it. The config already names the new sink, and the first event that reaches it arms it as
    any orphan log does. **A live worker in the drain still swaps**: a late worker the drain will
    stop, or one built in the drain's tail that it will not, which delivers (SPEC-044 FR-001);
    declining there would leave a live worker on the old sink with no ``incomplete_swaps`` and no
    line — the lost configure this function's ``Raises:`` disowns. **After the drain's last take
    the swap runs its no-worker branch as before**: a sink armed since — an orphan log re-arming
    the drained sink, say — is taken by nothing left in that call, so declining there left it owed
    and open after the shutdown returned, where this branch releases it detached and arms the new
    one. A swap that entered before the drain is past this check and finishes by the rules above,
    where its retarget declines unless it had already reassigned, and the drain waits for its
    decision before it takes (see the paragraph on ``decided`` below).

    **It is correct for one swap at a time, and its one caller holds ``config._sink_lock``** so
    that two are never interleaved. The decision after the retarget — arm the new sink (unless a
    stop's take withheld it), release the one displaced — is taken on what this call's retarget
    saw, and a second swap retargeting in between makes that stale: the worker went A to C and
    then C to B, B's swap closed C as the sink it displaced, and C's swap then re-armed C, which
    the exit closed again with nothing written in between (measured in 10 of 50 runs at
    ``641dfc86``, and 0 of 100 with the lock). The stale-sink loop above is the second route: B's
    swap found A, displaced and no longer held, still owed and released it, and C's swap then
    released A as the sink it displaced.
    Re-checking that decision here was rejected: an unfenced second swap leaves its displaced sink
    for a later ``shutdown()``, so a first swap that skipped arming a sink no longer current would
    leave that sink owed by nobody, and each further guard of that kind answers one interleaving.
    The lock makes the pair the sequential case this function already gets right. A call whose
    wait for it outlasted the budget still runs here alongside the holder, announced. **The**
    ``owes`` **term on the fenced branch is not that re-check**: skipping an *arm* can orphan a
    sink, because nothing else may arm it, while skipping a *release* of a sink the record no
    longer owes cannot, because a sink the worker delivered to leaves the record only by a take
    whose taker closes it (the bullet on the fenced branch says why a cede never applies there).
    On the unserialized pair it makes the second route close A once, and a second swap that
    retargets B to C before B's swap has armed B finds B not owed and skips it; B's own swap then
    arms B, so B is closed once, later, instead of twice. **SPEC-108's keyed withhold is not
    that re-check either**: it skips an arm only where a stop's take closed the sink and the
    worker it retargets, retired, can never write it again, so no sink it skips is owed by nobody.

    **It keeps every sink the graph it installs still holds** (SPEC-087). Before its first
    critical section, with no lock held, it reads that graph once (:func:`_installed_graph`):
    the sink it is handed and every sink beneath it, by identity, from its argument alone and
    never from the configuration. An owed sink in that graph is **kept**. Where the swap would
    have released it — a stale sink, or the displaced sink once its fence is confirmed — it is
    ceded instead (:meth:`_CloseRegistry.cede`): it leaves the record with no close and is a
    member of the installed graph and nothing else, closed when that graph is released, by its
    forward. The cede is made in the section that arms the holder: the first with no worker, and
    the one after the retarget with one, where a kept stale sink the first section left joins
    too, on every verdict, since that section arms ``new_sink`` whenever it cedes, a withheld
    change included, withheld (SPEC-108 FR-001, the cede exception; SPEC-119 FR-001); a retarget
    that
    raises makes no second section and leaves it owed, as before. One displaced without a
    confirmed fence, one a retired worker keeps and one that is held stay in the record as
    before, where the worker's own record still names them. Out of the record matters: five
    readers decide by the identity of the worker's top-level sink, and to each a kept sink left
    owed as a root was one nothing is using while the drain thread is inside it through the
    wrapper — measured, an expired ``shutdown(timeout=0.3)`` closed it under that thread.

    **It attaches every written sink in the graph it installs** (SPEC-101 FR-001), right after
    that read and before its first critical section: a sink this process armed that lies beneath
    a caller's wrapper in that graph is attached to the closest one (:func:`_attach_written`), so
    the library closes it after each close of that wrapper it makes. **And every cede attaches the
    sink it cedes** (SPEC-119 FR-004, :func:`_attach_ceded`), in the cede's own section, from the
    caller's wrappers and their graphs read once before the first section
    (:func:`_cede_holders`): a member armed after that read, which the first attach could not
    see, is attached all the same, where the written record shows this process wrote it. Without
    that a caller's wrapper that does not close its member left the member written and never
    closed (§12 #38). In the stale take, a stale
    sink lying beneath a stale caller's wrapper the same take releases is ordered behind it
    instead of being handed a closer of its own (:func:`_order_after`), from the graphs read
    before the section; one whose graph was not read is not ordered. Each ordered sink is taken
    and attached in a loop of its own, after the take's ``took`` and before any release starts a
    thread.

    **Every release it starts carries one decision's keep** (:class:`_Keep`): the installed graph,
    the sinks the record still holds after the section's takes (worked out under the lock before
    anything is taken, because each take stays inside its own ``release`` call), and one map of
    what this call closes, shared by both sections, into which every take of a section is
    recorded before that section's first release starts a thread. A shipped wrapper's forward
    made in a detached close then skips a sink that is kept, still held by a sink in the record,
    or already closed by this call. That is what stops the reverse direction: there the sink
    released is the outgoing wrapper, which the new graph does not reach, and it was the
    wrapper's forward that closed the live sink.

    **The stale take takes first, then reads the marks, then builds its decision** (SPEC-116
    FR-002). Every stale sink the loop chose is taken; the marks are read again and each marked
    one is put back (:func:`_put_back_ordered`), with every other taken stale sink that lies
    beneath it in the graphs this call already holds; only then are the keep and the order built
    and any release started, so a marked stale sink is never handed off and is left owed for a
    later call, as a sink a drain thread is inside already is. The fenced branch reads the marks
    after its take of the displaced sink and puts it back if a mark names it. A swap never waits
    on a mark (FR-003). Each take sits in a ``try`` whose handler puts back what an interrupt cut
    off before it was handed to a closer or put back; the line that hands each close off is the
    residual, the shape :func:`_close_owed` accepts for its own.

    **Both take sites settle a sink under a withheld arm** (SPEC-119 FR-003,
    :meth:`_CloseRegistry.settle`), after the marks' read and before the keep and the order: its
    take is discharged with no close and the members recorded with it are taken in its place,
    their own marks read after their takes. In the stale loop a member the installed graph keeps,
    or one lying beneath a sink in use, goes back to the record as a root, not ceded there, since
    a cede is made only in the section that arms its holder; on the worker branch that section's
    ``joins`` then cedes a kept one, and on the no-worker branch it joins ``joining``. The fenced
    branch folds the kept members of a withheld displaced sink into ``joins`` before its arm
    decision instead, because its take follows the arm in the same section; the settle then finds
    them ceded. Each settle keeps its take site's interrupt handling: the settled sink leaves the
    list the handler puts back from with no call between, so an interrupt after it finds that sink
    neither owed nor in flight.

    **The stale take takes only the sinks it read** (SPEC-119 FR-005). It orders a member behind
    its caller's wrapper only by the graphs read before the first section, so a sink armed into
    the record after that read was neither ordered nor ordered behind, and its close could overlap
    its wrapper's (§12 #61). The loop now takes only a sink in its pre-section snapshot of the
    record, ``owed_now``, by identity, and leaves a sink armed after the read owed, for a later
    ``shutdown()`` or swap that reads its graph; a kept one is still ceded, since a cede closes
    nothing. The read covers the members recorded with each withheld sink in the snapshot, and
    runs whenever the take could hold two or more sinks counting them.

    **The stale take passes over a sink lying beneath one still in use** (SPEC-087 FR-003). A kept
    sink can be armed again as a root after a swap kept it: by a log with no span that read the
    configured sink before the swap, or by :func:`rearm_if_released`. So when the record holds more than one sink, the graph of each is read before the
    first section, with no lock held, and the stale loop leaves owed a sink lying in the graph of
    the worker's current sink or of one :meth:`Runtime.held` says something may be inside; where
    such a sink was armed after the read, every stale sink is left (:func:`_lies_beneath`). Kept
    is tested first, so a sink both kept and beneath one in use is ceded, which both its holders
    then account for. The record is read for that walk without the lock, as one
    ``list(...values())`` of a builtin ``dict``, which runs no Python code and so cannot see the
    dict change size under it. That is safe because the snapshot only decides which graphs to walk:
    the critical section re-reads the record under ``_state._lock`` for every decision it makes,
    and a sink armed after the snapshot has no graph, which the guard reads as unknown. **Every
    read of the record that calls** :meth:`Runtime.held` **inside a section iterates a snapshot
    too**: ``held`` enters the close registry's lock section, where a signal handler can land and
    make an orphan log on this thread, which re-enters ``_state._lock`` and arms a sink, and a
    comprehension over the live dict then raised ``RuntimeError: dictionary changed size during
    iteration`` out of ``configure()`` (found by SPEC-097's re-entry sweep once SPEC-098 deleted
    the earlier first entry of that section).

    **A shutdown waits for this call's decision** (:func:`_await_swap_decisions`). Between the
    retarget and the decision the sink installed is the worker's but not yet owed, so a
    ``shutdown()`` taking the record there drained into it and returned with it open (measured at
    ``624d817f``: six events delivered, never closed). The decision is published on the token's
    ``decided`` event, set right after the last critical section — the decision on the worker
    branch, or the absorbed retarget exception; the first section on the no-worker branch — and
    before the closers are joined. Set after the join instead, a shutdown would wait out this
    call's slow detached closes before it drains: the grace would be spent ahead of the drain, a
    close slower than the grace would make it write a false ``pending`` line saying the change
    had not taken effect, and the drain and the take would start that much later. The
    ``finally`` sets it again, so no exit leaves a shutdown waiting on it.

    **With no worker, the new sink is handed its stop signal after the first section**, with no
    lifecycle lock held, and before the closers are joined. Its setter is the sink's own code, and
    a setter calling ``configure()`` back waited on the lock its own thread held. The caller's
    ``config._sink_lock`` is still held across the hand, so that ``configure()`` is re-entrant in
    ``config._change_sink``'s sense: it tries the lock once, swaps unconfirmed and says so. Handing after
    the section, rather than before it, gives that re-entrant ``configure()`` the state this call
    has fully landed: it releases ``new_sink`` as stale and arms its own, which is what the two
    calls made in sequence do. Handed before, this call's section would then find the re-entrant
    call's sink owed and release it as stale under a config that names it. The hand is
    :func:`offer_once`, the sink's own event, and only of a sink this section armed: one a stop's
    take withheld is offered by its next delivery. Another thread's orphan log reaching
    ``new_sink`` before this hand lands offers it itself, through the same call. The worker
    branch is unchanged: :meth:`Worker.retarget` already hands outside every lock but
    ``config._sink_lock``, which a re-entrant ``configure()`` never waits on.

    **``decided`` is set before that hand, not after it.** The no-worker decision is whole when
    the first section ends — the stale sinks taken and ``new_sink`` armed — so a
    shutdown on another thread has nothing left to wait for. Set after the hand, it waited out
    the setter: measured, a ``shutdown(timeout=5)`` behind a setter parked for 3 s took the whole
    2.00 s closer grace and wrote the not-decided ``pending`` line for a decision that had long
    been taken. The shutdown that now proceeds may close ``new_sink`` while its setter is still
    running here: the event this hand delivers is the sink's own, which that shutdown's entry set
    (or which was made set, for a first offer during the stop), so the setter stores a set signal
    and the close is not held by it.

    **The swapping token** (SPEC-077 FR-002) is this call's :class:`_Operation`, added to
    :attr:`Runtime._swaps_running` in the first critical section — after the early return for no
    live worker and nothing owed, so a swap with no work never enters ``SWAPPING``, and before any
    stale sink is released, so every close this swap starts runs inside the state. It is
    discarded in the outer ``finally``, after the closers are joined, with no lock: one
    ``set.discard``, so the token adds no acquisition to this call's pinned count.

    **The outer ``finally`` ends with ``_repin``** (SPEC-081 FR-001), on every exit, both early
    returns included: a ``configure(sink=…)`` with nothing ever logged returns early and still
    supersedes a sink, which must go weak in the record or the record grows without bound. It
    runs last, after ``decided`` is set, so a waiting ``shutdown()`` is not held by its walk, and
    with no lifecycle lock held — only ``config._sink_lock``, where the caller took it.

    **It adopts only its own published change** (SPEC-097 FR-001): the operation its thread
    published before the config write is taken, and the thread's slot cleared, only when it
    installs this very sink. A nested ``configure(sink=X)`` made on the changing thread, by a
    signal handler that interrupted the change between its write and this call, used to clear the
    outer change's slot, so the outer swap built a fresh operation, its published one was never
    the one deciding, and FR-001's double close came back.

    Args:
      new_sink: The sink to deliver to from now on.
      timeout: Seconds for the drain and the detached closes, or ``None``.

    Returns:
      None.

    Raises:
      BaseException: A ``KeyboardInterrupt`` or ``SystemExit`` from a sink's own
        ``log_foundry_stop_signal`` setter, while the new sink is handed its signal here or in
        ``Worker.retarget``; :func:`offer_stop_signal` absorbs an ``Exception`` from it. A retarget that raises an ``Exception`` is absorbed and
        announced: the previous sink keeps receiving, which is a reported degradation rather than
        a lost configure.
    """
    op = _Operation(_Op.SWAP, timeout)
    published = _state._calls_here.published
    if published is not None and published.installing is new_sink:
        _state._calls_here.published = None
        published.budget, published.deadline = op.budget, op.deadline
        op = published
    closers: list[threading.Thread] = []
    armed = False
    try:
        kept = _installed_graph(new_sink)
        holders = _cede_holders(new_sink, kept)
        _attach_written(new_sink, kept, holders)
        closed: dict[int, tuple[object, object]] = {}
        owed_now = list(_state._closes.owed.values())
        before = {id(sink): sink for sink in owed_now}
        recorded: list[Sink] = []
        if _state._closes.withheld:
            for under, entry_members, _marking in list(_state._closes.withheld.values()):
                if before.get(id(under)) is under:
                    recorded.extend(entry_members)
        graphs = (
            {id(sink): (sink, _installed_graph(sink)) for sink in [*owed_now, *recorded]}
            if len(owed_now) + len(recorded) > 1
            else {}
        )
        with _state._lock:
            worker = _state.live_worker()
            old = None if worker is None else worker.sink
            if worker is None and not _state._closes.owed:
                return
            if worker is None and _state._column() is State.DRAINING and _state._take_ahead():
                return
            _state._swaps_running.add(op)
            joining: list[Sink] = []
            taking: list[Sink] = []
            in_use = [
                sink
                for sink in list(_state._closes.owed.values())
                if sink is old or _state.held(sink)
            ]
            for stale in list(_state._closes.owed.values()):
                if stale is new_sink or stale is old or _state.held(stale):
                    continue
                if kept.get(id(stale)) is stale:
                    joining.append(stale)
                    continue
                if before.get(id(stale)) is not stale:
                    continue
                if _lies_beneath(stale, in_use, graphs):
                    continue
                taking.append(stale)
            pairs: list[tuple[Sink, _Close]] = []
            handed: set[int] = set()
            try:
                pairs.extend((stale, _state._closes.take(stale, _Rule.GRACED)) for stale in taking)
                marked = [(stale, close) for stale, close in pairs if _state.marked_by(stale)]
                if marked:
                    back = [stale for stale, _ in marked]
                    beneath = [
                        (stale, close)
                        for stale, close in pairs
                        if all(stale is not other for other in back)
                        and _lies_beneath(stale, back, graphs)
                    ]
                    returned = {id(stale) for stale, _ in (*marked, *beneath)}
                    _put_back_ordered([*marked, *beneath])
                    handed.update(returned)
                    pairs = [(stale, close) for stale, close in pairs if id(stale) not in returned]
                    taking = [stale for stale, _ in pairs]
                if _state._closes.withheld:
                    rooted: list[Sink] = []
                    for stale, close in list(pairs):
                        standing = _state._closes.withheld.get(id(stale))
                        if standing is None or standing[0] is not stale:
                            continue
                        _state._closes.settle(
                            stale,
                            close,
                            pairs,
                            rule=lambda member: _Rule.GRACED,
                            held=lambda member: _state.held(member, marks=False),
                            root=lambda member: (
                                member is new_sink
                                or member is old
                                or kept.get(id(member)) is member
                                or _lies_beneath(member, in_use, graphs)
                            ),
                            rooted=rooted,
                        )
                    first = {id(stale) for stale in taking}
                    members = [(stale, close) for stale, close in pairs if id(stale) not in first]
                    signed = [(stale, close) for stale, close in members if _state.marked_by(stale)]
                    if signed:
                        back = [stale for stale, _ in signed]
                        beneath = [
                            (stale, close)
                            for stale, close in members
                            if all(stale is not other for other in back)
                            and _lies_beneath(stale, back, graphs)
                        ]
                        returned = {id(stale) for stale, _ in (*signed, *beneath)}
                        handed.update(returned)
                        pairs = [
                            (stale, close) for stale, close in pairs if id(stale) not in returned
                        ]
                        _put_back_ordered([*signed, *beneath])
                    if worker is None:
                        joining.extend(
                            member
                            for member in rooted
                            if kept.get(id(member)) is member and member is not new_sink
                        )
                    taking = [stale for stale, _ in pairs]
                leaving = {id(stale) for stale in taking}
                keep = _Keep(
                    kept,
                    [sink for sink in _state._closes.owed.values() if id(sink) not in leaving],
                    closed,
                    root=new_sink,
                )
                for stale in taking:
                    keep.took(stale)
                order = _order_after(taking, graphs)
                for stale, close in pairs:
                    holder = order.get(id(stale))
                    if holder is not None:
                        handed.add(id(stale))
                        _state._closes.attach_member(holder, stale, close)
                for stale, close in pairs:
                    if id(stale) in order:
                        continue
                    handed.add(id(stale))
                    closer = release(stale, detached=True, closing=close, keeping=keep)
                    if closer is not None:
                        closers.append(closer)
            except BaseException:
                _put_back_ordered([pair for pair in pairs if id(pair[0]) not in handed])
                raise
            if worker is None:
                folded: list[Sink] = []
                _register_exit_handler()
                if op.withheld and joining:
                    _state._closes.arm_withheld(new_sink, joining, op.withheld_entry, folded)
                    _attach_ceded([*joining, *folded], holders)
                    armed = True
                elif not op.withheld:
                    for sink in joining:
                        _state._closes.cede(sink, folded)
                    _attach_ceded([*joining, *folded], holders)
                    _state._closes.arm(new_sink)
                    armed = True
        if armed:
            op.decided.set()
            offer_once(new_sink)
        if worker is not None:
            try:
                outcome = worker.retarget(new_sink, op.deadline)
            except Exception as exc:
                _diag.absorbed(
                    "swapping the log sink",
                    exc,
                    "events may still be delivered to the previous sink",
                )
            else:
                with _state._lock:
                    _register_exit_handler()
                    previous = outcome.previous
                    fenced_out = (
                        outcome.verdict == "fenced"
                        and previous is not None
                        and previous is not new_sink
                        and not _state.held(previous)
                        and _state._closes.owes(previous)
                    )
                    joins = [
                        sink
                        for sink in list(_state._closes.owed.values())
                        if kept.get(id(sink)) is sink
                        and sink is not new_sink
                        and (fenced_out if sink is previous else not _state.held(sink))
                    ]
                    displaced = (
                        fenced_out
                        and previous is not None
                        and kept.get(id(previous)) is not previous
                    )
                    if displaced and _state._closes.withheld:
                        standing = _state._closes.withheld.get(id(previous))
                        if standing is not None and standing[0] is previous:
                            for member in list(standing[1]):
                                if (
                                    kept.get(id(member)) is member
                                    and member is not new_sink
                                    and not _state.held(member)
                                    and all(member is not sink for sink in joins)
                                ):
                                    joins.append(member)
                    arms = bool(joins) or not (
                        op.withheld and (outcome.verdict == "declined" or op.withheld_saw is worker)
                    )
                    folded = []
                    if arms and op.withheld:
                        _state._closes.arm_withheld(new_sink, joins, op.withheld_entry, folded)
                        _attach_ceded([*joins, *folded], holders)
                    elif arms:
                        _state._closes.arm(new_sink)
                        for sink in joins:
                            _state._closes.cede(sink, folded)
                        _attach_ceded([*joins, *folded], holders)
                    if displaced and previous is not None:
                        passed = False
                        closing: _Close | None = None
                        pending: list[tuple[Sink, _Close]] | None = None
                        try:
                            closing = _state._closes.take(previous, _Rule.GRACED)
                            if _state.marked_by(previous):
                                _state._closes.put_back(previous, closing)
                                passed = True
                            elif _state._closes.withheld.get(id(previous), (None,))[0] is previous:
                                pending = [(previous, closing)]
                                _state._closes.settle(
                                    previous,
                                    closing,
                                    pending,
                                    rule=lambda member: _Rule.GRACED,
                                    held=lambda member: _state.held(member, marks=False),
                                    root=lambda member: (
                                        member is new_sink or kept.get(id(member)) is member
                                    ),
                                    rooted=[],
                                )
                                signed = [
                                    (member, close)
                                    for member, close in pending
                                    if _state.marked_by(member)
                                ]
                                if signed:
                                    pending[:] = [
                                        pair
                                        for pair in pending
                                        if all(pair[1] is not close for _, close in signed)
                                    ]
                                    _put_back_ordered(signed)
                                second = _Keep(
                                    kept,
                                    [
                                        sink
                                        for sink in _state._closes.owed.values()
                                        if all(sink is not member for member, _ in pending)
                                    ],
                                    closed,
                                    root=new_sink,
                                )
                                for member, _ in pending:
                                    second.took(member)
                                order = _order_after([member for member, _ in pending], graphs)
                                for member, close in list(pending):
                                    holder = order.get(id(member))
                                    if holder is None:
                                        continue
                                    pending[:] = [pair for pair in pending if pair[1] is not close]
                                    _state._closes.attach_member(holder, member, close)
                                while pending:
                                    member, close = pending.pop(0)
                                    closer = release(
                                        member, detached=True, closing=close, keeping=second
                                    )
                                    if closer is not None:
                                        closers.append(closer)
                            else:
                                second = _Keep(
                                    kept,
                                    [
                                        sink
                                        for sink in _state._closes.owed.values()
                                        if sink is not previous
                                    ],
                                    closed,
                                    root=new_sink,
                                )
                                second.took(previous)
                                passed = True
                                closer = release(
                                    previous, detached=True, closing=closing, keeping=second
                                )
                                if closer is not None:
                                    closers.append(closer)
                        except BaseException:
                            if pending is not None:
                                undo = pending[:]
                                pending.clear()
                                _put_back_ordered(undo)
                            elif not passed and closing is not None:
                                _state._closes.put_back(previous, closing)
                            raise
        op.decided.set()
        for closer in closers:
            closer.join(_remaining(op.deadline))
    finally:
        op.decided.set()
        _state._swaps_running.discard(op)
        _repin()


def _flush_live_sink() -> bool:
    """Drains whatever the delivering sink holds in its own client (SPEC-036 FR-002).

    Called **after** the queue drain, because the queue's events have to reach the client buffer
    before it is emptied. A sink with no ``flush`` of its own is unaffected, which is what keeps
    every pre-SPEC-036 sink satisfying the protocol.

    Which sinks are asked is the **owed-close record**, with no branch on which path armed them
    (SPEC-054 FR-005). It was a live worker's sink where one existed and the orphan record's
    otherwise, which is two readers of one question; the record names every sink something has
    delivered to and still owes a close, which is exactly the set that may be holding events in a
    client buffer. Not "a sink has been resolved" — ``configure()`` runs ``_ensure_sink()`` unconditionally, so a
    bare ``configure(service=...)`` has already built a ``StdoutSink`` that nothing was ever
    written to, and materialising a flush against it is the cost SPEC-031 FR-006 declined for the
    close path for the same reason. So a ``flush()`` in a process that has never logged touches
    no sink, which is what FR-001 AC-6 needs to stay true.

    **No owed sink is flushed before it holds its stop signal**, which is the orphan log's rule
    held on its twin (invariant 6). Each owed sink is offered its own signal (:func:`offer_once`)
    after the section that reads the record, with no library lock held, as the log offers: a
    sink already handed costs one dictionary read, and a sink a worker build armed but has not
    yet offered, which a concurrent ``flush()`` would otherwise reach first, is handed here.

    **Each sink flush is marked, and skipped for a sink the library is closing or has closed**
    (SPEC-116 FR-001), the orphan log's order on its twin (invariant 6). The flush writes the
    sink's mark (:func:`_enter_orphan`) and then asks :func:`released`: a ``shutdown()`` on another
    thread whose take withdrew the sink before the mark was written has the sink's close in flight,
    or finished, so the sink is skipped and counts as nothing to flush. Not the owed record: a sink
    a sink change kept and ceded into the graph it installs leaves the record with no close and is
    still live, so it is flushed (the system-frame review's ``f6``); one whose take reads the
    marks after the mark was written puts the sink back and leaves it for a later call, or waits
    for this flush to end. Without the second read, a take landing between the record read above
    and the mark closed the sink while it was being flushed. The mark is cleared in a ``finally``.
    A ``shutdown()`` the sink's own ``flush()`` makes on this thread passes the sink over and
    leaves it owed, since this thread's mark is on it (FR-003).

    **A sink under a withheld arm is skipped too** (SPEC-119 FR-003), read from the withheld record
    in the section that reads the owed one. The arm stands only while the marking take's close of
    the sink ran or is in flight, so the sink holds nothing to flush; the record is read rather
    than :func:`released`, which a stamp that bumped the sink's epoch during its close leaves
    false.

    Args:
      None.

    Returns:
      Whether the sink's own flush succeeded. ``True`` also when there was no sink to ask, when
      it holds nothing of its own, or when a stop took it before this call reached it.

    Raises:
      BaseException: A ``KeyboardInterrupt`` or ``SystemExit`` from an owed sink's stop-signal
        setter, at the first offer this call makes it (SPEC-098); :func:`offer_stop_signal`
        absorbs an ``Exception`` from it. Any other failure is reported as a ``FlushResult``
        reason by the caller, never raised: a flush is the call most likely to be made in a
        ``finally``.
    """
    from log_foundry.sinks.base import flush_sink

    with _state._lock:
        pending = list(_state._closes.owed.values())
        withheld_now = {id(held): held for held, _, _ in _state._closes.withheld.values()}
    if not pending:
        return True
    for sink in pending:
        offer_once(sink)
    drained = True
    for sink in pending:
        mark = _enter_orphan(sink)
        try:
            if withheld_now.get(id(sink)) is sink or released(sink):
                continue
            flush_sink(sink)
        except Exception as exc:
            _diag.absorbed("flushing the sink's own buffer", exc, "its client still holds events")
            drained = False
        finally:
            _leave_orphan(mark)
    return drained


def _flush_worker(timeout: float | None = 5.0) -> FlushResult:
    """Drains the process worker without retiring it, backing ``flush()`` (SPEC-013 FR-003).

    ~~This deliberately does not call :func:`_get_worker`~~ — narrowed by SPEC-036 FR-001. The
    refusal still holds for an *empty* flush: a process that never logged has nothing to drain,
    and building a worker — with the thread and ``atexit`` registration that brings — in order to
    flush nothing would be pure cost. What changed is that :func:`_sweep_open_spans`, which runs
    first, does build one when it finds buffered events on an open span, because submitting them
    into a worker that does not exist delivers nothing and still reports success.

    **The window's counts are read here, on the calling thread** (SPEC-089 FR-002, FR-003). The
    start is read before the sweep, because the sweep's own hand-over can overflow a full queue
    into ``overflow_lost`` before any marker exists. The end is the ledger the drain wrote when it
    answered this call's marker, or, where it wrote none, a read here once
    :meth:`Worker._flush_marked` returns and before the sink's own buffer is flushed; a drain that
    is dying is waited for first (:func:`_close_window`). Every ``return`` below passes through
    :func:`_with_counts`, and a test derives those returns from the tree. ``timeout`` reaches the
    worker unchanged, so the verdict's timing does not move; the deadline computed here only
    bounds the wait for a dying drain.

    **A start that could not be read makes the call uncounted** (SPEC-089 FR-003). Its counts
    are zero whatever the end reads, so the marker asks the drain for no snapshot and the end is
    not read: a persistent fault in the ledger then writes one line per call rather than one
    per read, and the call does not wait on a dying drain for counts it will not report.

    **A call made on the live worker's drain thread is refused at once** (SPEC-097 FR-003): it
    asks that thread to answer a marker, so it waited on itself, its whole timeout or for ever.
    It returns ``"re-entrant"`` before it sweeps a span, opens its window, queues a marker or
    flushes a sink's client, so its window is empty and its counts are zero. The thread is
    compared by identity with the worker's ``_thread``, not by its name: a forked child's
    forking thread ran on the parent's drain thread and keeps the name, and a refusal by name
    left two forker cells ``ChildBroken:state`` on the prototype.

    **So is a call made inside a library lock section, or inside this thread's own wait on a
    marker** (FR-004): a signal handler or finalizer that interrupted the library there would wait
    on its own thread. Only the wait on the marker is marked, never the whole call: a sink's own
    ``flush()`` hook, which :func:`_flush_live_sink` calls on this thread holding no lock, makes
    its lifecycle calls as it always did.

    Args:
      timeout: Seconds to wait for the drain, or ``None`` to wait indefinitely.

    Returns:
      A :class:`FlushResult`, truthy when the drain that carried everything outstanding finished
      and abandoned no batch while the call was outstanding, and when no worker exists — a
      process that never logged has nothing to drain. Events a settled run lost are counted on
      the result rather than folded into its truth. A sweep that could not hand its buffers over
      reports ``"abandoned"``, the existing token for "this call did not deliver them" (SPEC-036
      FR-001): the events are still on their open spans and their close may yet carry them, but
      the caller asked *now*, and on the cold-start path this exists for there may be no close —
      reporting success there is the exact shape the spec was written to remove. The drain still
      runs, so whatever was submitted before the failure is not held back by it.

    The sink's own buffer is drained **whichever way the earlier steps went**, and the failure
    reasons are decided afterwards. A draft returned early on a failed sweep or a dead drain
    thread, which skipped it — and by then ``worker.flush`` had already pushed the queue *into*
    that buffer, so the events most worth saving before a freeze were the ones left there. The
    reason reported is the most upstream failure, because that is the one to fix.

    **It sweeps every registered span, not only the caller's** (SPEC-091 FR-003). After the
    caller's own context is swept, which ships its spans whole with ``span.start`` backfilled,
    :func:`_sweep_every_registered_span` hands in what every other thread's and task's open span
    holds, past its held ``span.start``. ~~The bound is the calling context~~, which
    ``contextvars`` forced, is widened: the registry removes it. Both sweeps run inside the
    window. A sweep that raises, takes nothing because this thread already holds the sweep hold,
    or meets a hand-in fault reports ``"abandoned"``, as a failed own-context sweep always did.
    ~~an overflow either causes is in this call's counts~~ — revised at SPEC-091's diff review,
    frame 2: a sweep never overflows. When the queue is full, or its lock busy past the sweep's
    bound, the registry sweep leaves other threads' events on their spans for the next sweep or
    the close and the call's reason is what it would otherwise be, since nothing was lost; the
    caller's own sweep, which this call was asked to deliver, reports ``"abandoned"``. With no
    worker, because the open-time build failed, the call builds one when a registered span holds
    events, as the caller's own sweep already does.

    Raises:
      None. A flush is the call most likely to be made in a ``finally``, so the library must
        never be the reason a caller's function fails; a failure is reported by the return
        value instead (FR-003).
    """
    from log_foundry.decorator import _sweep_open_spans
    from log_foundry.results import FlushResult

    current = _state.worker_exists()
    if (current is not None and current._thread is threading.current_thread()) or in_section():
        return _with_counts(FlushResult(ok=False, reason="re-entrant"), None, None)
    deadline = None if timeout is None else monotonic() + timeout
    start = _open_window()
    counted = start is not None
    swept = True
    try:
        swept = _sweep_open_spans() is not False
    except Exception as exc:
        _diag.absorbed("sweeping open spans for a flush", exc, "buffered events were not swept")
        swept = False
    worker = _state.worker_exists()
    if worker is None and swept and _registered_spans_hold_events():
        try:
            worker = _get_worker()
        except Exception as exc:
            _diag.absorbed("starting the worker for a flush", exc, "buffered events were not swept")
            swept = False
    if worker is not None and swept:
        swept = _sweep_every_registered_span(worker)
    drained: FlushResult = FlushResult(ok=True)
    marker: _FlushMarker | None = None
    thread_died = False
    if worker is not None:
        calls = _state._calls_here
        calls.flushing += 1
        try:
            drained, marker = worker._flush_marked(timeout, counted=counted)
        except Exception:
            thread_died = True
        finally:
            calls.flushing -= 1
    end = _close_window(worker, marker, deadline, start) if counted else None
    sink_drained = _flush_live_sink()
    if not swept:
        return _with_counts(FlushResult(ok=False, reason="abandoned"), start, end)
    if thread_died:
        return _with_counts(FlushResult(ok=False, reason="thread-died"), start, end)
    if not sink_drained:
        return _with_counts(FlushResult(ok=False, reason="sink-flush"), start, end)
    return _with_counts(drained, start, end)


def _registered_spans_hold_events() -> bool:
    """Reports whether some registered open span holds events a sweep would take.

    It lets ``flush()`` build the worker its registry sweep needs, as the caller's own sweep
    already does, when the open-time build failed (diff review, frame 2): with no worker the
    registry sweep was skipped, and a ``flush()`` reported success over another thread's buffered
    logs (``r_no_worker_flush.py``). It reads a copy of the registry without the sweep hold, as a
    hint only; the sweep itself re-reads each span under the hold.

    Args:
      None.

    Returns:
      Whether any registered span that has not begun closing holds more than its held events.

    Raises:
      None.
    """
    from log_foundry import decorator

    return any(
        len(span.events) > span.held
        for span in decorator._open_spans.copy().values()
        if not span.closed
    )


def _sweep_every_registered_span(worker: Worker) -> bool:
    """Hands every registered open span's buffered events to ``worker`` for a ``flush()``.

    SPEC-091 FR-003. ``decorator._sweep_registered`` runs with ``Worker._offer``, keeping the
    retirement read, so a ``flush()`` after ``shutdown()`` hands to a retired worker and is counted
    as such, and it blocks for the sweep hold as every caller but the drain does. Every late
    submission and fault it hands back is counted here, once the hold is released, and a fault or
    a late submission past the final drain's bound is announced (SPEC-117 FR-002).

    **A full queue leaves other threads' events on their spans** (diff review, frame 2). An offer
    that finds the queue full, or its lock busy past the sweep's bound, puts nothing, the take goes
    back on its span and the sweep stops; those events wait for the next sweep or the span's close,
    and nothing is lost, so this does not make the call ``"abandoned"``.

    Args:
      worker: The process worker.

    Returns:
      ``False`` when the sweep raised, took nothing because this thread already held the sweep
      hold, or lost a take to a hand-in fault; ``True`` otherwise, including a sweep that stopped
      on a full queue with its takes back on their spans.

    Raises:
      None.
    """
    from log_foundry.decorator import _sweep_registered

    def hand_in(events: list[dict[str, object]]) -> int | None:
        """Offers one span's take with the retirement read kept.

        Args:
          events: One open span's take.

        Returns:
          What ``Worker._offer`` returned, as ``decorator._HandIn`` states it: ``None`` when the
          queue's lock was not free within the sweep's bound and ``QUEUE_FULL`` when the queue had
          no room, each having put nothing; otherwise 0, ``LATE`` or ``LATE_UNTAKEN``.

        Raises:
          None.
        """
        return worker._offer(events, count_retired=True)

    try:
        result = _sweep_registered(hand_in)
    except Exception as exc:
        _diag.absorbed("sweeping open spans for a flush", exc, "buffered events were not swept")
        return False
    if result is None:
        return False
    _, late, late_untaken, faults = result
    worker._settle_late(late, late_untaken)
    for fault in faults:
        _diag.absorbed("handing in an open span's events", fault, "the events taken were lost")
    return not faults


def _open_window() -> tuple[int, EventLedger] | None:
    """Reads the start of a ``flush()`` call's window, stamped with this process's pid.

    The pid is what lets :func:`_with_counts` tell a window a fork crossed from one that stayed
    in one process (SPEC-089 FR-003): a forked child's ledger restarts at zero, so a difference
    across the fork would read the parent's losses as negative.

    Args:
      None.

    Returns:
      The pid and the ledger as it reads now, or ``None`` when the read failed.

    Raises:
      None. A fault is announced by type and the call's counts stay zero, its verdict unchanged,
        because a flush is the call most likely to be made in a ``finally`` (SPEC-089 FR-003).
    """
    try:
        return os.getpid(), _ledger_snapshot()
    except Exception as exc:
        _diag.absorbed("reading the event ledger for a flush", exc, "the flush reports no counts")
        return None


_ACCOUNTING_SLICE = 0.05
"""Seconds one slice of the wait for a dying drain's last debit lasts (SPEC-089 FR-003).

The wait is sliced only so that a thread which forked during it notices that it is now in another
process (:func:`_await_accounting`). A slice is an idle ``Event.wait``, so the cost is twenty
wake-ups a second for as long as a drain takes to die, and a forked child leaves within one
slice. Shorter buys a faster exit for a case no ordinary process meets; longer delays it.
"""


def _await_accounting(worker: Worker, deadline: float | None, opened_in: int) -> None:
    """Waits idly for a dying drain's last debit, for as long as this thread stays in its process.

    The wait ends when ``Worker._drain_accounted`` is set, when the call's deadline passes, or
    when this thread is found in a process other than ``opened_in``, the one the flush's window
    opened in (SPEC-089 FR-003). A fork from a signal handler on this thread, before the wait or
    during it, leaves the child waiting on its own resumed drain's event, which that drain sets
    only when it ends, so the child stops waiting at the next slice and reads its own end. Each
    slice is at most :data:`_ACCOUNTING_SLICE` and at most what is left of the deadline, so the
    slices together never exceed the deadline and the wait never spins.

    Args:
      worker: The process worker whose drain is dying.
      deadline: The call's ``monotonic()`` deadline, or ``None`` for an unbounded call.
      opened_in: The pid the flush's window opened in.

    Returns:
      None.

    Raises:
      None of its own. A fault in the event's ``wait`` propagates to :func:`_close_window`,
        which absorbs and announces it.
    """
    while os.getpid() == opened_in:
        left = _remaining(deadline)
        step = _ACCOUNTING_SLICE if left is None else min(_ACCOUNTING_SLICE, left)
        if worker._drain_accounted.wait(step) or (left is not None and left <= step):
            return


def _close_window(
    worker: Worker | None,
    marker: _FlushMarker | None,
    deadline: float | None,
    start: tuple[int, EventLedger] | None,
) -> tuple[int, EventLedger] | None:
    """Reads the end of a ``flush()`` call's window, waiting first for a dying drain.

    **The drain's own snapshot is the end when it took one** (SPEC-089 FR-002): it was read when
    the drain answered the marker, after every event ahead of it had settled, which is the same
    moment the verdict is judged at. A batch the drain loses after answering is then outside the
    window, however long this thread takes to wake.

    **Otherwise the end is read here, after waiting for a drain that is dying** (FR-003). A drain
    dying on a ``BaseException`` answers its markers in a ``finally`` before
    ``_terminal_failure`` debits ``drain_lost``, and the queue behind it counts as ``stranded``
    only once that debit is made, so a read taken at once can miss both. The drain is dying
    when the answerer marked the marker ``unwinding``, or when ``_drain_finished`` is set while
    the thread is still alive, which covers a verdict reached before the drain debited, such as
    a marker put after the loop stopped. The wait is on ``Worker._drain_accounted``, which
    ``_terminal_failure`` sets right after that debit and **before** its stderr line, and
    ``_run`` sets on every exit. It is not a ``join`` on the thread: a ``join`` also waited
    out that line, and a ``flush()`` made while its own thread held a lock the line needs, a
    replaced ``sys.stderr`` that serialises writes, waited on a write that waited on it,
    forever under ``timeout=None``. The wait is idle, bounded by what is left of the call's
    deadline and unbounded when that is ``None``, as the rest of the call is, and taken in
    slices of :data:`_ACCOUNTING_SLICE` so that it can notice a fork. An expired
    ``shutdown()`` leaves ``_drain_finished`` clear on a drain still working, so its pessimistic
    answer causes no wait. The wait is skipped on the drain thread itself, the guard
    :meth:`Worker.claim_stop` and :meth:`Worker.stop` use. Since the event is set before the
    line, a ``flush()`` made from the dying thread's own stderr line finds it set and would not
    wait even without the guard, so the guard is defence in depth: it keeps the drain thread
    from ever waiting on an event only it can set.

    **The wait belongs to the process the window opened in** (:func:`_await_accounting`). The
    event is the worker's, and a forked child resumes that same worker with a new drain that
    clears it and sets it only when it ends, so a child forked from a signal handler on this
    thread, before the wait or during it, would otherwise sit on a live drain's event: forever
    under ``timeout=None``, its whole budget otherwise. The wait is skipped when the window's
    start was read in another process, and ends at its next slice once this thread finds itself
    in one, and the child reads its own end. A child forked between the start and the dying test,
    whose own drain is dying, does not wait for it either: it is the window's start, not the
    dying test, that a pid can be compared with, and a fork crossing the window already makes its
    counts the child's since the fork.

    **The pid paired with the drain's snapshot is the one the drain stamped when it took it**
    (:meth:`Worker._seal_marker`), so the fork rule in :func:`_with_counts` compares the processes
    the two readings were actually taken in, not the one this thread is in when it wakes. **A
    snapshot stamped by another process is not the end of this one's window**: a fork on this
    thread after the drain answered, a signal handler's, leaves the child holding the parent's
    snapshot, and the child reads its own end instead.

    **The wait and the read each absorb their own fault, each announced by what it was doing.**
    A wait that fails is announced as one and the end is read without it, so the counts may miss
    what the dying drain had yet to debit; a read that fails leaves the counts at zero.

    Args:
      worker: The process worker the call flushed, or ``None`` when there was none.
      marker: The marker :meth:`Worker._flush_marked` queued, or ``None`` when it queued none.
      deadline: The call's ``monotonic()`` deadline, or ``None`` for an unbounded call.
      start: The window's start reading and its pid, from :func:`_open_window`. The caller
        passes ``None`` never, since an uncounted call reads no end; ``None`` would take this
        process as the one the window opened in.

    Returns:
      The pid and the ledger that close the window, or ``None`` when the read failed.

    Raises:
      None. A fault in the wait or the read is announced by type, and the verdict is unchanged.
    """
    if marker is not None and not marker.unwinding:
        ledger, pid = marker.ledger, marker.ledger_pid
        if ledger is not None and pid == os.getpid():
            return pid, ledger
    try:
        if worker is not None and threading.current_thread() is not worker._thread:
            unwinding = marker is not None and marker.unwinding
            if unwinding or (worker._drain_finished.is_set() and worker._thread.is_alive()):
                _await_accounting(worker, deadline, os.getpid() if start is None else start[0])
    except Exception as exc:
        _diag.absorbed(
            "waiting for a dying drain's last debit before reading a flush's counts",
            exc,
            "the flush reads its counts without waiting",
        )
    try:
        return os.getpid(), _ledger_snapshot()
    except Exception as exc:
        _diag.absorbed("reading the event ledger for a flush", exc, "the flush reports no counts")
        return None


def _with_counts(
    verdict: FlushResult,
    start: tuple[int, EventLedger] | None,
    end: tuple[int, EventLedger] | None,
) -> FlushResult:
    """Attaches a window's loss counts to a verdict, the one place a result gains them.

    The counts are the fieldwise difference of the two readings over the five loss terms an
    event handed to the worker can leave by (SPEC-089 FR-002). ``in_span_lost`` and
    ``orphan_lost`` are left out: they are debited on a caller's own path before anything is
    handed over, so a flush carries no event that can leave through them. When the two readings
    were taken in different processes, a fork crossed the window and the child's ledger restarted
    at zero, so the end reading's own terms are the child's losses since the fork, all inside
    the window (FR-003). Each count is published as zero rather than negative, since a count can
    fall in one process only when a test replaces the process worker by hand.

    Args:
      verdict: The verdict the call reached, with zero counts.
      start: The window's start reading and its pid, or ``None`` when that read failed.
      end: The window's end reading and its pid, or ``None`` when that read failed.

    Returns:
      The verdict with its counts, or the verdict unchanged when either reading is missing.

    Raises:
      None.
    """
    if start is None or end is None:
        return verdict
    start_pid, first = start
    end_pid, last = end
    if start_pid != end_pid:
        first = type(last)()
    return dataclasses.replace(
        verdict,
        overflow_lost=max(0, last.overflow_lost - first.overflow_lost),
        batch_lost=max(0, last.batch_lost - first.batch_lost),
        sink_lost=max(0, last.sink_lost - first.sink_lost),
        drain_lost=max(0, last.drain_lost - first.drain_lost),
        stranded=max(0, last.stranded - first.stranded),
    )


def _delivering_to_an_inherited_sink() -> bool:
    """Whether the sink this process delivers to was handed over by another one (SPEC-042).

    ``health().inherited_sink``. A forked child that inherits its parent's sink object refuses to
    close it, and this is what says so before the close would have happened: a `True` here in a
    process that did not `configure()` after forking is the deployment `architecture.md` §9 warns
    about, and the answer a reader needs is about the **one** sink being delivered to.

    **Answered from the config** (SPEC-054 FR-005), which closes ``architecture.md`` §12's open
    item. It read the owed record's last entry, and arming order does not make a sink the
    installed one: ``_swap_sink`` inserts the new sink and a preempted emit then appends the
    *superseded* one, so the order can be ``[live, superseded]`` and the field could name a sink
    this process had stopped delivering to. Neither end of the record is authoritative for
    "installed" — arming order is emit order, which is a different question — and §12 already
    names the config as the authority.

    It is the same authority :func:`_worker_health` uses for ``sink``, deliberately: both fields
    describe the destination, and answering them from two places is what let them disagree.

    With no sink resolved at all there is nothing installed and nothing inherited, so the answer
    is ``False`` rather than a guess.

    Args:
      None.

    Returns:
      Whether the configured sink carries another process's ownership record.

    Raises:
      None. ``health()`` is a diagnostic and must not be the reason a caller fails; an
        unanswerable question reports ``False``, the same direction as a process that never
        forked.
    """
    from log_foundry.config import _live_config

    try:
        sink = _live_config().sink
        return sink is not None and not releasable(sink)
    except Exception:
        return False


def _worker_health() -> Health:
    """Assembles the process's health snapshot once, from one record (SPEC-054 FR-005).

    Like :func:`_flush_worker` this deliberately does not call :func:`_get_worker`: starting a
    thread and registering an ``atexit`` drain in order to report an empty snapshot would be
    pure cost. That snapshot reads a ``stopped_reason`` of ``None`` — a worker that was never
    created has not died, which is why SPEC-019 reports the terminal failure as a reason
    rather than an ``alive`` flag.

    **One construction site, and every field has one authority.** The worker contributes its own
    counters and nothing else; ``retired`` is the owner's count; ``sink`` is ``read_losses`` over
    the **configured** sink; ``closing_sinks`` is the closer registry; ``inherited_sink`` is the
    config; and the two loss counters are ``decorator``'s, read once, by the event ledger's
    reading, which fills ``events`` too (SPEC-088 FR-004), so the two fields and the ledger's two
    terms cannot disagree. Two branches assembling eight fields
    apiece is what let ``sink`` be filled on one path only — measured against a ``MultiSink``
    with one raising child, ``health().sink`` read ``SinkLosses(dropped=0, failed=3)`` inside a
    span and ``None`` outside one while the sink's own ``losses()`` read ``failed=1``, which
    contradicts ``docs/invariants.md`` §2's observable that loss a sink absorbed is in
    ``health().sink``.

    ``sink`` reads the **configured** sink rather than ``worker.sink``, and the two differ in
    three states: briefly inside a swap, permanently after a declined swap (SPEC-035 FR-003, the
    worker retired mid-swap and keeps A while B is delivered to), and permanently after any
    ``configure(sink=…)`` on a retired worker (SPEC-033 FR-002). In the last two the worker path
    used to report A's losses while every event went to B. The config is what
    ``architecture.md`` §12 already names the authority for "installed", and B is the sink being
    delivered to, so that is an observable change taken deliberately.

    ``retired`` records an action the caller took, not a state of the worker, so it stays true in
    a process that called ``shutdown()`` without ever building one — where it was previously
    vacuous, and the whole snapshot read all-clear over a sink that had just been closed. It also
    survives a worker built *after* that shutdown: the count is the process's, and that worker's
    epoch merely tells it apart from a stranded one. The events such a worker carries are not
    lost silently — against a sink that guards its post-close state they raise and land in
    ``failed_batches`` (measured), and against one that releases nothing on ``close()`` they
    genuinely still deliver — so the detection there is ``failed_batches`` rather than SPEC-030's
    ``retired`` + ``submitted_after_shutdown`` pair, which stays the signal for the path it was
    built for.

    ``submitted_after_shutdown`` is deliberately **not** synthesized where no worker exists:
    SPEC-030 defines that count as submissions queued where nothing will drain them, and a later
    orphan log is delivered or refused at the sink and announced instead. The two are not the
    same claim.

    The ``retired`` binding is load-bearing rather than style: the roster's ``_boolean_positions``
    does not file a keyword argument, so writing it inline in the one ``Health`` construction
    would drop
    this module's only retirement guard out of ``tests/test_worker_predicate_roster.py`` and take
    its count from 45 to 44 with nothing red.

    Args:
      None.

    Returns:
      The process's health snapshot, backing :func:`log_foundry.health` (SPEC-017 FR-005).

    Raises:
      None.
    """
    from log_foundry.config import _live_config
    from log_foundry.sinks.base import read_losses
    from log_foundry.worker import Health

    worker = _state.worker_exists()
    counters = None if worker is None else worker.health()
    events = _ledger_reading().ledger
    retired = _state.retirements > 0
    configured = _live_config().sink
    return Health(
        queued=0 if counters is None else counters.queued,
        dropped=0 if counters is None else counters.dropped,
        failed_batches=0 if counters is None else counters.failed_batches,
        stopped_reason=None if counters is None else counters.stopped_reason,
        sink=None if configured is None else read_losses(configured),
        retired=retired,
        submitted_after_shutdown=(0 if counters is None else counters.submitted_after_shutdown),
        incomplete_swaps=0 if counters is None else counters.incomplete_swaps,
        closing_sinks=_state._closes.graced_alive(),
        inherited_sink=_delivering_to_an_inherited_sink(),
        orphan_lost=events.orphan_lost,
        in_span_lost=events.in_span_lost,
        events=events,
    )


def _ledger_reading() -> _Reading:
    """Reads the event ledger once, with the process worker's terms (SPEC-088 FR-001).

    The process worker is read first, by reference, and everything else is read by
    :func:`log_foundry.worker._read_ledger`, beside the counters it reads, in the order that
    keeps every reading sound; its docstring carries that order and why. This takes no lock of
    its own.

    Args:
      None.

    Returns:
      The published terms, with the three residuals.

    Raises:
      None.
    """
    from log_foundry.worker import _read_ledger

    return _read_ledger(_state.worker_exists())


def _ledger_snapshot() -> EventLedger:
    """Returns one reading of the event ledger, for the arc's next spec (SPEC-088 FR-004).

    Callable from any thread, the drain thread answering a flush marker included. It takes only
    the ledger's registration lock, re-entrantly, so it cannot wait behind a ``submit``, a drain or
    a lifecycle call (:func:`_ledger_reading`). Every loss term is non-decreasing in a process,
    across a retired thread's cell too, since a fold moves its counts into the base in the same
    step that drops it, so the events lost between two points are the fieldwise difference of two
    snapshots. The two falls are a forked child, whose ledger restarts, and a test that replaces
    the process worker by hand.

    Args:
      None.

    Returns:
      The ledger as it reads now.

    Raises:
      None.
    """
    return _ledger_reading().ledger


def _forget_open_spans_after_fork() -> None:
    """Has a forked child's sweep forget every span the parent had open (SPEC-091 FR-003).

    The child's drain must never ship a parent's pending event, which is *A value the child
    inherits is stranded, never merely detached*: without this step the child wrote all 8 of the
    parent's pre-fork events again (``spec091_fork.py``). It runs immediately before
    :func:`_rebuild_worker_after_fork`, so the registry is empty before the child's drain thread
    resumes, and after :func:`_restart_ledger_after_fork`, which reads the ledger's cells and never
    the registry. It is registered here rather than from ``decorator``, which imports this module,
    so a registration there would run after the rebuild; and never with ``os.register_at_fork``,
    which the package holds to one registration. ``decorator`` is imported lazily for the same
    import-order reason. The forgotten spans stay in the child's ``open_spans``, as SPEC-088 FR-005
    records for spans of other threads, and the forking thread's own copies still ship at their
    close in the child.

    Args:
      None.

    Returns:
      None.

    Raises:
      None.
    """
    from log_foundry import decorator

    decorator._forget_open_spans_in_child()


def _ledger_snapshot_if_free() -> EventLedger | None:
    """Returns one reading of the event ledger, or ``None`` when the registration lock is taken.

    The drain thread's variant of :func:`_ledger_snapshot`, and only :meth:`Worker._seal_marker`
    calls it (SPEC-089 FR-002). The registration lock is re-entrant so that a ``__del__``, a
    collector callback or a signal handler running inside its section re-enters rather than
    waits (``_ledger._Registry``), and such code may call ``flush()`` or ``shutdown()``, which
    wait on the drain. A drain that then waited on the lock in turn would wait on its own waiter:
    measured, a ``flush(None)`` from a collector callback inside the lock never returned, and a
    ``shutdown()`` from inside it expired and left the sink open. So the lock is tried, never
    waited for, and held across the reading, whose own passes re-enter it. When another thread
    holds it, the drain answers its marker with no reading and the caller reads the end of its
    window itself, which the holder can do since the lock is re-entrant; that end is read later
    than the drain's would have been, so the window may also hold a loss from after the answer.

    Args:
      None.

    Returns:
      The ledger as it reads now, or ``None`` when another thread held the registration lock.

    Raises:
      None.
    """
    from log_foundry import _ledger

    lock = _ledger._registry.lock
    if not lock.acquire(blocking=False):
        return None
    try:
        return _ledger_snapshot()
    finally:
        lock.release()


_fork.register_pin(_pin_inherited)
_fork.register_walk(_walk_after_fork)
_fork.register_child_handler(_reclaim_after_fork)
_fork.register_child_handler(_clear_after_fork)
_fork.register_child_handler(_adopt_factory_after_fork)
_fork.register_child_handler(_restart_ledger_after_fork)
_fork.register_child_handler(_forget_open_spans_after_fork)
_fork.register_child_handler(_rebuild_worker_after_fork)
