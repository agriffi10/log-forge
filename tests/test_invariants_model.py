"""The model tests behind ``docs/invariants.md``: random interleavings, and a sequential oracle.

The lifecycle defects this repo has fixed came in two classes. One needs an injected preemption
point — a window a few instructions wide, which `tests/test_lifecycle_races.py` pins race by race
(its own docstring measures 0 of 120 unforced runs for one of them). The other is reached at an
unforced rate under ordinary concurrency: during SPEC-045 a candidate fix that refused a repeat
close was built and lost on 31 of 80 seeds of a scratch fuzz, in the second diff review, after
the reading passes had accepted it — and that fuzz was then thrown away, with the shipped fix
pinned by a test written from its own reproduction. This file is that second class made
permanent, twice over.

**The concurrent test** drives random interleavings of the public lifecycle calls from several
threads and checks the invariants that hold *regardless* of the interleaving — the ones
``docs/invariants.md`` numbers, cited beside each assertion. Under concurrency the state after a
step is not determined, so it asserts no exact state: only that ``Runtime.state`` always answers
a ``State`` and ends ``CLOSED`` with no token held. It cannot see the first class, and does not
claim to.

**The sequential driver** (SPEC-077 FR-004) is one thread, seeded, drawing ``configure(sink=…)``,
an orphan ``info()``, a span, ``flush()``, ``shutdown()``, the exit drain
(``_lifecycle._shutdown_worker()`` with no argument, the drain half of what ``atexit`` runs:
SPEC-112's closes of handed sinks nothing wrote to are held out of the model, because they run
once per process while the driver's exit step recurs within one sequence, and
``tests/test_handed_sink_exit_close.py`` pins them) and a fork through
``run_in_child``. With one caller the state after a step is determined, so it carries its own
**state table** (:data:`TABLE`), independent of ``Runtime.state``, and checks the library against
it after every step, together with the facts the table is keyed by — whether something is owed
and whether the worker is live are read back from the runtime, not trusted. Every sink is a
recorder, a default-resolved one included: ``StdoutSink`` is replaced by a factory, so the real
``_ensure_sink`` path, stamp and all, builds one. Coverage of every cell is asserted over the seed
range rather than left to chance (:func:`test_the_seed_range_covers_every_cell`).

**Since SPEC-078 the settled state is stored**, in ``Runtime._current``, and the driver also checks
it after every step against :func:`derived_current` — rules 3 to 6 without the configured-sink
term, written here and evaluated over the runtime's own fields, with liveness computed from the
worker's epoch directly rather than through ``live_worker()``, so the oracle shares no expression
with the code it checks (SPEC-078 FR-003 AC-2). ``state`` reports that stored value, so the
invariants below are now checked against the stored state. Deleting any of the three ``_move``
calls this driver reaches reddens it: the build's and the orphan arm's only here, since ``state``
already reports ``RUNNING`` from the config.

**What the driver checks, by invariant**: 1 (no step raises, ``BaseException`` included); 2
(orphans balance after every step, spans after every truthy ``flush()`` and every shutdown); 3,
the wall-clock half (every step, the fork included, and each of a forked child's three calls,
returns within its own timeout plus ``model_oracles.EPSILON``, one second, with a budget of zero
for an ``info()`` and a traced call); 4 (every ``span.end`` arrives on a drain thread and every
orphan on the caller's); 5 (after each shutdown every recorder written to is closed, nothing is
owed, no two closes overlapped, and no child closed an inherited sink; after **every** step no
close of a sink enters at the write count of the close before it, and after every shutdown and
exit drain no sink was written after its last close returned); 6 by construction, since one
sequence drives both delivery paths and both drains; and 12, the child's half (its state, its
three calls, its event in a child recorder) and the parent's ledger unchanged by the fork.

**The close count** (SPEC-086 FR-001). Every recorder counts the delivery calls that enter it at
the first statement of the method the library calls (``emit``, or ``deliver`` for the ``deliver``
and ``http`` forms), and records that count at each ``close``'s entry and return. Counted any
later, a delivery already inside the sink when a close begins would read as a write after it. With
one caller nothing can arm a sink between the take of a close and the close, so a second close at
one count is a double close and a write after the last close returned is a write nobody owes:
the sink's own record is exact. Under four callers neither holds, because a writer can arm the
sink again between two takes (invariant 5: "a sink written to after its close is owed a second
close"), so the concurrent test keeps its two checks, never closed and overlapping, and the count
runs there only as the soak below.

**What it does not check, and why**: the **CPU half of 3** — a CPU measure over a hundred steps
under ``-n 12`` is the flake ``tests/test_worker_exit_budget.py`` measures one case at a time;
**7** needs a sink that raises, and the recorder never does (``tests/test_worker.py`` and
``tests/test_sink_losses.py`` own it); **8** needs a hostile value and no step supplies one
(``tests/test_sanitize_corpus.py``); **9** needs baggage or an adopted context and no step sets
one; **10** is the public surface and ``Runtime`` is private; **11** needs a value that could leak
into stderr and none is supplied; **13** needs a bad argument and every step is valid.

**The bound is one second past each call's own timeout, in both halves** (SPEC-086 FR-001), not
ten: the passive sink waits on nothing, so a call that spends more than its timeout plus
``EPSILON`` overran it. The session prints the worst ``elapsed - budget`` over the passing runs
(``model_oracles.gate_margin_line``), so a margin creeping toward the second is seen before it
fails. ``tests/test_worker.py`` still owns the bounds against a sink that wedges. The bound is
never widened: ``EPSILON`` is one second in every check, the soak's included, and the gating
items fail on any call past it. Only a soak item reads a failed bound further (SPEC-109),
below.

**Which runs exist is a setting** (FR-002). ``LOG_FOUNDRY_MODEL_SEEDS`` holds a comma-separated
list of integers and inclusive ``a-b`` ranges, such as ``0-999``; set, both halves run exactly those
seeds, and unset they run 0 to 15 and 0 to 23. Only the default range gates. A value that does not
parse is refused by ``tests/conftest.py`` before any test runs. A concurrent seed replays its draw,
the operations each thread makes, and not its schedule, which is the operating system's; a
sequential seed replays exactly. Every failure ends with the command that re-runs its item alone.

**The soak** (FR-003). ``LOG_FOUNDRY_MODEL_SOAK=1`` adds one item per passive form and seed that
runs the concurrent test as the gating item does, with the library's own record of what it armed,
took and put back read through five wrapped private names, and judges every sink by two rules: an
unowed repeat close (two closes at one count with nothing between their takes that owes the
second, which is a writer's arm or a log that entered after the first take and wrote before the
second) and a write after the last close returned. ``.github/workflows/model-soak.yml`` runs the
soak every night on ``main``, when dispatched, and on a pull request that changes it (SPEC-099). A
red soak item whose every finding has a shape ``tests/soak_known.py`` records under an open item
of §12 ends as an expected failure naming that item. So does a soak item whose only gating
failure is the bound's, over calls given no timeout that each returned within
``EPSILON + soak_verdict.OVERRUN_LIMIT``, 1.5 s, beside a clean or known close count: that is
the known shape ``starved-instant-call`` (SPEC-109). Anything else fails, every other gating
failure included, and a failed scheduled night stops the PR queue until a pull request files
it. ``test_the_soak_is_wired`` runs the soak's body for one seed in every session and asserts
its wiring, never its verdict; its bound is held strictly, as the gating item's is.

```
LOG_FOUNDRY_MODEL_SEEDS=0-999 poetry run pytest tests/test_invariants_model.py
LOG_FOUNDRY_MODEL_SOAK=1 LOG_FOUNDRY_MODEL_SEEDS=0-1999 poetry run pytest tests/test_invariants_model.py
```
"""

from __future__ import annotations

import ast
import collections
import contextlib
import functools
import hashlib
import json
import os
import pathlib
import random
import re
import subprocess
import sys
import threading
import time
import weakref
from dataclasses import dataclass, field
from typing import TYPE_CHECKING, Any

import pytest

import log_foundry
import soak_known
import soak_verdict
from conftest import install_worker, retire_process, run_concurrently
from log_foundry import _diag, _lifecycle
from log_foundry._lifecycle import State
from log_foundry.sinks import _engine
from log_foundry.sinks._engine import emit_via_deliver
from log_foundry.sinks.http import HTTPSink
from log_foundry.sinks.verdict import Outcome, SinkCounters, Verdict
from log_foundry.worker import Worker
from model_oracles import (
    EPSILON,
    FORMS_SOAKED,
    GATE_MARGIN,
    Arm,
    ArmWithheld,
    BoundExceeded,
    Call,
    Close,
    CloseBroken,
    Closes,
    LedgerBroken,
    Note,
    PutBack,
    Settle,
    SinkEvent,
    Stalled,
    Take,
    Write,
    check_call,
    check_late_write,
    check_ledger,
    check_repeat,
    check_unowed_repeat,
    pair_takes,
    rerun_command,
    seeds_from,
    soak_from,
    take_of_each_close,
)
from model_oracles import Ledger as OracleLedger
from model_sinks import span_ends_queued
from soak_known import Known
from test_fork_lifecycle import CHILD_TIMEOUT, run_in_child
from test_sinks_http import FakeResponse

if TYPE_CHECKING:
    from collections.abc import Callable, Iterator, Sequence

FORMS = FORMS_SOAKED
DEFAULT_SEEDS = range(16)
"""The concurrent half's gating seeds; only this range gates (SPEC-086 FR-002)."""

SEEDS = seeds_from(os.environ, DEFAULT_SEEDS)
"""The concurrent seeds this session runs: ``LOG_FOUNDRY_MODEL_SEEDS``, else the default."""

SOAK = soak_from(os.environ)
"""Whether ``LOG_FOUNDRY_MODEL_SOAK=1`` asked for the soak items (SPEC-086 FR-003)."""

THREADS = 4
OPS_PER_THREAD = 60
CLOSE_SECONDS = 0.002
"""How long a ``Recorder.close()`` takes, so two of them can be observed overlapping.

Small enough not to slow the run — the closes are concurrent by design — and large enough that
an overlap is reachable at all: at zero the window is a few bytecodes and the counter measures
nothing. Measured at this value, the defect the counter exists for failed 180 of 601 seeds.
"""

FLUSH_TIMEOUT = 2.0
SHUTDOWN_TIMEOUT = 3.0
FINAL_SHUTDOWN_TIMEOUT = 5.0
SAMPLER_JOIN = 10.0
"""How long the state sampler's thread is joined for: a test's own bookkeeping, not a library bound."""

_REPO = pathlib.Path(__file__).resolve().parent.parent
_PAGE = _REPO / "docs" / "invariants.md"


class _SoakRecord:
    """One soak run's record of every arm, take, put-back, write and close of its sinks.

    SPEC-086 FR-003. The arms, takes and put-backs come from wrappers on ``_CloseRegistry.arm``,
    ``.take`` and ``.put_back`` (SPEC-110), which the library calls holding ``_state._lock``, and
    the writes and closes from
    the recorders, under each recorder's own lock; this record's lock is a leaf taken inside
    either and never around anything, so one sink's events land in one list in the order they
    happened. A take is recorded once the library's own take has returned, still under that
    lock, so a log whose owed read came before the take always has its ``Note``, which is made
    under no library lock, recorded before the ``Take``; :func:`_install` says what that order
    guarantees and what it does not. An arm is a **writer's** when it arms the sink a writer is
    about to write: an arm of the very sink an ``api._note_orphan_emit`` on this thread was
    called for, or any arm on a thread inside ``_lifecycle._get_worker``, whose build arms the
    configured sink for the worker to write. The orphan path's sink is known, its argument, so
    its arm is matched by identity; the build's sink is resolved inside it, where a wrapper
    cannot see it without racing a concurrent ``configure()``, so a build's arm is attributed by
    the thread being inside it, and a build arms nothing but the sink it builds on.

    Attributes:
      installed: The private names wrapped, in order.
      orphan_entries: How many times ``api._note_orphan_emit`` was entered.
      builds: How many times ``_lifecycle._get_worker`` was entered.
      judged_repeat: The sinks the unowed-repeat rule was evaluated over.
      judged_late: The sinks the late-write rule was evaluated over.
      report: The failure text of a red run, empty for a clean one.
      judged: Each sink's events and close record exactly as the rules judged them, one read per
        sink, so the known-shape verdict explains the same snapshot (SPEC-099).
      entries: Every in-flight entry the library's take returned, held for the length of the test
        so that an ``id()`` a :class:`Take` or :class:`PutBack` records names one entry (SPEC-110).
    """

    def __init__(self) -> None:
        """Starts an empty record.

        Args:
          None.

        Returns:
          None.

        Raises:
          None.
        """
        self.installed: list[str] = []
        self.orphan_entries = 0
        self.builds = 0
        self.judged_repeat = 0
        self.judged_late = 0
        self.report = ""
        self.judged: list[tuple[list[SinkEvent], Closes]] = []
        self.entries: list[object] = []
        self._events: dict[int, list[SinkEvent]] = {}
        self._sinks: dict[int, object] = {}
        self._lock = threading.Lock()
        self._local = threading.local()

    def register(self, sink: object) -> None:
        """Starts recording one sink, before the library is handed it.

        Args:
          sink: The sink.

        Returns:
          None.

        Raises:
          None.
        """
        with self._lock:
            self._sinks[id(sink)] = sink
            self._events[id(sink)] = []

    def add(self, sink: object, event: SinkEvent) -> None:
        """Appends one event for a registered sink; an unregistered one is not this run's.

        Args:
          sink: The sink the event happened to.
          event: The event.

        Returns:
          None.

        Raises:
          None.
        """
        with self._lock:
            if self._sinks.get(id(sink)) is sink:
                self._events[id(sink)].append(event)

    def events_of(self, sink: object) -> list[SinkEvent]:
        """Returns a copy of one sink's events, in the order recorded.

        Args:
          sink: The sink.

        Returns:
          Its events.

        Raises:
          None.
        """
        with self._lock:
            return list(self._events.get(id(sink), ()))

    def all_events(self) -> list[SinkEvent]:
        """Returns every registered sink's events, one sink after another.

        Args:
          None.

        Returns:
          The events.

        Raises:
          None.
        """
        with self._lock:
            return [event for events in self._events.values() for event in events]

    def _frames(self) -> list[object]:
        """Returns this thread's stack of writers in progress: sinks, or :data:`_BUILD`."""
        frames = getattr(self._local, "frames", None)
        if frames is None:
            frames = self._local.frames = []
        return frames

    def entering(self, writer: object) -> None:
        """Marks this thread as inside a writer: the orphan path for a sink, or a worker build.

        Args:
          writer: The sink ``api._note_orphan_emit`` was called for, or :data:`_BUILD`.

        Returns:
          None.

        Raises:
          None.
        """
        self._frames().append(writer)
        with self._lock:
            if writer is _BUILD:
                self.builds += 1
            else:
                self.orphan_entries += 1

    def leaving(self) -> None:
        """Marks this thread as having left the writer it entered last.

        Args:
          None.

        Returns:
          None.

        Raises:
          None.
        """
        self._frames().pop()

    def by_writer(self, sink: object) -> bool:
        """Returns whether an arm of *sink* recorded now is a writer's.

        Args:
          sink: The sink being armed.

        Returns:
          Whether this thread is inside the orphan path for this very sink, or inside a build.

        Raises:
          None.
        """
        return any(frame is sink or frame is _BUILD for frame in self._frames())


_BUILD = object()
"""The writer frame :func:`_install` pushes for ``_lifecycle._get_worker``."""


_SOAK: dict[str, _SoakRecord | None] = {"run": None}
"""The soak record of the run in progress, or ``None``; set for one test by :func:`_install`."""


_WRAPPER_MARK = threading.local()
"""Set on a thread while a :class:`Mine` is inside its own close of its member (SPEC-101)."""


class _CloseRecord:
    """One recorder's write count, taken at the delivery method's first statement, and its closes.

    SPEC-086 FR-001. A recorder calls :meth:`wrote` as the first statement of the method the
    library calls, and :meth:`closing` and :meth:`closed` as the first and last of ``close``.
    Counted any later, a delivery already inside the sink when a close began reads as a write
    after it: counting at ``HTTPRecorder``'s opener rather than at ``deliver`` failed the
    late-write rule on 113 of 1,000 ``http`` runs that are clean counted at entry (the spec's
    evidence). It holds no reference to its recorder, which passes itself to each call, so the
    record keeps nothing alive. While a soak runs it also feeds :data:`_SOAK`. Each close also
    records whether a caller's wrapper made it (:data:`_WRAPPER_MARK`), which ``check_repeat``
    reads (SPEC-101 FR-004).
    """

    def __init__(self) -> None:
        """Starts at no writes and no closes.

        Args:
          None.

        Returns:
          None.

        Raises:
          None.
        """
        self._writes = 0
        self._at_entry: list[int] = []
        self._at_return: list[int] = []
        self._by_wrapper: list[bool] = []
        self._lock = threading.Lock()

    def wrote(self, sink: object) -> None:
        """Counts one delivery call entering the sink.

        Args:
          sink: The recorder it entered.

        Returns:
          None.

        Raises:
          None.
        """
        with self._lock:
            self._writes += 1
            soak = _SOAK["run"]
            if soak is not None:
                soak.add(sink, Write(threading.current_thread().name))

    def closing(self, sink: object) -> None:
        """Records the count as a close enters.

        Args:
          sink: The recorder being closed.

        Returns:
          None.

        Raises:
          None.
        """
        with self._lock:
            self._at_entry.append(self._writes)
            self._by_wrapper.append(bool(getattr(_WRAPPER_MARK, "on", False)))
            soak = _SOAK["run"]
            if soak is not None:
                name = threading.current_thread().name
                soak.add(sink, Close(self._writes, name, time.monotonic()))

    def closed(self) -> None:
        """Records the count as a close returns.

        Args:
          None.

        Returns:
          None.

        Raises:
          None.
        """
        with self._lock:
            self._at_return.append(self._writes)

    def closes(self) -> Closes:
        """Returns the record as the oracles read it.

        Args:
          None.

        Returns:
          The writes and the count at each close's entry and return.

        Raises:
          None.
        """
        with self._lock:
            return Closes(
                self._writes,
                tuple(self._at_entry),
                tuple(self._at_return),
                tuple(self._by_wrapper),
            )


class Recorder:
    """A sink that keeps every event, counts closes, and records whether two ever overlapped.

    The overlap counter is not decoration. `invariant 5`'s headline is that a sink is closed
    "**once**, by one owner, and a close in flight is waited for", and the assertion below used
    to read `sink.events and sink.closes == 0` — it could see a sink closed **zero** times and
    nothing else, so a sink closed twice, or closed twice *at the same instant*, passed. That is
    an assertion coarser than the claim it cites. With the counter, `_swap_sink`'s fenced branch
    releasing a sink another caller was already closing failed 180 of 601 seeds against a 2 ms
    `close()` (SPEC-054, second diff review); the fix is one `held` term, and this is what would
    have caught it.

    `close()` takes measurable time for the same reason: an instantaneous close cannot overlap
    with anything, so a zero-cost double is indistinguishable from correct behaviour.

    It keeps accepting after ``close()`` — the ``MemorySink`` half of SPEC-032's rule — because
    the library is *allowed* to write to a closed sink on the orphan path (SPEC-030 accepts
    logging after ``shutdown()``, and SPEC-045 owes such a sink a second close). A refusing double
    would turn that accepted behaviour into ``orphan_lost``, which the identity below also
    reconciles, but a keeping double lets the ledger say where every event went. It declares
    ``log_foundry_stop_signal`` so the stop-signal offer has somewhere to land (SPEC-027 FR-002).
    """

    log_foundry_stop_signal: threading.Event | None = None
    live: weakref.WeakSet[Recorder] = weakref.WeakSet()

    def __init__(self, emit_delay: float) -> None:
        Recorder.live.add(self)
        self.events: list[dict[str, object]] = []
        self.closes = 0
        self.inside = 0
        self.overlapped = 0
        self.emit_delay = emit_delay
        self.record = _CloseRecord()
        self._lock = threading.Lock()

    def emit(self, batch: list[dict[str, object]]) -> None:
        self.record.wrote(self)
        self._keep(batch)

    def _keep(self, batch: list[dict[str, object]]) -> None:
        """The body of :meth:`emit` past its count, so an override counts once."""
        if self.emit_delay:
            time.sleep(self.emit_delay)
        with self._lock:
            self.events.extend(batch)

    def close(self) -> None:
        self.record.closing(self)
        self._shut()
        self.record.closed()

    def _shut(self) -> None:
        """The body of :meth:`close` between its two records, so an override records once."""
        with self._lock:
            self.closes += 1
            self.inside += 1
            if self.inside > 1:
                self.overlapped += 1
        time.sleep(CLOSE_SECONDS)
        with self._lock:
            self.inside -= 1

    def count(self, message: str) -> int:
        with self._lock:
            return sum(1 for event in self.events if event.get("message") == message)

    def forget(self) -> None:
        """Drops the kept events, for :class:`HTTPRecorder`'s reason (:func:`_forget_records`)."""
        with self._lock:
            self.events.clear()


_RAISED = "raised"
_MALFORMED = "malformed"
_OUTCOME_WEIGHTS = (
    (Outcome.ACCEPTED, 0.55),
    (Outcome.RETRYABLE, 0.15),
    (Outcome.REJECTED, 0.08),
    (Outcome.DROPPED, 0.08),
    (Outcome.UNKNOWN, 0.07),
    (Outcome.SKIPPED, 0.07),
)
"""Each event's outcome per round in the ``deliver`` form, drawn per event and round."""

_ROUND_FAULT = 0.06
"""The share of rounds that raise, and again the share that return a malformed verdict."""


class DeliverRecorder(Recorder):
    """The ``deliver`` form of :class:`Recorder`: mixed verdicts, and its own ground truth.

    Every round's outcome per event is drawn from a ``random.Random`` seeded by the test seed,
    the event's ``log_id`` and the round that event is in, so a seed replays exactly; a share of
    rounds raise or return a malformed verdict instead. ``fates`` records the last mark each event
    was given — an ``Outcome``, ``"raised"`` or ``"malformed"`` — which is the engine's final fate
    for it, since the engine offers an event again only while its last mark is ``RETRYABLE``.
    ``accepted`` lists every acceptance, so a second one for an event is visible. It declares
    ``max_retries = 0``: on the worker path that is ``w + 1`` one-attempt cycles at the worker's
    0.01-0.04 s waits, on the orphan path one attempt, which keeps the file's runtime.
    """

    max_retries = 0

    def __init__(self, emit_delay: float, seed: int) -> None:
        super().__init__(emit_delay)
        self.log_foundry_counters = SinkCounters()
        self.seed = seed
        self.fates: dict[str, object] = {}
        self.accepted: list[str] = []
        self.offered: dict[str, int] = {}

    def deliver(self, batch: list[dict[str, object]]) -> Verdict:
        self.record.wrote(self)
        if self.emit_delay:
            time.sleep(self.emit_delay)
        ids = [str(event.get("log_id")) for event in batch]
        with self._lock:
            rounds = [self.offered.get(log_id, 0) for log_id in ids]
            for log_id, seen, event in zip(ids, rounds, batch, strict=True):
                self.offered[log_id] = seen + 1
                self.events.append(event)
        fault = random.Random(f"{self.seed}:{ids[0]}:{rounds[0]}:round").random()  # noqa: S311
        if fault < _ROUND_FAULT:
            self._mark(ids, _RAISED)
            raise ConnectionError("model-secret")
        if fault < 2 * _ROUND_FAULT:
            self._mark(ids, _MALFORMED)
            return Verdict(outcomes=())  # the wrong length: malformed for any non-empty batch
        outcomes = tuple(
            _draw(random.Random(f"{self.seed}:{log_id}:{seen}"))  # noqa: S311
            for log_id, seen in zip(ids, rounds, strict=True)
        )
        with self._lock:
            for log_id, outcome in zip(ids, outcomes, strict=True):
                self.fates[log_id] = outcome
                if outcome is Outcome.ACCEPTED:
                    self.accepted.append(log_id)
        return Verdict(outcomes=outcomes)

    def _mark(self, ids: list[str], mark: str) -> None:
        with self._lock:
            for log_id in ids:
                self.fates[log_id] = mark

    def emit(self, batch: list[dict[str, object]]) -> None:
        emit_via_deliver(self, batch)


_HTTP_ANSWERS = ((200, 0.7), (503, 0.15), (400, 0.1))
"""Each request's answer in the ``http`` form; the remaining share raises ``RuntimeError``."""


class HTTPRecorder(HTTPSink):
    """The ``http`` form: a shipped family sink behind a scripted opener (SPEC-073 FR-005).

    Each request's answer is drawn from a ``random.Random`` seeded by the test seed, the first
    ``log_id`` the request carried and how many times that event had been offered, so a seed
    replays exactly: a ``200``, a retryable ``503``, a ``400`` refused for good, or an opener
    ``RuntimeError`` the predicate refuses. ``accepted`` lists every event a ``2xx`` carried, so a
    second acceptance is visible; ``fates`` the last answer each event's request had; ``events``
    every event the opener was handed, which the identity reads as "offered". It declares
    ``max_retries=0``, as :class:`DeliverRecorder` does, to keep the file's runtime. It keeps
    :class:`Recorder`'s close counting for invariant 5, and defines no ``emit``, so the worker
    and the orphan path deliver to it through ``deliver``, as to any shipped family sink.

    **Its records are dropped when the test ends** (:meth:`forget`, from :func:`_forget_records`).
    A forked child's marking walk visits the objects the ownership record reaches from a live
    entry, up to a cap of 100,000, and :attr:`live` keeps a recorder alive, so its entry with
    it. Sixteen seeds of decoded events kept here added about 140,000 objects to that walk in
    the pytest worker that ran them, measured before SPEC-081, enough to trip the cap in
    ``tests/test_fork_lifecycle.py`` when it ran later in the same worker.
    """

    live: weakref.WeakSet[HTTPRecorder] = weakref.WeakSet()

    def __init__(self, emit_delay: float, seed: int) -> None:
        super().__init__("http://model", max_retries=0, max_batch_count=3, opener=self._answer)
        HTTPRecorder.live.add(self)
        self.emit_delay = emit_delay
        self.seed = seed
        self.events: list[dict[str, object]] = []
        self.accepted: list[str] = []
        self.fates: dict[str, object] = {}
        self.offered: dict[str, int] = {}
        self.closes = 0
        self.inside = 0
        self.overlapped = 0
        self.record = _CloseRecord()
        self._lock = threading.Lock()

    def deliver(self, batch: list[dict[str, object]]) -> Verdict:
        """Counts the delivery call at its first statement, then runs ``HTTPSink``'s round.

        The library calls ``deliver`` for this class, not the opener, and a class whose own body
        defines ``deliver`` keeps being offered it: ``HTTPSink.__init_subclass__`` leaves such a
        class alone, and the probe finds this ``deliver`` no later in the MRO than the ``emit``
        it inherits (SPEC-086 FR-001).
        """
        self.record.wrote(self)
        return super().deliver(batch)

    def _answer(self, request: Any, timeout: float | None = None) -> FakeResponse:
        if self.emit_delay:
            time.sleep(self.emit_delay)
        batch = [json.loads(line) for line in request.data.decode().splitlines() if line]
        ids = [str(event.get("log_id")) for event in batch]
        with self._lock:
            seen = self.offered.get(ids[0], 0)
            for log_id, event in zip(ids, batch, strict=True):
                self.offered[log_id] = self.offered.get(log_id, 0) + 1
                self.events.append(event)
        roll = random.Random(f"{self.seed}:{ids[0]}:{seen}:http").random()  # noqa: S311
        status = 0
        for code, weight in _HTTP_ANSWERS:
            if roll < weight:
                status = code
                break
            roll -= weight
        with self._lock:
            for log_id in ids:
                self.fates[log_id] = status
            if status == 200:
                self.accepted.extend(ids)
        if not status:
            raise RuntimeError("model-secret")
        return FakeResponse(status, b"")

    def close(self) -> None:
        self.record.closing(self)
        with self._lock:
            self.closes += 1
            self.inside += 1
            if self.inside > 1:
                self.overlapped += 1
        time.sleep(CLOSE_SECONDS)
        with self._lock:
            self.inside -= 1
        self.record.closed()

    def count(self, message: str) -> int:
        with self._lock:
            return sum(1 for event in self.events if event.get("message") == message)

    def forget(self) -> None:
        """Drops every record, so nothing this recorder saw outlives the test that read it."""
        with self._lock:
            self.events.clear()
            self.accepted.clear()
            self.fates.clear()
            self.offered.clear()


@pytest.fixture(autouse=True)
def _forget_records() -> Any:
    """Clears every recorder's records once its test has asserted on them.

    A recorder handed to the library keeps an entry in ``_lifecycle._state._owned`` while it is
    alive, and a later fork test's marking walk visits the objects a live, unclosed entry
    reaches, up to ``_MARKING_CEILING``. :class:`HTTPRecorder` measured that hazard; the sequential driver hands
    the library a recorder per ``configure`` and per default resolution, so both kinds are cleared.
    """
    yield
    for recorder in list(HTTPRecorder.live):
        recorder.forget()
    for kept in list(Recorder.live):
        kept.forget()


def _draw(rng: random.Random) -> Outcome:
    """One outcome by :data:`_OUTCOME_WEIGHTS`."""
    roll = rng.random()
    for outcome, weight in _OUTCOME_WEIGHTS:
        if roll < weight:
            return outcome
        roll -= weight
    return Outcome.ACCEPTED


@dataclass
class Ledger:
    """What the actors did, counted where they did it, so the identity has a left-hand side."""

    spans: int = 0
    orphans: int = 0
    sinks: list[Recorder] = field(default_factory=list)
    calls: list[Call] = field(default_factory=list)
    form: str = "emit"
    seed: int = 0
    soak: _SoakRecord | None = None
    _lock: threading.Lock = field(default_factory=threading.Lock)

    def add_sink(self, sink: Recorder) -> None:
        """Keeps a sink before the library is handed it, and starts the soak's record of it."""
        if self.soak is not None:
            self.soak.register(sink)
        with self._lock:
            self.sinks.append(sink)

    def note(self, **counts: int) -> None:
        with self._lock:
            for name, value in counts.items():
                setattr(self, name, getattr(self, name) + value)

    def timed(self, name: str, budget: float, call: Callable[[], object]) -> None:
        """Makes one library call and records it, for the bound judged after the run (FR-001).

        Judged after the run rather than here, because an assertion raised on an actor's thread
        would reach ``run_concurrently`` and read as an escaped exception, invariant 1's failure.
        """
        began = time.monotonic()
        call()
        ended = time.monotonic()
        with self._lock:
            self.calls.append(Call(name, threading.get_ident(), budget, began, ended))


@log_foundry.trace
def _inner() -> None:
    log_foundry.info("in")


@log_foundry.trace
def _outer(nested: bool) -> None:
    log_foundry.info("in")
    if nested:
        _inner()


def _actor(ledger: Ledger, rng: random.Random, *, shutdown_in_mix: bool) -> None:
    """One thread's worth of the operation mix; the weights favour the calls that carry events.

    Half the seeds keep ``shutdown()`` out of the mix, so the only shutdown is the final one and
    the clean path is exercised alone. With a second call always following, the idempotent
    branch's own close masks a clean-path close that never ran — measured: deleting the clean
    path's ``_close_if_owed`` survived every seed until this split existed.
    """
    for _ in range(OPS_PER_THREAD):
        roll = rng.random()
        if roll < 0.55 or (roll >= 0.95 and not shutdown_in_mix):
            nested = rng.random() < 0.3
            ledger.timed("span", 0.0, functools.partial(_outer, nested))
            ledger.note(spans=2 if nested else 1)
        elif roll < 0.75:
            ledger.timed("info", 0.0, functools.partial(log_foundry.info, "orphan"))
            ledger.note(orphans=1)
        elif roll < 0.85:
            flush = functools.partial(log_foundry.flush, timeout=FLUSH_TIMEOUT)
            ledger.timed("flush", FLUSH_TIMEOUT, flush)
        elif roll < 0.95:
            sink = _recorder(ledger, rng.choice([0.0, 0.0, 0.002]))
            ledger.add_sink(sink)
            change = functools.partial(log_foundry.configure, service="model", sink=sink)
            ledger.timed("configure", _lifecycle.DEFAULT_SWAP_TIMEOUT, change)
        else:
            stop = functools.partial(log_foundry.shutdown, timeout=SHUTDOWN_TIMEOUT)
            ledger.timed("shutdown", SHUTDOWN_TIMEOUT, stop)


def _recorder(ledger: Ledger, emit_delay: float) -> Recorder:
    """A recorder of the ledger's form."""
    if ledger.form == "deliver":
        return DeliverRecorder(emit_delay, ledger.seed)
    if ledger.form == "http":
        return HTTPRecorder(emit_delay, ledger.seed)  # type: ignore[return-value]
    return Recorder(emit_delay)


@dataclass
class _Runs:
    """Every ``run_delivery`` call and every exit batch declined unattempted, with the workers.

    ``declined`` is each declined batch's size and its events' ``(log_id, message)``: such a
    batch never reaches ``run_delivery`` or a recorder, yet it is one ``failed_batches``, its
    events are in a lost line (SPEC-090 FR-003), and its ``span.end`` events have left the queue.
    The events are read from the ``_emit_pending`` call that declined it, on its own thread.
    """

    calls: list[tuple[list[str], str, _engine.Delivery]] = field(default_factory=list)
    declined: list[tuple[int, list[tuple[str, object]]]] = field(default_factory=list)
    workers: dict[int, object] = field(default_factory=dict)
    _lock: threading.Lock = field(default_factory=threading.Lock)


def _ends_out_of_the_queue(offered: set[str], runs: _Runs, where: str) -> int:
    """Counts the ``span.end`` events that left the worker's queue, offered or declined.

    An event offered to a recorder is out of the queue whatever its fate; one in an exit batch
    declined unattempted was never offered, yet it left the queue as a ``failed_batches`` too
    (SPEC-090 FR-003). The two sets are disjoint, since an event offered and then declined
    would be one handled twice, and an overlap is reported rather than absorbed by a union.
    """
    declined = [i for _, batch in runs.declined for i, m in batch if m == "span.end"]
    both = offered.intersection(declined)
    assert not both, f"invariant 2 (a span.end offered and declined): {sorted(both)[:5]} {where}"
    return len(offered) + len(set(declined))


def _spy_on_runs(monkeypatch: pytest.MonkeyPatch) -> _Runs:
    """Records each ``run_delivery`` call's batch, path and ``Delivery``, and each declined batch."""
    runs = _Runs()
    real = _engine.run_delivery
    real_decline = Worker._decline_exit_batch
    real_pending = Worker._emit_pending
    held = threading.local()

    def emit_pending(self: Worker, pending: list[list[dict[str, object]]]) -> None:
        held.batch = [(str(e.get("log_id")), e.get("message")) for es in pending for e in es]
        try:
            real_pending(self, pending)
        finally:
            held.batch = None

    def decline(self: Worker, size: int) -> None:
        real_decline(self, size)
        with runs._lock:
            runs.declined.append((size, getattr(held, "batch", None) or []))
            runs.workers[id(self)] = self

    def spy(sink: object, batch: list[dict[str, object]], **kwargs: object) -> object:
        ids = [str(event.get("log_id")) for event in batch]
        path = "orphan" if kwargs.get("worker_retries") is None else "worker"
        result = real(sink, batch, **kwargs)  # type: ignore[arg-type]
        if result is not None:
            with runs._lock:
                runs.calls.append((ids, path, result))
                owner = getattr(kwargs.get("decline"), "__self__", None)
                if owner is not None:
                    runs.workers[id(owner)] = owner
        return result

    monkeypatch.setattr(_engine, "run_delivery", spy)
    monkeypatch.setattr(Worker, "_decline_exit_batch", decline)
    monkeypatch.setattr(Worker, "_emit_pending", emit_pending)
    return runs


class _StateSampler:
    """Reads ``Runtime.state`` in a loop on its own thread while the actors run.

    Under concurrency the state is not determined, so the only claim is that the observer always
    answers a ``State`` and never raises (SPEC-077 FR-004).
    """

    def __init__(self) -> None:
        self.reads = 0
        self.wrong: list[object] = []
        self._done = threading.Event()
        self._thread = threading.Thread(target=self._run, name="state-sampler", daemon=True)

    def _run(self) -> None:
        while not self._done.is_set():
            try:
                read = _lifecycle._state.state
            except BaseException as exc:
                self.wrong.append(exc)
                return
            if not isinstance(read, State):
                self.wrong.append(read)
            self.reads += 1
            self._done.wait(0.001)

    def start(self) -> None:
        self._thread.start()

    def stop(self) -> None:
        self._done.set()
        self._thread.join(SAMPLER_JOIN)


def _stranded_markers() -> int:
    """Counts the flush markers left on the retired worker's queue after the final shutdown.

    ``Health.queued`` is ``qsize()`` and counts them alongside real submissions — a ``flush()``
    marker stranded by a racing ``shutdown()`` is answered and then counted for the life of the
    process, as its docstring says (SPEC-050 FR-001). The identity subtracts them: they are not
    spans, and a marker's own ``FlushResult`` cannot be used instead, since the ledger keeps no
    per-call results and a stranded marker's caller reads ``thread-died`` or ``abandoned``, the
    same words a swept one can read. Measured before this existed: about one seed in eight read
    ``queued`` one or two markers high and the ledger did not balance. The ``_SHUTDOWN`` sentinel
    is counted too — it is stranded only by a terminal drain failure, which the recorder cannot
    cause, and it is not a span either.
    """
    worker = _lifecycle._state.worker_exists()
    if worker is None:
        return 0
    with worker._queue.mutex:
        return sum(1 for item in worker._queue.queue if not isinstance(item, list))


def _concurrent_params(seeds: tuple[int, ...]) -> list[Any]:
    """One ``(form, seed)`` per passive form and seed, each id naming both (SPEC-086 FR-002)."""
    return [pytest.param(form, seed, id=f"{form}-seed{seed}") for seed in seeds for form in FORMS]


@contextlib.contextmanager
def _rerun_on_failure(
    request: pytest.FixtureRequest, seed: int, *, concurrent: bool, soak: bool = False
) -> Iterator[None]:
    """Ends any failure inside it with the one command that re-runs its item alone (FR-002).

    It catches every ``Exception`` and pytest's ``fail()`` alike, a ``ValueError`` from reading
    a forked child's report included, and adds the command as a note before re-raising, so the
    original traceback and message survive and the command is the last thing the failure says.
    """
    try:
        yield
    except (Exception, pytest.fail.Exception) as exc:
        lines = []
        if concurrent:
            lines.append(
                "A concurrent seed replays its draw, the operations each thread makes, and not "
                "its schedule, which is the operating system's: a re-run can pass."
            )
        lines.append(f"Re-run it alone: {rerun_command(request.node.nodeid, seed, soak=soak)}")
        exc.add_note("\n".join(lines))
        raise


def _bounded(call: Call, where: str) -> float:
    """Holds one call to ``elapsed <= budget + EPSILON`` and returns its margin (FR-001).

    No sink-code interval is subtracted: a passive recorder waits on nothing, so all of a call's
    time is the library's.
    """
    try:
        check_call(call, ())
    except (BoundExceeded, Stalled) as exc:
        raise AssertionError(
            f"invariant 3 (within its timeout plus {EPSILON:.1f} s): "
            f"{' '.join(exc.signatures)}, {exc.detail}; {_machine()} {where}"
        ) from exc
    return (call.ended - call.began) - call.budget


def _machine() -> str:
    """How loaded this machine was when a bound failed, so starvation reads apart from a stall.

    Under 40 busy-loops on a 10-core machine, a load of 81 to 112, 4 of 6 runs of this file
    failed a zero-budget call at 1.03 to 1.35 s of own time; at a load of 50 to 55 it was green 13
    of 13. The bound is not skipped or widened under load, since that would let a real stall pass
    as starvation; the failure says how starved the run was, and a reader decides. A soak item
    reads a small overrun of calls given no timeout as a known shape only after the bound has
    failed it (SPEC-109, :func:`_soak_item`), and the load average is never the condition: the
    soak's own ``-n 12`` keeps the runner loaded every night, so a load threshold would
    separate nothing.
    """
    try:
        one, five, fifteen = os.getloadavg()
    except OSError:
        return f"load average unavailable on {os.cpu_count()} CPUs"
    return f"load average {one:.1f} / {five:.1f} / {fifteen:.1f} on {os.cpu_count()} CPUs"


class _OverBound(AssertionError):
    """A run's calls over their bound: the first one's message, and every one of them.

    SPEC-109 FR-001. Its message is the text :func:`_bounded` builds for the first over-bound call
    in ledger order, and its ``__cause__`` is that call's ``Stalled`` or ``BoundExceeded``, so a
    reader sees exactly what a bound failure said before. Only the soak item reads ``calls``, to
    decide whether the overrun is the known starved-call shape; the type decides, never the text,
    so a plain ``AssertionError`` that happens to read like a bound message is never an overrun.

    Attributes:
      calls: Every over-bound call, in ledger order.
    """

    def __init__(self, message: str, calls: tuple[Call, ...]) -> None:
        """Keeps the first call's message and every over-bound call.

        Args:
          message: The bound's message for the first over-bound call.
          calls: Every over-bound call, in ledger order.

        Returns:
          None.

        Raises:
          None.
        """
        super().__init__(message)
        self.calls = calls


OUTSIDE_PAST = "a call ran past EPSILON + OVERRUN_LIMIT"
OUTSIDE_BUDGET = "a call had a budget"
OUTSIDE_UNKNOWN = "a close-count finding has no known shape"
OUTSIDE_NO_ROW = "the table has no overrun row"


def _note_what_was_outside(exc: _OverBound, unknown: bool) -> None:
    """Notes every over-bound call and each condition that put a soak item outside the overrun.

    SPEC-109 FR-001, from the second diff review. The message names only the first over-bound
    call, by the bound's own rule, so an item failed by a later call past the limit, or by one
    with a budget, would read like the excused shape. The note lists every call in ``exc.calls``
    (its name, its budget and its elapsed time to the millisecond) and names each condition that
    holds: a call past ``EPSILON + OVERRUN_LIMIT``, a call with a budget, a close-count finding
    with no known shape, or, when none of those holds, a table with no overrun row. It goes in
    before the last note, so the command that re-runs the item stays the last thing the failure
    says, and the object is left as it is, for the bare ``raise`` that follows.

    Args:
      exc: The over-bound failure, already carrying its re-run note.
      unknown: Whether the close count found something no known shape explains.

    Returns:
      None.

    Raises:
      None.
    """
    limit = EPSILON + soak_verdict.OVERRUN_LIMIT
    found = []
    if any(call.ended - call.began > limit for call in exc.calls):
        found.append(f"{OUTSIDE_PAST}, {limit:.3f} s")
    if any(call.budget > 0.0 for call in exc.calls):
        found.append(OUTSIDE_BUDGET)
    if unknown:
        found.append(OUTSIDE_UNKNOWN)
    if not found:
        found.append(OUTSIDE_NO_ROW)
    calls = ", ".join(
        f"{call.name} budget {call.budget:.3f} s took {call.ended - call.began:.3f} s"
        for call in exc.calls
    )
    line = f"Outside the known overrun shape: {'; '.join(found)}. Over-bound calls: {calls}."
    notes = getattr(exc, "__notes__", None)
    if notes:
        notes.insert(len(notes) - 1, line)
    else:
        exc.add_note(line)


def _check_bounds(calls: Sequence[Call], where: str) -> float:
    """Every call's bound; the worst margin, or _OverBound naming the first over-bound call.

    SPEC-109 FR-001. Every call is held by :func:`_bounded`, so the message and its chained
    model failure are built exactly as a single bound failure builds them, and every call is read
    rather than stopping at the first, so the soak can judge them all. The ``raise`` sits outside
    every ``except``, so its only cause is the one named. An empty ``calls`` raises the
    ``ValueError`` ``max`` raises, as the line this replaced did; a run's ledger always holds its
    first ``configure`` and its final shutdown.

    Args:
      calls: The run's calls, in ledger order.
      where: The run's picture, which ends each message.

    Returns:
      The worst ``elapsed - budget`` when no call is over its bound.

    Raises:
      _OverBound: When any call is over its bound.
    """
    margins: list[float] = []
    over: list[Call] = []
    first: AssertionError | None = None
    for call in calls:
        try:
            margins.append(_bounded(call, where))
        except AssertionError as exc:
            if first is None:
                first = exc
            over.append(call)
    if first is not None:
        raise _OverBound(str(first), tuple(over)) from first.__cause__
    return max(margins)


_WRAPPED: tuple[tuple[object, str, str], ...] = (
    (_lifecycle._CloseRegistry, "arm", "_lifecycle._CloseRegistry.arm"),
    (_lifecycle._CloseRegistry, "take", "_lifecycle._CloseRegistry.take"),
    (log_foundry.api, "_note_orphan_emit", "log_foundry.api._note_orphan_emit"),
    (_lifecycle, "_get_worker", "_lifecycle._get_worker"),
    (_lifecycle._CloseRegistry, "put_back", "_lifecycle._CloseRegistry.put_back"),
    (_lifecycle._CloseRegistry, "arm_withheld", "_lifecycle._CloseRegistry.arm_withheld"),
    (_lifecycle._CloseRegistry, "settle", "_lifecycle._CloseRegistry.settle"),
)
"""The seven private names the soak wraps, by owner, attribute and the name it reports.

``api._note_orphan_emit`` is called as a global of ``api`` and ``_lifecycle._get_worker`` as an
attribute of ``_lifecycle`` (``decorator.py``), the only callers of either, so a patch of each
intercepts every call, here and at ``31dda162``.

``_CloseRegistry.put_back`` (SPEC-110) is called as a method of ``_state._closes`` by its one
caller, ``_put_back_ordered``, so a patch of the class intercepts every call too, and so are
``arm_withheld`` and ``settle`` (SPEC-119), each a method of the registry called on
``_state._closes`` by ``_swap_sink`` and the take sites.
"""


def _install(monkeypatch: pytest.MonkeyPatch, soak: _SoakRecord) -> None:
    """Wraps the seven private names for the length of one test, by name (SPEC-086 FR-003).

    A name that no longer exists fails the item instead of silencing it: a rename would
    otherwise leave the soak reading no arms or takes, and every repeat close would look unowed,
    or none would be recorded at all. SPEC-099 FR-001: each arm and take records the name of the
    library function that called it, read from the caller's frame, and the orphan path records a
    ``Note`` for its sink at entry, before its owed check, so a log that finds the sink already
    owed and arms nothing is still seen entering. SPEC-110: each take also records the ``id()``
    of the in-flight entry the library's take returned, which the record keeps alive for the
    test, and each put-back records a ``PutBack`` naming the entry it discharged. SPEC-119: a
    withheld arm records an ``ArmWithheld``, which owes no close and so excuses no repeat, and a
    settle records a ``Settle`` naming the take's entry it discharged with no close of the sink,
    which ``pair_takes`` walks as it walks a put-back.

    **A take is recorded after the library's own take returns, not before it is called.** The
    library's take pops the sink from the owed record in its first statement, and the orphan path
    reads that record without ``_state._lock``. Recorded first, a ``Take`` could precede the
    ``Note`` of a log whose owed read still found the sink owed, in the few bytecodes before the
    pop: that log armed nothing and wrote after the close, which was §12's orphan late write until
    SPEC-116 had every take read the marks after its pop and put such a sink back, and its record
    said the log entered after the take, which no known row may explain.

    Recorded after the pop, and still under the ``_state._lock`` every caller of ``take`` holds,
    the order guarantees one direction. A log whose owed read came before the pop made its
    ``Note`` before that read, so before the ``Take``; a ``Note`` recorded after a ``Take`` can
    therefore only be a log whose read followed that take's pop.

    The converse is not guaranteed. A log can make its ``Note`` before the ``Take`` is recorded
    and read the owed record after the pop, and it then meets one of three things. It misses,
    waits for the lock behind the taker and arms the sink itself. Or it finds the sink owed
    because something armed it again. Either arm is made under that same lock, so it is recorded
    after the ``Take``. Or it finds the sink owed because the library put the taken sink back
    (``_CloseRegistry.put_back``, for a take whose close was never handed off), which arms
    nothing. The soak records that as a ``PutBack``, once the library's put-back has returned and
    the sink is owed again, under the ``_state._lock`` each of its callers holds (since SPEC-116
    they include every take's second read of the marks, which puts back a sink a log is inside),
    so its order against
    every ``Arm`` and ``Take`` is the true one too (SPEC-110).

    So a ``Note`` before a ``Take`` with no ``Arm`` after that ``Take`` can only be a log that
    passed its owed check before the take, or one whose read followed a take the record shows
    undone. Both rules read a put-back as its take's undoing, through ``pair_takes``. The repeat
    rule pairs no close with an undone take, so the next close is paired with the take that did
    close it, and against that take such a log's ``Note`` reads true: it passed its owed check
    before it. The late-write row reads the last take no put-back undid, and explains nothing
    once a put-back follows that take, since the library then still owes the sink a close. A
    put-back that names no single pending take is ``unpaired-put-back``, which no row explains:
    a wiring failure, or a close the take's owner did not make (``pair_takes`` names the causes). Nor is every log that passed its owed check before a take recorded with no ``Arm``
    after it: another log arming the sink later leaves one, and the late-write row, which is
    narrower than "passed before the take" on purpose, declines.

    For the repeat rule, a log whose ``Note`` precedes the ``Take`` and whose read followed the
    pop reads as having entered before the take. With no put-back, the rule then excuses a
    second close by that log's own arm where it made one and never by its ``Note``, so what is
    left of that boundary fails closed: a second close such a log did owe is reported, not
    hidden.

    A ``Take`` is still recorded before any close it owns enters, because the close is run with
    the entry this wrapper has yet to return. The arm wrapper keeps its order, record first: arms
    and takes are both recorded under the lock, so their order relative to each other is the true
    one either way, and no rule compares a ``Note`` with an ``Arm``.
    """
    for owner, name, label in _WRAPPED:
        if name not in vars(owner):
            pytest.fail(f"the soak cannot wrap {label}: the name no longer exists")
    real_arm = _lifecycle._CloseRegistry.arm
    real_take = _lifecycle._CloseRegistry.take
    real_note = log_foundry.api._note_orphan_emit
    real_build = _lifecycle._get_worker
    real_put_back = _lifecycle._CloseRegistry.put_back
    real_arm_withheld = _lifecycle._CloseRegistry.arm_withheld
    real_settle = _lifecycle._CloseRegistry.settle

    def arm(registry: Any, sink: Any) -> None:
        by = sys._getframe(1).f_code.co_name
        soak.add(sink, Arm(by_writer=soak.by_writer(sink), by=by))
        real_arm(registry, sink)

    def take(registry: Any, sink: Any, rule: Any) -> Any:
        by = sys._getframe(1).f_code.co_name
        taken = real_take(registry, sink, rule)
        soak.entries.append(taken)
        soak.add(sink, Take(by=by, entry=id(taken)))
        return taken

    def put_back(registry: Any, sink: Any, close: Any) -> None:
        by = sys._getframe(1).f_code.co_name
        real_put_back(registry, sink, close)
        soak.add(sink, PutBack(entry=id(close), by=by))

    def arm_withheld(registry: Any, sink: Any, members: Any, marking: Any, folded: Any) -> None:
        by = sys._getframe(1).f_code.co_name
        soak.add(sink, ArmWithheld(by=by))
        real_arm_withheld(registry, sink, members, marking, folded)

    def settle(registry: Any, sink: Any, close: Any, pairs: Any, **kwargs: Any) -> None:
        by = sys._getframe(1).f_code.co_name
        real_settle(registry, sink, close, pairs, **kwargs)
        soak.entries.append(close)
        soak.add(sink, Settle(entry=id(close), by=by))

    def note(sink: Any) -> None:
        soak.add(sink, Note(threading.current_thread().name))
        soak.entering(sink)
        try:
            real_note(sink)
        finally:
            soak.leaving()

    def build() -> Any:
        soak.entering(_BUILD)
        try:
            return real_build()
        finally:
            soak.leaving()

    monkeypatch.setitem(_SOAK, "run", soak)
    monkeypatch.setattr(_lifecycle._CloseRegistry, "arm", arm)
    monkeypatch.setattr(_lifecycle._CloseRegistry, "take", take)
    monkeypatch.setattr(log_foundry.api, "_note_orphan_emit", note)
    monkeypatch.setattr(_lifecycle, "_get_worker", build)
    monkeypatch.setattr(_lifecycle._CloseRegistry, "put_back", put_back)
    monkeypatch.setattr(_lifecycle._CloseRegistry, "arm_withheld", arm_withheld)
    monkeypatch.setattr(_lifecycle._CloseRegistry, "settle", settle)
    soak.installed = [label for _, _, label in _WRAPPED]


def _judge_soak(soak: _SoakRecord, ledger: Ledger, err: str) -> str:
    """Judges every sink the run handed the library by the soak's two rules (SPEC-086 FR-003).

    No run and no sink is exempt. Returns the failure text, empty when every sink is clean, and
    leaves each sink's events and close record, read once, in ``soak.judged`` (SPEC-099), so the
    known-shape verdict explains exactly what was judged.
    """
    found: list[str] = []
    soak.judged = []
    for index, sink in enumerate(ledger.sinks):
        events = soak.events_of(sink)
        closes = sink.record.closes()
        soak.judged.append((events, closes))
        keys: list[str] = []
        soak.judged_repeat += 1
        try:
            check_unowed_repeat(events)
        except CloseBroken as exc:
            keys.extend(exc.signatures)
        soak.judged_late += 1
        try:
            check_late_write(closes)
        except CloseBroken as exc:
            keys.extend(exc.signatures)
        if keys:
            found.append(_sink_record(index, keys, events, closes))
    if not found:
        return ""
    stderr = [line for line in err.splitlines() if line.startswith("log-foundry")]
    return "\n".join(
        [
            (
                f"soak {ledger.form} seed={ledger.seed}: invariant 5 (a close per write, owed by "
                f"its writer) broke on {len(found)} of {len(ledger.sinks)} sinks"
            ),
            *found,
            f"the library's stderr ({len(stderr)} lines):",
            *(f"  {line}" for line in stderr),
            f"log_foundry.__file__={log_foundry.__file__}",
        ]
    )


def _sink_record(index: int, keys: list[str], events: list[SinkEvent], closes: Closes) -> str:
    """One failing sink's record: each close's counts and thread, the gaps, and what lay between.

    SPEC-099 FR-001: each mark carries its label, ``arm(writer:_note_orphan_emit)``,
    ``take(_close_owed)``, ``note(<thread>)`` or ``put-back(_put_back_ordered)`` (SPEC-110), and
    the record ends with what was recorded after
    the last close, or ``nothing``: a late write is exactly what comes after it.
    """
    lines = [f"sink {index}: {' '.join(keys)}; writes={closes.writes}"]
    marks: list[str] = []
    seen = 0
    previous: float | None = None
    for event in events:
        if isinstance(event, Close):
            returned = closes.at_return[seen] if seen < len(closes.at_return) else None
            gap = "" if previous is None else f", {1000 * (event.at - previous):.1f} ms after"
            between = " ".join(marks) or "nothing"
            lines.append(
                f"  close {seen}: entered at {event.count}, returned at {returned}, on "
                f"{event.thread}{gap}; arms, notes, writes, takes and put-backs before it: "
                f"{between}"
            )
            previous = event.at
            seen += 1
            marks = []
        elif isinstance(event, Arm):
            marks.append(f"arm({'writer' if event.by_writer else 'change'}:{event.by})")
        elif isinstance(event, Take):
            marks.append(f"take({event.by})")
        elif isinstance(event, Write):
            marks.append(f"write({event.thread})")
        elif isinstance(event, Note):
            marks.append(f"note({event.thread})")
        elif isinstance(event, PutBack):
            marks.append(f"put-back({event.by})")
    lines.append(f"  after the last close: {' '.join(marks) or 'nothing'}")
    return "\n".join(lines)


def _interleaving(
    seed: int,
    form: str,
    monkeypatch: pytest.MonkeyPatch,
    capfd: pytest.CaptureFixture[str],
    soak: _SoakRecord | None,
) -> tuple[Ledger, float]:
    """Runs one seeded interleaving and makes every gating assertion; the soak judges too.

    Shared by the gating item, the soak item and the wiring test, so a soak runs the concurrent
    half exactly as the gate does. With a soak record its two rules are judged right after the
    final shutdown, before the gating assertions, and a gating failure carries the soak's text
    as a note, so neither can hide the other; the soak's own verdict is left in ``soak.report``.

    Returns:
      The ledger, and the worst ``elapsed - budget`` over every call the run made.
    """
    ledger = Ledger(form=form, seed=seed, soak=soak)
    runs = _spy_on_runs(monkeypatch) if form != "emit" else None
    if form == "http":
        monkeypatch.setattr("log_foundry.sinks._retry.wait", lambda _delay, _stop=None: None)
    if soak is not None:
        _install(monkeypatch, soak)
    first = _recorder(ledger, random.Random(seed).choice([0.0, 0.0, 0.002]))  # noqa: S311
    ledger.add_sink(first)
    change = functools.partial(log_foundry.configure, service="model", sink=first)
    ledger.timed("configure", _lifecycle.DEFAULT_SWAP_TIMEOUT, change)

    def work(index: int, _iteration: int) -> None:
        _actor(ledger, random.Random(seed * 10 + index), shutdown_in_mix=seed % 2 == 0)  # noqa: S311

    sampler = _StateSampler()
    sampler.start()
    try:
        escaped = run_concurrently(work, threads=THREADS)
    finally:
        sampler.stop()
    stop = functools.partial(log_foundry.shutdown, timeout=FINAL_SHUTDOWN_TIMEOUT)
    ledger.timed("final-shutdown", FINAL_SHUTDOWN_TIMEOUT, stop)
    final_state = _lifecycle._state.state
    tokens_left = len(_lifecycle._state._swaps_running) + len(_lifecycle._state._stops_running)
    health = log_foundry.health()
    markers = _stranded_markers()
    queued = health.queued - markers
    ends_queued = span_ends_queued()
    err = capfd.readouterr().err
    if soak is not None:
        soak.report = _judge_soak(soak, ledger, err)

    ends = sum(sink.count("span.end") for sink in ledger.sinks)
    orphans = sum(sink.count("orphan") for sink in ledger.sinks)
    if runs is not None:
        # In the deliver form an event offered to the sink has a fate rather than a delivery: a
        # span.end offered once is out of the queue whatever its fate (a failed worker run is
        # failed_batches, held below), and an orphan whose run failed is the orphan_lost term,
        # so "delivered" is the orphans whose run settled.
        offered = {e for s in ledger.sinks for e in _ids(s, "span.end")}
        ends = _ends_out_of_the_queue(offered, runs, f"seed={seed} form={form}")
        failed_orphans = sum(1 for _, path, d in runs.calls if path == "orphan" and d.failed)
        orphans = len({e for s in ledger.sinks for e in _ids(s, "orphan")}) - failed_orphans
    unclosed = [i for i, sink in enumerate(ledger.sinks) if sink.events and sink.closes == 0]
    overlapped = [i for i, sink in enumerate(ledger.sinks) if sink.overlapped]
    picture = (
        f"seed={seed} spans={ledger.spans} span.end={ends} queued={health.queued} "
        f"span.end_queued={ends_queued} "
        f"markers={markers} dropped={health.dropped} in_span_lost={health.in_span_lost} | "
        f"orphans={ledger.orphans} delivered={orphans} orphan_lost={health.orphan_lost} | "
        f"failed_batches={health.failed_batches} incomplete_swaps={health.incomplete_swaps} "
        f"stopped_reason={health.stopped_reason} after_shutdown={health.submitted_after_shutdown} "
        f"sinks={len(ledger.sinks)} "
        f"unclosed={unclosed} overlapped={overlapped} escaped={escaped!r}"
    )

    try:
        assert not escaped, f"invariant 1 (never fail the caller): {picture}"
        assert not sampler.wrong, f"invariant 1 (state always answers a State): {sampler.wrong[:3]}"
        assert sampler.reads, "the sampler never read the state, so it checked nothing"
        assert final_state is State.CLOSED, f"after the final shutdown: {final_state} {picture}"
        assert tokens_left == 0, f"a token outlived its call: {tokens_left} {picture}"
        assert health.in_span_lost == 0, f"nothing here can fail assembly: {picture}"
        if runs is None:
            assert health.failed_batches == 0, f"the recorder never raises: {picture}"
        elif form == "http":
            _assert_the_http_ledger(ledger, runs, health.orphan_lost, err, picture)
        else:
            _assert_the_deliver_ledger(ledger, runs, health.orphan_lost, err, picture)
        assert ends + ends_queued + health.dropped == ledger.spans, (
            f"invariant 2 (spans): {picture}"
        )
        assert orphans + health.orphan_lost == ledger.orphans, f"invariant 2 (orphans): {picture}"
        assert health.retired, f"invariant 2 (a shutdown ran, so retired reports it): {picture}"
        assert health.submitted_after_shutdown >= queued, (
            f"invariant 2 (what a shutdown left queued was counted as submitted after it): "
            f"{picture}"
        )
        assert not unclosed, f"invariant 5 (every sink written to is closed): {picture}"
        assert not overlapped, (
            f"invariant 5 (closed **once**, and a close in flight is waited for): {picture}"
        )
        worst = _check_bounds(ledger.calls, picture)
    except AssertionError as exc:
        if soak is not None and soak.report:
            exc.add_note(soak.report)
        raise
    return ledger, worst


@pytest.mark.parametrize(("form", "seed"), _concurrent_params(SEEDS))
def test_the_accounting_identity_holds_under_every_interleaving(
    seed: int,
    form: str,
    monkeypatch: pytest.MonkeyPatch,
    capfd: pytest.CaptureFixture[str],
    request: pytest.FixtureRequest,
    record_property: Callable[[str, object], None],
) -> None:
    """Invariants 1, 2, 3, 5 and 6 of ``docs/invariants.md``, over one seeded interleaving.

    The identity is the whole test: every span the actors started is either delivered as a
    ``span.end``, still queued where a ``shutdown()`` left it, or counted as dropped; every
    orphan is delivered or counted in ``orphan_lost``; nothing is missing and nothing is counted
    twice. A regression in the lifecycle plumbing shows up here as a seed whose ledger does not
    balance, before anyone has written the test that names it. Every call the run makes, the
    first ``configure`` and the final ``shutdown`` included, returns within its own timeout plus
    ``EPSILON`` (SPEC-086 FR-001), and the worst margin is recorded for the session's line.

    The ``deliver`` form (SPEC-072 FR-005) runs the same seeds with :class:`DeliverRecorder`,
    whose mixed verdicts make "delivered" a per-event fate, and holds each counted term to its
    exact share (:func:`_assert_the_deliver_ledger`). The ``http`` form (SPEC-073 FR-005) runs
    them with :class:`HTTPRecorder`, a shipped family sink behind a scripted opener
    (:func:`_assert_the_http_ledger`).
    """
    with _rerun_on_failure(request, seed, concurrent=True):
        _, worst = _interleaving(seed, form, monkeypatch, capfd, None)
    record_property(GATE_MARGIN, f"{worst:.6f}")


SOAK_KNOWN = "soak_known"
"""The JUnit property a known soak item records its shapes' names under (SPEC-099 FR-002)."""


def _soak_item(
    seed: int,
    form: str,
    monkeypatch: pytest.MonkeyPatch,
    capfd: pytest.CaptureFixture[str],
    request: pytest.FixtureRequest,
    record_property: Callable[[str, object], None],
    run: Callable[..., object] | None = None,
    known: Sequence[Known] | None = None,
) -> None:
    """The soak item's body, defined whatever the switch says so the default suite can drive it.

    SPEC-099 FR-002. ``run`` is :func:`_interleaving` unless a test stands in for it. It runs
    inside :func:`_rerun_on_failure`, so any gating assertion it makes propagates as it is, with
    its re-run note. Only after it returns is the soak's own verdict read, by
    :func:`_soak_verdict`, outside the context manager, which would otherwise catch the expected
    failure as a ``pytest.fail`` exception and attach a re-run note to it.

    **The one gating failure read here** (SPEC-109 FR-001) is the bound's :class:`_OverBound`,
    caught outside the context manager for the same reason. The bound is the gating ``try``
    block's last assertion, so when it fails every other gating assertion has passed. It reads
    as the known overrun shape only when ``soak_verdict.explain_overrun`` finds a row for its
    calls (every one given no timeout and within ``EPSILON + OVERRUN_LIMIT``) and the close
    count is clean or every finding of it is known; the item then ends as the same non-strict
    expected failure a known close-count finding ends in, naming the close count's shapes and
    then the overrun row. Anything else is re-raised with a bare ``raise``, the same object with
    its notes. Every other gating failure is a plain ``AssertionError`` and is never excused as
    known: the type decides, never the message.

    Args:
      seed: The item's seed.
      form: The passive form.
      monkeypatch: The item's monkeypatch.
      capfd: The item's captured output.
      request: The item's request, for its id.
      record_property: The item's property recorder.
      run: What runs the interleaving; :func:`_interleaving` when ``None``.
      known: The known table to read a red run against; the live ``KNOWN`` when ``None``.

    Returns:
      None.

    Raises:
      AssertionError: For a gating failure other than a small overrun of calls given no timeout,
        or a soak finding with no known shape.
    """
    record_property("model_tree", log_foundry.__file__)
    soak = _SoakRecord()
    interleave = _interleaving if run is None else run
    table = soak_known.KNOWN if known is None else known
    try:
        with _rerun_on_failure(request, seed, concurrent=True, soak=True):
            interleave(seed, form, monkeypatch, capfd, soak)
    except _OverBound as exc:
        row = soak_verdict.explain_overrun(exc.calls, table)
        shapes = soak_verdict.explain_run(soak.judged, table) if soak.report else []
        unknown = bool(soak.report) and not shapes
        if row is None or unknown:
            _note_what_was_outside(exc, unknown)
            raise
        named = [*shapes, row]
        record_property(SOAK_KNOWN, ",".join(shape.name for shape in named))
        tail = f"\n{soak.report}" if soak.report else ""
        pytest.xfail(f"{soak_verdict.reason(named)}\n{exc}{tail}")
    _soak_verdict(soak, request, seed, record_property, known)


def _soak_verdict(
    soak: _SoakRecord,
    request: pytest.FixtureRequest,
    seed: int,
    record_property: Callable[[str, object], None],
    known: Sequence[Known] | None = None,
) -> None:
    """Ends a soak item: clean, an expected failure of known shapes, or a failure (FR-002).

    The verdict explains ``soak.judged``, the snapshot the rules judged, and never re-reads the
    record. When every finding of every failing sink has a known shape, the item records the
    shapes' names, each once since ``explain_run`` names a shape once, as :data:`SOAK_KNOWN` and ends in a non-strict expected failure
    whose reason starts ``known soak finding:``; the soak measures a rate, so the item is not
    strict. Anything else fails with the record and the command that re-runs the item alone.

    Args:
      soak: The run's record.
      request: The item's request, for its id.
      seed: The item's seed.
      record_property: The item's property recorder.
      known: The known table to read against; the live ``KNOWN`` when ``None``. The tests of this
        machinery pass a fixed table, so a clearing pull request's new row changes none of them.

    Returns:
      None.

    Raises:
      AssertionError: For a finding with no known shape, or a run mixing known and unknown.
    """
    if not soak.report:
        return
    shapes = soak_verdict.explain_run(soak.judged, soak_known.KNOWN if known is None else known)
    if shapes:
        record_property(SOAK_KNOWN, ",".join(shape.name for shape in shapes))
        pytest.xfail(f"{soak_verdict.reason(shapes)}\n{soak.report}")
    rerun = rerun_command(request.node.nodeid, seed, soak=True)
    raise AssertionError(f"{soak.report}\nRe-run it alone: {rerun}")


if SOAK:

    @pytest.mark.parametrize(("form", "seed"), _concurrent_params(SEEDS))
    def test_soak_the_close_count_under_concurrency(
        seed: int,
        form: str,
        monkeypatch: pytest.MonkeyPatch,
        capfd: pytest.CaptureFixture[str],
        request: pytest.FixtureRequest,
        record_property: Callable[[str, object], None],
    ) -> None:
        """SPEC-086 FR-003 and SPEC-099: the close count under four callers, every night.

        The concurrent half exactly as the gating item runs it, with the library's arms and
        takes recorded, and every sink it was handed judged after the final shutdown for an
        unowed repeat close and a write after its last close returned. Collected under
        ``LOG_FOUNDRY_MODEL_SOAK=1``, which ``.github/workflows/model-soak.yml`` sets every night
        on ``main``, when dispatched, and on a pull request that changes the soak. A red item
        whose every finding has a known shape is an expected failure naming its open item of
        §12, and so is one whose only gating failure is a small overrun of calls given no
        timeout (SPEC-109); any other red item fails, and a failed scheduled night stops the PR
        queue until it is filed. It records no margin.
        """
        _soak_item(seed, form, monkeypatch, capfd, request, record_property)


WIRING_SEED = 2
"""The seed the wiring test soaks: measured among the fastest in all three forms."""


class _EndRecorder:
    """Records each event the sink is handed."""

    def __init__(self) -> None:
        self.events: list[dict[str, object]] = []
        self._lock = threading.Lock()

    def emit(self, batch: list[dict[str, object]]) -> None:
        with self._lock:
            self.events.extend(batch)

    def close(self) -> None:
        return None


def test_the_span_identity_counts_a_foreign_flushs_sweep_in_span_end_events() -> None:
    """SPEC-091 FR-004 AC-6: the identity's queued term counts ``span.end`` events, not submissions.

    The one shape that tells the two counts apart, and the one the model's rows went red on
    (``span.end=0 queued=157 spans=155``): a swept submission left queued. A span opens on thread
    A after ``shutdown()`` has retired the worker, so nothing will drain its queue; thread B's
    ``flush()`` sweeps A's logs into that queue as a submission with no ``span.end``; A then
    closes, queuing its ``span.start`` and ``span.end``. Two spans were started, one ``span.end``
    was delivered before the shutdown and one is queued. Counted in submissions the queue holds
    two, and ``check_ledger`` reads ``spans+1``.
    """
    sink = _EndRecorder()
    log_foundry.configure(sink=sink)

    @log_foundry.trace(name="warm")
    def warm() -> None:
        log_foundry.info("before the shutdown")

    warm()
    log_foundry.shutdown(timeout=5.0)
    opened = threading.Event()
    release = threading.Event()

    @log_foundry.trace(name="late")
    def late() -> None:
        for i in range(3):
            log_foundry.info(f"late{i}")
        opened.set()
        assert release.wait(10)

    owner = threading.Thread(target=late)
    owner.start()
    assert opened.wait(10)
    flusher = threading.Thread(target=log_foundry.flush, args=(0.5,))
    flusher.start()
    flusher.join(10)
    release.set()
    owner.join(10)
    worker = _lifecycle._state.worker_exists()
    assert worker is not None and worker._queue.qsize() == 2, "the swept and the closing submission"
    health = log_foundry.health()
    ledger = OracleLedger(
        spans=2,
        span_ends=sum(1 for e in sink.events if e["message"] == "span.end"),
        queued=span_ends_queued(),
        dropped=health.dropped,
        abandoned=0,
        orphans=0,
        orphans_delivered=0,
        orphan_lost=0,
    )
    try:
        check_ledger(ledger)
    except LedgerBroken as broken:
        pytest.fail(f"invariant 2 (spans) read a swept submission as a queued span: {broken}")


@pytest.mark.parametrize("form", FORMS)
def test_the_soak_is_wired(
    form: str, monkeypatch: pytest.MonkeyPatch, capfd: pytest.CaptureFixture[str]
) -> None:
    """SPEC-086 FR-003: the soak's body for one seed, asserting its wiring and never its verdict.

    Once per passive form, because each form counts its writes in a method of its own:
    ``emit``, ``DeliverRecorder.deliver`` and ``HTTPRecorder.deliver``. With only the ``emit``
    form here, deleting the count from either ``deliver`` left every soak item green, since a
    sink with no writes recorded has no write after its last close and no repeat it can blame.
    Over the seeded run, only what its draw makes certain whatever the schedule: the five
    wrappers are installed, held to a literal list as well as to ``_WRAPPED`` so dropping a row
    fails here; arms, takes, writes and closes are recorded; the orphan path's wrapper was
    entered; both rules were evaluated once per sink; every close discharged a take, since a
    close with no take means the take wrapper missed one; and no put-back names no single
    pending take (SPEC-110). No ``PutBack`` is required, because the seeded run has never been
    measured making one. Whether either rule found anything is not asserted, and neither is
    which thread wrote: under 40 busy-loops seed 2's run delivered no batch on the drain thread
    in 2 of 6 runs. So this cannot fail at a race's rate.

    The coda, on the runtime the final shutdown left with nothing owed, holds the orphan path's
    attribution, which the run cannot be relied on to exercise: one orphan log's arm of a fresh
    sink is a writer's, and its write is on this thread. The worker path's attribution and a write
    on the drain thread are :func:`test_the_soak_records_the_worker_path`'s, on a fresh runtime,
    because a traced call after the final shutdown meets the retired worker and builds none.
    """
    soak = _SoakRecord()
    ledger, _ = _interleaving(WIRING_SEED, form, monkeypatch, capfd, soak)
    assert soak.installed == [label for _, _, label in _WRAPPED]
    assert soak.installed == [
        "_lifecycle._CloseRegistry.arm",
        "_lifecycle._CloseRegistry.take",
        "log_foundry.api._note_orphan_emit",
        "_lifecycle._get_worker",
        "_lifecycle._CloseRegistry.put_back",
        "_lifecycle._CloseRegistry.arm_withheld",
        "_lifecycle._CloseRegistry.settle",
    ], f"the soak wraps {soak.installed}, not the seven names"
    events = soak.all_events()
    kinds = collections.Counter(type(event).__name__ for event in events)
    assert {kinds[name] > 0 for name in ("Arm", "Take", "Write", "Close", "Note")} == {True}, kinds
    assert soak.orphan_entries > 0, "the orphan path's wrapper was never entered"
    assert soak.judged_repeat == soak.judged_late == len(ledger.sinks), (
        soak.judged_repeat,
        soak.judged_late,
        len(ledger.sinks),
    )
    untaken = [
        index
        for index, sink in enumerate(ledger.sinks)
        if None in take_of_each_close(soak.events_of(sink))
    ]
    assert not untaken, f"a close with no take: the take wrapper missed one on sinks {untaken}"
    unpaired = [
        index
        for index, sink in enumerate(ledger.sinks)
        if pair_takes(soak.events_of(sink)).unpaired
    ]
    assert not unpaired, f"a put-back naming no single pending take, on sinks {unpaired}"

    fresh = Recorder(0.0)
    soak.register(fresh)
    log_foundry.configure(service="model", sink=fresh)
    log_foundry.info("coda")
    assert soak.events_of(fresh) == [
        Note(threading.current_thread().name),
        Arm(by_writer=True, by="_note_orphan_emit"),
        Write(threading.current_thread().name),
    ], soak.events_of(fresh)


def test_the_soak_records_the_worker_path(monkeypatch: pytest.MonkeyPatch) -> None:
    """SPEC-086 FR-003: a worker build's arm is a writer's, and its write is on the drain thread.

    Deterministic, one step at a time, on a fresh runtime with the soak's wrappers installed: a
    sink is registered and configured, a traced call builds the worker, whose arm of that sink is
    recorded as a writer's, and a ``flush()`` makes the drain thread write the span. The seeded
    run's own drain-thread writes are not asserted, because under load a run can deliver none.
    """
    soak = _SoakRecord()
    _install(monkeypatch, soak)
    sink = Recorder(0.0)
    soak.register(sink)
    log_foundry.configure(service="model", sink=sink)
    _outer(False)
    assert soak.builds > 0, "the traced call never entered the worker build's wrapper"
    assert log_foundry.flush(timeout=FLUSH_TIMEOUT), "the flush did not settle"
    events = soak.events_of(sink)
    assert events[:1] == [Arm(by_writer=True, by="_get_worker")], f"the build's arm: {events}"
    assert Write("log-foundry-worker") in events, f"no write on the drain thread: {events}"
    log_foundry.shutdown(timeout=SHUTDOWN_TIMEOUT)
    assert isinstance(soak.events_of(sink)[-1], Close), soak.events_of(sink)


def _spy_on_takes(monkeypatch: pytest.MonkeyPatch, sink: object) -> list[object]:
    """Records each in-flight entry the library's take returns for one sink, beneath the soak.

    Installed before :func:`_install`, which then wraps the spy as the library's take, so what it
    records is exactly what the soak's take wrapper is handed (SPEC-110 FR-001).

    Args:
      monkeypatch: The test's monkeypatch.
      sink: The sink whose takes are recorded.

    Returns:
      The list each returned entry is appended to, in order.

    Raises:
      None.
    """
    returned: list[object] = []
    true_take = _lifecycle._CloseRegistry.take

    def spied(registry: Any, target: Any, rule: Any) -> Any:
        taken = true_take(registry, target, rule)
        if target is sink:
            returned.append(taken)
        return taken

    monkeypatch.setattr(_lifecycle._CloseRegistry, "take", spied)
    return returned


def test_the_soak_records_a_take_once_the_sink_has_left_the_owed_record(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The soak appends a ``Take`` only after the library's take removed the sink from the record.

    The property :func:`_install` states. The orphan path reads the owed record under no lock, so
    a ``Take`` appended while the sink is still owed can precede the ``Note`` of a log that found
    it owed, and that log's late write then reads as one that entered after the take, which no
    known row explains. Deterministic: one log arms a fresh sink, a ``shutdown()`` takes it, and
    the record's own ``add`` is asked, at the moment each ``Take`` for the sink reaches it,
    whether the library still owes the sink. The label is still the caller's name.

    The same moment is asked whether the recording thread holds ``_state._lock``, the premise the
    order rests on: an arm is made under that lock, so only a ``Take`` recorded under it keeps its
    true order against every ``Arm``. A take the library made outside the lock would otherwise
    show only as the library's own double close, with nothing naming the soak's premise.

    SPEC-110: the ``Take`` names the ``id()`` of the very entry the library's take returned, read
    by a spy installed beneath the soak's wrapper, which is what a ``PutBack`` is paired by.
    """
    sink = Recorder(0.0)
    returned = _spy_on_takes(monkeypatch, sink)
    soak = _SoakRecord()
    _install(monkeypatch, soak)
    soak.register(sink)
    owed_as_recorded: list[bool] = []
    locked_as_recorded: list[bool] = []
    real_add = soak.add

    def add(target: object, event: SinkEvent) -> None:
        if target is sink and isinstance(event, Take):
            owed_as_recorded.append(_lifecycle._state._closes.owes(sink))
            locked_as_recorded.append(_lifecycle._state._lock._is_owned())
        real_add(target, event)

    monkeypatch.setattr(soak, "add", add)
    log_foundry.configure(service="model", sink=sink)
    log_foundry.info("owed a close")
    assert _lifecycle._state._closes.owes(sink), "the premise: the log armed the sink"
    log_foundry.shutdown(timeout=SHUTDOWN_TIMEOUT)
    takes = [event for event in soak.events_of(sink) if isinstance(event, Take)]
    assert [take.by for take in takes] == ["_close_owed"], soak.events_of(sink)
    assert len(returned) == 1, returned
    assert [take.entry for take in takes] == [id(entry) for entry in returned], (
        f"the Take does not name the entry the library's take returned: {takes}"
    )
    assert owed_as_recorded == [False], (
        "the soak recorded the take while the library still owed the sink, so a log reading the "
        f"owed record then is recorded after a take it preceded: {soak.events_of(sink)}"
    )
    assert locked_as_recorded == [True], (
        "the soak recorded the take on a thread not holding _state._lock, so the record's order "
        f"against an arm, which is made under that lock, is no longer the true one: {takes}"
    )


def test_a_bound_failure_names_the_machines_load() -> None:
    """SPEC-086 FR-001: a call over its bound fails naming the load average and the CPU count."""
    with pytest.raises(AssertionError) as caught:
        _bounded(Call("info", 0, 0.0, 0.0, 1.5), "where=here")
    text = str(caught.value)
    assert "Stalled:info" in text, text
    assert re.search(r"load average [0-9.]+ / [0-9.]+ / [0-9.]+ on \d+ CPUs", text), text
    assert text.endswith("where=here"), text
    assert _bounded(Call("flush", 0, 2.0, 0.0, 2.5), "") == 0.5


_LOAD = re.compile(r"load average [0-9.]+ / [0-9.]+ / [0-9.]+ on \d+ CPUs")


def test_bounds_over_every_call_return_the_worst_margin() -> None:
    """SPEC-109 FR-001: with no call over its bound, the worst margin is what the old line returned.

    The margins are exact in binary, so the literal is the claim, and the comparison with
    ``max(_bounded(...))`` is the old line's own answer over the same calls.
    """
    calls = [Call("flush", 0, 2.0, 0.0, 2.5), Call("info", 0, 0.0, 0.0, 0.25)]
    assert _check_bounds(calls, "where=here") == 0.5
    assert _check_bounds(calls, "where=here") == max(_bounded(c, "where=here") for c in calls)


def test_an_over_bound_run_names_its_first_call_and_holds_every_one() -> None:
    """SPEC-109 FR-001: the message is ``_bounded``'s for the first call over; ``calls`` holds all.

    The load average is read when each message is built, so the clause is matched by its shape
    rather than compared, and everything around it is compared exactly.
    """
    ok = Call("flush", 0, 2.0, 0.0, 2.5)
    span = Call("span", 1, 0.0, 0.0, 1.2)
    info = Call("info", 2, 0.0, 0.0, 1.6)
    with pytest.raises(_OverBound) as caught:
        _check_bounds([ok, span, info], "where=here")
    assert caught.value.calls == (span, info), caught.value.calls
    with pytest.raises(AssertionError) as single:
        _bounded(span, "where=here")
    text = str(caught.value)
    assert _LOAD.search(text), text
    assert _LOAD.sub("<load>", text) == _LOAD.sub("<load>", str(single.value)), text
    assert "Stalled:span" in text and "1.200 s" in text and "1.600 s" not in text, text


@pytest.mark.parametrize(
    ("first", "cause", "signature"),
    [
        (Call("info", 0, 0.0, 0.0, 1.2), Stalled, "Stalled:info"),
        (Call("flush", 0, 2.0, 0.0, 3.2), BoundExceeded, "BoundExceeded:flush"),
    ],
    ids=["zero-budget", "with-a-budget"],
)
def test_an_over_bound_run_chains_its_first_calls_failure(
    first: Call, cause: type[Exception], signature: str
) -> None:
    """SPEC-109 FR-001: the failure's cause is the first over-bound call's own model failure.

    ``_bounded`` chains a ``Stalled`` or ``BoundExceeded`` with ``from exc``, and the overrun
    failure keeps that chain, naming the same call. ``EPSILON`` is still one second.
    """
    later = Call("span", 1, 0.0, 0.0, 1.3)
    with pytest.raises(_OverBound) as caught:
        _check_bounds([first, later], "where=here")
    assert isinstance(caught.value.__cause__, cause), repr(caught.value.__cause__)
    assert getattr(caught.value.__cause__, "signatures", ()) == (signature,)
    assert EPSILON == 1.0


def test_a_writers_arm_is_matched_to_its_sink() -> None:
    """SPEC-086 FR-003: inside the orphan path only that sink's arm is a writer's; in a build, any."""
    soak, mine, other = _SoakRecord(), object(), object()
    assert not soak.by_writer(mine)
    soak.entering(mine)
    assert soak.by_writer(mine)
    assert not soak.by_writer(other)
    soak.entering(_BUILD)
    assert soak.by_writer(other)
    soak.leaving()
    soak.leaving()
    assert not soak.by_writer(mine)
    assert (soak.orphan_entries, soak.builds) == (1, 1)


class _Node:
    """A stand-in for ``request.node``: the one attribute the rerun note reads."""

    nodeid = "tests/test_invariants_model.py::test_x[emit-seed7]"


class _Request:
    """A stand-in for ``pytest.FixtureRequest`` in :func:`test_a_failure_ends_with_its_rerun`."""

    node = _Node()


@pytest.mark.parametrize(
    ("raised", "concurrent", "soak"),
    [
        (AssertionError("an invariant broke"), True, False),
        (ValueError("a child's report did not parse"), False, False),
        (AssertionError("a soak report"), True, True),
    ],
    ids=["assertion-concurrent", "exception-sequential", "assertion-soak"],
)
def test_a_failure_ends_with_its_rerun(raised: Exception, concurrent: bool, soak: bool) -> None:
    """SPEC-086 FR-002: a failure inside the wrapper is re-raised unchanged, with the command last.

    The same exception comes out, message intact, and its last note ends with the command that
    re-runs the item alone; a concurrent item's note also says the seed replays its draw and not
    its schedule, and a sequential one's does not.
    """
    request: Any = _Request()
    with (
        pytest.raises(type(raised)) as caught,
        _rerun_on_failure(request, 7, concurrent=concurrent, soak=soak),
    ):
        raise raised
    assert caught.value is raised
    note = (getattr(caught.value, "__notes__", None) or [""])[-1]
    expected = rerun_command(_Node.nodeid, 7, soak=soak)
    assert note.endswith(f"Re-run it alone: {expected}"), note
    assert ("replays its draw" in note) is concurrent, note


@pytest.mark.parametrize(
    ("owner", "name", "label"), _WRAPPED, ids=[label for _, _, label in _WRAPPED]
)
def test_a_name_the_soak_cannot_wrap_fails_it(
    owner: object, name: str, label: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    """SPEC-086 FR-003: a rename of any wrapped name fails the soak item instead of silencing it."""
    monkeypatch.delattr(owner, name)
    with pytest.raises(pytest.fail.Exception, match=re.escape(label)):
        _install(monkeypatch, _SoakRecord())


_LATE = "Thread-2 (runner)"
_KNOWN_SINK: tuple[list[SinkEvent], Closes] = (
    [
        Note("Thread-1 (runner)"),
        Arm(by_writer=True, by="_note_orphan_emit"),
        Write("Thread-1 (runner)"),
        Note(_LATE),
        Take(by="_close_owed"),
        Close(1, "MainThread", 0.0),
        Write(_LATE),
    ],
    Closes(2, (1,), (1,)),
)
"""One sink whose only finding is §12's orphan late write: its log entered before the last take."""

_NEW_SINK: tuple[list[SinkEvent], Closes] = (
    [
        Arm(by_writer=True, by="_get_worker"),
        Write("log-foundry-worker"),
        Take(by="_close_owed"),
        Close(1, "MainThread", 0.0),
        Write("log-foundry-worker"),
    ],
    Closes(2, (1,), (1,)),
)
"""One sink whose late write is on the drain thread: never the orphan path's, so it is new."""

_UNTAKEN_SINK: tuple[list[SinkEvent], Closes] = (
    [Write(_LATE), Close(1, "MainThread", 0.0)],
    Closes(1, (1,), (1,)),
)
"""One sink closed with no take: a wiring failure, which no known shape explains."""

_GATING = "invariant 2 (spans): stand-in gating failure"


def _fixture_late_write(events: Sequence[SinkEvent], closes: Closes) -> bool:
    """The fixture row's predicate: the sink's last write is late and on ``_LATE``'s thread.

    Args:
      events: One sink's events.
      closes: Its close record.

    Returns:
      Whether it has that shape.

    Raises:
      None.
    """
    writes = [event for event in events if isinstance(event, Write)]
    late = bool(closes.at_return) and closes.writes > closes.at_return[-1]
    return late and bool(writes) and writes[-1].thread == _LATE


_FIXTURE_KNOWN = (Known("fixture-late-write", "A fixture lead", "late-write", _fixture_late_write),)
"""A fixed known table: these tests are about the verdict, not the live ``KNOWN`` a filing edits."""


def _stand_in(judged: list[tuple[list[SinkEvent], Closes]], *, raises: bool) -> Any:
    """Returns a stand-in for :func:`_interleaving` that leaves a judged soak record behind.

    Args:
      judged: The snapshot it leaves in ``soak.judged``.
      raises: Whether it then fails a gating assertion, as ``_interleaving`` does.

    Returns:
      The stand-in.

    Raises:
      None.
    """

    def run(_seed: int, _form: str, _mp: object, _capfd: object, soak: _SoakRecord) -> None:
        soak.judged = judged
        soak.report = "soak emit seed=7: invariant 5 broke on 1 of 1 sinks (a stand-in)"
        if raises:
            raise AssertionError(_GATING)

    return run


def _ending(call: Callable[[], object]) -> tuple[str, BaseException | None]:
    """Returns how a soak item's body ended: ``"xfail"``, ``"fail"`` or ``"clean"``, and with what.

    An expected failure raised inside a test body marks that test itself as expected to fail,
    silently, so a verdict test that let one escape would read an excused failure as nothing at
    all. Every ending is caught here and returned, and the test asserts the one it wants.

    Args:
      call: The body to run.

    Returns:
      The ending's name and its exception, ``None`` for a clean one.

    Raises:
      None.
    """
    try:
        call()
    except pytest.xfail.Exception as exc:
        return "xfail", exc
    except AssertionError as exc:
        return "fail", exc
    return "clean", None


@pytest.mark.parametrize("raises", [True, False], ids=["gating-failure", "no-gating-failure"])
def test_a_gating_failure_other_than_a_small_overrun_is_never_excused(
    raises: bool, monkeypatch: pytest.MonkeyPatch, capfd: pytest.CaptureFixture[str]
) -> None:
    """SPEC-099 FR-002: a gating failure fails the soak item even when its findings are known.

    The stand-in leaves a record the known shapes explain. With no gating failure the item ends
    as an expected failure, which shows the record really is known; with one, the gating
    ``AssertionError`` escapes as it was raised, and the soak's verdict is never read. The one
    exception is SPEC-109's small overrun of calls given no timeout, an ``_OverBound`` from the
    bound, which :func:`test_an_overrun_soak_item_reads_known_only_in_its_shape` holds; a plain
    ``AssertionError`` such as this one is never read as an overrun.
    """
    request: Any = _Request()
    recorded: list[tuple[str, object]] = []

    def record(name: str, value: object) -> None:
        recorded.append((name, value))

    run = _stand_in([_KNOWN_SINK], raises=raises)
    ending, raised = _ending(
        lambda: _soak_item(7, "emit", monkeypatch, capfd, request, record, run, _FIXTURE_KNOWN)
    )
    if raises:
        assert ending == "fail", f"a gating failure ended {ending}: {raised}"
        assert str(raised) == _GATING, raised
        assert (SOAK_KNOWN, "fixture-late-write") not in recorded, recorded
    else:
        assert ending == "xfail", f"a known record ended {ending}: {raised}"
        assert str(raised).startswith(soak_verdict.KNOWN_PREFIX), raised
        assert (SOAK_KNOWN, "fixture-late-write") in recorded, recorded


@pytest.mark.parametrize(
    ("judged", "ends", "says"),
    [
        ([_KNOWN_SINK], "xfail", "known soak finding: fixture-late-write (§12: A fixture lead)"),
        ([_KNOWN_SINK, _KNOWN_SINK], "xfail", "known soak finding: fixture-late-write ("),
        ([_NEW_SINK], "fail", "Re-run it alone: LOG_FOUNDRY_MODEL_SOAK=1"),
        ([_KNOWN_SINK, _NEW_SINK], "fail", "Re-run it alone: LOG_FOUNDRY_MODEL_SOAK=1"),
        ([_UNTAKEN_SINK], "fail", "Re-run it alone: LOG_FOUNDRY_MODEL_SOAK=1"),
        ([], "clean", ""),
    ],
    ids=["known", "known-on-two-sinks", "new", "known-beside-new", "untaken", "clean"],
)
def test_a_known_soak_item_is_an_expected_failure_and_anything_else_fails(
    judged: list[tuple[list[SinkEvent], Closes]], ends: str, says: str
) -> None:
    """SPEC-099 FR-002: only a run whose every finding is known ends as an expected failure.

    The verdict reads ``soak.judged``, the snapshot the rules judged: the live record here holds
    nothing at all, so a verdict that re-read it would find nothing to explain. A shape found on
    two sinks is named once, in the property and in the reason.
    """
    soak = _SoakRecord()
    soak.judged = judged
    soak.report = "soak deliver seed=7: invariant 5 broke (a stand-in)" if judged else ""
    request: Any = _Request()
    recorded: list[tuple[str, object]] = []

    def record(name: str, value: object) -> None:
        recorded.append((name, value))

    ending, raised = _ending(lambda: _soak_verdict(soak, request, 7, record, _FIXTURE_KNOWN))
    assert ending == ends, f"ended {ending}, wanted {ends}: {raised}"
    if ends == "clean":
        assert recorded == []
    elif ends == "xfail":
        text = str(raised)
        assert text.startswith(says), text
        assert text.split("\n", 1)[0].count("fixture-late-write") == 1, text
        assert recorded == [(SOAK_KNOWN, "fixture-late-write")], recorded
    else:
        assert says in str(raised), raised
        assert recorded == [], recorded


_FIXTURE_OVERRUN = Known("fixture-overrun", "A fixture timing lead", "overrun")
"""A fixed overrun row: the corpus is about the overrun verdict, not the live row a filing edits."""

_FIXTURE_OVERRUN_TABLE = (*_FIXTURE_KNOWN, _FIXTURE_OVERRUN)
"""The fixture late-write row and the fixture overrun row, in that order (SPEC-109 FR-004)."""

_OVERRUN_ROW_REASON = "fixture-overrun (§12: A fixture timing lead)"
_BOUND_PREFIX = f"invariant 3 (within its timeout plus {EPSILON:.1f} s): "
_BOUND_TEXT = "<the text _bounded builds for an info call of budget 0.0 at 1.2 s>"
"""A placeholder the plain bound-text row replaces with the real message when it runs."""


def _instant(name: str, budget: float, elapsed: float) -> Call:
    """Returns one call that began at 0.0 and took ``elapsed`` seconds.

    Starting at 0.0 keeps ``ended - began`` exact, so the inclusive 1.5 s edge is exact too.

    Args:
      name: The operation.
      budget: Its timeout, 0.0 for none.
      elapsed: How long it took.

    Returns:
      The call.

    Raises:
      None.
    """
    return Call(name, 0, budget, 0.0, elapsed)


def _overrun_stand_in(
    judged: list[tuple[list[SinkEvent], Closes]],
    calls: list[Call],
    plain: str | None,
    kept: list[AssertionError],
) -> Any:
    """Returns a stand-in for :func:`_interleaving` that fails the way the bound would.

    It leaves a judged soak record behind, then builds the failure: a plain ``AssertionError``
    with ``plain`` as its text, or the ``_OverBound`` that :func:`_check_bounds` raises over
    ``calls``. It adds the soak's report as a note when the report is not empty, because
    ``_interleaving``'s ``except AssertionError`` is what adds that note and a stand-in never
    runs it, keeps the failure in ``kept`` and raises it. With ``plain`` unset and no call over
    its bound it returns, as a passing run does.

    Args:
      judged: The snapshot it leaves in ``soak.judged``; the report is empty when this is.
      calls: The calls ``_check_bounds`` judges.
      plain: A plain ``AssertionError``'s text, or ``None`` for the bound's own failure.
      kept: Where the raised object is kept, so the test can ask for it by identity.

    Returns:
      The stand-in.

    Raises:
      None.
    """

    def run(_seed: int, _form: str, _mp: object, _capfd: object, soak: _SoakRecord) -> None:
        soak.judged = judged
        soak.report = (
            "soak emit seed=7: invariant 5 broke on 1 of 1 sinks (a stand-in)" if judged else ""
        )
        failure: AssertionError
        if plain is not None:
            failure = AssertionError(plain)
        else:
            try:
                _check_bounds(calls, "where=stand-in")
            except _OverBound as over:
                failure = over
            else:
                return
        if soak.report:
            failure.add_note(soak.report)
        kept.append(failure)
        raise failure

    return run


@pytest.mark.parametrize(
    ("judged", "calls", "plain", "ends", "says", "named"),
    [
        (
            [],
            [_instant("info", 0.0, 1.2)],
            None,
            "xfail",
            [f"known soak finding: {_OVERRUN_ROW_REASON}"],
            "fixture-overrun",
        ),
        (
            [],
            [_instant("info", 0.0, 1.5)],
            None,
            "xfail",
            [f"known soak finding: {_OVERRUN_ROW_REASON}"],
            "fixture-overrun",
        ),
        ([], [_instant("info", 0.0, 1.501)], None, "fail", ["Stalled:info", "1.501 s"], None),
        ([], [_instant("info", 0.0, 2.0)], None, "fail", ["Stalled:info", "2.000 s"], None),
        ([], [_instant("flush", 0.2, 1.3)], None, "fail", ["BoundExceeded:flush"], None),
        (
            [],
            [_instant("span", 0.0, 1.2), _instant("info", 0.0, 1.6)],
            None,
            "fail",
            ["Stalled:span", "1.200 s"],
            None,
        ),
        (
            [_KNOWN_SINK],
            [_instant("info", 0.0, 1.2)],
            None,
            "xfail",
            [
                f"known soak finding: fixture-late-write (§12: A fixture lead); {_OVERRUN_ROW_REASON}"
            ],
            "fixture-late-write,fixture-overrun",
        ),
        ([_NEW_SINK], [_instant("info", 0.0, 1.2)], None, "fail", ["Stalled:info"], None),
        ([_UNTAKEN_SINK], [_instant("info", 0.0, 1.2)], None, "fail", ["Stalled:info"], None),
        ([_KNOWN_SINK], [], _GATING, "fail", [_GATING], None),
        ([_KNOWN_SINK], [], _BOUND_TEXT, "fail", [_BOUND_TEXT], None),
        ([], [_instant("info", 0.0, 0.2)], None, "clean", [], None),
    ],
    ids=[
        "budget-0-at-1.2s",
        "budget-0-at-exactly-1.5s",
        "budget-0-at-1.501s",
        "closer-grace-at-2.0s",
        "budget-0.2-at-1.3s",
        "two-calls-one-outside",
        "beside-a-known-finding",
        "beside-an-unknown-finding",
        "beside-an-untaken-sink",
        "plain-gating-text",
        "plain-assertion-with-a-bound-message",
        "nothing-over-and-clean",
    ],
)
def test_an_overrun_soak_item_reads_known_only_in_its_shape(
    judged: list[tuple[list[SinkEvent], Closes]],
    calls: list[Call],
    plain: str | None,
    ends: str,
    says: list[str],
    named: str | None,
    monkeypatch: pytest.MonkeyPatch,
    capfd: pytest.CaptureFixture[str],
    request: pytest.FixtureRequest,
) -> None:
    """SPEC-109 FR-004: a bound failure reads as the known overrun only in its exact shape.

    Every call over the bound must have been given no timeout and returned within 1.5 s, and the
    close count must be clean or all known; then the item is an expected failure whose reason
    names the close count's shapes and then the overrun row, once each, followed by the bound's
    message. Anything else fails with what the stand-in raised, the same object, carrying its
    re-run note: a re-raise that built a new exception would lose the identity and the notes. A
    plain ``AssertionError`` never reads as an overrun, even one whose text is a bound message,
    because the type decides. The finite-budget row is 0.1 s past its bound and under 1.5 s, so
    only the budget test fails it. Judged against fixed rows, never the live ``KNOWN``. A failing
    overrun row's notes list every over-bound call and name exactly the conditions that put it
    outside the shape (:data:`_OUTSIDE_NOTED`), before the re-run command, which stays last.
    """
    if plain == _BOUND_TEXT:
        with pytest.raises(AssertionError) as bound:
            _bounded(_instant("info", 0.0, 1.2), "where=stand-in")
        plain = str(bound.value)
    stand_in: Any = _Request()
    recorded: list[tuple[str, object]] = []

    def record(name: str, value: object) -> None:
        recorded.append((name, value))

    kept: list[AssertionError] = []
    run = _overrun_stand_in(judged, calls, plain, kept)
    ending, raised = _ending(
        lambda: _soak_item(
            7, "emit", monkeypatch, capfd, stand_in, record, run, _FIXTURE_OVERRUN_TABLE
        )
    )
    assert ending == ends, f"ended {ending}, wanted {ends}: {raised}"
    known = [value for name, value in recorded if name == SOAK_KNOWN]
    if ends == "clean":
        assert known == [] and kept == [], (recorded, kept)
        return
    text = str(raised)
    if ends == "xfail":
        first, *rest = text.split("\n")
        assert first == says[0], text
        assert all(first.count(name) == 1 for name in str(named).split(",")), text
        assert rest and rest[0].startswith(f"{_BOUND_PREFIX}Stalled:info"), text
        if judged:
            assert text.index(_BOUND_PREFIX) < text.index("(a stand-in)"), text
        assert known == [named], recorded
        return
    assert raised is kept[0], (raised, kept)
    notes = "\n".join(getattr(raised, "__notes__", []))
    assert "Re-run it alone:" in notes, notes
    assert known == [], recorded
    if plain is not None:
        assert text == plain, text
        return
    assert text.startswith(_BOUND_PREFIX), text
    assert all(part in text for part in says), text
    if len(calls) == 2:
        assert "1.600 s" not in text, text
        assert [call.name for call in getattr(raised, "calls", ())] == ["span", "info"], raised
    if judged:
        assert "(a stand-in)" in notes, notes
    raised_notes = list(getattr(raised, "__notes__", []))
    assert raised_notes[-1].startswith("A concurrent seed replays"), raised_notes
    outside = [note for note in raised_notes if note.startswith("Outside the known overrun")]
    assert len(outside) == 1, raised_notes
    wanted = _OUTSIDE_NOTED[request.node.callspec.id]
    conditions = ("ran past EPSILON + OVERRUN_LIMIT", "had a budget", "has no known shape")
    named_here = [condition for condition in conditions if condition in outside[0]]
    assert named_here == [c for c in conditions if c in " ".join(wanted)], outside
    assert all(part in outside[0] for part in wanted), outside


_OUTSIDE_NOTED = {
    "budget-0-at-1.501s": [
        "ran past EPSILON + OVERRUN_LIMIT, 1.500 s",
        "info budget 0.000 s took 1.501 s",
    ],
    "closer-grace-at-2.0s": [
        "ran past EPSILON + OVERRUN_LIMIT",
        "info budget 0.000 s took 2.000 s",
    ],
    "budget-0.2-at-1.3s": ["had a budget", "flush budget 0.200 s took 1.300 s"],
    "two-calls-one-outside": [
        "ran past EPSILON + OVERRUN_LIMIT",
        "span budget 0.000 s took 1.200 s, info budget 0.000 s took 1.600 s",
    ],
    "beside-an-unknown-finding": ["has no known shape", "info budget 0.000 s took 1.200 s"],
    "beside-an-untaken-sink": ["has no known shape", "info budget 0.000 s took 1.200 s"],
}
"""What each failing overrun row's note must name: its conditions, and its calls to the ms."""


def _always(_events: Sequence[SinkEvent], _closes: Closes) -> bool:
    """A predicate that holds for every sink, so no close-count finding decides the planted item.

    Args:
      _events: One sink's events.
      _closes: Its close record.

    Returns:
      True.

    Raises:
      None.
    """
    return True


_PLANTED_TABLE = (
    Known("fixture-repeat", "A fixture lead", "repeat", _always),
    Known("fixture-any-late-write", "A fixture lead", "late-write", _always),
    _FIXTURE_OVERRUN,
)
"""The planted stall's table: every sink finding known, so only the bound decides its item."""

PLANT_SEED = 1
"""An odd seed, so no ``shutdown()`` runs mid-run, whose draw makes orphan ``info()`` calls."""


@pytest.mark.parametrize(
    ("held", "soaked", "measured"),
    [(2.5, True, False), (1.1, True, True), (1.1, False, False)],
    ids=["soak-held-2.5s", "soak-held-1.1s", "gating-held-1.1s"],
)
def test_a_planted_stall_meets_the_overrun_verdict(
    held: float,
    soaked: bool,
    measured: bool,
    monkeypatch: pytest.MonkeyPatch,
    capfd: pytest.CaptureFixture[str],
) -> None:
    """SPEC-109 FR-004: a real stall planted in a real run meets the overrun verdict as it should.

    The plant wraps ``log_foundry.api._note_orphan_emit``, the private function every orphan
    ``info()`` runs through, and holds its first call on a timed wait before calling through.
    ``api._log`` holds no library lock there, so the run cannot hang. In a passing model run
    every call through it is an orphan ``info()``: a log in an abandoned span also runs through
    it, but a span is abandoned only when opening or closing it raises, which the gating
    ``in_span_lost == 0`` rules out. The soak's own wrapper reads the name when it installs, so
    it wraps the plant rather than replacing it.

    Held 2.5 s, the call is past the 1.5 s limit at any load, and the item fails naming
    ``Stalled:``. That rests on the first over-bound call in ledger order having no timeout: the
    ledger records calls as they complete, and a call with a budget would have to run more than
    1.0 s past it to come first, which no measurement has shown. Held 1.1 s, the call is always
    over the bound and whether starvation keeps it within 1.5 s is the runner's, so the case
    reads what the spy recorded and asserts the ending that follows from it, by its reason; only
    that case takes its expectation from ``OVERRUN_LIMIT``, so a widened limit reddens the 2.5 s
    case, whose expectation is the spec's 1.5 s and not the constant's. On the gating path the failure is the bound's own at any load. Each run asserts the plant held
    exactly once. Not in ``SPEC_099_TESTS``: it reads no live content, and it costs a few seconds.
    """
    holds: list[int] = []
    lock = threading.Lock()
    real_note = log_foundry.api._note_orphan_emit

    def plant(sink: Any) -> None:
        with lock:
            first = not holds
            if first:
                holds.append(threading.get_ident())
        if first:
            threading.Event().wait(held)
        real_note(sink)

    monkeypatch.setattr(log_foundry.api, "_note_orphan_emit", plant)
    if not soaked:
        with pytest.raises(_OverBound) as caught:
            _interleaving(PLANT_SEED, "emit", monkeypatch, capfd, None)
        assert len(holds) == 1, holds
        over = caught.value.calls
        assert any(c.name == "info" and c.ended - c.began >= held for c in over), over
        with pytest.raises(AssertionError) as single:
            _bounded(over[0], "")
        text = str(caught.value)
        prefix = str(single.value).split("; load average", 1)[0]
        assert text.split("; load average", 1)[0] == prefix, text
        assert re.search(rf"; {_LOAD.pattern} seed={PLANT_SEED} ", text), text
        assert EPSILON == 1.0
        return
    seen: list[tuple[Call, ...]] = []
    real_explain = soak_verdict.explain_overrun

    def spy(over_bound: Sequence[Call], known: Sequence[Known] = soak_known.KNOWN) -> Known | None:
        seen.append(tuple(over_bound))
        return real_explain(over_bound, known)

    monkeypatch.setattr(soak_verdict, "explain_overrun", spy)
    request: Any = _Request()
    recorded: list[tuple[str, object]] = []

    def record(name: str, value: object) -> None:
        recorded.append((name, value))

    ending, raised = _ending(
        lambda: _soak_item(
            PLANT_SEED, "emit", monkeypatch, capfd, request, record, None, _PLANTED_TABLE
        )
    )
    assert len(holds) == 1, holds
    assert len(seen) == 1, (ending, raised, seen)
    calls = seen[0]
    assert any(c.name == "info" and c.ended - c.began >= held for c in calls), calls
    text = str(raised)
    known = [value for name, value in recorded if name == SOAK_KNOWN]
    if not measured:
        assert ending == "fail", f"a 2.5 s stall ended {ending}: {raised}"
        assert isinstance(raised, _OverBound), repr(raised)
        assert text.startswith(f"{_BOUND_PREFIX}Stalled:"), text
        assert known == [], recorded
        return
    limit = EPSILON + soak_verdict.OVERRUN_LIMIT
    small = all(c.budget == 0.0 and c.ended - c.began <= limit for c in calls)
    if not small:
        assert ending == "fail", f"ended {ending}: {raised}"
        assert isinstance(raised, _OverBound), repr(raised)
        assert text.startswith(_BOUND_PREFIX), text
        assert known == [], recorded
    else:
        assert ending == "xfail", f"ended {ending}: {raised}"
        assert _OVERRUN_ROW_REASON in text.split("\n", 1)[0], text
        assert len(known) == 1 and str(known[0]).endswith("fixture-overrun"), recorded


# -- the sequential driver (SPEC-077 FR-004) ----------------------------------------------------

DEFAULT_SEQ_SEEDS = range(24)
"""The sequential half's gating seeds; only this range gates (SPEC-086 FR-002)."""

SEQ_SEEDS = seeds_from(os.environ, DEFAULT_SEQ_SEEDS)
"""The sequential seeds this session runs: ``LOG_FOUNDRY_MODEL_SEEDS``, else the default."""

SEQ_STEPS = 40
STEP_WEIGHTS = (
    ("configure", 0.17),
    ("info", 0.18),
    ("span", 0.2),
    ("flush", 0.1),
    ("shutdown", 0.12),
    ("exit", 0.1),
    ("fork", 0.13),
)
"""How often each step is drawn. The fork is weighted up because it must be reached from each of
the three resting states, ``UNCONFIGURED`` included, which only the first few steps of a seed
are in; :func:`test_the_seed_range_covers_every_cell` is what says the weights are enough."""

_U, _R, _C = State.UNCONFIGURED, State.RUNNING, State.CLOSED

TABLE: dict[tuple[str, State, str], tuple[State, State | None]] = {
    ("configure", _U, "no-swap-work"): (_R, None),
    ("configure", _R, "swap"): (_R, State.SWAPPING),
    ("configure", _R, "direct"): (_R, None),
    ("configure", _C, "swap"): (_C, State.SWAPPING),
    ("configure", _C, "direct"): (_C, None),
    ("info", _U, ""): (_R, None),
    ("info", _R, ""): (_R, None),
    ("info", _C, ""): (_C, None),
    ("span", _U, "build"): (_R, None),
    ("span", _R, "build"): (_R, None),
    ("span", _R, "existing"): (_R, None),
    ("span", _C, "build"): (_R, None),
    ("span", _C, "retired-worker"): (_C, None),
    ("flush", _U, ""): (_U, None),
    ("flush", _R, ""): (_R, None),
    ("flush", _C, ""): (_C, None),
    ("shutdown", _U, ""): (_C, State.DRAINING),
    ("shutdown", _R, ""): (_C, State.DRAINING),
    ("shutdown", _C, ""): (_C, State.DRAINING),
    ("exit", _U, ""): (_C, State.DRAINING),
    ("exit", _R, ""): (_C, State.DRAINING),
    ("exit", _C, ""): (_C, State.DRAINING),
    ("fork", _U, ""): (_U, None),
    ("fork", _R, ""): (_R, None),
    ("fork", _C, ""): (_C, None),
}
"""The state table: (step, state before, which variant the facts select) to (state after, the
transient state the step passes through). Today's behaviour, not a proposal (SPEC-077 FR-004);
for a fork, "after" is the **child's** initial state and the parent's is unchanged. ``CLOSED`` is
not terminal — a span after a no-worker shutdown builds a live worker — and SPEC-078 decides which
of these transitions stay."""

ROWS = {(before, after) for (_, before, _), (after, _) in TABLE.items()}


@dataclass
class _Model:
    """The four facts the table is keyed by, plus the retirement the state is read from.

    ``owed`` is set by an orphan ``info()``, a worker's build and a swap that does work, and cleared
    by a shutdown; it is what decides whether a ``configure(sink=…)`` has work, since ``_swap_sink``
    returns early with no live worker and nothing owed.
    """

    resolved: bool = False
    owed: bool = False
    worker: bool = False
    live: bool = False
    retired: bool = False

    def state(self) -> State:
        if self.live:
            return _R
        if self.retired:
            return _C
        if self.owed or self.resolved:
            return _R
        return _U

    def cell(self, step: str) -> tuple[str, State, str]:
        """Which table cell a step taken now lands in."""
        before = self.state()
        variant = ""
        if step == "configure":
            variant = (
                "no-swap-work" if before is _U else ("swap" if self.owed or self.live else "direct")
            )
        elif step == "span":
            variant = (
                "build" if not self.worker else ("existing" if self.live else "retired-worker")
            )
        return (step, before, variant)

    def take(self, step: str) -> tuple[str, State, str]:
        """Applies a step to the facts and returns the cell it was taken in."""
        cell = self.cell(step)
        if step == "configure":
            self.resolved = True
            self.owed = self.owed or cell[2] == "swap"
        elif step == "info":
            self.resolved = self.owed = True
        elif step == "span":
            self.resolved = True
            if cell[2] == "build":
                self.worker = self.live = self.owed = True
        elif step in {"shutdown", "exit"}:
            self.owed = self.live = False
            self.retired = True
        after = self.state() if step != "fork" else TABLE[cell][0]
        assert after is TABLE[cell][0], f"the model and its own table disagree at {cell}"
        return cell


def _draws(seed: int) -> list[tuple[str, bool]]:
    """The seed's steps, each with whether a span nests; drawn independently of any state."""
    rng = random.Random(f"sequential:{seed}")  # noqa: S311
    names = [name for name, _ in STEP_WEIGHTS]
    weights = [weight for _, weight in STEP_WEIGHTS]
    return [(rng.choices(names, weights)[0], rng.random() < 0.3) for _ in range(SEQ_STEPS)]


def test_the_seed_range_covers_every_cell() -> None:
    """FR-004 AC-2: over the seed range every cell of the table is visited.

    Pure — no library call — because the draws do not depend on the library's state and every live
    seed asserts, step by step, that the library is where this model says it is. So the cells the
    model visits are the cells the live runs visit, and the coverage is asserted here once rather
    than summed across ``-n 12`` workers. It reads the **default** range whatever
    ``LOG_FOUNDRY_MODEL_SEEDS`` holds (SPEC-086 FR-002), because the default is what gates.
    """
    visited: set[tuple[str, State, str]] = set()
    for seed in DEFAULT_SEQ_SEEDS:
        model = _Model()
        for step, _ in _draws(seed):
            visited.add(model.take(step))
    missing = sorted(set(TABLE) - visited, key=str)
    assert not missing, f"no seed reaches these cells; widen SEQ_SEEDS or the weights: {missing}"
    assert visited <= set(TABLE), (
        f"the model reached a cell the table lacks: {visited - set(TABLE)}"
    )


DRAWS_DIGEST = "067042001a29068db3424a51e15f58ba1594c3e0ae8df04b093240fefdd8684f"
"""``sha256(repr([_draws(s) for s in DEFAULT_SEQ_SEEDS]))`` on ``5d0e7f68``, before SPEC-101."""


def test_the_install_draw_leaves_every_seeds_steps_unchanged() -> None:
    """SPEC-101 FR-004 AC2: every default seed draws the same steps it drew before SPEC-101.

    The digest was read on the tree before SPEC-101: 24 seeds, 168 ``configure`` steps among
    them. It pins what ``_draws`` returns over the default seeds, and so ``_draws`` itself,
    ``STEP_WEIGHTS`` and ``SEQ_STEPS``, which together decide each seed's steps: a change to any of
    them changes the digest, so the gate's seeds keep their meaning only while this holds.
    """
    drawn = repr([_draws(seed) for seed in DEFAULT_SEQ_SEEDS])
    assert hashlib.sha256(drawn.encode()).hexdigest() == DRAWS_DIGEST
    configures = sum(
        1 for seed in DEFAULT_SEQ_SEEDS for step, _ in _draws(seed) if step == "configure"
    )
    assert configures == 168


_INSTALL_LINE = re.compile(r"model-install seed=(\d+) Leaves=(\d+) Mine=(\d+)")

MINE_SEEDS_FLOOR = 8
"""How many default seeds must install ``Mine`` over a written recorder; SPEC-101 set it at 12.

Re-derived at SPEC-112, not lowered to whatever passed. FR-001 refuses ``configure(sink=…)`` of a
graph holding a sink the library closed, so the install draw no longer wraps a recorder a
``shutdown()`` or the exit drain closed, and those were most of ``Mine``'s draws: measured at the
SPEC-112 FR-001 commit, ``Leaves`` reaches 17 seeds and ``Mine`` 9. The floor sits one below the
measurement, so the next legitimate change to the draw has a seed to spend, and a change that
loses two seeds of ``Mine`` fails here.
"""


def test_the_install_draw_reaches_both_wrappers_in_half_the_seeds() -> None:
    """SPEC-101 FR-004 AC1: over the 24 default seeds the driver passes, and ``Leaves`` and
    ``Mine`` are each installed over a written recorder in at least 12 of them; ``Mine`` in at
    least ``MINE_SEEDS_FLOOR`` since SPEC-112, which says why.

    The counts come from a child pytest of the driver alone, read from the per-seed line each
    seed prints, as whole lines of its captured output (``-s -n 0``), never from a substring
    count, which reads differently at another terminal width.
    """
    env = {k: v for k, v in os.environ.items() if k != "LOG_FOUNDRY_MODEL_SEEDS"}
    env["COLUMNS"] = "200"
    result = subprocess.run(
        [
            sys.executable,
            "-m",
            "pytest",
            "-q",
            "-s",
            "-n",
            "0",
            "-p",
            "no:cacheprovider",
            "tests/test_invariants_model.py",
            "-k",
            "test_the_sequential_driver_holds_the_state_table",
        ],
        cwd=_REPO,
        capture_output=True,
        text=True,
        timeout=600,
        env=env,
        check=False,
    )
    assert result.returncode == 0, result.stdout[-4000:] + result.stderr[-2000:]
    rows = [m for line in result.stdout.splitlines() if (m := _INSTALL_LINE.fullmatch(line))]
    seeds = {int(m[1]): (int(m[2]), int(m[3])) for m in rows}
    assert sorted(seeds) == list(DEFAULT_SEQ_SEEDS), result.stdout[-4000:]
    leaves = sum(1 for n, _ in seeds.values() if n)
    mine = sum(1 for _, n in seeds.values() if n)
    assert leaves >= 12 and mine >= MINE_SEEDS_FLOOR, seeds


def test_an_unconfirmed_swap_into_mine_is_closed_in_sequence(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """SPEC-101 FR-004 AC6: FR-002's order, held through the recorder the driver installs.

    An unconfirmed ``configure(A)`` then ``configure(Mine(A))``, two span writes and
    ``shutdown()``: one take takes both, and A is closed by ``Mine.close()`` and then by the
    library, never at once. No default seed reached this when it was measured, so the order has a
    test of its own: the recorder's close count, overlap counter and ``check_repeat`` read it.
    """
    from log_foundry import worker as worker_mod

    a = StateRecorder()
    log_foundry.configure(service="mine-order", sink=a)
    _outer(False)
    log_foundry.flush(timeout=FLUSH_TIMEOUT)
    a.emit_delay = 0.5
    _outer(False)
    monkeypatch.setattr(worker_mod, "DEFAULT_SWAP_TIMEOUT", 0.1)
    log_foundry.configure(sink=Mine(a))  # type: ignore[arg-type]
    monkeypatch.setattr(worker_mod, "DEFAULT_SWAP_TIMEOUT", 5.0)
    assert log_foundry.health().incomplete_swaps == 1, "the premise: the swap is unconfirmed"
    a.emit_delay = 0.0
    _outer(False)
    _outer(False)
    log_foundry.flush(timeout=FLUSH_TIMEOUT)
    assert _lifecycle._state._closes.owes(a), "the premise: the record owes A and Mine(A)"
    log_foundry.shutdown(timeout=SHUTDOWN_TIMEOUT)
    closes = a.record.closes()
    assert a.closes == 2 and not a.overlapped, closes
    assert closes.by_wrapper == (True, False), closes
    check_repeat(closes)
    check_late_write(closes)


_BRACKET: list[str | None] = [None]
"""The step the driver is inside, set before each call and cleared after it returns."""

_SAMPLES: list[tuple[str | None, str, int, bool, State]] = []
"""(bracket, close or emit, thread, whether ``_stop`` was set, the state read) per recorder call."""


class StateRecorder(Recorder):
    """A :class:`Recorder` that samples the state in its own ``close()`` and ``emit()``.

    It reads ``_stop`` **before** ``state``: ``_shutdown_worker`` adds its token before it sets the
    event, in one critical section, so a sample that saw the event set was taken after the token.
    It also notes the thread each event arrived on, for invariant 4.
    """

    def __init__(self) -> None:
        super().__init__(0.0)
        self.threads: list[tuple[int, object]] = []

    def emit(self, batch: list[dict[str, object]]) -> None:
        self.record.wrote(self)
        _sample("emit")
        with self._lock:
            self.threads.extend((threading.get_ident(), e.get("message")) for e in batch)
        self._keep(batch)

    def close(self) -> None:
        self.record.closing(self)
        _sample("close")
        self._shut()
        self.record.closed()

    def forget(self) -> None:
        super().forget()
        with self._lock:
            self.threads.clear()


class Leaves:
    """A caller's wrapper whose ``close()`` leaves its member alone (SPEC-101 FR-004).

    The library closes its member after it, when the library wrote to that member directly.
    """

    def __init__(self, inner: StateRecorder) -> None:
        self.inner = inner

    def emit(self, batch: list[dict[str, object]]) -> None:
        """Forwards the batch."""
        self.inner.emit(batch)

    def close(self) -> None:
        """Closes nothing."""


class Mine:
    """A caller's wrapper whose ``close()`` closes its member, marked (SPEC-101 FR-004).

    The mark is what lets ``check_repeat`` tell this close from the library's close after it.
    """

    def __init__(self, inner: StateRecorder) -> None:
        self.inner = inner

    def emit(self, batch: list[dict[str, object]]) -> None:
        """Forwards the batch."""
        self.inner.emit(batch)

    def close(self) -> None:
        """Closes the member with its own code, its thread marked meanwhile."""
        _WRAPPER_MARK.on = True
        try:
            self.inner.close()
        finally:
            _WRAPPER_MARK.on = False


def _sample(kind: str) -> None:
    """Records what the state read at this instant of a recorder call."""
    stop = _lifecycle._state._stop.is_set()
    _SAMPLES.append((_BRACKET[0], kind, threading.get_ident(), stop, _lifecycle._state.state))


@dataclass
class _Run:
    """One seed's ledger and history."""

    seed: int
    sinks: list[StateRecorder] = field(default_factory=list)
    spans: int = 0
    orphans: int = 0
    drains: set[int] = field(default_factory=set)
    history: list[str] = field(default_factory=list)
    installs: collections.Counter[str] = field(default_factory=collections.Counter)
    draws: random.Random | None = None

    def recorder(self) -> StateRecorder:
        sink = StateRecorder()
        self.sinks.append(sink)
        return sink

    def install(self) -> object:
        """The sink a ``configure`` step installs: a fresh recorder, or a wrapper over the current.

        SPEC-101 FR-004. One draw of three from a stream of its own, keyed on the seed and
        consumed on every ``configure`` step whatever the state, so the seed's list of steps,
        drawn from ``sequential:<seed>``, is unchanged. A wrapper is installed only over a
        configured recorder the library has written to and has not closed; any other draw installs
        a fresh one. A recorder the library closed, by a ``shutdown()`` or the exit drain, is one
        ``configure(sink=…)`` refuses inside any graph since SPEC-112 FR-001, so wrapping it would
        test the refusal rather than the wrapper; before SPEC-112 it was wrapped all the same.
        """
        if self.draws is None:
            self.draws = random.Random(f"install:{self.seed}")  # noqa: S311
        kind = self.draws.choice(("fresh", "Leaves", "Mine"))
        current = _lifecycle._live_config_sink()
        recorder = next((sink for sink in self.sinks if sink is current), None)
        if (
            kind == "fresh"
            or recorder is None
            or recorder.record.closes().writes == 0
            or _lifecycle.released(recorder)
        ):
            return self.recorder()
        self.installs[kind] += 1
        self.history.append(f"install:{kind}")
        return Leaves(recorder) if kind == "Leaves" else Mine(recorder)

    def where(self, index: int) -> str:
        return f"seed={self.seed} step={index} history={self.history}"


def _budget(step: str) -> float:
    """The budget a step is bounded by, before ``EPSILON`` (invariant 3)."""
    return {
        "configure": _lifecycle.DEFAULT_SWAP_TIMEOUT,
        "flush": FLUSH_TIMEOUT,
        "shutdown": SHUTDOWN_TIMEOUT,
        "exit": _lifecycle.DEFAULT_SHUTDOWN_TIMEOUT,
        "fork": float(CHILD_TIMEOUT),
    }.get(step, 0.0)


def derived_current(runtime: Any) -> State:
    """The settled state the runtime's fields describe, computed here rather than imported.

    Rules 3 to 6 of SPEC-077 without the configured-sink term: a live worker is ``RUNNING``, else a
    retirement is ``CLOSED``, else something owed is ``RUNNING``, else ``UNCONFIGURED``. Liveness is
    read from the worker's ``_epoch`` against the retirement count directly, never through
    ``Runtime.live_worker()``, so a defect in that method cannot hide here.

    Args:
      runtime: The ``Runtime`` to read, in this process or in a forked child.

    Returns:
      The settled state its fields describe.
    """
    worker = runtime._worker
    if worker is not None and runtime.retirements <= worker._epoch:
        return _R
    if runtime.retirements > 0:
        return _C
    if runtime._closes.owed:
        return _R
    return _U


_CHILD_BUDGETS = {"info": 0.0, "flush": FLUSH_TIMEOUT, "shutdown": SHUTDOWN_TIMEOUT}
"""The budget of each of a forked child's three calls, each held to its own (SPEC-086 FR-001)."""


def _fork_step(run: _Run, expected: State, where: str) -> float:
    """Forks at a step boundary and checks the child's half of invariant 12 and the parent's.

    Returns the worst ``elapsed - budget`` over the child's three calls.
    """
    before = [(len(s.threads), s.closes) for s in run.sinks]
    parent_state = _lifecycle._state.state
    inherited = len(run.sinks)

    def child() -> str:
        closes = [s.closes for s in run.sinks]
        initial = _lifecycle._state.state.name
        stored = _lifecycle._state._current.name
        derived = derived_current(_lifecycle._state).name
        calls: list[tuple[str, float]] = []
        for name, call in (
            ("info", functools.partial(log_foundry.info, "child-orphan")),
            ("flush", functools.partial(log_foundry.flush, timeout=FLUSH_TIMEOUT)),
            ("shutdown", functools.partial(log_foundry.shutdown, timeout=SHUTDOWN_TIMEOUT)),
        ):
            started = time.monotonic()
            call()
            calls.append((name, time.monotonic() - started))
        return json.dumps(
            {
                "initial": initial,
                "stored": stored,
                "derived": derived,
                "calls": calls,
                "in_inherited": sum(s.count("child-orphan") for s in run.sinks[:inherited]),
                "in_own": sum(s.count("child-orphan") for s in run.sinks[inherited:]),
                "closed_inherited": [
                    s.closes - c for s, c in zip(run.sinks[:inherited], closes, strict=True)
                ],
            }
        )

    reaped = run_in_child(child)
    assert reaped.finished, f"invariant 12 (the child finished): {reaped.output} {where}"
    report = json.loads(reaped.output)
    assert report["initial"] == expected.name, f"invariant 12 (child state): {report} {where}"
    assert report["stored"] == report["derived"], (
        f"SPEC-078 FR-003 (the child's stored state is its derived one): {report} {where}"
    )
    names = [name for name, _ in report["calls"]]
    assert names == list(_CHILD_BUDGETS), f"invariant 12 (the child made its three calls): {where}"
    worst = max(
        _bounded(Call(f"child-{name}", 0, _CHILD_BUDGETS[name], 0.0, elapsed), f"{report} {where}")
        for name, elapsed in report["calls"]
    )
    assert report["in_inherited"] + report["in_own"] == 1, (
        f"invariant 12 (the child's event landed in a child recorder): {report} {where}"
    )
    assert not any(report["closed_inherited"]), (
        f"invariant 5 (no child closed a sink it inherited): {report} {where}"
    )
    assert _lifecycle._state.state is parent_state, f"invariant 12 (parent state) {where}"
    driver = threading.get_ident()
    for sink, (seen, closes) in zip(run.sinks, before, strict=False):
        assert sink.closes == closes, f"invariant 12 (the fork closed no parent sink) {where}"
        arrived = sink.threads[seen:]
        assert all(thread != driver and message != "child-orphan" for thread, message in arrived), (
            f"invariant 12 (the parent's ledger moved only by its own drain thread, which keeps "
            f"delivering spans queued before the fork while the child runs): {arrived} {where}"
        )
    return worst


def _take(run: _Run, step: str, nested: bool, label: str) -> object:
    """Performs one step on the driver's thread, inside its bracket."""
    _BRACKET[0] = label
    try:
        if step == "configure":
            log_foundry.configure(service="model", sink=run.install())  # type: ignore[arg-type]
        elif step == "info":
            log_foundry.info("orphan")
            run.orphans += 1
        elif step == "span":
            _outer(nested)
            run.spans += 2 if nested else 1
        elif step == "flush":
            return log_foundry.flush(timeout=FLUSH_TIMEOUT)
        elif step == "shutdown":
            log_foundry.shutdown(timeout=SHUTDOWN_TIMEOUT)
        elif step == "exit":
            _lifecycle._shutdown_worker()
        return None
    finally:
        _BRACKET[0] = None


def _check_samples(label: str, step: str, driver: int, where: str) -> None:
    """The transient states, asserted only where they have provably begun."""
    for bracket, kind, thread, stop, read in _SAMPLES:
        if bracket != label:
            continue
        if kind == "close" and step == "configure":
            assert read is State.SWAPPING, f"a close inside a swap read {read} {where}"
        if kind == "close" and step in {"shutdown", "exit"}:
            assert read is State.DRAINING, f"a close inside a shutdown read {read} {where}"
        if kind == "emit" and step in {"shutdown", "exit"} and stop and thread != driver:
            assert read is State.DRAINING, f"a drain emit after the stop read {read} {where}"


_TRANSIENTS = frozenset({State.SWAPPING, State.DRAINING})

UNSAMPLED = frozenset(
    {
        ("shutdown", _U, ""),
        ("exit", _U, ""),
        ("configure", _U, "no-swap-work"),
        ("configure", _R, "direct"),
        ("configure", _C, "direct"),
    }
)
"""Cells whose transient the driver cannot observe, so the samples do not assert their column.

From ``UNCONFIGURED`` a shutdown has no sink to close and no drain thread to deliver, and a
``configure(sink=…)`` with no swap work closes nothing and runs no drain, so no recorder runs
inside any of them and nothing samples the state. The driver asserts only that such a step samples
nothing, so a change that made one observable has to revisit this set rather than pass unseen. Their
column is held instead by :func:`test_the_table_transients_follow_the_spec_rules`, and the tokens
behind it by ``tests/test_runtime_state.py``."""


def test_the_table_transients_follow_the_spec_rules() -> None:
    """The transient column states SPEC-077 FR-002's rules, including for cells no recorder sees.

    A ``configure(sink=…)`` passes through ``SWAPPING`` exactly when ``_swap_sink`` has work — the
    early return for no live worker and nothing owed comes before the token — a shutdown or the exit
    drain always passes through ``DRAINING``, and no other step passes through either.
    """
    for (step, _, variant), (_, transient) in TABLE.items():
        if step == "configure":
            expected = State.SWAPPING if variant == "swap" else None
        elif step in {"shutdown", "exit"}:
            expected = State.DRAINING
        else:
            expected = None
        assert transient is expected, f"({step}, {variant}) reads {transient}, not {expected}"


def _check_transient(
    cell: tuple[str, State, str], label: str, transient: State | None, where: str
) -> None:
    """The table's transient column, against what the recorders sampled inside the step.

    A cell with no transient must sample neither ``SWAPPING`` nor ``DRAINING``; a cell that passes
    through one must sample it at least once whenever its bracket sampled anything. A bracket can
    sample nothing — a swap or a shutdown of a ``CLOSED`` process with nothing owed — and then
    the column is not decidable for that step, so it is not asserted there; a cell that can never
    sample is in :data:`UNSAMPLED`.
    """
    reads = [read for bracket, _, _, _, read in _SAMPLES if bracket == label]
    if cell in UNSAMPLED:
        assert not reads, f"{cell} is listed as unobservable but sampled {reads} {where}"
        return
    if transient is None:
        seen = sorted({r.name for r in reads if r in _TRANSIENTS})
        assert not seen, f"a cell with no transient state sampled {seen} {where}"
    elif reads:
        assert transient in reads, (
            f"a cell through {transient.name} sampled only {sorted({r.name for r in reads})} {where}"
        )


def _check_invariants(run: _Run, step: str, result: object, driver: int, where: str) -> None:
    """Invariants 2, 4 and 5 after a step, each where it is decidable."""
    health = log_foundry.health()
    delivered_orphans = sum(s.count("orphan") for s in run.sinks)
    assert delivered_orphans + health.orphan_lost == run.orphans, (
        f"invariant 2 (orphans): delivered={delivered_orphans} lost={health.orphan_lost} "
        f"called={run.orphans} {where}"
    )
    worker = _lifecycle._state.worker_exists()
    if worker is not None and worker._thread.ident is not None:
        run.drains.add(worker._thread.ident)
    for sink in run.sinks:
        for thread, message in sink.threads:
            if message == "span.end":
                assert thread in run.drains and thread != driver, (
                    f"invariant 4 (a span.end arrived off the drain thread) {where}"
                )
            elif message == "orphan":
                assert thread == driver, f"invariant 4 (an orphan left the caller's thread) {where}"
    if (step == "flush" and result) or step in {"shutdown", "exit"}:
        ends = sum(s.count("span.end") for s in run.sinks)
        queued = span_ends_queued()
        assert ends + queued + health.dropped == run.spans, (
            f"invariant 2 (spans): span.end={ends} span.end_queued={queued} "
            f"dropped={health.dropped} started={run.spans} {where}"
        )
    if step in {"shutdown", "exit"}:
        unclosed = [i for i, s in enumerate(run.sinks) if s.events and s.closes == 0]
        overlapped = [i for i, s in enumerate(run.sinks) if s.overlapped]
        assert not unclosed, f"invariant 5 (every sink written to is closed): {unclosed} {where}"
        assert not _lifecycle._state._closes.owed, (
            f"invariant 5 (nothing owed after a shutdown) {where}"
        )
        assert not overlapped, f"invariant 5 (closed once, never overlapping): {overlapped} {where}"


def _check_close_count(run: _Run, step: str, where: str) -> None:
    """SPEC-086 FR-001's two close rules, which one caller makes exact (invariant 5).

    After every step, no close of a sink enters at the write count of the close before it
    (``check_repeat``); after every ``shutdown`` and ``exit`` step, no sink has a write above its
    count when its last close returned (``check_late_write``). The late-write rule is read only
    after a step that closes, because a log made after a shutdown leaves its sink written and owed
    until the next one, which invariant 5 records as correct.
    """
    for index, sink in enumerate(run.sinks):
        closes = sink.record.closes()
        try:
            check_repeat(closes)
            if step in {"shutdown", "exit"}:
                check_late_write(closes)
        except CloseBroken as exc:
            raise AssertionError(
                f"invariant 5 (a sink is closed once per write, and nothing writes it after its "
                f"last close): sink {index} {' '.join(exc.signatures)} {exc.detail} {where}"
            ) from exc


@pytest.mark.parametrize("seed", [pytest.param(seed, id=f"seed{seed}") for seed in SEQ_SEEDS])
def test_the_sequential_driver_holds_the_state_table(
    seed: int,
    monkeypatch: pytest.MonkeyPatch,
    request: pytest.FixtureRequest,
    record_property: Callable[[str, object], None],
) -> None:
    """FR-004: every step against the table, and invariants 1-6 and 12 after each.

    After every step the state is the table's, both token sets are empty, the (before, after) pair
    is a row, and the two facts the table is keyed by that the runtime holds — something owed, a
    live worker — are read back rather than trusted to the model. Every step returns within its
    budget plus ``EPSILON`` and the close count holds after it (SPEC-086 FR-001); the worst margin
    is recorded for the session's line.
    """
    with _rerun_on_failure(request, seed, concurrent=False):
        worst, installs = _drive(seed, monkeypatch)
    record_property(GATE_MARGIN, f"{worst:.6f}")
    print(f"\nmodel-install seed={seed} Leaves={installs['Leaves']} Mine={installs['Mine']}")


def _drive(seed: int, monkeypatch: pytest.MonkeyPatch) -> tuple[float, collections.Counter[str]]:
    """Runs one sequential seed, asserting after every step.

    Returns the worst margin, and how many times each caller's wrapper was installed over a
    written recorder (SPEC-101 FR-004).
    """
    margins: list[float] = []
    run = _Run(seed)
    monkeypatch.setattr("log_foundry.sinks.stdout.StdoutSink", run.recorder)
    _SAMPLES.clear()
    driver = threading.get_ident()
    model = _Model()
    for index, (step, nested) in enumerate(_draws(seed)):
        cell = model.cell(step)
        expected, transient = TABLE[cell]
        label = f"{index}:{step}"
        run.history.append(f"{step}@{cell[1].name}")
        where = run.where(index)
        if step == "fork":
            started = time.monotonic()
            margins.append(_fork_step(run, expected, where))
            ended = time.monotonic()
            margins.append(_bounded(Call(step, driver, _budget(step), started, ended), where))
            model.take(step)
            _check_close_count(run, step, where)
            continue
        started = time.monotonic()
        try:
            result = _take(run, step, nested, label)
        except BaseException as exc:
            pytest.fail(f"invariant 1 (never fail the caller): {step} raised {exc!r} {where}")
        ended = time.monotonic()
        model.take(step)
        state = _lifecycle._state.state
        assert state is expected, f"state {state.name} is not the table's {expected.name} {where}"
        assert (cell[1], state) in ROWS, f"({cell[1].name}, {state.name}) is no row {where}"
        assert not _lifecycle._state._swaps_running and not _lifecycle._state._stops_running, (
            f"a token outlived its call {where}"
        )
        assert bool(_lifecycle._state._closes.owed) == model.owed, (
            f"owed is not the model's {where}"
        )
        stored, derived = _lifecycle._state._current, derived_current(_lifecycle._state)
        assert stored is derived, (
            f"the stored state {stored.name} is not the derived {derived.name} {where}"
        )
        assert (_lifecycle._state.live_worker() is not None) == model.live, (
            f"liveness is not the model's {where}"
        )
        margins.append(_bounded(Call(step, driver, _budget(step), started, ended), where))
        _check_samples(label, step, driver, where)
        _check_transient(cell, label, transient, where)
        _check_invariants(run, step, result, driver, where)
        _check_close_count(run, step, where)
    return max(margins), run.installs


def _ids(sink: Recorder, message: str) -> list[str]:
    """The ``log_id`` of every event of one message a recorder was offered."""
    with sink._lock:
        return [str(e.get("log_id")) for e in sink.events if e.get("message") == message]


_WORKER_SOURCE = _REPO / "src" / "log_foundry" / "worker.py"
_TALLY_WRITER = "_write_exit_tallies"
"""The one ``Worker`` method whose lost lines each announce a tally of several batches."""


def _detail_pattern(node: ast.expr, *, tally: bool) -> str:
    """Renders a lost line's ``detail`` argument as a regex, every interpolation any text.

    A tally's first interpolation, its batch count, is the one group, ``(\\d+)``. The detail's
    literal text must fit ``_diag._MAX_DETAIL``, past which the line is cut and no shape could
    read it. Only the literal is held: an interpolation that renders a line past the cut is not
    caught here, and every worker interpolation today is a count.
    """
    if isinstance(node, ast.Constant) and isinstance(node.value, str):
        parts: list[ast.expr] = [node]
    else:
        assert isinstance(node, ast.JoinedStr), f"a detail not derivable: {ast.unparse(node)}"
        parts = list(node.values)
    literal = "".join(str(p.value) for p in parts if isinstance(p, ast.Constant))
    assert len(literal) <= _diag._MAX_DETAIL, f"a detail longer than _diag cuts: {literal!r}"
    pattern, counted = "", not tally
    for part in parts:
        if isinstance(part, ast.Constant):
            pattern += re.escape(str(part.value))
        elif counted:
            pattern += ".+?"
        else:
            pattern, counted = pattern + r"(\d+)", True
    assert counted, f"a tally names no batch count: {ast.unparse(node)}"
    return pattern


def _worker_lost_shapes() -> dict[re.Pattern[str], bool]:
    """Every lost line ``worker.py`` can write for an event, mapped to whether it is a tally.

    Derived from the source, not hand-listed, so a lost line added there is read here without
    an edit: SPEC-090 added two, the hand-listed pattern read neither, and a ``deliver`` or
    ``http`` run whose exit drain wrote one failed invariant 2. A call whose noun is not a
    literal, or whose detail is neither a literal nor an f-string, fails here rather than being
    skipped. A line written in :data:`_TALLY_WRITER` is a tally whose detail's first number is
    its batch count; every other line is one batch. Two signals must agree on which is which,
    the writer and the count: a one-batch line counts the bare name ``size``, the batch it
    lost, and a tally counts something else. A tally written anywhere else, or a one-batch line
    written in the tally writer, therefore fails here, naming the call, rather than being read
    as the wrong kind in the rare run that writes it.
    """
    tree = ast.parse(_WORKER_SOURCE.read_text(encoding="utf-8"))
    writer: dict[int, tuple[ast.Call, str]] = {}
    for function in ast.walk(tree):
        if isinstance(function, ast.FunctionDef | ast.AsyncFunctionDef):
            for node in ast.walk(function):
                if isinstance(node, ast.Call):
                    writer[id(node)] = (node, function.name)
    shapes: dict[str, bool] = {}
    for call, name in writer.values():
        if not (
            isinstance(call.func, ast.Attribute)
            and call.func.attr == "lost"
            and isinstance(call.func.value, ast.Name)
            and call.func.value.id == "_diag"
        ):
            continue
        what = call.args[0]
        assert isinstance(what, ast.Constant), f"a lost line's noun: {ast.unparse(what)}"
        if what.value != "event":
            continue
        details = call.args[2:] + [k.value for k in call.keywords if k.arg == "detail"]
        assert len(details) == 1, f"a worker lost line without one detail: {ast.unparse(call)}"
        tally = name == _TALLY_WRITER
        count = call.args[1] if len(call.args) > 1 else None
        one_batch = isinstance(count, ast.Name) and count.id == "size"
        assert tally != one_batch, (
            f"a worker lost line in {name} counts {ast.unparse(count) if count else None}, so "
            f"either the writer and the count disagree on whether it is a tally, or it is not "
            f"a batch loss, which this model does not account: {ast.unparse(call)}"
        )
        detail = _detail_pattern(details[0], tally=tally)
        line = rf"^log-foundry: lost (\d+) event\(s\); {detail}$"
        assert shapes.get(line, tally) == tally, f"one line read as both kinds: {line}"
        shapes[line] = tally
    return {re.compile(line, re.MULTILINE): tally for line, tally in shapes.items()}


_WORKER_LOST = _worker_lost_shapes()


def _worker_lost(err: str) -> tuple[list[int], list[tuple[int, int]]]:
    """The worker's lost lines in ``err``: each one-batch line's events, each tally's two counts."""
    singles: list[int] = []
    tallies: list[tuple[int, int]] = []
    for pattern, tally in _WORKER_LOST.items():
        for match in pattern.finditer(err):
            if tally:
                tallies.append((int(match.group(1)), int(match.group(2))))
            else:
                singles.append(int(match.group(1)))
    return singles, tallies


_EVENT_LOST = re.compile(r"^log-foundry: lost \d+ event\(s\);.*$", re.MULTILINE)


def _unread_event_lines(err: str) -> list[str]:
    """Up to five event lost lines no worker shape reads, for a failure message to show.

    They are mostly the sinks' and the engine's own lines, which are not the worker's to
    account, but a worker line rendered past its derived shape is among them too, and naming it
    is what tells a stale shape from a library defect.
    """
    read = {m.start() for p in _WORKER_LOST for m in p.finditer(err)}
    return [m.group(0) for m in _EVENT_LOST.finditer(err) if m.start() not in read][:5]


def _assert_the_worker_lost_lines(runs: _Runs, err: str, picture: str) -> None:
    """Holds the worker path's failed batches to ``failed_batches`` and to its lost lines.

    A failed batch is a worker run that failed or an exit batch declined unattempted. Each is
    one ``failed_batches`` (invariant 6). Each one-batch lost line names one of them by its
    size, and the batches no such line names are exactly the tallies' (SPEC-090 FR-003): as
    many as the tallies count, holding as many events as they name (invariant 2).
    """
    unseen = [(size, len(batch)) for size, batch in runs.declined if size != len(batch)]
    assert not unseen, f"a declined batch's events were not the ones it held: {unseen} {picture}"
    failed = [len(ids) for ids, path, d in runs.calls if path == "worker" and d.failed]
    failed += [size for size, _batch in runs.declined]
    batches = sum(getattr(w, "failed_batches", 0) for w in runs.workers.values())
    assert batches == len(failed), f"invariant 6 (one failed batch per run): {picture}"
    singles, tallies = _worker_lost(err)
    unread = _unread_event_lines(err)
    rest = collections.Counter(failed)
    rest.subtract(singles)
    assert min(rest.values(), default=0) >= 0, (
        f"invariant 2 (a one-batch lost line names a failed batch): {singles} "
        f"unread={unread} {picture}"
    )
    left = list(rest.elements())
    assert (sum(left), len(left)) == (sum(e for e, _ in tallies), sum(b for _, b in tallies)), (
        f"invariant 2 (a failed run's events are in its lost line): {tallies} "
        f"unread={unread} {picture}"
    )


_ORPHAN_LOST = re.compile(
    r"^log-foundry: lost 1 event\(s\); orphan log not delivered after \d+ delivery round",
    re.MULTILINE,
)


def _assert_the_deliver_ledger(
    ledger: Ledger, runs: _Runs, orphan_lost: int, err: str, picture: str
) -> None:
    """Holds each counted term of the ``deliver`` form to its exact share of the recorders' truth.

    The recorders know every event's final fate; the spy knows which run it was in and whether
    that run failed. From the two: no event accepted twice; ``dropped_events`` is exactly the
    events whose fate was ``DROPPED`` in a settled run; ``failed_events`` is exactly the events
    neither accepted, ``DROPPED`` nor ``SKIPPED``, in any run; every failed worker-path run is one
    ``failed_batches`` and one lost line naming its batch's size; every failed orphan run is one
    ``orphan_lost``; and every event offered has exactly one final fate.
    """
    recorders = [s for s in ledger.sinks if isinstance(s, DeliverRecorder)]
    assert runs.calls and recorders, f"the spy saw no engine run, so nothing is held: {picture}"
    accepted = [log_id for s in recorders for log_id in s.accepted]
    assert len(accepted) == len(set(accepted)), f"invariant 2 (accepted twice): {picture}"
    fates: dict[str, object] = {}
    for sink in recorders:
        fates.update(sink.fates)
    failed_run: dict[str, bool] = {}
    for ids, _path, delivery in runs.calls:
        for log_id in ids:
            failed_run[log_id] = delivery.failed
    offered = {log_id for s in recorders for log_id in s.offered}
    assert offered == set(fates) == set(failed_run), f"invariant 2 (one fate each): {picture}"
    dropped = sum(s.log_foundry_counters.losses().dropped for s in recorders)
    failed = sum(s.log_foundry_counters.losses().failed for s in recorders)
    assert dropped == sum(
        1 for log_id, fate in fates.items() if fate is Outcome.DROPPED and not failed_run[log_id]
    ), f"invariant 2 (dropped_events is exact): {picture}"
    unconfirmed = (Outcome.ACCEPTED, Outcome.DROPPED, Outcome.SKIPPED)
    assert failed == sum(
        1 for fate in fates.values() if not any(fate is ok for ok in unconfirmed)
    ), f"invariant 2 (failed_events is each unconfirmed event once): {picture}"
    orphan_failed = sum(1 for _ids_, path, d in runs.calls if path == "orphan" and d.failed)
    _assert_the_worker_lost_lines(runs, err, picture)
    assert orphan_lost == orphan_failed == len(_ORPHAN_LOST.findall(err)), (
        f"invariant 2 (a failed orphan run is one orphan_lost): {picture}"
    )


def _assert_the_http_ledger(
    ledger: Ledger, runs: _Runs, orphan_lost: int, err: str, picture: str
) -> None:
    """Holds the ``http`` form: nothing accepted twice, every event accepted or counted once.

    The opener knows every request's answer; the spy knows which run each event was in and
    whether it failed. No event is in two ``2xx`` bodies; ``failed_events`` is exactly the events
    whose last request was not a ``2xx``, each once however many rounds offered it; nothing is
    dropped; and the catchers' terms match the failed runs, as in the ``deliver`` form.
    """
    recorders = [s for s in ledger.sinks if isinstance(s, HTTPRecorder)]
    assert runs.calls and recorders, f"the spy saw no engine run, so nothing is held: {picture}"
    accepted = [log_id for s in recorders for log_id in s.accepted]
    assert len(accepted) == len(set(accepted)), f"invariant 2 (accepted twice): {picture}"
    fates: dict[str, object] = {}
    for sink in recorders:
        fates.update(sink.fates)
    failed_run = {log_id: d.failed for ids, _path, d in runs.calls for log_id in ids}
    assert set(fates) == set(failed_run), f"invariant 2 (one fate each): {picture}"
    assert set(accepted) == {log_id for log_id, fate in fates.items() if fate == 200}, (
        f"invariant 2 (accepted exactly when its last request was a 2xx): {picture}"
    )
    counted = [s.log_foundry_counters.losses() for s in recorders]
    assert sum(c.dropped for c in counted) == 0, f"nothing here is dropped: {picture}"
    assert sum(c.failed for c in counted) == sum(1 for fate in fates.values() if fate != 200), (
        f"invariant 2 (failed_events is each unconfirmed event once): {picture}"
    )
    orphan_failed = sum(1 for _ids_, path, d in runs.calls if path == "orphan" and d.failed)
    _assert_the_worker_lost_lines(runs, err, picture)
    assert orphan_lost == orphan_failed == len(_ORPHAN_LOST.findall(err)), (
        f"invariant 2 (a failed orphan run is one orphan_lost): {picture}"
    )


def test_every_worker_lost_line_is_derived_and_read() -> None:
    """The derivation finds both kinds of worker lost line, and each tally names its batches.

    A tally writer renamed out from under :data:`_TALLY_WRITER` would read every tally as one
    batch, and a derivation that found nothing would hold an empty set of lines to the runs.
    """
    tallies = [p.pattern for p, tally in _WORKER_LOST.items() if tally]
    singles = [p.pattern for p, tally in _WORKER_LOST.items() if not tally]
    assert singles, "worker.py writes no one-batch lost line the derivation found"
    assert tallies, f"worker.py writes no lost line in {_TALLY_WRITER}"
    assert all(re.compile(p).groups >= 2 for p in tallies), tallies


class _ExitDeliverSink:
    """A ``deliver`` sink whose first call waits for the stop and accepts; later ones retry."""

    max_retries = 0

    def __init__(self) -> None:
        self.log_foundry_counters = SinkCounters()
        self.calls = 0
        self.offered: set[str] = set()
        self.first_waits_on: threading.Event | None = None

    def deliver(self, batch: list[dict[str, object]]) -> Verdict:
        self.calls += 1
        self.offered.update(str(e.get("log_id")) for e in batch)
        if self.calls == 1:
            assert self.first_waits_on is not None
            self.first_waits_on.wait(30.0)
            return Verdict(outcomes=(Outcome.ACCEPTED,) * len(batch))
        return Verdict(outcomes=(Outcome.RETRYABLE,) * len(batch))

    def emit(self, batch: list[dict[str, object]]) -> None:
        emit_via_deliver(self, batch)

    def close(self) -> None:
        pass


@pytest.mark.parametrize(("timeout", "declines"), [(30.0, False), (0.0, True)])
def test_an_exit_drain_tally_balances_the_worker_ledger(
    timeout: float,
    declines: bool,
    monkeypatch: pytest.MonkeyPatch,
    capfd: pytest.CaptureFixture[str],
) -> None:
    """The worker-path ledger reads SPEC-090's exit tallies, which the gating seeds rarely reach.

    Ten spans wait behind a pre-stop batch the sink holds until the stop, then the exit drain
    sends them in batches of one span against a sink that never accepts again. A shutdown with
    time left abandons every exit batch, the first in its own line and the rest in one tally; a
    shutdown at ``timeout=0`` declines the first exit batch's retry and every later batch
    unattempted, in a tally. Every span left the queue either way, so the spans identity's
    ``ends`` term counts all eleven, the declined ones too. Before the lines were derived from
    ``worker.py``, a ``deliver`` or
    ``http`` run that met either failed invariant 2: 4 of 16,000 such items, seeds 0 to 7999,
    against the hand-listed pattern this file carried at ``03dbf502``.
    """
    monkeypatch.setattr("log_foundry.worker._BACKLOG_BATCH_CAP", 1)
    runs = _spy_on_runs(monkeypatch)
    sink = _ExitDeliverSink()
    worker = Worker(sink, batch_size=1, flush_interval=3_600.0, max_retries=1)
    sink.first_waits_on = worker._stop
    install_worker(worker)
    worker.submit([{"message": "span.end", "log_id": "held"}])
    for _ in range(1_000):
        if sink.calls:
            break
        threading.Event().wait(0.01)
    for seq in range(10):
        worker.submit([{"message": "span.end", "log_id": f"exit-{seq}"}])
    retire_process(worker, timeout)
    worker._thread.join(10.0)
    assert not worker._thread.is_alive(), "the drain thread outlived the test, and its lines too"
    err = capfd.readouterr().err
    picture = f"timeout={timeout} declined={runs.declined} err={err!r}"
    assert _worker_lost(err)[1], f"the run wrote no tally the derived shapes read: {picture}"
    assert bool(runs.declined) == declines, f"the run did not decline as it forces: {picture}"
    held = [i for _, batch in runs.declined for i, _m in batch]
    assert held == [f"exit-{seq}" for seq in range(10 - len(held), 10)], picture
    _assert_the_worker_lost_lines(runs, err, picture)
    assert _ends_out_of_the_queue(sink.offered, runs, picture) == 11, (
        f"invariant 2 (every span.end left the queue, offered or declined): {picture}"
    )


def test_the_page_cites_tests_that_exist_and_this_file_cites_invariants_that_do() -> None:
    """The page's ``Guarded:`` paths and this file's ``invariant N`` labels cannot rot silently.

    A renamed test file would otherwise leave the page pointing at nothing, and a renumbered
    invariant would leave an assertion message naming the wrong promise; neither fails anything
    on its own. The failure text names the missing path or number.
    """
    page = _PAGE.read_text(encoding="utf-8")
    missing = sorted(
        {path for path in re.findall(r"`(tests/[\w./-]+)`", page) if not (_REPO / path).exists()}
    )
    assert not missing, f"docs/invariants.md cites tests that do not exist: {missing}"

    headings = [int(n) for n in re.findall(r"^## (\d+)\. ", page, flags=re.MULTILINE)]
    source = pathlib.Path(__file__).read_text(encoding="utf-8")
    cited = {int(n) for n in re.findall(r"invariant (\d+)", source)}
    assert cited <= set(headings), (
        f"this file cites invariants the page lacks: {sorted(cited - set(headings))}"
    )
    assert headings == list(range(1, len(headings) + 1)), (
        f"the page's numbering is not 1..n in order without repeats: {headings}"
    )
