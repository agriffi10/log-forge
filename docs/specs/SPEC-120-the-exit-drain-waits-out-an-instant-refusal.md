---
type: Spec
id: SPEC-120
title: "The Exit Drain Waits Out an Instant Refusal"
description: "Closes architecture.md §12's item where a destination that refuses at once during the stop loses the whole exit backlog in milliseconds: the exit drain keeps retrying a shipped sink through the delivery engine, with spaced waits, until the shutdown() deadline, so a destination back inside the caller's budget takes the backlog, at the cost, stated to callers, that a dead destination now holds shutdown() and the exit for their whole timeout."
spec_status: Draft
depends_on: [SPEC-062, SPEC-072, SPEC-074, SPEC-090, SPEC-098, SPEC-105, SPEC-117]
arc: section-12-triage
arc_order: 9
---

## Overview

When a program calls `shutdown()`, or the interpreter exits, the library sends what is still
queued and then closes the sink. If the destination refuses at that moment and the refusal costs
nothing (a NATS client that reports itself disconnected, an HTTP endpoint whose connection is
refused), every retry the library makes is spent within milliseconds, because every wait between
retries ends the instant a shutdown begins. The whole backlog is counted lost and announced, even
when the destination would have been back a second later, well inside the timeout the caller
gave. This spec makes the exit drain keep retrying such a destination, with spaced waits, until
the `shutdown()` deadline, so a destination that comes back in time takes the backlog. It is
Andrew's ruling Q5 of 2026-11-30, limited by his ruling Q17 to the library's own delivery engine
and its own sinks. The cost, which Andrew heard and accepted, is that a destination that is dead
rather than recovering now holds `shutdown()`, and the exit, for the whole of their timeout:
30 s by default. It is "Spec E — the exit drain waits out an instant refusal" of
`docs/audits/2026-11-30-section-12-triage.md` §3, closing §12's *A destination that refuses at
once during the stop loses the whole exit backlog in milliseconds, even when it would be back
long before the deadline* (row #30).

## Scope

### In Scope

- FR-001: an exit batch whose sink graph is entirely the package's own, run through the delivery
  engine from `Worker._emit` under a `shutdown()` deadline, keeps its rounds going past the 1.x
  budget until the worker's decline predicate refuses one.
- FR-002: the waits between that run's rounds: the engine's existing backoff schedule, waited on a
  private event of the worker's rather than a stop signal, each capped so the join still ends by
  the deadline.
- FR-003: what `RunContext.last` means in a run with no fixed last round, so a FIFO group's held
  message is still sent and a torn file line is still settled as today's last round settles it.
- FR-004: what stays as it is, as fences with tests: Q17's scope, the stop-signal protocol and its
  census, and a `shutdown()` with no deadline.
- FR-005: every call that can now overlap an exit run lasting up to the whole timeout, with its
  behaviour and its test.
- FR-006: the register, the invariants page, the README's statement of the cost, docstrings, the
  release notes and §12.

### Out of Scope

- **The 1.x `emit` loop** (`Worker._emit`'s loop for a sink that offers no `deliver`). Its retry,
  its `self._stop.wait` backoff and its budget are untouched (Q17). Every sink the worker reaches
  through it keeps today's exit: `MultiSink` (it offers no `deliver`), a sink built by
  `configure(sink_factory=…)` (`_FactorySink` offers no `deliver`), and the shipped sinks with no
  `deliver` (`SQLiteSink`, `SentrySink`, `MemorySink`, `CallbackSink`, `LoggingSink`,
  `NullSink`). A shipped engine sink under `MultiSink` or built by a factory therefore keeps the
  1.x exit, though the same sink configured bare retries to the deadline (FR-004 tests it; the
  README says it).
- **A sink graph that is not the package's own all the way down** (`_sink_arg.package_graph`
  answers `None`): any sink class of the caller's, a subclass of a shipped sink, a wrapper of the
  caller's around a shipped sink, a proxy. It keeps the README's "Retries keep the 1.x numbers"
  at exit too.
- **The inline adapter** (`emit_via_deliver`), **the orphan path**, **the steady drain**, and a
  steady-drain batch already in flight when the stop arrives (it is not an exit batch, by SPEC-090
  FR-003's definition), each with today's budget and waits.
- **The public stop-signal protocol.** Every sink's `log_foundry_stop_signal` is still set when a
  shutdown starts and the README's section on it is unchanged; a custom sink's own waits still end
  at the stop (Q17).
- **A per-round bound on a round that runs longer than predicted.** The decline predicate assumes
  the next round is no longer than the run's longest so far. A destination that comes back near
  the deadline after instant refusals can make a first good round longer than that, which can run
  past the deadline by that one round, expire the join and leave the sink open. That is invariant
  3's "plus the sink's one in-flight call" and the family of §12 row #26 (*The exit drain's
  prediction can outrun the deadline*, a RECORD row Spec R moves to §13). This spec builds no
  guard for it and FR-006 records the case beside #26.
- **A wait for anything a sink holds.** No exit wait is interrupted by a sink's `close()` or by
  any sink event; a caller's own `close()` during a wait is seen at the next round (FR-005).
- **No public knob, signature, field or result changes** (no retry budget on `configure()` or
  `shutdown()`, for the reason *The exit drain declines a retry, or a later batch…* rejects one).
- **The inherited timing item** named in the orchestrator's brief is not part of this spec.

---

## Functional Requirements

### FR-001: An exit run of a shipped engine sink retries until the deadline

#### Description:

Today `Worker._emit` calls `_engine.run_delivery(self.sink, batch, worker_retries=self.max_retries,
stop=self._stop, decline=self._retry_declined)`, and the engine stops after
`(s + 1) × (w + 1)` rounds. On the exit drain `self._stop` is set, so every wait is zero and a
refusing destination spends all of them at once (§12 #30's measurement: 1,980 events lost in
0.02 s; a prototype that kept the backoff but stayed within those rounds still lost 1,980).

`Worker._emit` reads `self.sink` once into a local and runs the engine **to the deadline** when all
of these hold for the batch at its start: `exit_batch` is true; `self._exit_deadline` is not
`None`; and `_sink_arg.package_graph(sink)` is not `None`. It passes the engine a
`ToDeadline` (Data Model) carrying `Worker._exit_room` and the worker's `_exit_wake` event.

A run to the deadline differs from today's in one place: when `(s + 1) × (w + 1)` rounds are spent
and events are still resendable, it does **not** end, and goes on with the next round's wait and
the next round, until a round is declined (FR-002 says when) or nothing is left to send. Every
other rule of `_run` is unchanged: which events are resent, what is counted and when (`When`
judged against the run's actual last round), the settled and resent lines. Lines a round
registers for a resendable event are `LAST` or `SETTLED_LAST` throughout the shipped sinks, so
more rounds write no more lines.

So a destination that comes back before the deadline takes the batch. One that never does ends
with `Delivery.declined`, counted and announced with today's declined wording; `_exit_declining`
is then set and every later exit batch is declined unattempted (SPEC-090 FR-003), so a dead
destination costs the timeout once, not once per batch. A refusal no retry can cure ends the run
at once as today: a shipped sink that is closed, closing or a forked child's refuses `REJECTED`
with its final refusal, which nothing resends.

**`_exit_longest` takes the run's longest round, not its elapsed time, for a run to the deadline.**
Today an engine run is timed whole and counted as one attempt. A run to the deadline includes up
to the whole timeout of waits, so timed whole it would decline every later exit batch after a
destination that recovered late. `Delivery` gains `longest`, the longest `deliver` call of the
run, and `Worker._emit` records `max(_exit_longest, delivery.longest)` for such a run. A run not
to the deadline is still timed whole.

#### Acceptance Criteria:

- [ ] **Recovers.** An `HTTPSink(max_retries=0, opener=double)` under a worker with
      `max_retries=0` (a budget of one round), whose double raises `URLError` from the stop until
      0.5 s after it and then answers `200`, with 50 spans queued and `shutdown(timeout=5)`: every
      event is delivered, `batch_lost == 0`, `failed_batches == 0`, `close()` ran once and the call
      returns in under 2 s. At `11508cdd` the same test finds every exit event in `batch_lost`.
- [ ] **Dead.** The same double refusing for good, `shutdown(timeout=2)`: the call returns in at
      least 1.7 s and at most 2.3 s, `stopped_reason` is `None`, `close()` ran once, every exit
      event is in `batch_lost`, and stderr carries one "retry declined after k emit attempt(s)"
      line with `k` greater than the budget's one round, then at most one "exit batch(es)
      declined unattempted" line.
- [ ] **Once, not per batch.** The dead case with the backlog cut into at least three exit
      batches (`_BACKLOG_BATCH_CAP` patched low) still returns within the bounds above, and every
      batch after the first is declined unattempted.
- [ ] **Lines do not grow with rounds.** The dead case at `timeout=1` and at `timeout=3` writes the
      same number of `log-foundry` stderr lines.
- [ ] **A final refusal ends it.** The sink closed by the test before the exit batch's first
      round: the run makes one round, waits nothing, and `shutdown(timeout=5)` returns in under
      0.5 s.
- [ ] **A late recovery does not decline the rest.** With the double recovering 1.0 s after the
      stop and two exit batches, under `shutdown(timeout=1.8)`, the second exit batch is attempted
      rather than declined unattempted; with `_exit_longest` fed the run's elapsed time instead
      (planted once and reverted) it is declined, and the test goes red.
- [ ] **The reproduction, measured.** On 3.12 and 3.13, two runs each, recorded in the delivery
      doc: `spec104_nats_exit_latch.py reconnect exit 1000 2 10` prints `batch_lost=0` with
      `steady_acked + exit_acked == 2000`; `dead exit 1000 2 10` prints `took` at most 10.3 s with
      every event in `batch_lost` or acked, and the same `lines=` count as `dead exit 1000 2 3`.
- [ ] Serves invariants 2, 3 and 5: every exit event is delivered or counted and announced once,
      the call returns by its deadline, and the sink it drained is closed.

### FR-002: The exit wait is spaced, capped to the room left and idle

#### Description:

**The schedule.** Between rounds of a run to the deadline the engine computes the delay exactly as
today, with no new constant: a usable hint clamped to the sink's `max_retry_after`; else
`cycle_backoff(cycle − 1)` at a cycle boundary; else `_backoff(position − 1)`, where `cycle,
position = divmod(attempts, per_cycle)` simply continues past the budget.

**The cap.** Before each wait the engine asks `room = ToDeadline.room(longest)`, which is
`Worker._exit_room`: `_exit_deadline − time.monotonic() − _JOIN_MARGIN − longest`, read without
the lock as `_retry_declined` reads it. When `room <= 0` the run ends declined without waiting.
Otherwise it waits `min(delay, room)`, and then asks `decline(longest)` as today. So a wait never
carries the next round's start past the instant `_retry_declined` would refuse it, the drain thread
leaves by the deadline less the margin plus at most one round longer than predicted, the join
completes, and the shutdown closes the sink.

**The primitive: a private event, not a stop signal and not a bare sleep.** The worker's `_stop`
is set for the whole exit drain, which is exactly why today's waits are zero, and a sink's own
signal is set too and belongs to the public protocol (FR-004). A bare `time.sleep` would be
bounded and idle, but one thing must cut an exit wait short: **a takeover that replaces the
deadline.** When a `shutdown()` made inside a sink's `emit` wins the stop on the drain thread, the
exit drain runs against that caller's deadline (30 s by default) until another caller takes the
owed join over and records its own (`claim_stop`, SPEC-068 FR-006). A wait sized from the old
deadline would hold the drain thread past a shorter new one, expire the new caller's join and
leave the sink open. So `Worker` owns `_exit_wake`, a `threading.Event` never handed to any sink,
built in `__init__` and again in `_reinit_after_fork`; `claim_stop`'s takeover branch sets it after
recording the new deadline. The engine waits through `_retry.wait(min(delay, room), wake)`; when
the wait returns with the event set, it clears it, asks the room again, and waits what is left of
the delay under the new cap, or declines when none is left. When the new deadline is `None`, the
run stops being one to the deadline: it makes no further wait, and ends when the budget's rounds
are spent (abandoned, with today's wording) or at once if they already are.

No lock is held across the wait, as no lock is held across today's.

#### Acceptance Criteria:

- [ ] **The cap.** On a fake monotonic clock, a run to the deadline whose rounds all return
      `RETRYABLE` at once records each wait it is asked for and each wait it takes: every taken
      wait equals `min(delay, room)`, the delays follow `cycle_backoff`/`_backoff` past the
      budget, and the run ends declined with no wait taken once `room <= 0`.
- [ ] **The hint is capped too.** A round answering `retry_after=30` with 1 s left: the wait taken
      is the room, not 30 s, and `shutdown(timeout=1)` returns in under 1.3 s with `close()` run.
- [ ] **Idle.** The dead case of FR-001 at `timeout=2`, measured with
      `tests/test_worker_exit_budget.py`'s `cpu_window("process")` helper, spends under 0.2 s of
      CPU.
- [ ] **The takeover shortens it.** A sink's `emit` calls `shutdown()` on the drain thread during
      a steady batch, the exit drain then waits on a dead destination, and `shutdown(timeout=1)`
      is called from the test thread during a wait: it returns in under 1.3 s with `stopped_reason`
      `None` and `close()` run once. With the takeover's `_exit_wake.set()` removed (planted once
      and reverted), the join expires and the test goes red.
- [ ] **A takeover with no deadline.** The same with the takeover passing `timeout=None`: the run
      makes no further wait and ends within the budget's rounds, and the call returns.
- [ ] **Never a sink's event.** During a run to the deadline the engine calls no `wait`, `set` or
      `clear` on the sink's `log_foundry_stop_signal` nor on the worker's `_stop` (an `Event`
      subclass recording calls by thread), and both read set at every round.
- [ ] Serves invariants 3, 5 and 12: the wait is bounded by the caller's deadline and idle, the
      join completes so the sink is closed, and a forked child gets its own `_exit_wake`.

### FR-003: The last round of a run with no fixed end

#### Description:

`RunContext.last` tells a round that no further round of its run can follow. Two shipped readers
act on it: `_fifo.send_round` (`SQSSink`, `SNSSink`), which holds a FIFO group's later message
back in every round but the last and sends it after its predecessor in the last; and
`FileSink`'s torn-line rule (`file.py`, `again = … not context.last`), which settles a torn line
`RETRYABLE` before the last round and `UNKNOWN` in it. Today the exit drain's zero waits run every
budget round at once, so the budget's last round is reached and a held message is sent. With
spaced waits a short deadline can decline the run before that round, and a run past the budget has
no fixed last round at all.

In a run to the deadline round `n` is told it is last when either:

1. `n >= (s + 1) × (w + 1)`: every round from the budget's last on repeats today's last round, so a
   FIFO group past its predecessor's `max_retries + 1` sends is best-effort, as *A FIFO message
   group is a trace, not the process* already says, and a torn line is `UNKNOWN`; or
2. the room read just before round `n` (FR-002), less the run's longest round so far, is no more
   than the hint-free delay the schedule would take after round `n`: that is, the round after it
   is predicted to be declined.

A round predicted last that is followed by another, because it ran faster than the longest, is
harmless: the next is predicted last too. A round not predicted last that is followed by a decline,
because it ran slower, leaves a held message counted as held, as a run declined before its last
round does today. Every other run keeps today's rule.

#### Acceptance Criteria:

- [ ] On a fake clock, a run to the deadline records `context.last` per round: `False` for every
      round before the budget's last while the room is ample, `True` from the budget's last on,
      and `True` for the round before the one the deadline declines when the deadline falls inside
      the budget.
- [ ] **A held FIFO message is sent.** A FIFO `SQSSink` over a fake client that answers a group's
      first message `RETRYABLE` every time, at exit under a `shutdown()` deadline that declines the
      run before the budget's last round: the group's second message is sent in the round
      predicted last, and no "held behind an earlier message of its FIFO group" line is written.
      With rule 2 removed (planted once and reverted) the line is written and the test goes red.
- [ ] Every test in `tests/test_sinks_sqs_fifo.py` and the `FileSink` torn-line tests passes
      unchanged.
- [ ] Serves invariant 2: a held message is sent or counted once, and a torn line is settled
      once.

### FR-004: What stays as it is

#### Description:

**Q17's scope, as fences.** Only the run FR-001 names is changed. Every route in *Out of Scope*
keeps today's exit: the same rounds and the same zero waits.

**No deadline.** A `shutdown(timeout=None)`, or a timeout that waits as `None` does (`inf`, or
above `threading.TIMEOUT_MAX`), has no deadline to retry until, and an unbounded retry would hold
the process for good on a dead destination. So it keeps today's budget and zero waits. Decided
here; the spec reviewer may challenge it.

**The stop-signal census, at `11508cdd`.** A run to the deadline would become a loop the library
caused if a shipped `deliver` answered `RETRYABLE` *because its own stop signal is set* rather
than because the destination refused: every shutdown would then wait out its whole timeout against
a healthy destination. The sweep over `src/log_foundry/sinks/` for `log_foundry_stop_signal`,
`stop_signal_of`, `_retry.wait`, `pause_on` and `.is_set()` finds these readers inside a round:

- `kafka.py` `KafkaSink._await_reports`: once the signal is set and the first 0.05 s slice has
  passed, the report wait ends; a message with no report is `ACCEPTED` when the queue read empty,
  otherwise `UNKNOWN`.
- `pubsub.py` `GooglePubSubSink._await_round`: the same shape; an unresolved future is `UNKNOWN`.
- `http.py` `HTTPSink._send`: its own nested engine run waits on the sink's signal. It is not on
  the chunk path `deliver` takes; `SentrySink`, which uses it, offers no `deliver`.
- `_retry.pause_on`, called by the two above, returns `None` for a set signal so their pauses are
  waited in full rather than spun.

Every other reference is a constructor's attribute, a wrapper's forwarding setter
(`FilteringSink`, `TransformSink`, `LogstashSink`, `MultiSink`, `SentrySink`, `_FactorySink`) or
the engine's own `stop_signal_of`. `_socket`'s acknowledgement wait and every `NATSSink` wait read
no signal. **No shipped `deliver` answers `RETRYABLE` because its signal is set**: the two readers
answer `UNKNOWN`, which a run resends only for a sink declaring `log_foundry_idempotent`, which no
shipped sink does (*No shipped sink declares itself idempotent*). The plan re-runs the census on
its base commit.

#### Acceptance Criteria:

- [ ] **The 1.x loop.** A dead sink offering no `deliver`, a `MultiSink` over two dead
      `HTTPSink`s, and a dead `HTTPSink` built by `configure(sink_factory=…)`, each at exit under
      `shutdown(timeout=5)`: the attempts match `11508cdd`'s count and the call returns in under
      0.5 s.
- [ ] **Not the package's own.** A dead caller's sink class offering `deliver`, a subclass of
      `HTTPSink`, and a caller's wrapper offering `deliver` around a dead `HTTPSink`, each at exit
      under `shutdown(timeout=5)`: `(s + 1) × (w + 1)` rounds, no wait, under 0.5 s.
- [ ] **The package's own wrappers are its own.** A dead `HTTPSink` under `FilteringSink` and under
      `TransformSink` retries to the deadline as FR-001's dead case does.
- [ ] **No deadline.** FR-001's dead case under `shutdown(timeout=None)`: the budget's rounds, no
      wait, under 0.5 s.
- [ ] **Unchanged elsewhere.** `emit_via_deliver`, the orphan path and a steady-drain batch in
      flight at the stop make the rounds and waits they make at `11508cdd`, each against a dead
      `HTTPSink`.
- [ ] **The signal is still set.** At the first round of every exit batch, the sink's
      `log_foundry_stop_signal` reads set.
- [ ] **No loop of the library's own.** A `KafkaSink` whose fake producer never reports and a
      `GooglePubSubSink` whose fake futures never resolve, each at exit under
      `shutdown(timeout=5)`: one round, its messages settled `UNKNOWN` and counted, and the call
      returns in under 1 s.
- [ ] The delivery doc carries the census re-run on the build's base commit.
- [ ] Serves invariants 3 and 6: no route outside FR-001's waits longer than today, and the twin
      paths keep their promises, with the difference FR-006 records on invariant 6.

### FR-005: What can overlap an exit run in its wait

#### Description:

An exit drain that used to last milliseconds can now last the whole timeout. Each call that can
land inside it:

- **`configure(sink=…)`.** The shutdown moved the retirement count in the section that claimed the
  stop, and `retarget` refuses a retired worker, so the swap cannot reassign the exit run's sink
  (*The exit drain declines a retry…*: "During a `shutdown()`'s exit drain no `retarget` can
  reassign at all"). The call returns within its own swap budget and the run goes on.
- **A caller's own `close()` of the sink.** The sink refuses its next round `REJECTED` with its
  final refusal, so the run ends at that round, after the wait in progress.
- **`flush()`.** Its worker half returns `"retired"` at once (`Worker._flush_marked` reads the
  moved count first). It then asks each owed sink's own `flush` under that sink's mark
  (`_flush_live_sink`, SPEC-116 FR-001), concurrently with the drain thread's run, which the
  sink contract already allows (*A sink tolerates concurrent callers*); a shipped engine sink with
  no `flush` of its own, `HTTPSink` among them, is not called. A `flush()` whose marker raced the
  shutdown into the final bound is answered after the batch ahead of it, which may now be after
  its own timeout, so it returns `"timed-out"` within that timeout.
- **A second `shutdown()`, a signal handler's, or the `atexit` drain's after an explicit one.** It
  loses the claim and waits on `_drain_settled` within its own budget, as today; the first
  caller's deadline stands. A takeover is FR-002's case.
- **The close-only `atexit` handler.** It cannot overlap: `atexit` runs handlers one after another
  on one thread, and it runs after the drain handler (SPEC-112 FR-002).
- **A fork.** A child forked from another thread during the wait is a retired child with no drain
  thread (`_reinit_after_fork(resume=False)`), with its own `_exit_wake`; nothing in it waits.

#### Acceptance Criteria:

- [ ] **`configure()`.** During a wait of FR-001's dead case, `configure(sink=MemorySink())`
      returns within `DEFAULT_SWAP_TIMEOUT` plus 1 s, the `MemorySink` receives no exit event, and the
      shutdown still ends within FR-001's bounds with the `HTTPSink` closed.
- [ ] **A caller's `close()`.** During a wait, the test closes the `HTTPSink`: the run makes at
      most one more round, and `shutdown(timeout=5)` returns in under 1.5 s with every remaining
      exit event counted and announced.
- [ ] **`flush()`.** During a wait, `flush(timeout=1)` returns falsy with `reason == "retired"` in
      under 0.2 s, and the shutdown still ends within FR-001's bounds with the `HTTPSink` closed
      once.
- [ ] **A second `shutdown()`.** During a wait of FR-001's recovering case lengthened to recover
      at 2 s under `shutdown(timeout=5)`, a second `shutdown(timeout=0.3)` from another thread
      returns in under 0.6 s, and the first still delivers every event.
- [ ] **A signal handler.** A `SIGTERM` handler calling `shutdown(timeout=0.3)` raised while the
      main thread joins FR-001's dead case under `shutdown(timeout=2)` returns, and the main call
      ends within FR-001's bounds; run in a fresh interpreter under a watchdog, as
      `tests/test_signal_handler_calls.py` runs its rows.
- [ ] **A fork.** A child forked during a wait calls `shutdown(timeout=1)` and exits within 2 s
      (bounded and ending in `os._exit`); the parent's run then delivers on recovery as FR-001's
      recovering case does.
- [ ] **No lock held.** While the drain thread is in an exit wait, `_lifecycle._state._lock`,
      `Worker._lock` and the queue's mutex are each acquired by another thread with
      `acquire(timeout=0.1)`.
- [ ] Serves invariants 3, 5 and 12: each overlapping call returns within its own budget, the sink
      the exit drained is closed once, and a forked child neither hangs nor waits.

### FR-006: The record says what FR-001 to FR-005 made true

#### Description:

§12 #30 leaves *Open* as SPEC-117's items did: struck to a one-line pointer ending "→ **closed by
SPEC-120**", with its full text and a dated closing paragraph under *Resolved*. Rulings Q5 and Q17
are carried into the register, dated. **The known sites, found by sweep at `11508cdd`** (the
triage page's §2 names a starting point, not a census; the plan re-runs this sweep):

- `docs/decisions/sink-lifecycle/a-sinks-wait-is-bounded-interruptible-and-never-taken-on-a-destinations-word.md`:
  rewritten in part, since Q5 reverses "never taken on a destination's word" at exit for the
  package's own engine sinks; the fence and entry gain the exit wait on `_exit_wake`, capped to the
  room, and the stated cost.
- `docs/decisions/sink-lifecycle/a-shutdown-shortens-a-wait-it-must-never-skip-work.md`: on the
  exit drain a shutdown no longer shortens the engine's wait for such a run; it bounds it.
- `docs/decisions/sink-lifecycle/the-exit-drain-declines-only-a-retry-predicted-to-end-past-the-shutdown-deadline.md`:
  the decline is the only end of a run to the deadline, the wait's cap, `_exit_longest` from the
  longest round, the takeover's wake, and the late-recovery overrun beside its existing limits;
  its "What stays out" gains the 1.x loop and the routes FR-004 fences.
- `docs/decisions/sink-delivery/a-sink-round-resends-only-what-failed-and-an-sqs-fifo-group-keeps-its-order.md`:
  "within 1.x's total budget" and "in the run's last round holds nothing" (FR-003's meaning).
- `docs/decisions/sink-delivery/a-sink-may-report-per-event-deliver-returns-a-verdict-and-one-engine-resends-only-what-may-land.md`:
  "the 1.x total of attempts" and "every wait cut short by the stop event".
- `docs/invariants.md`: invariant 3's sentences that a shutdown cuts a backoff short and that the
  engine's waits are on the worker's `_stop`; invariant 6 gains a recorded difference: at exit the
  package's own engine sinks retry to the deadline while the 1.x loop and a caller's sink keep the
  1.x budget.
- `docs/architecture.md`: §12 #30; the delivery-engine paragraph ("within the 1.x total of attempts
  … every wait cut short by the stop event"); the stop-signal paragraph's "The worker's own retry
  and its drain loop wait on the worker's stop event"; and a new §12 item for the late-recovery
  overrun, beside #26.
- `README.md`: the shutdown paragraph ("If a batch is predicted to end after the `shutdown()`
  deadline…"), which states the cost: a destination that refuses every send holds `shutdown()`
  for its whole `timeout`, and the interpreter's exit for 30 s, and in AWS Lambda a handler or
  extension that calls `shutdown(timeout)` pays that timeout (a frozen container never runs
  `atexit`, and `flush()` is unchanged); which sinks it applies to and which keep the 1.x exit;
  the sentence that the Redis, RabbitMQ and Event Hubs sinks' backoff is "cut short by a
  shutdown"; and *Reporting per event: `deliver`*'s "Retries keep the 1.x numbers", which gains
  that this holds for a sink of yours at exit too.
- `src/log_foundry/__init__.py`: `shutdown()`'s `timeout` argument states the cost.
- `src/log_foundry/sinks/_engine.py`: `_run`'s budget paragraph, `run_delivery`, `_wait`,
  `RunContext.last` and `Delivery`; `src/log_foundry/sinks/_fifo.py` `send_round`'s last-round
  paragraph; `src/log_foundry/sinks/sqs.py`'s last-round sentence; and
  `src/log_foundry/worker.py`: `_emit`, `_retry_declined`, `_JOIN_MARGIN`, `claim_stop` and
  `_reinit_after_fork`.
- `docs/component-inventory.md`: the engine's and `Worker`'s rows where they name the budget or
  the waits.
- `docs/audits/2026-11-30-section-12-triage.md`: row 30 and §3's row E say "landed by SPEC-120".
- `docs/release-notes/v1.3.2.md`: a behaviour change of `1.x` a caller can see, named with its
  cost.

No test or docstring names item #30 (`git grep -n -E "#30\b"` over `tests/` and `src/` at
`11508cdd` finds none), so no pin moves.

#### Acceptance Criteria:

- [ ] §12 *Open* carries #30's headline only struck, ending "→ **closed by SPEC-120**; struck and
      moved under *Resolved*", and *Resolved* carries its text with a dated paragraph naming
      FR-001 and FR-002; *Open* carries the late-recovery overrun as a new item naming SPEC-120
      and the promise of the invariants page it touches.
- [ ] Each decision file listed carries, at the top of its History, an entry dated on the build
      day naming SPEC-120 and ruling Q5 or Q17, and its fence no longer states a budget or a
      cut-short wait that FR-001 or FR-002 made false for the package's own engine sinks at exit.
- [ ] `git grep -n -e "1.x's total budget" -e "1.x total of attempts" -e "every wait cut short"`
      over `docs/decisions/`, `docs/architecture.md`, `docs/invariants.md` and `README.md` finds
      only struck text, History entries, or sentences qualified to the routes FR-004 fences.
- [ ] The README states the cost in a sentence naming `shutdown()`'s timeout, the 30 s exit and
      Lambda, and lists the sinks that keep the 1.x exit (`MultiSink`, `sink_factory=`, a sink of
      yours).
- [ ] The release notes name the change and its cost; the triage page's row 30 and row E say
      "landed by SPEC-120".
- [ ] `sh scripts/docs-lint.sh`, `sh scripts/spec-lint.sh` and `poetry run python
      scripts/docstring-lint.py` pass, and `sh scripts/gen-index.sh` leaves the tree clean.
- [ ] Serves no invariant: it is prose, register and hygiene, judged by the completion ritual's
      rules; the behaviour it describes is FR-001 to FR-005's.

---

## Data Model

```python
# src/log_foundry/sinks/_engine.py
@dataclass(frozen=True, kw_only=True)
class ToDeadline:
    """What a run to the deadline needs from its caller (FR-001, FR-002)."""
    room: Callable[[float], float | None]
        # seconds before the decline predicate would refuse a round of the given length;
        # None when the deadline has been replaced by none (FR-002)
    wake: threading.Event
        # the caller's private event, set when the deadline is replaced; never a sink's

@dataclass(frozen=True, kw_only=True)
class Delivery:
    ...                       # unchanged fields
    longest: float = 0.0      # FR-001: the longest deliver call of the run, in seconds

# src/log_foundry/worker.py
class Worker:
    _exit_wake: threading.Event   # FR-002: built in __init__ and _reinit_after_fork;
                                  #   set by claim_stop's takeover branch only
    def _exit_room(self, longest: float) -> float | None: ...
        # _exit_deadline - time.monotonic() - _JOIN_MARGIN - longest, or None with no deadline
```

## API / Interface Contract

No public name, signature, type or field changes. The internal contracts:

```python
# src/log_foundry/sinks/_engine.py
def run_delivery(
    sink: object,
    batch: list[dict[str, object]],
    *,
    worker_retries: int | None,
    stop: threading.Event | None,
    decline: Callable[[float], bool] | None = None,
    to_deadline: ToDeadline | None = None,     # FR-001: only Worker._emit passes one
) -> Delivery | None: ...

# src/log_foundry/worker.py, inside Worker._emit
sink = self.sink
to_deadline = (
    _engine.ToDeadline(room=self._exit_room, wake=self._exit_wake)
    if exit_batch and self._exit_deadline is not None and package_graph(sink) is not None
    else None
)
delivery = _engine.run_delivery(
    sink, batch, worker_retries=self.max_retries, stop=self._stop,
    decline=self._retry_declined, to_deadline=to_deadline,
)
```

## File & Folder Structure

```
src/log_foundry/
├── __init__.py              # shutdown() docstring (FR-006)
├── worker.py                # _emit, _exit_room, _exit_wake, claim_stop, _reinit_after_fork
└── sinks/
    ├── _engine.py           # ToDeadline, Delivery.longest, _run, run_delivery, RunContext.last
    ├── _fifo.py             # docstring (FR-003)
    └── sqs.py               # docstring (FR-003)
tests/
└── test_exit_to_deadline.py # new: FR-001 to FR-005
docs/                        # FR-006's sites
```

## Implementation Phases

### Phase 1: The engine's run to the deadline (FR-001, FR-002, FR-003)

- `ToDeadline`, `Delivery.longest`, and `_run`'s extension, capped wait, wake handling and
  last-round rule, with the fake-clock engine tests.

### Phase 2: The worker (FR-001, FR-002)

- `Worker._exit_room`, `_exit_wake` (`__init__`, `_reinit_after_fork`, `claim_stop`'s takeover),
  `_emit`'s eligibility and `_exit_longest` from `Delivery.longest`; the worker-level tests of
  FR-001 and FR-002.
- Sweep `tests/` for a shutdown, `retire_process` or exit over a shipped engine sink against a
  refusing transport under a long or default timeout: each now waits out that timeout. Give each
  a short timeout or assert the new wait, and confirm no xdist worker's `atexit` drain is left a
  dead shipped sink.

### Phase 3: Fences and overlaps (FR-004, FR-005)

- The census re-run, and the fence and overlap tests.
- The reproduction measured on 3.12 and 3.13 (FR-001's measured criterion).

### Phase 4: The record (FR-006)

- The sweep re-run, every site above, §12, the triage page and the release notes, through the
  completion ritual.
