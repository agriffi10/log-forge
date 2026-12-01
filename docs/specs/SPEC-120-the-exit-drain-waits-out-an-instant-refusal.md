---
type: Spec
id: SPEC-120
title: "The Exit Drain Waits Out an Instant Refusal"
description: "Closes architecture.md §12's item where a destination that refuses at once during the stop loses the whole exit backlog in milliseconds: once the 1.x retry budget is spent, the exit drain keeps retrying a shipped sink configured bare through the delivery engine, with spaced waits, until the shutdown() deadline, so a destination back inside the caller's budget takes the backlog, at the cost, stated to callers, that a dead destination now holds shutdown() and the exit for their whole timeout."
spec_status: Completed
depends_on: [SPEC-062, SPEC-068, SPEC-072, SPEC-074, SPEC-090, SPEC-098, SPEC-105, SPEC-112, SPEC-116, SPEC-117]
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
gave. This spec keeps today's retries exactly as they are and adds more after them: once they are
spent, the exit drain keeps retrying such a destination, with spaced waits, until the `shutdown()`
deadline, so a destination that comes back in time takes the backlog. It is Andrew's ruling Q5 of
2026-11-30, limited by his ruling Q17 to the library's own delivery engine and its own sinks, and
by his ruling of 2026-12-01 to a shipped sink configured bare. The cost, which Andrew heard and
accepted, is that a destination that is dead rather than recovering now holds `shutdown()`, and
the exit, for the whole of their timeout: 30 s by default. It is "Spec E — the exit drain waits
out an instant refusal" of `docs/audits/2026-11-30-section-12-triage.md` §3, closing §12's *A
destination that refuses at once during the stop loses the whole exit backlog in milliseconds,
even when it would be back long before the deadline* (row #30).

## Scope

### In Scope

- FR-001: an exit batch whose sink is a shipped engine sink configured bare (its graph entirely
  the package's own, reached through `deliver`), run under a `shutdown()` deadline, makes its
  `(s + 1) × (w + 1)` budget rounds exactly as today and then goes on past the budget until the
  worker's decline predicate refuses a round.
- FR-002: the rounds past the budget: the engine's backoff schedule continued, waited on a private
  event of the worker's, each wait capped so the join still ends by the deadline, and each round
  its run's last.
- FR-003: what stays as it is, as fences with tests: Q17's scope, Andrew's ruling of 2026-12-01,
  the stop-signal protocol and its census, and a `shutdown()` with no deadline.
- FR-004: every call that can now overlap an exit run lasting up to the whole timeout, with its
  behaviour and its test.
- FR-005: the register, the invariants page, the README's statement of the cost and of who pays
  it, docstrings, the release notes and §12.

**Andrew's ruling of 2026-12-01, "Keep the split".** Only a shipped engine sink configured bare
gets the exit retry. A sink built by `configure(sink_factory=…)` or placed under `MultiSink` keeps
the 1.x exit, and the README names both shapes. The parity gap between those shapes and the bare
sink is a new §12 *Open* item for a later spec (FR-005). The README's simplest recommendation
under gunicorn, uWSGI and Celery is `sink_factory=`, so every deployment that follows it keeps the
1.x exit; one that configures the sink bare from gunicorn's `post_fork` hook, the README's
alternative, gets the retry.

### Out of Scope

- **The budget's rounds.** The first `(s + 1) × (w + 1)` rounds of every exit run keep their zero
  waits on the worker's set `_stop`, their decline and their `RunContext.last`, so no input that
  is delivered today within the budget is delivered differently.
- **The 1.x `emit` loop** (`Worker._emit`'s loop for a sink that offers no `deliver`). Its retry,
  its `self._stop.wait` backoff and its budget are untouched (Q17). Every sink the worker reaches
  through it keeps today's exit: `MultiSink` (it offers no `deliver`), a sink built by
  `configure(sink_factory=…)` (`_FactorySink` offers no `deliver`), and the shipped sinks with no
  `deliver` (`SQLiteSink`, `SentrySink`, `MemorySink`, `CallbackSink`, `LoggingSink`,
  `NullSink`). Nothing in `_FactorySink` or `_lifecycle.py` changes (the ruling of 2026-12-01).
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
- **`KafkaSink` and `GooglePubSubSink` gain no wait from a down broker.** Their report wait ends
  at the set signal, so a batch a down broker leaves unconfirmed settles `UNKNOWN` in one round,
  which nothing resends (FR-003's census). A full local queue is not out of scope: librdkafka's
  `BufferError` and Pub/Sub's `FlowControlLimitError` answer `RETRYABLE` (SPEC-113, ruling Q6), so
  an exit batch refused by one is retried until the deadline like any refusal.
- **A per-round bound on a round that runs longer than predicted.** The decline predicate assumes
  the next round is no longer than the run's longest so far. A destination that comes back near
  the deadline after instant refusals can make a first good round longer than that, which can run
  past the deadline by that one round, expire the join and leave the sink open. That is invariant
  3's "plus the sink's one in-flight call" and the family of §12 row #26 (*The exit drain's
  prediction can outrun the deadline*, a RECORD row Spec R moves to §13). This spec builds no
  guard for it and FR-005 records the case beside #26.
- **A wait for anything a sink holds.** No exit wait is interrupted by a sink's `close()` or by
  any sink event; a caller's own `close()` during a wait is seen at the next round, by a sink
  whose closed `deliver` refuses (FR-004).
- **No public knob, signature, field or result changes** (no retry budget on `configure()` or
  `shutdown()`, for the reason *The exit drain declines a retry, or a later batch…* rejects one).

---

## Functional Requirements

### FR-001: Past the budget, an exit run of a bare shipped engine sink retries until the deadline

#### Description:

Today `Worker._emit` calls `_engine.run_delivery(self.sink, batch, worker_retries=self.max_retries,
stop=self._stop, decline=self._retry_declined)`, and the engine stops after
`(s + 1) × (w + 1)` rounds. On the exit drain `self._stop` is set, so every wait is zero and a
refusing destination spends all of them at once (§12 #30's measurement: 1,980 events lost in
0.02 s; a prototype that kept the backoff but stayed within those rounds still lost 1,980).

`Worker._emit` reads `self.sink` once into a local and runs the engine **to the deadline** when all
of these hold for the batch at its start: `exit_batch` is true; `self._exit_deadline` is not
`None`; and `_sink_arg.package_graph(sink)` is not `None`. It passes the engine a `ToDeadline`
(Data Model) carrying `Worker._exit_room` and the worker's `_exit_wake` event.

**The budget's rounds are today's.** A run to the deadline makes its first `(s + 1) × (w + 1)`
rounds exactly as now: zero waits on the set `_stop`, `decline(longest)` asked before each later
round, and `RunContext.last` true at the budget's last round. **Only then does it differ**: where
today's run ends with events still resendable, it goes on with FR-002's wait and another round,
until a round is declined or nothing is left to send. Every other rule of `_run` is unchanged:
which events are resent, what is counted and when (`When` judged against the run's actual last
round), the settled and resent lines. Lines a round registers for a resendable event are `LAST` or
`SETTLED_LAST` throughout the shipped sinks, so more rounds write no more lines.

So a destination that comes back before the deadline takes the batch. One that never does ends
with `Delivery.declined`, counted and announced with today's declined wording; `_exit_declining`
is then set and every later exit batch is declined unattempted (SPEC-090 FR-003), so a dead
destination costs the timeout once, not once per batch. A refusal no retry can cure ends the run
at once as today: a shipped sink whose closed `deliver` raises a final refusal
(`sinks/_refusal.final_refusal`) refuses `REJECTED`, which nothing resends. A TCP `SyslogSink`
does (measured at `9f212b92`: closed, one round, `rejected=1`). `HTTPSink` does not: its `close()`
does nothing, since `urllib` opens a connection per request, so a closed `HTTPSink` still
answers `RETRYABLE` (measured the same way: `unresolved=1`) and its run goes on to the deadline as
a dead destination's does.

**What the worker measures from a run that went past its budget** (`Delivery.past_budget > 0`).
Two of the exit drain's measurements read the batch's time, and that time now includes waits that
are not the sink's work:

- `_exit_longest`, the estimate of a later batch's first round, takes `elapsed −
  Delivery.waited` (the run's time less its past-budget waits) instead of `elapsed`, for every
  exit run; `waited` is zero for a run that took no past-budget wait, and is subtracted too for a
  run declined after a wait and before the round it waited for (`past_budget == 0`). Timed whole,
  a run that recovered late would decline every later exit batch; less the waits it is still at
  least what today's whole-run timing of the same rounds reads, so it stays conservative.
- `_exit_rate` and the size target: such a batch is treated as a **failed** exit batch is
  (`_emit_pending`'s `exit_batch and failed` branch): its rate is not recorded and its target is
  kept, then `_fit_exit_target` lowers the target to the time left. Its `size / elapsed` would
  describe the outage, not the sink, and the delivering round alone may have carried only the
  remainder earlier rounds left, so neither measures the sink's rate; the next delivered exit
  batch within its budget records a true one. `Worker._emit` reports this to `_emit_pending`
  through a per-batch flag, `_exit_past_budget`, written only on the drain thread.

A run that stays within its budget is measured as today.

#### Acceptance Criteria:

- [ ] **The budget is today's.** An `SQSSink` over a fake client whose one entry is `RETRYABLE`
      for three rounds and then accepted, at exit under `shutdown(timeout=0.4)`: the entry is
      delivered in round 4, the four rounds' timestamps (recorded by the fake client) lie within
      0.35 s of each other, and `batch_lost == 0`, as at `11508cdd`. The defect this guards, the
      budget's rounds waiting `SQSSink`'s backoff, spreads them by 0.1 + 0.2 + 0.4 = 0.7 s; the
      bound is half of that, so preemption on a loaded runner cannot reach it.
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
- [ ] **A final refusal ends it.** A TCP `SyslogSink` against a refused local port, closed by the
      test before the exit batch's first round: the run makes one round, waits nothing, and
      `shutdown(timeout=5)` returns in under 0.5 s.
- [ ] **A late recovery does not decline the rest.** With the double recovering 1.0 s after the
      stop and two exit batches, under `shutdown(timeout=1.8)`, the second exit batch is attempted
      rather than declined unattempted; with `_exit_longest` fed `elapsed` instead (planted once
      and reverted) it is declined, and the test goes red.
- [ ] **No rate from an outage.** After that late recovery, `_exit_rate` is what it was before the
      batch and the target is no higher than it was; with the batch measured as a delivered one
      (planted once and reverted) `_exit_rate` reads that batch's `size / elapsed`, and the test
      goes red.
- [ ] **The reproduction, measured.** On 3.12 and 3.13, two runs each, recorded in the delivery
      doc: `spec104_nats_exit_latch.py reconnect exit 1000 2 10` prints `batch_lost=0` with
      `steady_acked + exit_acked == 2000`; `dead exit 1000 2 10` prints `took` at most 10.3 s with
      every event in `batch_lost` or acked, and the same `lines=` count as `dead exit 1000 2 3`.
- [ ] Serves invariants 2, 3 and 5: every exit event is delivered or counted and announced once,
      the call returns by its deadline, and the sink it drained is closed.

### FR-002: The rounds past the budget wait, capped to the room left, and each is the last

#### Description:

**The schedule.** Before each round past the budget the engine computes the delay as it does for
any round, with no new constant: a usable hint clamped to the sink's `max_retry_after`; else
`cycle_backoff(cycle − 1)` at a cycle boundary; else `_backoff(position − 1)`, where `cycle,
position = divmod(attempts, per_cycle)` simply continues past the budget.

**The cap.** Before each such wait the engine asks `room = ToDeadline.room(longest)`, which is
`Worker._exit_room`: `_exit_deadline − time.monotonic() − _JOIN_MARGIN − longest`, read without
the lock as `_retry_declined` reads it. When `room <= 0` the run ends declined without waiting.
Otherwise it waits `min(delay, room)`, and then asks `decline(longest)` as for every round. So a
wait never carries the next round's start past the instant `_retry_declined` would refuse it, the
drain thread leaves by the deadline less the margin plus at most one round longer than predicted,
the join completes, and the shutdown closes the sink.

**The primitive: a private event, not a stop signal and not a bare sleep.** The worker's `_stop`
is set for the whole exit drain, which is exactly why the budget's waits are zero, and a sink's
own signal is set too and belongs to the public protocol (FR-003). A bare `time.sleep` would be
bounded and idle, but one thing must cut a past-budget wait short: **a takeover that replaces the
deadline.** When a `shutdown()` made on the drain thread, from inside a sink's round, wins the
stop, the exit drain runs against that caller's deadline (30 s by default) until another caller
takes the owed join over and records its own (`claim_stop`, SPEC-068 FR-006). A wait sized from
the old deadline would hold the drain thread past a shorter new one, expire the new caller's join
and leave the sink open. So `Worker` owns `_exit_wake`, a `threading.Event` never handed to any
sink, built in `__init__` and again in `_reinit_after_fork`; `claim_stop`'s takeover branch sets it
after recording the new deadline. The engine waits through `_retry.wait(min(delay, room), wake)`;
when the wait returns with the event set, it **clears it**, asks the room again, and waits what is
left of the delay under the new cap, or declines when none is left. Without the clear, every later
wait would return at once and the drain thread would spin to the deadline. When the new deadline
is `None`, the run makes no further round and ends abandoned, with today's wording.

No lock is held across the wait, as no lock is held across the budget's.

**Each round past the budget is its run's last.** `RunContext.last` is true for every round from
the budget's last on, because each could be the last and none is promised a successor. So each
behaves as today's last round: a FIFO group (`_fifo.send_round`) holds nothing, sending a held
message after its predecessor in the same round, which past the predecessor's `max_retries + 1`
sends is the best-effort order *A FIFO message group is a trace, not the process* already
records; and `FileSink`'s torn line settles `UNKNOWN`. The budget's own rounds read `last` as
today.

#### Acceptance Criteria:

- [ ] **The cap.** On a fake monotonic clock, a run to the deadline whose rounds all return
      `RETRYABLE` at once records each wait it is asked for and each wait it takes: none before
      the budget's last round; past it, every taken wait equals `min(delay, room)`, the delays
      follow `cycle_backoff`/`_backoff`, and the run ends declined with no wait taken once
      `room <= 0`.
- [ ] **`last`.** The same run records `context.last` per round: `False` before the budget's last
      round, `True` from it on.
- [ ] **The hint is capped too.** A past-budget round answering `retry_after=30` with 1 s left: the
      wait taken is the room, not 30 s, and `shutdown(timeout=1)` returns in under 1.3 s with
      `close()` run. Uncapped, the 30 s wait outlives the 1 s deadline, so the join expires and
      `close()` is not run, which is the assertion that discriminates: the call itself still
      returns by its timeout.
- [ ] **Idle.** The dead case of FR-001 at `timeout=2`, measured with `cpu_window("process")`
      (`tests/conftest.py`), spends under 0.2 s of CPU.
- [ ] **The takeover shortens it, and the clear keeps it idle.** The opener double of FR-001 calls
      `log_foundry.shutdown()` from inside an `HTTPSink` round of a steady batch (the drain thread,
      so the join is owed), then refuses for good with a `503` carrying `Retry-After: 10`, so the
      exit batch's first past-budget wait is 10 s (under `max_retry_after`'s 30 s and the 30 s
      deadline's room); inside that wait `shutdown(timeout=1)` is called from the test thread. It
      returns in under 1.3 s with `stopped_reason` `None` and `close()` run once, and the process
      spends under 0.2 s of CPU across that call (`cpu_window`); the CPU bound is the assertion
      that keeps the wait idle. As a sanity check only, the exit run makes at most 30 rounds past
      its budget. With the takeover's `_exit_wake.set()` removed (planted once and reverted) the
      10 s wait runs on past the 1 s deadline, the join expires, `close()` is not run, and the
      test goes red on that; a refusal with no hint would not do it, since every wait past a
      zero-retry budget is a `cycle_backoff` of at most 0.5 s and ends inside the deadline
      anyway. With the engine's `wake.clear()` removed (planted once and reverted) the CPU
      bound fails and the test goes red; the round count need not, since a wait left with its
      event set spins until its delay's end and the rounds keep about their pace.
- [ ] **A takeover with no deadline.** The same with the takeover passing `timeout=None`: the run
      makes no further round past its wake and ends abandoned, and the call returns. With
      `Worker._exit_room`'s `None` answer replaced by a large room (planted once and reverted) the
      run makes a round past its wake and the test goes red. This is the deadline-`None` guard's
      killable site: removing `_emit`'s `self._exit_deadline is not None` check alone is an
      equivalent mutant, because `_exit_room` then answers `None` at the first past-budget wait
      and the run ends abandoned with today's rounds and wording.
- [ ] **Never a sink's event.** During the rounds past the budget the engine calls no `wait`,
      `set` or `clear` on the sink's `log_foundry_stop_signal` nor on the worker's `_stop` (an
      `Event` subclass recording calls by thread), and both read set at every round.
- [ ] Every test in `tests/test_sinks_sqs_fifo.py` and the `FileSink` torn-line tests passes
      unchanged.
- [ ] Serves invariants 2, 3, 5 and 12: a held message or a torn line is settled once, the wait is
      bounded by the caller's deadline and idle, the join completes so the sink is closed, and a
      forked child gets its own `_exit_wake`.

### FR-003: What stays as it is

#### Description:

**Q17's scope and the ruling of 2026-12-01, as fences.** Only the run FR-001 names is changed.
Every route in *Out of Scope* keeps today's exit: the same rounds and the same zero waits.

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
- `_retry.pause_on`, called by the first two, returns `None` for a set signal so their pauses are
  waited in full rather than spun.

Every other reference is a constructor's attribute, a wrapper's forwarding setter
(`FilteringSink`, `TransformSink`, `LogstashSink`, `MultiSink`, `SentrySink`, `_FactorySink`) or
the engine's own `stop_signal_of`. `_socket`'s acknowledgement wait and every `NATSSink` wait read
no signal. **No shipped `deliver` answers `RETRYABLE` because its signal is set**: the two readers
answer `UNKNOWN`, which a run resends only for a sink declaring `log_foundry_idempotent`, which no
shipped sink does (*No shipped sink declares itself idempotent*). So a down broker's unconfirmed
batch gains no wait in `KafkaSink` or `GooglePubSubSink`; their full local queue, which answers
`RETRYABLE`, is retried until the deadline as every refusal is. The plan re-runs the census on its base commit.

#### Acceptance Criteria:

- [ ] **The 1.x loop, and the ruling's two shapes.** A dead sink offering no `deliver`, a
      `MultiSink` over two dead `HTTPSink`s, and a dead `HTTPSink` built by
      `configure(sink_factory=…)`, each at exit under `shutdown(timeout=5)`: the attempts match
      `11508cdd`'s count and the call returns in under 0.5 s.
- [ ] **Not the package's own.** A dead caller's sink class offering `deliver`, a subclass of
      `HTTPSink`, and a caller's wrapper offering `deliver` around a dead `HTTPSink`, each at exit
      under `shutdown(timeout=5)`: `(s + 1) × (w + 1)` rounds, no wait, under 0.5 s.
- [ ] **The package's own wrappers are its own.** A dead `HTTPSink` under `FilteringSink` and under
      `TransformSink` retries to the deadline as FR-001's dead case does.
- [ ] **No deadline.** FR-001's dead case under `shutdown(timeout=None)`: the budget's rounds, no
      wait, under 0.5 s. Its mutation is FR-002's *takeover with no deadline* (`_exit_room`'s
      `None` branch); this test reddens only with that mutant and the eligibility's deadline
      check removed together.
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
      paths keep their promises, with the difference FR-005 records on invariant 6.

### FR-004: What can overlap an exit run in its wait

#### Description:

An exit drain that used to last milliseconds can now last the whole timeout. Each call that can
land inside a past-budget wait:

- **`configure(sink=…)`.** The shutdown moved the retirement count in the section that claimed the
  stop, and `retarget` refuses a retired worker, so the swap cannot reassign the exit run's sink
  (*The exit drain declines a retry…*: "During a `shutdown()`'s exit drain no `retarget` can
  reassign at all"). The call returns within its own swap budget and the run goes on.
- **A caller's own `close()` of the sink.** A sink whose closed `deliver` raises a final refusal (a
  TCP `SyslogSink`, FR-001) refuses its next round `REJECTED`, so the run ends at that round,
  after the wait in progress. A caller's `close()` of an `HTTPSink` does nothing (FR-001), so its
  run goes on to the deadline as the dead case's does.
- **A log outside a span, on another thread.** It is an orphan-path delivery, inline on that
  thread, to the same sink at the same time as the exit run, which the sink contract already
  allows (*A sink tolerates concurrent callers*). Its run is the orphan path's own: its budget,
  its waits on the sink's set signal, so zero, and no `ToDeadline`. Against a dead destination it
  returns at once with its event counted and announced; the exit run is not ended by it. Its
  inside-emit mark (SPEC-116) is cleared when it returns, before the shutdown's take after the
  join reads the marks.
- **`flush()`.** Its worker half returns `"retired"` at once (`Worker._flush_marked` reads the
  moved count first). It then asks each owed sink's own `flush` under that sink's mark
  (`_flush_live_sink`, SPEC-116 FR-001), concurrently with the drain thread's run; a shipped
  engine sink with no `flush` of its own, `HTTPSink` among them, is not called. A `flush()` whose
  marker raced the shutdown into the final bound is answered after the batch ahead of it, which
  may now be after its own timeout, so it returns `"timed-out"` within that timeout.
- **A second `shutdown()`, a signal handler's, or the `atexit` drain's after an explicit one.** It
  loses the claim and waits on `_drain_settled` within its own budget, as today; the first
  caller's deadline stands. A takeover is FR-002's case.
- **The close-only `atexit` handler.** It cannot overlap: `atexit` runs handlers one after another
  on one thread, and it runs after the drain handler (SPEC-112 FR-002).
- **A fork from another thread.** A child forked from another thread during the wait is a retired
  child with no drain thread (`_reinit_after_fork(resume=False)`), with its own `_exit_wake`;
  nothing in it waits.
- **A fork from inside a round, on the drain thread: an accepted trade, recorded.** A caller's
  opener, hook or callback that forks inside a round of an eligible exit run leaves the child a copy
  of the drain thread that returns into the engine run. That copy holds the parent's `ToDeadline`,
  whose `wake` is the pre-fork event nothing in the child sets, and a retired child keeps the
  parent's `_exit_deadline` (`Worker._reinit_after_fork`: "that child's record is left as it
  stands"). So the child goes on retrying, idle, until the room against the parent's deadline is
  spent, and then ends declined; a sink that refuses in a forked child with its final refusal ends
  it at the next round instead, and a destination that recovers takes the batch from both processes.
  Measured in the system-frame diff review (`fork_in_round.py`, a fork inside an `HTTPSink` round of
  the exit run): against a dead destination the child retried until the parent's deadline (its last
  call at 2.67 s, reaped at 2.9 s against `timeout=3`), ended declined, and wrote the loss lines a
  second time on the shared stderr; against a destination recovering at 1.0 s the child delivered
  the parent's batch too, so its 50 events landed twice. Today the same copy finishes the budget's
  zero-wait rounds at once, so that window is about 0 s; the trade widens it to the whole timeout.
  Accepted rather than guarded: the child's wait is bounded by the parent's caller's deadline and
  idle, it is reachable only by caller code forking inside a library round, and a guard (a pid
  recorded by `claim_stop` and checked by `_exit_room`) adds state to the claim for a shape no
  shipped sink produces. FR-005 records it as a §12 *Open* item.

#### Acceptance Criteria:

- [ ] **`configure()`.** During a wait of FR-001's dead case, `configure(sink=MemorySink())`
      returns within `DEFAULT_SWAP_TIMEOUT` plus 1 s, the `MemorySink` receives no exit event,
      and the shutdown still ends within FR-001's bounds with the `HTTPSink` closed once.
- [ ] **A caller's `close()`.** A TCP `SyslogSink` against a refused local port, under a worker
      with `max_retries=0`: during its first past-budget wait the test closes it, the run makes
      at most one more round, and `shutdown(timeout=5)` returns in under 1.5 s with every
      remaining exit event counted and announced.
- [ ] **An orphan log.** During a wait, `log_foundry.info()` with no open span on another thread
      returns in under 0.5 s; the shutdown still ends within FR-001's bounds with the `HTTPSink`
      closed once; and once it has returned `health().events.unaccounted == 0`.
- [ ] **`flush()`.** During a wait, `flush(timeout=1)` returns falsy with `reason == "retired"` in
      under 0.5 s (half the `timeout=1` the defect would wait, and the floor
      `tests/test_timing_floors.py` holds every ceiling to), and the shutdown still ends within FR-001's bounds with the `HTTPSink` closed
      once.
- [ ] **A second `shutdown()`.** During a wait of FR-001's recovering case lengthened to recover
      at 2 s under `shutdown(timeout=5)`, a second `shutdown(timeout=0.3)` from another thread
      returns in under 0.6 s, and the first still delivers every event.
- [ ] **A signal handler.** A `SIGTERM` handler calling `shutdown(timeout=0.3)` raised while the
      main thread joins FR-001's dead case under `shutdown(timeout=2)` returns, and the main call
      ends within FR-001's bounds; run in a fresh interpreter under a watchdog, as
      `tests/test_signal_handler_calls.py` runs its rows.
- [ ] **A fork.** A child forked from another thread during a wait calls `shutdown(timeout=1)` and exits within 2 s
      (bounded and ending in `os._exit`); the parent's run then delivers on recovery as FR-001's
      recovering case does.
- [ ] **No lock held.** While the drain thread is in a past-budget wait of at least 1 s (the
      double answering `503` with `Retry-After: 2` past the budget, under `shutdown(timeout=5)`),
      `_lifecycle._state._lock`, `Worker._lock` and the queue's mutex are each acquired by another
      thread with `acquire(timeout=0.5)`: half the wait a lock held across it would cost, and no
      tighter than the 0.5 s floor `tests/test_timing_floors.py` sets for a ceiling.
- [ ] Serves invariants 2, 3, 5 and 12: each overlapping call returns within its own budget with
      its events delivered or counted once, the sink the exit drained is closed once, and a child
      forked from another thread neither hangs nor waits.

### FR-005: The record says what FR-001 to FR-004 made true

#### Description:

§12 #30 leaves *Open* as SPEC-117's items did: struck to a one-line pointer ending "→ **closed by
SPEC-120**", with its full text and a dated closing paragraph under *Resolved*. Rulings Q5, Q17 and
the ruling of 2026-12-01 are carried into the register, dated. **The known sites, re-derived by
sweep at `11508cdd` against the design above** (the triage page's §2 names a starting point, not
a census; the plan re-runs this sweep). Since the budget's rounds are unchanged, a sentence that
the stop cuts a wait short stays true of them and is qualified, not reversed, for the rounds past
the budget at exit.

Decisions:

- `docs/decisions/sink-lifecycle/the-exit-drain-declines-only-a-retry-predicted-to-end-past-the-shutdown-deadline.md`:
  carries the scope and the rulings. The decline is the only end of a run to the deadline; the
  past-budget wait and its cap; `_exit_longest` and the rate from a run past its budget; the
  takeover's wake; the late-recovery overrun and the in-round fork (FR-004) beside its existing
  limits; and in "What stays out",
  the 1.x loop, `sink_factory=` and `MultiSink` by the ruling of 2026-12-01 ("Keep the split"),
  and the other routes FR-003 fences.
- `docs/decisions/sink-lifecycle/a-sinks-wait-is-bounded-interruptible-and-never-taken-on-a-destinations-word.md`:
  Q5 reverses "never taken on a destination's word" for the rounds past the budget at exit; the
  fence and entry gain that wait, on `_exit_wake`, capped to the room, and the stated cost.
- `docs/decisions/sink-lifecycle/a-shutdown-shortens-a-wait-it-must-never-skip-work.md`: past the
  budget at exit a shutdown no longer shortens the engine's wait for such a run; it bounds it.
- `docs/decisions/sink-delivery/a-sink-round-resends-only-what-failed-and-an-sqs-fifo-group-keeps-its-order.md`:
  "within 1.x's total budget", and "in the run's last round holds nothing", which now covers
  every round past the budget.
- `docs/decisions/sink-delivery/a-sink-may-report-per-event-deliver-returns-a-verdict-and-one-engine-resends-only-what-may-land.md`:
  "the 1.x total of attempts" and "every wait cut short by the stop event".
- `docs/decisions/pipeline/a-backlog-drains-in-larger-batches-and-capacity-is-not-a-setting.md`:
  "at exit nothing waits for a failing sink to recover" (its line 32), and the rate rule for a
  batch that went past its budget.
- `docs/decisions/pipeline/an-expired-shutdown-is-final-and-a-join-the-drain-thread-owes-is-handed-over-once.md`:
  the takeover now also wakes the exit wait.

Invariants, architecture, README, audits, release notes:

- `docs/invariants.md`: invariant 3 keeps "its waits collapse while every attempt is still made"
  and the engine's waits "on the worker's `_stop`" for the budget's rounds, and gains the rounds
  past the budget at exit, their wait and their cap; invariant 6 gains a recorded difference: at
  exit a bare shipped engine sink retries to the deadline while the 1.x loop, `sink_factory=`,
  `MultiSink` and a caller's sink keep the 1.x budget.
- `docs/architecture.md`: §12 #30; the delivery-engine paragraph ("within the 1.x total of attempts
  … every wait cut short by the stop event"); the stop-signal paragraph's "The worker's own retry
  and its drain loop wait on the worker's stop event"; three new §12 *Open* items, written at
  completion: the late-recovery overrun, beside #26; **the parity gap the ruling of
  2026-12-01 leaves** between a bare shipped engine sink and the same sink built by
  `sink_factory=` or under `MultiSink`, for a later spec; and **a child forked from inside a
  round on the drain thread** retrying, idle, until the parent's deadline (FR-004's accepted
  trade, with the guard it rejected); and, under §12's *Two timing tests fail
  `test (py3.12)` on a loaded 4-CPU runner*, a sighting: on PR #451, run 46719938352 attempt 1,
  py3.13, `tests/test_invariants_model.py::test_the_accounting_identity_holds_under_every_interleaving[emit-seed15]`
  failed with `Stalled:span, own time 1.952 s` at load 10.2 / 4.3 / 1.6 on 4 CPUs. Measured on
  2026-12-01 against `7974ffa3` (before SPEC-116 and SPEC-117) and `11508cdd`, on py3.13.1, the
  two trees run together: alone, a maximum own time of 0.005 s against 0.011 s; under `-n 12` at
  load 17 to 23, 0.26 s against 0.34 s; at load up to 49, 0.40 s against 0.35 s. No run went over
  1.0 s and none came from a closer grace (seed 15 runs no shutdown during the mix, and the 2.0 s
  grace predates both commits). So neither spec raised it; it was a starved run.
- `README.md`: the shutdown paragraph ("If a batch is predicted to end after the `shutdown()`
  deadline…"), which states the cost (a destination that refuses every send holds `shutdown()`
  for its whole `timeout`, and the interpreter's exit for 30 s; in AWS Lambda a handler or
  extension that calls `shutdown(timeout)` pays that timeout, a frozen container never runs
  `atexit`, and `flush()` is unchanged) and who pays it: a shipped engine sink configured bare;
  not one built by `sink_factory=` or under `MultiSink`, which the README's gunicorn, uWSGI and
  Celery advice recommends, so those deployments keep the 1.x exit; for `KafkaSink` and
  `GooglePubSubSink`, a down broker's batch settles `UNKNOWN` in one round while a full local
  queue is retried to the deadline; not a sink of yours; and not under `shutdown(timeout=None)`,
  which keeps the 1.x exit. Also the sentence that the Redis,
  RabbitMQ and Event Hubs sinks' backoff is "cut short by a shutdown", and *Reporting per event:
  `deliver`*'s "Retries keep the 1.x numbers", which gains that this holds for a sink of yours at
  exit too.
- `docs/component-inventory.md`: the engine's and `Worker`'s rows where they name the budget or
  the waits.
- `docs/audits/2026-11-30-section-12-triage.md`: row 30 and §3's row E say "landed by SPEC-120".
- `docs/release-notes/v1.3.2.md`: a behaviour change of `1.x` a caller can see, named with its cost
  and its scope.

Docstrings in `src/log_foundry/`:

- `__init__.py`: `shutdown()`'s `timeout` argument states the cost and its scope.
- `sinks/_engine.py`: `_run`'s budget paragraph, `run_delivery`, `_wait`, `RunContext.last` and
  `Delivery`; `sinks/_fifo.py` `send_round`'s last-round paragraph; `sinks/sqs.py`'s last-round
  sentence (near line 357).
- The "interruptible by `shutdown()`" and "a shutdown cuts them short" sentences, true of the
  budget's waits and qualified for the rounds past it: `sinks/sns.py:61`, `sinks/sqs.py:92`,
  `sinks/_socket.py:333`, `sinks/postgres.py:150`, `sinks/http.py:2088`.
- The `log_foundry_stop_signal` attribute lines, "The event the engine's waits are cut short by",
  which no past-budget wait reads: `sinks/file.py:698`, `sinks/file.py:1119`,
  `sinks/stdout.py:131`, `sinks/stdout.py:438`.
- `worker.py`: `_emit`, `_emit_pending` ("at exit nothing waits for it to recover", near line
  2960, and the rate rule), `_retry_declined`, `_JOIN_MARGIN`, `claim_stop` and
  `_reinit_after_fork`.

No test or docstring names item #30 (`git grep -n -E "#30\b"` over `tests/` and `src/` at
`11508cdd` finds none), so no pin moves.

#### Acceptance Criteria:

- [ ] §12 *Open* carries #30's headline only struck, ending "→ **closed by SPEC-120**; struck and
      moved under *Resolved*", and *Resolved* carries its text with a dated paragraph naming
      FR-001 and FR-002; *Open* carries the late-recovery overrun, the parity gap and the child
      forked inside a round as new items, each naming SPEC-120 and the promise of the invariants
      page it touches; the timing item
      carries the sighting above.
- [ ] Each decision file listed carries, at the top of its History, an entry dated on the build
      day naming SPEC-120 and the ruling it carries (Q5, Q17 or 2026-12-01), and its fence no
      longer states a budget or a cut-short wait that FR-001 or FR-002 made false for the rounds
      past the budget.
- [ ] `git grep -n -e "1.x's total budget" -e "1.x total of attempts" -e "every wait cut short"
      -e "cut short" -e "interruptible by" -e "nothing waits"` over `src/`, `docs/decisions/`,
      `docs/architecture.md`, `docs/invariants.md` and `README.md` finds only struck text, History
      entries, sentences about a wait FR-001 left unchanged, or sentences qualified for the rounds
      past the budget; the delivery doc lists each hit and its verdict.
- [ ] The README states the cost in a sentence naming `shutdown()`'s timeout, the 30 s exit and
      Lambda, and names who keeps the 1.x exit: `sink_factory=` (with the gunicorn, uWSGI and
      Celery advice), `MultiSink`, a sink of yours, and `shutdown(timeout=None)`, and says that
      `KafkaSink` and `GooglePubSubSink` gain no wait from a down broker's unconfirmed batch but
      retry a full local queue until the deadline.
- [ ] The release notes name the change, its cost and its scope; the triage page's row 30 and row
      E say "landed by SPEC-120".
- [ ] `sh scripts/docs-lint.sh`, `sh scripts/spec-lint.sh` and `poetry run python
      scripts/docstring-lint.py` pass, and `sh scripts/gen-index.sh` leaves the tree clean.
- [ ] Serves no invariant: it is prose, register and hygiene, judged by the completion ritual's
      rules; the behaviour it describes is FR-001 to FR-004's.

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
    passing: Callable[[], None] | None = None
        # called once when the run first passes its budget: the worker's one pending line

@dataclass(frozen=True, kw_only=True)
class Delivery:
    ...                       # unchanged fields
    past_budget: int = 0      # FR-001: rounds made past (s + 1) * (w + 1)
    waited: float = 0.0       # FR-001: seconds of past-budget waits, including one the run
                              #   was declined after

# src/log_foundry/worker.py
class Worker:
    _exit_wake: threading.Event   # FR-002: built in __init__ and _reinit_after_fork;
                                  #   set by claim_stop's takeover branch only
    _exit_past_budget: bool       # FR-001: whether the batch _emit just ran went past its budget;
                                  #   drain thread only, read by _emit_pending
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
├── __init__.py              # shutdown() docstring (FR-005)
├── worker.py                # _emit, _emit_pending, _exit_room, _exit_wake, claim_stop,
│                            #   _reinit_after_fork
└── sinks/
    ├── _engine.py           # ToDeadline, Delivery.past_budget/waited, _run, run_delivery
    └── *.py                 # docstrings (FR-005)
tests/
└── test_exit_to_deadline.py # new: FR-001 to FR-004
docs/                        # FR-005's sites
```

## Implementation Phases

### Phase 1: The engine's rounds past the budget (FR-001, FR-002)

- `ToDeadline`, `Delivery.past_budget` and `waited`, and `_run`'s continuation past the budget,
  its capped wait, the wake and its clear, and `last` past the budget, with the fake-clock engine
  tests; the budget's rounds untouched.

### Phase 2: The worker (FR-001, FR-002)

- `Worker._exit_room`, `_exit_wake` (`__init__`, `_reinit_after_fork`, `claim_stop`'s takeover),
  `_emit`'s eligibility, `_exit_longest` and `_exit_past_budget`, and `_emit_pending`'s rate rule;
  the worker-level tests of FR-001 and FR-002.
- Sweep `tests/` for a shutdown, `retire_process` or exit over a bare shipped engine sink against a
  refusing transport under a long or default timeout: each now waits out that timeout. Give each
  a short timeout or assert the new wait, and confirm no xdist worker's `atexit` drain is left a
  dead shipped sink.

### Phase 3: Fences and overlaps (FR-003, FR-004)

- The census re-run, and the fence and overlap tests.
- The reproduction measured on 3.12 and 3.13 (FR-001's measured criterion).

### Phase 4: The record (FR-005)

- The sweep re-run, every site above, §12, the triage page and the release notes, through the
  completion ritual.

## Revision history

- 2026-12-01, after the implementation plan (In Progress, no code written): FR-004's `flush()`
  ceiling rose from 0.2 s to 0.5 s and its lock-acquire timeout from 0.1 s to 0.5 s over a wait
  of at least 1 s, to meet `tests/test_timing_floors.py`'s 0.5 s floor; FR-001's budget spread
  rose from 0.05 s to 0.35 s; FR-002's takeover criterion binds on CPU, not the round count; the
  deadline-`None` mutation moved to `Worker._exit_room`'s `None` branch; FR-004 records a fork
  inside a round on the drain thread as an accepted trade and FR-005 files it in §12; and the
  final-refusal criteria moved from `HTTPSink`, whose `close()` does nothing, to a TCP
  `SyslogSink`.
- 2026-12-01, after the plan review (a reversible correction, In Progress): FR-002's takeover
  criterion gives its double a `Retry-After: 10` past the budget, since without a hint every wait
  past a zero-retry budget ends within 0.5 s and the takeover's missing wake could not expire the
  join; it and the hint criterion now name the unrun `close()` as what turns red, since the call
  returns by its timeout either way.
- 2026-12-01, after the first diff review (a reversible correction): *Out of Scope* and FR-003's
  census said `KafkaSink` and `GooglePubSubSink` gain nothing. That holds for a down broker's
  unconfirmed batch only: a full local queue answers `RETRYABLE` and is retried until the
  deadline, as Q5 and Q6 together have it, and FR-003 gains a test row for each.
- 2026-12-01, after the system-frame diff review: a supervisor that kills the process inside the
  past-budget wait left the exit backlog with no line, so the first exit run of a drain that
  passes its budget writes one pending line at once (`retrying N event(s) to <Sink> until the
  shutdown() deadline, X.Xs away`, never a loss), carried by a third `ToDeadline` field,
  `passing`; the README, release notes and the exit-drain decision tell callers to keep
  `shutdown(timeout)` below a supervisor's grace. FR-004's in-round fork trade now carries the
  review's measurements, including that a recovering destination takes the batch from both
  processes.
