---
type: Spec
id: SPEC-117
title: "Shutdown Accounting"
description: "Closes three open items in architecture.md §12 where shutdown() leaves a count or a line that is false: the shutdown sentinel is queued by the claim that wins the stop so it can never strand behind the final drain, the after-shutdown loss line is written only for a submission no drain will take, and a sink a sink_factory returns again after a shutdown() has its stop signal cleared when it is built, for callers who read health() and stderr and for sinks that back off."
spec_status: Completed
depends_on: [SPEC-068, SPEC-088, SPEC-090, SPEC-091, SPEC-098, SPEC-112]
arc: section-12-triage
arc_order: 6
---

## Overview

When a program calls `shutdown()`, three things the library reports about that moment can be
wrong. `health().queued` can read 1 for the rest of the process although nothing is queued, because
the internal wake-up item the shutdown puts on the queue can land after the final drain stopped
reading. The stderr line "lost N submission(s) … logged after shutdown(), which is terminal;
nothing will drain these" is written for a span closed after `shutdown()` began even when the final
drain then delivers it, so the line announces a loss that did not happen. And a sink that a
`sink_factory` hands back after a `shutdown()` keeps the stop signal that shutdown set, so its
retry backoffs end at once although the program configured it again. This spec makes all three
true: the count reads 0, the line is written only for a submission nothing will take, and the
rebuilt sink waits out its backoffs. It is "Spec D — shutdown accounting" of
`docs/audits/2026-11-30-section-12-triage.md` §3.

The three items, by their bold headlines in `docs/architecture.md` §12 *Open*, with their row in
the triage page's §1:

1. *The after-shutdown submission line announces a loss the final drain can still deliver* (#17).
2. *A shutdown sentinel can still strand behind the final drain on the ordinary path* (#19).
3. *A sink a `sink_factory` returns again, configured after a `shutdown()`, keeps the set event*
   (#34).

None of the three carries a ruling of Andrew's (triage page §2); each is a BUILD row whose closer
is in its own §12 text. Items 2 and 3 are built by their closers as written. Item 1 is not built
by its literal closer, "writing that `lost` line only once the final drain has taken the last
entry its bound admits, or the drain thread is dead", which would delay the line to the drain's
end: FR-002 builds an equivalent decided at the put, since a put that lands past the bound is
exactly one the final drain will not take, so the line is written at once, from the submitting
thread, for the same population of puts the literal closer names.

## Scope

### In Scope

- FR-001: the winning claim of a worker's stop queues the `_SHUTDOWN` sentinel, before any stop
  event that worker holds is set, so the final drain's bound always includes it (item 2).
- FR-002: the worker's queue records, in the critical section where the final drain fixes its
  bound, that no later put will be taken; each late put reads that record in its own put's
  critical section, and the after-shutdown line is written only for a late put past it (item 1).
- FR-003: a `_FactorySink` clears the stop signal of the sink it builds, and of that sink's graph,
  when no stop is running and no stop has begun since the wrapper was installed (item 3).
- FR-004: the register, the docstrings, the README, the invariants page, the decisions, the
  inventory and the triage page say what FR-001 to FR-003 made true, and §12 records what is left.

### Out of Scope

- **Spec E (#30, the exit drain waiting out an instant refusal).** `_final_drain`'s loop is
  unchanged: FR-002 replaces only the statement that reads its bound, with one that reads the same
  number and sets FR-002's record in the same critical section.
- **SPEC-116's items (#20, #21, #22),** in flight on `_lifecycle.py`. `_lifecycle._shutdown_worker`
  and `_clear_after_fork` are not edited by this spec (FR-001's last criterion holds the first),
  nor is `reinstall_signals`' body. The `_lifecycle.py` edits are confined to two new functions
  beside `reinstall_signals` (FR-003), `_adopt_factory_after_fork`'s count (FR-003), the sweep's
  hand-in in `_sweep_every_registered_span` (FR-002) and the `Runtime` docstring's lock order
  (FR-001).
- **The meaning of `Health.submitted_after_shutdown`.** It keeps its documented generous count,
  from when `shutdown()` begins, including late submissions the final drain carried. Only the
  stderr line narrows; no public field, name or signature changes.
- **The line's wording.** "logged after shutdown(), which is terminal; nothing will drain these"
  is kept word for word: once FR-002 holds, it is true of every submission it counts.
- **A late put inside the bound after an expired join's line, when the process exits before the
  wedged drain returns.** It is announced by nothing; the ledger's `stranded` counts it. FR-004
  records it in §12.
- **A late put past the bound that is also in a later line's queued figure.** The terminal-failure
  line's "N queued item(s) undelivered" and the expiry line's "N submission(s) still queued" count
  every entry in the queue, including late puts FR-002's line already announced, as both do for
  every late put today. FR-002 narrows the overlap and does not remove it; FR-004 records it in §12.
- **Two routes beside #34 where a factory's rebuilt sink keeps a set event.** A
  `configure(sink=MultiSink(get_config().sink))` after a `shutdown()`, wrapping a factory wrapper
  configured before it that has not built yet; and a `configure(sink_factory=f)` passing the
  factory already configured, which `configure()` treats as no change and so clears nothing.
  FR-004 records both in §12.
- **A finalizer that logs while its thread holds the worker queue's mutex.** FR-001's new nesting
  opens one cycle, read from the code and not reproduced: thread B holds `_state._lock` inside a
  claim and waits on the queue's mutex, while thread A holds that mutex and a finalizer run there
  by an allocation logs outside a span, reaching `_lifecycle._note_orphan_emit`, which takes
  `_state._lock` on a sink not yet armed. `in_section()` holds a lifecycle call made there, not an
  orphan log. It belongs to the §13 interrupt family (#40 to #45), which Spec R records; this
  spec builds no guard for it, and FR-004 records it in §12. FR-001's census covers the code that
  holds the mutex; it does not enumerate what a finalizer or signal handler could run there.

---

## Functional Requirements

### FR-001: The claim that wins a worker's stop queues the sentinel

#### Description:

Today `Worker.stop()` queues `_SHUTDOWN` after the claim. On the `shutdown()` route,
`_lifecycle._shutdown_worker` claims (`Worker.claim_stop`) and sets `_state._stop`, the worker's own
event, in its first critical section, then waits for swaps in flight (`_await_swap_decisions`,
bounded by the closer grace), and only then calls `worker.stop(claimed=True)`, which queues the
sentinel. A drain thread woken by the event first, from the worker's retry backoff or at the end of
an emit, leaves `_drain`, and `_final_drain` fixes its bound with `qsize()` before the sentinel
lands. The sentinel is never taken and `health().queued` reads 1 for good.

`Worker.claim_stop`, when it wins the gate fresh (not the `_join_owed` takeover), queues the
sentinel ~~after its `_lock` section~~ **inside its `_lock` section** and before it returns, unless
`_drain_finished` is set, and swallows `queue.Full` as `stop()` does today. Inside, because a
losing claim waits on `_lock` and so cannot return, and go on to set a stop event, before the
winner's put lands: put after the section, a direct `stop()` that won could still be in its put
when a losing `_shutdown_worker` returned from its claim and set the worker's event, and the drain
fixed its final bound without the sentinel (diff review, frame 2; `queued == 1` at `a92095fc`
too). `stop()` no longer queues it, so `_join_taken_over`,
whose only reader was that put, is deleted with its resets and its inventory row. Every route that
sets a stop event a worker holds claims first (the census below), and no final drain can begin
before some claim has won, because `_drain` leaves only on the sentinel or the stop event. So the
sentinel is queued before any final drain fixes its bound.

**The census of stop-event sets, at `a92095fc`.** A worker's `_stop` is set in three places, each
after a claim: `Worker.stop()` (`self._stop.set()`, after `claim_stop` or with the verdict passed
in); `_shutdown_worker`'s first section (`_state._stop.set()`, after `worker.claim_stop` on the
worker `worker_exists()` returns, retired or not); and its late-worker loop
(`stopping_worker._stop.set()`, after `stopping_worker.claim_stop`). `_set_every_signal` sets only
events in `Runtime._signal_events`, which `_new_signal` makes for sinks; a worker's event comes from
`Runtime.refresh_stop_signal` and is never in that set. `_reinit_after_fork` replaces a set event
on resume and sets none; `_fork._fresh_primitive` copies an event's state into a child and is not a
set.

**The lock order this adds.** `claim_stop` takes the queue's mutex inside `Worker._lock`, and on
the `shutdown()` route and the late-worker loop it runs under `_state._lock`, so the mutex is taken
under both: `_state._lock`, then `Worker._lock`, then the mutex. Every holder of the mutex at `a92095fc` runs only queue internals inside it: the
`queue.Queue` methods (`put_nowait`, `put`, `get`, `get_nowait`, `qsize`, `empty`), whose one
library call is `_CountingQueue._put` (a `len` and a deque append); `Worker._offer` (`_qsize`,
`_put`, `unfinished_tasks`, `not_empty.notify`); and `_queued_submissions` and `_release_waiters`,
whose reads call `_diag.is_a`, a type read that takes no lock. `in_section()` only asks
`_is_owned()`. None takes `_state._lock` or `Worker._lock`. The `Runtime` docstring's lock order
gains the mutex as a leaf under `_lock` and `Worker._lock`, and the plan re-runs the census on the
tree it builds on.

#### Acceptance Criteria:

- [ ] **The forced race, from the end of an emit.** The drain is parked inside a steady emit,
      `shutdown()` runs on another thread, `_await_swap_decisions` is wrapped to release that emit
      and wait until the drain is inside `_final_drain`'s exit emit, and that emit is released
      once `_SHUTDOWN` is in the queue. After `shutdown()` returns, `health().queued == 0` and no
      `_SHUTDOWN` is in `worker._queue.queue`; at `a92095fc` the same test reads `queued == 1`.
- [ ] **The forced race, from a backoff.** The same, with the drain woken by the stop event from
      the worker's retry backoff (`Worker._emit`'s `self._stop.wait`) instead of the end of an
      emit: `queued == 0` after `shutdown()`; at `a92095fc` it reads 1.
- [ ] Moving the put back after the stop event (planted once and reverted) turns both criteria
      above red, and the delivery doc records the mutant and the failure message.
- [ ] Each route queues exactly one sentinel, counted by wrapping the queue's `put_nowait`: a direct
      `Worker.stop()`, the `shutdown()` route, a drain-thread winner followed by the takeover
      (`test_a_join_taken_over_during_the_final_drain_strands_no_sentinel` stays green), and a
      late worker stopped by its loop. A losing claim queues none.
- [ ] A claim on a worker whose drain has finished queues nothing
      (`test_no_sentinel_is_queued_for_a_thread_that_is_already_gone` stays green), and
      `test_the_sentinel_is_queued_before_stop_is_set` stays green with `["put", "set"]`.
- [ ] With the queue full at the claim, the put's `queue.Full` is swallowed, the drain leaves on
      the stop event, and `shutdown(timeout=2.0)` returns in under 2 s with `stopped_reason` `None`.
- [ ] A test wraps the worker queue's mutex and records any acquisition of `_state._lock` or
      `Worker._lock` by a thread holding it, across `submit`, `flush()`, a sink swap and
      `shutdown()`: it records none. The `Runtime` docstring names the mutex as a leaf under
      `_lock`, and the delivery doc carries the census re-run on the build's base commit.
- [ ] `git diff origin/main -- src/log_foundry/_lifecycle.py` shows no line changed inside
      `_shutdown_worker`, and `git grep -n -E '\._join_taken_over\b' -- src tests` finds nothing
      (the pattern skips the test named for the takeover, which keeps its name).
- [ ] Serves invariants 2 and 6: `health()` counts what is queued truly on the `shutdown()` route,
      the direct `stop()` route, the takeover and the late worker alike.

### FR-002: The after-shutdown line is written only for a put nothing will take

#### Description:

`_final_drain` takes at most the entries queued when it fixes its bound (SPEC-090 FR-002), and the
drain thread is the queue's only consumer. A put that lands before that bound is taken: delivered,
or announced by `_emit` if it fails. One that lands after it, or after the drain thread has ended,
is never taken. Today every late put (`retirements` moved past the worker's epoch, read after the
put) writes the line, so the line over-reports by every late put inside the bound, as `submit()`'s
docstring already admits.

`_CountingQueue` gains a flag, `past_bound`, set under the queue's mutex in the same critical
section that reads the entries queued, by two readers: `_final_drain`'s bound, which replaces its
`qsize()` call, and `_terminal_failure`'s queued figure, which replaces its `qsize()` call. For a
drain that dies in `_drain`, before any bound is fixed, a put is then either in that line's figure
or past the flag, never both. A drain that dies inside `_final_drain`, after fixing its bound, has
already set the flag there, so the terminal figure also counts the late puts past it that already
wrote their line (Out of Scope). `_run`'s outer `finally` sets it too,
for any exit neither reached. `_reinit_after_fork` builds a fresh queue, so a resumed child starts
clear by construction; its retired branch and its failed-start branch set the flag, since no drain
will read that child's queue.

The submit path puts and reads the flag in one mutex section, through a new `_CountingQueue`
method, `put_reading_bound`, as `Worker._offer` already takes the mutex itself. Its body is
3.12's `Queue.put(block=False)`: refuse a full bounded queue with `queue.Full`, `_put`,
`unfinished_tasks += 1`, `not_empty.notify()`. It omits the `is_shutdown` check 3.13's `put` adds,
because `ShutDown` cannot arise: the library never calls `Queue.shutdown()` (`git grep` over
`src/` at `a92095fc` finds no call), and a 3.12 queue has no such method. So each
put knows exactly whether it landed past the bound. The retirement read stays where SPEC-050
FR-005 put it, after the put. A put that is late counts in `submitted_after_shutdown` as today; a
put that is late **and** past the bound also moves a new internal counter, `Worker._late_untaken`,
under `_lock`, and only that counter's running total is written on the line, at once and from the
submitting thread, throttled as today (the first and every `WARN_EVERY`th). A put past the bound
that is not late writes nothing, as today. That is a put after a drain that died with no
shutdown, which the terminal line already announced as the end of delivery, or a put after a
direct `Worker.stop()`, which fixes the bound without moving `retirements`; neither is "logged
after shutdown()".

`Worker._offer(count_retired=True)`, the sweep's hand-in from `decorator`'s own-thread flush sweep
and from `_lifecycle._sweep_every_registered_span`, reads the same flag inside the mutex section it
already holds and reports it to its caller, which settles it after the sweep hold is released.
`_settle_late(late, late_untaken)` takes two counts of one sweep's puts: `late`, every late put,
those past the bound included, each counted in `submitted_after_shutdown`; and `late_untaken`,
the subset past the bound, each counted in `_late_untaken` and announced by the throttle. So
`late_untaken <= late` always. The drain's own hand-ins (`count_retired=False`) are unchanged: they come before
the bound by construction.

What this leaves announced elsewhere: a late put inside the bound whose drain then dies is in
`_terminal_failure`'s queued figure; one queued when a join expires is in the expiry line's
"still queued" clause. A late put that lands after an expired join's line and before the wedged
drain fixes its bound is announced by nothing if the process exits first; the ledger's `stranded`
counts it (Out of Scope; FR-004 records it).

#### Acceptance Criteria:

- [ ] **Inside the bound.** With the drain parked in a steady emit and `shutdown()` joining on
      another thread, a span closed on the test thread writes no "logged after shutdown()" line,
      is delivered once the emit is released, and `submitted_after_shutdown == 1`. At
      `a92095fc` the line is written: the test fails there.
- [ ] **Past the bound.** With the drain parked inside `_final_drain`'s exit emit, a span closed on
      the test thread writes exactly one "lost 1 submission(s); logged after shutdown()" line
      before its close returns, is not delivered, `submitted_after_shutdown == 1`, and once the
      drain ends `health().events.stranded` equals its events.
- [ ] **The running total.** With `monkeypatch.setattr(_diag, "WARN_EVERY", 1)`, as
      `test_the_throttle_period_is_read_from_diag` does, and two late spans closed inside the
      bound then three past it, the lines read "lost 1", "lost 2" and "lost 3 submission(s)", and
      `submitted_after_shutdown == 5`. At `a92095fc` five lines are written, reading 1 to 5.
- [ ] **After the drain ended.** After an ordinary `shutdown()`, each span closed writes the line on
      the first and every `WARN_EVERY`th, with `submitted_after_shutdown` equal to the spans
      closed, as today.
- [ ] **The sweep route, both callers.** With a span left open holding events, a `flush()` made
      inside the bound writes no line and the events are delivered; one made past the bound writes
      exactly one line; each for `decorator`'s own-thread sweep and for
      `_sweep_every_registered_span`'s registry sweep. The inside-the-bound case fails at
      `a92095fc`.
- [ ] **A dying drain.** After `shutdown()` began, a late span queued before the drain dies of a
      `BaseException` in `_drain` writes no late line and is counted in the terminal line's queued
      figure; a span closed after that line writes exactly one late line. A drain that dies with no
      `shutdown()` writes no late line for a later span, as today.
- [ ] **A forked child.** A child forked from a retired parent writes the line for its first late
      span at once. A child resumed from a worker stopped by a direct `Worker.stop()` starts with
      `past_bound` clear and its first span is delivered with no line.
- [ ] The four tests that patch `worker._queue.put_nowait` to reach the submit path
      (`tests/test_worker.py`'s `test_a_submission_racing_the_final_drain_is_counted` and
      `test_a_submission_dropped_while_racing_shutdown_is_not_counted_as_stranded`, and
      `tests/test_open_span_sweep.py`'s
      `test_a_close_with_nothing_buffered_submits_nothing` and
      `test_a_deferred_close_is_submitted_with_no_hold_held`) patch `put_reading_bound` instead and
      pass. `test_a_close_with_nothing_buffered_submits_nothing`, which would otherwise pass
      vacuously with no put through the patched name, goes red against a mutant of
      `decorator._flush` that submits an empty batch, planted once and reverted.
- [ ] `git grep -n "over-strong" -- src` finds nothing, and `submit()`'s docstring and
      `Health.submitted_after_shutdown`'s say the line counts only puts past the final drain's
      bound while the field keeps its generous count.
- [ ] The submit path's cost, measured interleaved on both trees with the harness the delivery doc
      names, is within 10 ns per submission of `a92095fc`'s, and the delivery doc records both
      medians and the interpreter.
- [ ] Serves invariants 2, 11 and 12: every late put is counted once and announced only when
      nothing will take it, the line's count reproduces from the ledger, and a forked child's
      queue says truly whether anything will read it.

### FR-003: A factory's rebuilt sink has its stop signal cleared when no stop has begun since it was configured

#### Description:

`configure(sink_factory=f)` builds a new `_FactorySink` and calls `_lifecycle.reinstall_signals` on
that wrapper, whose graph cannot reach the sink `f` will return. When `f` returns a sink a
`shutdown()` already set the event of, the wrapper's `_hand` calls `_lifecycle.offer_once`, which
finds the sink handed and assigns nothing, so the sink keeps the set event and its backoffs
collapse. The §12 measurement: `set=True waited=[0.0]` against `set=False waited=[1.01]` at
`c67931cd`.

**The install records the count, not the wrapper's construction.** `config.configure` builds the
wrapper (`_FactorySink(sink_factory)`) a few statements before it calls `reinstall_signals`, so a
count read in `__init__` can be one a `shutdown()` running between the two has already moved, and
the build after that stop would then clear a sink the direct twin, `configure(sink=S)` made while
the stop runs, keeps set (`reinstall_signals` finds the stop and clears nothing). The window opens
the other way too: a count read before a stop enters, recorded on a wrapper installed while that
stop runs. So `_FactorySink.__init__` sets `_installed_at = None`, and `configure()` reads the
count **before** its `reinstall_signals(sink)` call (`_lifecycle.retirement_count()`, `seen`) and
calls a new `_lifecycle.record_factory_install(wrapper, seen)` right after it, only when it built
the wrapper (`built`). In one `_owned_lock` section that function reads `_state.retirements`
**first**, then `_no_stop_running()`, and records the count only when it still equals `seen` and
no stop is running, else `None`. The comparison with `seen` closes the window between the clear
and the record (diff review, frame 2): a whole `shutdown()` run there moves the count past `seen`,
and recording that moved count would let the build clear an event the stop set after the clear,
where the direct twin keeps it set; with it, a wrong answer can only keep an event set. **The
order was the guarantee, and is kept:** with `seen` compared, a stop entering between the two
reads also moves the count past `seen`, so the order is now one of two guards for that window,
and swapping the reads is an equivalent mutant. A stop adds its token to `_stops_running`
before it moves `retirements`, in the same `_state._lock` section, and the record's reads are not
inside that lock. With the count read first, a stop that enters between the two reads has added
its token before the second read, so it is seen as running and `None` is recorded; a count read
second could be a moved count beside a token-free first read, recording the stop's own count and
letting the build after it clear. `reinstall_signals`' body is not edited (SPEC-116 is in flight on
`_lifecycle.py`).

`_hand` calls a second new `_lifecycle` function, `reinstall_built_signals(wrapper, built)`, before
`offer_once`. It reads the built sink's graph outside every lock, then, inside one `_owned_lock`
section, clears **in place** the event of the built sink and of each sink in its graph that has an
entry, and **leaves each entry's handed mark as it is** (the adjudication below), only when the
wrapper's `_installed_at` is not `None`, no stop is running (`_no_stop_running()`) **and**
`_state.retirements` still equals `_installed_at`. A handed sink's attribute already holds that
same event object, which the stop set, so clearing it in place is all #34 needs, and no re-offer
follows. Read in either order, a stop entering
between the reads is caught, because either its token or its moved count fails a condition; a stop
entering after them sets the events only after this section releases `_owned_lock`, as for
`reinstall_signals`. The count condition is the sink-lifecycle decision *A sink holds one stop
signal of its own, handed once per installation, set by every stop, and cleared by a configure()
that installs it with no stop running*, whose fence keeps each event "set for a delivery after the
stop until a `configure()` with no stop running clears it": a wrapper installed before a shutdown,
or while one ran, that first builds after it was not installed by a configure after the stop, and
keeps the set event.

**The one divergence from the direct twin.** `reinstall_signals` clears the event and marks the
entry unhanded, so a `configure(sink=S)` re-runs `S`'s setter at its next delivery; this clear
does not, so a factory's rebuilt sink is not offered again. A sink that reset its own attribute
(to `None`, say) after its first hand keeps that attribute through a factory rebuild, where a
direct `configure(sink=S)` would hand it the event again.

**Adjudication: the clear as first written could not hold beside SPEC-083 FR-004** (plan review,
recorded per `reviewer-contract.md` → *Adjudicating two FRs that cannot both hold*). Copied from
`reinstall_signals`, the clear rewrote each entry as unhanded. In a forked child that undoes
`_seed_signals_after_fork`'s mark on a sink whose setter the forking thread was inside, so
`offer_once` re-ran that setter in the child, which blocked on its own lock:
`tests/test_fork_mid_hand.py::test_a_resumed_drain_through_a_factory_wrapper_never_reenters_the_setter`
failed 3 of 3. That test encodes a live guarantee (SPEC-083 FR-004), which this spec does not
retire, so the shipped suite settles against the unmarking reading. Two readings keep it:
(a) skip entries whose event is not set, which ran the full suite green, but under which one of
the plan's mutants (M3.e) can no longer be killed; and (b) clear in place and leave the handed
mark, which ran the fork, stop-signal and lifecycle suites green (715 passed), fixed the #34
repro and kept M3.e killable. Both fix #34 with the same observable, so the choice between them
is technical, not a product call. **Verdict: (b).** The build ran the full suite on (b) first in
Phase 3 (2026-12-01): its only red was `tests/test_worker_predicate_roster.py`, which asked for
the two new functions' sites to be classified, as any new site does, and no behaviour test
reddened, so (b) stands; the clear as first written, planted as a mutant, fails the SPEC-083
FR-004 test again.

The decision is made once per wrapper, by whichever thread's `_hand` reaches the section first,
and recorded on the wrapper inside that section, so every thread handing the built sink has met
the decision before its own offer, and no later hand repeats it.

**A forked child's adopted wrapper** (`_lifecycle._adopt_factory_after_fork`) takes the
`_installed_at` of the `_FactorySink` the inherited config names, `None` included, since the
configure that installed it was the parent's; when the inherited config names no `_FactorySink`,
it records `None`. Checked against the record-at-install rule: a parent wrapper installed while a
stop ran, or forked between its construction and its record, carries `None`, and the child keeps
the set event; one installed after the parent's last stop carries that count, which the child
inherits with `retirements`, so the child's build clears unless the child itself has stopped since.
So a child forked after its parent's `shutdown()` keeps the set event until it configures the sink
again, as the decision says. `_clear_after_fork` is not edited.

#### Acceptance Criteria:

- [ ] **The #34 repro.** A sink `S` with a stop-signal attribute is built by `configure(sink_factory=f)`
      and logged to; `shutdown()` sets its event; `configure(sink_factory=g)` with `g` returning
      `S` and a log follow. Then `S`'s table event and its attribute read clear, and a wait of 1.0 s
      on the attribute returns `False` after at least 0.9 s. At `a92095fc` the event reads set and
      the wait returns at once.
- [ ] **Configured before the stop.** `S` is handed by an earlier delivery, then a factory returning
      `S` is configured, then a `shutdown()` sets `S`'s event, and the factory's first build comes
      after it: the event stays set, and a wait on it returns `True` at once.
- [ ] **Configured while a stop runs.** `S` handed and set by a first `shutdown()`; a second
      `shutdown()` parked after its entry section (`_await_swap_decisions` wrapped); a
      `configure(sink_factory=g)` returning `S` made while it is parked; the stop released; then a
      log builds `S`. `S`'s event reads set after the build. With the count recorded in
      `_FactorySink.__init__` instead (planted once and reverted), the build clears it and the test
      goes red.
- [ ] **A stop running at the build.** `S` handed and set by a first `shutdown()`, a factory
      returning `S` configured after it, then a second `shutdown()` parked after its entry section
      while the factory's first build runs: the build clears nothing and `S`'s event reads set
      after both return.
- [ ] **The check is inside the lock.** The clear parked inside its `_owned_lock` section after
      `_no_stop_running()` answered, with a `shutdown()` entering on another thread, ends with the
      event set, as `test_a_stop_entering_between_a_clears_check_and_its_clear_still_sets_the_event`
      shows for `reinstall_signals`; with the check moved out of the section (planted once and
      reverted) the event ends clear.
- [ ] **Once per wrapper.** Two threads making the first emit together through a rebuilt
      factory: `reinstall_built_signals` returns a non-zero count on exactly one of them, and
      each thread's emit finds the built sink's event clear.
- [ ] **A forked child.** In each row the factory returns a sink `S` the parent already handed and
      a parent `shutdown()` set. Forked with the factory configured before that shutdown, the
      child's build leaves `S`'s event set; forked with the factory configured after it and not
      yet built, the child's build clears it.
- [ ] **The build's token check.** With a stop token in `_stops_running` and `retirements`
      unmoved, as `_exit_closes` leaves them (it adds a token, moves no count and sets no event),
      or with a forced `_stops_running.add` parked across the build, a factory configured after the
      last stop and building then clears nothing. With `not _no_stop_running()` dropped from the
      build's conditions (planted once and reverted), it clears, and the test goes red.
- [ ] **A child forked inside a setter keeps its mark.**
      `tests/test_fork_mid_hand.py::test_a_resumed_drain_through_a_factory_wrapper_never_reenters_the_setter`
      stays green unedited. Its mutant is the clear as first written (marking each entry
      unhanded, with the adopted wrapper's inherited count), planted once and reverted, under
      which it fails.
- [ ] The `direct` and `multi` routes read as before: `tests/test_stable_stop_signal.py` stays green
      unedited.
- [ ] Serves invariants 3 and 12: a sink a `configure()` installs after a stop waits out its
      backoffs whichever way the configure named it, and a forked child keeps the parent's answer.

### FR-004: The record says what FR-001 to FR-003 made true

#### Description:

The items leave §12 *Open* as SPEC-112's did, each struck to a one-line pointer with its full text
and a dated "→ **closed by SPEC-117**" paragraph under *Resolved*. Every other site that states the
old behaviour is corrected, and the residuals this spec states go into §12 *Open* as new items. The
sites found by sweep at `a92095fc`:

- `src/log_foundry/worker.py`: `Health.queued`'s sentence on a `_SHUTDOWN` sentinel put after the
  final drain's bound (struck as superseded by SPEC-117); `submit()`'s "over-strong" paragraph;
  `_hand_in`'s "would print 'nothing will drain these' over events the exit drain then delivers";
  `claim_stop`'s "takes only `_lock` … a leaf", `stop()`'s sentinel sentences, `_final_drain`'s
  "A sentinel put after that read is never taken" and `Worker.__init__`'s `_join_taken_over`
  sentences; and both of `_offer`'s stale "plain `Lock`" sentences, "The mutex is a plain
  `Lock`, so it cannot be taken first and `put_nowait` called inside it" and "the mutex its thread
  holds, a plain `Lock`", stale since SPEC-097 FR-004 made it an `RLock`.
- `src/log_foundry/sinks/_factory.py`: the class docstring's hand paragraph and `_hand`'s.
- `src/log_foundry/_lifecycle.py`: `_no_stop_running`'s summary, "asked by :func:`reinstall_signals`
  inside its locked section", which FR-003's two new functions now ask too.
- `docs/architecture.md`: §12's three items; the *Resolved* entry at "This is not the item *The
  after-shutdown submission line announces a loss…*", which keeps its text as history and gains a
  pointer to the item's new place.
- `docs/decisions/pipeline/an-expired-shutdown-is-final-and-a-join-the-drain-thread-owes-is-handed-over-once.md`:
  "the after-shutdown submission line, which still announces a loss the final drain can deliver",
  struck as superseded, and the `_join_taken_over` mechanism, with a dated History entry.
- `docs/decisions/pipeline/lifecycle-state-has-one-holder-runtime-and-state-observes-it.md`: its
  lock order ("and `_lock` with `Worker._lock` and the registry's lock as leaves") gains the worker
  queue's mutex as a leaf under `_lock`, re-derived as its own *Do NOT* line asks, with a dated
  History entry.
- `docs/decisions/sink-lifecycle/a-sink-holds-one-stop-signal-of-its-own-handed-once-per-installation-set-by-every-stop-and-cleared-by-a-configure-that-installs-it-with-no-stop-running.md`:
  the entry gains the factory build's clear and its two conditions, with a dated History entry.
- `docs/invariants.md`: invariant 3's "cleared by a `configure()` that installs the sink again with
  no stop running" gains that a sink a `sink_factory` builds is installed by the `configure()` that
  installed the factory.
- `README.md`: the stop-signal paragraph's `sink_factory` exception ("the exception in 1.3.0 and
  1.3.1"), and "The first such submission also writes one stderr line", which now holds only for a
  submission nothing will drain.
- `docs/component-inventory.md`: `Worker`'s `stop()` cell ("sentinel, join, …").
- `docs/audits/2026-11-30-section-12-triage.md`: rows 17, 19 and 34 and §3's row D say "landed by
  SPEC-117", as rows 2, 46, 59, 77 and 78 and row A say for SPEC-112.
- The pending release notes, `docs/release-notes/v1.3.2.md`, by the completion ritual's step 6.

#### Acceptance Criteria:

- [ ] §12 *Open* carries each of the three headlines only struck, ending "→ **closed by SPEC-117**;
      struck and moved under *Resolved*", and *Resolved* carries each item's text with a dated
      closing paragraph naming the FR that closed it.
- [ ] §12 *Open* carries five new items, each naming SPEC-117 and the promise it touches on the
      invariants page: the late put after an expired join's line, the queued figures that recount
      an announced late put, the two factory routes of *Out of Scope*, and the finalizer that logs
      while its thread holds the queue's mutex, which says it was read from the code and not
      reproduced.
- [ ] `git grep -n -e "over-strong" -e "strand behind" -e "keeps the set event" -e "still announces a loss"`
      over `src/`, `README.md`, `docs/invariants.md` and `docs/decisions/` finds only struck text,
      History entries, the five new §12 items' cross-references, the invariants page's true
      sentence that a forked child's sink "keeps the set event" after the child's own
      `shutdown()` (`docs/invariants.md`, near line 353, in the stop-signal paragraph), or nothing.
- [ ] Each of the three edited decision files carries, at the top of its History, an entry dated
      on the build day naming SPEC-117, and `sh scripts/docs-lint.sh` and `sh scripts/gen-index.sh` leave the tree clean.
- [ ] The triage page's rows 17, 19 and 34 and §3's row D say "landed by SPEC-117".
- [ ] Serves no invariant: it is prose, register and hygiene, judged by the completion ritual's
      rules; the behaviour it describes is FR-001 to FR-003's.

---

## Data Model

```python
# src/log_foundry/worker.py
class _CountingQueue(queue.Queue[object]):
    entered: int          # unchanged
    past_bound: bool      # FR-002: no put from now on will be taken; written only under self.mutex

    def put_reading_bound(self, item: object) -> bool:
        """3.12's put(block=False) body under self.mutex, without 3.13's is_shutdown check;
        returns past_bound read in that section. Raises queue.Full on a full bounded queue."""

    def fix_bound(self) -> int:
        """Under self.mutex: sets past_bound and returns self._qsize()."""

class Worker:
    _late_untaken: int    # FR-002: late puts past the bound; under _lock; zeroed in _reinit_after_fork
    # _join_taken_over: deleted (FR-001)

QUEUE_FULL = -1           # unchanged
LATE = 1                  # FR-002: _offer's put was late and inside the bound
LATE_UNTAKEN = 2          # FR-002: _offer's put was late and past the bound

type _Totals = tuple[int, int]   # (dropped total, _late_untaken total), each 0 when unmoved

# src/log_foundry/decorator.py
type _SweepResult = tuple[int, int, int, list[Exception]]   # handed, late, late_untaken, faults

# src/log_foundry/sinks/_factory.py
class _FactorySink:
    _installed_at: int | None   # FR-003: None from __init__; written by record_factory_install;
                                #   None never clears
    _signals_decided: bool      # FR-003: written inside the clear's _owned_lock section
```

## API / Interface Contract

No public name, signature, type or field changes. The internal contracts:

```python
# src/log_foundry/worker.py
def claim_stop(self, deadline: float | None) -> bool: ...
    # unchanged signature; a fresh win queues _SHUTDOWN after the _lock section unless
    # _drain_finished is set (FR-001)

def _offer(self, events, *, count_retired: bool, wait: float = _SWEEP_WAIT,
           past_capacity: bool = False) -> int | None: ...
    # None | QUEUE_FULL | 0 | LATE | LATE_UNTAKEN (FR-002)

def _settle_late(self, late: int, late_untaken: int) -> None: ...
    # late counts every late put, those past the bound included, in submitted_after_shutdown;
    # late_untaken (<= late) counts the subset past the bound in _late_untaken, each total
    # announced by the throttle (FR-002)

# src/log_foundry/_lifecycle.py
# Both take `object`, which keeps a TYPE_CHECKING import of sinks._factory out of _lifecycle.py.
# Each narrows with `type(wrapper) is cls`, where cls is `_FactorySink` read from
# sys.modules[f"{_fork._PACKAGE}.sinks._factory"] as _adopt_factory_after_fork reads it, then casts;
# for any other object, or with that module not loaded, it does nothing and returns None / 0.
def retirement_count() -> int: ...
    # FR-003; configure() reads it as `seen` before its reinstall_signals(sink) call

def record_factory_install(wrapper: object, seen: int) -> None: ...
    # FR-003; called by configure() right after reinstall_signals(sink), only when it built the
    # wrapper; in one _owned_lock section reads _state.retirements, then _no_stop_running(), and
    # sets wrapper._installed_at to the count when it equals `seen` and no stop is running, else None

def reinstall_built_signals(wrapper: object, built: object) -> int: ...
    # FR-003; clears each entry's event in place and leaves its handed mark (unlike
    # reinstall_signals, which also marks it unhanded); returns the events cleared, 0 when it
    # kept them or had already decided
```

```python
import threading
import log_foundry as lf

class S:
    log_foundry_stop_signal: threading.Event | None = None
    def emit(self, batch): pass
    def close(self): pass

s = S()
lf.configure(sink_factory=lambda: s)
lf.info("one")
lf.shutdown()
lf.configure(sink_factory=lambda: s)     # a new factory returning the same sink
lf.info("two")
assert not s.log_foundry_stop_signal.is_set()   # FR-003; set at a92095fc
```

## Configuration / Environment

No configuration key, environment variable or setting is added.

## File & Folder Structure

```
src/log_foundry/worker.py            # FR-001 claim_stop, stop; FR-002 the queue, submit, _offer, _run_sweep (unpacks the four-tuple _SweepResult), _settle_late, _final_drain, _terminal_failure, _run, _reinit_after_fork; docstrings
src/log_foundry/decorator.py         # FR-002 _SweepResult and the two sweeps' late counts
src/log_foundry/config.py            # FR-003 record_factory_install after reinstall_signals, when built
src/log_foundry/_lifecycle.py        # FR-001 Runtime's lock order; FR-002 _sweep_every_registered_span; FR-003 record_factory_install, reinstall_built_signals, _adopt_factory_after_fork
src/log_foundry/sinks/_factory.py    # FR-003 _installed_at, _signals_decided, _hand
tests/test_shutdown_accounting.py    # new: FR-001's races and routes, FR-002's table, FR-003's rows
tests/test_shutdown_expiry_bookkeeping.py   # FR-001: the resume tests' _join_taken_over lines removed
tests/test_lifecycle_inventory.py    # FR-001: the _join_taken_over row removed; FR-002: a Worker._late_untaken row added
tests/test_worker.py                 # FR-002: test_a_submission_racing_the_final_drain_is_counted and test_a_submission_dropped_while_racing_shutdown_is_not_counted_as_stranded patch put_reading_bound
tests/test_open_span_sweep.py        # FR-002: test_a_close_with_nothing_buffered_submits_nothing and test_a_deferred_close_is_submitted_with_no_hold_held patch put_reading_bound; the first's vacuity check
README.md, docs/invariants.md, docs/architecture.md, docs/component-inventory.md   # FR-004
docs/decisions/pipeline/…, docs/decisions/sink-lifecycle/…   # FR-004, each dated
docs/audits/2026-11-30-section-12-triage.md, docs/release-notes/v1.3.2.md         # FR-004
```

## Implementation Phases

### Phase 1: The sentinel at the claim (FR-001)

- Write FR-001's two forced races and watch them read `queued == 1` on the base commit.
- Move the put into `claim_stop`, delete `_join_taken_over`, update the `Runtime` lock order, run
  the mutex census and its test, and plant and revert the put-after-the-event mutant.

### Phase 2: The bound flag and the line (FR-002)

- Add `past_bound`, `put_reading_bound` and `fix_bound`; set the flag at the bound, at the
  terminal figure, in `_run`'s outer `finally` and in the two fork branches.
- Route `submit` and `_offer` through it, add `_late_untaken` and its inventory row, carry the
  third count through both sweeps and `_run_sweep`, and write FR-002's table, the
  inside-the-bound rows first and red.
- Move the four `put_nowait` patch points to `put_reading_bound`, and run the empty-batch mutant
  against `test_a_close_with_nothing_buffered_submits_nothing`.
- Measure the submit path on both trees.

### Phase 3: The factory's clear (FR-003)

- Set `_installed_at = None` in `__init__`, add `record_factory_install` and call it from
  `configure()`, add `reinstall_built_signals` with a clear-in-place loop that leaves each handed
  mark, call it from `_hand`, and give the adopted wrapper the inherited count.
- Run the full suite on that reading first; if it reddens, fall back to skipping entries whose
  event is not set (the adjudication's reading (a)) and record the red test in the spec.
- Write FR-003's rows, the #34 repro first and red, and plant and revert the four mutants: the
  check moved out of the lock, the count recorded in `__init__`, the build's token check dropped,
  and the clear that marks entries unhanded.

### Phase 4: The record (FR-004)

- Sweep for the sites again on the build's base, correct each, move the three items, write the
  five new §12 items, and run the completion ritual.
