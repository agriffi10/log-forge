---
type: Spec
id: SPEC-116
title: "The Orphan Path's Inside-Emit Mark"
description: "Closes three open items in architecture.md §12 about a sink closed while a log outside any span is still delivering to it: each such delivery, and the sink flush flush() makes on the caller's thread, marks the sink on its own thread, every take consults the mark after it withdraws the sink, a shutdown() or sink change made from inside that call leaves the sink for later, a shutdown() waits within its one closer grace for another thread's call to end, and a sink an orphan log first reaches during a shutdown()'s own closes is closed by that shutdown(), for every caller who logs outside a span."
spec_status: Completed
depends_on: [SPEC-078, SPEC-085, SPEC-087, SPEC-097, SPEC-098, SPEC-099, SPEC-108, SPEC-110, SPEC-112]
arc: section-12-triage
arc_order: 5
---

## Overview

A log call made outside any span delivers on the caller's own thread. The library records that
it owes the sink a close just before that delivery, and a `shutdown()` or a sink change takes
the owed sink and closes it. Nothing tells the closer that a delivery is still inside the sink.
So today a sink can be closed while it is being written, three ways, each an open item in
`docs/architecture.md` §12 (`### Open`), found by its bold headline (its `#` on the triage page in
brackets):

1. *A `shutdown()` called inside an orphan-path sink's `emit` closes that sink from inside its own
   emit* (#20). A sink whose `emit` and `close` share a lock never returns from `info()`.
2. *A sink first written by an orphan log made inside a `shutdown()`'s close is not closed by that
   `shutdown()`* (#21). It stays open until the process exits.
3. *An orphan log that passed its owed check before a `shutdown()` took its sink writes after the
   close, and the sink is owed nothing* (#22). The write lands on a closed sink, or is refused and
   counted lost, and nothing closes the sink again. The nightly soak meets it as the known row
   `orphan-write-after-close`.

`flush()` has the same defect as #20 on its twin call. After its drain it runs the live sink's own
`flush()` on the caller's thread, and a sink whose `flush()` calls `shutdown()` is closed inside
its own flush (measured 3 of 3 at `a92095fc` by `spec-116-flush-twin.py`). This spec covers it
with the same mark (invariant 6).

This is Spec B of `docs/audits/2026-11-30-section-12-triage.md`, the fifth spec of the arc
`section-12-triage`. #21 is closed by its own closer, the shutdown's final pass, not by the mark.
The soak row and the model pins that name #21 and #22 are retired here. Andrew's acceptance on
2026-11-29 of SPEC-108's widening of #22 ("Accept, record it") holds until this spec lands, and
then it lapses with the item.

**Andrew's rulings, which this spec builds and does not reopen.**

- **Q4, 2026-11-30:** build the inside-emit mark that a closer's take consults. The mark rules out
  the late write (#22) and carries #20 with it.
- **2026-12-01, "Close anyway":** at the exit drain's final take, a sink another thread is still
  writing to outside a span is closed, after the bounded wait. The question put to him stated the
  `shutdown()` half as its premise: a `shutdown()`'s final take leaves such a sink owed for a later
  call or the exit, as the worker path already does after an expired stop. The ruling covered the
  exit half.

## What a caller will notice

Every decision this spec makes that changes what a caller sees, with its cost:

1. **`shutdown()` can take up to one closer grace longer.** When another thread is inside a log
   call outside any span, or inside the sink flush `flush()` makes, at the moment `shutdown()`
   takes, the call waits for that call to end before closing the sink. The wait is idle and ends at
   the call's one closer grace (`DEFAULT_CLOSER_GRACE`, 2.0 s, carved from the call's timeout,
   SPEC-078), so invariant 3's bound holds. Today the sink is closed at once, under the write.
2. **`shutdown()` can return with a sink still open,** when another thread is still inside a
   delivery to it after that wait, or has started another one by the final take. The sink stays
   owed, and the next `shutdown()` or the exit closes it. **In a frozen serverless process, which
   never runs the exit, it is never closed** unless a later `shutdown()` closes it. The caller who
   needs the sink closed by this call stops its logging threads before `shutdown()`, or has them
   log inside a span. Today `shutdown()` closes the sink under the write, and the write then lands
   on a closed sink (an unguarded sink) or is refused and counted lost (a guarded one, SPEC-076).
   This matches the worker path, where an expired `shutdown()` leaves a sink the drain thread is
   inside open for a later call (SPEC-027 FR-004).
3. **A `shutdown()` or `configure(sink=…)` made from a sink's own `emit` or `flush()` on the
   caller's thread leaves that sink open** until a later `shutdown()` or the exit, which closes it
   once, after the `emit` or `flush()` returned. Today it closes the sink from inside its own call:
   measured 3 of 3 at `a92095fc` for each of the `shutdown()` from `emit`, the `configure(sink=…)`
   from `emit` and the `shutdown()` from `flush()`. A sink whose `emit` and `close` share a lock
   hangs forever today. The worker path does the same for the same call made on the drain thread.
4. **The exit drain still closes a sink another thread is writing to, after waiting for it**
   (the ruling of 2026-12-01). At exit the first take waits up to the closer grace for the calls it
   saw, as `shutdown()` does, and the final take then closes the sink even if another thread is
   inside it again. So the exit can take up to one closer grace longer than today. #22's late
   write survives in one place: a thread that is still logging outside a span when the exit's
   final take runs, which at that point is a daemon thread. Closing risks the calls in flight:
   - a `SERIAL`-guarded shipped sink waits for the one section inside it;
   - a `CLOSE_ONLY` one counts the call its release overtook;
   - an event a guarded sink refuses after the close is counted and announced (invariant 2);
   - on an unguarded sink (a `MemorySink`, `StdoutSink`, `NullSink`, `CallbackSink`,
     `LoggingSink`, `NATSSink`, the HTTP and cloud sinks and every wrapper) a late write lands on
     a closed sink.

   The other choice, leaving such a sink unclosed at exit, would lose everything its `close()`
   flushes or releases for any process with a daemon thread logging at that instant. A daemon
   thread's later events die with the interpreter moments later whatever the library does.
   Invariant 5 gains a recorded exception, invariant 6 a recorded difference between the two paths
   at exit, and §13 a line.
5. **A sink an orphan log first reaches during a `shutdown()`'s own closes is closed by that
   `shutdown()`** (#21). Today it waits for the exit.

## Scope

### In Scope

- **FR-001, the mark.** Every orphan delivery and every sink flush `_flush_live_sink` makes on the
  caller's thread records, on its own thread, the sink it is inside, until it returns or raises.
  No lock is taken to write or clear it, the wake-up it sends a waiting stop is reentrant, nested
  calls each have their own entry, and a forked child keeps only its own thread's entry.
- **FR-002, the take's order (#22).** `Runtime.held` consults the marks, and every take that hands
  a sink to a closer reads the marks again after it has withdrawn the sink from the owed record,
  and puts back any sink a mark names. The three take sites are `_close_owed`'s, the swap's stale
  loop and the swap's fenced branch.
- **FR-003, whose mark (#20 and its twins, and the wait).** A sink marked by the thread making the
  call is passed over at once and left owed. A sink marked only by other threads is waited for by
  a `shutdown()` or the exit drain, idly and within the call's one grace, for the marks the call
  saw, and then retaken. A sink change never waits on a mark and leaves such a sink owed.
- **FR-004, the residual.** A `shutdown()`'s final take passes over a sink still marked, and the
  exit drain's final take closes it. The invariants, §13 and the README record each case.
- **FR-005, #21.** A `shutdown()` runs its final pass when an orphan log reached a sink after the
  call's first take that the call did not take, and that pass takes those sinks.
- **FR-006, the record.** The soak row, its predicate and ceiling, the two model pins, the
  reproduction's pin and every test whose job was the open item are retired. The three items move
  under §12's *Resolved*, and the census sites are corrected.
- **A new §12 item, filed in this spec's draft commit and not fixed here:** *A one-event orphan
  round whose only attempt raised is announced twice*. Measured at `a92095fc` with a `FileSink`
  and an `HTTPSink`, and found on the worker path too.
- **The pending release notes** `docs/release-notes/v1.3.2.md` gain a *Fixed* entry for #20, #21,
  #22 and the `flush()` twin, and a *Changed* entry for the first four points of *What a caller
  will notice*.

### Out of Scope

- **A stop-signal setter reached outside the mark**, filed under §12's `### Open` by the
  system-frame diff review (*A stop-signal setter that `flush()` or a worker build reaches before
  any mark closes its own sink from inside the setter*), and not fixed here.
- **The concurrent-callers test's unasserted refusal**, filed under §12's `### Open` the same day
  (*`test_concurrent_callers_over_seeds` does not assert its last caller's outcome*), for Spec C.
- **A late worker reported as timed out when nothing is wedged**, filed under §12's `### Open` by
  the system-frame review of SPEC-116 and SPEC-117 combined (*A late worker can be reported as
  timed out when nothing is wedged*): the shape predates this spec, which adds a trigger.
- **The double announcement this spec files.** It is filed under `### Open`, measured and with a
  closer, and fixed by a later spec. Nothing in FR-001 to FR-006 needs it.
- **The worker path's own guard.** A drain thread inside a sink is answered by
  `Worker.may_be_inside`, unchanged. A sink's `emit` on the drain thread that logs outside a span
  is an orphan delivery on that thread and is marked like any other.
- **The exit's close of a handed sink nothing wrote to** (`_close_handed`, SPEC-112 FR-002). It
  does not read the marks. A daemon thread's first log landing during that close is already a
  recorded exception in invariant 5, and the ruling of 2026-12-01 would close it anyway.
- **The cede.** A kept sink leaves the owed record with no close (SPEC-087). FR-002 does not
  change what is ceded, beyond `held` now reading the marks, which already keeps a sink a drain
  thread is inside out of a cede.
- **Deleting `rearm_if_released`.** Once a setter's `shutdown()` or sink change passes over the
  sink its own thread is about to write (FR-003), the setter route it was written for re-arms
  nothing. It stays, for the cede route (a kept sink an orphan log then writes as a root), and its
  docstring is corrected (FR-006).
- **A loop of final passes.** The final pass runs once. A sink an orphan log reaches inside the
  final pass's own closes is left for a later call or the exit (FR-004 records it).
- **Closing the leaked-mark window** (FR-001). An asynchronous exception landing inside
  `_leave_orphan`'s store, or between `_enter_orphan`'s store and the `try`, is excluded rather
  than closed, as `_shutdown_worker`'s docstring excludes its own.
- **Free-threaded builds.** FR-002's order argument rests on the interpreter lock making each
  dictionary read and write atomic and ordered. Free-threaded builds are declined (*CI measures
  coverage and bounds every job; a required status check and free-threaded builds were declined*,
  `docs/decisions/working-rules/`).
- **Spec C's items** (#37, #38, #61), which also touch the swap's takes and the unlocked graph-read
  window. FR-002 changes only the order of a take and its put-back.
- **Spec D's items** (#17, #19, #34), which touch the exit drain's accounting.
- **A finding outside these items goes into §12 unfixed.** The build files it as a new open item
  and does not fix it, even when the fix is one line.
- **Editing published release notes.** `docs/release-notes/v1.3.0.md` and `v1.3.1.md` describe
  their tags.
- **Completed specs and their delivery docs**, which mention the orphan late write as history.

---

## Functional Requirements

### FR-001: A call on the caller's thread marks the sink it is inside, with no lock

#### Description:

**Two places mark.** `api._log`'s orphan branch today calls `_ensure_sink()`, then
`_note_orphan_emit(sink)`, then the engine run or `sink.emit([event])`. It gains
`mark = _lifecycle._enter_orphan(sink)` after `_ensure_sink()` returns and before
`_note_orphan_emit(sink)`, and `_lifecycle._leave_orphan(mark)` in a `finally`. That `finally`
covers `_note_orphan_emit`, the delivery and the `emit` fallback, so it runs however they leave,
`BaseException` included. `_flush_live_sink` puts the same pair around each `flush_sink(sink)`
call it makes on the caller's thread, in the orphan path's order: it writes the mark, then asks
whether the library has closed the sink or is closing it (`released`, SPEC-112), and skips such a
sink. Its read of the record comes before the mark, so a `shutdown()` on another thread can take
the sink between the two, and the check is what keeps the flush off a sink whose close is already
in hand. It is not the owed record: a sink a swap kept and ceded leaves the record with no close
and is still live, so it is flushed. A skipped sink counts as nothing to flush: `flush()` is `ok`,
with no `sink-flush` reason.

The mark is written in `api._log` rather than inside `_note_orphan_emit`. Both the soak's
`_install` and the model's reproduction replace `api._note_orphan_emit` with a wrapper, and a
wrapper must not be able to drop or leak the mark. It is still written before the owed check,
which is the order FR-002 needs, and `offer_once`'s setter runs inside it.

**The shape** (Data Model below). `Runtime._inside` maps `threading.get_ident()` to a tuple of
`_Mark` objects, one per call this thread is inside, innermost last.
- A `_Mark` is a new object per call holding the sink, so two calls to one sink are told apart,
  which FR-003's wait needs.
- Only the owning thread writes its key.
- Entry replaces the tuple whole with one entry appended.
- Exit replaces it with that entry removed, slicing it off when it is last, and removes the key
  when the tuple is empty. `_leave_orphan` tolerates a missing key or a missing entry: a forked
  child's handler, or the suite's per-test reset, may have cleared it.

Under the interpreter lock each write is one atomic store, so a reader on another thread sees a
whole tuple, old or new. **Every lock-free iteration copies first, at C level:** a reader of
`_inside` iterates `tuple(_state._inside.items())`, and every lock-free walk of
`Runtime._stops_running` iterates `tuple(_state._stops_running)`, as `_take_ahead` already does.
A copy made in one C-level pass runs no Python code, so another thread's store cannot change the
container's size under it.

**No lock on the accept path, and a reentrant wake-up.** The ledger's fence (*never add a lock to
the accept path*) and SPEC-098 FR-001's criterion of zero acquisitions across 1,000 notes of an
armed, handed sink both bind. Exit reads `Runtime._mark_waiters` (FR-003) without a lock and, only
when it finds a waiter registered, calls `put(None)` on that waiter's `queue.SimpleQueue`.
- Not an `Event`: `Event.set` takes a non-reentrant `Condition(Lock())`. A signal handler or
  finalizer that logs outside a span while `set` holds that lock re-enters `_leave_orphan`, calls
  `set` on the same event, and hangs.
- `SimpleQueue.put` has a C implementation the standard library documents as reentrant: a `put()`
  interrupted by another `put()` on the same thread neither deadlocks nor corrupts the queue, which
  it names as what makes `put` safe in `__del__` methods and weakref callbacks.

**The cost, measured.** On macOS with Python 3.13.1 at `a92095fc`, by `spec-116-mark-cost.py` (kept
outside the repository with the other measurement scripts named here), on a quiet machine:
- a prototype entry and exit of this shape cost about 125 ns per call;
- today's `_note_orphan_emit` on an armed, handed sink costs about 110 ns;
- a whole `info()` outside a span to a do-nothing sink costs about 7.8 µs, so the mark adds about
  1.6%;
- an exit that rebuilt the tuple by filtering cost about 221 ns, which is why the exit slices.

A rerun under a load average near 12 moved all three together: entry and exit about 150 ns against
about 135 ns for the note.

**Fork.** `_clear_after_fork` keeps the forking thread's own entry, under the same
`threading.get_ident()` in the child, and drops every other thread's. Those threads do not exist
in the child, and no `finally` will clear them. The forking thread's entry is real: a sink that
forks from inside its own orphan delivery is still inside it in the child, and the child's
`finally` clears it. The waiter table is emptied. Both attributes are named in
`Runtime._FORK_SKIP`, so the repair walk never descends into them and reaches the sinks they hold.
Reaching them would re-enter superseded sinks' fork hooks. SPEC-079 keeps `_state` off the walk's
roots, and the opt-out guards any other route there.

**A leaked mark, excluded.** An asynchronous exception, such as a `KeyboardInterrupt` from a signal
handler, can land between `_enter_orphan`'s store and the `try` that clears it, or between
`_leave_orphan`'s read and its store. The mark then never clears. A later `shutdown()` on the
thread that leaked it passes the sink over as its own and leaves it owed; one on any other thread
waits out its closer grace for the mark and leaves the sink owed. The exit closes it: at once for a
mark leaked on the exit's own thread, the main thread, where signals are delivered and whose every
frame has unwound by then, so the exit ignores marks on its own thread and takes such a sink in its
first pass as an unmarked one; after its grace for a mark leaked on another thread. The window is a few bytecodes with no call in it, and it is
excluded rather than closed, in the way `_shutdown_worker`'s docstring excludes its own. Both
functions' docstrings say so, and invariant 5 records it.

#### Acceptance Criteria:

- [ ] While a sink's `emit` reached by `info()` outside any span runs on thread T, `_state._inside`
      maps T's ident to one `_Mark` naming that sink. After `info()` returns, T's ident is absent
      in each of three cases: an `emit` that returned, one that raised an `Exception` the orphan
      path absorbed, and one that raised `KeyboardInterrupt`, which reaches the caller.
- [ ] While a sink's own `flush()` run by `log_foundry.flush()` on thread T is inside, T's entry
      names that sink. Once `flush()` returns, T's ident is absent.
- [ ] A wrapper installed over `api._note_orphan_emit` reads T's entry at its own entry and finds
      the sink named, so the mark precedes the owed check. A wrapper that returns `None` and
      raises nothing leaves the mark cleared after `info()` returns.
- [ ] A sink whose `emit` calls `info()` outside a span once, reaching the same sink, sees T's
      tuple hold two marks naming it inside the inner `emit`, one after the inner returns, and
      none after the outer. The two marks are distinct objects.
- [ ] `_leave_orphan` called for a mark whose key, or whose entry, is already gone returns `None`
      and raises nothing.
- [ ] `tests/test_stable_stop_signal.py::test_an_orphan_log_on_an_armed_handed_sink_takes_no_lock`
      runs 1,000 rounds of `_enter_orphan`, `_note_orphan_emit` and `_leave_orphan` on an armed,
      handed sink and counts `(0, 0)` acquisitions of `_state._lock` and `_owned_lock`. A counting
      `SimpleQueue` stand-in placed in the waiter table is given one `put` per round. With the
      table empty, the same rounds make no `put`.
- [ ] **Reentrancy.** The test runs in a child process bounded at 10 s (3 s for the `Event` case,
      which hangs deterministically), with a waiter registered.
      A trace function (`sys.settrace` on the logging thread) stands in for a signal handler. At
      the first line event inside the wake-up path of `_leave_orphan`, it runs one `info()`
      outside any span, which re-enters `_leave_orphan` and wakes the same waiter. For a wake-up
      written in Python, that line event falls inside the waker's own critical section. The outer
      `info()` returns and the child exits 0. With `threading.Event.set` as the wake-up, the trace
      lands inside `set`'s `with self._cond:`, and the child is killed at its bound. This is the
      spec review's reproduction: a nested acquire of that lock on the same thread fails.
- [ ] In a child forked on thread T from inside A's orphan `emit`, while thread U is parked inside
      B's orphan `emit` in the parent, the child's `_inside` holds T's entry naming A and no other
      key, and its waiter table is empty. Once the child's `emit` returns, T's key is gone.
      `Runtime._FORK_SKIP` names both attributes. `tests/test_lifecycle_inventory.py` has a row for
      each, whose child column is `reset: _lifecycle._clear_after_fork`.
- [ ] Each lock-free iteration of `_inside` or `_stops_running` added by this spec iterates a
      `tuple(...)` copy. A test that grows `_inside` from a second thread while a take reads it,
      over 1,000 rounds, raises no `RuntimeError`.
- [ ] `_enter_orphan`'s and `_leave_orphan`'s docstrings name the excluded window and its cost.
- [ ] The delivery doc records the mark's cost per call on the build's head, measured by
      `spec-116-mark-cost.py`'s method and named with its commit.
- [ ] Serves invariants 4 and 12: the caller's thread carries its own sink I/O and gains no lock
      or wait for the mark (4), and a forked child keeps only the mark of the one thread it has
      (12).

### FR-002: A take never hands off a sink a marked call is inside

#### Description:

**The order is the requirement.** The emitter writes its mark, then reads the owed record. A take
must withdraw the sink from the owed record, then read the marks, then put back a sink a mark
names. `_close_owed`'s `taken = [… if not held(sink)]` reads the other way round today, and that
leaves #22's window open. The take reads no mark, the emitter marks and finds the sink still owed,
and the take then withdraws and closes it under the write. In the required order every
interleaving is safe:
- If the emitter's mark is written before the take reads the marks, the take sees it and puts the
  sink back.
- If it is written after, the emitter's owed read follows the withdrawal and misses. The emitter
  then takes `_state._lock`, after the take's section, and arms the sink if it is still not owed.
  It may enter its `emit` before the close the take handed off has entered, since the pass-over,
  the ordering and the closer's start run after the section, so that close can overlap its write
  (the SPEC-030/045 race, not #22). The emitter re-armed the sink, so it is owed a second close
  after its write, which invariant 5 already records as correct (SPEC-045).

**`Runtime.held` reads the marks too,** so a sink marked before the take decides is never taken at
all, and the soak's record is not filled with takes that are put straight back. That is an economy.
What closes #22 is the re-read after the withdrawal, which `held`'s earlier read cannot replace.
`held` still takes no `_state._lock`; the marks are read with none.

**The put-back goes through the existing routes**, in the take's own critical section, before any
close is handed off:
- `_CloseRegistry.put_back` for a sink alone, or `_put_back_ordered` where members were attached.
- Either way the put-back discharges the entry the take made and records nothing as closing.
- It is the route the soak records as a `PutBack` naming the take it undoes (SPEC-110), so the
  soak's record stays true to what the library did.

**The three take sites.**
- **`_close_owed`** calls `_CloseRegistry.take` for each sink it decided to take, then reads the
  marks, then puts back every marked one. A sink put back for a mark counts among the sinks the take
  left in the record, so SPEC-087's pass-over then passes over any taken sink lying beneath it.
- **The swap's stale loop**, in this order:
  1. take every stale sink it chose;
  2. re-read the marks, and put back each marked one with `_put_back_ordered`;
  3. put back every other taken stale sink that lies beneath a put-back sink, read from the graphs
     the swap already holds;
  4. only then build `keep` and `order`, and start any `release(…)`.

  So a marked stale sink is never handed off, and is left owed for a later call, as a sink a drain
  thread is inside already is.
- **The swap's fenced branch** reads the marks after its `take(previous, …)` and before its
  `release(…)`, and puts the sink back if it is marked.

Each re-read sits after the `_CloseRegistry.take` calls of its section, so a test can stand
between the withdrawal and the read by wrapping that method.

No lock site is added. Every new read and put-back runs inside a `_state._lock` section the take
already holds, so `tests/test_runtime_holder.py`'s `LOCK_SITES_AT_BASE` does not change.

#### Acceptance Criteria:

- [ ] `tests/test_model_cells.py::test_an_orphan_log_parked_after_its_owed_check_writes_after_the_close`
      runs without its `xfail` mark and passes: the sink is written twice, closed once after the
      second write, and `check_released` finds no write after the last close. With
      `_enter_orphan` and `_leave_orphan` made no-ops it fails at `CloseBroken:unreleased@1`.
- [ ] **The forced order, after the withdrawal.** A test wraps `_CloseRegistry.take`. After the
      real take returns, and before the take's section reads the marks, the wrapper releases a
      racer thread into `info()` outside a span to the taken sink and waits until the racer's
      mark is in `_state._inside`. The sink has no close entered before the racer's write, and
      the soak-style record shows a put-back of that take. With the re-read moved before the
      withdrawal, the same test sees a close enter before the write.
- [ ] **The forced order, before the withdrawal.** The same wrapper releases the racer **before**
      calling the real take, and parks it after its owed read hit, by a wrapper on
      `api._note_orphan_emit` that parks once the real call returns. It then calls the real take.
      The sink has no close entered before the racer's write. With `held` reading the marks and
      the re-read removed, the same test closes the sink under the write on every run.
- [ ] The swap's stale loop and its fenced branch each pass both forced tests. The first case is
      a no-worker `configure(sink=B)` displacing A. The second is a worker-path
      `configure(sink=B)` whose retarget answers `fenced` for A. In each, the racer resolves A
      (its `_ensure_sink()` returns A, parked by a wrapper there) before `configure()` is called,
      and is released inside the swap's take of A. A is not closed before the racer's write, and
      a later `shutdown()` closes it once after the write.
- [ ] §12's swap variant of #22 (SPEC-086) closes the first sink once, at count 2, on 7 of 7
      forced runs. The variant is an orphan log parked after its owed check, a displacing
      `configure(sink=…)` made and returned, the log released, then `shutdown()` and the exit
      drain.
- [ ] **Beneath a put-back sink, at both sites.** W is `MultiSink([M])`, with M also owed as a
      root. When `_close_owed` puts back a marked W, M is passed over. When the swap's stale loop
      puts back a marked W, M is put back too. In both cases M is not closed by that take and is
      closed once later, after W's close.
- [ ] `LOCK_SITES_AT_BASE` in `tests/test_runtime_holder.py` is unchanged, and `Runtime.held`
      acquires no `_state._lock`.
- [ ] Serves invariants 5 and 6: no take hands off a sink a mark names when it reads the marks, a
      late writer that misses the owed record is owed a second close, and no sink a
      log wrote to after a close is owed nothing (5), on `shutdown()`'s, the exit's and the swap's
      takes alike (6).

### FR-003: A sink marked by the caller's own thread is passed over at once; another thread's mark is waited for, within the one grace

#### Description:

**The caller's own mark (#20, its swap twin and its `flush()` twin).** A take can find a sink
marked by the thread making the call: the thread (`threading.get_ident()`) of the `shutdown()`,
the exit drain or the swap. It passes that sink over, leaves it owed, and never waits for that
mark, which cannot clear while the call runs.
- This covers a `shutdown()` or `configure(sink=…)` made from the sink's own `emit` or
  stop-signal setter on the orphan path, and from its own `flush()` under `log_foundry.flush()`.
- The sink is closed once by a later `shutdown()` or the exit, after that call returned.
- The same call made on the drain thread on the worker path leaves its sink to a later call too
  (`held` through `Worker.may_be_inside`), so the paths agree (invariant 6).

**Another thread's mark.** A first pass of a `shutdown()` or the exit drain is `_close_owed` with
`bystander_wait=True`: the first pass, and the retake after a decline. It passes over a sink
marked only by other threads. After its own closes and its bystander wait, it waits for **the
marks it saw** to clear.
- "The marks it saw" are the `_Mark` objects read at its take, by identity, so a later call's new
  mark does not extend the wait.
- The wait is idle and ends at the call's one `grace_end` (`_CloseRegistry._open_grace`, SPEC-078
  FR-002). That end is shared with every other graced wait of the call, so the call still spends
  one closer grace at most.
- A first pass that waited on a mark returns `True`, so the final pass follows and retakes the
  sink.
- A sink that the caller's own thread has also marked is not waited for, since its own mark will
  still be there at the final pass.

**The wake-up.** The waiter makes a `queue.SimpleQueue`, registers it in `Runtime._mark_waiters`,
then re-reads the marks. It loops:
1. if every mark it saw has left its thread's tuple, stop;
2. otherwise `get(timeout=…)` with what is left of the grace, stopping at the grace;
3. after a wake, drain the queue with `get_nowait` until it is empty, and go back to 1.

It unregisters in a `finally`. `_leave_orphan` writes its tuple first, then reads the table with no
lock, copies it to a tuple and puts one wake on each registered queue. Registering before the
re-read makes the pair safe: either the emitter's read finds the waiter and its `put` wakes it, or
the waiter's re-read finds the mark already gone. A `put` landing between the re-read and the `get`
stays in the queue, so no wake is lost.

**The first pass is not the last take** when it passed over a sink for another thread's mark. So
it does not set `op.drained` in the section where it decides that, as a first pass that waited on a
bystander does not. A sink change with no live worker made during that wait then declines, as
`_take_ahead` makes it decline during a bystander wait.

**A sink change never waits on a mark.** Its takes pass a marked sink over, whichever thread
marked it, and leave it owed for a later call, as they already do for a sink a drain thread is
inside. A wait there would put a lifecycle wait on a `configure()` for another thread's log,
inside the swap's budget, for a close the next `shutdown()` or the exit performs anyway.

#### Acceptance Criteria:

- [ ] **#20.** A sink's orphan `emit` that calls `shutdown(timeout=1)` returns from `info()` with
      no close of that sink entered while the `emit` ran. The sink is owed when `shutdown()`
      returns. It is closed exactly once, after the `emit` returned, by the next `shutdown()` made
      from outside the sink, and in a second case by the exit drain. With `emit` and `close`
      sharing a non-reentrant lock, `info()` returns within 5 s. At `a92095fc` the close runs
      inside the `emit` (`spec-116-item20.py`, 3 of 3).
- [ ] **#20's swap twin.** A no-worker `configure(sink=B)` made from A's orphan `emit` enters no
      close of A while the `emit` runs, and a later `shutdown()` closes A exactly once. At
      `a92095fc` A is closed inside its `emit` (`spec-116-item20-swap.py`, 3 of 3).
- [ ] **The `flush()` twin, own thread.** A sink whose own `flush()` calls `shutdown(timeout=1)`
      under `log_foundry.flush()` enters no close while that `flush()` runs, and a later
      `shutdown()` closes it exactly once. At `a92095fc` it is closed inside its `flush()`
      (`spec-116-flush-twin.py`, 3 of 3).
- [ ] **The `flush()` twin, another thread.** With thread U inside a sink's own `flush()` under
      `log_foundry.flush()` for 0.3 s, `shutdown(timeout=30)` on the main thread closes the sink
      exactly once. The close enters after U's `flush()` returned.
- [ ] The `shutdown()` in the first criterion takes no more than 0.1 s beyond the same call with no
      mark: it does not wait on its own thread's mark.
- [ ] **Another thread.** Thread U is inside A's orphan `emit` for 0.3 s, and
      `shutdown(timeout=30)` runs on the main thread. A is closed exactly once, its close entering
      after U's `emit` returned and before `shutdown()` returns. `shutdown()` returns within
      0.8 s of U's entry, and the process's CPU time over the wait is under 0.05 s.
- [ ] **The bound.** With U parked inside A's `emit` until released, `shutdown(timeout=30)`
      returns within `DEFAULT_CLOSER_GRACE` plus 0.5 s, with A unclosed and owed. With a
      bystander wait on another thread's close also in the call, the two waits together end
      within one grace plus 0.5 s.
- [ ] **Only the marks it saw.** U logs to A in a loop outside any span, each `emit` taking 0.2 s.
      The first pass's wait ends within 0.3 s of the end of the delivery it saw, not at the grace.
- [ ] **The wake-up's order.** The test replaces `_state._mark_waiters` with a `dict` subclass
      whose `__setitem__` first removes U's mark from `_inside`, writing the tuple as
      `_leave_orphan` would but making no `put`, and then stores the waiter. The wait ends at once.
      With the registration moved after the re-read, the same test waits out the grace.
- [ ] While a `shutdown()` with no worker waits on U's mark, a `configure(sink=C)` from a third
      thread declines as it does during a bystander wait, and `_state._take_ahead()` reads `True`.
- [ ] With U inside A's orphan `emit`, a `configure(sink=B)` on the main thread returns within
      its usual time, with no mark wait. A stays owed and unclosed, and a later `shutdown()`
      closes A exactly once after U's `emit` returned.
- [ ] Serves invariants 3, 5 and 6: the wait is idle and inside the call's one grace (3), a sink is
      closed after the call inside it rather than under it (5), and the orphan path and the sink
      flush leave a sink their own thread is inside to a later call, as the worker path does (6).

### FR-004: A sink still marked at the final take is left owed by `shutdown()` and closed by the exit

#### Description:

The final pass (`_close_owed(op, bystander_wait=False)`) never waits. It can find a sink still
marked by another thread, because that thread's call outlasted the grace or the thread began
another. What it does then is decided by `_Operation.exiting`, which `_shutdown_worker` sets from
its own `exiting` argument in the entry's critical section:
- **`shutdown()`** (`exiting` false) passes it over and leaves it owed. The next `shutdown()` or
  the exit closes it.
- **The exit drain** (`exiting` true) takes it and closes it, by Andrew's ruling of 2026-12-01.
  This holds for every final pass at exit, including one that runs only for FR-005's sinks.

At exit every frame of the main thread, on which `atexit` runs, has unwound, so a mark on the
exit's own thread can only be a leaked one (FR-001), and it never clears. The exit ignores marks on
its own thread: it neither waits for them nor passes a sink over for them, and takes such a sink in
its first pass as an unmarked one. Other threads' marks keep the wait and the final-take rule.

**What it costs, recorded.** Invariant 5's observable, "after `shutdown()`, every sink that
received an event has `close()` called on it", becomes false in four more cases, and invariant 5
records each as an exception. §13 gains one bullet, with a remedy for each:

1. **The caller's own mark** (FR-003): a `shutdown()` or `configure(sink=…)` made from a sink's
   own `emit`, setter or `flush()` on the caller's thread leaves that sink owed. *Remedy:* make the
   call from outside the sink's code. A later `shutdown()` or the exit closes it.
2. **Another thread's mark at `shutdown()`'s final take:** the sink is left owed. In a frozen
   serverless process, which never runs the exit, nothing closes it unless a later `shutdown()`
   does. *Remedy:* stop the threads that log outside a span before `shutdown()`, or have them log
   inside a span.
3. **A sink an orphan log reaches inside the final pass's own closes** (FR-005) is left owed for a
   later call or the exit. *Remedy:* do not log from a sink's `close()` to a sink that close
   configured; otherwise call `shutdown()` again.
4. **The exit's close of a sink another thread is still inside:** that thread's write lands on a
   closed sink, or is refused and counted. *Remedy:* stop daemon threads that log outside a span
   before the process exits, or have them log inside a span.
5. **A leaked mark** (FR-001): the sink is left owed by every later `shutdown()`, at once on the
   leaking thread and after its grace on any other, and closed by the exit, at once for a mark on
   the exit's own thread and after its grace for one on another. Nothing a caller does avoids it,
   short of not interrupting the library with an exception raised from a signal handler.

Invariant 6 records the difference at exit. The worker path leaves a sink an expired stop's drain
thread is inside unclosed at exit (SPEC-027 FR-004, decided final by SPEC-068); the orphan path
closes it. Invariant 3's recorded exception says `DEFAULT_CLOSER_GRACE` bounds only the wait for a
swapped-out sink's close. It now also bounds the wait for another thread's marked call, and the
sentence is corrected.

#### Acceptance Criteria:

- [ ] U logs to A in a loop outside any span, each `emit` taking 0.05 s. `shutdown(timeout=30)`
      returns within `DEFAULT_CLOSER_GRACE` plus 0.5 s. Over 50 runs, an overlap probe on A counts
      no close of A that enters while one of U's `emit` calls is inside A and A is not owed again.
      An `emit` that enters during a close is SPEC-045's accepted shape and is not counted, nor is
      a close that finds A owed again: U's log missed the owed record after the take and re-armed
      A, which a second close answers (FR-002's late writer). Where A is owed when
      `shutdown()` returns, a `shutdown()` made after U stops closes it exactly once.
- [ ] In a subprocess whose daemon thread logs to A in a loop outside any span when the main
      thread returns, the exit drain closes A exactly once: FR-005's trigger excludes a sink the
      call took, so no second pass reaches A. The close falls within `DEFAULT_CLOSER_GRACE` plus
      1 s of the drain's start. Whether a write lands after the close is printed and not asserted.
- [ ] **The exit's final pass that runs only for FR-005.** The setup:
      - A's close, inline in the first pass, calls `configure(sink=B)` and then releases thread U;
      - U logs to B in a loop outside any span, so its first log arms B and is recorded for
        FR-005;
      - the first pass waits on nothing, and no worker is stopped, so the final pass runs only
        for B;
      - U is inside B when the final pass takes.

      Run through `_shutdown_worker(exiting=True)`, B is closed. Run through `shutdown()`, B is
      left owed and unclosed. This distinguishes the ruling from a reading that closes a marked
      sink at exit only in a full final pass.
- [ ] `docs/invariants.md` invariant 5 records the five exceptions above, each naming SPEC-116 and
      §13, and states the frozen serverless case under the second.
- [ ] Invariant 6 records the difference at exit between the two paths. Invariant 3's recorded
      exception names the marked-call wait among what `DEFAULT_CLOSER_GRACE` bounds.
- [ ] `docs/architecture.md` §13 gains one bullet stating the five, each with its remedy, or
      saying that nothing a caller does avoids it.
- [ ] README states each of the five exceptions with its remedy, at these sites:
      - the paragraph that begins "`configure()` is still a startup call" lists them among its
        further exceptions;
      - the `shutdown()` table's *Closes the sink* row names them;
      - the bullets under "A call made from inside the library never waits on the call it is
        inside" gain one for a `shutdown()` or `configure(sink=…)` from a sink's `emit` or
        `flush()` on the caller's thread;
      - the paragraph *What happens to that background close when the process exits* (README
        :355-371 at `a92095fc`) says the 2 s grace also bounds the wait for another thread's log
        call outside a span.
- [ ] Serves invariants 3, 5 and 6: the final take adds no wait (3), every sink it leaves is still
      owed and closed by a later call or the exit, or is closed by the exit as before (5), and the
      one way the paths now differ at exit is recorded (6).

### FR-005: A `shutdown()` closes a sink an orphan log first reached during its own closes

#### Description:

#21 was measured at `a92095fc` (`spec-116-item21.py`). The scenario is `configure(sink=A)` and
`info()`, then a `shutdown()` whose `A.close()` calls `configure(sink=B)` and `info()`. When
`shutdown()` returns, `B.writes=1 B.closes=0` and B is owed, on the orphan path and on the worker
path alike; the exit drain closes it. The `info()` from inside the close arms B after the call's
first take. The final pass does not run, because `_shutdown_worker` runs it only when the first
pass waited or a worker built since the entry was stopped.

A traced call from the same place is closed by the same `shutdown()` on the orphan path, because it
builds a late worker, which does trigger the pass. SPEC-097 and SPEC-112 changed the re-entrant
`configure()` and `shutdown()` after #21 was measured; the re-measure shows they did not change
this.

**The trigger: a sink an orphan log reached after the call's first take, and that the call did not
take.** #21's B is exactly that. A sink this call took and an orphan log then re-armed stays owed,
as today. `tests/test_lifecycle_transitions.py::test_a_swap_inside_a_no_worker_drains_inline_close_declines_while_a_late_worker_may_come`
asserts exactly that: an A re-armed inside its own inline close is the one sink owed after the
`shutdown()`. A trigger on every arm after the first take would close A a second time there and
invert that test.

The bookkeeping for each `STOP` `_Operation`:
- `first_take`, set in the section of its first take that took anything;
- `took`, the sinks this call handed to a closer, keyed by `id` with the sink held, written in
  the same sections, so a put-back sink is not among them;
- `reached`, keyed the same way.

**`reached` is written by every `_note_orphan_emit` call, on both of its branches,** so a sink
already owed is recorded too: one a sink change armed during the call, which an orphan log then
writes through the fast path, is #21's shape as well.
- The locked branch writes inside its existing `_state._lock` section.
- The fast path first tests `_state._stops_running`, with no lock. Only when a stop is running
  does it copy that set to a tuple and store the sink into `reached` of each `STOP` whose
  `first_take` is set. Each store is one atomic dictionary store, and a sink already there is
  stored again, not appended, so `reached` stays as small as the set of sinks reached.
- No lock is added. The idle test costs about 20 ns, including the function call around it in
  `spec-116-mark-cost.py`, on the same machine under the same load as FR-001's figures.

**The pass.** `_shutdown_worker` runs its final pass when some sink in `reached` is not in `took`,
even when nothing else asks for the pass. When nothing else does ask (no wait, and no worker to
stop), the pass takes only those sinks, and only those still owed and not held. By FR-004, a sink
still marked is passed over by `shutdown()` and taken at exit. A sink a sink change armed during
the call that nothing wrote is left as today, for the exit: Andrew's ruling Q16 closes a
never-written sink at exit, never by `shutdown()`. When the pass also runs for another reason, it
takes every owed sink, as it does today.

**It runs once.** A sink an orphan log reaches inside the final pass's own closes is left owed for a
later call or the exit, and FR-004 records it. A loop would not end for a `close()` that configures
and logs to a new sink every time.

#### Acceptance Criteria:

- [ ] **#21.** The scenario: `configure(sink=A)`, an event, and a `shutdown()` whose `A.close()`
      calls `configure(sink=B)` and `info()`. When `shutdown()` returns, B has one write and one
      close, entered at count 1, and B is not owed. This holds on the orphan path and the worker
      path. The cells `reentrant-close-orphan-configure+info` and
      `reentrant-close-worker-configure+info` pass with no pin.
- [ ] **A sink this call took is not closed again.**
      `tests/test_lifecycle_transitions.py::test_a_swap_inside_a_no_worker_drains_inline_close_declines_while_a_late_worker_may_come`
      passes unchanged, at `a92095fc` and on the build's head. A is the one sink owed after the
      `shutdown()`, and is closed twice in all, both on the calling thread. With `took` ignored by
      the trigger, it fails at its `owed == ["A"]` assertion.
- [ ] **The fast path.** A's close calls `configure(sink=B)` and arms B by a route other than the
      orphan path: `_state._closes.arm(B)` under `_state._lock`, standing in for a sink change
      that arms. It then calls `info()`, which finds B owed and takes the fast path. That
      `shutdown()` closes B once before it returns. With the fast path's write to `reached`
      removed, B is left owed.
- [ ] A close that calls only `configure(sink=B)`, with no `info()`, leaves B unclosed by that
      `shutdown()` and not owed when it returns, on both paths, as at `a92095fc`
      (`spec-116-item21-swaponly.py`). A sink nothing wrote to is the exit's to close, never
      `shutdown()`'s (Q16).
- [ ] A close in the final pass that calls `configure(sink=D)` and `info()` leaves D owed when
      `shutdown()` returns, and the exit closes it exactly once.
- [ ] An orphan log before the call's first take adds no pass. A `shutdown()` whose only orphan log
      came before its entry makes the same number of `_state._lock` acquisitions as at
      `a92095fc`, and every pinned acquisition count in the suite is unchanged.
- [ ] Serves invariant 5: after `shutdown()`, a sink an orphan log first reached during that call's
      closes has had `close()` called on it.

### FR-006: The pins, the row and the record move with the fix

#### Description:

Ruling Q4 retires the soak's `orphan-write-after-close` row, and the model pins naming #21 and
#22, "through SPEC-099 FR-006's clearing machinery". That machinery is the closure
`tests/test_soak_future_edits.py` already rehearses on a copy of the tree (`closing_edit`, under
SPEC-099 FR-002 and FR-006). The closure has three steps:
- strike the orphan item and move it under `### Resolved`;
- remove the `ORPHAN_LATE_WRITE` row and its `orphan_late_write` predicate from
  `tests/soak_known.py`;
- remove the row's line from `CEILINGS` in `tests/soak_ceilings.py`.

That test proves the closure fails exactly `LIVE_CONTENT_TESTS`, the thirteen tests whose job is
the open item. The build applies the same closure to the real tree and retires those thirteen with
it. This is an ordinary reviewed pull request, not a clearing one: it changes the library and
`tests/soak_ceilings.py`, which no clearing pull request may.

**`FILED_NIGHTS` keeps its entry `46248424269-1`.** The PR queue clears a failed night only by its
own filing, and that night is within the 30 scheduled runs the queue reads, so removing the entry
would block the queue again. The entry's value names #22's headline, which is then a resolved item.
Nothing ties a filing's value to an open item (§12's *Nothing ties a `FILED_NIGHTS` value to a §12
lead*).

**Inverted assertions are found by running the suite, not by grep.** The census below came from
sweeps. The plan enumerates the tests each phase reddens by running the full suite after the phase
lands, and every one is rewritten or retired in that phase, with the list in the delivery doc. A
test that reddens only because a later phase's piece is not yet built (the wait, or `exiting`) is
recorded in that phase's list and carried to the phase that builds the piece, not rewritten twice.

**The census.** These are the sites that state the behaviour, found by sweep at `a92095fc`, with
the gaps the spec review found added. The sweeps and the dispositions are in `spec-116-census.md`
beside the measurement scripts. The build re-runs the sweeps on its head, since the sites named
under a ruling are a starting point, not a census.

- **Decisions rewritten in place,** each with a dated History entry naming SPEC-116, Q4 and the
  ruling of 2026-12-01:
  - `pipeline/a-worker-guard-asks-one-of-three-questions-and-the-set-is-enforced-rather-than-remembered.md`:
    its fence says `held` reads thread liveness for the close; it now reads the marks too.
  - `pipeline/a-shutdown-waits-for-a-swap-in-flight-to-decide-and-a-swap-releases-only-what-the-record-owes.md`:
    *The orphan-log sliver* bullet is struck as closed.
  - `working-rules/the-model-gates-its-close-count-only-where-one-caller-makes-it-exact-and-soaks-it-under-concurrency-on-request.md`:
    the paragraph calling a write whose log passed its owed check "the race of §12's orphan-log
    item", and the paragraph saying every take site asks `held`, and naming which routes make a
    put-back, since a mark's put-back is now one the concurrent half makes.
- **A new pipeline decision,** one file. It states:
  - a call on the caller's thread marks the sink it is inside;
  - a take reads the marks after its withdrawal and puts a marked sink back;
  - the caller's own mark is passed over, and another thread's is waited for within the one
    grace;
  - the exit closes what is still marked.

  Its body carries:
  - the order argument;
  - the reentrant wake-up and why an `Event` was refused;
  - the rejected re-arm (34 cells red for SPEC-097, because a re-arm cannot tell a write after the
    close from one before it);
  - the ruling of 2026-12-01 and the alternative it set aside;
  - the twin difference at exit;
  - the excluded leaked-mark window.
- **Decisions read and left unchanged:**
  - `pipeline/one-lifecycle-owner-…`
  - `pipeline/lifecycle-state-has-one-holder-runtime-and-state-observes-it.md`
  - `pipeline/a-swap-keeps-the-sinks-the-graph-it-installs-holds-and-one-decision-closes-a-sink-once.md`
  - `pipeline/the-close-is-once-only-…`
  - `pipeline/every-accepted-event-…`, whose accept-path fence FR-001 keeps
  - `pipeline/an-expired-shutdown-is-final-…`
  - `sink-lifecycle/a-sink-holds-one-stop-signal-of-its-own-…`
  - `sink-lifecycle/a-terminal-shutdown-and-a-captured-sink-are-both-reported-not-prevented.md`
  - `working-rules/a-red-adversarial-cell-is-pinned-…`
- **Invariants:**
  - 3, 5, 6 and 12 change as FR-004 names.
  - The *Guarded* lists of invariants 4 and 5 gain the new tests.
  - Invariant 5's "except in the cells and the reproduction pinned to … open items" loses "and the
    reproduction".
- **`docs/architecture.md`:**
  - the §9 *Moment* table row for `held`, and the paragraph saying `held(sink)` asks whether the
    worker's thread is alive;
  - §12's three items, moved under *Resolved*;
  - FR-004's §13 bullet.
- **README:** FR-004's four sites.
- **Docstrings in `src/`:**
  - `_note_orphan_emit`: the paragraph calling a stale hit reachable only when an emit races a
    close, and *A sink a setter released is armed again*;
  - `rearm_if_released`, `Runtime.held`, `Runtime._FORK_SKIP`;
  - `Runtime._take_ahead`: its "a sink armed since … is taken by nothing in that call";
  - `_Operation`: `drained`;
  - `_CloseRegistry.take` and `_CloseRegistry.put_back`: who calls them, and that a mark's
    put-back is a caller;
  - `_close_owed`: the take, the pass-over and the wait;
  - `_shutdown_worker`: when the final pass runs, and its round and call counts;
  - `_swap_sink`: its take paragraphs;
  - `_flush_live_sink` and `_clear_after_fork`.
- **Tests:**
  - `tests/soak_known.py`: the row, the predicate, and the module docstring's paragraphs about the
    late-write row.
  - `tests/soak_ceilings.py`: the ceiling and its docstring sentences.
  - `tests/test_soak_known.py`: `LIVE_LATE_WRITE`, the twelve of `LIVE_CONTENT_TESTS` that live
    there, and `duplicate_names`'s docstring example, which names this row and its ceiling.
  - `tests/test_soak_future_edits.py`: `test_closing_the_orphan_item_costs_only_its_own_rows_tests`,
    `closing_edit`, `ORPHAN_LEAD`, `LIVE_CONTENT_TESTS`, `_orphan_open`, the orphan half of
    `_closed_costs`, and the module docstring's sentence on that edit.
  - `tests/model_pins.py`: the two pins.
  - `tests/test_model_oracles.py`: the pin counts.
  - `tests/test_model_cells.py`: the reproduction (FR-002).
  - `tests/test_stable_stop_signal.py` (FR-001) and `tests/test_lifecycle_inventory.py` (FR-001).
  - `tests/test_runtime_holder.py:390`: the literal `Runtime._FORK_SKIP` tuple.
  - `tests/test_fork_roster.py`: `_EMPTIED_IN_CHILD` (line 73) gains the two attributes
    `_clear_after_fork` empties, and the `_with_fork_skip` corpus cases (lines 384-395) name the
    full tuple.
  - `tests/conftest.py:690-712`: the per-test reset clears `_inside` and `_mark_waiters`.
  - `tests/test_reentrant_stop_signal.py`: `_ROWS` (lines 400-423) and the docstrings that say a
    sink is "closed twice". Its rows of a setter that shuts down or changes the sink on the orphan
    path now leave that sink to a later call; the suite run decides which rows move.

#### Acceptance Criteria:

- [ ] `tests/soak_known.py`'s `KNOWN` is `(STARVED_INSTANT_CALL,)`, and neither
      `orphan_late_write` nor `ORPHAN_LATE_WRITE` appears in `tests/`. `CEILINGS` has no
      `orphan-write-after-close` key, and `FILED_NIGHTS` is unchanged. These pass:
      - `tests/test_model_soak_workflow.py::test_every_known_shape_names_an_open_item`
      - `tests/test_soak_future_edits.py::test_splitting_the_timing_item_keeps_the_row_open`
- [ ] The test names collected by the runner (`pytest --collect-only -q`) on the build's head are
      compared with those at `a92095fc`. The head loses exactly the thirteen of
      `LIVE_CONTENT_TESTS` and gains only this spec's new tests. The diff of the two lists is in
      the delivery doc.
- [ ] Each phase's full-suite run, after the phase lands, lists the tests that phase reddened. Each
      is rewritten or retired in that phase, or carried to the phase whose piece it waits on, and
      the delivery doc gives the lists. Every row of
      `tests/test_reentrant_stop_signal.py`'s `_ROWS` that changes is among them, with its new
      expected string.
- [ ] `tests/model_pins.py`'s `PINS` holds only `fork-mid-swap`, and
      `test_the_table_and_the_pins_hold_these_counts` asserts one pinned cell and 636 unpinned.
- [ ] `docs/architecture.md` §12 strikes #20, #21 and #22 under `### Open`, each followed by
      `→ **closed by SPEC-116**; struck and moved under *Resolved*`, and *Resolved* carries each
      in full with a **Closed by** sentence. The double-announcement item stays under `### Open`.
- [ ] Each decision named for rewriting has its fence and body corrected, with a History entry
      dated on the build day naming SPEC-116. The new decision file exists with its fence, body
      and History. `sh scripts/gen-index.sh` leaves the tree clean afterwards.
- [ ] `git grep -n "stale hit is reachable only when an emit races a close" src/` returns nothing,
      and each docstring the census names says what the code now does.
- [ ] `docs/release-notes/v1.3.2.md` gains two entries. The *Fixed* entry covers the three items
      and the `flush()` twin. The *Changed* entry states points 1 to 4 of *What a caller will
      notice*, including the longer `shutdown()` and exit, bounded by the closer grace, and the
      frozen serverless case.
- [ ] Serves invariant 5: the model's late-write and never-closed rules gate the orphan path with
      no row or pin excusing #21 or #22.

---

## Data Model

```python
# src/log_foundry/_lifecycle.py

class _Mark:
    """One call a thread is inside on the caller's thread; new per call, compared by identity."""
    __slots__ = ("sink",)
    sink: Sink

class Runtime:
    _FORK_SKIP = ("_owned", "_signals", "_signal_events", "_inside", "_mark_waiters")
    _inside: dict[int, tuple[_Mark, ...]]            # thread ident -> marks, innermost last;
                                                     # written only by the owning thread, no lock
    _mark_waiters: dict[int, queue.SimpleQueue[None]]  # id(op) -> the queue a waiting STOP reads

    def held(self, sink: Sink) -> bool: ...          # + any thread's mark names this sink
    def marked_by(self, sink: Sink) -> tuple[tuple[int, _Mark], ...]: ...  # (ident, mark) pairs,
                                                     # read from tuple(self._inside.items())

class _Operation:
    exiting: bool                    # set from _shutdown_worker(exiting=...) in the entry section;
                                     # the final take closes a sink another thread marked only when
                                     # True (FR-004)
    first_take: bool                 # set in the section of the STOP's first take that took
    took: dict[int, Sink]            # sinks this STOP handed to a closer (not those put back)
    reached: dict[int, Sink]         # sinks _note_orphan_emit reached after first_take (FR-005)
```

## API / Interface Contract

```python
# src/log_foundry/_lifecycle.py, private
def _enter_orphan(sink: Sink) -> _Mark: ...    # no lock
def _leave_orphan(mark: _Mark) -> None: ...    # no lock; tolerates a missing key or entry; one
                                               # SimpleQueue.put per registered waiter, none
                                               # when the table is empty

# src/log_foundry/api.py, _log's orphan branch
sink = _ensure_sink()
mark = _lifecycle._enter_orphan(sink)
try:
    _note_orphan_emit(sink)
    delivery = _engine.run_delivery(...)       # or sink.emit([event])
    ...
finally:
    _lifecycle._leave_orphan(mark)

# src/log_foundry/_lifecycle.py, _flush_live_sink
for sink in pending:
    mark = _enter_orphan(sink)
    try:
        if released(sink):
            continue                           # a stop is closing it or closed it
        flush_sink(sink)
    ...
    finally:
        _leave_orphan(mark)
```

No public name, signature or `Health` field changes.

## Configuration / Environment

None.

## File & Folder Structure

```
src/log_foundry/
├── api.py                 # the mark around _note_orphan_emit and the delivery
└── _lifecycle.py          # _Mark, _enter_orphan, _leave_orphan, held, the three takes, the wait,
                           # exiting, first_take, took and reached, _flush_live_sink's mark,
                           # _clear_after_fork
tests/
├── test_orphan_mark.py    # FR-001 to FR-005's new tests (one module; the plan may split it)
├── soak_known.py, soak_ceilings.py, test_soak_known.py, test_soak_future_edits.py
├── model_pins.py, test_model_oracles.py, test_model_cells.py
├── test_stable_stop_signal.py, test_lifecycle_inventory.py, test_runtime_holder.py
├── test_fork_roster.py, test_reentrant_stop_signal.py, conftest.py
docs/
├── architecture.md, invariants.md, README.md (repository root)
├── decisions/pipeline/<new decision>.md, and the three rewritten decision files
└── release-notes/v1.3.2.md
```

## Implementation Phases

### Phase 1: The mark and the order (FR-001, FR-002)

- Write FR-001's and FR-002's tests and watch each fail at `a92095fc` for the reason it names.
  These include both forced-order variants, the swap twins, the reentrancy child and the copy
  test.
- Add `_Mark`, `_enter_orphan`, `_leave_orphan` and the two `Runtime` attributes. Add their
  `_FORK_SKIP` names, the inventory rows, the fork roster's entries, the per-test reset and the
  fork handling. Mark `api._log` and `_flush_live_sink`.
- Make `held` read the marks. Add the post-withdrawal re-read and put-back to the three take sites,
  with the stale loop in FR-002's order. Unpin the reproduction and run the mutants FR-002 names.
- Close #22's record in the same phase, since the phase closes #22 and its forced soak test
  reddens here: apply the closure `closing_edit` rehearses to the real tree (the row, its
  predicate and ceiling, `LIVE_CONTENT_TESTS`), remove the `orphan-write-after-close` pin, and
  move #22 under *Resolved*.
- Run the full suite and rewrite or retire what it reddens.

### Phase 2: Whose mark, the wait and the residual (FR-003, FR-004)

- Write the #20 tests and their twins, the bound, wake-up and residual tests, and the exit
  criterion that distinguishes the two readings. Watch them fail.
- Add the caller's-own-mark rule, the waiter table and its queue, the idle wait inside the one
  grace, the `op.drained` rule, `exiting`, and the exit's final take.
- Rewrite invariants 3, 5 and 6, the §13 bullet and the README sites.
- Run the full suite and rewrite or retire what it reddens.

### Phase 3: #21 (FR-005)

- Write the #21 tests on both paths, the fast-path test and the took-and-re-armed test. Watch the
  cells stay red at their pin until the change, and the transitions test stay green throughout.
- Add `first_take`, `took` and `reached`, the two `_note_orphan_emit` writes and the restricted
  final pass. Remove the `orphan-arm-in-close` pin, whose cells go green here.
- Run the full suite and rewrite or retire what it reddens.

### Phase 4: The record (FR-006)

- Diff the collected test names against `a92095fc` (the closure and the two pins went in Phases 1
  and 3).
- Re-run the census sweeps on the head, correct every docstring and decision it names, write the
  new decision, and regenerate the indexes.
- Write the release-note entries. At completion, move #20 and #21 under *Resolved* (#22 moved in
  Phase 1).

## Revision history

- **2026-12-01, drafted** against `a92095fc`, from the triage page's §1 rows #20 to #22, ruling Q4
  and §4. Measured first: the three items, the swap twin of #20, and the mark's cost. The
  measurement scripts and the census are kept outside the repository with the session's notes. The
  double-announcement item was reproduced on both paths and filed under §12's `### Open` in the
  same commit.
- **2026-12-01, revised after the spec review.**
  - **The blocker.** The draft woke a waiting stop with `Event.set`, which takes a non-reentrant
    lock on the accept path. A handler or finalizer that logs inside it would re-enter and hang.
    The wake-up is now `SimpleQueue.put`, with a reentrancy criterion.
  - **The exit residual.** Andrew ruled "Close anyway" on the exit half; the `shutdown()` half was
    the question's stated premise. Every sentence that left the choice open is gone, and the
    exit's final take is driven by `_Operation.exiting`, with a criterion telling the two readings
    apart.
  - **FR-005's trigger** narrowed to sinks reached after the first take that the call did not take,
    which keeps `test_lifecycle_transitions`'s re-armed A owed. It now also records the fast path,
    so a sink a sink change armed and an orphan log then wrote is closed too.
  - **The `flush()` twin** of #20 (measured 3 of 3 by the reviewer) is marked as well.
  - **The rest:**
    - the swap's stale-loop put-back order, and W/M at that site;
    - a second forced-order variant, and swap twins that resolve A first;
    - the wake-up's injection pinned to the registration store;
    - the overlap probe narrowed to a close entering inside an emit;
    - each §13 exception given its remedy, and the frozen serverless case stated truthfully;
    - unguarded sinks added to the exit's risk list;
    - tuple copies for every lock-free iteration;
    - the leaked-mark window, excluded and recorded;
    - five census gaps, and a suite run per phase to find inverted assertions.
- **2026-12-01, corrected from the plan review** (the coordinator's dispositions S2, S3 and S6):
  - the `flush()` twin re-reads the owed record after its mark and skips a sink a stop already
    took, counting it as nothing to flush (FR-001 and the API section), since its own read of the
    record precedes the mark;
  - #22's record closes in Phase 1 with the fix, and #21's pin in Phase 3, since each phase
    retires what it reddens; Phase 4 keeps the rest of FR-006;
  - the exit criterion's close count is exactly once, FR-005's trigger excluding a sink the call
    took;
  - the reentrancy test's `Event` case is bounded at 3 s;
  - a test that reddens only for a later phase's piece is carried to that phase.
- **2026-12-01, corrected from the first diff review.** The FR-004 premise that the caller's own
  thread is never marked at exit was false for a leaked mark: the exit runs on the main thread,
  where signals are delivered, and it passed such a sink over as its own, so it was never closed.
  The exit now ignores marks on its own thread and takes such a sink at once; FR-001's leaked-mark
  paragraph, FR-004's premise and its fifth case say so.
- **2026-12-01, corrected from the system-frame diff review.** FR-002's order rules out #22's late
  write, not every overlap: a late writer that misses the owed record re-arms the sink and may
  overlap the close the take handed off (the SPEC-030/045 race), owed a second close; FR-002's
  text and FR-004's overlap criterion say so. The `flush()` twin skips a sink the library has closed
  or is closing (`released`), not one the owed record no longer names, since a ceded sink is still
  live. Two items are filed under §12 and named in Out of Scope.
