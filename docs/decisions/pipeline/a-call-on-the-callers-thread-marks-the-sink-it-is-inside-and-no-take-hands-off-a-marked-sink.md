---
type: Decision
title: "A call on the caller's thread marks the sink it is inside, and no take hands off a marked sink"
description: "a log outside a span, and the sink flush `flush()` makes, mark the sink on their own thread with no lock; every take reads the marks after its withdrawal and puts a marked sink back; the caller's own mark is passed over and never waited for, another thread's is waited for within the call's one closer grace, and at the final take `shutdown()` leaves a still-marked sink owed while the exit closes it (SPEC-116)"
---

**The orphan path's inside-emit mark.** A log outside any span delivers on the caller's own thread,
and nothing told a closer that the delivery was still inside the sink, so a `shutdown()` or a sink
change could close it under the write (§12 #20, #22). `api._log`'s orphan branch now calls
`_lifecycle._enter_orphan(sink)` after `_ensure_sink()` and before `_note_orphan_emit`'s owed
check, and `_leave_orphan` in a `finally` that covers the check, the delivery and the `emit`
fallback. `_flush_live_sink` marks each sink flush it makes on the caller's thread, then re-reads
the owed record and skips a sink a stop already took, since its own read of the record comes
before the mark. `Runtime._inside` maps each thread to a tuple of `_Mark` objects, one per call,
innermost last; only the owning thread writes its key, each write replaces the tuple whole, and a
reader copies the items to a tuple first, so no lock is needed.

**The order is the requirement.** The emitter writes its mark, then reads the owed record. A take
withdraws the sink, then reads the marks, then puts back a sink a mark names, in the same critical
section and before any close is handed off. If the mark was written before the take's read, the take
sees it and puts the sink back; if after, the emitter's owed read follows the withdrawal, misses,
and arms the sink again behind the take's section. That late writer may enter its `emit` before the
close the take handed off has entered, since the pass-over, the ordering and the closer's start run
after the section, so the close can overlap its write: the SPEC-030/045 race, not #22. No close is
lost, because the late writer re-armed the sink and is owed a second close after its write
(invariant 5, SPEC-045; the system-frame review's `f1`). The take rules out the late write #22 was,
a write after the last close with nothing owed, and not every overlap. `Runtime.held` reads the
marks too, but that is an economy, keeping a marked sink out of the take at all; the read after the
withdrawal is what closes the window, and `held`'s earlier read cannot replace it. The three take
sites are `_close_owed`'s, the swap's stale loop and its fenced branch. The stale loop takes every
chosen sink, reads the marks, puts back each marked one and every taken sink beneath it, and only
then builds its keep and order and starts a release.

**Whose mark it is decides what the take does.** A sink marked by the thread making the call (a
`shutdown()` or `configure(sink=…)` from the sink's own `emit`, setter or `flush()`) is passed over
and left owed, never waited for, since that mark cannot clear while the call runs; the worker path
already left such a sink to a later call through `Worker.may_be_inside`. A sink marked only by other
threads is waited for by a `shutdown()`'s or the exit drain's first pass, for the marks it saw, by
identity, idly and within the call's one closer grace, and then retaken. A sink change never waits
on a mark: it passes the sink over and leaves it owed, as it does for a sink a drain thread is in.

**The wake-up is reentrant.** A waiting stop registers its own `queue.SimpleQueue` in
`Runtime._mark_waiters` by a subscript store, then re-reads the marks; `_leave_orphan` writes its
tuple, then reads the table with no lock and puts one wake on each queue. Either the emitter finds
the waiter or the waiter's re-read finds the mark gone. **An `Event` was refused**: `Event.set`
takes a non-reentrant `Condition(Lock())`, so a signal handler or finalizer that logs outside a span
while `set` holds it re-enters `_leave_orphan`, calls `set` on the same event and hangs, which the
spec review reproduced; `SimpleQueue.put` is documented reentrant.

**The rejected re-arm.** Re-arming the sink once the delivery returns was prototyped for SPEC-097
and turned 34 cells red (`CloseBroken:repeat@1` on 26, `repeat@2` on 8), because a re-arm cannot
tell a write after the close from one before it. A mark a take consults can.

**At the final take, `shutdown()` and the exit differ** (Andrew's ruling of 2026-12-01, "Close
anyway"). A sink another thread is still inside when the grace runs out, or is inside again by the
final take, is left owed by `shutdown()` for a later call or the exit, and closed by the exit
drain, after its wait; `_Operation.exiting`, set in the stop's entry section, decides. The
alternative, leaving it unclosed at exit, would lose everything its `close()` flushes or releases
for any process with a daemon thread logging at that instant, whose later events die with the
interpreter moments later whatever the library does. This is the one way the twin paths now differ
at exit: the worker path leaves a sink an expired stop's drain thread is inside unclosed (SPEC-027
FR-004, decided final by SPEC-068).

**A sink an orphan log first reaches during a `shutdown()`'s closes is closed by it** (#21). Each
stop records, after its first take that handed a sink off, every sink an orphan log reaches
(`reached`) and every sink its takes handed off (`took`); the final pass runs once for a sink
reached and not taken, which keeps a sink the call took and an orphan log re-armed owed, as before.

**A leaked mark is excluded rather than closed.** An asynchronous exception landing between
`_enter_orphan`'s store and the `try`, or inside `_leave_orphan` between its read and its store,
leaves the mark for good: a later `shutdown()` leaves the sink owed, at once on the thread that
leaked it and after its grace on any other. The exit closes it, at once for a mark on its own
thread, the main thread, where signals are delivered and whose every frame has unwound by then, so
the exit ignores marks on its own thread, and after its grace for a mark on another thread (the diff
review's reproduction; until then a mark leaked on the main thread was never closed). The window is
a few bytecodes with no call in it, excluded as `_shutdown_worker` excludes its own. Free-threaded
builds are declined: the order argument rests on the interpreter lock making each dictionary read
and write atomic and ordered.

The five cases this leaves, each with its remedy, are invariant 5's and `architecture.md` §13's.

## History

### 2026-12-01

- **Refined** the same day, from the system-frame diff review: the order rules out #22's
  late write, not every overlap; a late writer that misses the owed record re-arms the sink and is
  owed a second close.
- **Refined** the same day, from the first diff review: the exit ignores marks on its own
  thread, which can only be leaked ones, and takes such a sink at once.
- **Settled** by SPEC-116, on Andrew's ruling Q4 of 2026-11-30 (build the inside-emit mark a
  closer's take consults) and his ruling of 2026-12-01 ("Close anyway" at the exit's final take).
