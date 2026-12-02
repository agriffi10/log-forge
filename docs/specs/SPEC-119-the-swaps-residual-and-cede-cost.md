---
type: Spec
id: SPEC-119
title: "The Swap's Residual and Cede Cost"
description: "Closes four open items in architecture.md §12 about a sink change that races a shutdown() or an orphan log: the sink a withheld change installs stays owed but owes no close of its own until something writes it, so it is no longer closed a second time at one write count, every cede attaches a written member beneath a caller's wrapper so it is closed after its last write, the swap's stale take takes only the sinks it read, and the concurrent-callers test asserts its last caller's outcome, for every caller who changes the sink while the library is stopping or logging."
spec_status: Completed
depends_on: [SPEC-087, SPEC-097, SPEC-098, SPEC-099, SPEC-101, SPEC-108, SPEC-110, SPEC-111, SPEC-112, SPEC-116, SPEC-117]
arc: section-12-triage
arc_order: 8
---

## Overview

A `configure(sink=…)` that races a `shutdown()` on another thread can have the sink it installs
taken and closed by that `shutdown()` before the change decides. SPEC-097 marks such a change
*withheld* so that it does not arm the closed sink again, and SPEC-108 keys the withhold: the
change arms nothing where the marking take saw the worker it retargets already retired, or where
the retarget declined. In every other withheld case the change still arms the sink it installs,
because something may still write it, and so the sink can be closed a second time at the same
write count. Three open items in `docs/architecture.md` §12 (`### Open`) come from that arm and
from the window in which a swap reads graphs with no lock held. They are found by their bold
headlines (each item's `#` on the triage page in brackets):

1. *A sink change a shutdown withheld still arms the sink it installs where the marking take did
   not see the worker retired or its section cedes a kept sink, so that sink can be closed a
   second time at the same write count* (#37). Two cases: **the residual**, where the take saw no
   worker or saw it unretired and the worker then writes nothing to the sink, and **the cede
   cost**, where the change's section cedes a kept sink into the graph it installs and so arms
   that graph's root, which the stop already closed.
2. *A written member beneath a caller's wrapper that does not forward its close, armed after a
   swap read the graph, is never closed* (#38).
3. *The overlap SPEC-101's FR-002 removes returns in the swap's unlocked graph-read window* (#61).

A fourth item is inherited from SPEC-116's review: *`test_concurrent_callers_over_seeds` does not
assert its last caller's outcome*.

This is Spec C of `docs/audits/2026-11-30-section-12-triage.md`, the eighth spec of the arc
`section-12-triage`. Andrew's ruling Q12 of 2026-11-30 asks for a fix that makes the second close
go away, rather than a `KNOWN` soak row or red nights filed by hand, and lets this spec take #38
and #61, which share the swap's unlocked read window. **The design reaches #38 and #61, and this
spec closes both here**, so Spec R records neither in §13.

**Measured on `main` at `11508cdd`** (2026-12-01, by the session that designed this spec). The
SPEC-108 probes in `docs/audits/2026-11-14-probes/verification/` no longer run as written: their
`close_owed` wrapper lacks SPEC-116's `only=` keyword, so the stop thread raises `TypeError` in its
final pass. Copies whose wrapper passes the keyword through give:

| Probe | Exit | Shape |
|---|---|---|
| `spec108_residual_no_write.py` | 1 | S1 closed at counts `[1, 1]`: the residual |
| `spec108_cede.py` (worker, forwarding) | 1 | W closed `[1, 1]`, K `[1, 2, 2]`: the cede cost |
| `spec108_cede.py noforward` | 1 | W closed `[1, 1]` |
| `spec108_cede.py no-worker [noforward]` | 2 | premise fails: the stop's SPEC-116 final pass now closes K itself, so the change finds nothing to cede. The form is still reachable, and `test_a_withheld_no_worker_change_that_cedes_arms_the_holder` forces it |
| `spec108_joins.py fenced` / `declined` | 1 | R closed `[1, 1]`: the cede cost |
| `spec108_joins.py fenced noforward` / `declined noforward` | 3 | K written and never closed: #38 |

**The obvious fix fails, and that is why this spec keeps the installed sink owed.** Leaving the
installed sink unowed after a withhold, and having the worker re-arm it when it next writes, was
built and measured (prototype 1: `Worker._emit` calls `rearm_if_released(self.sink)` after
`offer_once`, and a withheld change arms nothing unless it cedes). The residual probe exits 0, but
the full suite fails
`tests/test_shutdown_mid_swap.py::test_no_close_of_a_sink_beneath_a_withheld_changes_sink_overlaps_the_workers_write`
in both rows, `3a` and `3c`. With the installed sink B unowed, a sink K owed as a root beneath B is
closed by the swap's stale loop (3a) or by the closer's pass-over (3c) under the worker's write
through B, because both decide "in use" from the owed record. That is SPEC-108's stated reason for
keeping the arm, and it holds.

**The chosen design: a withheld arm** (prototype 2, measured). Where a withheld change arms the
sink it installs today, it records a *withheld arm* instead. The record still owes the sink, so
every reader of "in use" keeps its answer. But the sink owes no close of its own until something
writes it, and the kept sinks the section cedes are recorded with it. A writer turns a withheld
arm into an ordinary arm before it writes. A take that takes the sink while its withheld arm
stands closes the recorded members in the sink's place and not the sink. Prototype 2 made that
substitution in `_close_owed` only. All seven probe forms came out clean: S1 closed `[1]`; W
`[1]` with K `[1, 2]`; R `[1]` with K `[1, 2]` or `[2]`. Rows 3a and 3c passed. The full suite,
run with `-n 10`, failed ten tests, all expected: six in `test_shutdown_mid_swap.py` that pin the
cede cost's double close (`len == 2`, now 1), and four rosters that must classify the new record
and the worker's new predicate. The design notes and both prototypes are kept outside the
repository with the session's notes (`spec-119-design.md`).

## What a caller will notice

1. **A sink a racing `shutdown()` closed is not closed again with nothing written between.**
   Today, in the residual and cede-cost orders, a `configure(sink=…)` racing a `shutdown()` on
   another thread leaves the sink it installs to be closed a second time, at the same write count,
   by a later `shutdown()` or the exit. After this spec it is closed once, unless something writes
   it afterwards, which owes it a second close after that write (SPEC-045). The README's
   sentence that a sink can be closed "a second time with nothing written between" in such a race
   no longer describes the library.
2. **A member beneath a wrapper of the caller's that does not forward its close is closed.** When
   the library first writes the member after a `configure()` read that wrapper's graph, today it is
   never closed; after this spec the library closes it after its last write.
3. **No two closes of one sink run at once in the swap's graph-read window.** Today a member and
   its caller's wrapper armed after the swap's read can be closed concurrently; after this spec
   they are left for a later call, which orders them.

No public name, signature or `Health` field changes.

## Scope

### In Scope

- **FR-001, the withheld arm (#37's residual and cede cost).** Where a withheld change arms today,
  it records a withheld arm, with the kept sinks its section cedes and the marking take's entry.
  The arm stands only while that take has handed the sink to a closer, and a later cede of the
  sink folds it into its new holder. SPEC-108's arm-nothing keys are unchanged.
- **FR-002, writers turn a withheld arm ordinary.** The worker arms the sink it is about to deliver
  a batch to, on each attempt, when the record does not owe it or owes it only withheld. The orphan path's owed
  check and `rearm_if_released` read "owed and not withheld". An ordinary arm drops the withheld
  arm.
- **FR-003, the takes settle a withheld arm.** `_close_owed`'s take, the swap's stale loop and the
  swap's fenced branch close the recorded members in the sink's place, never the sink. Put-backs,
  `flush()`, `health()`, a forked child and the model's and soak's record are stated.
- **FR-004, every cede attaches its written member (#38).** A ceded member the library has written
  that lies beneath a caller's wrapper in the installed graph is attached to its closest one, a
  member armed after the swap's graph read included.
- **FR-005, the stale take takes only what it read (#61).**
- **FR-006, the record.** §12's four items move under *Resolved*; invariant 5's recorded exceptions
  for them are struck; every pin and docstring naming them moves; the four SPEC-108 probes run
  again; `test_concurrent_callers_over_seeds` asserts its last caller's outcome; a model-test
  sighting is added to §12's loaded-run item; the pending release notes gain an entry.
- **#38 and #61 are closed here, not recorded.** The design reaches both, so neither goes to §13,
  and Spec R's fallback for them does not run.

### Out of Scope

- **`shutdown()`'s two not-decided lines** (§12, *`shutdown()`'s two not-decided lines can each
  still overstate*), and `_Operation.withheld_saw`'s role in `_announce_unsettled`. `withheld_saw`
  stays as it is. FR-001 removes the second close that item's cede-order paragraph describes (R
  "closed a second time, in sequence"), so FR-006 corrects that one sentence and leaves the item
  open, with its five orders, for its own spec.
- **SPEC-108's arm-nothing keys** (`declined`; a marking take that saw the worker retired; no
  cede). They arm nothing, as today.
- **`_CloseRegistry._written` and `_after` holding a sink strongly** (§12, *`_CloseRegistry._written`
  and `_after` hold a sink strongly when its type cannot be weakly referenced*). The new record
  holds a sink the same way only while its withheld arm stands, and FR-003 settles or drops it.
- **A `KeyboardInterrupt` in `release()`'s preamble** (§12, *A `KeyboardInterrupt` in `release()`'s
  preamble leaves a taken entry in flight for good*). A settle hands nothing to `release()`.
- **The flake of `test_the_sequential_driver_holds_the_state_table[seed3]`.** FR-006 records it as
  a sighting on §12's loaded-run item; the test change that closes it is not made here.
- **`flush()` writing a sink a writer re-armed after its close.** `_flush_live_sink` skips a sink
  `released` names (SPEC-116), withheld or not; that is unchanged.
- **A finding outside these items goes into §12 unfixed.** The build files it as a new open item
  and does not fix it, even when the fix is one line.
- **Editing published release notes.** `docs/release-notes/v1.3.0.md` and `v1.3.1.md` describe
  their tags.
- **Completed specs and their delivery docs**, which describe the residual and the cede cost as
  history.

---

## Functional Requirements

### FR-001: A withheld change records a withheld arm, not an arm

#### Description:

**Where it applies.** `_swap_sink` arms the sink it installs, R, in two places. On the worker
branch it arms when `joins` is non-empty or the change is not withheld on SPEC-108's keys
(`declined`, or `op.withheld_saw is worker`). On the no-worker branch it arms when the change is
not withheld or `joining` is non-empty. A change that is **not** withheld arms R as today. A change
that **is** withheld, wherever it arms R today, calls `_CloseRegistry.arm_withheld(R, members)`
instead, where `members` is the list it cedes in that section (`joins`, or `joining`, possibly
empty). Every case SPEC-108 arms nothing in still arms nothing.

**What a withheld arm records.** `_CloseRegistry.withheld` maps `id(R)` to R, the list of
members ceded into it, and the list of in-flight entries of the takes that withheld a change
installing R. It is a list because a second withheld arm of an R already withheld (reachable only
with SPEC-112's refusal patched out) appends its marking entry rather than overwriting the first;
a no-close discharge of any of them turns the arm ordinary (below).
`arm_withheld(R, members, marking)`, under `_state._lock`:
- **R already owed, with no withheld entry.** Either a writer armed R since the take (FR-002), or
  the marking take put R back without handing it to a closer (below). Either way R is owed a close
  of its own, which carries its members. `arm_withheld` cedes each member as today and records
  nothing.
- **Otherwise:** it puts R in `owed`, records or extends R's withheld entry with `members` and
  `marking`, and cedes each member out of `owed`.

It does not call `arm()`, and it does not record R as written in `_written`: nothing has written R
since the take that closed it.

**A withheld arm stands only while the marking take has handed R to a closer.** "Withheld" does
not mean "closed". `_close_owed` marks a change withheld inside its take's section, but its
pass-over and its interrupt put-back run after that section. A change that decides in that gap
would record a withheld arm for an R that no close ever reached. So the marking take records, on
the change, beside `withheld` and `withheld_saw`, the in-flight entry its take of R returned
(`_Operation.withheld_entry`). A later marking take overwrites it, as it overwrites
`withheld_saw`. `arm_withheld` keeps that entry with R's withheld entry. A put-back that
discharges that same entry drops R's withheld entry and leaves R ordinarily owed. Whether the
put-back lands before the change decides or after it, R ends ordinarily owed: before, the change
finds R owed with no withheld entry; after, the put-back drops the entry.

**Handed is not closed either.** A take can hand R to a release that performs no close: one
`releasable` refuses, and a detached release whose closer thread never starts, which
`_start_closer` leaves open with an absorbed line. Measured at `ba44aedb` (Revision history): a
`GRACED` take of R whose closer's `start()` fails leaves `released(R)` false and `closes == 0`
after the hand-off, R neither owed nor in flight. A marking take is `GRACED` for a change's deferred stops and for a sink the worker holds
unfenced whose thread has ended. So the rule is wider than the put-back: **a withheld arm stands
only while the marking take's close of R ran or is in flight, and every discharge of a marking
entry without a performed close turns the arm ordinary**, the put-back included. The rule has one
home, `_CloseRegistry.unclosed(sink, closing)`, which drops R's withheld entry when `closing` is
one of its marking entries and then discharges `closing`. Every no-close discharge calls it:
`put_back`, and `release`'s refused, spared and no-thread branches. A refused release is
reachable only in a forked child, where an inherited R's record names the parent; in the parent
every recorded sink names this process.

**A cede of a withheld R.** A later swap that keeps R, because its installed graph holds R, cedes
R. That cede drops R's withheld entry, cedes R's recorded members into the same holder (each
attached as FR-004 says), and takes R out of `owed` with no close of its own. R is then a member of
the new graph, closed by its holder's release like any member. This is the existing rule for a sink
a live target holds (SPEC-087), not a new exception. SPEC-112's refusal stops the ordinary route
to this order: measured at `11508cdd`, `configure(A)`, a log, `shutdown()`, then
`configure(sink=MultiSink(A, X))` raises `ValueError` with `_RELEASED_MEMBER`, and A is closed once.
So the rule guards a route the refusal does not see, and its test reaches the swap with the refusal
patched out.

**Why R stays owed.** Every reader of "in use" reads the owed record: `Runtime.held`'s callers,
the stale loop's `in_use` and `_lies_beneath`, the closer's pass-over and `_inline_close_choice`.
With R owed, a sink owed as a root beneath R is left owed while the worker may write through R.
That is the reason SPEC-108 kept the arm, and the reason the rejected design failed rows 3a and 3c
(Overview). `owes_close(R)` and `_CloseRegistry.owes(R)` keep answering true.

#### Acceptance Criteria:

- [ ] With the four SPEC-108 probes corrected (FR-006), on the build's head, each exits 0 in 5 of 5
      runs, in every form: `spec108_residual_no_write.py` (S1 closed at `[1]`), `spec108_cede.py`
      with and without `noforward` (W closed once; K's last close follows its last write),
      `spec108_cede.py no-worker` with and without `noforward`, and `spec108_joins.py` `fenced`
      and `declined`, each with and without `noforward` (R closed once; K's last close follows
      its last write). At `11508cdd` the same corrected probes exit as the Overview's table
      records, the no-worker form measured before FR-006 moves its log.
- [ ] The six tests that pin the cede cost assert the holder is closed **once** and the member's
      last close follows its last write:
      `test_a_withheld_change_that_cedes_still_arms_the_holder[forward]` and `[noforward]`,
      `test_a_withheld_no_worker_change_that_cedes_arms_the_holder[forward]` and `[noforward]`,
      and `test_a_withheld_change_whose_take_saw_the_worker_retired_arms_when_it_cedes[declined]`
      and `[fenced]`. With `arm_withheld` replaced by `arm`, each fails at the holder's second close.
- [ ] A residual test, on the worker branch (`fenced`, a marking take that saw no worker) and in a
      forked child continuing a stop (a take that saw the worker unretired), where the worker
      writes nothing to R after the change: R is closed once, R is owed and withheld when
      `configure()` returns, and the last `shutdown()` or the exit closes no sink a second time at
      one write count.
- [ ] **A writer armed R since the take.** A test parks the change after its retarget, lets a log
      with no span write R (an ordinary arm), then releases the change, which cedes a kept sink K
      into R. R has no withheld entry afterwards, K is ceded, and R and K are each closed after
      their last write.
- [ ] **The marking take did not hand R off.** `_close_owed` marks the change withheld and then
      returns R to the record: in one run by its pass-over (R lies beneath a sink the take left
      owed), in another by an interrupt injected after its section and before the hand-off. The
      change decides in that gap in one parametrisation and after the put-back in the other. In all
      four runs R ends owed with no withheld entry, and R's last close follows its last write. With
      the put-back's drop of the withheld entry removed, the run that decides in the gap leaves R
      owed and withheld, and R's last close precedes its last write.
- [ ] **The marking take's close never ran.** A marking take whose detached closer thread fails to
      start, and, in a forked child, one whose release `releasable` refuses, leaves R owed with no
      withheld entry once the change has decided. In the parent run R is closed once, by the next
      `shutdown()`. With the `unclosed` call at the thread-never-starts site removed, R is never
      closed.
- [ ] **A cede of a withheld R.** With R withheld with K recorded, a swap to `MultiSink(R, X)`, with
      SPEC-112's refusal patched out, cedes R. Afterwards R is not owed and has no withheld entry,
      and K is ceded into the `MultiSink`. A `shutdown()` then closes the `MultiSink` once, R once
      more through its forward, and K once after its last write. No close overlaps another.
- [ ] SPEC-108's arm-nothing tests pass unchanged:
      `test_a_retarget_answering_declined_does_not_arm_a_sink_a_concurrent_shutdown_closed`,
      `test_a_retarget_answering_fenced_after_an_expired_wait_closes_the_sink_once`,
      `test_a_withheld_change_whose_retarget_reassigned_and_fenced_arms_nothing`,
      `test_a_withheld_change_fenced_at_once_on_the_sink_the_worker_holds_arms_nothing`,
      `test_a_no_worker_swap_does_not_arm_a_sink_a_concurrent_shutdown_closed_since_the_write`
      and `test_the_last_marking_take_decides_what_a_withheld_change_saw`.
- [ ] `test_no_close_of_a_sink_beneath_a_withheld_changes_sink_overlaps_the_workers_write[3a]` and
      `[3c]` pass, and `owes_close(B)` is true when `configure()` returns in both.
- [ ] Serves invariants 5 and 6: no sink a withheld change installs is closed a second time at one
      write count, every kept member is closed after its last write (5), on the worker branch,
      `fenced` and `declined`, and on the no-worker branch alike (6).

### FR-002: A writer turns a withheld arm into an ordinary arm before it writes

#### Description:

**Three writers read "owed and not withheld".** A withheld arm owes R no close of its own only
until something writes R. Every writer therefore arms R ordinarily, through `arm()`, before its
write, whenever the record does not owe R or owes it only withheld:
- **The orphan path.** `_note_orphan_emit`'s owed check, both its lock-free read and its re-check
  under the lock, reads "owed and not withheld".
- **`rearm_if_released`**, the same, in both reads.
- **The worker, on the sink each attempt writes.** A batch can straddle a reassign: `_emit`'s
  1.x loop re-reads `self.sink` on each attempt (`sink = self.sink`, in `worker.py`'s `_emit`), so
  a batch that failed to the old sink can retry to R after `retarget` reassigned. One arm at the
  top of `_emit` would miss that retry. So the worker arms the sink each attempt actually writes:
  - in the 1.x loop, a lock-free check right after the attempt's `sink = self.sink`, and
    `_lifecycle.rearm_if_released(sink)` on a miss;
  - on the engine path, the same check on the very sink `run_delivery` is handed, read once and
    used for the offer, the check and the run, so the sink armed is the sink the engine writes.
    On a miss only, the worker first asks `log_foundry.sinks.verdict.read_deliver(sink)`, the
    probe `run_delivery` shares, and arms only when it returns a `deliver`, which is exactly when
    `run_delivery` writes that sink. Otherwise the sink is left to the 1.x attempts, which arm the
    sink each one reads: a `retarget` landing between the top read and the first 1.x attempt
    would otherwise leave a withheld top-read sink armed though no batch wrote it. Should the
    probe say no `deliver` and the run still write (an `emit` deleted from the instance between
    the two reads), the worker arms the sink right after the run, which is still before any close
    of it, since a take never takes the worker's current sink. The common path probes nothing.

  The census of where the worker writes a sink is part of the build, and it counts **attempts**,
  not call sites. `tests/test_soak_known.py`'s `_WRITE_SITES` counts call sites (two worker rows,
  both inside `_emit`), so it is the starting point and not the census. The delivery doc lists
  each attempt that writes and the check that precedes it. After this, the worker and the orphan
  path arm by one rule.

**An ordinary arm drops the withheld arm.** `arm()` removes R's withheld entry. Its members were
ceded into R, so R's own close now carries them: a shipped wrapper's forward, or SPEC-101's
after-holder close of a member FR-004 attached beneath a caller's wrapper. **Every move that makes
the record owe a recorded member as a root, or cedes it, removes that member from every withheld
entry**: an ordinary `arm()`, a `put_back`, the settle's return of a member as a root (FR-003), a
`cede`, and `arm_withheld` of that sink itself. The record then owes it a close of its own, or its
new holder carries it, and a settle that took it again would close it twice. The plan found why an
arm alone is not enough: an interrupt between a later take's member takes and its settle puts the
members back as roots while R's entry still records them, and if another take then closes one as
a root, R's later settle finds it neither owed nor held and takes it again at the same count.

**The cost.** The worker's per-batch check is lock-free on the common path: one membership test of
`owed` and one truthiness test of `withheld`, with `_state._lock` taken only on a miss. A miss is a
sink the record does not owe, or owes withheld, which is rare. No line of `worker.py` takes
`_state._lock`, and the documented order is `_state._lock`, then `Worker._lock`, then the
registry's leaf (`worker.py`, near its line 2316). The drain thread taking it is new, so the build
first confirms the drain thread reaches it by no other route today, then checks for a lock-order
inversion: it lists every site
that waits on the drain thread or its events (a join, `flush()`'s waits, `retarget`'s fence) and
confirms none of them holds `_state._lock` while it waits, and that the drain thread holds no
library lock when it reaches `rearm_if_released`. The delivery doc records what it found. The
worker reaches the lock through `rearm_if_released`'s existing section, so no lock site is added.

**A new order this makes possible.** Between `Worker.retarget`'s reassign and the swap's decision,
R is the worker's sink and is not yet owed. A batch the worker delivers in that window now arms R.
A withheld change that decides afterwards finds R owed with no withheld entry and cedes into it
(FR-001), which is right, because R has been written.

#### Acceptance Criteria:

- [ ] After a withheld arm of R on the worker branch, a traced call whose batch the worker delivers
      to R leaves R owed with no withheld entry before the batch's first `emit` or `deliver` call
      enters. The last `shutdown()` closes R once after that write.
      `test_a_worker_built_after_a_no_worker_stops_first_take_keeps_the_changes_arm` passes in
      both parametrisations.
- [ ] After a withheld arm of R, a log with no span to R leaves R owed with no withheld entry before
      the sink's `emit` enters, and R is closed after that write. With `_note_orphan_emit`'s check
      reading `owed` alone, R's last close precedes that write.
- [ ] `rearm_if_released(R)` on a withheld R arms it ordinarily; on an ordinarily owed R it takes
      no lock.
- [ ] An ordinary `arm(R)` removes R's withheld entry, and the members that entry recorded are
      closed through R's close: a `MultiSink` R's forward, or the after-holder close for a caller's
      wrapper R.
- [ ] **The window.** A test holds the swap after `retarget`'s reassign and before its decision
      section, lets the worker deliver one batch to R, and marks the change withheld by a stop's
      take. When the change decides, R has no withheld entry, and R is closed after the batch.
- [ ] **The straddle.** A batch's first 1.x attempt to the old sink fails, the test lets
      `retarget`'s reassign land, and the retry writes R. A withheld arm of R then follows. R is
      owed with no withheld entry once the retry has entered, and R's last close follows that write.
      With the check made once at the top of `_emit`, R's last close precedes the write.
- [ ] An ordinary arm of K as a root, where K is recorded in a withheld entry, removes K from that
      entry. A settle of that entry's R afterwards does not take K.
- [ ] **The engine path's probe.** A withheld top-read sink with no `deliver`, with a reassign
      forced between the top read and the first 1.x attempt, is still owed and withheld after the
      batch, and is closed once. With the `read_deliver` gate removed, it is closed a second time
      at one count. A `deliver` the probe missed is armed right after the run.
- [ ] Over 1,000 batches to an owed, non-withheld sink, the worker's check makes 0 acquisitions of
      `_state._lock` (counted as SPEC-098's criterion counts them). A batch to a withheld sink
      enters one `_state._lock` section.
      `tests/test_stable_stop_signal.py::test_an_orphan_log_on_an_armed_handed_sink_takes_no_lock`
      still counts `(0, 0)`.
- [ ] `LOCK_SITES_AT_BASE` in `tests/test_runtime_holder.py` is unchanged. The delivery doc names
      each site that waits on the drain thread or its events, and for each one shows that it holds
      no `_state._lock` while it waits. The lock-reentry and lock-oracle suites
      (`tests/test_lock_reentry.py`, `tests/test_lock_oracle.py`) pass.
- [ ] `tests/test_worker_predicate_roster.py` classifies the worker's new check, with its reason.
- [ ] Serves invariants 5 and 6: a sink written after a withheld arm is owed a close after that
      write (5), and the worker and the orphan path arm it by one rule (6).

### FR-003: Every take settles a withheld arm by closing its members, not the sink

#### Description:

**The settle.** Three take sites can take a withheld R: `_close_owed`'s take, the swap's stale
loop, and the swap's fenced branch's release of the displaced sink. Each takes R through
`_CloseRegistry.take` as today, and reads the marks after the withdrawal as SPEC-116 FR-002
requires. Then, still in the take's critical section and before the keep and the order are built,
each taken R whose withheld entry stands is **settled**:
- R's in-flight entry is discharged with no call to `R.close()`, and R's withheld entry is dropped.
  The discharge and R's removal from the take's own lists of pairs to hand off or put back
  (`pairs`, `undischarged`) are one statement, or have no call between them, so an interrupt after
  the settle cannot put R back as an ordinarily owed sink.
- Each recorded member is taken in R's place, with three exceptions:
  - one this take already took, or one owed as a root, which the record already holds;
  - one `held(member, marks=False)` answers for: its close is in flight, or a live drain thread may
    be inside it. It is not taken. It stays recorded, and R goes back to `owed` still withheld,
    recording only such members, for a later take, as a take passes over a held sink.

The members then pass through everything a taken sink passes through: the marks read after their
take, the pass-over, the order and the keep. A member put back for a mark, or passed over, returns
to `owed` as a root: a mark names the sink a log outside a span is writing as its root, and that
log would arm it on its own. Returning as a root strips the member from every withheld entry
(FR-002). **A member the installed graph keeps is put back as a root** in the
stale loop's section, not ceded there, since a cede is made only in the section that arms its
holder. On the worker branch that section's `joins` then cedes it. On the no-worker branch, where
the stale loop and the arm are one section, it joins `joining`. A settled R is not counted in the
stop's `took`. A settle at `_close_owed` still marks a change in flight that installs R, as a
take of R would, recording R's own last marking entry rather than the settle's discharged one, so
that change records a withheld arm and does not read it as unclosed.

**Put-backs.** Two put-backs differ:
- A put-back of a **later** take's entry, made before that take settles R (a mark, or an interrupt
  between the take and the settle), keeps the withheld arm: R is owed and still withheld.
- A put-back of the **marking** take's own entry turns the arm ordinary (FR-001): no close reached
  R, so R owes one. It is one case of FR-001's wider rule, `unclosed`, which every no-close
  discharge of a marking entry goes through.

A put-back that finds R armed ordinarily meanwhile leaves R ordinary (`put_back`'s `setdefault`
rule). Every put-back strips its sink from every other withheld entry's members (FR-002).

**`flush()`, `health()`, a fork.**
- **`flush()`** skips a withheld R, by reading the withheld record itself: `_flush_live_sink`
  passes over a sink whose withheld entry stands. A withheld arm stands only while the marking
  take's close of R ran or is in flight (FR-001), so R holds nothing to flush. It does not read
  `released(R)` for this, because `_settle_close` leaves a closed R unmarked when a stamp bumped
  its epoch during the close. `flush()` is `ok`, with no `sink-flush` reason.
- **`health()`** reads as it reads today: R is owed under a withheld arm as under today's arm, so
  the stored state is unchanged. A settle starts no thread, so it adds nothing to `closing_sinks`.
  Each member's close counts by its rule, as any taken sink's does.
- **A forked child** clears the record in `_clear_after_fork`, in the section that clears
  `_written` and `_after`, and R stays in the inherited `owed` as an ordinary owed sink. An inherited
  withheld arm is the parent's. In the child, R is either a sink the repair walk reacquired, which
  the child must close once, or an inherited one `releasable` refuses. Keeping the arm withheld
  would leave a reacquired transport open in the child unless something wrote it. `withheld` is
  named in `_CloseRegistry._FORK_SKIP`, because it holds sinks.

**The model's and the soak's record.** `tests/test_invariants_model.py`'s `_install` records a
withheld arm and a settle as events of their own, not as an `Arm` or a `Close`. The settle event
carries the discharged entry's identity, as a `PutBack` does, so `pair_takes` pairs by identity
and pairs no close with a take a settle discharged, as it pairs none with a take a put-back undid
(SPEC-110).
Otherwise a settled take stays pending and discharges the next close of R, and the repeat rule
reads the wrong take. A `Settle` that names no single pending take is reported under the existing
`unpaired-put-back@<index>` key, so `tests/soak_verdict.py`'s kinds are unchanged.
`tests/test_lifecycle_races.py`'s `_RECORD_MOVES` classifies the new moves.

#### Acceptance Criteria:

- [ ] **`_close_owed`.** With R withheld and its entry recording K, a `shutdown()` calls `R.close()`
      zero times. K is closed once, after its last write. Afterwards R is neither owed nor in
      flight, and has no withheld entry.
- [ ] **The stale loop.** A second change displaces a withheld R that is stale, with K recorded.
      R's `close()` is not called, and K is closed once after its last write. On each branch, a K
      that the second change's graph holds is owed as a root when the stale loop's section ends,
      is ceded by the section that arms the installed sink, and is not closed by that change.
- [ ] **The fenced branch.** A change whose `fenced` retarget displaces a withheld R does not call
      `R.close()`, and closes R's recorded K once after its last write.
- [ ] A recorded member is never closed twice by one take or at one count:
      - one that the same take already took, or that is owed as a root, is closed once by that take;
      - one whose close is in flight when the take settles R (a forward's registration held open by
        a parked `close()`) is not taken, its `close()` is entered once, and R is owed and still
        withheld afterwards, recording only that member;
      - one inside a live drain thread (`held`) is likewise not taken until a later take.
- [ ] **An interrupt after the settle.** An interrupt injected right after R's settle, before the
      take's section ends, leaves R neither owed nor in flight, with no withheld entry. The members
      the settle took are put back as roots, and each is closed later, once, after its last write.
- [ ] A withheld R that a later take puts back for a mark (SPEC-116's forced-order wrapper on
      `_CloseRegistry.take`) is owed and withheld after the take's section. So is one put back after
      an interrupt injected between that take and the settle. One that a log armed ordinarily before
      the interrupt put-back is owed with no withheld entry. (A put-back of the marking take's own
      entry is FR-001's criterion.)
- [ ] A recorded member that a mark names when the settle reads the marks is owed as a root after
      the section, and a later `shutdown()` closes it once after its last write.
- [ ] `log_foundry.flush()` with a withheld R owed calls `R.flush()` zero times, and returns `ok`
      with no `sink-flush` reason.
- [ ] `health()` taken before and after a settle reads the same `closing_sinks`, when no member is
      `GRACED`.
- [ ] In a child forked while R is withheld with K recorded, `_CloseRegistry.withheld` is empty and
      R is owed. `_CloseRegistry._FORK_SKIP` names `withheld`.
      `tests/test_lifecycle_inventory.py` has its row, whose child column is
      `reset: _lifecycle._clear_after_fork`, and `tests/test_fork_roster.py`'s `_EMPTIED_IN_CHILD`
      names it. `tests/test_child_sink_slots.py` passes with the record classified.
- [ ] A constructed record holding a withheld arm of R, a settling take of R, then a writer's arm, a
      take and a close of R reads clean under the model's repeat rule. With `pair_takes` leaving the
      settled take pending, the same record is reported.
- [ ] Serves invariants 5, 6 and 12: a settle closes no sink a second time at one count and closes
      every recorded member once, after its last write (5), at all three take sites (6), and a
      forked child closes only what it acquired (12).

### FR-004: Every cede attaches a written member beneath a caller's wrapper

#### Description:

**The gap (#38).** `_attach_written` runs at the swap's start, before its first critical section.
So a member K armed after that read is ceded into the installed graph without being attached to the
caller's wrapper above it. A caller's wrapper R whose `close()` does not close K then never reaches
K, and nothing else does. K is written and never closed.

**The attach at every cede.** Every cede `_swap_sink` makes — an ordinary cede, and a cede into a
withheld arm (FR-001) — attaches each ceded member that lies beneath a caller's wrapper in the
installed graph to its closest one (`_closest_caller_holder`), **where the written record shows the
library wrote it** (`_CloseRegistry.was_written`). Being owed is not enough: a forked child clears
`_written` and keeps `owed`, so an inherited owed sink is one this process never wrote. The attach is
made in the cede's own critical section, from caller graphs `_caller_graphs` read before the first
section with no lock held. `_closest_caller_holder` is pure, and `attach_member` takes only the
registry's leaf, which is the lock order every arm already keeps.

This reaches K by two routes. Under an ordinary arm, and under a withheld arm that a writer later
turns ordinary, R's own close is followed by SPEC-101's after-holder close of K. Under a withheld
arm that a take settles, K is taken in R's place (FR-003).

#### Acceptance Criteria:

- [ ] `spec108_joins.py fenced noforward` and `declined noforward` exit 0 in 5 of 5 runs (FR-001's
      probe criterion), and the build's test of that order asserts K is closed once, after its last
      write.
- [ ] **The non-withheld form.** A test parks the swap to R between its graph read and its first
      critical section (a wrapper on `_attach_written` that parks after it returns). R is a caller's
      wrapper over K that does not forward its close. A log with no span then arms and writes K. The
      swap, released, cedes K into R. The last `shutdown()` closes R once and then K once, after K's
      last write. With the cede's attach removed, K is never closed.
- [ ] The same order with a forwarding wrapper closes K after its last write, once by R's forward and
      once by the library after R, in sequence and never overlapping (SPEC-101's recorded shape).
- [ ] A ceded member with no caller's wrapper above it in the installed graph is attached to nothing,
      and so is a ceded member `was_written` does not name (a forked child's inherited owed sink).
- [ ] Every `_caller_graphs` call the swap makes runs with `_state._lock` not held by the calling
      thread, checked by a wrapper that asserts it at each call.
- [ ] Serves invariant 5: a written member beneath a caller's wrapper is closed after its last
      write, whichever side of the swap's graph read it was armed on.

### FR-005: The swap's stale take takes only the sinks it read

#### Description:

**The gap (#61).** The stale take decides under `_state._lock`, so it orders a member after its
caller's wrapper only by the graphs `_swap_sink` read before its first section (`_order_after`), and
it reads those only when two or more sinks are owed. A sink armed into the record after that read
has no pre-read graph, so it is neither ordered nor ordered behind, and its close can overlap its
wrapper's.

**The fix.** The stale loop takes only sinks in its pre-section snapshot of the record, `owed_now`,
matched by identity. A sink armed after the read is left owed, and a later `shutdown()` or swap,
which reads its graph, orders it. A sink in the snapshot is taken by the rules it is taken by today.
A member FR-003's settle takes in a stale sink's place is ordered by graphs read before the first
section too: the pre-section read covers each recorded member of a withheld sink in `owed_now`,
and it runs whenever the take could hold two or more sinks counting those members.

#### Acceptance Criteria:

- [ ] §12 #61's order, as a test: two logs with no span read A and then `Mine(A)` as the configured
      sink and park before they arm. An unconfirmed swap leaves X and Y owed. A swap to Z reads X's
      graph, and the two logs are then released to arm A and `Mine(A)` before its first section.
      Over 10 of 10 forced runs, no close of A overlaps another (`overlaps == 0`), and A's last close
      follows its last write. With the snapshot restriction removed, the same test records an
      overlap.
- [ ] After that swap's `configure()` returns, A and `Mine(A)` are both owed. The last `shutdown()`
      orders A behind `Mine(A)`. `Mine`'s own close closes A, and the library closes A again after
      `Mine`'s close returns, two closes in sequence and never overlapping, which is SPEC-101's
      recorded shape (FR-004's third criterion). A's last close follows its last write.
- [ ] A stale sink in `owed_now` is taken as today: `tests/test_owed_closes.py`,
      `tests/test_shared_sink_swap.py` and `tests/test_after_holder_close.py` pass unchanged apart
      from FR-006's pins.
- [ ] A stale withheld R in `owed_now` with two recorded members, a caller's wrapper M and a sink N
      beneath it, has N closed after M when the stale loop settles R.
- [ ] Serves invariant 5: no two closes of one sink overlap in the swap's graph-read window.

### FR-006: The record, the pins and the inherited test

#### Description:

**§12.** The four items are struck under `### Open`, each followed by
`→ **closed by SPEC-119**; struck and moved under *Resolved*`, and *Resolved* carries each in full
with a **Closed by** sentence:
- *A sink change a shutdown withheld still arms the sink it installs…* (#37);
- *A written member beneath a caller's wrapper that does not forward its close…* (#38);
- *The overlap SPEC-101's FR-002 removes returns in the swap's unlocked graph-read window* (#61);
- *`test_concurrent_callers_over_seeds` does not assert its last caller's outcome*.

Two other open items change in place. *`shutdown()`'s two not-decided lines can each still
overstate* loses only its cede-order sentence saying R is closed a second time (Out of Scope). *Five
tests failed under a loaded parallel run and were not reproduced…* gains a sighting, set out below.

**Invariant 5.** Its recorded exceptions are struck in place, in the page's `~~…~~ (struck by
SPEC-119, …)` convention:
- "save for a sink armed in the swap's unlocked graph-read window, which `architecture.md` §12
  holds open";
- the residual: "a change whose installed sink a stop's take closed keeps its arm … closed a second
  time in sequence at the same write count";
- the cede cost: "a withheld change whose section cedes a kept sink … closed a second time in
  sequence at the same write count";
- the member neither reaches: "… which also holds the member that neither reaches".

Its *Guarded* sentence on `tests/test_shutdown_mid_swap.py` ("keeps its arm where the take saw no
worker …, and keeps it for a cede") is rewritten to the withheld arm, and the list gains this spec's
new tests.

**The census.** These sites name the items or state the behaviour, found by sweep at `11508cdd`.
The build re-runs the sweeps on its head, since a sweep is a starting point, not a census, and adds
what it finds.

- **Decisions, rewritten in place,** each with a dated History entry naming SPEC-119 and Q12:
  - `pipeline/a-shutdown-waits-for-a-swap-in-flight-to-decide-and-a-swap-releases-only-what-the-record-owes.md`:
    its fence ("arms nothing … unless it cedes"), and its *What the keyed withhold leaves* list
    (the residual and the cede cost). Its body gains the withheld arm, the rejected unowed design
    with rows 3a and 3c as its refutation, and #38's and #61's closure.
  - `pipeline/a-swap-keeps-the-sinks-the-graph-it-installs-holds-and-one-decision-closes-a-sink-once.md`:
    the sentence that the section "arms the holder even for a change a stop's take withheld,
    whenever it cedes", and the SPEC-108 *Refined* entry's statement of it.
  - `pipeline/one-lifecycle-owner-the-bookkeeping-around-the-two-emit-paths-exists-once.md`: the
    "Since SPEC-108 a withheld declined swap still arms the new sink" sentence and its History
    entry.
  - `working-rules/the-model-gates-its-close-count-only-where-one-caller-makes-it-exact-and-soaks-it-under-concurrency-on-request.md`:
    "the open item SPEC-108 narrowed it to (its residual and its cede cost)". Shape A is then only
    a regression.
- **Docstrings in `src/log_foundry/_lifecycle.py`:**
  - `_CloseRegistry`, its "A ceded sink is neither owed nor in flight … withheld change still arms"
    paragraph;
  - `_CloseRegistry._FORK_SKIP`, `arm`, `cede`, `take`, `put_back`;
  - `_swap_sink`, its paragraphs on the withhold, the fenced branch's "a withheld change keeps that
    arm whenever it cedes", the cede, the attach and the stale take's pre-read graphs;
  - `_close_owed`'s SPEC-097/SPEC-108 paragraph ("so the change keeps its arm");
  - `_order_after` ("a sink with no pre-read graph is neither ordered nor ordered behind");
  - `_lies_beneath`, `_attach_written`, `_note_orphan_emit`, `rearm_if_released`,
    `_flush_live_sink`, `_clear_after_fork`.
- **A docstring in `src/log_foundry/worker.py`:** `Worker._emit`, for the arm beside the offer.
- **Tests:**
  - `tests/soak_known.py`'s module docstring, whose "**No row may explain Shape A's record**"
    paragraph names the narrowed item as one of three things Shape A can be. It becomes one of two:
    a regression of the swap item SPEC-097 closed, or of SPEC-108 and this spec.
  - `tests/test_soak_known.py`: `FENCED_LEAD` and its docstring, `PLANTED`, `PUT_BACK_REPEAT`
    (whose item is `FENCED_LEAD`), and the docstring of `test_no_known_row_explains_shape_a`.
    Two tests assert the lead is open, and each is rewritten to keep its guard with the item
    resolved: `test_a_planted_fenced_row_is_refused_though_its_item_is_open`, which asserts
    `PLANTED.item in leads`, and `test_a_planted_put_back_row_is_refused_though_its_item_is_open`,
    which asserts `PUT_BACK_REPEAT.item in open_item_leads()`.
  - `tests/test_shutdown_mid_swap.py`: the six cede-cost tests (FR-001), and the docstrings that
    say the change "keeps its arm":
    `test_a_worker_built_after_a_no_worker_stops_first_take_keeps_the_changes_arm`,
    `test_the_last_marking_take_decides_what_a_withheld_change_saw`,
    `test_a_stop_continuing_in_a_forked_child_keeps_the_changes_arm` and
    `test_no_close_of_a_sink_beneath_a_withheld_changes_sink_overlaps_the_workers_write`.
  - `tests/test_worker_predicate_roster.py`: the reasons on `("_close_owed", "worker if
    _state.live_worker() is None else None", 0)` and on the `_swap_sink` `withheld` question after a
    retarget, which say an unretired take "keeps its arm".
  - The rosters FR-002 and FR-003 name: `tests/test_child_sink_slots.py`,
    `tests/test_lifecycle_inventory.py`, `tests/test_lifecycle_races.py` (`_RECORD_MOVES` and the
    orphan-record dispositions), `tests/test_worker_predicate_roster.py` and
    `tests/test_fork_roster.py`.
  - `tests/test_shared_sink_swap.py::test_concurrent_callers_over_seeds` (below).
- **Probes.** `docs/audits/2026-11-14-probes/verification/`: `spec108_residual_no_write.py`,
  `spec108_cede.py`, `spec108_joins.py` and `spec108_fork.py` each wrap `_close_owed` as
  `close_owed(op=None, *, bystander_wait=True)`, so each passes SPEC-116's `only=` keyword through.
  `spec108_cede.py`'s no-worker form moves its log to K after the stop returns, as the test of that
  form did under SPEC-116, so the form reaches its premise. Each docstring's exit-code paragraph
  says what the build's tree does.
- **README.** The sentence that a sink can be closed "in a narrow race between `shutdown()` and
  `configure(sink=…)`, a second time with nothing written between" is reworded, not removed. The
  race no longer does it, but SPEC-101's caller's-wrapper shape is still a recorded same-count
  second close: a caller's wrapper that closes its member closes it once, and the library closes it
  again after, in sequence.
- **`docs/release-notes/v1.3.2.md`** (pending). Its SPEC-111 paragraph saying the `configure()`
  "arms S itself again after `shutdown()` returns, so a later `shutdown()` or the exit closes S a
  second time" is corrected, and a *Fixed* entry names the three behaviours under *What a caller
  will notice*.

**The inherited test.** `test_concurrent_callers_over_seeds`'s `last` thread makes
`configure(sink=graph())` while `shutdown()` runs, and every `graph()` holds A. So when it lands
after the shutdown's take closed A, SPEC-112's refusal is the right outcome. Today its exception is
reported only as a `PytestUnhandledThreadExceptionWarning`. The thread records its outcome, and the
test asserts it is one of two:
- `configure()` returned normally;
- it raised `ValueError` whose message is `_RELEASED_ROOT`, where `graph()` returned A itself, or
  `_RELEASED_MEMBER` otherwise. Both `refuse_released` and `stamp`'s re-check raise these two
  messages.

Any other outcome fails the test, including a thread still alive after its join. The test's arm
counter also wraps `arm_withheld`, so a member closed in its holder's place is counted against an
arming of that holder.

**The sighting.** §12's *Five tests failed under a loaded parallel run and were not reproduced…*
gains one sighting, recorded as an observation with its mechanism and not fixed here:
- **Where:** `tests/test_invariants_model.py::test_the_sequential_driver_holds_the_state_table[seed3]`,
  in CI run 46719938352, attempt 2, on SPEC-118's PR #451, py3.13. Measured on Python 3.13.1.
- **What:** "a cell through SWAPPING sampled only ['RUNNING']", with history
  `['span@UNCONFIGURED', 'fork@RUNNING', 'info@RUNNING', 'configure@RUNNING']`.
- **Mechanism:** the configure bracket's only sample is the worker thread's emit of the span's
  batch, which waits for the worker's 1.0 s flush interval. The cell fails when that timer emit
  lands between the bracket opening and `_swaps_running.add(op)` in `_swap_sink`, a window of about
  0.4 ms median. That needs the fork step to take about 1 s (a loaded runner) and a GIL hand-over.
- **Not caused by SPEC-116 or SPEC-117:**
  - Forced (the configure start pinned 990–1012 ms after the span, `sys.setswitchinterval(1e-5)`,
    `-n 16`): `7974ffa3` failed 36 of 1,800 and `11508cdd` 46 of 1,800 (z = 1.1, not significant).
    Every failure carried CI's exact message.
  - Unforced: 0 of 1,500 on each tree, and all 24 seeds × 100 gave 0 of 2,400 on each.
  - `_swap_sink` up to the token's add differs between the two trees only in its docstring.
- **Closed by** a test change that keeps a timer emit from sampling inside a configure bracket
  before its token, or that excludes worker emits of batches queued before the step.

#### Acceptance Criteria:

- [ ] `docs/architecture.md` §12 strikes the four items under `### Open`, each followed by
      `→ **closed by SPEC-119**; struck and moved under *Resolved*`, and *Resolved* carries each
      in full with a **Closed by** sentence. *`shutdown()`'s two not-decided lines can each still
      overstate* stays under `### Open`.
- [ ] `docs/invariants.md` invariant 5 carries the four exceptions named above struck in place, each
      with a `(struck by SPEC-119, …)` note, and `git grep -n "graph-read window" docs/invariants.md`
      matches only struck text.
- [ ] Each decision named for rewriting has its fence and body corrected and a History entry dated
      on the build day naming SPEC-119. `sh scripts/gen-index.sh` leaves the tree clean afterwards.
- [ ] Re-running the census sweeps on the build's head finds no live sentence saying a withheld
      change arms the installed sink, or that its holder is closed a second time at one count. The
      delivery doc lists each site with its disposition.
- [ ] `FENCED_LEAD` is no longer an open lead, and the two planted-row tests still prove their
      guards: each plants its row against a lead that is open on the build's head and asserts the
      same explainers as before. `test_no_known_row_explains_shape_a` and
      `tests/test_model_soak_workflow.py::test_every_known_shape_names_an_open_item` pass.
- [ ] The four probes run with SPEC-116's `only=` keyword, and with an `only=` argument passed they
      raise no `TypeError`.
- [ ] `test_concurrent_callers_over_seeds` passes for all 16 seeds. A forced variant, which holds
      `last` until the shutdown's take has closed A, asserts the refusal's type and message. With the
      outcome capture removed, that variant's refusal fails the test rather than passing as a
      warning. With `refuse_released`'s message changed, the variant fails.
- [ ] §12's loaded-run item carries the sighting with the run id, the test id, the message, the
      history, the mechanism, the forced and unforced counts on both trees, and its **Closed by**.
- [ ] The test names collected by the runner (`pytest --collect-only -q`) on the build's head are
      compared with those at `11508cdd`. The head loses no test except one that this spec renames
      or retires, and each such test is listed with its reason in the delivery doc.
- [ ] `docs/release-notes/v1.3.2.md` has the corrected SPEC-111 paragraph and a *Fixed* entry for
      the three behaviours.
- [ ] Serves invariants 5 and 13: no open item or pin excuses a second close at one count or a
      written member left unclosed (5), and the last caller's `configure(sink=…)` is either
      installed or refused at the call, with SPEC-112's error (13).

---

## Data Model

```python
# src/log_foundry/_lifecycle.py

class _CloseRegistry:
    _FORK_SKIP = ("owed", "_written", "_after", "withheld")

    withheld: dict[int, tuple[Sink, list[Sink], list[_Close]]]
                                                   # id(R) -> (R, members ceded into R, the marking
                                                   # takes' entries); guarded by _state._lock, as
                                                   # owed is; R is in owed while its entry stands

    def arm(self, sink: Sink) -> None: ...         # + drops sink's withheld entry, and strips sink
                                                   # from every entry's members
    def arm_withheld(
        self, sink: Sink, members: Sequence[Sink], marking: _Close | None, folded: list[Sink]
    ) -> None: ...                                 # owed already, no entry: cede members, stop;
                                                   # else owe sink, strip it from other entries,
                                                   # record/extend entry, cede each
    def cede(self, sink: Sink, folded: list[Sink]) -> None: ...
                                                   # + a withheld sink: its members into folded, its
                                                   # entry dropped; strips sink from every entry
    def unclosed(self, sink: Sink, close: _Close) -> None: ...
                                                   # the one home of FR-001's rule: close is a
                                                   # marking entry -> drop the entry; then finish
    def put_back(self, sink: Sink, close: _Close) -> None: ...
                                                   # + strips sink from other entries; discharges
                                                   # through unclosed
    def owed_ordinarily(self, sink: Sink) -> bool: ...
                                                   # owed and no withheld entry; lock-free;
                                                   # one dict read + one truthiness test of withheld
    def settle(
        self, sink: Sink, close: _Close, pairs: list[tuple[Sink, _Close]], *,
        rule: Callable[[Sink], _Rule], held: Callable[[Sink], bool],
        root: Callable[[Sink], bool] | None, rooted: list[Sink],
    ) -> None: ...                                 # caller holds _state._lock; takes the members
                                                   # into the caller's pairs, returns rooted ones
                                                   # as roots, keeps held ones recorded, then drops
                                                   # the entry, removes R's pair and discharges
                                                   # R's entry without calling sink.close()

class _Operation:
    withheld_entry: _Close | None                  # the marking take's entry of the sink this
                                                   # change installs; overwritten as withheld_saw is
```

The names `owed_ordinarily`, `settle` and `unclosed` are the plan's to change. The behaviour they
carry is FR-001 to FR-003's.

## API / Interface Contract

```python
# src/log_foundry/worker.py, Worker._emit
batch = [event for events in event_lists for event in events]
if not batch:
    return
_lifecycle.offer_once(self.sink)
_lifecycle.rearm_if_released(self.sink)      # FR-002: arms on a miss, or on a withheld arm

# src/log_foundry/_lifecycle.py, _swap_sink, worker branch decision
arms = joins or not (
    op.withheld and (outcome.verdict == "declined" or op.withheld_saw is worker)
)                                            # today's condition, unchanged
if arms and op.withheld:
    _state._closes.arm_withheld(new_sink, joins, op.withheld_entry, folded)  # cedes joins
elif arms:
    _state._closes.arm(new_sink)
    for sink in joins:
        _state._closes.cede(sink, folded)    # FR-004 attaches each written member

# no-worker branch
if op.withheld and joining:
    _state._closes.arm_withheld(new_sink, joining, op.withheld_entry, folded)
elif not op.withheld:
    for sink in joining:
        _state._closes.cede(sink, folded)
    _state._closes.arm(new_sink)
```

No public name, signature or `Health` field changes.

## Configuration / Environment

None.

## File & Folder Structure

```
src/log_foundry/
├── _lifecycle.py          # withheld, arm_withheld, the settle at three take sites, the attach at
│                          # every cede, the stale take's snapshot, _clear_after_fork
└── worker.py              # Worker._emit's arm beside the offer
tests/
├── test_swap_residual.py  # FR-001 to FR-005's new tests (one module; the plan may split it)
├── test_shutdown_mid_swap.py, test_shared_sink_swap.py
├── soak_known.py, test_soak_known.py, test_invariants_model.py, model_oracles.py
├── test_child_sink_slots.py, test_lifecycle_inventory.py, test_lifecycle_races.py
├── test_worker_predicate_roster.py, test_fork_roster.py
docs/
├── architecture.md, invariants.md, README.md (repository root)
├── decisions/pipeline/ and decisions/working-rules/ (the four rewritten decision files)
├── audits/2026-11-14-probes/verification/spec108_*.py (four probes)
└── release-notes/v1.3.2.md
```

## Implementation Phases

### Phase 1: The withheld arm, its writers and its settle (FR-001, FR-002, FR-003)

- Correct the four probes' `only=` pass-through first, so they measure the base.
- Write FR-001 to FR-003's tests and watch each fail at `11508cdd` for the reason it names.
- Add `withheld`, `arm_withheld` and the settle, with the arm's drop and the writers' "owed and not
  withheld" reads. Add the worker's arm beside `offer_once`, after the delivery-site census and the
  lock-order check. Settle at all three take sites in one phase: a withheld arm whose sink a take
  would still close is today's double close.
- Add the record's fork disposition, `_FORK_SKIP` name, roster rows and the model's and soak's
  events.
- Rewrite the six cede-cost tests. Run the full suite, and rewrite or retire what it reddens.

### Phase 2: The cede's attach and the stale snapshot (FR-004, FR-005)

- Write the #38 and #61 tests and watch them fail.
- Read the caller graphs before the first section, attach at every cede, and restrict the stale
  take to `owed_now`, with the members' graphs read beside it.
- Run the full suite, and rewrite or retire what it reddens.

### Phase 3: The record (FR-006)

- Fix `test_concurrent_callers_over_seeds` and its forced variant.
- Re-run the census sweeps on the head; correct every docstring, decision, invariant and README
  site; move the soak pins; add the sighting; write the release-note entries; and regenerate the
  indexes.
- Diff the collected test names against `11508cdd`. At completion, move the four items under
  *Resolved*.

## Revision history

- **2026-12-01, drafted** against `11508cdd`, from the triage page's §1 rows #37, #38 and #61,
  ruling Q12 and §4, and SPEC-116's inherited test item. The probes, the rejected unowed design
  (prototype 1) and the withheld arm (prototype 2) were measured first; the notes are kept outside
  the repository with the session's notes. The coordinator's measurement of the `seed3` model-test
  flake arrived before the draft was finished, and it is recorded as a sighting in FR-006 rather
  than as a seventh FR.
- **2026-12-01, revised after the spec review.** Every finding was accepted:
  - **M1, a cede of a withheld R.** FR-001 now specifies it: the entry is dropped, its members are
    ceded into the same holder, and R becomes a member closed by its holder. There is a forced
    criterion. The review's comparison order, `configure(A)`, a log, `shutdown()`,
    `configure(MultiSink(A, X))`, was measured at `11508cdd` before it was written down, and
    SPEC-112 refuses it (`_RELEASED_MEMBER`, A closed once). So the spec states the rule as
    SPEC-087's for a member of a live graph, guarding a route the refusal does not see. FR-004
    attaches only a member `was_written` names.
  - **M2, the straddle.** The worker arms the sink each attempt writes, the engine path the sink it
    hands `run_delivery`. The census counts attempts, and a straddle criterion is added.
  - **M3, withheld is not closed.** A withheld arm stands only while the marking take has handed R
    to a closer. The take's entry is recorded on the change and in the withheld entry, and a
    put-back of that entry turns the arm ordinary. FR-003's put-back paragraph and its `flush()`
    premise are corrected, and a gap criterion is added.
  - **M4, the member filter.** An ordinary arm of a member as a root removes it from every
    withheld entry, and the settle leaves a held member recorded, with R withheld.
  - **Minors:**
    - a kept settle member is put back for the arming section to cede;
    - the settle is atomic with leaving the take's lists, with an interrupt criterion;
    - FR-005's shutdown criterion is restated as SPEC-101's two closes in sequence;
    - the API sketch's double cede is removed;
    - the README sentence is reworded, not removed;
    - FR-001's "already owed" branch gives both of its reasons.
- **2026-12-01, revised from the implementation plan and its review.** Five changes, each measured
  or reasoned in the plan:
  - **P1, handed is not closed.** A scratch probe at `ba44aedb` took R `GRACED` and made its closer
    thread's `start()` fail: `released(R)` was true while the close was in flight, then false with
    `closes == 0` after the hand-off, R neither owed nor in flight. A withheld arm on such an R
    would have left it open for good. FR-001 now holds the arm only while the marking take's close
    ran or is in flight, with one home for the rule (`unclosed`), and FR-003's `flush()` reads the
    withheld record rather than `released()`.
  - **F3, the member strip.** Every move that makes a member owed as a root, or cedes it, strips
    it from every withheld entry, not only an ordinary arm.
  - **F4.** The marking slot is a list of entries.
  - **F5.** An unmatched `Settle` reports under `unpaired-put-back`.
  - **P12, the engine path's probe.** The worker's top-read check asks `read_deliver` on a miss,
    so it arms only a sink `run_delivery` will write, with a criterion.
- **2026-12-01, revised from diff review frame 2.** The reviewer reproduced a change in flight that
  installs a withheld R, left unmarked by `_close_owed`'s settle of R, arming R ordinarily, so the
  next `shutdown()` closed R a second time at one write count (it needs an R `configure()` never
  stamped). FR-003 now has a settle mark that change with R's own marking entry.
