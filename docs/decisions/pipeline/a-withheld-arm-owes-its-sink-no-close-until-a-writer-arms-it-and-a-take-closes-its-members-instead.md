---
type: Decision
title: "A withheld arm owes its sink no close until a writer arms it, and a take closes its members instead"
description: "where a sink change a stop's take withheld arms the sink it installs, it records a withheld arm (`_CloseRegistry.arm_withheld`): the sink stays owed but owes no close of its own, with the kept sinks it cedes recorded beside it. A writer, the worker on each attempt or a log with no span, arms it ordinarily before it writes; a take of it while the arm stands settles it, closing the members and not the sink; a discharge of the marking take's entry with no performed close turns it ordinary (`_CloseRegistry.unclosed`). Never leave the installed sink unowed instead; never close a sink under a withheld arm; never write one before arming it. (SPEC-119)"
---

**What it is.** A `configure(sink=…)` racing a `shutdown()` can have the sink it installs taken and
closed by that stop's `_close_owed` take before the change decides. SPEC-097 marks the change
withheld, and SPEC-108 keys what it then does: it arms nothing with no worker, after `declined` or
where the marking take saw the worker retired, unless it cedes (*A shutdown waits for a swap in
flight to decide…*, in this directory). Everywhere else it used to arm the sink, and that arm closed
the sink a second time at the same write count: the residual, where nothing wrote the sink
afterwards, and the cede cost, where the section ceded a kept sink into its graph and the arm
closed the graph's root, which the stop had already closed (§12 #37). Andrew's ruling Q12 of
2026-11-30 asked for a fix that makes that second close go away rather than a `KNOWN` soak row.

So the change records a **withheld arm** instead (`_CloseRegistry.arm_withheld`, the
`_CloseRegistry.withheld` record keyed by `id`, holding the sink, its recorded members and the
marking take's entries). The sink stays in `owed`, so every reader of "in use" keeps its answer:
`Runtime.held`'s callers, the stale loop's `in_use`, `_lies_beneath` and the closer's pass-over. But
it owes no close of its own until something writes it, and the kept sinks the section cedes are
recorded with it, so they are still closed through it.

**The writers.** A write arms the sink ordinarily before it writes, and an ordinary arm ends every
withheld arm it touches. The worker does it on each attempt, through `rearm_if_released`, checking
`_CloseRegistry.owed_ordinarily` lock-free first: the engine run arms the one sink it read for the
offer and `run_delivery`, and each 1.x attempt arms the sink its own read returned, since a retry
after a reassign writes the new sink. A log with no span does it in `_note_orphan_emit`, whose owed
check reads "owed and not withheld".

**The takes.** `_close_owed`'s take, the swap's stale loop and its fenced branch, finding a sink
they took under a withheld arm, settle it (`_CloseRegistry.settle`): the take's entry is discharged
with no close of the sink, and its recorded members are taken in its place. A member already taken
or owed as a root is left to the record; one in flight or held stays recorded, and then the sink
goes back owed and still withheld with only those. A later take's put-back, made before it settles,
keeps the arm. `flush()` skips a sink under a withheld arm, read from the withheld record. A
forked child clears the record, keeping each such sink owed ordinarily, since an inherited arm is
the parent's. A later swap that cedes a sink under a withheld arm folds its members into the new
holder, which closes them.

**The arm stands only while the marking take's close ran or is in flight.** Every discharge of an
entry with no performed close goes through `_CloseRegistry.unclosed`, the rule's one home:
`put_back`, and `release()`'s refused, spared and no-thread branches. When the entry is a marking
one, the withheld entry is dropped and the sink is owed ordinarily again; the entry is marked first
(`_Close.unclosed`), so a change that decides only afterwards arms ordinarily. Measured before the
rule: a `GRACED` marking take whose closer thread never started left the sink with `released`
false and no close, which a withheld arm would have left open for good. `_start_closer` and
`_close_taken` discharge nothing without closing, so they have no site.

**Rejected: leaving the installed sink unowed** and having the worker re-arm it at its next write.
Built and measured: the residual probe went clean, but
`test_no_close_of_a_sink_beneath_a_withheld_changes_sink_overlaps_the_workers_write` failed rows 3a
and 3c, because a sink owed as a root beneath the unowed one was closed under the worker's write
through it. That is SPEC-108's four-guard window, recorded with the measurement in *A shutdown waits
for a swap in flight to decide…*.

**Do not build:** a close of a sink whose withheld arm stands, at any take; a write to such a sink
that has not armed it first; an `Arm` record of a withheld arm in the model or soak, which records
`ArmWithheld` and `Settle` as events of their own (*The model gates its close count…*, in
`working-rules/`); a second home for the no-close discharge rule outside `unclosed`.

## History

### 2026-12-01

- **Settled** by SPEC-119, on Andrew's ruling Q12 of 2026-11-30: the residual and the cede cost of
  §12 #37 are closed by the withheld arm, the worker arms each attempt's sink before it writes, and
  every take settles a withheld sink by its members.
