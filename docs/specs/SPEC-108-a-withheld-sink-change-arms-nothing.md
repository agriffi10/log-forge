---
type: Spec
id: SPEC-108
title: "A Sink Change a Shutdown Withheld Arms Nothing Where the Shutdown Saw Its Worker Retired"
description: "Stops a configure(sink=...) that a concurrent shutdown() overtook from arming the sink that shutdown() already closed, when the shutdown's take saw the worker the change retargets already retired or the retarget declined, unless the same section cedes a kept sink into that sink's graph, so the sink a caller installs in the order the nightly soak met is closed once, after its last write, rather than a second time at the same write count."
spec_status: Completed
depends_on: [SPEC-097, SPEC-099]
---

## Overview

A caller who installs a sink with `configure(sink=…)` while another thread is in `shutdown()` can
have that sink closed twice: once by the `shutdown()`, and again, with nothing written in between,
by a later `shutdown()` or by the process exit. The two closes run one after the other and lose no
event, but a sink's `close()` is the caller's own code, and invariant 5 promises it runs once. This
spec makes the change that the `shutdown()` overtook leave that sink alone wherever nothing can
write it afterwards, so the sink is closed once.

SPEC-097 FR-001 built the mark that tells a change a stop has closed its sink: a `_close_owed`
take that takes the sink a published change installs marks the change `withheld`. It kept the
change's arm on the `fenced` and `unfenced` verdicts on purpose, as "the only arm the worker's new
sink gets". That kept arm is what closes the sink a second time.

**The order the nightly soak met.** The model soak met this unforced on the GitHub runner, in run
46081483295 at item `[http-seed53526]`, `CloseBroken:repeat@4`. A read-only investigation traced
eighteen unforced hits, and the coordinating session re-ran its forced scripts:

1. `shutdown()` A enters with no live worker, so its entry snapshot holds no sink change and it
   waits on nothing.
2. A traced call on another thread builds a worker W during A (a late worker), on sink S0.
3. `configure(sink=S1)` C starts after A's entry and calls `Worker.retarget(S1)` on W.
4. A log call made outside any span, after C's config write, writes S1 on its own thread and arms
   it as its writer.
5. A stops W in its late-worker loop; W drains into S1 and answers C's fence flush.
6. A's last `_close_owed` take takes S1, marks C `withheld`, and closes S1.
7. C's decision arms S1 anyway, because `_swap_sink` withholds the arm after a retarget only on
   `declined`: `if not (op.withheld and outcome.verdict == "declined")`.
8. A later `shutdown()`, or the process exit when no second `shutdown()` is made, closes S1 again
   at the same write count. Both were measured.

All four conditions of steps 1 to 4 are needed on this path. A reviewer took out only step 4's log
call and ran the retarget probe three times per order on `main` and on `v1.2.0`: every run closed
S1 once, with `withheld` false, A closing S0 instead and S1 closed by the later `shutdown()` or the
exit. That probe also has a second traced call in flight whose events W writes to S1 during the
fence flush; it was not taken out separately, so whether it is needed is not known. Nobody timed
how long a `shutdown()` leaves this window open. The behaviour predates the audit arc: the
retarget probe closes S1 twice against `v1.2.0` too.

**A same-sink sub-path needs no log call.** When the traced call of step 2 comes after C's config
write, W is built on S1 itself and arms it at its build, `Worker.retarget` answers `fenced` at once
because the sink is the same, and A's take lands between that check and C's decision. In all
eighteen traced hits the verdict was `fenced` (seventeen) or `unfenced` (one) and `withheld` was
true, so SPEC-097's mark worked and only the kept arm undid it.

**The mechanism: a keyed withhold.** Andrew chose it on 2026-11-29 ("Keyed withhold"). It is three
edits in `src/log_foundry/_lifecycle.py`, and nothing else in `src/` changes.

1. `_Operation` gains `withheld_saw: Worker | None`. `_close_owed`'s take section sets it beside
   `withheld = True`, to the worker that section read (`_state.worker_exists()`) when that worker is
   already retired, and to `None` otherwise:
   `swap.withheld_saw = worker if _state.live_worker() is None else None`. `live_worker()` is the
   retirement test: it returns `None` when there is no worker or `retirements > worker._epoch`.
   Each marking take overwrites the key, so the last one wins.
2. On the worker branch, the arm after a retarget moves below the `joins` computation, before the
   cedes, and becomes
   `if joins or not (op.withheld and (outcome.verdict == "declined" or op.withheld_saw is worker))`.
   Here `worker` is the one this call's first section read and retargeted.
3. On the no-worker branch, the arm becomes `if not op.withheld or joining:`.

So a withheld change arms nothing when the marking take saw the worker it retargets already
retired, or when the retarget declined, as today. It still arms when the marking take saw no worker
or saw the worker unretired, and whenever its section cedes a kept sink.

**Why it is safe: a take that saw the worker retired means that worker cannot write the sink
again.** Assume a take took `installing` and saw the worker W that the change retargets, retired.

- Every retirement is made in a critical section that also calls `Worker.claim_stop`, which takes
  `Worker._lock`. These are `_shutdown_worker`'s entry section and the late-worker loop's section,
  both under `_state._lock`. A take also runs under `_state._lock`, so no take falls between a
  retirement and its claim: a take that sees W retired comes after W was claimed.
- `Worker.retarget` reads the retirement count and reassigns inside one `Worker._lock` section.
  Either the reassign finished before the claim, in which case `installing` is in W's `_held` and
  `Runtime.held` keeps every take off it until W's thread has ended; or the reassign comes after the
  claim, reads the moved count and answers `declined`.
- A process builds one worker: `_get_worker` builds only when `_state.worker_exists()` is `None`,
  and nothing clears `_state._worker`. So `withheld_saw is worker` means "the worker this change
  retargets was retired at the take". A forked child clears `_swaps_running`, so no change carries
  a mark across a fork.

A take that saw no worker, or saw W unretired, keeps the arm, exactly as on `main`. The first case
is a worker built after the take, which may write `installing`. The second is reachable in a forked
child, where `_clear_after_fork` empties `_stops_running`. A stop continuing there makes its
no-worker first take with the child's late worker unretired and does not decline, because
`_take_declines` first asks `op in _state._stops_running`. Keyed on the worker's mere existence,
the withhold dropped the arm there, and the worker then wrote the closed sink (*Evidence*). No withheld decision therefore leaves a live
worker's sink owed by nothing. That matters because four SPEC-087 guard paths read "in use" from the
owed record: the stale loop's `in_use`, the first and second swap `_Keep`'s `remaining`, and
`_close_owed`'s pass-over. A design that leaves the live sink unowed opens a window in which they
close a sink under a live write (*Scope*, Out).

**What the keyed withhold leaves, recorded.** Two narrow double closes remain, both in sequence and
both losing nothing, and both are invariant 5's recorded exceptions after this spec (FR-004).

- **The residual.** A marking take that saw no worker, made by a no-worker stop's first take before
  any worker existed, or that saw the worker unretired, as in a forked child continuing a stop,
  leaves the change its arm. Where the worker the change retargets writes nothing to `installing`
  afterwards, `installing` is closed a second time in sequence at the same write count. This is
  unchanged from `main`, and narrower than the exception it replaces, which covered every `fenced`
  retarget.
- **The cede cost.** On either branch, `_swap_sink` can cede a kept owed sink into the graph
  `new_sink` installs: the worker branch's `joins`, which include the displaced sink when
  `fenced_out` holds, and the no-worker branch's `joining`. A ceded sink leaves the owed record with
  no close, because its holder's close forwards to it, so `_CloseRegistry.cede` relies on the holder
  being owed. Without the arm, a ceded member written after the stop's close would be owed by
  nothing. Andrew decided on 2026-11-29 to "Keep the arm only for a cede", and accepted the cost.
  In that case the holder, a caller's wrapper W over K in the measured case, which the stop already
  closed, is closed a second time in sequence at the same write count, as on `main`. Its member is
  closed after its last write where the wrapper forwards its close or the member was armed before
  the swap read the installed graph. Where neither holds, the member is never closed, on `main` as
  on this spec's tree. That is a separate, pre-existing gap that FR-004 files in §12 and SPEC-108
  does not fix: `_attach_written` runs at the swap's start, so it does not see a member armed
  later.

Two cede gaps have existed since SPEC-097. In each, the change cedes and skips its arm when
withheld, leaving the member written after its last close and owed by nothing:

- the no-worker branch cedes `joining`. Measured by this spec's author with an order that needs no
  worker (FR-001), it is on `main` today;
- the worker branch cedes `joins` after a `declined` retarget. The execution review's `p_joins.py
  declined` measured it on `main`, in 5 of 5 runs with a caller's wrapper and 3 of 3 with a shipped
  `MultiSink`.

The cede exception closes both.

**The orphan-log sliver, accepted by Andrew on 2026-11-29 ("Accept, record it").** Wherever the
withhold now drops an arm, an orphan log that passed its owed check before the stop's take, on a
fourth thread, writes to the sink after the close. Today the change's arm happens to close the sink
again after that write. After this spec that write is the open §12 item *An orphan log that passed
its owed check before a `shutdown()` took its sink writes after the close, and the sink is owed
nothing*, which already occurs with no sink change. He accepted it before the mechanism was
replaced. The keyed withhold drops arms in fewer cases than the design he accepted it for. It is
still the only interleaving known to lose an accidental close: the worker the change retargets
cannot write again, a worker built later is impossible in the process, and every other writer arms
on its own miss.

## Scope

### In Scope

- The keyed withhold on `_swap_sink`'s worker branch and the cede exception on both branches, with
  `_Operation.withheld_saw` (FR-001).
- Holding every write a caller relied on to the close it is owed, and showing that the design
  opens no window for the guard paths (FR-002).
- The four forced probes brought into the repo, and the soak's known-shape file and its tests
  brought to the fixed record (FR-003).
- The record: the decision file, invariant 5's exceptions, `docs/architecture.md` §12, SPEC-097
  FR-001's superseded clause, and the pending release notes (FR-004).

**The twin paths** (invariant 6). `_swap_sink` has two branches, no-worker and worker, and the
worker branch has three verdicts, `fenced`, `unfenced` and `declined`. The retarget reaches `fenced`
by a reassign or by a same-sink answer at once. A process and its forked child are twins too: a
stop that continues in a child takes with the child's worker unretired, and the key must keep the
arm there (invariant 12). The marking takes are every `_close_owed` take:
- the worker branch's take after its stop;
- the no-worker branch's first take, with or without a late worker;
- the late-worker loop's retake while a publishing worker drains;
- the final pass.

Each one sets `withheld_saw` to the worker it read if that worker was retired, else `None`, and the
last mark wins. The stopping calls are a
`shutdown()` on another thread and the exit drain, both `_shutdown_worker`. The no-worker branch's
rule and the worker branch's rule agree on the cede exception. They differ only in the key, which
the no-worker branch does not need, since it retargets no worker.

### Out of Scope

**The rejected designs, each measured, 5 runs per probe unless stated:**

- **The universal withhold alone** (`if not op.withheld:` on every verdict). Rejected because it
  loses a close. `probe_sequential.py` and `probe_built_after_first_take.py` each left S1 written
  after its last close and owed by nothing in 5 of 5 runs, where the worker built after a no-worker
  stop's first take writes the closed sink.
- **The universal withhold plus the worker's own arm.** Here `Worker._emit` arms the sink it is
  about to write on an owed miss, and `Worker.retarget` rebinds `_held` before `sink`. Rejected
  after three successive findings:
  - an engine-arm straddle, in which `a1_engine_arm_straddle.py` closed S1 twice at count 1 in 5 of
    5 until the engine-path arm was gated on `_probe`;
  - the cede, in which `cede_wrap.py` exited 4 in 5 of 5 with K written after its last close;
  - the four guard windows, in which the sweep's rows 3a, 3b, 3c and 2 (`r3/rows.py`) were
    reachable 5 of 5 each, against none on `main`.
- **That design plus a four-site guard** on the stale loop, both `_Keep`s and `_close_owed`'s
  pass-over. It is correct, with the rows at 0, but larger, and Andrew did not choose it.
- **The keyed withhold keyed on the worker's existence** (`swap.withheld_saw = worker`). Rejected by
  the execution review. In a forked child continuing a stop, the take saw the child's worker
  unretired, the key dropped the arm, and the worker wrote the closed sink: `p_fork.py` left S1
  written after its last close in 5 of 5, where `main` closes it after its last write in 5 of 5.
- **A write counter**, so that a withheld change could tell a sink written after the stop's take.
  Rejected as unneeded.
- **The never-closed member beneath a non-forwarding caller's wrapper**, armed after the swap read
  the graph. FR-004 files it in §12 as a new open item, and nothing here fixes it.
- **Closing the residual and the cede cost.** Both stay open in §12 as one narrowed item (FR-004).
  Closing the residual needs a mark that can tell whether a late worker wrote `installing` after
  the take. Closing the cede cost needs a cede that does not depend on an owed holder. Neither is
  designed.
- **The orphan late-write item's own fix.** The §12 item *An orphan log that passed its owed check
  before a `shutdown()` took its sink writes after the close…* stays open, and FR-004 adds one
  sentence to it.
- **Anything outside `_lifecycle.py` in `src/`.** No change to `worker.py` or `sinks/`.
- **Any `configure()` docstring claim about closes.** `config.py`'s *Every sink this has been given
  is closed* paragraph belongs to a separate §12 item, and this spec neither edits it nor makes it
  stronger.
- **A new `KNOWN` row** in `tests/soak_known.py`, for this shape or any other.
- **Invariant 5's exception for a change that starts after a `shutdown()` and retargets a worker
  built during it**, which says the change may "leave the sink that change installs open until a
  later `shutdown()` or the exit closes it". In `docs/invariants.md` a struck clause sits between
  "may" and "leave", so the quote starts at "leave". It still holds where the stop does not take
  the sink, which is the order with no log call, and it stays.
- **`README.md`.** It says nothing about this behaviour and is not changed.

---

## Functional Requirements

### FR-001: A withheld change arms nothing where its marking take saw the worker retired, except for a cede

#### Description:

The three edits of the Overview's *mechanism*, in `src/log_foundry/_lifecycle.py`:

- **The key.** `_Operation` gains `withheld_saw: Worker | None`, initialised `None`. In
  `_close_owed`'s take section, the loop that sets `swap.withheld = True` also sets
  `swap.withheld_saw = worker if _state.live_worker() is None else None`. Here `worker` is the value
  that section read from `_state.worker_exists()`, so the key records the worker only when the take
  saw it already retired. A later marking take overwrites it.
- **The worker branch.** The arm after a retarget moves below the `joins` computation, before the
  cedes, and becomes
  `if joins or not (op.withheld and (outcome.verdict == "declined" or op.withheld_saw is worker))`.
  `joins` never holds `new_sink`, so computing it first reads the same record.
- **The no-worker branch.** The arm becomes `if not op.withheld or joining:`.

A change that is not withheld arms as it does today. A retarget that raises arms nothing, as today.

The tests of the cede exception come from three orders.

- **`cede_wrap.py`.** S1 is a caller's wrapper W over K, and K is the sink the worker was delivering
  to. It is the worker branch, run with W's `close()` forwarding to K and without (`noforward`).
  There, the marking take is a no-worker stop's first take, which saw no worker, so the key alone
  keeps the arm. The test holds the outcome as `main`'s.
- **`p_joins.py`, the execution review's.** This is the worker-branch cede whose marking take saw
  the worker retired, and so the order the `joins or` term exists for:
  1. A log resolves K and is held before its arm.
  2. A worker is built on P.
  3. `configure(sink=R)`, with R a caller's wrapper over K, is held inside `Worker.retarget`.
  4. An orphan log writes R and arms it.
  5. A `shutdown()` whose wait runs out stops the worker. Its take, after the thread ended, takes P
     and R and marks the change, seeing the worker retired.
  6. The held log arms K and writes it.
  7. The change decides with K kept and owed, so `joins = [K]`.

  Its `declined` form is red on `main`, where a `declined` withheld change cedes K and arms nothing.
  Its `fenced` form is red with the `joins or` term removed.

The no-worker twin uses an order that needs no worker, measured under *Evidence*:

1. `configure(sink=W)`, then a log outside a span reads W from the config and is held before its
   arm.
2. `configure(sink=K)` returns at once with nothing owed. The held log then arms W and writes W,
   so W is owed while the config names K.
3. A `shutdown()` A enters with no worker and is held at its swap wait.
4. `configure(sink=W)` C publishes its change and is held before its config write.
5. A's first take takes W, marks C withheld, and closes W.
6. A log outside a span, with the config still naming K, arms K and writes it.
7. A returns.
8. C is released. Its no-worker branch finds K owed and kept by W's graph, so K is in `joining`.

On `main`, C arms nothing and cedes K, so K is written after its last close and owed by nothing.
Under the rule, C arms W, and K is closed after its last write.

`tests/test_worker_predicate_roster.py` keys each site the walker reports by its text and
occurrence, and its `_boolean_positions` files a `BoolOp` whole. Its rows
`("_swap_sink", "not op.withheld", 0)` and
`("_swap_sink", "not (op.withheld and outcome.verdict == 'declined')", 0)` are therefore replaced by
exactly the three sites the walker reports on the built tree, each with its category and reason:

- `("_close_owed", "worker if _state.live_worker() is None else None", 0)`, the key's binding;
- `("_swap_sink", "joins or not (op.withheld and (outcome.verdict == 'declined' or op.withheld_saw is worker))", 0)`;
- `("_swap_sink", "not op.withheld or joining", 0)`.

No row is written for the `withheld_saw is worker` term on its own, since the walker reports no such
site. The three keys above were read by running the walker's `_sites` over the retirement-key tree
and diffing it against `main`'s.

**Docstrings to revise:**

- `_swap_sink`'s "The owner then arms ``new_sink`` **whether or not the worker adopted it**", and
  its `declined` bullet's "the new one is armed anyway", become the keyed rule with its reason.
- `_swap_sink`'s three sentences that place the cede in the section that arms its holder ("is made
  only here, of a kept sink, in the section that arms the graph holding it", "ceded in the section
  that arms the graph holding it", "The cede is made in the section that arms the holder") stay
  true because of the cede exception, and each gains that reason.
- `_CloseRegistry.cede`'s "A ceded sink is neither owed nor in flight, by design, because its
  holder is owed" stays true, and gains that a withheld change keeps its arm for exactly this.
- `_Operation`'s `withheld` attribute line gains the key and the cede exception, and `withheld_saw`
  gets its own line.
- `_close_owed`'s *SPEC-097 adds two things to the take* paragraph names `withheld_saw`, says it
  records the worker only when retired, and says why existence is not enough (the forked child).

A test this FR watches red against a tree other than the branch is run as *Watching a test red
against another tree*, under Implementation Phases, says.

#### Acceptance Criteria:

- [ ] A forced test of the retarget path in `tests/test_shutdown_mid_swap.py`, derived from
      `spec108_forced_retarget.py`, has the retarget answer `fenced` with a reassign, the change
      marked `withheld` and `withheld_saw` the retargeted worker, which that take saw retired. S1 is closed once, at its last
      write count, after the exit drain's take (`_lifecycle._close_owed()`) has run (invariant 5).
- [ ] A forced test of the same-sink sub-path, which makes no log call outside a span, has the
      retarget answer `fenced` with `previous is S1` and the same mark. S1 is closed once, at its
      last write count, after the exit drain's take has run (invariants 5 and 6).
- [ ] Each of the two is watched red once against `src/` at `6430b618`, with S1 closed twice at one
      write count. Each control, with the change deciding before the stop's last take, closes S1
      once with the change not withheld (invariant 5).
- [ ] In both forced tests, `_lifecycle.owes_close(S1)` is false when `configure()` returns
      (invariant 5).
- [ ] A forced test from `cede_wrap.py`, in both forms, ends with K's last close entered after K's
      last write and K not owed after the exit drain's take. W's closes are exactly two, in
      sequence, at one write count, the recorded cede cost. It is watched red once against the
      universal-withhold tree, where K is written after its last close (invariants 2 and 5).
- [ ] A forced test of the no-worker twin reaches the same result in both forms. It is watched red
      once against `src/` at `6430b618`, where K is written after its last close and owed by
      nothing (invariants 5 and 6).
- [ ] A forced test from `p_joins.py`'s `declined` form, with the forwarding wrapper, ends with K's
      last close entered after K's last write and K not owed after the exit drain's take, and R closed
      twice in sequence at one count, the recorded cede cost. It is watched red once against `src/` at
      `6430b618`, where K is written after its last close and owed by nothing (invariants 5 and 6).
- [ ] The same test's `fenced` form reaches the same result, and is watched red once against the
      built tree with the `joins or` term removed (invariants 5 and 6).
- [ ] `tests/test_worker_predicate_roster.py` passes with the two rows replaced by the three named
      above, and no other row changes (invariant 6).
- [ ] These pass with no change to their bodies (invariants 5 and 6):
      `test_a_no_worker_swap_does_not_arm_a_sink_a_concurrent_shutdown_closed_since_the_write`,
      `test_a_retarget_answering_declined_does_not_arm_a_sink_a_concurrent_shutdown_closed` and
      `test_a_stale_take_by_a_second_change_does_not_withhold_the_first_changes_arm` in
      `tests/test_shutdown_mid_swap.py`, and
      `tests/test_shutdown_lifecycle.py::test_a_declined_swap_does_not_re_arm_a_sink_a_stop_closed_so_the_trade_is_reversed`.
      The stale-take test's docstring sentence "on ``fenced`` its arm stays regardless" is
      corrected if it has become false.

### FR-002: Nothing a caller relied on is lost, and no guard path sees an unowed live sink

#### Description:

The arm the keyed withhold drops is one no writer needs: the worker it retargets cannot write
`installing` after the take, by the Overview's argument. This FR holds that from the outside, on
four kinds of order.

- **Writers after the close.** An orphan log made after the close arms on its owed miss. A traced
  call is a writer after the close only on the no-worker withheld order: a no-worker change that a
  stop's take marked arms nothing, and no worker exists yet. A traced call made after the change
  returns then builds the process's first worker, which arms its sink at its build, so it is owed
  its close.

  The worker case cannot arise. The keyed withhold drops an arm on the worker branch only when the
  marking take saw the worker retired. After a `shutdown()`, the process's one worker stays
  retired and is never rebuilt. A traced call made then writes nothing, and the library counts its
  event lost and announces "logged after shutdown(), which is terminal". That was measured by the
  plan.
- **The late worker.** A worker built after a no-worker stop's first take, retargeted to S1 by a
  change that take marked, writes S1. These are the reviewer's `probe_sequential.py` and
  `probe_built_after_first_take.py`. The take saw no worker, so the arm stays and S1 is closed after
  that write. These are guard tests: they pass on `main`, and they fail on the universal withhold.
- **The guard windows.** The sweep's rows 3a and 3c (`r3/rows.py`) build a worker live on a sink a
  withheld change installed. Row 3a has the stale loop's `in_use`, and row 3c has `_close_owed`'s
  pass-over. Under a design that leaves that sink unowed, they close a sink while the worker writes
  through it. Under the keyed withhold the sink is owed, so no close overlaps a write. These are the
  second-angle tests that the design opens no window.
- **The forked child.** The execution review's `p_fork.py` is used:
  1. `shutdown()` A enters with no worker in the parent.
  2. A traced call builds a late worker W.
  3. A's thread forks, and A continues in the child, where `_stops_running` is empty.
  4. In the child, a change C to S1 is held before its retarget, and an orphan log writes S1.
  5. A's first take sees W unretired, does not decline, takes S1 and marks C.
  6. C reassigns the unretired W, and W writes S1.
  7. The child's exit drain runs.

  The key must keep the arm, so S1 is closed after W's write.
- **The first window.**
  `test_a_retarget_answering_fenced_keeps_its_arm_and_closes_the_sink_once_after_its_write` forces
  the expired-wait window. There, a `shutdown()` whose wait for a `fenced` change runs out stops the
  worker, takes B and closes it, and that take saw the worker. It asserts today that B is owed when
  `configure()` returns. After this spec B is closed once. It is renamed for what it now asserts,
  for example `test_a_retarget_answering_fenced_after_an_expired_wait_closes_the_sink_once`, and its
  docstring says why the arm is withheld.

**The recorded consequence.** The orphan-log sliver of the Overview: an orphan log that passed its
owed check before the stop's take writes after the close and is owed nothing, as the open §12
orphan item already records. No criterion below forces it, since its fix is that item's.

A test this FR watches red against a tree other than the branch is run as *Watching a test red
against another tree*, under Implementation Phases, says.

#### Acceptance Criteria:

- [ ] After a withheld change's `configure()` returns, a level call made outside any span writes
      S1, `_lifecycle.owes_close(S1)` is then true, and after the exit drain S1's last close entered
      after that write (invariants 2 and 5).
- [ ] On the no-worker withheld order, with no worker built yet, a no-worker change's
      `configure()` returns with S1 not armed. A traced call then builds the process's first worker
      on S1, `_lifecycle.owes_close(S1)` is true once it is built, and after a `shutdown()` and the
      exit drain S1's last close entered after that worker's write (invariants 2 and 5).
- [ ] Forced tests derived from `probe_sequential.py` and `probe_built_after_first_take.py` end with
      S1's last close entered after the late worker's write to it and S1 not owed after the exit
      drain's take. Each is watched red once against the universal-withhold tree, where S1 is
      written after its last close and owed by nothing (invariants 2, 5 and 6).
- [ ] Forced tests derived from rows 3a and 3c record every close and write of the watched sinks.
      Each ends with no close of a sink overlapping a write of it, and no two closes of one sink at
      once. Each is watched red once against the universal-withhold tree, where a close overlaps a
      worker write (invariants 5 and 6).
- [ ] A forced test from `p_fork.py`, the order above, ends with S1's last close in the child
      entered after W's write and S1 not owed. The test runs a fresh interpreter on
      `tests/_spec108_fork_child.py`, with `PYTHONPATH` passed so the child runs the same tree. That
      script forks, lets the child exit normally so its exit drain runs, and reports through a
      handler registered before the library's. `run_in_child` is not used, since it leaves through
      `os._exit` and no exit drain would run. The child's take must have seen W unretired, and `withheld_saw` must
      be `None`; these premises are asserted after the close record. It passes on `src/` at
      `6430b618`, and is watched red once against the existence-key tree, where S1 is written after
      its last close and never closed again (invariants 2, 5 and 12).
- [ ] The rewritten first-window test, under its new name, asserts the retarget answered `fenced`,
      B was closed once by the stop, `_lifecycle.owes_close(B)` is false when `configure()` returns,
      and after the exit drain B has one close, after its last write (invariant 5).
- [ ] `poetry run pytest --collect-only -q` lists no test named
      `test_a_retarget_answering_fenced_keeps_its_arm_and_closes_the_sink_once_after_its_write`
      (invariant 5).
- [ ] `tests/test_runtime_state.py`'s `test_lock_counts_are_pinned` passes with no edit
      (invariant 3).
- [ ] FR-001's and this FR's forced tests and controls call no `time.sleep` to order their threads,
      and each wait on an event in them is bounded (invariant 5).

### FR-003: The forced probes and the soak's known shapes

#### Description:

Six probes come into the repo in `docs/audits/2026-11-14-probes/verification/`, where the
audit's later probes live:

- `spec108_forced_retarget.py`, from the investigation's `forced_shape_a_retarget.py`;
- `spec108_forced_same_sink.py`, from `forced_shape_a.py` with its log call outside a span taken
  out, the form measured under *Evidence*;
- `spec108_residual_no_write.py`, from the reviewer's `probe_residual_no_write.py`, which reproduces
  the recorded residual;
- `spec108_cede.py`, from the reviewer's `cede_wrap.py`. It runs the worker-branch order by default
  and FR-001's no-worker twin with `no-worker`, takes `noforward` for a W that does not close K, and
  reproduces the cede cost;
- `spec108_joins.py`, from the execution review's `p_joins.py`, with `declined` or `fenced` and an
  optional `noforward`. Its forwarding forms reproduce the cede cost. Its `noforward` forms
  reproduce the new §12 item, a never-closed member;
- `spec108_fork.py`, from the execution review's `p_fork.py`, which reproduces the forked-child
  order.

Each probe's first docstring line names SPEC-108, as the probe directory's README asks of a file
added after the audit. That README's list names the six, and its counts are rederived by its own
method. Each probe runs as `PYTHONPATH=src python <probe> [arguments]`, and its exit code says what
it found, checked in this order:

- 2 when one of the probe's premises fails. Every premise is one that holds on `6430b618` and on
  the built tree alike: an arrival the choreography waits for, the retarget's verdict, the
  `withheld` mark, and `withheld_saw` where the attribute exists. The premises are checked before
  any defect, so a broken premise exits 2 even on a tree that still closes the sink twice;
- 3 when a sink it watches is written after its last close, or written and never closed;
- 1 when the installed sink is closed twice at one write count;
- 0 otherwise.

So a broken choreography cannot read as a defect, and a defect cannot hide a broken choreography.
(An earlier draft checked 3 and 1 before 2, and the plan review found that a premise recorded at
the end of a run then exited 1 when broken on a tree that still double-closes.)
`spec108_residual_no_write.py` has no `control` order and ignores the argument.

**The soak's known-shape file.** `tests/soak_known.py`'s module docstring says Shape A's two causes
cannot be told apart. After this spec it says what a record of Shape A's shape can be:

- a regression of SPEC-097's swap item or of SPEC-108;
- the narrowed open item, whose residual and cede cost both record exactly that shape.

The record cannot tell these apart, so still no row may explain it.
`test_no_known_row_explains_shape_a` stays.

**The `FENCED` record.** The forced `fenced` record, `FENCED` in `tests/test_model_oracles.py`,
becomes the record of the fixed library: one write, one `_close_owed` take and one close, with no
`arm(change:_swap_sink)` after the take. Its choreography's take saw the worker. Its docstring and
`SHAPE_A`'s say why. The tests in `tests/test_soak_known.py` that read it follow:

- `_shape_a_explainers` reads Shape A's record, which stays a repeat;
- the record-naming test reads `arm(change:_swap_sink)` from Shape A's record and asserts it absent
  from `FENCED`'s;
- the close-record test reads one close from `FENCED`;
- the live re-recording test matches the new `FENCED`.

**The planted-row test.** `test_a_planted_fenced_row_is_refused_though_its_item_is_open` keeps its
shape for the narrowed item. `FENCED_LEAD` becomes the narrowed item's lead, which is still under
`### Open`, so the planted row passes the open-item check and is caught by the Shape A check, which
is what `test_no_known_row_explains_shape_a` exists for. The test also asserts that the old `fenced`
lead is no longer an open lead.

Changing `tests/soak_known.py` runs the model soak on the pull request
(`.github/workflows/model-soak.yml`).

A test this FR watches red against a tree other than the branch is run as *Watching a test red
against another tree*, under Implementation Phases, says.

#### Acceptance Criteria:

- [ ] Against `src/` at `6430b618`, in 10 of 10 runs each (invariant 5):
      `spec108_forced_retarget.py` and `spec108_forced_same_sink.py` exit 1 forced and 0 as
      `control`; `spec108_residual_no_write.py` exits 1; `spec108_cede.py no-worker` and
      `spec108_joins.py declined` exit 3; and `spec108_fork.py` exits 0.
- [ ] Against the built `src/`, in 10 of 10 runs each (invariant 5):
      - the retarget and same-sink probes exit 0 in both orders;
      - `spec108_residual_no_write.py` exits 1, the recorded residual;
      - `spec108_cede.py` exits 1 in each of its four forms, the recorded cede cost, and never 3;
      - `spec108_joins.py` exits 1 in its forwarding forms and 3 in its `noforward` forms, the new
        §12 item;
      - `spec108_fork.py` exits 0.
- [ ] Each probe exits 2 when one of its premises is broken by hand, for example its retarget
      verdict or the hold that parks the change (invariant 5).
- [ ] `tests/soak_known.py`'s docstring names SPEC-108 and the narrowed item and no longer says the
      two causes cannot be told apart, and `soak_known.KNOWN` gains no row (invariant 5).
- [ ] `test_no_known_row_explains_shape_a` passes and still asserts that no live row explains Shape
      A's record (invariant 5).
- [ ] The planted-row test asserts that the old `fenced` lead is not in `open_item_leads()`, that
      the narrowed item's lead is, and that `_shape_a_explainers` reads the planted row with
      `_swap_predicate` under that lead as explaining Shape A's record (invariant 5).
- [ ] `test_the_forced_fenced_choreography_records_the_fixed_record` passes against the new
      `FENCED`, and fails against it with the `_swap_sink` condition of `6430b618` restored, which
      the build watches once (invariant 5).
- [ ] The model soak's pull-request run on the spec's branch is green, and it is settled on that
      run, not before the push (invariant 5).

### FR-004: The record says when a withheld change arms

#### Description:

The completion ritual (`docs/process/completion-ritual.md`) records the rest.

**The decision.** The decision file
`docs/decisions/pipeline/a-shutdown-waits-for-a-swap-in-flight-to-decide-and-a-swap-releases-only-what-the-record-owes.md`
is rewritten in place:

- its fence says that a withheld change arms nothing when its marking take saw the worker it
  retargets retired or the retarget declined, and that it arms when the take did not see the worker
  retired or its section cedes;
- Part 3 says so, with the Overview's argument and Andrew's two answers of 2026-11-29;
- *Not covered* drops the expired-wait `fenced` double close, and adds the residual, the cede cost
  and the four-guard window, the last named as the reason the universal withhold was not taken;
- a `### 2026-11-29` History entry says SPEC-108 narrows SPEC-097 FR-001's kept `fenced` and
  `unfenced` arm to a take that saw no worker, and why.

**The invariants.** `docs/invariants.md` §5 strikes in place, marked as struck by SPEC-108, the
exception "and where such a `shutdown()` gave up waiting on a change whose retarget answered
`fenced`, that change arms again the installed sink the `shutdown()` closed, which is then closed a
second time at the same write count". In its place it records two narrower exceptions (SPEC-108,
`architecture.md` §12):

- a change whose marking take saw no worker, or saw the worker unretired, keeps its arm when it
  retargets that worker, so where the worker writes nothing to the sink afterwards, the sink is
  closed a second time in sequence at the same write count;
- a withheld change whose section cedes a kept sink into the graph it installs still arms that
  graph, so where a stop had already closed it, that graph's root, a caller's wrapper in the
  measured case, is closed a second time in sequence at the same write count. Its member is closed
  after its last write where the wrapper forwards its close, or where the member was armed before
  the swap read the graph.

The exception for a change that starts after a `shutdown()` and retargets a worker built during it
is kept.

**`docs/architecture.md` §12: narrowed, not resolved.** The item *A `fenced` retarget whose stop's
wait ran out re-arms the sink the stop closed…* stays under `### Open`, rewritten in place to the
residual and the cede cost. Its new lead is: **A sink change a shutdown withheld still arms the
sink it installs where the marking take did not see the worker retired or its section cedes a kept
sink, so that sink can be closed a second time at the same write count.**

This spec decides to keep an open item rather than move it to `### Resolved`, for three reasons:

- §12 is where a defect against an invariant that nothing has scheduled lives, and both closes
  are defects against invariant 5's "once".
- Both record Shape A's soak record exactly. A scheduled night that meets them goes red, and
  `FILED_NIGHTS` files a night under a §12 lead.
- The item's history belongs with what is left of it.

On `main` the item already names run 46081483295 and carries the diagnosis. What changes:

- the old lead is kept in the body, struck, with the windows SPEC-108 closes recorded as closed by
  it: the expired wait, the soak's late-worker order whose last take saw the worker retired, and
  the two cede gaps (no-worker `joining`, worker-branch `declined` `joins`), which were gaps in
  1.3.0;
- it names the two later runner sightings under *Evidence*, and says the record cannot tell
  whether each fell in the closed window or in the residual;
- its **Closed by** route, a `fenced` arm that can tell a sink the worker wrote to, is struck and
  followed by the route taken, the keyed withhold. A new **Closed by** names what each residual
  case needs, as *Scope* states it;
- its sentence that the probe and the diagnosis are not in the repository yet is struck in place
  and followed by the six probes' paths;
- its two stale passages, the `tests/soak_known.py` docstring and invariant 5's exceptions, are
  marked as corrected by SPEC-108.

**The resolved SPEC-097 item** changes in three places:

- its bound "**On `fenced` and `unfenced`, the swap's arm stays.** It is the only arm the worker's
  new sink gets" is marked as narrowed by SPEC-108, to a take that saw no worker;
- its closure clause "on `fenced` and `unfenced` it keeps its arm" is marked the same way;
- its last sentence, which calls the `fenced` item open, says that SPEC-108 closed its expired-wait
  window and names the narrowed item.

The orphan late-write item gains one sentence saying that the sliver FR-002 records now reaches it.

**A new §12 open item.** Its lead is: **A written member beneath a caller's wrapper that does not
forward its close, armed after a swap read the graph, is never closed.** Its evidence is
`spec108_joins.py`'s `noforward` forms. K was never closed, 5 of 5 each, on the built tree, on that
tree without the `joins or` term, and on `main`. The cause it states is that `_attach_written`
runs at the swap's start, so a member armed later is not recorded as written beneath the holder,
and the SPEC-101 after-holder close does not reach it. SPEC-108 neither introduces nor fixes it.

**SPEC-097.** SPEC-097 FR-001's sentence "On `fenced` and `unfenced` the arm stays, because it is
the only arm the worker's new sink gets" is struck in place and marked superseded by SPEC-108
FR-001, which keeps it only for a take that saw no worker or a cede.

**The release notes.** A caller can see this change only as a sink closed once where it was closed
twice, and a member closed where it was left unclosed. So step 6 owes the pending release notes an
entry. `v1.3.0` is released, so the next release gets a new pending file,
`docs/release-notes/v1.3.1.md`. It is headed as "The next log-foundry release", with its number
decided at tagging, as the pending notes before 1.3.0 were.

Its *Fixed* entry says:

- a sink a `configure()` installs during a concurrent `shutdown()` that had already seen the
  worker is now closed once, after its last write;
- a sink inside the graph a `configure()` installs is now closed after its last write in the narrow
  cases where 1.3.0 left it written after its close and never closed again: with no worker
  running, and after a worker declined the new sink.

It names the 1.3.0 known gap it closes in the measured order, *A sink `configure()` installs can
still be closed twice, one close after the other, in a narrow race with `shutdown()`*, and 1.3.0's
remaining expired-wait case ("Two cases remain" under that release's SPEC-097 entry). Its *Known
gaps* section carries the residual and the cede cost, each in sequence and losing nothing, and the
never-closed member beneath a caller's wrapper that does not forward its close. The notes
claim no close for a write an orphan log made while the `shutdown()` was taking the sink.

#### Acceptance Criteria:

- [ ] The decision file's `description`, Part 3 and *Not covered* no longer say a withheld change
      arms on every `fenced` or `unfenced` retarget, and they name the key and the cede exception.
      *Not covered* names the residual, the cede cost and the four-guard window. Its History opens
      with a `### 2026-11-29` entry naming SPEC-108 and SPEC-097 FR-001. After that,
      `sh scripts/gen-index.sh` leaves no diff.
- [ ] In `docs/invariants.md` §5, the expired-wait `fenced` exception is struck through and marked
      SPEC-108, the two narrower exceptions name SPEC-108, and the late-worker exception reads as it
      does at `6430b618`.
- [ ] The old `fenced` lead is not in `open_item_leads()` and the narrowed lead is. The narrowed
      item records the windows and both cede gaps as closed by SPEC-108, names runs 46278679236 and
      46279936615. Its sentence "The probe and the diagnosis are not in the repository yet" is struck
      in place and followed by a pointer to the six probe paths, which appear in it.
- [ ] §12 `### Open` carries the new never-closed-member item, with its lead in
      `open_item_leads()` and `spec108_joins.py`'s `noforward` evidence.
- [ ] In the resolved SPEC-097 item, the sentence "On `fenced` and `unfenced`, the swap's arm
      stays." and the clause "on `fenced` and `unfenced` it keeps its arm" are each marked as
      narrowed by SPEC-108, and that item's last sentence names the narrowed item.
- [ ] The orphan late-write item names SPEC-108 and the sliver in one sentence.
- [ ] SPEC-097 FR-001's kept-arm sentence is struck and followed by "superseded by SPEC-108
      FR-001".
- [ ] `docs/release-notes/v1.3.1.md` exists, and its heading begins "The next log-foundry release".
      Its *Fixed* entry names SPEC-108 and the 1.3.0 known gap by its heading, and its *Known gaps*
      carries the residual, the cede cost and the never-closed member.
- [ ] `sh scripts/spec-lint.sh`, `sh scripts/docs-lint.sh` and
      `poetry run python scripts/docstring-lint.py` exit 0.
- [ ] Serves invariant 5: its list of recorded exceptions swaps one broad exception for two narrower
      ones, and this FR is where that is written.

---

## Configuration / Environment

No configuration key, environment variable or setting is added. The release constraint the first
draft carried, that nothing changing `src/` is pushed before 1.3.0 is tagged, is met: `v1.3.0` is
on the remote. `a804042` is its annotated tag object, which points at the commit `d7edb005`.

## Data Model

```python
# src/log_foundry/_lifecycle.py, _Operation
self.withheld: bool                  # set True, under _state._lock, by a _close_owed take of self.installing
self.withheld_saw: Worker | None     # new: the worker that take read, if retired, else None; last mark wins
```

## API / Interface Contract

No public surface changes. The private shapes the build changes, as the measured keyed tree wrote
them:

```python
# src/log_foundry/_lifecycle.py, _close_owed's take section
for swap in tuple(_state._swaps_running):
    installing = swap.installing
    if installing is not None and any(installing is sink for sink in taken):
        swap.withheld = True
        swap.withheld_saw = worker if _state.live_worker() is None else None   # new: retired only

# _swap_sink, no-worker branch
if not op.withheld or joining:              # was: if not op.withheld:
    _state._closes.arm(new_sink)
    armed = True

# _swap_sink, worker branch, after Worker.retarget returns: the arm moves below joins
joins = [...]                               # unchanged
if joins or not (
    op.withheld
    and (outcome.verdict == "declined" or op.withheld_saw is worker)
):                                          # was, above joins: if not (op.withheld and outcome.verdict == "declined"):
    _state._closes.arm(new_sink)
for sink in joins:
    _state._closes.cede(sink)
```

## File & Folder Structure

```
src/log_foundry/_lifecycle.py                    # FR-001: the key, the two conditions, the docstrings
tests/test_shutdown_mid_swap.py                  # FR-001, FR-002: forced tests, controls, cede tests, guard tests, renamed first-window test
tests/_spec108_fork_child.py                     # FR-002: new; the fork test's child script, run in a fresh interpreter
tests/test_worker_predicate_roster.py            # FR-001: the replaced and added rows
tests/test_model_oracles.py                      # FR-003: FENCED and SHAPE_A's docstrings
tests/test_soak_known.py, tests/soak_known.py    # FR-003
docs/audits/2026-11-14-probes/verification/spec108_forced_retarget.py     # FR-003
docs/audits/2026-11-14-probes/verification/spec108_forced_same_sink.py    # FR-003
docs/audits/2026-11-14-probes/verification/spec108_residual_no_write.py   # FR-003
docs/audits/2026-11-14-probes/verification/spec108_cede.py                # FR-003
docs/audits/2026-11-14-probes/verification/spec108_joins.py               # FR-003
docs/audits/2026-11-14-probes/verification/spec108_fork.py                # FR-003
docs/audits/2026-11-14-probes/README.md          # FR-003: the list and its counts
docs/decisions/pipeline/a-shutdown-waits-for-a-swap-in-flight-to-decide-and-a-swap-releases-only-what-the-record-owes.md  # FR-004
docs/invariants.md, docs/architecture.md         # FR-004
docs/specs/SPEC-097-lifecycle-command-path.md    # FR-004: the superseded sentence
docs/release-notes/v1.3.1.md                     # FR-004: new
```

## Implementation Phases

**Watching a test red against another tree.** Several criteria ask for a test to be watched red
against a tree that is not the branch. Those trees are:

- `src/` at `6430b618`;
- the **universal-withhold tree**: `src/` at `6430b618` with the worker-branch arm's condition
  replaced by `if not op.withheld:` and nothing else changed;
- the built tree with the `joins or` term removed;
- the **existence-key tree**: the built tree with the key set as `swap.withheld_saw = worker`.

`pyproject.toml` sets pytest's `pythonpath = ["src"]`, which goes ahead of `PYTHONPATH`, so
`PYTHONPATH=<copy>/src poetry run pytest` runs the worktree's own `src/` and every such watch reads
green, vacuously. Run a watch from a whole-repo copy carrying the modified `src/`, or pass
`-o pythonpath=` with `PYTHONPATH` pointing at the modified `src/`, and confirm which tree ran
(`log_foundry.__file__`). Watches run single test files only. Never run the whole suite with
`-o pythonpath=`, because `test_model_cells`' void-run guard then fails 644 tests. The probes are
plain scripts run with `PYTHONPATH`, and are not affected.

**A red watch must fail for its criterion's reason.** Each forced test records its premise values
as it runs, for example `owes_close` before the release, the retarget's verdict, the `withheld` mark
and `withheld_saw`, and asserts them only after the assertion on the close record. A watch against
another tree then fails on the close record the criterion names, not on a premise that tree
changes.

### Phase 1: The keyed withhold, its tests and its probes (FR-001, FR-002, the probes of FR-003)

- Bring the six probes in, with their exit codes, and run each 10 times in each form against
  `6430b618`'s `src/`.
- Write the retarget and same-sink forced tests and their controls with hold points, and watch
  each forced test red against `6430b618`.
- Write the cede tests, the late-worker guard tests and the window-row tests. Watch them red
  against the universal-withhold tree, and watch the no-worker twin red against `6430b618`.
- Add `withheld_saw` and the two conditions. Watch the `p_joins` `fenced` test red with the
  `joins or` term removed, and the fork test red against the existence-key tree.
- Replace and add the roster rows, rewrite the docstrings, write the after-close writer tests,
  rewrite and rename the first-window test, and run the probes 10 times each against the built
  `src/`.

### Phase 2: The soak's known shapes and the record (rest of FR-003, FR-004)

- Rewrite `FENCED`, the tests in `tests/test_soak_known.py` that read it, the planted-row test and
  `tests/soak_known.py`'s docstring, and watch the re-recording test fail with the old condition.
- Rewrite the decision file, replace the invariant 5 exception, narrow the §12 item, file the new
  §12 item, mark the
  resolved SPEC-097 item and SPEC-097's sentence, add the orphan item's sentence, write
  `docs/release-notes/v1.3.1.md`, and regenerate the indexes.

## Evidence

- **The sites**, read at `6430b618`. Its `_lifecycle.py`, `worker.py` and `sinks/_engine.py` are
  byte-identical to `72c5001f`'s:
  - The withhold is set in `_close_owed`'s take section (`src/log_foundry/_lifecycle.py:5271-5274`),
    after that section reads `worker = _state.worker_exists()`. The no-worker arm is
    `if not op.withheld:` (`:6722`). The worker-branch arm is
    `if not (op.withheld and outcome.verdict == "declined"):` (`:6740`), above `joins`.
  - The no-worker branch cedes `joining` (`:6718-6720`) and the worker branch cedes `joins`
    (`:6757-6758`). `_CloseRegistry.cede` (`:697`) says "A ceded sink is neither owed nor in flight,
    by design, because its holder is owed".
  - `Runtime.worker_exists` returns "The process worker if one was ever built, retired or not".
    `_state._worker` is assigned only in `_get_worker` (`:4698`), inside `if worker is None`.
    `_clear_after_fork` clears `_swaps_running` (`:1938`).
  - Every `_close_owed` call is in `_shutdown_worker`, which the exit handler registers (`:4729`).
    `Worker.retarget` (`src/log_foundry/worker.py:1870`) reads the retirement count and reassigns
    in one `self._lock` section, and `claim_stop` is at `:2105`.
- **The coordinating session's measurements**, on macOS with Python 3.13.1, a fresh process per
  run, 3 runs each. The existence-key tree was compared with `main`'s `src/`; the retirement key
  changes none of these results, by the execution review:
  - `forced_shape_a_retarget.py` and `forced_shape_a.py`: 0 double closes, forced and control, on
    the keyed tree; `main` double-closes 3 of 3.
  - `probe_sequential.py` and `probe_built_after_first_take.py`: 0, the last close after the last
    write, as on `main`.
  - `r3/rows.py` rows 3a, 3b, 3c and 2: 0 of 3 each, with no overlap. They were 5 of 5 red on the
    universal withhold with the worker's arm, and none on `main`.
  - `cede_wrap.py`, both forms: K closed after its last write, and W closed twice in sequence at
    one count, as on `main`.
  - `cede_no_worker.py`, both forms: fixes `main`. W is closed twice at one count, and K after its
    last write.
  - `probe_residual_no_write.py` and `a1_engine_arm_straddle.py`: S1 closed twice at count 1, as on
    `main`, which is the recorded residual.
- **The execution review's measurements**, 5 runs each unless stated:
  - `p_fork.py`: on the existence-key tree, S1 written after its last close and never closed again
    in 5 of 5. On `main`, S1 closed after its last write in 5 of 5. On the retirement-key tree, 0 in
    3 of 3, with every other probe unchanged.
  - `p_joins.py declined`, K written after its last close and owed by nothing: on `main` 5 of 5,
    and with a shipped `MultiSink` 3 of 3. `p_joins.py fenced` gave the same without the `joins or`
    term.
  - `p_joins.py … noforward`: K never closed on the built tree, on that tree without `joins or`, and
    on `main`, 5 of 5 each.
  - Spot-checked by this spec's author, one run each against `main`'s `src/` and the retirement-key
    tree:

    | Form | `main` | retirement key |
    |---|---|---|
    | `p_joins.py declined` | 4 | 3 |
    | `p_joins.py fenced` | 3 | 3 |
    | `p_joins.py declined noforward` | 4 | 4 |
    | `p_fork.py` | 0 | 0 |

    The probe's exit 3 is the cede cost, and its 4 is K lost.
  - The roster walker's `_sites` over the retirement-key tree, diffed against `main`'s, reports the
    three sites FR-001 names and drops the two it replaces.
- **Two more runner sightings of Shape A's record**, on `Model soak` measurement dispatches of
  SPEC-109's branch on trees based on `72c5001f`, read with `gh run view <id> --log-failed`:
  - run 46278679236, `[deliver-seed73900]`, sink 3, `CloseBroken:repeat@3` with writes 3. The first
    close is preceded by
    `note arm(writer:_note_orphan_emit) write note write write(log-foundry-worker) take(_close_owed) arm(change:_swap_sink)`.
    The second close, 12.3 ms later, is preceded by a later swap's stale `take(_swap_sink)`;
  - run 46279936615, `[emit-seed91476]`, sink 1, `CloseBroken:repeat@2` with writes 2. The first
    close is preceded by `note arm(writer:_note_orphan_emit) write note write take(_close_owed)
    arm(change:_swap_sink)`, with no worker write to that sink. The second close, 4.3 ms later, is
    preceded by `take(_close_owed)`.

  Both match Shape A's record, and no known row explains either. The record does not carry whether
  the marking take saw the worker retired, so it cannot tell the window SPEC-108 closes from the
  residual it records.
- **Earlier measurements behind the rejected designs**, by the coordinating session and two spec
  reviews, 5 runs each:
  - The universal withhold alone: `probe_sequential.py` and `probe_built_after_first_take.py` each
    written after the last close and owed nothing in 5 of 5.
  - With the worker's arm, before its engine-path gate: `a1_engine_arm_straddle.py` closed S1 twice
    at count 1 in 5 of 5. With the gate and without the cede exception, `cede_wrap.py` exited 4 in
    5 of 5. With the cede exception, the rows were reachable 5 of 5 each.
  - With the four-site guard added, the rows were 0.
  - The orchestrator's first measurement, against `72c5001f`: the retarget probe closed S1 twice at
    `[2, 2]` in 10 of 10 forced runs and 0 of 10 controls, and the same-sink probe with its log
    call likewise. Against `git archive v1.2.0`, the retarget probe closed S1 twice forced and once
    in control.
- **Measured by this spec's author**, on macOS with Python 3.13.1, a fresh process per run, with
  `python -I` and the tree's `src` first on `sys.path`, printing `log_foundry.__file__` to confirm
  the tree:
  - The same-sink probe with its log call outside a span taken out closed S2 twice at `[1, 1]` in 5
    of 5 forced runs and once at `[1]` in 5 of 5 controls against `src/` at `72c5001f`.
  - FR-001's no-worker twin, a variant of `cede_wrap.py`, 3 runs per form and tree. On `main`'s
    `_lifecycle.py`, every run left K written after its last close and owed by nothing (exit 4), and
    with `noforward` K was never closed. With the cede exception, every run closed K after its last
    write and W twice at count 1. With W forwarding its close, K's closes entered at `[1, 2, 2]`.
    The pair at 2 reads as the SPEC-101 exception invariant 5 records for a caller's wrapper that
    closes its member.
  - On the universal-withhold tree (the one-line `if not op.withheld:` on the worker branch), 3
    runs each: `cede_wrap.py` exited 4 in both forms, with K written after its last close. Rows 3a
    and 3c exited 4, with a close overlapping a write. On the keyed tree, row 3a exited 0.

## Revision history

- **2026-11-29, drafted.**
- **2026-11-29, revised after the spec review.** The review found a blocker: the draft's argument
  that no arm is needed rested on every stop claiming the worker before any take. A no-worker
  stop's first take can run before any worker exists, so a worker built after it can be retargeted
  by a withheld change and then write the closed sink, owed by nothing. The mechanism therefore
  gains the worker's arm on its miss and the `_held`-before-`sink` order (FR-001, FR-002), and the
  claim-ordering paragraph is gone. The keyed alternative is recorded as rejected, with numbers. The
  ordering test is dropped, since it answers `unfenced`, and FR-001's `_held` test replaces it. A
  third probe is added. FR-004 names the resolved SPEC-097 item's kept-arm sentence, its §12
  criteria are re-read against `main`, which already names the run and the diagnosis, and the
  release constraint is recorded as met. Andrew's acceptance of the orphan sliver was given before
  this revision, which does not change that case.
- **2026-11-29, revised after the second spec review** (adversarial execution, nothing blocking).
  The engine-path arm is made only for a sink the engine will call, since an arm before
  `run_delivery`'s `None` left an emit-only sink armed and unwritten across a reassign; a straddle
  test is added, and FR-002's twin-removal criterion is run against the restricted tree, where it
  discriminates. The spec now says how to watch a test red against another tree, given pytest's
  `pythonpath`. The `_held` claim is scoped to a retarget no other overlaps, the tag is cited with
  its commit, the invariant 5 quote starts where it is verbatim, and the Evidence table says which
  tree "revised" was.
- **2026-11-29, revised after the plan review.** The plan review found a blocker. With the
  withhold universal, a cede leaves its member owed by nothing, because `_CloseRegistry.cede`
  relies on an owed holder. On Andrew's answer of 2026-11-29 ("Keep the arm only for a cede"), a
  withheld change still arms `new_sink` when its section cedes, on both branches, and FR-001 tests
  both. The no-worker twin is a gap on `main` since SPEC-097. Its cost, a graph root closed twice
  in sequence at one count, becomes a narrower recorded exception of invariant 5, and §12 keeps a
  narrowed open item rather than resolving the `fenced` one. A fourth probe is added. Also from
  that review:
  - forced tests assert their premises after the close record;
  - `_probe` is imported from `sinks.verdict`;
  - the probe-gate residual is recorded;
  - the stale-take test's docstring may change;
  - watches use single test files.
- **2026-11-29, mechanism replaced after the plan's probes.** Withholding the arm on every `fenced`
  or `unfenced` retarget left the worker's live sink owed by nothing until its next write. In that
  window four SPEC-087 guard paths, which read "in use" from the owed record, closed a sink under a
  live write: the sweep's rows 3a, 3b, 3c and 2, each 5 of 5, and none on `main`. On Andrew's answer
  of 2026-11-29 ("Keyed withhold"), the spec now keys the withhold on whether the marking take saw
  the worker the change retargets, and keeps the cede exception. The worker's arm, its engine gate
  and the `_held` reorder are removed, and `worker.py` no longer changes. The keyed design was
  first recorded as rejected because it leaves the residual double close. It is now chosen, and
  that residual becomes a recorded exception of invariant 5, beside the cede cost. The window rows
  become FR-002's second-angle tests, and the rejected designs are recorded with their numbers.
- **2026-11-29, revised after the execution review.** The review found a blocker. Keyed on the
  worker's existence, the withhold dropped the arm in a forked child continuing a stop, whose first
  take saw the child's worker unretired, and the worker then wrote the closed sink. The key is now
  the worker's retirement, and the safety argument rests on the retirement and the claim sharing a
  section. The roster instruction names the three sites the walker reports. The `joins or` term
  gets its order from `p_joins.py`, and the worker-branch `declined` cede gap is named beside the
  no-worker one. The cede cost no longer overclaims the member's close. A never-closed member
  beneath a non-forwarding wrapper is filed as a new §12 item. Two runner sightings, a fork test and
  two probes are added.
- **2026-11-29, corrected from the plan's measurements.** FR-002's traced-call writer is restated
  for the no-worker withheld order, where the call builds the process's first worker. After a
  `shutdown()` the worker stays retired and a traced call writes nothing, so the worker case cannot
  arise. The fork test runs a fresh interpreter on `tests/_spec108_fork_child.py`, because
  `run_in_child` leaves through `os._exit` and no exit drain would run.
- **2026-11-29, corrected by the build.** The probes check their premises before any defect, so
  the exit order is 2, 3, 1, 0: with 3 and 1 first, a premise recorded at the end of a run exited
  1 when broken on a tree that still closes twice (the plan review). Every probe premise holds on
  `6430b618` and on the built tree alike. The stale-take test's sentence "on ``fenced`` its arm
  stays regardless" is still true under the keyed withhold, since a swap's stale take records no
  `withheld_saw`, so it is left as it is.
- **2026-11-29, after the second diff review and the rebase onto SPEC-110** (`0e96628a`). A forced
  last-mark test, `test_the_last_marking_take_decides_what_a_withheld_change_saw`, holds that the
  last marking take decides `withheld_saw`, since a first-mark-wins mutant survived every
  behavioural test. After the rebase `FENCED` left `_SHAPE_A_RECORDS`, and
  `OWNERS_AT_6430B618["fenced"]` became `[3]`, a fixture change. The review's false not-decided line
  is filed in §12, not fixed here. The soak consequence of the orphan sliver is recorded in the
  delivery doc and §12.
