---
type: Spec
id: SPEC-108
title: "A Sink Change a Shutdown Withheld Arms Nothing"
description: "Stops a configure(sink=...) that a concurrent shutdown() overtook from arming the sink that shutdown() already closed, on every retarget verdict, and has the worker arm the sink it is about to write when nothing owes it, as the orphan path does, so the sink a caller installs is closed once, after its last write, rather than a second time at the same write count by a later shutdown() or the exit."
spec_status: In Progress
depends_on: [SPEC-097, SPEC-099]
---

## Overview

A caller who installs a sink with `configure(sink=…)` while another thread is in `shutdown()` can
have that sink closed twice: once by the `shutdown()`, and again, with nothing written in between,
by a later `shutdown()` or by the process exit. The two closes run one after the other and lose no
event, but a sink's `close()` is the caller's own code, and invariant 5 promises it runs once. This
spec makes the change that the `shutdown()` overtook leave that sink alone, and makes every writer
of the sink, the worker included, answer for its own write, so the sink is closed once, after its
last write.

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

**Why the change's arm cannot simply be dropped.** On the no-worker branch of `_shutdown_worker`,
the first `_close_owed` take can run while no worker exists at all, so it cannot decline for a late
worker's signal. A worker W built after that take, on S0, can then be retargeted by a change the
take already marked withheld: W's epoch has not been passed, so the reassign succeeds, the retarget
answers `fenced`, and W can then write S1 after S1's close. With the change's arm withheld and
nothing else changed, S1 is written after its last close and owed by nothing, so neither a later
`shutdown()` nor the exit closes it. Today the kept arm happens to cover that write.

**So every writer arms for itself.** This spec has three parts:

1. A withheld change arms nothing, on every verdict, as the no-worker branch already does.
2. The worker arms the sink it is about to write when nothing owes it. Before each sink call on the
   drain thread, `Worker._emit` calls `_lifecycle.rearm_if_released` on the very object that call
   then writes. On the engine path it arms only a sink the engine will call, one that offers
   `deliver`, since `_engine.run_delivery` returns `None` without calling a sink that does not.
   That is the orphan path's arm on its owed miss (`_note_orphan_emit`), made on the worker path,
   so both delivery paths now arm for their own write (invariant 6).
3. `Worker.retarget` rebinds `_held` before `self.sink` in its reassign section, so after a
   retarget that no other retarget overlaps, the drain thread never reads a sink it does not hold.
   That is why the worker's owed check and its write cannot straddle a take. A take requires
   `not Runtime.held(sink)`, and `Worker.may_be_inside` is true while the thread lives and the sink
   is in `_held`. Two unserialized retargets, after `config.py`'s "proceeded alongside" line, can
   still leave `self.sink` out of `_held` through the fence's prune of the displaced sink
   (`worker.py:1998`). That case predates this spec, is announced as "may be closed twice", and is
   not changed here.

The other writers already arm for themselves: an orphan log on its owed miss, a worker built later
at its build (`_get_worker`), and a factory sink by `rearm_if_released`. The exit drain is
`_shutdown_worker` too, so its takes are the same takes.

**The one consequence, accepted by Andrew on 2026-11-29 ("Accept, record it").** With four threads,
an orphan log that passed its owed check before the stop's take writes to the sink after the close
while a concurrent change installing that same sink is still deciding. Today that change's arm
happens to close the sink again after that write. After this spec the write is the open §12 item
*An orphan log that passed its owed check before a `shutdown()` took its sink writes after the
close, and the sink is owed nothing*, which already occurs with no sink change. Andrew accepted it
before the mechanism was revised to add the worker's arm. The revision does not change it: the
worker's arm answers only the worker's own writes, so this is still the only interleaving that loses
an accidental close. No new kind of exception appears. FR-002 records it.

## Scope

### In Scope

- `_swap_sink`'s worker branch arming nothing for a withheld change, on every retarget verdict, and
  `Worker.retarget` rebinding `_held` before `self.sink` (FR-001).
- The worker arming the sink it is about to write when nothing owes it, and holding every write a
  caller relied on to the close it is owed, with the one recorded consequence (FR-002).
- The three forced probes brought into the repo, and the soak's known-shape file and its tests
  brought to the fixed record (FR-003).
- The record: the decision file, invariants 5 and 6, `docs/architecture.md` §12, SPEC-097 FR-001's
  superseded clause, and the pending release notes (FR-004).

**The twin paths** (invariant 6). The two delivery paths are the orphan path, which arms on its
owed miss in `_note_orphan_emit`, and the worker path, which after this spec arms on its miss in
`Worker._emit`. The worker path has two sink calls, the engine's `run_delivery` and each 1.x
`emit` attempt, and both arm. `_swap_sink` has two branches, no-worker and worker, and the worker
branch has three verdicts, `fenced`, `unfenced` and `declined`. The retarget reaches `fenced` by a
reassign or by a same-sink answer at once. One rule holds on all of them: a withheld change does
not arm. The stopping calls are a `shutdown()` on another thread and the exit drain, which are both
`_shutdown_worker`, on its worker branch and on its no-worker branch with a late worker.

### Out of Scope

- **Keying the withhold on whether the marking take saw the worker the change retargets.**
  Rejected. That design keeps the arm when the take ran before any worker existed, so it fixes
  `probe_sequential.py` and `probe_built_after_first_take.py` (0 of 5 runs each written after the
  last close). But it leaves the residual double close: `probe_residual_no_write.py` closes S1
  twice at count 1 in 5 of 5 runs.
- **A write counter**, so that a withheld change could tell a sink written after the stop's take.
  Rejected as unneeded once every writer arms for itself.
- **The orphan late-write item's own fix.** The §12 item *An orphan log that passed its owed check
  before a `shutdown()` took its sink writes after the close…* stays open, and FR-004 adds one
  sentence to it.
- **Relabelling the soak's arms.** The worker's arm records in the soak as a non-writer arm by
  `rearm_if_released`, printed `arm(change:rearm_if_released)`, as a factory sink's arm already
  does. The repeat rule does not need to read it as a writer's arm. The worker makes it just before
  its sink call, so a close it makes owed follows a write, which moves the count. An arm with no
  write after it would be a real second close at one count, and the soak should report that red.
- **The soak's timing ceiling** (SPEC-109).
- **Any `configure()` docstring claim about closes.** `config.py`'s *Every sink this has been given
  is closed* paragraph belongs to a separate §12 item, and this spec neither edits it nor makes it
  stronger.
- **A new `KNOWN` row** in `tests/soak_known.py`, for this shape or any other.
- **Invariant 5's exception for a change that starts after a `shutdown()` and retargets a worker
  built during it**, which says the change may "leave the sink that change installs open until a
  later `shutdown()` or the exit closes it" (in `docs/invariants.md` a struck clause sits between
  "may" and "leave", so the quote starts at "leave"). It still holds where the stop does not take
  the sink, which is the order with no log call, and it stays.
- **`README.md`.** It says nothing about this behaviour and is not changed.

---

## Functional Requirements

### FR-001: A withheld sink change arms nothing, and the worker holds a sink before it can read it

#### Description:

In `_swap_sink`'s worker branch the condition on the arm after a retarget becomes
`if not op.withheld:`, the rule the no-worker branch already keeps at its own arm. Once a stop's
`_close_owed` take has taken the sink a change installs and marked the change `withheld`, the
change arms nothing for a second close. This holds whether the retarget answered `fenced` (by a
reassign or at once on the same sink), `unfenced` or `declined`, and on the no-worker branch as
before. A change that is not withheld arms as it does today. A retarget that raises arms nothing,
as today.

In `Worker.retarget`'s second `self._lock` section, the one that reads the retirement count and
reassigns, the `_held` rebind moves before the `self.sink` assignment, and the method's docstring
says why. The drain thread reads `self.sink` with no lock. With the old order, it could read the
new sink before `_held` held it, so a take could pass `Runtime.held` and close a sink the thread
was about to write. The claim is for a retarget no other retarget overlaps: an unserialized pair
can still leave `self.sink` out of `_held` through the fence's prune of the displaced sink
(`worker.py:1998`), which predates this spec, is announced by `config.py` as "may be closed
twice", and is not changed here.

`tests/test_worker_predicate_roster.py` keys each predicate by its text and occurrence, so its row
for `not (op.withheld and outcome.verdict == 'declined')` becomes a second `not op.withheld` row,
occurrence 1, with its reason. `_swap_sink`'s docstring currently says the owner arms the new sink
"whether or not the worker adopted it" and that a declined sink is armed anyway. It is rewritten to
say a withheld change arms nothing on any verdict, because every writer arms for itself.

A test this FR watches red against a tree other than the branch is run as *Watching a test red
against another tree*, under Implementation Phases, says: pytest's `pythonpath` otherwise runs the
worktree's own `src/`.

#### Acceptance Criteria:

- [ ] A deterministic test of the retarget path in `tests/test_shutdown_mid_swap.py`, derived from
      `spec108_forced_retarget.py`, has the retarget answer `fenced` with a reassign and the change
      marked `withheld`. S1 is closed once, at its last write count, after the exit drain's take
      (`_lifecycle._close_owed()`) has run (invariant 5).
- [ ] A deterministic test of the same-sink sub-path, which makes no log call outside a span, has
      the retarget answer `fenced` with `previous is S1` and the change marked `withheld`. S1 is
      closed once, at its last write count, after the exit drain's take has run (invariants 5
      and 6).
- [ ] Each of the two tests is red against the current `_swap_sink` condition, with S1 closed twice
      at one write count, and is watched red once in the build.
- [ ] Each test's control, the same choreography with the change deciding before the stop's last
      take, closes S1 once at its last write count, with the change not withheld (invariant 5).
- [ ] In both forced tests, `_lifecycle.owes_close(S1)` is false when `configure()` returns
      (invariant 5).
- [ ] A test records, each time `Worker.retarget` assigns the worker's `sink`, whether `_held`
      already holds that sink. It holds it on every assignment, and the test is watched red once
      with the two statements swapped back (invariant 5).
- [ ] `tests/test_worker_predicate_roster.py` passes with the replaced row, and no other row
      changes (invariant 6).
- [ ] These pass with no edit (invariants 5 and 6):
      `test_a_no_worker_swap_does_not_arm_a_sink_a_concurrent_shutdown_closed_since_the_write`,
      `test_a_retarget_answering_declined_does_not_arm_a_sink_a_concurrent_shutdown_closed` and
      `test_a_stale_take_by_a_second_change_does_not_withhold_the_first_changes_arm` in
      `tests/test_shutdown_mid_swap.py`, and
      `tests/test_shutdown_lifecycle.py::test_a_declined_swap_does_not_re_arm_a_sink_a_stop_closed_so_the_trade_is_reversed`.

### FR-002: The worker arms the sink it is about to write when nothing owes it

#### Description:

`Worker._emit` reads `self.sink` once into a local for the engine path, arms that local with
`_lifecycle.rearm_if_released` when the engine will call it, and passes it to
`_engine.run_delivery`. On each 1.x attempt it calls `rearm_if_released` on the sink it read for
that attempt (`sink = self.sink`) before `sink.emit`.

**The engine-path arm is made only for a sink the engine will call.** `_engine.run_delivery`
returns `None` without calling a sink that offers no `deliver` (`sinks/_engine.py:2078-2080`), and
the 1.x loop then reads `self.sink` again. An arm made before that `None` arms an emit-only sink
the engine never writes, and a reassign landing between the two reads leaves that sink armed and
unwritten, so a later take closes it a second time at one count. A reviewer forced this with a
zero-budget `configure(sink=S2)` whose retarget answers `unfenced`: S1 was closed twice at count 1
in 5 of 5 runs with the arm unrestricted, and once in 5 of 5 with the engine-path arm made only
when `_engine._probe(target) is not None`. The shape is the plan's to choose, a gate on the probe
in `_emit` or the arm moved into `run_delivery` after its `_probe`. The requirement is that no arm
on the engine path precedes a `None` return.

Those are the worker's only two sink calls, the ones
`tests/test_soak_known.py`'s write-site roster names. When the record owes the sink, the check is
one unlocked dict lookup per call. The lock is taken only on a miss. The drain thread already takes
`_state._lock` there for a `_FactorySink`, whose `_hand` calls `rearm_if_released(self)` on the
thread that emits to it, and at that call the drain thread holds no other library lock, so no new
lock order is added. The arm is the same `_CloseRegistry.arm` the orphan path makes, so whatever
ownership decides at the close is decided the same way on both paths.

`rearm_if_released`'s docstring is rewritten for its new caller. It says the drain thread calls it
before each sink call, and why that call still makes no `Runtime._move`: a worker exists whenever
it is called there, either live, which is `RUNNING`, or retired, with a retirement counted, which is
`CLOSED`, so the arm cannot change the stored state. `Worker._emit`'s docstring says it arms the
sink it writes when nothing owes it. `tests/test_lifecycle_races.py`'s disposition for
`("rearm_if_released", "arm", 0)` names the worker's call beside the setter's.

**The writes this FR holds to their close.** First, a worker built after a no-worker stop's first
take, retargeted to S1 by a change that take marked withheld, which then writes S1. Its tests are
derived from the reviewer's `probe_sequential.py` and `probe_built_after_first_take.py`. Second, the
same order with nothing written to S1 after the reassign, from `probe_residual_no_write.py`. Third,
an orphan log made after the close, which arms on its owed miss, and a traced call made after the
close, which builds a worker that arms at its build.

**The rewritten first-window test.**
`test_a_retarget_answering_fenced_keeps_its_arm_and_closes_the_sink_once_after_its_write` forces
the expired-wait window, in which a `shutdown()` whose wait for a `fenced` change runs out stops
the worker, takes B and closes it. It asserts today that B is owed when `configure()` returns. Its
stop's take comes after the drain thread ended, so after this spec B is closed once. It is renamed
for what it now asserts, for example
`test_a_retarget_answering_fenced_after_an_expired_wait_closes_the_sink_once`, and its docstring
says the arm is withheld.

**The recorded consequence.** An orphan log that passed its owed check before the stop's take, on
a fourth thread while a change installing that sink is still deciding, writes after the close and
is now owed nothing, as the open §12 item *An orphan log that passed its owed check before a
`shutdown()` took its sink writes after the close…* already records with no sink change. The
change's arm used to close the sink again after that write by accident. Andrew accepted the loss of
that accidental close on 2026-11-29, before the worker's arm was added, and the worker's arm does
not reach it. No criterion below forces this case, since its fix is that item's.

**No claim-ordering test.** An earlier draft specified a test holding a change inside
`Worker.retarget`'s reassign section while a stop waits at `claim_stop`, expecting `fenced`. That
order cannot reach `fenced`, because both stop sections move `retirements` before `claim_stop`, so
the held retarget answers `unfenced`. The claim ordering is no longer the safety argument, so the
test is dropped rather than rewritten for `unfenced`. FR-001's `_held` test holds the order that
the argument now rests on.

A test this FR watches red against a tree other than the branch is run as *Watching a test red
against another tree*, under Implementation Phases, says: pytest's `pythonpath` otherwise runs the
worktree's own `src/`.

#### Acceptance Criteria:

- [ ] A forced test derived from `probe_built_after_first_take.py` builds W after a no-worker
      stop's first take and retargets it to S1 by a change that take marked withheld. W writes S1,
      and S1's last close entered after that write, with S1 not owed after the exit drain's take
      (invariants 2, 5 and 6).
- [ ] The test runs over an emit-only S1 and over an S1 offering `deliver`, each against the tree
      whose engine-path arm is restricted as this FR requires. With the `rearm_if_released` call
      removed from the 1.x attempt only, the emit-only case fails because S1 was written after its
      last close. With it removed from the engine path only, the `deliver` case fails for the same
      reason. The build watches each once (invariant 6). Without the restriction, removing the 1.x
      arm is an equivalent mutant, since the engine-path arm already arms an emit-only sink.
- [ ] A forced test derived from the reviewer's `a1_engine_arm_straddle.py` holds the worker inside
      `run_delivery` for an emit-only S1 after the residual order, and a zero-budget
      `configure(sink=S2)` then reassigns the worker to S2 with an `unfenced` retarget. S1 is closed
      once, at count 1, and the test is watched red once against a tree whose engine-path arm is
      unrestricted, where S1 is closed twice at count 1 (invariants 5 and 6).
- [ ] A forced test derived from `probe_sequential.py` reaches the same result, and both forced
      tests are watched red once against a tree with FR-001's two changes and without this FR's
      arm (invariants 5 and 6).
- [ ] A forced test derived from `probe_residual_no_write.py`, in which W writes nothing to S1
      after the reassign, closes S1 once at count 1, and is watched red once against `src/` at
      `d307e376`, where S1 is closed twice at count 1 (invariant 5).
- [ ] After a withheld change's `configure()` returns, a level call made outside any span writes
      S1, `_lifecycle.owes_close(S1)` is then true, and after the exit drain S1's last close entered
      after that write (invariants 2 and 5).
- [ ] After a withheld change's `configure()` returns, a traced call builds a worker that writes S1,
      and after a `shutdown()` S1's last close entered after that write (invariants 2 and 5).
- [ ] The rewritten first-window test, under its new name, asserts the retarget answered `fenced`,
      B was closed once by the stop, `_lifecycle.owes_close(B)` is false when `configure()` returns,
      and after the exit drain B has one close, after its last write (invariant 5).
- [ ] `poetry run pytest --collect-only -q` lists no test named
      `test_a_retarget_answering_fenced_keeps_its_arm_and_closes_the_sink_once_after_its_write`
      (invariant 5).
- [ ] These pass with no edit (invariants 3 and 6): `tests/test_runtime_state.py`'s
      `test_lock_counts_are_pinned`, `tests/test_runtime_holder.py`, and
      `tests/test_soak_known.py::test_every_place_the_library_hands_a_sink_a_batch_is_known`.
- [ ] FR-001's and this FR's forced tests and controls call no `time.sleep` to order their threads,
      and each wait on an event in them is bounded (invariant 5).

### FR-003: The forced probes and the soak's known shapes

#### Description:

Three probes come into the repo in `docs/audits/2026-11-14-probes/verification/`, where the
audit's later probes live:

- `spec108_forced_retarget.py`, from the investigation's `forced_shape_a_retarget.py`;
- `spec108_forced_same_sink.py`, from `forced_shape_a.py` with its log call outside a span taken
  out, the form measured under *Evidence*;
- `spec108_residual_no_write.py`, from the reviewer's `probe_residual_no_write.py`.

Each probe's first docstring line names SPEC-108, as the probe directory's README asks of a file
added after the audit. That README's list names the three, and its counts are rederived by its own
method. Each probe runs as `PYTHONPATH=src python <probe> [control]`. It exits 1 when the installed
sink is closed twice at one write count, 3 when it is written after its last close, 2 when one of
the probe's premises fails, and 0 otherwise, so a broken choreography cannot read as a defect.
`spec108_residual_no_write.py` has no `control` order and ignores the argument.

`tests/soak_known.py`'s module docstring says Shape A's two causes cannot be told apart. After this
spec it says a record of Shape A's shape is a regression of SPEC-097's swap item or of SPEC-108,
and that still no row may explain it. `test_no_known_row_explains_shape_a` stays.

The forced `fenced` record, `FENCED` in `tests/test_model_oracles.py`, becomes the record of the
fixed library: one write, one `_close_owed` take and one close, with no `arm(change:_swap_sink)`
after the take. Its docstring and `SHAPE_A`'s say why. The tests in `tests/test_soak_known.py` that
read it follow:

- `_shape_a_explainers` reads Shape A's record, which stays a repeat;
- the record-naming test reads `arm(change:_swap_sink)` from Shape A's record and asserts it absent
  from `FENCED`'s;
- the close-record test reads one close from `FENCED`;
- the live re-recording test matches the new `FENCED`.

`test_a_planted_fenced_row_is_refused_though_its_item_is_open` is rewritten for an item that has
left `### Open`. The planted `fenced` row now fails the open-item check. The same predicate planted
under a lead still in `### Open` is caught by the Shape A check, which is what
`test_no_known_row_explains_shape_a` exists for. Changing `tests/soak_known.py` runs the model soak
on the pull request (`.github/workflows/model-soak.yml`), which is wanted here, since the worker's
arm adds an arm to the soak's records.

A test this FR watches red against a tree other than the branch is run as *Watching a test red
against another tree*, under Implementation Phases, says: pytest's `pythonpath` otherwise runs the
worktree's own `src/`.

#### Acceptance Criteria:

- [ ] Against `src/` at `d307e376`, `spec108_forced_retarget.py` and `spec108_forced_same_sink.py`
      exit 1 forced and 0 as `control`, and `spec108_residual_no_write.py` exits 1, in 10 of 10 runs
      each (invariant 5).
- [ ] Against the built `src/`, every probe exits 0 in every order, in 10 of 10 runs each
      (invariant 5).
- [ ] Each probe exits 2 when one of its premises is broken by hand, for example its retarget
      verdict or the hold that parks the change (invariant 5).
- [ ] `tests/soak_known.py`'s docstring names SPEC-108 and no longer says the two causes cannot be
      told apart, and `soak_known.KNOWN` gains no row (invariant 5).
- [ ] `test_no_known_row_explains_shape_a` passes and still asserts that no live row explains Shape
      A's record (invariant 5).
- [ ] The rewritten planted-row test asserts that the `fenced` lead is not in `open_item_leads()`,
      and that `_shape_a_explainers` reads a row with `_swap_predicate` under an open lead as
      explaining Shape A's record (invariant 5).
- [ ] `test_the_forced_fenced_choreography_records_the_fixed_record` passes against the new
      `FENCED`, and fails against it with the current `_swap_sink` condition restored, which the
      build watches once (invariant 5).
- [ ] The model soak's pull-request run on the spec's branch is green, and it is settled on that
      run, not before the push (invariant 5).

### FR-004: The record says every writer arms for itself and a withheld change arms nothing

#### Description:

The completion ritual (`docs/process/completion-ritual.md`) records the rest.

**The decision.** The decision file
`docs/decisions/pipeline/a-shutdown-waits-for-a-swap-in-flight-to-decide-and-a-swap-releases-only-what-the-record-owes.md`
is rewritten in place:

- its fence says a withheld change does not arm on any verdict, and that the worker arms the sink
  it is about to write when nothing owes it;
- Part 3 says so, with the blocker order as the reason the worker's arm is needed and the `_held`
  order as the reason its check and its write cannot straddle a take;
- *Not covered* drops the expired-wait `fenced` double close;
- a `### 2026-11-29` History entry says SPEC-108 reverses SPEC-097 FR-001's kept `fenced` and
  `unfenced` arm, and why.

**The invariants.** `docs/invariants.md` §5 strikes in place, marked as struck by SPEC-108, the
exception "and where such a `shutdown()` gave up waiting on a change whose retarget answered
`fenced`, that change arms again the installed sink the `shutdown()` closed, which is then closed a
second time at the same write count". It keeps the exception for a change that starts after a
`shutdown()` and retargets a worker built during it. Invariant 6's paragraph on the two delivery
paths gains one sentence: each arms the sink it is about to write when nothing owes it (SPEC-108).

**`docs/architecture.md` §12.** The item *A `fenced` retarget whose stop's wait ran out re-arms
the sink the stop closed…* moves to `### Resolved` with its closure, leaving a struck pointer under
`### Open`. On `main` it already names run 46081483295 and carries the diagnosis. What changes is
the following:

- its **Closed by** route, a `fenced` arm that can tell a sink the worker wrote to, is struck and
  followed by the route taken, the worker's own arm;
- its sentence that the probe and the diagnosis are not in the repository yet is replaced by the
  three probes' paths;
- its two stale passages, the `tests/soak_known.py` docstring and invariant 5's exceptions, are
  marked as corrected by SPEC-108.

The resolved SPEC-097 item changes in three places. Its bound "**On `fenced` and `unfenced`, the
swap's arm stays.** It is the only arm the worker's new sink gets" is struck and marked superseded
by SPEC-108. Its closure clause "on `fenced` and `unfenced` it keeps its arm" is marked the same
way. Its last sentence, which calls the `fenced` item open, points to it as resolved. The orphan
late-write item gains one sentence saying that the sliver FR-002 records now reaches it.

**SPEC-097.** SPEC-097 FR-001's sentence "On `fenced` and `unfenced` the arm stays, because it is
the only arm the worker's new sink gets" is struck in place and marked superseded by SPEC-108
FR-001.

**The release notes.** A caller can see this change only as a sink closed once, so step 6 owes the
pending release notes an entry. `v1.3.0` is released, so the next release gets a new pending file,
`docs/release-notes/v1.3.1.md`. It is headed as "The next log-foundry release" with its number
decided at tagging, as the pending notes before 1.3.0 were. Its *Fixed* entry says that a sink a
`configure()` installs during a concurrent `shutdown()` is now closed once, after its last write.
It names the 1.3.0 known gap it closes, *A sink `configure()` installs can still be closed twice,
one close after the other, in a narrow race with `shutdown()`*, and 1.3.0's remaining expired-wait
case ("Two cases remain" under that release's SPEC-097 entry). It claims no close for a write an
orphan log made while the `shutdown()` was taking the sink.

#### Acceptance Criteria:

- [ ] The decision file's `description`, Part 3 and *Not covered* no longer say a withheld change
      arms on `fenced` or `unfenced`, its `description` names the worker's arm, and its History
      opens with a `### 2026-11-29` entry naming SPEC-108 and SPEC-097 FR-001. After that,
      `sh scripts/gen-index.sh` leaves no diff.
- [ ] In `docs/invariants.md` §5 the expired-wait `fenced` exception is struck through and marked
      SPEC-108, and the late-worker exception reads as it does at `d307e376`. Invariant 6 names
      SPEC-108 in its paragraph on the two delivery paths.
- [ ] The `fenced` item's lead is not in `open_item_leads()`, and it stands under `### Resolved`
      with "closed by SPEC-108". Its sentence "The probe and the diagnosis are not in the
      repository yet" is gone, and the three probe paths appear in it.
- [ ] In the resolved SPEC-097 item, the sentence "On `fenced` and `unfenced`, the swap's arm
      stays." and the clause "on `fenced` and `unfenced` it keeps its arm" are each struck and
      marked superseded by SPEC-108, and no sentence in that item calls the `fenced` item open.
- [ ] The orphan late-write item names SPEC-108 and the sliver in one sentence.
- [ ] SPEC-097 FR-001's kept-arm sentence is struck and followed by "superseded by SPEC-108
      FR-001".
- [ ] `docs/release-notes/v1.3.1.md` exists, its heading begins "The next log-foundry release",
      and its *Fixed* entry names SPEC-108 and the 1.3.0 known gap by its heading.
- [ ] `sh scripts/spec-lint.sh`, `sh scripts/docs-lint.sh` and
      `poetry run python scripts/docstring-lint.py` exit 0.
- [ ] Serves invariants 5 and 6: invariant 5's list of recorded exceptions loses one, invariant 6
      gains the worker's arm, and this FR is where both are written.

---

## Configuration / Environment

No configuration key, environment variable or setting is added. The release constraint the first
draft carried, that nothing changing `src/` is pushed before 1.3.0 is tagged, is met: `v1.3.0` is
on the remote. `a804042` is its annotated tag object, which points at the commit `d7edb005`.

## Data Model

No type changes. The one attribute this spec reads, as it stands:

```python
# src/log_foundry/_lifecycle.py, _Operation
self.withheld: bool  # set True, under _state._lock, by a _close_owed take of self.installing
```

## API / Interface Contract

No public surface changes. The private shapes the build changes, as the prototype the coordinating
session measured wrote them:

```python
# src/log_foundry/_lifecycle.py, _swap_sink, worker branch, after Worker.retarget returns
if not op.withheld:          # was: if not (op.withheld and outcome.verdict == "declined"):
    _state._closes.arm(new_sink)

# src/log_foundry/worker.py, Worker.retarget, second self._lock section
if not same:
    self._held = [held for held in self._held if held is not new_sink] + [new_sink]  # moved first
    self.sink = new_sink
    self._sink_generation += 1

# src/log_foundry/worker.py, Worker._emit (one shape; the plan may instead move the arm into
# _engine.run_delivery after its _probe)
target = self.sink
if _engine._probe(target) is not None:   # arm only a sink the engine will call
    _lifecycle.rearm_if_released(target)
delivery = _engine.run_delivery(target, batch, ...)
...
sink = self.sink                     # each 1.x attempt
_lifecycle.rearm_if_released(sink)
sink.emit(batch)
```

## File & Folder Structure

```
src/log_foundry/_lifecycle.py                    # FR-001: the condition, _swap_sink's docstring; FR-002: rearm_if_released's docstring
src/log_foundry/worker.py                        # FR-001: retarget's order and docstring; FR-002: _emit's two arms and docstring
tests/test_shutdown_mid_swap.py                  # FR-001, FR-002: forced tests, controls, _held test, renamed first-window test
tests/test_worker_predicate_roster.py            # FR-001: the replaced row
tests/test_lifecycle_races.py                    # FR-002: the rearm_if_released disposition
tests/test_model_oracles.py                      # FR-003: FENCED and SHAPE_A's docstrings
tests/test_soak_known.py, tests/soak_known.py    # FR-003
docs/audits/2026-11-14-probes/verification/spec108_forced_retarget.py     # FR-003
docs/audits/2026-11-14-probes/verification/spec108_forced_same_sink.py    # FR-003
docs/audits/2026-11-14-probes/verification/spec108_residual_no_write.py   # FR-003
docs/audits/2026-11-14-probes/README.md          # FR-003: the list and its counts
docs/decisions/pipeline/a-shutdown-waits-for-a-swap-in-flight-to-decide-and-a-swap-releases-only-what-the-record-owes.md  # FR-004
docs/invariants.md, docs/architecture.md         # FR-004
docs/specs/SPEC-097-lifecycle-command-path.md    # FR-004: the superseded sentence
docs/release-notes/v1.3.1.md                     # FR-004: new
```

## Implementation Phases

**Watching a test red against another tree.** Several criteria ask for a test to be watched red
against a tree that is not the branch: `src/` at `d307e376`, the tree with FR-001 and without the
worker's arm, the tree with the engine-path arm unrestricted, and a tree with one arm removed.
`pyproject.toml` sets pytest's `pythonpath = ["src"]`, which goes ahead of `PYTHONPATH`, so
`PYTHONPATH=<copy>/src poetry run pytest` runs the worktree's own `src/` and every such watch reads
green, vacuously. Run it from a whole-repo copy carrying the modified `src/`, or pass
`-o pythonpath=` with `PYTHONPATH` pointing at the modified `src/`, and confirm which tree ran
(`log_foundry.__file__`). The probes are plain scripts run with `PYTHONPATH`, and are not affected.

### Phase 1: The library change, its tests and its probes (FR-001, FR-002, the probes of FR-003)

- Bring the three probes in, with their exit codes, and run each 10 times in each order against
  the unchanged `src/`.
- Write the retarget and same-sink forced tests and their controls with hold points, and watch
  each forced test red.
- Change the condition and the `_held` order. Write the `_held` test and watch it red with the
  order swapped back. Then write the blocker tests and watch them red on this tree, which has
  FR-001 and not yet the worker's arm.
- Add the worker's two arms, the engine-path one only for a sink the engine will call. Watch each
  twin case red with its site's call removed, write the straddle test and watch it red with the
  engine-path arm unrestricted, and write the residual test and watch it red against `d307e376`.
- Replace the roster row and the races disposition, rewrite the docstrings, write the after-close
  writer tests, rewrite and rename the first-window test, and run the probes 10 times each against
  the built `src/`.

### Phase 2: The soak's known shapes and the record (rest of FR-003, FR-004)

- Rewrite `FENCED`, the tests in `tests/test_soak_known.py` that read it, the planted-row test and
  `tests/soak_known.py`'s docstring, and watch the re-recording test fail with the old condition.
- Rewrite the decision file, strike the invariant 5 exception, add invariant 6's sentence, move the
  §12 item, mark the resolved SPEC-097 item and SPEC-097's sentence, add the orphan item's
  sentence, write `docs/release-notes/v1.3.1.md`, and regenerate the indexes.

## Evidence

- **The sites**, read at `d307e376`, whose `src/` is byte-identical to `72c5001f`'s:
  - The withhold is set in `_close_owed`'s take section (`src/log_foundry/_lifecycle.py:5271-5274`).
    The no-worker arm is `if not op.withheld:` (`:6722`), and the worker-branch arm is
    `if not (op.withheld and outcome.verdict == "declined"):` (`:6740`).
  - `rearm_if_released` is at `:4974`. It reads the record unlocked and arms under `_state._lock`
    on a miss. `_FactorySink._hand` calls it (`src/log_foundry/sinks/_factory.py:426`).
  - `Worker.retarget` (`src/log_foundry/worker.py:1870`) assigns `self.sink` before rebinding
    `_held` in its second lock section. `Worker._emit` (`:3444`) calls the sink only at
    `_engine.run_delivery(self.sink, …)` and at each 1.x `sink.emit(batch)` after
    `sink = self.sink`.
  - Every `_close_owed` call is in `_shutdown_worker`, which the exit handler registers (`:4729`).
    Its no-worker branch's first take is the call inside that branch's `try` (`:6130`).
- **The coordinating session's measurements**, on macOS with Python 3.13.1, a fresh process per
  run:
  - Against `src/` at `72c5001f`: the retarget probe closed S1 twice at write counts `[2, 2]` in 10
    of 10 forced runs and 0 of 10 controls, and the same-sink probe, as written with its log call,
    closed its installed sink twice in 10 of 10 forced runs and 0 of 10 controls.
  - Against `git archive v1.2.0`: the retarget probe closed S1 twice forced and once in control.
  - With the one-line withhold applied: 0 of 10 forced and 0 of 10 control for both.
  - Five runs each, over the four trees `main`, withhold only, keyed and revised. Here "revised"
    is the coordinating session's prototype of the three parts, with an engine-path arm that is
    not restricted to a sink the engine will call. It is not the tree this spec specifies, and it
    did not close every residual variant (see the next bullet):

    | Probe | `main` | withhold only | keyed | revised |
    |---|---|---|---|---|
    | `forced_shape_a_retarget.py` | 5 of 5 double close | 0 | 0 | 0 |
    | `forced_shape_a.py` | 5 of 5 double close | 0 | 0 | 0 |
    | `probe_sequential.py` | 0, correct closes after write | 5 of 5 written after the last close, owed nothing | 0 | 0 |
    | `probe_built_after_first_take.py` | 0 | 5 of 5 written after the last close | 0 | 0 |
    | `probe_residual_no_write.py` | 5 of 5 double close at count 1 | 0 | 5 of 5 double close | 0 |

  - The second spec review's `a1_engine_arm_straddle.py`, the residual order with the worker held
    inside `run_delivery` for an emit-only S1 while a zero-budget `configure(sink=S2)` reassigns it
    `unfenced`, closed S1 twice at count 1 in 5 of 5 runs on that revised prototype and on `main`
    (through the change's kept arm), and once in 5 of 5 on a tree whose engine-path arm is made
    only when `_engine._probe(target) is not None`. On the prototype, removing the 1.x arm was an
    equivalent mutant for both emit-only probes; with the restriction both halves discriminate.
  - The full suite against the revised prototype failed only the three tests this spec rewrites,
    plus three soak-tooling tests that fail in a copy without git history and pass in a checkout.
  - A retarget held inside its reassign section while a stop waited at `claim_stop` answered
    `unfenced`, with the unconfirmed-drain line written.
- **Measured by this spec's author**, on macOS with Python 3.13.1, a fresh process per run, with
  `python -I` and the tree's `src` first on `sys.path`, printing `log_foundry.__file__` to confirm
  the tree:
  - The same-sink probe with its log call outside a span taken out closed S2 twice at `[1, 1]` in 5
    of 5 forced runs and once at `[1]` in 5 of 5 controls against `src/` at `72c5001f`. With the
    one-line withhold applied, it closed S2 once at `[1]` in 5 of 5 of each.
  - The reviewer's three probes, one run each against `main`, the withhold-only tree and the
    coordinating session's revised prototype, gave the table's verdicts.
  - A check that records, at each `Worker.retarget` assignment of `sink`, whether `_held` already
    held it read `[False]` against `main` and `[True]` against the revised prototype.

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
