---
type: Spec
id: SPEC-108
title: "A Sink Change a Shutdown Withheld Arms Nothing"
description: "Stops a configure(sink=...) that a concurrent shutdown() overtook from arming the sink that shutdown() already closed, on every retarget verdict as on the no-worker branch, so the sink a caller installs is closed once rather than a second time at the same write count by a later shutdown() or the exit."
spec_status: Draft
depends_on: [SPEC-097, SPEC-099]
---

## Overview

A caller who installs a sink with `configure(sink=…)` while another thread is in `shutdown()` can
have that sink closed twice: once by the `shutdown()`, and again, with nothing written in between,
by a later `shutdown()` or by the process exit. The two closes run one after the other and lose no
event, but a sink's `close()` is the caller's own code, and invariant 5 promises it runs once. This
spec makes the change that the `shutdown()` overtook leave that sink alone, so it is closed once.

SPEC-097 FR-001 already built the mark that tells a change a stop has closed its sink: a
`_close_owed` take that takes the sink a published change installs marks the change `withheld`.
It then kept the change's arm on the `fenced` and `unfenced` verdicts on purpose, as "the only arm
the worker's new sink gets". That kept arm is the defect. After this spec a withheld change arms
nothing on any verdict, which is the rule the no-worker branch already keeps.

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
how long a `shutdown()` leaves this window open.

**A same-sink sub-path needs no log call.** When the traced call of step 2 comes after C's config
write, W is built on S1 itself and arms it at its build, `Worker.retarget` answers `fenced` at once
because the sink is the same, and A's take lands between that check and C's decision. In all
eighteen traced hits the stop had ended W's thread before the taking take, the verdict was `fenced`
(seventeen) or `unfenced` (one), and `withheld` was true, so SPEC-097's mark worked and only the
kept arm undid it. The behaviour predates the audit arc: the retarget probe closes S1 twice against
`v1.2.0` too.

**Why no arm is needed.** Every stop moves the retirement count past a live worker's epoch and calls
`Worker.claim_stop`, which takes `Worker._lock`, before any take it makes: in `_shutdown_worker`'s
entry section on the worker branch, and in the late-worker loop's section before its takes. On the
no-worker branch the first take declines while the current signal is a late worker's unset event
(`docs/decisions/sink-lifecycle/a-stop-never-takes-while-the-current-signal-is-the-unset-event-of-a-worker-built-since-its-entry.md`).
`Worker.retarget` reads the retirement count and reassigns its sink inside one `Worker._lock`
section. So a reassign either completes before the stop's claim, after which the new sink is in
the worker's held set and `Runtime.held` keeps every take off it while the drain thread lives, or
reads the moved count and answers `declined`. A take of the installed sink therefore means the
retargeted worker can write it no more. Any later writer arms the sink itself: an orphan log on its
owed miss (`_note_orphan_emit`), a worker built afterwards at its build (`_get_worker`), and a
factory sink by `rearm_if_released`. The exit drain is `_shutdown_worker` too, so its takes are the
same takes.

**The one consequence, accepted by Andrew on 2026-11-29 ("Accept, record it").** With four
threads, an orphan log that passed its owed check before the stop's take writes to the sink after
the close while a concurrent change installing that same sink is still deciding. Today that
change's arm happens to close the sink again after that write. After this spec the write is the
open §12 item *An orphan log that passed its owed check before a `shutdown()` took its sink writes
after the close, and the sink is owed nothing*, which already occurs with no sink change. No new
kind of exception appears; this narrow case loses an accidental second close. FR-002 records it.

## Scope

### In Scope

- `_swap_sink`'s worker branch arming nothing for a withheld change, on every retarget verdict, as
  its no-worker branch already does (FR-001).
- Holding that no write a caller relied on loses the close it is owed, and the one recorded
  consequence (FR-002).
- The two forced probes brought into the repo, the deterministic tests derived from them, and the
  soak's known-shape file and its tests brought to the fixed record (FR-003).
- The record: the decision file, invariant 5, `docs/architecture.md` §12, SPEC-097 FR-001's
  superseded clause, the docstrings, and the pending release notes (FR-004).

**The twin paths** (invariant 6). `_swap_sink` has two branches, the no-worker branch and the
worker branch, and the worker branch has three verdicts, `fenced`, `unfenced` and `declined`; the
retarget reaches `fenced` by two routes, a reassign and a same-sink answer at once. After this spec
one rule holds on all of them: a withheld change does not arm. The stopping calls are a
`shutdown()` on another thread and the exit drain, both `_shutdown_worker`, on its worker branch
and its no-worker branch with a late worker.

### Out of Scope

- **The orphan late-write item's own fix.** The §12 item *An orphan log that passed its owed check
  before a `shutdown()` took its sink writes after the close…* stays open; FR-004 adds one sentence
  to it and nothing else.
- **A write counter or a worker-side re-arm**, so that a withheld change could tell a sink written
  after the stop's take. Rejected: the claim ordering above makes the retargeted worker's later
  write impossible, so there is nothing for it to tell.
- **The soak's timing ceiling** (SPEC-109).
- **The order in which the soak wrapper records a take**, the test-only fix another session owns
  (§12's orphan item, *The scheduled night of 2026-11-29…*).
- **Any `configure()` docstring claim about closes.** `config.py`'s *Every sink this has been given
  is closed* paragraph belongs to a separate §12 item, and this spec neither edits it nor makes it
  stronger.
- **A new `KNOWN` row** in `tests/soak_known.py`, for this shape or any other.
- **Invariant 5's exception for a change that starts after a `shutdown()` and retargets a worker
  built during it**, which "may leave the sink that change installs open until a later
  `shutdown()` or the exit closes it". It still holds where the stop does not take the sink, which
  is the order with no log call, and it stays.
- **`README.md`.** It says nothing about this behaviour and is not changed.

---

## Functional Requirements

### FR-001: A withheld sink change arms nothing, on every verdict and both branches

#### Description:

In `_swap_sink`'s worker branch the condition on the arm after a retarget becomes
`if not op.withheld:`, the same rule the no-worker branch keeps at its own arm. So once a stop's
`_close_owed` take has taken the sink a change installs and marked that change `withheld`, the
change arms nothing for a second close, whether the retarget answered `fenced` (by a reassign or
at once on the same sink), `unfenced` or `declined`, and on the no-worker branch as before. A
change that is not withheld arms as it does today. A retarget that raises arms nothing, as today.

`tests/test_worker_predicate_roster.py` keys each predicate by its text and occurrence, so its row
for `not (op.withheld and outcome.verdict == 'declined')` becomes a second `not op.withheld` row,
occurrence 1, with its reason. `_swap_sink`'s docstring says a withheld change arms nothing on any
verdict where it now says the owner arms the new sink "whether or not the worker adopted it" and
that a declined sink is armed anyway.

#### Acceptance Criteria:

- [ ] A deterministic test of the retarget path in `tests/test_shutdown_mid_swap.py`, built on
      FR-003's hold points, has the retarget answer `fenced` with a reassign and the change marked
      `withheld`, and S1 is closed once, at its last write count, after the exit drain's take
      (`_lifecycle._close_owed()`) has run (invariant 5).
- [ ] A deterministic test of the same-sink sub-path, which makes no log call outside a span, has
      the retarget answer `fenced` with `previous is S1` and the change marked `withheld`, and S1 is
      closed once, at its last write count, after the exit drain's take has run (invariants 5
      and 6).
- [ ] Each of the two tests is red against the current `_swap_sink` condition, with S1 closed twice
      at one write count, and is watched red once in the build.
- [ ] Each test's control, the same choreography with the change deciding before the stop's last
      take, closes S1 once at its last write count, with the change not withheld (invariant 5).
- [ ] In both forced tests, `_lifecycle.owes_close(S1)` is false when `configure()` returns, and
      S1's closes after the exit drain are the stop's one close (invariant 5).
- [ ] `tests/test_worker_predicate_roster.py` passes with the replaced row, and no other row
      changes (invariant 6).
- [ ] `test_a_no_worker_swap_does_not_arm_a_sink_a_concurrent_shutdown_closed_since_the_write`,
      `test_a_retarget_answering_declined_does_not_arm_a_sink_a_concurrent_shutdown_closed` and
      `test_a_stale_take_by_a_second_change_does_not_withhold_the_first_changes_arm` in
      `tests/test_shutdown_mid_swap.py`, and
      `tests/test_shutdown_lifecycle.py::test_a_declined_swap_does_not_re_arm_a_sink_a_stop_closed_so_the_trade_is_reversed`,
      pass with no edit (invariants 5 and 6).

### FR-002: A write made after the stop's close is still owed a close

#### Description:

What the removed arm was meant to cover is a write the worker makes to the new sink after the
stop's take. The claim ordering in the Overview rules that out, and this FR holds the writes that
can happen to the closed sink to the close each is owed. An orphan log made after the close arms on
its owed miss; a traced call made after the close builds a worker, which arms its sink at its
build.

**The second-angle ordering test** holds the claim ordering itself, from the other side. A change
is held by an event at a point inside `Worker.retarget`'s second `Worker._lock` section, the one
that reads the retirement count and reassigns, while a stop on another thread is at its
`claim_stop`. The stop cannot claim until the section ends, so it does not take the installed sink
before the reassign; the retarget then answers `fenced`, and the sink's last close comes after the
worker's last write.

**The rewritten first-window test.**
`test_a_retarget_answering_fenced_keeps_its_arm_and_closes_the_sink_once_after_its_write` forces
the expired-wait window, in which a `shutdown()` whose wait for a `fenced` change runs out stops
the worker, takes B and closes it. It asserts today that B is owed when `configure()` returns. Its
stop's take also comes after the drain thread ended, so after this spec B is closed once. It is
renamed for what it now asserts, for example
`test_a_retarget_answering_fenced_after_an_expired_wait_closes_the_sink_once`, and its docstring
says the arm is withheld.

**The recorded consequence.** An orphan log that passed its owed check before the stop's take, on
a fourth thread while a change installing that sink is still deciding, writes after the close and
is now owed nothing, as the open §12 item *An orphan log that passed its owed check before a
`shutdown()` took its sink writes after the close…* already records with no sink change. The
change's arm used to close the sink again after that write by accident. Andrew accepted the loss of
that accidental close on 2026-11-29. No criterion below forces this case, since its fix is that
item's.

#### Acceptance Criteria:

- [ ] After a withheld change's `configure()` returns, a level call made outside any span writes
      S1, `_lifecycle.owes_close(S1)` is then true, and after the exit drain S1's last close entered
      after that write (invariants 2 and 5).
- [ ] After a withheld change's `configure()` returns, a traced call builds a worker that writes S1,
      and after a `shutdown()` S1's last close entered after that write (invariants 2 and 5).
- [ ] In the ordering test, the stop's take of the installed sink is recorded after the retarget's
      reassign section ends, the retarget answers `fenced`, the sink is closed once, and its last
      close entered after the worker's last write (invariant 5).
- [ ] The rewritten first-window test, under its new name, asserts the retarget answered `fenced`,
      B was closed once by the stop, `_lifecycle.owes_close(B)` is false when `configure()` returns,
      and after the exit drain B has one close, after its last write (invariant 5).
- [ ] No test in `tests/` still carries the name
      `test_a_retarget_answering_fenced_keeps_its_arm_and_closes_the_sink_once_after_its_write`, as
      `poetry run pytest --collect-only -q` reports (invariant 5).

### FR-003: The forced probes, the deterministic tests and the soak's known shapes

#### Description:

The two scripts the investigation forced the order with come into the repo as probes, in
`docs/audits/2026-11-14-probes/verification/`, where the audit's later probes live:
`spec108_forced_retarget.py`, from `forced_shape_a_retarget.py`, and `spec108_forced_same_sink.py`,
from `forced_shape_a.py` with its log call outside a span taken out, the form measured under
*Evidence*. Each first docstring line names SPEC-108, as the probe directory's README asks of a file
added after the audit, and that README's list names the two and its counts are rederived by its own
method. Each probe runs as `PYTHONPATH=src python <probe> [control]` and exits 1 on a double close,
2 when one of its premises fails, and 0 otherwise, so a broken choreography cannot read as a double
close.

FR-001's forced tests and their controls are derived from the probes, and they and FR-002's
ordering test hold their order with events at hold points, never a sleep or a poll on a sink's
counters in place of one. The rewritten first-window test keeps `_force_fenced`, which
`tests/test_soak_known.py` shares.

`tests/soak_known.py`'s module docstring says Shape A's two causes cannot be told apart. After this
spec it says a record of Shape A's shape is a regression of SPEC-097's swap item or of SPEC-108, and
that still no row may explain it; `test_no_known_row_explains_shape_a` stays.

The forced `fenced` record, `FENCED` in `tests/test_model_oracles.py`, becomes the fixed record of
the fixed library: one write, one `_close_owed` take and one close, with no
`arm(change:_swap_sink)` after the take. Its docstring and `SHAPE_A`'s say why. The tests in
`tests/test_soak_known.py` that read it follow: `_shape_a_explainers` reads Shape A's record, which
stays a repeat; the record-naming test reads `arm(change:_swap_sink)` from Shape A's record and
asserts it absent from `FENCED`'s; the close-record test reads one close from `FENCED`; and the
live re-recording test matches the new `FENCED`.

`test_a_planted_fenced_row_is_refused_though_its_item_is_open` is rewritten for an item that has
left `### Open`: the planted `fenced` row now fails the open-item check, and the same predicate
planted under a lead still in `### Open` is caught by the Shape A check, which is what
`test_no_known_row_explains_shape_a` exists for. Changing `tests/soak_known.py` runs the model soak
on the pull request (`.github/workflows/model-soak.yml`), which is wanted here.

#### Acceptance Criteria:

- [ ] Against `src/` as it stands at `72c5001f`, each probe's forced run exits 1 with the
      installed sink closed twice at one write count, and its `control` run exits 0 with it closed
      once, in 10 of 10 runs each (invariant 5).
- [ ] Against the built `src/`, each probe's forced and `control` runs exit 0 with the installed
      sink closed once, in 10 of 10 runs each (invariant 5).
- [ ] Each probe exits 2, not 1, when one of its premises is broken by hand, for example its
      retarget verdict or the hold that parks the change (invariant 5).
- [ ] FR-001's forced tests and controls and FR-002's ordering test call no `time.sleep`, and
      each wait on an event in them is bounded (invariant 5).
- [ ] `tests/soak_known.py`'s docstring names SPEC-108, no longer says the two causes cannot be
      told apart, and `soak_known.KNOWN` gains no row (invariant 5).
- [ ] `test_no_known_row_explains_shape_a` passes and still asserts that no live row explains Shape
      A's record (invariant 5).
- [ ] The rewritten planted-row test asserts the `fenced` lead is not in `open_item_leads()`, and
      that a row with `_swap_predicate` under an open lead is read by `_shape_a_explainers` as
      explaining Shape A's record (invariant 5).
- [ ] `test_the_forced_fenced_choreography_records_the_fixed_record` passes against the new
      `FENCED`, and fails against it with the current `_swap_sink` condition restored, which the
      build watches once (invariant 5).

### FR-004: The record says a withheld change arms nothing

#### Description:

The completion ritual (`docs/process/completion-ritual.md`) records the rest. The decision file
`docs/decisions/pipeline/a-shutdown-waits-for-a-swap-in-flight-to-decide-and-a-swap-releases-only-what-the-record-owes.md`
is rewritten in place: its fence says a withheld change does not arm on any verdict; Part 3 says
so, with the claim ordering as the reason the `fenced` and `unfenced` arm is not needed; *Not
covered* drops the expired-wait `fenced` double close; and a `### 2026-11-29` History entry says
SPEC-108 reverses SPEC-097 FR-001's kept `fenced` and `unfenced` arm, and why.

`docs/invariants.md` §5 strikes in place, marked as struck by SPEC-108, the exception "and where
such a `shutdown()` gave up waiting on a change whose retarget answered `fenced`, that change arms
again the installed sink the `shutdown()` closed, which is then closed a second time at the same
write count". It keeps the exception for a change that starts after a `shutdown()` and retargets a
worker built during it.

In `docs/architecture.md` §12, the item *A `fenced` retarget whose stop's wait ran out re-arms the
sink the stop closed…* moves to `### Resolved` with its closure, leaving a struck pointer under
`### Open`. Its sentence that the runner's nights had not met it is corrected, since the runner met
it in run 46081483295, and its owed diagnosis is answered by the Overview's order. The resolved
SPEC-097 item's closing pointer to it is updated. The orphan late-write item gains one sentence
saying that the sliver FR-002 records now reaches it.

SPEC-097 FR-001's sentence "On `fenced` and `unfenced` the arm stays, because it is the only arm
the worker's new sink gets" is struck in place and marked superseded by SPEC-108 FR-001.

A caller can see this change, so step 6 owes the pending release notes an entry. The release after
1.3.0 gets a new pending file, `docs/release-notes/v1.3.1.md`, headed as "the next log-foundry
release" with its number decided at tagging, as `docs/release-notes/v1.2.1.md` was. Its *Fixed*
entry says that a sink a `configure()` installs during a concurrent `shutdown()` is no longer
closed twice, and names the 1.3.0 known gap it closes, *A sink `configure()` installs can still be
closed twice, one close after the other, in a narrow race with `shutdown()`*, and 1.3.0's remaining
expired-wait case. It claims no close for a write made while the `shutdown()` runs.

#### Acceptance Criteria:

- [ ] The decision file's `description`, Part 3 and *Not covered* no longer say a withheld change
      arms on `fenced` or `unfenced`, and its History opens with a `### 2026-11-29` entry naming
      SPEC-108 and SPEC-097 FR-001, after which `sh scripts/gen-index.sh` leaves no diff.
- [ ] In `docs/invariants.md` §5 the expired-wait `fenced` exception is struck through and marked
      SPEC-108, and the late-worker exception reads as it did at `72c5001f`.
- [ ] The `fenced` item's lead is not in `open_item_leads()`, it stands under `### Resolved` with
      "closed by SPEC-108", and it names run 46081483295 as the runner meeting it.
- [ ] The resolved SPEC-097 item no longer calls the `fenced` item open, and the orphan late-write
      item names SPEC-108 and the sliver in one sentence.
- [ ] SPEC-097 FR-001's kept-arm sentence is struck and followed by "superseded by SPEC-108
      FR-001".
- [ ] `docs/release-notes/v1.3.1.md` exists, its heading says "The next log-foundry release", and
      its *Fixed* entry names SPEC-108 and the 1.3.0 known gap by its heading.
- [ ] `sh scripts/spec-lint.sh`, `sh scripts/docs-lint.sh` and
      `poetry run python scripts/docstring-lint.py` exit 0.
- [ ] Serves invariant 5: its list of recorded exceptions loses one, and this FR is where that is
      written.

---

## Configuration / Environment

No configuration key, environment variable or setting is added.

**A release constraint.** No commit that changes `src/` is pushed before the tag `v1.3.0` exists
on the remote, because 1.3.0's notes list this double close as a known gap fixed after it. The
check is `git ls-remote --tags origin v1.3.0`, which must print a line before the push.

## Data Model

No type changes. The one attribute this spec reads, as it stands:

```python
# src/log_foundry/_lifecycle.py, _Operation
self.withheld: bool  # set True, under _state._lock, by a _close_owed take of self.installing
```

## API / Interface Contract

No public surface changes. The private shape the build changes:

```python
# src/log_foundry/_lifecycle.py, _swap_sink, worker branch, after Worker.retarget returns
with _state._lock:
    _register_exit_handler()
    if not op.withheld:          # was: if not (op.withheld and outcome.verdict == "declined"):
        _state._closes.arm(new_sink)
```

## File & Folder Structure

```
src/log_foundry/_lifecycle.py                                       # FR-001: the condition, _swap_sink's docstring
tests/test_shutdown_mid_swap.py                                     # FR-001, FR-002: forced tests, controls, ordering test, renamed first-window test
tests/test_worker_predicate_roster.py                               # FR-001: the replaced row
tests/test_model_oracles.py                                         # FR-003: FENCED and SHAPE_A's docstrings
tests/test_soak_known.py, tests/soak_known.py                       # FR-003
docs/audits/2026-11-14-probes/verification/spec108_forced_retarget.py   # FR-003
docs/audits/2026-11-14-probes/verification/spec108_forced_same_sink.py  # FR-003
docs/audits/2026-11-14-probes/README.md                             # FR-003: the list and its counts
docs/decisions/pipeline/a-shutdown-waits-for-a-swap-in-flight-to-decide-and-a-swap-releases-only-what-the-record-owes.md  # FR-004
docs/invariants.md, docs/architecture.md                            # FR-004
docs/specs/SPEC-097-lifecycle-command-path.md                       # FR-004: the superseded sentence
docs/release-notes/v1.3.1.md                                        # FR-004: new
```

## Implementation Phases

### Phase 1: The withhold on every verdict, with its tests and probes (FR-001, FR-002, part of FR-003)

- Bring the two probes in, with their exit codes, and run each 10 times forced and 10 times as
  `control` against the unchanged `src/`.
- Write the retarget and same-sink forced tests and their controls, with hold points, and watch
  each forced test red.
- Change the condition, replace the roster row and rewrite `_swap_sink`'s docstring.
- Write the after-close writer tests and the ordering test, rewrite and rename the first-window
  test, and run the probes 10 times each against the built `src/`.

### Phase 2: The soak's known shapes and the record (rest of FR-003, FR-004)

- Rewrite `FENCED`, the tests in `tests/test_soak_known.py` that read it, the planted-row test and
  `tests/soak_known.py`'s docstring, and watch the re-recording test fail with the old condition.
- Rewrite the decision file, strike the invariant 5 exception, move the §12 item and add the orphan
  item's sentence, mark SPEC-097's sentence, write `docs/release-notes/v1.3.1.md`, and regenerate
  the indexes.

## Evidence

- **The arm sites**, read at `72c5001f`: the withhold is set in `_close_owed`'s take section
  (`src/log_foundry/_lifecycle.py:5271-5274`); the no-worker arm is `if not op.withheld:` (`:6722`)
  and the worker-branch arm is `if not (op.withheld and outcome.verdict == "declined"):` (`:6740`).
  `Worker.retarget`'s second `self._lock` section reads the retirement count and reassigns
  (`src/log_foundry/worker.py`, `retarget`, from `:1870`); `claim_stop` is at `:2105`.
  `_shutdown_worker` bumps the count and claims in its entry section (`_lifecycle.py:6108-6116`),
  and its late-worker loop does both before its take (`:6141-6155`). Every `_close_owed` call is in
  `_shutdown_worker`, which the exit handler registers (`:4729`).
- **The coordinating session's measurement**, on macOS with Python 3.13.1, a fresh process per run,
  against `git archive origin/main` at `72c5001f` with `src/` untouched: the retarget probe closed
  S1 twice at write counts `[2, 2]` in 10 of 10 forced runs and 0 of 10 controls, and the same-sink
  probe, as written with its log call, closed its installed sink twice in 10 of 10 forced runs and
  0 of 10 controls. Against `git archive v1.2.0` the retarget probe closed S1
  twice forced and once in control; the same-sink probe does not run there, lacking the
  `offer_once` name it patches. With the one-line change applied: 0 of 10 forced and 0 of 10
  control for both, every run closing S1 once at count 2. A change held inside `Worker.retarget`'s
  locked section kept a stop from reaching its take until the change was released.
- **Measured by this spec's author**, on macOS with Python 3.13.1, a fresh process per run, with
  `python -I` and the tree's `src` first on `sys.path`, printing `log_foundry.__file__` to confirm
  the tree: the same-sink probe with its log call outside a span taken out closed S2 twice at
  `[1, 1]` in 5 of 5 forced runs and once at `[1]` in 5 of 5 controls against the worktree's `src/`
  at `72c5001f`; against `git archive 72c5001f src` with the one-line change it closed S2 once at
  `[1]` in 5 of 5 forced and 5 of 5 controls, and the retarget probe closed S1 once at `[2]` in 5 of
  5 forced runs, `withheld=[True]`, and 5 of 5 controls, `withheld=[False]`.
- **The reviewer's measurement of step 4**, reported by the coordinating session: with only the log
  call outside a span removed from the retarget probe, three runs per order on `main` and on
  `v1.2.0` each closed S1 once, `withheld=[False]`.

## Revision history

- **2026-11-29, drafted.**
