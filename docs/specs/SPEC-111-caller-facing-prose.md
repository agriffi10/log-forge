---
type: Spec
id: SPEC-111
title: "Caller-Facing Prose and Diagnostics That Say What Did Not Happen"
description: "Closes five open items in architecture.md §12 where a docstring, a stderr line, a delivery doc or a source comment that a caller or maintainer reads is false: the stop-signal docstrings SPEC-098 left, shutdown()'s not-decided line where shutdown() already took the changed sink for closing, SQSSink's missing FIFO attributes, seven unstruck 'owed until CI' lines, and unanchored suite timings."
spec_status: Completed
depends_on: [SPEC-098, SPEC-100, SPEC-108]
---

## Overview

Five open items in `docs/architecture.md` §12 (`### Open`) each record a sentence that someone reads
and that is false. One is a line the library writes to stderr during `shutdown()`. The other four
are prose: docstrings a caller reads through `help()` or a maintainer reads in the source, delivery
docs a later session reads as history, and comments that justify the test suite's worker count.
None of them changes what the library does, except the stderr line. In the one case where that line
describes something that did not happen, a different and true line is written in its place.

The five items, by their bold headlines in §12:

1. *Five sink modules' docstrings still describe a sink's stop signal as the worker's own event.*
2. *`shutdown()`'s not-decided line says the sink a change installs may be left open where that
   change, withheld, armed nothing and the sink is already closed.*
3. *`SQSSink`'s class docstring lists none of its three FIFO attributes.*
4. *Four delivery docs still carry an "Owed until the PR's CI is green" line that nobody struck.*
5. *Three comments give a suite time that CI may no longer show.*

Andrew approved one spec for all five. Each FR closes one item. Item 2 has a second FR for its
release notes, because the change alters a diagnostic a caller can see.

**Item 2's decision: reword, do not suppress.** Andrew ruled on 2026-11-30, after the spec review.
Consider a change that a stop's take withheld after seeing the worker already retired, whose
installed sink is no longer owed when the line is written. The line for it changes to say that
`shutdown()` took that sink for closing before the change took effect, and that a sink the change
keeps from the one it replaces may still be left open. The first draft suppressed the line entirely. The
review showed two orders where that hid a true line (FR-002, *Why not suppress*).

## Scope

### In Scope

- FR-001: every docstring in `src/` that says a sink's stop signal is the worker's event is
  rewritten to say what is true since SPEC-098 (item 1).
- FR-002: for an unsettled change that is withheld, whose marking take saw a retired worker, and
  whose installed sink is not owed at the announce, `_announce_unsettled` writes a reworded line
  instead of today's. The docstrings and the pipeline decision say so. Tests prove that the reworded
  line is written there, and that today's line is still written in every other state (item 2).
- FR-003: a pending release-notes file for the next tag describes the reworded line and says that
  1.3.1's known gap is closed (item 2).
- FR-004: `SQSSink`'s `Attributes:` gains `fifo`, `message_group_id` and
  `message_deduplication_id` (item 3).
- FR-005: the seven "Owed until the PR's CI" lines in `docs/spec-delivery/` are each struck with the
  run that settled them, or left in place and filed in §12 (item 4).
- FR-006: every measured suite, step, install, job or leg time in the comments of
  `.github/workflows/ci.yml` and `pyproject.toml` is anchored to a commit or run id, or deleted
  (item 5).
- At completion, each of the five items moves to §12's `### Resolved`, following the section's
  convention. In `### Open` the item's headline is struck and followed by
  `→ **closed by SPEC-111**; struck and moved under *Resolved*`. Under `### Resolved` the full item
  appears with its headline struck, followed by `→ **closed by SPEC-111** (<date>):` and what closed
  it.

### Out of Scope

- **Any other §12 item.** No other open item is fixed, narrowed or reworded, except where FR-002,
  FR-005 or the completion files a new item.
- **A finding outside these five goes into §12 unfixed.** The build files it as a new open item and
  does not fix it, even when the fix is one line.
- **`docs/release-notes/v1.3.1.md` is not edited.** 1.3.1 is tagged at `dfda73c4`. Its *Known
  gaps* entry "`shutdown()` can still say a sink may be left open when it was closed once"
  describes 1.3.1 correctly and stays as it is. The closure is recorded in the pending file of
  FR-003.
- **`CHANGELOG.md`.** Its 1.3.1 section describes 1.3.1 and stays. The next release's section is
  written when that release is prepared, not by this spec.
- **Changing today's line.** Wherever it is still written, its text stays byte-identical. Only the
  state FR-002 names gets the reworded line.
- **The states that keep today's line.** These are a swap that is not withheld, one whose
  `withheld_saw` is `None`, one whose `installing` is still owed, and one whose `installing` is
  `None`. FR-002 records the two narrow orders in which today's line can still overstate (*What
  each line can still overstate*), and they are filed in §12 at completion.
- **`SQSSink`'s and `SNSSink`'s other public attributes.** Neither class lists `max_retries`,
  `client`, `log_foundry_stop_signal`, or `queue_url` (for SQS) and `topic_arn` (for SNS) under
  `Attributes:`. FR-004 adds only the three FIFO attributes item 3 names. The rest is an outside
  finding, filed in §12 at completion.
- **Timing the CI step again.** Item 5's original *Closed by* asked for "the arc's CI track timing
  the step when it edits those files". Anchoring to a record a reader can re-measure from, or
  deleting the figure, replaces that close. `completion-ritual.md` asks exactly this of a volatile
  number, and the Resolved entry says so.
- **Changing the worker count, `--dist`, `timeout-minutes`, `faulthandler_timeout` or any other
  setting in `ci.yml` or `pyproject.toml`.** FR-006 touches comment lines only.
- **A test that guards the docstrings of FR-001 or FR-004.** Both are checked by a sweep at review
  time. No test pins their wording.

---

## Functional Requirements

### FR-001: No docstring calls a sink's stop signal the worker's event

#### Description:

Since SPEC-098, a sink's `log_foundry_stop_signal` is the sink's own event, or for a wrapper the
wrapper's own event, which it forwards. Every stop sets it, and a `configure()` that installs the
sink again clears it. It is no longer the worker's `_stop`. SPEC-098 rewrote the helpers'
docstrings (`sinks/_wrapper.py`, `sinks/_retry.py`, `sinks/base.py`). It left five sink modules
alone because two sinks-lane sessions were editing them. Two sites in `_fork.py`, outside SPEC-098's
files, say the same thing about the fork repair's memo.

**The population is derived, not listed.** At `dfda73c4`, a phrase sweep over whitespace-normalised
file text (so that a clause wrapped across two lines is still found) finds 12 sites. The §12 item's
line numbers are stale:

- `sinks/logstash.py:114,388`
- `sinks/filtering.py:73,381`
- `sinks/multi.py:169,195`
- `sinks/transform.py:165,497`
- `sinks/sentry.py:366,389`
- `_fork.py:662` (`_fresh_primitive`) and `_fork.py:824` (`_Repair`)

Phrase matching can miss a site worded differently. So the build also reads a second, wider
population: every docstring in `src/` that mentions both a stop signal and the worker. An `ast`
walk over every module, class and function docstring, matching `stop[_ ]signal` and `worker`
case-insensitively, finds 46 at `dfda73c4`. The same match case-sensitive finds 45. The build reads
the case-insensitive population. Two phrase-adjacent sites read at authoring and judged true are
`_lifecycle.py:1621` (`refresh_stop_signal`, the worker's own event) and `_lifecycle.py:6328`
(`_take_declines`, the worker's unset `_stop`). Two other sites were judged not to state the claim:
`sinks/syslog.py:69` ("The shutdown event", which does not name the worker) and `worker.py:1529`
(`draining`, which concerns the worker's own retry wait on `_stop`, at `worker.py:3672`).

**Reference wording.** For a wrapper's `Attributes:` line and its `_forward_stop_signal` `signal:`
argument, use `sinks/_wrapper.py`'s `_Forwards._forward_stop_signal` and `sinks/_factory.py:135`.
For the `log_foundry_stop_signal` property summaries in `multi.py` and `sentry.py`, the summary
names the wrapper's own stop signal, forwarded to whatever holds the retry loop. For `_fork.py`,
the memo still hands the worker's `_stop` and `_lifecycle._state._stop` one replacement (the two
are one object, `Runtime.refresh_stop_signal`). The sink's event is now its own, kept in the memo
by `_lifecycle._seed_signals_after_fork` before the walk. The rewrite keeps the
`docstring-lint.py` summary-line rule.

**No test asserts any of these docstrings.** At `dfda73c4`, `grep -rn '__doc__' tests/` reads
`SentrySink.__doc__` (the class docstring, in `tests/test_sentry_backend.py:370,380`, asserting
the exemption claims and the selection table) and the `sqs` module's `__doc__`. It reads no method
docstring of `multi.py`, `sentry.py`, `logstash.py`, `filtering.py` or `transform.py`, and nothing
in `_fork.py`. `inspect.getdoc` and `inspect.getsource` in `tests/` reach none of these sites
either.

#### Acceptance Criteria:

- [ ] A whitespace-normalised search of every `.py` file under `src/log_foundry/` for
      `worker's shutdown event`, `worker's own shutdown event`, and `*is* the worker's` following
      `log_foundry_stop_signal`, returns no match. At `dfda73c4` it returns the 12 sites above.
- [ ] Every docstring in the `ast`-derived population is read. None says that a sink's
      `log_foundry_stop_signal`, or the signal a wrapper stores or forwards, is the worker's
      event or the worker's `_stop`. The delivery doc names each site rewritten and each site
      read and left, with its reason.
- [ ] Each rewritten `Attributes:` or `signal:` line describes the signal as the sink's or the
      wrapper's own event, matching the reference wording. The two `_fork.py` docstrings still
      say why the memo is load-bearing, without the false identity.
- [ ] `poetry run python scripts/docstring-lint.py` passes, and the full suite passes.
- [ ] This FR serves no invariant: it rewrites docstrings, and the stop-signal behaviour they
      describe (SPEC-098) is unchanged.

### FR-002: A withheld change whose sink a shutdown took for closing gets a true line, not today's

#### Description:

**Today's line, and where it is false.** `_announce_unsettled` (`src/log_foundry/_lifecycle.py`,
near line 5487 at `dfda73c4`) writes

> shutdown() could not wait for a sink change in flight to take effect; the sink it installs may be
> left open until the process exits

through `_diag.pending`, for any swap still in `op.unsettled` after the call's last take.

`_close_owed`'s take section marks each swap whose `installing` sink it took:

- it sets `withheld = True`;
- it sets `withheld_saw` to the worker that section read, if that worker had already retired, and
  to `None` otherwise;
- a later marking take overwrites `withheld_saw`;
- both fields are written under `_state._lock`.

The change's decision in `_swap_sink` then arms nothing:

- on the worker branch, when
  `op.withheld and (outcome.verdict == "declined" or op.withheld_saw is worker)`, unless `joins`
  holds;
- on the no-worker branch, when `op.withheld`, unless `joining` holds.

In the order §12 names, the take closed the installed sink and the change arms nothing, so "may be
left open" says what did not happen. Invariant 11 calls that a defect.

**Why not suppress (the first draft's design, refuted by the spec review).** The mark is set inside
the take's critical section, before the pass-over. So a change can be marked with a retired worker
seen while its `installing` sink is passed over and put back by the `finally`, still owed and never
closed. The review reproduced this:

- W wraps K, and the drain is blocked in `W.emit`;
- `configure(sink=K)` is parked;
- `shutdown(timeout=0.5)` runs with `DEFAULT_CLOSER_GRACE` at 0.3;
- an orphan log arms K before the take;
- K is taken, marked, passed over (it lies beneath W, which the take left in the record) and put
  back.

At the announce it read `withheld=True`, `withheld_saw` the worker, K owed and K closed 0 times.
Suppression silenced a true line in 3 of 3 runs. Second, in the order of
`test_a_withheld_change_whose_take_saw_the_worker_retired_arms_when_it_cedes`, the premises hold
and yet the change cedes K, a member of the installed R, and arms R after `shutdown()` returns. K
is then left for a later `shutdown()` or the exit. Whether a change will cede cannot be known at
the announce, because the change has not decided.

**The two lines.** The new line, word for word:

> shutdown() could not wait for a sink change in flight to take effect; the sink that change
> installs was taken for closing; a sink the change keeps from the one it replaces may be left
> open until exit

It is 199 characters. `_diag.pending` cuts any detail over `_diag._MAX_DETAIL`, which is 200
(`_diag.py:83`, pinned by `tests/test_diag.py:444`), and marks the cut with `…`. The line must
therefore stay at or under that constant, or it is never written whole. A wording of 214
characters was proposed in planning and was rejected for exactly that reason.

Today's line is unchanged, byte for byte.

Its "the sink that change installs was taken for closing" clause is passive and names no actor.
`withheld` and `withheld_saw` stay set after the take that marked them, so a later `shutdown()`,
or the exit drain after one, that gives up on the same change reads the same marks and writes the
line though it took nothing itself (measured by the second diff review: two `shutdown()` calls in
sequence, takes `[(1, 'A'), (1, 'B')]`, both lines the new one). That clause states only what the
condition reads. The "a sink the change keeps from the one it replaces may be left open until
exit" clause is a hedge the condition does not read, since the change decides after the announce.

The new line says "taken for closing", not "closed", because the close may not have finished when
the line is written. `_announce_unsettled` runs before `_state._closes.wait_graced`, a close the take
chose as `GRACED` is detached onto a closer thread, and another stop's close may still be running.
So `shutdown()` can return with that close unfinished. The two lines share their "could not wait
for a sink change in flight to take effect" prefix, so a test tells them apart only by its full
text.

**Which swap gets which line.** `_announce_unsettled` returns at once when `op.unsettled` is empty,
before taking any lock. Otherwise it reads under `_state._lock` and sorts each unsettled swap by
one condition:

```python
installing = swap.installing  # read once
taken = (
    swap.withheld
    and swap.withheld_saw is not None
    and installing is not None
    and not _state._closes.owes(installing)
)
```

A swap meeting the condition was withheld by a take that saw its worker retired, and its installed
sink is out of the owed record now: this call, or an earlier or concurrent stop, took it for
closing. Usually its close has finished or is in flight; the residual bullets below name the
orders where it is neither. Every other swap keeps today's line. That covers a swap that is not
withheld, one
whose `withheld_saw` is `None`, one whose `installing` is still owed (put back, or armed again), and
one whose `installing` is `None` because the change has already ended.

After the lock is released, the function writes today's line once if any swap kept it, then the new
line once if any swap met the condition. So one call writes at most two lines, at most one of each
kind, always in that order.

**Why `withheld_saw is not None` suffices, rather than matching the worker the change retargets.**

- `withheld_saw` is only ever the process's one worker. `_get_worker` builds a worker only when
  `_state.worker_exists()` is `None`, and nothing clears `_state._worker` (SPEC-108's argument).
- On the worker branch, `_swap_sink`'s `worker` is `_state.live_worker()` as read in its first
  section, so `op.withheld_saw is worker` holds.
- On the no-worker branch, `withheld` alone withholds the arm.
- `_Operation` records no retargeted worker.

`withheld_saw` is set only beside `withheld = True`, so the `swap.withheld` term never changes the
result. Removing it is an equivalent mutant, and the term stays for the reader. Likewise
`owes(None)` reads `True` (`owed.get(id(None)) is None`), so dropping `installing is not None` is
equivalent too. The term stays because the condition must not depend on that accident.

**Why the read is at the announce.**

- `withheld` only ever becomes `True`.
- Once a take in a process records a retired worker, every later marking take reads the same
  worker, still retired, so `withheld_saw` stays non-`None`.
- `owes` can move in either direction after the last take: a put-back, a re-arm, or a cede's arm.
  The line reports the sink's state, so it reads the record as it stands when the line is written.

**What each line can still overstate.** These are reasoned from the code, except the interrupt
put-back, which the third diff review reproduced with a probe, and are filed in §12 at completion.

- *Today's line, for a withheld swap with `withheld_saw` `None`.* The take saw no worker, or saw it
  unretired. If the change's first section runs after the take and reads no live worker, it arms
  nothing unless it cedes, and the sink stays closed. That requires the stop's grace to expire while
  the change sits between `open_command_swap` (just before the config write) and `_swap_sink`'s first
  section, a stretch with no caller code, which SPEC-108's tests force with `_ParkAtSwapEntry`.
- *Today's line, for a swap whose `installing` is `None`.* The change decided after the call's last
  take, armed nothing, and ended before the announce.
- *The new line, where another stop's take entry is put back.* Between that take and its
  put-back the sink reads as not owed. An announce in that window says the sink was taken for
  closing, and the put-back then returns it to the record. `_close_owed`'s `finally` puts back
  what its take did not hand off, whether it passed the sink over or was interrupted before the
  hand-off, and a detached release puts back the ordered members it had not closed after a
  `BaseException` (`_release_ordered`, `_release_after`). Each needs a concurrent stop.
- *The new line, where a `GRACED` close's thread never starts.* `_start_closer` finishes the entry
  without closing the sink and writes its own "left open" line.
- A take by an earlier or concurrent stop that did take the sink is not an overstatement, since
  the line names no actor.

**The prose.**

- `_announce_unsettled`'s docstring:
  - loses the sentence saying the false line is still written and that §12 holds it open;
  - gains the two lines, the condition, the order they are written in, the early return, and the
    three overstatements above.
- The other docstrings that state when the line is written are brought into line:
  - `_Operation`'s `unsettled` attribute (`_lifecycle.py:212-213` at `dfda73c4`, "for the one line
    that says so");
  - `_await_swap_decisions`;
  - `_close_owed`'s *It records the call's last take* paragraph;
  - `_shutdown_worker`'s *Before it drains* paragraph.
- The sweep that finds them is
  `grep -n "_announce_unsettled\|not-decided\|left open\|unsettled" src/log_foundry/_lifecycle.py`.
- The pipeline decision
  `docs/decisions/pipeline/a-shutdown-waits-for-a-swap-in-flight-to-decide-and-a-swap-releases-only-what-the-record-owes.md`
  says the `pending` line is written "only for a swap that had still not decided in that take's
  critical section". It is rewritten in place to state both lines and the condition, with a dated
  History entry (`completion-ritual.md` step 5). Its fence does not mention the line and is
  unchanged.

**The lock count.** `tests/test_runtime_state.py`'s `LOCK_COUNTS` rows (`:490-537` at `dfda73c4`)
pin each call's `_state._lock` acquisitions. All thirteen rows run with no sink change in flight,
so `op.unsettled` is empty, the early return fires, and no row's count moves. No row covers a stop
whose wait gave up on a swap. That path, and only that path, gains one acquisition. Without the
early return, all four rows that run `shutdown()` or the exit drain go red (measured by the
review).

**Two rosters move with the lock read.** These are technical consequences of FR-002, not separate
requirements.

- `tests/test_runtime_holder.py`'s `LOCK_SITES_AT_BASE` lists every lock section in
  `_lifecycle.py` by function and lock. It gains `("_announce_unsettled", "_state._lock"): 1`,
  because the read is a new `_state._lock` section.
- `tests/test_worker_predicate_roster.py` walks every condition that mentions a worker sentinel and
  requires each to be classified. Its `held` sentinel matches inside `withheld`, so the new
  condition in `_announce_unsettled` must be filed there with its classification.

**The prefix constant.** `tests/test_shutdown_mid_swap.py`'s `NOT_DECIDED` is the two lines'
shared "could not wait for a sink change in flight to take effect" prefix. Two assertions use it positively, so they would pass on the new line too:
`assert NOT_DECIDED in err` in
`test_a_shutdown_whose_wait_runs_out_still_closes_the_displaced_sink_once`, and
`assert NOT_DECIDED in result.stderr` in
`test_the_exit_closes_a_sink_the_swap_installed_after_a_shutdown_ran_out`. Both must assert today's
full line instead. The `NOT_DECIDED not in …` assertions stay as they are, because an absent prefix
already means neither line was written.

**Which test guards which part.**

| Test | Guards | Watched red against |
|---|---|---|
| the §12 order | the rewording | `src/` at `dfda73c4` |
| the put-back twin | the `owes` term | the condition with `not owes(installing)` removed |
| the not-withheld twin | the condition as a whole | a mutant writing the new line for every unsettled swap |
| the `withheld_saw` `None` unit case | the `withheld_saw` term | the condition with that term removed |

#### Acceptance Criteria:

- [ ] **The §12 order.** A test in `tests/test_shutdown_mid_swap.py` drives the order of
      `test_a_retarget_answering_fenced_after_an_expired_wait_closes_the_sink_once` and captures
      stderr. It asserts the new line's text present and today's line's text absent, before any
      premise. Its premises are recorded by wrapping `_announce_unsettled`: `op.unsettled` held the
      change, the change is `withheld`, its `withheld_saw` is `_lifecycle._state.worker_exists()`,
      and B was not owed at the announce. It is watched red against `src/` at `dfda73c4`, failing
      on the text rather than a premise, following SPEC-108's *Watching a test red against another
      tree* and confirming `log_foundry.__file__` (invariant 11).
- [ ] **The put-back twin.** A test drives the review's choreography above and asserts today's
      line present and the new line absent, before its premises. The premises are: the change
      unsettled at the announce and `withheld`, with `withheld_saw` the worker, K owed at the
      announce, and K closed 0 times by the call. It is watched red against the condition with
      `not _state._closes.owes(installing)` removed (invariant 11).
- [ ] **The not-withheld twin.**
      `test_a_shutdown_whose_wait_runs_out_still_closes_the_displaced_sink_once` still asserts
      today's line, and adds that the new line is absent and that the unsettled change was not
      `withheld`. It is watched red against a mutant that writes the new line for every unsettled
      swap (invariant 11).
- [ ] **The unit cases.** Unit tests call `_announce_unsettled` directly on a `STOP` `_Operation`
      whose `unsettled` holds `SWAP` operations, and read the captured stderr line by line:
      - withheld, with a worker seen and `installing` not owed: the new line only;
      - withheld, with a worker seen and `installing` owed: today's line only;
      - withheld, with `withheld_saw` `None` and `installing` not owed: today's line only;
      - withheld, with a worker seen and `installing` `None`: today's line only;
      - not withheld: today's line only;
      - one swap of the first kind and one of the fifth: today's line, then the new line, each
        exactly once;
      - an empty list: no line.

      The third case is watched red against the condition with `withheld_saw is not None` removed
      (invariant 11).
- [ ] Today's line's text is byte-identical to `dfda73c4`'s. Both lines are written through
      `_diag.pending`, and `tests/test_diag.py` passes (invariant 11).
- [ ] The new line is written whole. A test asserts
      `len(<the new line's text>) <= _diag._MAX_DETAIL`, comparing against the constant and not a
      literal, so a rewording past the cap fails there first. The §12-order test's full-text match
      finds no `…` cut (invariant 11).
- [ ] No test asserts either line by the shared prefix alone. The two positive `NOT_DECIDED`
      assertions above assert today's full line, and every test that asserts one line asserts it
      by its full text (invariant 11).
- [ ] `tests/test_runtime_holder.py` and `tests/test_worker_predicate_roster.py` pass, with the
      `_announce_unsettled` lock site and the new condition each recorded as above
      (invariant 11).
- [ ] `_announce_unsettled` returns before any lock when `op.unsettled` is empty. Its reads of
      `withheld`, `withheld_saw`, `installing` and `owes` sit inside one `with _state._lock:`, and
      both `_diag.pending` calls come after that block. `test_lock_counts_are_pinned` passes with
      every `LOCK_COUNTS` row unchanged (invariant 11).
- [ ] `_announce_unsettled`'s docstring carries no sentence saying a line is written falsely or
      that §12 holds it open. Every docstring the sweep finds, including `_Operation`'s `unsettled`
      attribute, agrees with the two lines and the condition. The pipeline decision file states
      them and gains a dated History entry (invariant 11).

### FR-003: The next release's pending notes describe the reworded line

#### Description:

FR-002 changes a diagnostic string, so `completion-ritual.md` step 6 owes a note. 1.3.1 is tagged
at `dfda73c4`, and its notes describe the old line as a known gap. Those notes are frozen.

The next tag's notes start here, the way SPEC-108 started `docs/release-notes/v1.3.1.md` in
`ca654edf`: a heading "The next log-foundry release — …", a lead saying it is a release under the
`1.x` freeze whose number is decided when it is tagged, and a `## Fixed` entry. The file is named
`docs/release-notes/v1.3.2.md`. `release.yml` reads `docs/release-notes/${GITHUB_REF_NAME}.md` from
the tagged commit, so a tag with another name needs the file renamed at release preparation (the
step in `docs/spec-delivery/RELEASES.md`).

#### Acceptance Criteria:

- [ ] `docs/release-notes/v1.3.2.md` exists. Under `## Fixed`, an entry citing SPEC-111 covers the
      case where a `shutdown()` gives up waiting for a `configure()` whose installed sink a take has
      already taken for closing, that take having seen the worker the `configure()` hands it to
      already retired (told to stop, whether or not its thread has ended). The
      entry says that `shutdown()` now prints FR-002's new line, quoted in full, instead of the old
      one. It also says that the old line is still printed, unchanged, otherwise, naming the
      condition, and that the new line names no stop, since an earlier or concurrent stop's take
      also selects it.
- [ ] The same entry says that it closes 1.3.1's *Known gaps* entry "`shutdown()` can still say a
      sink may be left open when it was closed once".
- [ ] `docs/release-notes/v1.3.1.md` is byte-identical to `dfda73c4`'s.
- [ ] The file names no change other than SPEC-111's diagnostic change. FR-001 and FR-004 change
      docstrings only, and FR-005 and FR-006 change no shipped file, so step 6 owes them no note.
- [ ] This FR serves no invariant: it is release prose. The behaviour it describes is FR-002's.

### FR-004: `SQSSink` lists its three FIFO attributes

#### Description:

`SQSSink.__init__` stores `fifo`, `message_group_id` and `message_deduplication_id` as public
attributes. The class docstring's `Attributes:` names `MAX_BYTES`, `max_message_bytes`,
`log_foundry_counters`, `dropped_oversized` and `dropped_unadjudicated`. `SNSSink`'s docstring,
written by SPEC-100, lists the three. They are added to `SQSSink`'s, worded as `SNSSink`'s with
"queue" for "topic", and placed where `SNSSink` places them: after `max_message_bytes`, before
`log_foundry_counters`. CLAUDE.md asks a class for `Attributes:` naming its public attributes, and
`docstring-lint.py` does not check that half. No test reads `SQSSink.__doc__`:
`tests/test_sinks_sqs_fifo.py:188` reads the module's.

#### Acceptance Criteria:

- [ ] `SQSSink.__doc__`, whitespace-normalised, contains "fifo: Whether the queue is FIFO,
      decided once at construction (SPEC-100 FR-001).", "message_group_id: The group source the
      caller passed: a constant, a callable, or ``None`` for each event's ``trace_id``." and
      "message_deduplication_id: The de-duplication source the caller passed: a callable, or
      ``None`` for each event's ``log_id``.", in that order, after `max_message_bytes` and before
      `log_foundry_counters`.
- [ ] No other line of `sinks/sqs.py` changes, and `poetry run python scripts/docstring-lint.py`
      passes.
- [ ] This FR serves no invariant: the rule is CLAUDE.md's docstring convention.

### FR-005: Each "Owed until the PR's CI" line is struck with its run, or filed

#### Description:

A delivery doc names a criterion that could not settle before the push as owed until the PR's CI.
Nobody struck seven of these lines after the PR's CI ran, so each line is either stale or a
criterion nobody confirmed. Four are named by item 4. Three more turned up in a scout at
`dfda73c4`:

| Line | Spec's PR | What it says settles it |
|---|---|---|
| `SPEC-067-total-inbound-trace-context.md:73` | #294 | CI's 3.12 leg, for CPython semantics the tests probe |
| `SPEC-069-encoding-and-driver-errors.md:71` | #307 | FR-003's real-service criterion, on the Integration job against PostgreSQL and MongoDB |
| `SPEC-070-retry-classification.md:69` | #308 | FR-002's `VARCHAR(5)` integration case and the extras-leg class-existence check, in `integration.yml` |
| `SPEC-080-trace-intake-by-real-type.md:57` | #299 | CI's 3.12 leg, for CPython semantics the tests probe |
| `SPEC-092-sink-conformance-corpus.md:182` | #411 | the corpus in `integration.yml`'s unit-suite step with every extra, by `workflow_dispatch` on the PR's branch, and `CI / test` on 3.12 and 3.13 |
| `SPEC-093-acknowledgement-fixes.md:73` | #416 (follow-up #417) | FR-004's integration criterion, in the PR's `integration.yml` run |
| `SPEC-095-resends-after-a-lost-reply.md:83` | #414 | FR-003's last criterion, in `integration.yml` against MongoDB, and `CI / test` on 3.12 and 3.13 |

**What the rollups show, and why they are not enough.** #294 and #299 show
`CI / test (py3.12)` and `(py3.13)` succeeded, with no Integration run. #307 and #308 show both CI
legs and `Integration / sinks against real services` succeeded.

A green rollup does not show that a named test ran rather than skipped, and the logs cannot show it
either. CI's pytest is bare under xdist (`ci.yml`'s *Test (pytest)* step, and `integration.yml`'s
*Run the unit suite in the extras environment* step), so its log names no passing or skipped test.
PR #294's run 41891158367 prints `4357 passed, 30 skipped` and no per-test line. SPEC-092 also
names a `workflow_dispatch` run, which does not appear in a PR's rollup.

**The head commit.** For each line, the commit that counts is the head commit of the PR in the
table, `headRefOid` from `gh pr view <n> --json headRefOid`. For SPEC-093 that is #416's head,
because SPEC-093 landed in #416, and #417 is a separate follow-up PR. If #416's runs cannot settle
the line, it is filed in §12, and the item names #417's runs as where a later settlement might be
read.

**What settles a line.**

- **A unit-suite line** (a `CI / test` leg, or `integration.yml`'s unit-suite step) settles when
  both of these hold:
  - a run of the named job and leg on the PR's head commit concluded `success`;
  - the named tests carry no `skip`, `skipif`, `importorskip` or `xfail` condition that can fire on
    that leg, read in the tree at that head commit.
- **An integration line** (`integration.yml`'s *Run the integration suite* step) settles when
  both of the above hold, and in addition:
  - the named test's file appears in that step's output, which runs with `-n 0` and so prints one
    progress line per file;
  - that line carries no `s` or `x`. If it does, the delivery doc shows, by the file's collection
    order at the head commit, that none of those characters is the named test.
- **SPEC-092's line** also needs a `workflow_dispatch` run of `integration.yml` on the PR's head
  commit. `gh run list --workflow integration.yml --event workflow_dispatch --commit <sha>` finds
  it.

A line naming several criteria is struck only when every one of them settles. A line that cannot
be settled this way, including one whose run or log is no longer retrievable, stays unstruck and is
filed in §12.

**The strike.** The line stays in place, struck, and gains one sentence, for example:

`~~**Owed until the PR's CI is green:** …~~ Settled by run <id> (<workflow> / <job>) on <sha>, the
PR's head commit: concluded success, and <the named tests> carry no skip condition that fires there.`

A line that is not struck instead gains a sentence naming what did not settle and the §12 item
that records it, and that item is filed in §12's `### Open`.

#### Acceptance Criteria:

- [ ] Each of the seven lines is either struck with at least one run id and the PR's head commit
      SHA, or left unstruck with a pointer to a new §12 open item. Nothing else in the seven docs
      changes.
- [ ] Every run id cited has `headSha` (from `gh run view <id> --json headSha,conclusion`) equal to
      the head commit of the PR in the table, and `conclusion` `success`. For SPEC-093 that PR is
      #416.
- [ ] For each struck line, the delivery doc records the skip-condition reading of each named
      test at that head commit. For an integration line it also records the file's progress line
      from the `-n 0` step. No line is struck on a rollup alone.
- [ ] A line that cannot be settled has a new §12 open item naming the line, the PR, and what the
      record lacks.
- [ ] `grep -rn "Owed until the PR" docs/spec-delivery/` lists only lines that are struck or carry
      a §12 pointer. It lists none beyond the seven, unless the delivery doc records a new find
      handled the same way.
- [ ] `sh scripts/docs-lint.sh` passes.
- [ ] This FR serves no invariant: it reconciles historical delivery docs with the CI record.

### FR-006: Every suite time in the CI and pytest comments is anchored or deleted

#### Description:

`completion-ritual.md` says standing text never cites a volatile number, and that dating a
measurement does not save it: either delete the number and state the principle, or anchor the
evidence to a commit or run a reader can re-measure from. Since item 5 was filed, someone has
anchored part of it. `ci.yml` cites run 43739925007 (227 s for the job and 206 s for the step),
and `pyproject.toml`'s first comment is anchored "at `e565e22`". The state at `dfda73c4`:

- **`ci.yml`:**
  - `:5-6` "Measured over the two weeks to 2026-09-01 … ~155 s a leg". This is dated, not
    anchored, and `e565e221`'s message does not state the 155 s.
  - `:120-121` "~18 s against ~49 s of tests … ~70 s job … ~166 s one", and `:126` "~5 s". All
    are unanchored.
  - `:146-147` "fell from 141 s to ~49 s at the first setting". Unanchored.
  - `:79`, `:128` and `:148` cite run 43739925007 and are anchored.
- **`pyproject.toml`:**
  - `:136-138` "measured at `e565e22` as 125.9 s -> 34.8 s at `-n 12 --dist worksteal` … the
    18 s that install takes". **The anchor is wrong for half the pair.** `e565e221`'s commit
    message records "125.9 s -> 40.8 s" at `-n 8 --dist load`, and that tree carried neither
    `-n 12` nor `worksteal`. The 34.8 s at `-n 12 --dist worksteal` comes from `76db0f17`'s
    message (PR #190), "Measured on the rebased tree, 1899 passed / 7 skipped". On that tree the
    serial run was 133.4 s, not 125.9 s. `0f02df2c` added the `e565e22` anchor to a sentence
    `76db0f17` had written.
  - `:191-192` "~133 s -> ~35 s locally … 98 s", and `:196` "~133 s of wall clock". Unanchored.
  - `:204-206` "40.8 s to 71.4 s (three runs, spread 0.1 s …)". Unanchored. `76db0f17`'s message
    records it.
  - `:207-212`, the worker-count table "Measured on the same tree, 1,899 passed / 7 skipped". It
    is **not anchored**: "the same tree" names no commit. `76db0f17`'s message carries the same
    table, measured on PR #190's rebased tree.
  - `:215-216` "~72 s" and "125.4 s" for `loadfile`. Unanchored. `76db0f17`'s message records the
    125.4 s.
  - `:239-242` cite `9b54b370` and run 43739925007 and are anchored.

**Which figures are in scope.** A whitespace-normalised sweep of the two files' comment blocks for
a duration (`\d+(\.\d+)? ?s\b`, or minutes) finds every figure. In scope is each *measured* time of
the suite, a pytest step, the install step, a cache restore, a job or a leg. Configured bounds and
designed waits are not in scope: `timeout-minutes: 20`'s "20 minutes", the 600 s per-test limit,
the 30 s shutdown budget, the two tests that block 30 s each, the fork-hazard child's 30 s, and the
156 s slowest test, which is already anchored.

Each in-scope figure ends either anchored or deleted. Anchored means its own comment block cites a
commit SHA or run id whose record states that figure: the commit's message, its PR's body, or that
run's step or job timing (`gh run view <id> --json jobs`). Deleted means the argument is restated
as a principle. Where the worker-count table and its neighbours stay, `76db0f17` is the anchor its
record supports. The `e565e22` anchor stays only beside figures `e565e221`'s message states.

#### Acceptance Criteria:

- [ ] Every in-scope figure in the two files' comments either cites, in its own comment block, a
      commit SHA or run id whose record states that figure, or is gone. The delivery doc lists
      each figure the sweep found at `dfda73c4`, its class, and what became of it.
- [ ] `e565e22` no longer stands beside "34.8 s" or "`-n 12 --dist worksteal`", or beside any
      figure `e565e221`'s commit message does not state.
- [ ] "Measured on the same tree" no longer appears without a commit SHA in its comment block.
- [ ] `git diff dfda73c4 -- .github/workflows/ci.yml pyproject.toml` changes comment lines only:
      no key, value or step changes, and `poetry check` exits 0.
- [ ] `sh scripts/docs-lint.sh` passes.
- [ ] This FR serves no invariant: it is hygiene on source comments.

---

## Data Model

```python
# src/log_foundry/_lifecycle.py, _Operation: unchanged; FR-002 reads two existing fields
self.withheld: bool                  # set True under _state._lock by a _close_owed take of installing
self.withheld_saw: Worker | None     # the worker that take read, if retired, else None; last mark wins
```

## API / Interface Contract

No public surface changes. The private function FR-002 changes, in the shape the build owes
(docstring omitted):

```python
# src/log_foundry/_lifecycle.py
_NOT_DECIDED = (
    "shutdown() could not wait for a sink change in flight to take effect; the sink it "
    "installs may be left open until the process exits"
)  # today's text, unchanged
_TAKEN_FIRST = (
    "shutdown() could not wait for a sink change in flight to take effect; the sink that change "
    "installs was taken for closing; a sink the change keeps from the one it replaces may be left "
    "open until exit"
)  # 199 characters, within _diag._MAX_DETAIL


def _announce_unsettled(op: _Operation) -> None:
    if not op.unsettled:
        return
    kept = taken = False
    with _state._lock:
        for swap in op.unsettled:
            installing = swap.installing
            if (
                swap.withheld
                and swap.withheld_saw is not None
                and installing is not None
                and not _state._closes.owes(installing)
            ):
                taken = True
            else:
                kept = True
    if kept:
        _diag.pending(_NOT_DECIDED)
    if taken:
        _diag.pending(_TAKEN_FIRST)
```

The two strings may stay inline at their calls rather than in module constants. The texts are
what is fixed.

## Configuration / Environment

No configuration key, environment variable or setting is added.

## File & Folder Structure

```
src/log_foundry/sinks/logstash.py, filtering.py, multi.py, transform.py, sentry.py   # FR-001
src/log_foundry/_fork.py                                                            # FR-001
src/log_foundry/_lifecycle.py                    # FR-002: _announce_unsettled and the docstrings naming the line
tests/test_shutdown_mid_swap.py                  # FR-002: the §12-order test, the put-back twin, the not-withheld twin, the unit tests, the two full-line assertions
tests/test_runtime_holder.py                     # FR-002: LOCK_SITES_AT_BASE gains _announce_unsettled's _state._lock section
tests/test_worker_predicate_roster.py            # FR-002: files the new condition, which its `held` sentinel matches inside `withheld`
docs/decisions/pipeline/a-shutdown-waits-for-a-swap-in-flight-to-decide-and-a-swap-releases-only-what-the-record-owes.md  # FR-002
docs/release-notes/v1.3.2.md                     # FR-003: new
src/log_foundry/sinks/sqs.py                     # FR-004
docs/spec-delivery/SPEC-067-…, SPEC-069-…, SPEC-070-…, SPEC-080-…, SPEC-092-…, SPEC-093-…, SPEC-095-…  # FR-005
.github/workflows/ci.yml, pyproject.toml         # FR-006: comment lines only
docs/architecture.md                             # completion: five items to Resolved; new Open items
```

## Implementation Phases

### Phase 1: The not-decided line (FR-002, FR-003)

- Write the §12-order test, the put-back twin, the not-withheld twin's additions and the unit
  tests. Watch the §12-order test red against `src/` at `dfda73c4`.
- Change `_announce_unsettled`. Watch each mutant in FR-002's table redden its test, then revert
  it. Run `tests/test_runtime_state.py`.
- Rewrite the docstrings the sweep finds and the pipeline decision, with its History entry.
- Write `docs/release-notes/v1.3.2.md`.

### Phase 2: The docstrings (FR-001, FR-004)

- Run the phrase sweep and the `ast` sweep, read the population, and rewrite each site that states
  the old claim.
- Add the three attributes to `SQSSink`.

### Phase 3: The record (FR-005, FR-006)

- Read each PR's head-commit runs and the trees at those commits, then strike each owed line or
  file it.
- Classify each figure in the two comment sets, then anchor or delete it.
- At completion, move the five items to `### Resolved`, and file the new open items:
  - FR-002's three overstatements;
  - any owed line FR-005 could not settle;
  - the other public attributes of `SQSSink` and `SNSSink`.

  Then regenerate the indexes.

## Revision history

- **2026-11-30, drafted.**
- **2026-11-30, revised after the spec review.**
  - **The blocker.** The draft suppressed the line for a withheld swap whose take saw a retired
    worker. The review measured two orders where that hid a true line: a put-back of the installed
    sink, and a cede. Andrew ruled "reword, do not suppress". FR-002 now writes a second, true line
    when the installed sink is also not owed at the announce, and keeps today's line in every other
    state. FR-003 follows it.
  - **The lock count.** An early return keeps the `LOCK_COUNTS` rows unchanged.
  - **FR-005's evidence.** The rule now settles on the head commit's run conclusion and the skip
    conditions in the tree, because bare xdist logs name no test.
  - **Smaller fixes.** The `unsettled` attribute is added to FR-002's sweep, FR-001's count is made
    case-insensitive, and the 1.3.1 release state is no longer stated.
- **2026-11-30, revised in planning.**
  - **The new line's wording.** It now says `shutdown()` "took the sink that change installs for
    closing", not that it closed it. The announce runs before `wait_graced`, and the close may be
    detached or still running under another stop.
  - **The two rosters.** `tests/test_runtime_holder.py` and `tests/test_worker_predicate_roster.py`
    are added to the files that change.
  - **The prefix constant.** The two positive `NOT_DECIDED` assertions must now assert today's full
    line.
- **2026-11-30, revised after the plan review.** The planning wording was 214 characters, over
  `_diag._MAX_DETAIL` (200), so `_diag.pending` would cut it, and FR-002's word-for-word criterion
  could never pass. The line now ends "…; a sink the change keeps from the one it replaces may be
  left open until exit", 197 characters. A new criterion holds its length to the constant.
- **2026-11-30, revised after the first diff review.** FR-003's criterion no longer asks the notes
  to say the old line is printed "in every other case". The condition cannot tell this call's take
  from a concurrent stop's, so where another stop took the sink this call prints the new line too.
  The notes now say "otherwise" and name the condition and that caveat.
- **2026-11-30, revised after the second diff review.** The new line's "taken for closing" clause is passive:
  "the sink that change installs was taken for closing", 199 characters, where it said "it took the
  sink that change installs for closing". The marks outlive the take that made them, so a later
  `shutdown()` that gave up on the same change, and took nothing, wrote "it took" too: measured
  with two `shutdown()` calls in sequence, and with a `shutdown()` followed by the exit drain. Like
  every earlier finding on this line, the wording claimed an actor the condition does not read, so
  the fix is that the line claims only what the condition reads, not a mark naming the stop. With
  no actor named, an earlier or concurrent stop's take is no longer an overstatement, and what
  remains of that bullet is the put-back window. FR-002 gains a test of the sequential order,
  and FR-003's criterion asks the notes to say the line names no stop rather than to give the
  concurrent-stop caveat.
- **2026-11-30, revised after the third diff review.** Claims only. The new line's residual names
  every put-back route generically (pass-over, interrupt before hand-off, a detached release's
  ordered members) and a `GRACED` close whose thread never starts, and the sentence saying the
  close "has finished or is in flight" now admits those orders. The "a sink the change keeps"
  clause is called a hedge the condition does not read. Clauses are named by their words, not by
  position. FR-003's criterion says the take saw the worker retired, not stopped.
