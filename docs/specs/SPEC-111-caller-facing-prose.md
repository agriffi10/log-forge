---
type: Spec
id: SPEC-111
title: "Caller-Facing Prose and Diagnostics That Say What Did Not Happen"
description: "Closes five open items in architecture.md §12 where a docstring, a stderr line, a delivery doc or a source comment that a caller or maintainer reads is false: the stop-signal docstrings SPEC-098 left, shutdown()'s not-decided line for a change that armed nothing, SQSSink's missing FIFO attributes, seven unstruck 'owed until CI' lines, and unanchored suite timings."
spec_status: Draft
depends_on: [SPEC-098, SPEC-100, SPEC-108]
---

## Overview

Five open items in `docs/architecture.md` §12 (`### Open`) each record a sentence that someone reads
and that is false. One is a line the library writes to stderr during `shutdown()`. The other four
are prose: docstrings a caller reads through `help()` or a maintainer reads in the source, delivery
docs a later session reads as history, and comments that justify the test suite's worker count.
None of them changes what the library does, except the stderr line, which stops being written in
the one case where it describes something that did not happen.

The five items, by their bold headlines in §12:

1. *Five sink modules' docstrings still describe a sink's stop signal as the worker's own event.*
2. *`shutdown()`'s not-decided line says the sink a change installs may be left open where that
   change, withheld, armed nothing and the sink is already closed.*
3. *`SQSSink`'s class docstring lists none of its three FIFO attributes.*
4. *Four delivery docs still carry an "Owed until the PR's CI is green" line that nobody struck.*
5. *Three comments give a suite time that CI may no longer show.*

Andrew approved one spec for all five. Each FR closes one item. Item 2 has a second FR for its
release notes, because the change alters a diagnostic a caller can see.

**Item 2's decision, already made.** For a sink change that a stop's take withheld after seeing the
worker already retired, the line is suppressed, not reworded. The `_announce_unsettled` docstring
already gives the precedent: a change that decided in time for a take, whose sink this call closed,
gets no line. A withheld change whose take saw its worker retired ends the same way. A take closed
the sink, and the change arms nothing (SPEC-108 FR-001), so there is nothing true left to say about
it.

## Scope

### In Scope

- FR-001: every docstring in `src/` that says a sink's stop signal is the worker's event is
  rewritten to say what is true since SPEC-098 (item 1).
- FR-002: `_announce_unsettled` stops writing its line for an unsettled change that is withheld and
  whose marking take saw a retired worker. The docstrings and the pipeline decision say so, and
  tests prove the line is absent there and still written elsewhere (item 2).
- FR-003: a pending release-notes file for the next tag says the line is no longer written in that
  case, and that 1.3.1's known gap is closed (item 2).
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
- **`docs/release-notes/v1.3.1.md` is not edited.** 1.3.1 is tagged at `dfda73c4` and waiting for
  PyPI approval. Its *Known gaps* entry "`shutdown()` can still say a sink may be left open when it
  was closed once" describes 1.3.1 correctly and stays as it is. The closure is recorded in the
  pending file of FR-003.
- **`CHANGELOG.md`.** Its 1.3.1 section describes 1.3.1 and stays. The next release's section is
  written when that release is prepared, not by this spec.
- **Rewording the not-decided line.** Its text stays byte-identical wherever it is still written.
- **A withheld change whose marking take did not see a retired worker.** In that case the line is
  still written, as FR-002 explains, and the one sub-case where the line is then not needed is filed
  in §12 at completion.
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
walk over every module, class and function docstring, matching `stop[_ ]signal` and `worker`,
finds 45 at `dfda73c4`. Two phrase-adjacent sites read at authoring and judged true are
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

### FR-002: The not-decided line is not written for a withheld change whose take saw its worker retired

#### Description:

`_announce_unsettled` (`src/log_foundry/_lifecycle.py`, near line 5487 at `dfda73c4`) writes
"shutdown() could not wait for a sink change in flight to take effect; the sink it installs may be
left open until the process exits" through `_diag.pending`. It writes it for any swap still in
`op.unsettled` after the call's last take. `_close_owed`'s take section marks a swap whose
`installing` sink it took: it sets `withheld = True` and sets `withheld_saw` to the worker it read,
if that worker had already retired, and to `None` otherwise. Each marking take overwrites
`withheld_saw`. Both fields are written under `_state._lock`. The change's decision in `_swap_sink`
then arms nothing on the worker branch when `op.withheld and (outcome.verdict == "declined" or
op.withheld_saw is worker)`, unless `joins` holds, and on the no-worker branch when `op.withheld`,
unless `joining` holds. Where the change arms nothing, a take has already closed the installed
sink. The line then says what did not happen, and invariant 11 calls that a defect.

**The condition.** `_announce_unsettled` reads, under `_state._lock`, the swaps in `op.unsettled`
that are *not* `swap.withheld and swap.withheld_saw is not None`. It writes the line, once, after
releasing the lock, if at least one such swap remains. When every unsettled swap is withheld with a
retired worker seen, it writes nothing. Where any other swap remains, it still writes the one line
with the same text.

**Why `withheld_saw is not None` suffices, rather than matching the worker the change retargets.**

- `withheld_saw` is only ever the process's one worker. `_get_worker` builds a worker only when
  `_state.worker_exists()` is `None`, and nothing clears `_state._worker` (SPEC-108's argument).
  On the worker branch, `_swap_sink`'s `worker` is `_state.live_worker()` as read in its first
  section, so a non-`None` `withheld_saw` is that same worker, and `op.withheld_saw is worker`
  holds.
- On the no-worker branch the change arms nothing on `withheld` alone, so the worker the take saw
  makes no difference there.
- `_Operation` records no retargeted worker, and an unsettled swap may not have read one yet, so a
  matching test would need a new field and would hold nothing that `is not None` does not.
- A forked child empties `_swaps_running` (`_clear_after_fork`), so a child's take marks only a
  change started in the child.

**Why the read is at the announce and not copied at the last take.** The two fields move only
toward suppression after the call's last take. `withheld` is only ever set to `True`. Once a take
in a process has recorded a retired worker, every later marking take in that process reads the
same worker, still retired, because `retirements` only grows, so `withheld_saw` stays
non-`None`. A mark that lands between this call's last take and its announce comes from another
stop's take, which took the sink and closes it. Reading at the announce is therefore at least as
accurate as reading at the last take.

**A cede does not bring the line back.** A withheld change whose deciding section cedes a kept sink
still arms `installing` (SPEC-108's recorded cede cost). By then a take has closed that sink, and
the arm leads to a second close in sequence, which is invariant 5's recorded exception, not
something "may be left open" describes. The line stays suppressed.

**What still writes the line.**

- A swap that is not withheld: its arm, if any, lands after the last take.
- A swap that is withheld with `withheld_saw` `None`, where the marking take saw no worker or saw
  the worker unretired. Such a change keeps its arm when it retargets a live worker (SPEC-108's
  residual), so the line can be true. If its first section, run after the take, reads no live
  worker, the change arms nothing unless it cedes, and the line was not needed. That sub-case is
  reachable only while the stop's grace expires with the change between its publish
  (`open_command_swap`, just before the config write) and `_swap_sink`'s first section. That stretch
  contains no caller code, and SPEC-108's tests force it with `_ParkAtSwapEntry`. It was reasoned
  from the code and not measured. The docstring records it beside the existing residual window, and
  it is filed in §12 at completion.

**The prose.** `_announce_unsettled`'s docstring loses the sentence saying the false line is still
written and that §12 holds it open. It gains the condition and the residual sub-case above. Other
docstrings state when the line is written: `_Operation`'s `unsettled` attribute,
`_await_swap_decisions`, `_close_owed`'s *It records the call's last take* paragraph, and
`_shutdown_worker`'s *Before it drains* paragraph. Each that states the condition is brought into
line. The sweep that finds them is `grep -n "_announce_unsettled\|not-decided\|left open"
src/log_foundry/_lifecycle.py`. The pipeline decision
`docs/decisions/pipeline/a-shutdown-waits-for-a-swap-in-flight-to-decide-and-a-swap-releases-only-what-the-record-owes.md`
says the line is written "only for a swap that had still not decided in that take's critical
section". That is a refinement, so the file is rewritten in place with a dated History entry
(`completion-ritual.md` step 5). Its fence does not mention the line and is unchanged.

**The tests.** `test_a_retarget_answering_fenced_after_an_expired_wait_closes_the_sink_once`
(`tests/test_shutdown_mid_swap.py`) reaches the order. Its `shutdown()` gives up waiting after the
closer grace, and the take that closes B sees the worker retired. The §12 item reports that the line
shows there when the test runs with `-s`. `test_a_shutdown_whose_wait_runs_out_still_closes_the_displaced_sink_once`
in the same file already asserts `NOT_DECIDED in err` for an unsettled change that a take never
marked.

#### Acceptance Criteria:

- [ ] A test in `tests/test_shutdown_mid_swap.py` drives the order of
      `test_a_retarget_answering_fenced_after_an_expired_wait_closes_the_sink_once` and captures
      stderr. It asserts that `NOT_DECIDED` is absent from the captured text, and it asserts that
      first. Only then does it assert its premises, recorded by wrapping `_announce_unsettled`:
      `op.unsettled` held the change at the announce, the change is `withheld`, and its
      `withheld_saw` is `_lifecycle._state.worker_exists()` (invariant 11).
- [ ] That test is watched red once against `src/` at `dfda73c4`, failing on the line's presence,
      not on a premise. The watch follows SPEC-108's *Watching a test red against another tree*
      and confirms `log_foundry.__file__` (invariant 11).
- [ ] `test_a_shutdown_whose_wait_runs_out_still_closes_the_displaced_sink_once` still asserts
      `NOT_DECIDED in err`, and adds the premise that the unsettled change was not `withheld`
      (invariant 11).
- [ ] Unit tests call `_announce_unsettled` directly on a `STOP` `_Operation` whose `unsettled`
      holds `SWAP` operations, and read the captured stderr. Withheld with `withheld_saw` set to a
      worker: no line. Not withheld: one line. Withheld with `withheld_saw` `None`: one line. One
      of each of the first two: exactly one line. An empty list: no line (invariant 11).
- [ ] Replacing the condition with a bare `swap.withheld` reddens the `withheld_saw` `None` unit
      case. Removing the condition reddens the forced test. Each mutant is reverted after it is
      watched (invariant 11).
- [ ] Where the line is written, its text is byte-identical to `dfda73c4`'s, and it is still
      written through `_diag.pending`, so `tests/test_diag.py`'s roster passes unchanged
      (invariant 11).
- [ ] The read of `withheld` and `withheld_saw` sits inside `with _state._lock:`, and
      `_diag.pending` is called after that block (invariant 11).
- [ ] `_announce_unsettled`'s docstring carries no sentence saying the line is written falsely
      or that §12 holds it open. Every docstring the sweep above finds agrees with the condition.
      The pipeline decision file states the condition and gains a dated History entry
      (invariant 11).

### FR-003: The next release's pending notes record the change to the line

#### Description:

FR-002 changes when a diagnostic is written, so `completion-ritual.md` step 6 owes a note. 1.3.1
is tagged at `dfda73c4`, and its notes describe the line as a known gap. Those notes are frozen.
The next tag's notes start here, the way SPEC-108 started `docs/release-notes/v1.3.1.md` in
`ca654edf`: a heading "The next log-foundry release — …", a lead saying it is a release under the
`1.x` freeze whose number is decided when it is tagged, and a `## Fixed` entry. The file is named
`docs/release-notes/v1.3.2.md`. `release.yml` reads `docs/release-notes/${GITHUB_REF_NAME}.md` from
the tagged commit, so a tag with another name needs the file renamed at release preparation (the
step in `docs/spec-delivery/RELEASES.md`).

#### Acceptance Criteria:

- [ ] `docs/release-notes/v1.3.2.md` exists. Under `## Fixed`, an entry citing SPEC-111 says that
      `shutdown()` no longer prints "the sink it installs may be left open until the process
      exits" about a `configure()` whose sink a `shutdown()` already closed after stopping the
      worker that `configure()` hands the sink to.
- [ ] The same entry says that it closes 1.3.1's *Known gaps* entry "`shutdown()` can still say a
      sink may be left open when it was closed once", and that the line text is unchanged where it
      is still printed.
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

The orchestrator's reading of the rollups: #294 and #299 show `CI / test (py3.12)` and
`(py3.13)` succeeded, with no Integration run. #307 and #308 show both CI legs and
`Integration / sinks against real services` succeeded. A green rollup does not show that a named
test ran rather than skipped. A real-service test skips when its service is missing, and SPEC-092
names a `workflow_dispatch` run, which does not appear in a PR's rollup. So each line is settled
from the runs themselves: `gh pr view <n> --json headRefOid,statusCheckRollup`, `gh run list` for
a dispatch on the PR's branch, and `gh run view <id> --log` where a named test or file must be
shown to have passed. A run whose log can no longer be retrieved cannot show that a test ran.

**The strike.** The line stays in place, struck, and gains one sentence, for example:
`~~**Owed until the PR's CI is green:** …~~ Settled by run <id> (<workflow> / <job>) on <sha>, a
commit of the PR: <the named test or file> passed in its log.` A line naming several criteria is struck
only when every one settled. Otherwise it stays unstruck, gains a sentence naming what did not
settle and the §12 item that records it, and that item is filed in §12's `### Open`.

#### Acceptance Criteria:

- [ ] Each of the seven lines is either struck with at least one run id and a commit SHA, or left
      unstruck with a pointer to a new §12 open item. Nothing else in the seven docs changes.
- [ ] Each run id cited ran on the head commit of the PR in the table (`headSha` from
      `gh run view <id> --json headSha` equals a commit of that PR). Where the line names a test,
      file or criterion, that run's log shows it passed, not skipped. The delivery doc records,
      per line, the command output that showed it.
- [ ] A line that the record cannot settle has a new §12 open item naming the line, the PR, and
      what the record lacks. No line is struck on a rollup alone.
- [ ] `grep -rn "Owed until the PR" docs/spec-delivery/` lists only lines that are struck or carry
      a §12 pointer, and lists none beyond the seven unless the delivery doc records it as a new
      find handled the same way.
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

No public surface changes. The private function FR-002 changes:

```python
# src/log_foundry/_lifecycle.py
def _announce_unsettled(op: _Operation) -> None:
    with _state._lock:
        left = [
            swap
            for swap in op.unsettled
            if not (swap.withheld and swap.withheld_saw is not None)
        ]
    if left:
        _diag.pending(
            "shutdown() could not wait for a sink change in flight to take effect; the sink it "
            "installs may be left open until the process exits"
        )
```

## Configuration / Environment

No configuration key, environment variable or setting is added. `v1.3.1` is on the remote at
`dfda73c4` (tag object `63ab2a6d`), so a change to `src/` merged after it does not reach 1.3.1.

## File & Folder Structure

```
src/log_foundry/sinks/logstash.py, filtering.py, multi.py, transform.py, sentry.py   # FR-001
src/log_foundry/_fork.py                                                            # FR-001
src/log_foundry/_lifecycle.py                    # FR-002: _announce_unsettled and the docstrings naming the line
tests/test_shutdown_mid_swap.py                  # FR-002: the forced test, the twin's premise, the unit tests
docs/decisions/pipeline/a-shutdown-waits-for-a-swap-in-flight-to-decide-and-a-swap-releases-only-what-the-record-owes.md  # FR-002
docs/release-notes/v1.3.2.md                     # FR-003: new
src/log_foundry/sinks/sqs.py                     # FR-004
docs/spec-delivery/SPEC-067-…, SPEC-069-…, SPEC-070-…, SPEC-080-…, SPEC-092-…, SPEC-093-…, SPEC-095-…  # FR-005
.github/workflows/ci.yml, pyproject.toml         # FR-006: comment lines only
docs/architecture.md                             # completion: five items to Resolved; new Open items
```

## Implementation Phases

### Phase 1: The not-decided line (FR-002, FR-003)

- Write the forced test, the unit tests and the twin's premise. Watch the forced test red against
  `src/` at `dfda73c4`.
- Change `_announce_unsettled`. Watch the two mutants of FR-002 redden and revert them.
- Rewrite the docstrings the sweep finds and the pipeline decision, with its History entry.
- Write `docs/release-notes/v1.3.2.md`.

### Phase 2: The docstrings (FR-001, FR-004)

- Run the phrase sweep and the `ast` sweep, read the population, and rewrite each site that states
  the old claim.
- Add the three attributes to `SQSSink`.

### Phase 3: The record (FR-005, FR-006)

- Read each PR's runs and logs, then strike each owed line or file it.
- Classify each figure in the two comment sets, then anchor or delete it.
- At completion, move the five items to `### Resolved`. File the new open items: FR-002's residual
  sub-case, any owed line FR-005 could not settle, and the other public attributes of `SQSSink`
  and `SNSSink`. Then regenerate the indexes.

## Revision history

- **2026-11-30, drafted.**
