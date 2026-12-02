---
type: Spec
id: SPEC-121
title: "Record What Section 12 Will Not Build"
description: "Takes every RECORD and FOLD row of the 2026-11-30 section 12 triage out of architecture.md §12 into a §13 Known Constraint that says what a caller does, a decision file, or a close as already ruled, adds the invariant exceptions those records owe, gives the model register a departure form so a pinned cell can follow its item into §13, splits the timing item as SPEC-109 designed, and re-points every live site that still calls a moved item open, with no change to library behaviour, for maintainers and callers who read §12 as the list of what is unfinished."
spec_status: Draft
depends_on: [SPEC-085, SPEC-092, SPEC-099, SPEC-109, SPEC-111, SPEC-112, SPEC-116, SPEC-117, SPEC-119, SPEC-120]
arc: section-12-triage
arc_order: 10
---

## Overview

`docs/architecture.md` §12 is the list of what is unfinished, and §13 the list of what the design
will not do. On 2026-11-30 Andrew sorted every open §12 item into work to build and work only to
record (`docs/audits/2026-11-30-section-12-triage.md`); the nine specs before this one built the
first kind. This spec does the second: forty rows the triage marked RECORD or FOLD leave §12, each
into a §13 constraint that tells a caller what to do (or that nothing a caller does avoids it), a
decision file that says why the code keeps its shape, or a close as already ruled. Where a record
makes a promise on the invariants page false, the page records the exception. Where a test register
ties a red cell, a row or a soak shape to a moved item, the register moves with it. Nothing the
library does changes: `src/` changes only in docstrings. It is "Spec R — record what §12 will not
build" of the triage page §3, and it closes the `section-12-triage` arc.

## Scope

### In Scope

- FR-001: how an item leaves §12 when it is recorded rather than built; the sweep that proves no
  live site still calls a moved item open; the proof that no behaviour changed; and the arc's close.
- FR-002: interrupts: #24, #40, #41, #42, #43, #44 (folded into #45), #45 and #63.
- FR-003: forks: #5, #6, #33, #48 (its §13 record), #49 and #50.
- FR-004: closes and waits: #18, #26, #32 (with the new item its measurement found), #47, #62 and
  #80.
- FR-005: driver and sink bounds: #7, #8, #10, #11, #12, #13 and #74.
- FR-006: the code's shape, kept by decision: #3, #4, #35, #36 and #54.
- FR-007: working rules for tests and the soak's record: #67, #68, #69, #71, #79 and #82, and #76,
  which stays open.
- FR-008: the registers that tie a test to §12: the model register's departure form and #48's
  `fork-mid-swap` cell, #51's `reply-counted-lost` conformance rows, and the #66 split.

Row numbers are the triage page's labels (an item's position under `### Open` at `dfda73c4`); find
an item by its bold lead. **#38 and #61 need nothing** (closed by SPEC-119 FR-004 and FR-005, both
under §12 *Resolved*), **nor does #59** (closed by SPEC-112, under *Resolved*, pointing at §13's
*`shutdown()`'s timeout bounds the drain, not the sink's `close()`*).

**Andrew's answers this spec carries.** On #48 he chose, on 2026-12-01, "Add a departure form
(Recommended)": the `fork-mid-swap` cell stays a strict expected failure at `ChildBroken:two-sinks`
and its record quotes the §13 entry verbatim. #51, #66, #32 and #76 were reported to him with their
evidence and none needed a ruling (*Revision history*). #51 is his ruling of 2026-11-16, "Lost,
flush falsy (Recommended)"; #80 is ruling Q15.

**#76 stays open.** The triage recorded it under "local-only flakes are recorded, reopened if seen
on CI". Since then two of its tests failed on CI (runs 46688760238 and 46719938352), and a third
test, `tests/test_fork_heap_marking.py::test_a_tripped_childs_heap_write_replaces_a_dead_entry`,
failed on CI too (run 46746564511), so by that rule's own terms it stays in §12. FR-007 writes the
rule as a decision, moves #79 (seen only locally) under it, and adds the third CI sighting to #76.

**One PR, eight FRs.** The rows are grouped by the family that shares a destination and an
invariant; the eight sit at the ceiling and are not cut into a second spec because every FR edits
the same two files' shared sections (§12 *Open* and *Resolved*, and the invariants page), and the
one sweep in FR-001 can only prove its claim once every move has been made.

### Out of Scope

- **No library behaviour.** No statement of `src/` changes, only docstrings; no public name,
  signature, default, diagnostic text or result changes; nothing a caller sees changes, so there
  are no release notes. The cheap fix #32's measurement suggests (a build-time clear that skips a
  sink whose close is in flight) is not built.
- **No test of library behaviour changes.** Tests change only in the registers and gates FR-008
  names, in `tests/test_soak_future_edits.py`, and in docstrings that point at a moved item.
- **The §12 items filed after the triage**, which Andrew has not ruled on, stay open and their text
  is not edited. Several overlap a moving row; none is a duplicate of one, by reading each against
  the row it resembles, so none moves with it:
  - *An exit run past its retry budget can outrun the deadline by one round when the destination
    comes back near it* is a fourth shape of #26 by its own text, a round predicted from a refused
    connect, which #26's three shapes (a grown batch, a slowing sink, a fast failure's retry) do
    not include; its closer offers recording it beside #26, which is a choice for Andrew.
  - *A sink change published with no frame and interrupted before it bound its operation stays
    published*, *A `KeyboardInterrupt` from an audit hook on the change's second frame read drops a
    stop deferred to that change*, *A finalizer that logs while its thread holds the worker queue's
    mutex can deadlock a `shutdown()`* and *An interrupt in `_close_owed`'s take section after its
    takes loses every sink it took* are of the interrupt family FR-002 records, each at a site
    FR-002's rows do not name.
  - *SPEC-098's paths for a sink re-installed while its own close is in flight are no longer
    reachable through `configure()`* bears on #32 and concerns SPEC-098's tests, not #32's close.
  - *A child forked from inside a round on the drain thread retries, idly, until the parent's
    deadline…*, *A forked child accepts a sink its parent closed…* and *A caller's direct `close()`
    in a forked child of a guarded sink with no pid comparison* are of the fork family, at
    mechanisms FR-003's rows do not name.
  - *`tests/test_multi_engine_children.py::test_a_natssink_child_delivers_a_young_stalls_batch_whole[exit]`
    is flaky under load…* was reproduced in a container, so it is not a local-only sighting.
  - *`tests/test_ownership_record.py::test_a_fresh_sink_on_a_dead_entrys_id_is_recorded_and_closed_by_its_owner`
    survives every library mutant…* shares the `dead_entry_and_lander` fixture with #76's new
    sighting, but is about mutant survival, not a failure.
- **The history tiers** are not edited: `docs/spec-delivery/`, `docs/specs/` other than this spec,
  `docs/audits/` (the triage page too, except its §3 row R, which FR-001 marks landed, as
  SPEC-120 marked row E), `docs/release-notes/`, and the text of §12's
  *Resolved* entries other than the moved items' own.
- **`FILED_NIGHTS` values** in `tests/soak_known.py` stay as they are: they are history, and no
  gate ties a value to an open lead (`46248424269-1` already names a struck lead).
- **`pyproject.toml`'s `addopts` comment** on the heap-placement miss is not edited; the run id goes
  into §12's #76, where a reader of open items looks.
- **The README** is not edited: no moved item is named there as open, and #80's paragraph stays by
  ruling Q15.
- **Building any RECORD row's closer**, including #69's test tying a filing to a lead, #67's
  commit pattern, #68's held batches, #82's ids and #71's measurement.

---

## Functional Requirements

### FR-001: An item recorded rather than built leaves §12 the way a closed item does

#### Description:

No spec has yet moved an item to §13; closures have a settled shape (census §0), and this spec
copies it so that every gate that reads §12 already understands the result:

- **Under `### Open`** the bullet becomes one struck line:
  `- ~~**<lead>**~~ → **recorded by SPEC-121** in §13, *<§13 lead>*; struck and moved under *Resolved*.`
  For a decision file, "in `docs/decisions/<area>/<file>`"; for #74, "in
  `docs/process/operational-traps.md`"; for #51, `→ **closed by SPEC-121** as already ruled, in
  `docs/decisions/sink-delivery/a-resend-after-a-send-that-may-have-landed-is-counted-and-its-key-is-the-events-log-id.md``.
- **Under `### Resolved`** the item's full text is kept, its lead struck, followed by a paragraph
  `→ **recorded by SPEC-121** (<build date>) …` naming its destination and, for a §13 record, the
  invariant exception FR-002 to FR-005 added.
- **In §13** the entry states the limit, its consequence and what a caller does, and points at the
  *Resolved* entry for the measurements rather than repeating them, so §13's own rule ("its
  reasoning is *not* repeated here") and the working-rules decision *An open item is closed by being
  fixed, settled, or recorded as a constraint — never deleted* both stay true unchanged.

§12's intro gains one sentence saying an item recorded rather than built leaves the same way, with
its destination named in the struck line.

**Re-pointing.** Every live-tier site that names a moved item as open or as a §12 item is re-pointed
at its destination. The live tier is every tracked file except `docs/spec-delivery/`, `docs/specs/`
(this spec excepted), `docs/audits/`, `docs/release-notes/` and §12's *Resolved* text other than the
moved items' own. The sites known at `68129652` are listed in each FR; the sweep below finds the
rest. Two citations of the dated-measurement rule (`docs/process/completion-ritual.md` and
`scripts/docs-lint.sh`, "the `architecture.md` §12 entry added by `dcb07c3`") cite a past entry as
history of the rule and stay.

**The sweep** is the census §7 script B, re-run at the build head: for each moved row, its full lead
and one to three fragments of it, matched case-insensitively over each file's text with whitespace
collapsed and backticks and asterisks removed, so a phrase split across a 100-character wrap is
still found (a line-based `grep` cannot see one). A hit outside the row's own struck line, its
*Resolved* entry and its destination is a site to re-point. A second pass, `git grep -n -E '§ ?12'`
over the live tier, is read by hand for any pointer the fragments miss. The script and its output
go in the delivery doc.

**No behaviour changes**, proved two ways: every changed module under `src/` parses to the same
AST as at `origin/main` once docstrings are removed, and the test names collected by the runner
differ only where FR-008 says.

**The arc closes.** `docs/specs/ARCS.md`'s *The 2026-11-30 section 12 triage* section gains a
sentence that the arc closed at its ten specs, SPEC-112 to SPEC-121, with no per-spec row. The
triage page's §3 row R is marked landed as SPEC-120 marked row E: "Landed as SPEC-121", that every
RECORD and FOLD row is under §12 *Resolved*, and what stays open: #76, the soak half of the timing
item (FR-008) and the item on a `sink_factory` that returns a sink the library is closing (FR-004).
The page's §1 table is left as it stands.

#### Acceptance Criteria:

- [ ] Each of the forty moved rows appears under `### Open` only as one struck line naming
      SPEC-121 and its destination, and under `### Resolved` with its full text, its lead struck,
      and a closing paragraph naming the destination.
- [ ] §12's intro carries the sentence on recorded items; the working-rules decision *An open item
      is closed by being fixed, settled, or recorded as a constraint — never deleted* is unchanged.
- [ ] No §13 entry this spec adds carries a "Closed by" line or a measurement table; each points at
      its *Resolved* entry.
- [ ] The sweep, re-run at the build head, reports no live-tier hit for any moved row outside its
      struck line, its *Resolved* entry and its destination; the delivery doc carries the script,
      its output and each `§12` pointer read by hand with its verdict.
- [ ] For every file under `src/` the diff changes, a script stripping docstrings from both
      `origin/main`'s and the head's source reports equal `ast.dump` output; and
      `poetry run python scripts/docstring-lint.py` passes.
- [ ] `poetry run pytest --collect-only -q` on `origin/main` and on the head differ only by the
      removal of `tests/test_soak_future_edits.py::test_splitting_the_timing_item_keeps_the_row_open`
      and by additions in `tests/test_model_oracles.py`, `tests/test_conformance_gate.py`,
      `tests/test_soak_future_edits.py` and `tests/test_soak_known.py`, each listed in the delivery
      doc.
- [ ] `docs/specs/ARCS.md`'s triage section says the arc closed at SPEC-112 to SPEC-121 and adds no
      per-spec row.
- [ ] The triage page's §3 row R reads "Landed as SPEC-121", in row E's style, and names what stays
      open: #76, the soak half of the timing item, and the item on a `sink_factory` that returns a
      sink the library is closing; its §1 table and every other line of the page are unchanged.
- [ ] Serves no invariant: it is register, prose and hygiene, judged by the completion ritual's
      rules; the records it governs are FR-002 to FR-008's.

### FR-002: An exception raised into library code is a recorded limit

#### Description:

Eight rows share one cause: an exception raised from a signal handler, a finalizer or an audit hook
lands inside a library section that no Python statement order can make safe. Each item's own closer
says so (#45: "a CPython fix for the class, or … stating it in §13"; #44: "nothing a Python statement
order offers"), and the ruling is to record them.

| Row | Destination | Invariant sentence amended |
|---|---|---|
| #45, with #44 | §13 *An exception raised into library code from a signal handler, a finalizer or an audit hook can leave a library lock held or a close never made*, case 1 | invariant 3 *Recorded exceptions* (a lock left owned: a later call waits its budget or for good); invariant 5 *Recorded exceptions* (#44's holder left set: a displaced sink is left open for the exit, not closed by `shutdown()`) |
| #40 | the same entry, case 2 | invariant 3 |
| #41 | the same entry, case 3 | invariant 3 |
| #42 | the same entry, case 4 | invariant 3 |
| #43 | the same entry, case 5 | invariant 5 (a displaced sink given events is never closed) |
| #63 | the same entry, case 6 | invariant 5 (a member neither owed nor closed; a later exit waits out its grace) |
| #24 | §13 *A `BaseException` raised while a span closes leaves that span current in the caller's context* | invariant 9: a *Recorded exceptions* line, the first it has (its observable's "starts a fresh trace with the prior baggage" is false in that context) |

The entry's one remedy: where the exception ends the process, as an unhandled Ctrl-C does, nothing
is lost that the exit would not lose; a program that catches it and carries on installs a handler
that records the signal and returns, and acts on it outside the library's calls. #24's remedy: after
catching such an exception, run later work in a fresh context, since the span is not popped.

**Invariant 1 owes nothing:** its observable is about exceptions reaching the caller, and a
deadlock raises none, though #40, #41, #42 and #45 cite it. #44's text supports invariant 5, not
invariant 3 (the census corrects the triage), and both are recorded.

Sites to re-point: §13 *The open-span sweep accepts three residuals* is the interrupt family's
neighbour and is not edited; `tests/test_change_interrupts.py` (*The excused rows*: #43, #44, #45)
and `tests/test_lock_oracle.py` (`EVENT_REASON` and the `ConsoleWriter` and `_build_lock` rows,
which say "SPEC-097's report") name no §12 item and gain the §13 entry beside their reason;
`src/log_foundry/decorator.py:1297-1298` ("out of scope (`architecture.md` §12)") points at #24's
§13 entry; `src/log_foundry/_lifecycle.py`'s `_close_owed` docstring keeps its text, which #63 says
is wrong ("contains no call"), and gains the §13 entry's case 6 beside it.

#### Acceptance Criteria:

- [ ] §13 carries the interrupt entry with six numbered cases, one per row above (#44 inside case 1),
      each naming its consequence, and the remedy above; and #24's entry with its remedy.
- [ ] Invariant 3's *Recorded exceptions* names cases 1 to 4 and points at the entry; invariant 5's
      names #43, #44's holder and #63; invariant 9 gains *Recorded exceptions* naming #24; each
      points at its §13 entry by lead.
- [ ] Invariant 1's text is unchanged, and the delivery doc states why.
- [ ] The decorator and `_close_owed` docstrings and the two test files' reasons name their §13
      entry, and no site names one of these rows as a §12 item.
- [ ] Serves invariants 3, 5 and 9: each records where its observable does not hold.

### FR-003: Forks the design does not repair are recorded

#### Description:

| Row | Destination | Invariant sentence amended |
|---|---|---|
| #5 | §13 *A forked child's `NATSSink` refuses every call; a child that needs NATS builds its own sink with `sink_factory=`* | invariant 12's existing exception (`architecture.md` §12 names what would close it) re-pointed at the §13 entry |
| #6 | §13 *On macOS a forked child dies of `SIGSEGV`…*, gaining a paragraph: a child's `SQLiteSink` refuses; on Linux a child builds its own with `sink_factory=`; on macOS a child uses no SQLite | invariant 12's existing exception re-pointed; the "(§12)" pointers inside §13's *A forked child releases only a transport it acquired…*, *A sink shared across a fork is shared…* and the macOS entry re-pointed |
| #33 | §13 *A child forked while another parent thread is inside a sink's first stop-signal setter can run that setter in its fork repair*, both windows the item names | invariant 12 (never hangs on a parent's lock) |
| #48 | §13 *A child forked during a sink change can send its spans and its orphan logs to different sinks* | invariant 12 (a child's two events land in one sink) and invariant 6 (a recorded difference: in such a child the worker path reaches the old sink and the orphan path the new) |
| #49 | §13 *A fork from inside a sink's `close()` during a `shutdown()` that found no worker leaves the child unable to stop* | invariant 5 (the child's later `shutdown()` returns `RUNNING`, its span undelivered and nothing closed) |
| #50 | §13 *A child forked while another parent thread is writing to `sys.stderr` hangs on its first diagnostic* | invariant 12 (never hangs on a parent's lock: the stream's) |

Remedies: #5 and #6 as in their leads. #33: do not fork while another thread may be making a newly
installed sink's first delivery. #48: do not fork while another thread's `configure()` is changing
the sink. #49: do not fork from inside a sink's `close()`. #50: fork from a parent no other thread
of which writes to `sys.stderr`, or use the `spawn` start method. `sink_factory=` is not named as a
remedy for #33 or #48: the triage offered it, but no measurement shows it avoids either shape, and
a §13 remedy must work.

§13's *A child forked inside a stop-signal setter keeps the event it was offered* ends its
superseded note with "A different parent thread inside a first setter at the fork is a §12 item";
that sentence is re-pointed at #33's entry. #48's §13 lead is worded apart from its §12 lead so
that FR-008's departure phrase occurs only in §13.

Sites to re-point: `docs/invariants.md` invariant 12's two "§12 names what would close it";
`docs/decisions/sink-lifecycle/a-sink-holds-one-stop-signal-of-its-own-handed-once-per-installation-set-by-every-stop-and-cleared-by-a-configure-that-installs-it-with-no-stop-running.md`
("**What is left** (`architecture.md` §12)", for #33 and #32);
`docs/decisions/sink-lifecycle/a-child-forked-inside-a-stop-signal-setter-keeps-its-mark-and-the-event-it-was-offered-and-its-shutdown-sets-that-event.md`
("not covered (`architecture.md` §12)").

#### Acceptance Criteria:

- [ ] §13 carries the five new entries above and the macOS entry's new paragraph, each stating its
      remedy; #48's §13 lead appears nowhere in §12.
- [ ] Invariant 12's *Recorded exceptions* points #5 and #6 at §13 and gains #33, #48 and #50;
      invariant 6 records #48's difference; invariant 5's *Recorded exceptions* gains #49; each
      names its §13 entry by lead.
- [ ] The §13 setter entry and the two decision files name #33's (and #32's) §13 entries, not §12,
      and each decision carries a History entry dated the build day naming SPEC-121.
- [ ] No §13 entry this FR adds names `sink_factory=` as a remedy for #33 or #48.
- [ ] Serves invariants 5, 6 and 12: each records where its observable does not hold.

### FR-004: Closes and waits the design accepts are recorded

#### Description:

| Row | Destination | Invariant |
|---|---|---|
| #18 | §13 *A `flush()` made while its thread holds the event ledger's registration lock waits on a drain that waits on that lock, when the sink logs through the library* | none owed: `flush(2)` returns timed out at its bound, `flush(None)` has no bound by contract, and an expired `shutdown()` after it is invariant 5's existing exception |
| #26 | §13 *The exit drain predicts an attempt from the longest it has seen, so a longer one can outrun the `shutdown()` deadline and leave the sink open* | invariant 3's *Guarded* qualifier on `tests/test_worker_exit_budget.py` re-pointed at the §13 entry; no new exception (the observable's "plus the sink's one in-flight call" and invariant 5's expired-`shutdown()` exception cover it) |
| #32 | §13 *A sink a `sink_factory` returns while the library is still closing it has that close's stop signal cleared, so the close waits out its backoff* | invariant 3's lead sentence on the clear ("cleared by a `configure()` … so a shutdown cuts it short", and the build's clear, SPEC-117) gains the exception |
| #47 | §13 *A `shutdown()` made on a library thread during a sink change can run with no time to drain or close* | none owed: the stop returns within any bound and does the work a `shutdown(timeout=0)` does |
| #62 | §13 *The bounded ownership record leaves nine residuals*, residual 1 extended to `_CloseRegistry._written` and `_after` and a displaced caller's wrapper pinned in `_after` | none owed: invariant 5 already says such a sink "is held for life" |
| #80 | §13 *A sink configured and written from an `atexit` handler that runs after the library's exit drain is never closed* | invariant 5 (a sink that received an event is not closed), by ruling Q15 |

Remedies: #18, never call `flush()` from `__del__` or a garbage-collector callback, and where one
must, give it a timeout, so the lock is released when it returns; #26, nothing a caller does
guarantees it, every event is still counted and announced, and a caller who needs the close inside
the deadline gives `shutdown()` room for the sink's slowest attempt; #32, have a `sink_factory`
build a new sink rather than return one the library is closing; #47, call `shutdown()` from the
application's own thread, not from a sink's or a factory's code during a `configure()`; #62, give a
sink class used with the library a `__weakref__` slot if it declares `__slots__`; #80, close a sink
you configure in such a handler yourself, as the README's paragraph already says.

**#32's measurement** (Python 3.13.1 at `68129652`, 84 runs, the probes `spec-121-item32-*.py` kept
outside the repository in the shared side-session notes folder): the route the item names,
`configure(sink=S)` while S's close is in flight on a closer thread after an expired `shutdown()`,
is refused since SPEC-112 FR-001, as is the same sink behind a caller's wrapper (40 of 40 refused);
through `configure(sink_factory=f)` with `f` returning S, `reinstall_built_signals`
(`src/log_foundry/_lifecycle.py`) clears S's event, and S's close waits its whole 3.0 s backoff
(23 of 23 runs, at swap budgets of 0.4 s and 5.0 s), where the control's close returned at once.
The cost is a close that waits out its own bounded backoff; nothing is lost. The *Resolved* entry
carries this measurement.

**The new open item** the measurement found, filed under `### Open` with that evidence: *A
`sink_factory` that returns a sink the library is closing has it accepted as the live sink*
(SPEC-121's measurement; invariant 5). SPEC-112's refusal of a released sink covers `sink=` and a
sink beneath a wrapper, not the factory's build. Its closer: the factory's build refusing such a
sink as `configure(sink=…)` does, with what the build then does decided by the spec that takes it.

Sites to re-point for #26: `src/log_foundry/worker.py` (five docstrings, each naming "The exit drain
sizes a batch from a rate it measured earlier…" as `architecture.md` §12), `src/log_foundry/sinks/nats.py`'s
module docstring, `docs/invariants.md` invariant 3's *Guarded* clause,
`docs/decisions/pipeline/a-backlog-drains-in-larger-batches-and-capacity-is-not-a-setting.md` and
`docs/decisions/sink-lifecycle/the-exit-drain-declines-only-a-retry-predicted-to-end-past-the-shutdown-deadline.md`
(its "(`docs/architecture.md` §12, …)" and "§12, beside *The exit drain sizes…*"; a citation of a
measurement now under *Resolved* says so). For #32 and #33, the stop-signal decision FR-003 names.

#### Acceptance Criteria:

- [ ] §13 carries the five new entries above and residual 1's extension, each stating its remedy;
      the README is unchanged.
- [ ] Invariant 3 records #32's exception beside the clear it qualifies, and its *Guarded* clause
      names #26's §13 entry; invariant 5's *Recorded exceptions* gains #80; each names its §13
      entry by lead.
- [ ] The spec's verdicts for #18, #47 and #62 (no exception owed) are in the delivery doc, and the
      invariants page gains no sentence for them.
- [ ] §12 *Open* carries the new item above, its lead bold, its evidence naming the probes and
      their counts, and a **Closed by** sentence.
- [ ] The five `worker.py` docstrings, `nats.py`'s and the two decision files name #26's §13 entry
      and not §12, and each decision carries a History entry dated the build day naming SPEC-121.
- [ ] Serves invariants 3 and 5: each records where its observable does not hold, or why it still
      does.

### FR-005: Driver and sink bounds are recorded as limits and decisions

#### Description:

| Row | Destination | Invariant |
|---|---|---|
| #7 | §13 *A `NATSSink` cannot see a driver reader that died while the client reads CONNECTED* | invariant 7 *Recorded exceptions*: `flush()` can return truthy over a failing destination with no round trip |
| #8 | §13 *A `NATSSink` whose driver has spent its reconnect budget refuses every call until the process restarts* | none owed: the refusal is counted and announced |
| #10 | new `docs/decisions/sink-delivery/a-failing-rotation-is-retried-once-per-event-trading-io-for-the-rotation-the-caller-asked-for.md` | none owed: nothing is lost or duplicated |
| #11, #12, #13 | new `docs/decisions/sink-lifecycle/a-driver-wait-with-no-bound-gets-a-library-default-and-a-finite-driver-default-is-exposed-not-overridden.md` | none owed |
| #74 | `docs/process/operational-traps.md`'s *A service that has bound its port has not necessarily begun serving* gains RabbitMQ: a bare connect that a broker not yet serving answers, `ConnectionResetError` from every test, and waiting on `rabbitmq-diagnostics check_port_connectivity` | none owed |

Remedies: #7, nothing a caller does avoids it until nats-py exposes its reader's liveness as public
API; #8, size `max_reconnect_attempts` to the longest outage the process must ride out.

The bounds decision carries SPEC-049 FR-005's rule and each driver's case: `MongoDBSink`'s
`socketTimeoutMS` default of 30 s and its precedence; `RabbitMQSink`'s `blocked_connection_timeout`
of 30 s, recorded from pika 1.4.4's documented default and not run against a broker; and
`ClickHouseSink`'s exposed 300 s `send_receive_timeout`. Each item's closer (a deployment
measurement, a broker run under a memory alarm, a library default) becomes the decision's stated
trigger for revisiting it. The rotation decision carries #10's measurement (598 attempts over 600
events) and its rejected closer (deferring the next attempt until the file grows by another
`max_bytes`, which trades away a rotation the caller asked for).

Sites to re-point: `src/log_foundry/sinks/file.py:1633-1636` ("recorded in `architecture.md` §12")
at the rotation decision; `tests/test_sinks_rabbitmq.py:529-534` ("architecture.md §12 records it
as such") at the bounds decision;
`docs/decisions/sink-lifecycle/a-drivers-liveness-flag-is-not-evidence-a-sink-that-cannot-see-the-wire-asks-the-server-and-never-cancels-a-wait-the-server-may-still-answer.md`
("arch §12, §13") at §13.

#### Acceptance Criteria:

- [ ] §13 carries #7's and #8's entries with their remedies, and invariant 7's *Recorded exceptions*
      names #7's by lead.
- [ ] The two new decision files exist with `type: Decision`, a one-line fence, an entry and a
      `## History` whose one entry, dated the build day, names SPEC-121 and the rows it records;
      `sh scripts/gen-index.sh` lists them.
- [ ] The operational trap names RabbitMQ, the symptom and the readiness command.
- [ ] `file.py`'s docstring, the RabbitMQ test's docstring and the liveness decision name their new
      destination and not §12.
- [ ] Serves invariant 7: #7 records where its observable does not hold; the other rows break none.

### FR-006: The code keeps its shape, by decision

#### Description:

| Row | Destination |
|---|---|
| #3 | `docs/decisions/pipeline/a-worker-guard-asks-one-of-three-questions-and-the-set-is-enforced-rather-than-remembered.md`: a dated History entry and an entry sentence that the predicate roster is kept, on SPEC-054's catch, and its cost is no longer an open question |
| #4 | new `docs/decisions/pipeline/worker-py-and-lifecycle-py-stay-unsplit-until-a-spec-needs-the-split.md`, carrying the item's reasoning and its rule that no line count is written down |
| #35 | new `docs/decisions/sink-lifecycle/the-swaps-two-keep-comprehensions-read-the-live-owed-record-until-a-call-enters-them.md`: a snapshot is read there only if a change puts a call inside either comprehension |
| #36 | new `docs/decisions/sink-lifecycle/the-command-paths-deletion-half-waits-for-a-spec-that-needs-it.md`, naming the five mechanisms and the `grep -l` the item gives for the decisions a deletion would revise |
| #54 | `docs/decisions/working-rules/the-model-gates-its-close-count-only-where-one-caller-makes-it-exact-and-soaks-it-under-concurrency-on-request.md`: a dated History entry and an entry paragraph that the generative test keeps a passive sink by decision, and that sinks which wait on their stop signal, call back and fork are SPEC-085's cell table's (`tests/test_model_cells.py`), with signal handlers SPEC-097's (`tests/test_signal_handler_calls.py`) |

#35 and #36 name invariant 5, and neither makes its observable false: #35's comprehensions call
nothing a handler can land in, and #36's mechanisms still run. #35 and #36 go to the
sink-lifecycle area as the triage placed them, beside *A stop never takes
while the current signal is the unset event of a worker built since its entry*, which already
carries the deletion half's pointer.

Sites to re-point: that decision's "(`architecture.md` §12, *The command path's deletion half*)";
`src/log_foundry/_lifecycle.py:8288-8289` (the same); #44's own pointer to #36 moves with #44.

#### Acceptance Criteria:

- [ ] The three new decision files exist with a fence, an entry and a `## History` entry dated the
      build day naming SPEC-121; the two revised decisions carry a History entry of that date naming
      SPEC-121 and the row.
- [ ] The stop decision and the `_lifecycle.py` docstring name #36's decision file and not §12.
- [ ] Serves no invariant: these rows record the code's shape and make no observable on the
      invariants page false, as the Description's reading of #35 and #36 says.

### FR-007: Working rules for tests and the soak's record; #76 stays open

#### Description:

| Row | Destination |
|---|---|
| #68, #79, and the rule #76 stays open under | new `docs/decisions/working-rules/a-test-failure-seen-only-locally-or-only-when-forced-is-recorded-and-one-seen-on-ci-stays-open-until-fixed.md` |
| #67 | new `docs/decisions/working-rules/the-soaks-ceiling-check-reads-any-hex-run-as-a-commit-and-its-reviewer-checks-that-it-is-one.md` |
| #69 | new `docs/decisions/working-rules/a-filed-night-is-history-and-no-test-ties-its-value-to-a-section-12-lead.md`, which also says a filing stays when its item closes, since removing it re-blocks the night inside the queue's 30-run window |
| #71 | new `docs/decisions/working-rules/what-github-reports-for-a-night-its-job-timeout-kills-stays-unmeasured-until-a-night-ends-that-way.md` |
| #82 | new `docs/decisions/working-rules/a-roster-tests-id-may-carry-a-source-line-number-and-a-name-diff-reads-its-renames-by-hand.md` |

**The flake rule**: a test failure seen only on a developer's machine, or only when forced, is
recorded with its load and not fixed; once CI shows it, its item opens, or stays open, until a change
to the test or the library fixes it. #68's seventeen tests (a falsy `flush()` over an unheld drain,
1 in 6,000 unforced in a container) and #79's sanitize timing (two local sightings) are recorded
under it. Each decision names the rejected closer from its item.

**#76 stays open**, edited three ways:

- its lead is corrected, since no gate reads it (`git grep` over `tests/` and `scripts/` at
  `68129652` finds no copy): *Five tests failed under a loaded parallel run and were not
  reproduced, two of them `NATSSink`'s* becomes *Nine tests have each failed under a loaded run,
  three of them on CI, and seven are still unfixed* (the nine are the two `NATSSink` tests, the
  `test_reentrant_flush` and `test_lock_reentry` tests, now answered, the socket ack and socket
  close-corpus tests, `test_a_runaway_container_trips_the_ceiling_and_refuses_everything`,
  `test_the_sequential_driver_holds_the_state_table[seed3]` and the heap test below);
- it gains the sighting: CI run 46746564511, `test (py3.12)` at `-n 4`, failed
  `tests/test_fork_heap_marking.py::test_a_tripped_childs_heap_write_replaces_a_dead_entry` once
  with "no object landed on the dead entry's id within 10,000 builds", an allocator-placement miss
  in the `dead_entry_and_lander` fixture's setup, which `pyproject.toml`'s `addopts` comment
  records without the run id;
- it says it stays open under the flake rule, naming the decision file, and its pointer
  "(*Two timing tests fail…*, above)" is re-pointed at #66's §13 entry (FR-008).

Sites to re-point: `scripts/model-soak-report.py:62-65` ("`docs/architecture.md` §12 carries that",
#71) at #71's decision.

#### Acceptance Criteria:

- [ ] The five new decision files exist with a fence, an entry naming each row's rejected closer,
      and a `## History` entry dated the build day naming SPEC-121.
- [ ] #76 is open under its corrected lead, carries the run 46746564511 sighting with the test, the
      message and the fixture, and names the flake decision as why it stays open.
- [ ] `git grep -n 46746564511 -- docs/architecture.md` finds the sighting.
- [ ] `scripts/model-soak-report.py` names #71's decision and not §12.
- [ ] Serves no invariant: test and process hygiene, judged by its own rules.

### FR-008: The registers that tie a test to §12 move with their items

#### Description:

Three registers tie a test to a §12 lead, and each would turn the suite red the moment its item
left `### Open` (census §2): `tests/model_pins.py` (#48), `tests/conformance_pins.py` (#51) and
`tests/soak_known.py` (#66).

**#48: the model register gains a departure form** (Andrew, "Add a departure form (Recommended)", 2026-12-01).
`Departure` (Data Model) names cells, their exact verdict and a record, a file and a phrase quoted
from it verbatim, as the conformance register's departure does. `fork-mid-swap` leaves `PINS` and
becomes a departure at `ChildBroken:two-sinks`, its record `docs/architecture.md` and FR-003's #48
§13 lead. Its cell stays a strict expected failure at that exact verdict:
`xfail(strict=True, raises=PinnedVerdict)`, and `judge` raises `PinnedVerdict` only at that verdict,
so a cell that is fixed or whose verdict changes fails the suite. What a departure withholds is
computed as a pin's is, from the register at the time of the call. `PINS` becomes empty and the
mechanism stays. The register's checks move into one pure function over the register, the table
and a mapping of file texts, as `conformance_pins.register_faults` is, so a fixture corpus can
exercise every check without the repository: each pin's item is an open §12 lead; each pinned or
departing cell is in the table and in one entry only; each departure's record file is read and its
phrase is in it once whitespace is collapsed; no entry expects a crash. Every check is
mutation-tested: broken once, its fixture turns red, reverted (CLAUDE.md's gate rule), and the
delivery doc lists each mutant and the fixture that killed it.

The working-rules decision *A red adversarial cell is pinned to its open item at its exact verdict,
and a pin moves only after the owner hears why* is revised in place: a red cell the design accepts,
recorded in §13, is held as a departure at its exact verdict with its record quoted; turning a pin
into a departure is a pin move and needs the owner's hearing. Its History gains an entry dated
2026-12-01 citing "Add a departure form (Recommended)", Andrew, 2026-12-01.

**#51: its conformance pin becomes a departure.** `reply-counted-lost`'s two rows
(`PostgresSink[borrowed]-reply-lost`, `RabbitMQSink[borrowed]-taken-then-raised`) move from `PINS`
to `DEPARTURES` at the same verdict, `lost-but-held`, the record
`docs/decisions/sink-delivery/a-resend-after-a-send-that-may-have-landed-is-counted-and-its-key-is-the-events-log-id.md`
and the phrase `Lost, flush falsy (Recommended)`. That decision's "**What stays open.** … §12
holds it" paragraph becomes a statement that the behaviour is settled and held as that departure,
keeping the ruling's words, with a History entry dated the build day. The conformance gate's
`test_every_pinned_row_and_only_those_carry_the_strict_mark` and
`test_the_register_holds_the_totals_of_fr_004` read the new totals (0 pins, 15 departures over 39
rows, 236 that must pass), and the strict-mark check gains a planted pin so it still has a row to
check.

**#66: the split SPEC-109 FR-002 designed.** The timing item's gating half goes to §13 as *The
gating model items hold invariant 3's 1.0 s bound strictly, so a loaded CI runner can fail them*
(no caller of the library is affected; a maintainer re-runs the failed job). Its soak half is filed
under `### Open` as *The nightly soak's own load can starve a call past invariant 3's bound, a
little in a soak item and outright in a wiring item*, carrying SPEC-109's ceiling, the
`starved-instant-call` row and the filing rule for a night that fails a wiring item on load, with
a closer: a soak that does not starve its own calls, measured over a week of nights. The
`starved-instant-call` row's `item` moves to that lead, its name, kind and ceiling unchanged.
`tests/test_soak_future_edits.py::test_splitting_the_timing_item_keeps_the_row_open`, which
rehearsed this edit on a copy and fails by design once the item is closed ("remove this test with
it"), is retired with `split_edit`, `TIMING_LEAD`, `SPLIT_TEST`, `SOAK_HALF_LEAD`, `_timing_open`
and `_closed_costs`, because the edit has now been made on the real tree; the module docstring
says so, as it already does for the orphan late-write rehearsal SPEC-116 retired. The remaining
scenarios' expectations drop `_closed_costs`, which is empty once the item is closed.

Sites to re-point: `docs/invariants.md`'s model carve-outs (invariant 2 *Guarded*, invariant 3
*Guarded*, invariant 5 *Guarded*: "except in the cells pinned to `architecture.md` §12 open items
and the cells those pins withhold") gain "or held as departures"; invariant 12 *Guarded*'s "except
in the cell pinned to an `architecture.md` §12 open item" names the departure and its §13 record.
The two conformance carve-outs ("except the rows pinned to §12 open items and the permitted
departures") already name departures and stay. `tests/model_pins.py`'s module and `Pin` docstrings
and `tests/conformance_pins.py`'s `PINS` docstring describe the change; `tests/test_worker.py:2333-2338`
names #66's §13 entry; §12 *Resolved*'s SPEC-095 entry is history and stays.

#### Acceptance Criteria:

- [ ] `model_pins.PINS` is empty and `model_pins.DEPARTURES` holds `fork-mid-swap` at
      `frozenset({"ChildBroken:two-sinks"})` with FR-003's #48 lead as its phrase; its cell's
      parameter carries one `xfail(strict=True, raises=PinnedVerdict)`.
- [ ] A fixture departure judged at an empty verdict (the cell fixed) and at a different verdict
      each raises `AssertionError`, not `PinnedVerdict`, with text naming the departure; at its
      exact verdict it raises `PinnedVerdict`.
- [ ] The register's fault function returns, for fixtures, one line naming the problem for each
      of: a departure cell outside the table, a cell under a pin and a departure, a record file not
      read, a phrase absent from its file, a crash verdict, and a pin whose item is not an open
      lead; and returns nothing for a well-formed fixture register and for the live register.
- [ ] With `PINS` and `DEPARTURES` both emptied every cell is scheduled, and a planted departure on
      a one-operation cell withholds what a pin there would.
- [ ] Each check above, broken once, turns its fixture red and is reverted; the delivery doc lists
      every mutant and its killing test.
- [ ] The pin decision's fence and entry describe departures, and its History's newest entry, dated
      2026-12-01, cites "Add a departure form (Recommended)", Andrew, 2026-12-01.
- [ ] `conformance_pins.PINS` is empty, `reply-counted-lost` is a departure at `("lost-but-held",)`
      whose phrase `Lost, flush falsy (Recommended)` is in its record file, and
      `test_the_register_is_sound_over_the_repository` passes; the resend decision states the ruling
      as settled with a History entry dated the build day.
- [ ] The strict-mark check of the conformance gate fails when the plant's mark is removed, and the
      totals test asserts 0 pins, 15 departures, 39 departure rows and 236 rows that must pass.
- [ ] `STARVED_INSTANT_CALL.item` is the soak half's lead, open in §12;
      `test_every_known_shape_names_an_open_item` and `test_the_overrun_row_is_live` pass; the
      row's ceiling in `tests/soak_ceilings.py` is unchanged; `EPSILON` is 1.0 s.
- [ ] `test_splitting_the_timing_item_keeps_the_row_open` and its helpers are gone, the module
      docstring records the retirement, and the module's remaining tests pass.
- [ ] The model carve-outs of invariants 2, 3, 5 and 12 name departures, and `tests/test_worker.py`
      names #66's §13 entry.
- [ ] Serves invariants 3, 6 and 12: the registers keep a red cell, row or overrun held at its exact
      verdict, so a change to invariant 3's bound, a twin difference or a child's sinks still fails
      the suite.

---

## Data Model

```python
# tests/model_pins.py (FR-008); standard library only, still copied for a run at an older commit
@dataclass(frozen=True)
class Departure:
    """Cells red at one verdict the design accepts, and the record that accepts it."""
    name: str
    cells: tuple[Cell, ...]
    verdict: Verdict
    record: tuple[str, str]          # (repository-relative path, phrase quoted verbatim)
    sibling: str | None = None

PINS: tuple[Pin, ...] = ()
DEPARTURES: tuple[Departure, ...] = (
    Departure(
        "fork-mid-swap",
        (_cell("forker", "swap-emit", "worker", "fork"),),
        frozenset({"ChildBroken:two-sinks"}),
        ("docs/architecture.md",
         "A child forked during a sink change can send its spans and its orphan logs to "
         "different sinks"),
    ),
)

def entry_of(cell: Cell) -> Pin | Departure | None: ...
def withheld(cell: Cell) -> bool: ...            # reads PINS and DEPARTURES at call time
def judge(entry: Pin | Departure | None, verdict: Verdict, text: str) -> None: ...

# tests/test_model_oracles.py (FR-008)
def register_faults(
    pins: Iterable[Pin], departures: Iterable[Departure],
    table: Iterable[Cell], texts: Mapping[str, str],
) -> list[str]: ...                              # one line per problem; [] when sound

# tests/soak_known.py (FR-008)
STARVED_INSTANT_CALL = Known(
    "starved-instant-call",
    "The nightly soak's own load can starve a call past invariant 3's bound, a little in a soak "
    "item and outright in a wiring item",
    "overrun",
)
```

## File & Folder Structure

```
docs/
├── architecture.md                  # §12 Open/Resolved, §13 entries (FR-001 to FR-008)
├── invariants.md                    # exceptions and carve-outs (FR-002 to FR-005, FR-008)
├── process/operational-traps.md     # RabbitMQ (FR-005)
├── specs/ARCS.md                    # the arc's close (FR-001)
└── decisions/
    ├── pipeline/worker-py-and-lifecycle-py-stay-unsplit-until-a-spec-needs-the-split.md
    ├── sink-delivery/a-failing-rotation-is-retried-once-per-event-trading-io-for-the-rotation-the-caller-asked-for.md
    ├── sink-lifecycle/a-driver-wait-with-no-bound-gets-a-library-default-and-a-finite-driver-default-is-exposed-not-overridden.md
    ├── sink-lifecycle/the-swaps-two-keep-comprehensions-read-the-live-owed-record-until-a-call-enters-them.md
    ├── sink-lifecycle/the-command-paths-deletion-half-waits-for-a-spec-that-needs-it.md
    └── working-rules/                # five new files (FR-007); revised decisions in place
src/log_foundry/                      # docstrings only
tests/
├── model_pins.py, test_model_oracles.py, test_model_cells.py   # the departure form
├── conformance_pins.py, test_conformance_gate.py               # #51's departure
└── soak_known.py, test_soak_future_edits.py                    # the #66 split
```

## Implementation Phases

One PR: the registers must move in the same change as their items, or the suite is red between
them.

### Phase 1: The registers (FR-008)

- The model departure form, its fault function, fixtures and mutation runs; `fork-mid-swap` moved.
- `reply-counted-lost` moved to `DEPARTURES`; the conformance gate's totals and the planted pin.
- The #66 split: the soak half filed, the row's lead moved, the rehearsal retired.

### Phase 2: The records (FR-002 to FR-007)

- §13 entries and their remedies, the invariant exceptions, the new decision files and the revised
  ones, the operational trap, #76's edits and the new #32 item.
- Every row moved under `### Resolved` in the FR-001 shape; §12's intro sentence.

### Phase 3: The sweep and the record of the change (FR-001)

- The sweep, the `§12` pointer read, the AST and collection comparisons, the `ARCS.md` sentence,
  and the completion ritual.

## Revision history

- 2026-12-01, drafted from the triage page, a census of every row at `68129652`
  (`spec-121-census.md` in the shared side-session notes folder), the measurement of #32
  (`spec-121-item32-summary.txt` and its probes there) and the report to Andrew
  (`spec-121-for-andrew.md`). Corrections to the triage carried here: #44's invariant is 5, not 3;
  #32's route through `configure(sink=…)` is refused since SPEC-112, and the shape survives only
  through `sink_factory=`; #76's premise failed on CI, so it stays open; #47 and #18 owe no
  invariant exception (FR-004); `sink_factory=` is not offered as a remedy for #33 or #48, which the
  triage's destination text offered unmeasured.
- 2026-12-01, Andrew's ruling on #48 (about 22:20 EST), "Add a departure form (Recommended)", written as settled in
  FR-008; #51, #66, #32 and #76 were reported to him and needed no ruling.
