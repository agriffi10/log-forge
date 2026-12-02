---
type: Decision
title: "The model gates its close count only where one caller makes it exact, and soaks it under concurrency every night"
description: "the model test gates a sink's close count (no repeat close at one write count, no write after the last close returned) only in its sequential half; under four callers it is a soak run nightly on `main` and on a pull request changing it, and a failed or timed-out scheduled night stops the PR queue until its own filing is on `main`, nothing else stopping or clearing it; the soak excuses a repeat close only for a writer's arm, or a log entering after the first take and writing before the second, between the takes, and a put-back undoes the take it names; a red item of a known shape, a small no-timeout overrun among them, is known while its §12 item is open and under its ceiling; a bad model switch stops the session. (SPEC-086, SPEC-099, SPEC-109, SPEC-110)"
---

`tests/test_invariants_model.py` holds every call it makes to its own timeout plus `EPSILON` in
both halves, and that bound gates everywhere; since SPEC-109 the soak reads a small overrun of a
call given no timeout as a known shape, after the bound has failed its item, and nothing else
about the bound changes. The close count is different. In the sequential half
it is asserted after every step, as `check_repeat`, and after every `shutdown` and exit step, as
`check_late_write`, with a write counted at the first statement of the delivery method the library
calls. The concurrent gating runs assert neither rule. Under `LOG_FOUNDRY_MODEL_SOAK=1` the same
count runs over the concurrent half as `test_soak_the_close_count_under_concurrency`, which reads
the library's own arms and takes through wrappers installed by name and judges by
`check_unowed_repeat`. The five wrapped names are `_CloseRegistry.arm`, `.take` and
`.put_back`, `api._note_orphan_emit` and `_lifecycle._get_worker`.

**Since SPEC-099 the soak runs every night.** `.github/workflows/model-soak.yml` sets the switch
every night on `main` at 09:37 UTC over a window of 5,000 seeds chosen by the run number, when
dispatched, and on a pull request that changes the soak or anything it imports, so the soak gates
that pull request. Its report holds a floor (exactly three soak items a seed, none skipped, every
expected failure carrying the known property and text, the nine wiring items run and passed) and
each known shape's nightly ceiling, because pytest's exit over fewer items, or none, is 0. A
scheduled night whose attempt concluded `failure` or `timed_out` stops the PR queue
(`scripts/pr-queue/PROTOCOL.md`): only a pull request that files that night, changing
`tests/soak_known.py` and `docs/architecture.md` and nothing else, clears it, and a re-run, a later
green night, a dispatch and a time clear nothing. Andrew decided both: the nightly soak on
2026-11-14, and that a red night blocks merging on 2026-11-17.

**Why the sink alone is exact under one caller and not under four.** A second close at one write
count is owed when a writer armed the sink again after the first close's take and its write entered
before that close ran. Invariant 5 records that as correct: "a sink written to after its close is
owed a second close" (SPEC-045). With one caller nothing can arm a sink between a take and its
close. With four it happens: seed 1653 does it in about one run in a hundred, and at the sink it
looks the same as the double close #339 fixed. Only the library's record of who armed the sink
between the two takes tells them apart. A gate that reads a race at its rate goes red on honest
runs, so the concurrent count is a soak and its red items are findings, read against the known
shapes, not a verdict on the change under test.

**What a writer's arm is.** The orphan path arms the sink it is about to write. The worker
build arms the configured sink for the worker to write. Both are writers in invariant 5's sense.
The second diff review forced a worker-build arm between two takes. With only the orphan path
counted, the soak flagged `repeat@2` on 5 of 5 runs, while the orphan twin of that sequence was
silent. An orphan-path arm counts only for the sink its call was made for. A build's sink is
resolved inside it, so a build's arm is attributed by the thread being inside it.

**A log that entered after the first take owes the second close too (SPEC-099).** When something
else, such as a sink change, re-armed the sink after the first take, a log finds the sink already
owed, takes the fast path, arms nothing and writes. So the soak records a `Note` at the orphan
path's entry, before its owed check, and `owed_between` excuses a `Note` on a thread followed by a
`Write` on that same thread between the two takes. **Not any write:** a write whose log passed its
owed check before the first take was the race of §12's orphan-log item, which SPEC-116 closed, and
excusing it would read Shape A, a sink change arming a sink a `shutdown()` had already taken and
closed, as owed. Nothing
else between the takes owes the second close. Every arm and take also records the library function
that made it, read from the caller's frame, so a red night is filed from a record that says who
armed and who took.

**A put-back undoes the take it names (SPEC-110).** When a take's close is never handed to a
closer, the library puts the sink back in its owed record, arming nothing. The soak records that
as a `PutBack` naming, by `id()`, the in-flight entry its take returned, which every `Take`
records as `entry` and the record keeps alive for the test, so one `id()` names one entry.
`pair_takes` removes the take a put-back names, by identity and not by order, so the repeat rule
pairs no close with a take that closed nothing. A put-back naming no pending take, or more than
one, is `unpaired-put-back`, which no known row may explain: a wiring failure of the soak, or a
close the take's owner did not make, such as a caller's wrapper closing its own member, which
uses up the pending take before the library's correct put-back. No night meets the second today,
because the concurrent forms hand the library plain recorders and no caller's wrapper. The
late-write row reads the last take no put-back undid and explains nothing once a put-back follows
it, because the library then still owes the sink a close and the orphan item's sink is owed
nothing. A put-back excuses no repeat close: it returns a sink already owed, so it is neither a
writer's arm nor a log's entry and write.

**A known shape is reported as known (SPEC-099).** `tests/soak_known.py` holds a row per soak shape
that an open item of `docs/architecture.md` §12 records, a sink-kind row with its predicate and an
overrun row with none; a red soak item
whose every finding on every sink has a row ends as a non-strict expected failure naming that item.
A row whose item leaves `### Open` fails the default suite, so the spec that closes an item removes
its row. No row may ever explain Shape A's record, which a regression of the swap item SPEC-097
closed, of SPEC-108's keyed withhold or of SPEC-119's withheld arm produces, so each stays red;
since SPEC-119 closed the item SPEC-108 had narrowed it to (its residual and its cede cost), Shape A
is only a regression. A withheld arm and a settle are events of their own in the record
(`ArmWithheld`, `Settle`), neither an `Arm` nor a `Close`, and a settle undoes its take as a
put-back does. Each row has a nightly ceiling
in `tests/soak_ceilings.py`, outside the clearing files, set so a rate that doubles stays under it
and one that triples passes it; a row a clearing pull request has just filed reads 3 until a
reviewed pull request measures it. That holds because a ceiling is looked up by the row's name
and every name is unique, which `test_every_known_name_is_unique` holds outside the clearing
files (SPEC-109's first diff review: without it, a clearing-file edit could plant an overrun row
under the orphan row's name and carry the overrun under that row's 800). The bound a clearing
pull request still has is 3 for any row it adds. It cannot add a second overrun row, which
`test_known_holds_at_most_one_overrun_row` refuses (SPEC-109's second diff review), so all it
can change about the overrun is the one row's lead.

**A small overrun of a call given no timeout is a known shape too (SPEC-109).** The bound is
the gating `try` block's last assertion, so when it fails a soak item every other gating
assertion has passed. It then raises `_OverBound`, carrying the same message and every
over-bound call, and the soak item reads it as the known shape `starved-instant-call` only
when every over-bound call was given no timeout and returned within `EPSILON +
OVERRUN_LIMIT`, 1.5 s, and the close count is clean or wholly known. That test lives in
`tests/soak_verdict.py`, outside the clearing files, and the row in `tests/soak_known.py`
carries no predicate; its ceiling is 2 items a night. A call with a budget is never excused,
and neither is any other gating assertion. Andrew decided it on 2026-11-27: an isolated
starved call should no longer stop the PR queue, and many still should. The gating job and
the wiring items keep the bound strictly and can still flake under load, by his choice.

**Why a writer's arm, and the earliest take.** A rule that excused any arm between the takes would
excuse #339 itself, whose second close follows a sink change's arm. At `31dda162` that weaker rule
failed 6 to 9 of the 48 default soak items and this one 28 to 30 (SPEC-086 *Evidence*). Each close
is paired with the earliest take not yet discharged. In the library a sink's next take waits for its
close: every take site asks `held` under `_state._lock`, and a taken entry stays in flight until its
close's release discharges it, after the close has entered. So two takes are pending at once only
where a take's entry is discharged with no close, by one of three routes: a put-back, which the soak
now undoes, and which since SPEC-116 the concurrent half makes too, wherever a take's second read of
the marks finds a log outside a span inside the sink it withdrew; a release `releasable` refuses, a
forked child's; and a detached release whose closer thread never starts. An entry never discharged
keeps `held` true for good, so it cannot precede a second take. The concurrent half makes neither of
the last two, so in every record the soak makes the earliest and latest pending take are one take
and the choice decides no verdict; earliest is kept, and latest-take pairing stays rejected. A close
with no take left is `untaken`, a wiring failure, and is never judged against a wider window.

**Why a bad switch stops the session.** Under the default `-n 12`, an import error in the model
file fails that file alone while every other file runs. A mistyped soak would read as a few errors
among thousands of passes, or as a green run of the defaults if the parse fell back. So
`tests/conftest.py`'s `pytest_configure` refuses the value as a usage error before collection.

**Rejected:** the close count under concurrency in the gating set, which is a rate rather than an
invariant; the sink-only repeat rule there, which cannot tell an owed close from #339; the weaker
any-arm rule, which excuses #339; the any-write rule, which excuses Shape A; latest-take pairing;
SPEC-085's overlap exemption, which a spec review measured hiding the repeat close in 24 of 24 runs
at `31dda162`; a fallback to the defaults on a malformed switch; and a queue that read the soak from
`main`'s head, which a green re-run, a merge made while the night ran, a cancelled night or a
dispatch cleared or dodged (SPEC-099's execution-frame review).

**Do NOT build:** a concurrent close count in the gating set; a soak rule that excuses a
non-writer's arm, or any write between the takes; a known row without an open item; a known row
that explains Shape A's record; a ceiling in a clearing file; a gating assertion other than SPEC-109's small overrun excused as
known; an overrun of a call with a timeout excused at all;
a window drawn from the clock; a put-back paired by order rather than by the entry it names, or
read as an excuse; a queue that reads the soak from `main`'s head, clears a night by a
time, a re-run or a later green night, or lets a dispatch's or a pull request's run block it; or a model switch that
falls back on a value it cannot parse.

**The generative test keeps a passive sink, by decision** (SPEC-121). `tests/test_invariants_model.py`
drives a sink that holds its stop signal as a plain attribute and never waits on it, calls back or
forks, so it cannot find the lifecycle defects that need one: by the 2026-11-14 audit's
calibration, eight of twelve lifecycle and sink fixes needed a sink that waits on its signal or
calls back. Those sinks are the cell table's: `tests/test_model_cells.py` (SPEC-085) runs sinks
that wait on their stop signal, call back from their setter, `emit`, `close` or factory, and fork,
against every operation on both paths, and `tests/test_signal_handler_calls.py` (SPEC-097) holds
the signal handler. The generative test stays passive so its oracles stay exact.

## History

### 2026-12-01

- **Refined** by SPEC-121: the generative test's passive sink is kept by decision, and the sinks that wait, call back and fork are SPEC-085's cell table's and the signal handler SPEC-097's; `architecture.md` §12's item on what the one generative test cannot find is struck.
- **Corrected** by SPEC-119, on Andrew's ruling Q12 of 2026-11-30: the narrowed item is closed, so
  Shape A is only a regression; the record gains `ArmWithheld` and `Settle`, and `pair_takes` walks
  a settle as it walks a put-back.
- **Corrected** by SPEC-116, on Andrew's ruling Q4 of 2026-11-30 and his ruling of 2026-12-01: §12's
  orphan late write is closed, so the `orphan-write-after-close` row, its predicate and ceiling and
  the model's two orphan pins are retired, and a mark's put-back is one the concurrent half now
  makes, which the soak already reads as its take's undoing.

### 2026-11-29

- **Refined** by SPEC-108: the open `fenced` item is narrowed to its residual and its cede cost,
  which still record Shape A's shape, so no row may explain that record.
- **Refined** by SPEC-110: the soak wraps `_CloseRegistry.put_back` as a fifth name and records a
  `PutBack` naming the entry its take returned; a put-back undoes that take by identity, an
  unpaired one is a failure no row explains, and the late-write row explains nothing after
  a trailing put-back. The wiring set holds nine items. The earliest-take rationale was corrected:
  ~~a sink change can hand its close to a closer thread that a `shutdown()`'s inline close
  overtakes~~ cannot happen, since a sink's next take waits for its close; the rule is unchanged.
  The fence was rewritten to fit the register's byte cap: it drops "where one caller makes it
  exact", which the title states, names the sequential repeat rule more briefly, no longer names
  `model-soak.yml`, and says "a log entering … writing" for "a log that entered … wrote". Body
  refined in place.
- **Reversed in part** by SPEC-109, on Andrew's decision of 2026-11-27. ~~A gating assertion
  excused as known~~ was on the *Do NOT build* list without exception; now a small overrun of
  calls given no timeout, each at most 0.5 s past the bound, is the known shape
  `starved-instant-call` under a ceiling of 2, and every other gating assertion still fails
  the soak item. An overrun row carries no predicate. `EPSILON` is unchanged. Fence and body
  rewritten in place; the title is unchanged.
- **Refined** in SPEC-109's first diff review: every `KNOWN` row's name is unique, held outside
  the clearing files, because a ceiling is looked up by name; the clearing exposure is stated as
  the 3 it is. After the second diff review `KNOWN` holds one overrun row at most, and a soak
  item that fails on the bound carries a note naming every over-bound call and what
  disqualified it.

### 2026-11-25

- **Refined** in SPEC-099's second code round: the queue reads every night in its 30-run window and
  blocks on the newest unfiled failing one, so a later green night clears nothing; a red night
  older than the window falls out of it unfiled, which `scripts/pr-queue/PROTOCOL.md` states.

### 2026-11-24

- **Reversed in part** by SPEC-099, on Andrew's decisions of 2026-11-14 and 2026-11-17. The soak
  was ~~set by no workflow~~, and its *Do NOT build* listed ~~a workflow or default that sets
  `LOG_FOUNDRY_MODEL_SOAK`~~; it now runs every night on `main`. It ~~gates nothing~~, partly
  reversed: it gates a pull request that changes it, and a failed scheduled night stops the PR
  queue until that night is filed. SPEC-099 also widened the repeat rule to a log that entered
  after the first take, and added the known shapes. Title and fence rewritten in place.

### 2026-11-15

- **Refined** after the second diff review: a worker build's arm is a writer's arm, and an
  orphan-path arm counts only for its own sink.
- **Settled** by SPEC-086 at its completion.
