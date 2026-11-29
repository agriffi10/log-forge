---
type: Spec
id: SPEC-110
title: "The Soak Records a Put-Back, and Reads It as the Undoing of the Take It Names"
description: "Makes the nightly model soak record each time the library puts a taken sink back in its owed record, paired by identity with the take it undoes, so that the repeat rule and the orphan late-write row stop reading a take that closed nothing as one that closed, for the maintainers who read a red soak night, with nothing under src/ changed."
spec_status: Completed
depends_on: [SPEC-086, SPEC-099]
---

## Overview

The nightly model soak judges each sink's close count by the library's own record of who armed it
and who took it to close (SPEC-086, SPEC-099). It reads that record through wrappers on four
private names. The library has a fifth route that changes what is owed: when a take's close is
never handed to a closer, the library puts the sink back in its owed record. That route arms
nothing, and the soak does not wrap it. So the soak's record keeps a `Take` whose close never ran,
and nothing in the record says so. `docs/architecture.md` §12 holds this open as *The soak records
nothing when the library puts a taken sink back, so a take that closed nothing reads as one that
closed*. It names three consequences: a log after the put-back reads oddly, the orphan late-write
row explains a sink the library still owes a close, and the repeat rule pairs the next close with
the wrong take, so it can excuse Shape A.

None of the three has turned a night red. A counter on the put-back counted none over 1,500 soak
items. A differential run counted none in 371,666 takes over seeds 60000 to 64999 (*Evidence*). The
item was reproduced only by forcing a `KeyboardInterrupt` between a `shutdown()`'s take and its
close. This spec closes it as the item says: an event for the put-back in the soak's record, wrapped
by name like the other four, which the known row and the repeat rule read as that take's undoing.
Andrew assigned it on 2026-11-29. He first said "Give it to SPEC-109", and since SPEC-109 had
already closed, he chose "SPEC-110 in that session". It is test-only, and nothing under `src/`
changes.

## Scope

### In Scope

- A fifth wrapped name, `_CloseRegistry.put_back`, recording a new `PutBack` event. `Take` gains
  `entry`, the identity of the in-flight entry the library's take returned, and `PutBack.entry`
  names the entry it discharges. The record keeps every entry alive for the run, so an `entry`
  names one object. The wiring tests and the report's `WIRING` set gain the new name (FR-001).
- One pairing walk in `tests/model_oracles.py` that removes the take a put-back undoes, reports a
  put-back that names no pending take as a wiring failure, and serves both the repeat rule and the
  late-write row (FR-002, FR-003).
- The late-write row reads only takes that were not undone. It explains nothing once a put-back
  follows the sink's last remaining take (FR-003).
- The constructed-record corpus, three forced runs through the library, and a mutant for every new
  check (FR-004).
- The record: §12's item moved under `### Resolved`, the soak decision refined, every docstring
  and count that says the soak wraps four names or runs eight wiring items, and the earliest-take
  rationale in `take_of_each_close`'s docstring checked against the code and corrected where it is
  stale. The pairing rule itself is unchanged (FR-005).

### Out of Scope

- **Any change under `src/`.** The library is unchanged. That includes how and when it puts a sink
  back (`_CloseRegistry.put_back`, `_put_back_ordered`, `_put_back_rest`, `_close_owed`'s
  `finally`).
- **SPEC-108's library fix for the unforced double close**, met in dispatch 46278679236
  (`[deliver-seed73900]`). That belongs to SPEC-108's session.
- **`tests/soak_known.py`'s Shape A paragraph** (the module docstring's second paragraph, `:10-17`,
  which holds "**No row may explain Shape A's record**") **and `docs/invariants.md` §5's recorded
  exceptions.** The SPEC-108 session is editing both in parallel, and whichever spec
  lands second rebases onto the other. Invariant 5's *Guarded* sentence on the soak, "by the
  library's own arms and takes and the orphan path's entries", is also left as it is. It stays
  true, because a put-back is read as a take's undoing and not as a new ground for a verdict, and
  editing §5 here would collide with SPEC-108.
- **The `KNOWN` rows and the ceilings.** Every row keeps its name, item and kind. `ORPHAN_LATE_WRITE`'s
  predicate is still `orphan_late_write`; only that function's body changes (FR-003). No ceiling in
  `tests/soak_ceilings.py` changes, and no row is added or removed.
- **`KINDS`'s value.** It stays `("repeat", "late-write")`, so the new wiring signature is not a
  kind a row may explain, as `untaken` is not. Only its docstring changes (FR-005).
- **`scripts/pr-queue/` and `.github/workflows/model-soak.yml`.** The queue reads only a filing's
  key, and the workflow's `-k` expression and paths already select everything this spec touches. So
  neither changes, and `pr-queue-test.sh` and `pr-queue-soak-test.sh` are not owed.
- **The pairing of a close with a take.** Each close still discharges the earliest take left
  pending (`take_of_each_close`'s rule). This spec changes only what is left pending.
- **The sequential half's close count** (`check_repeat`, `check_late_write`). It reads the sink's
  own record, which one caller makes exact, and no take record.

---

## Functional Requirements

Line numbers are at `6430b618`. **Every new test's name contains none of the nightly job's `-k`
terms** (`test_soak_the_close_count_under_concurrency`, `test_the_soak_is_wired`,
`test_the_soak_records_the_worker_path`, `test_a_name_the_soak_cannot_wrap_fails_it`). `-k` matches
substrings, so a test whose name held one would run in the nightly job. The names this spec gives
are free of them, and the build keeps them so.

### FR-001: The soak records a put-back, naming the take it undoes by identity

#### Description:

**The fifth name.** `_WRAPPED` (`tests/test_invariants_model.py:1164`) gains a fifth and last row,
`(_lifecycle._CloseRegistry, "put_back", "_lifecycle._CloseRegistry.put_back")`. `_install`
(`:1178`) wraps it by name like the other four, so a rename fails the soak item through the
existing check instead of silencing it.

**The take names its entry.** `_CloseRegistry.take` (`src/log_foundry/_lifecycle.py:674`) returns
the `_Close` entry its close discharges. `Take` (`tests/model_oracles.py:796`) gains
`entry: int = 0`, and the take wrapper (`tests/test_invariants_model.py:1244-1248`) records
`Take(by=by, entry=id(taken))`. The default `0` is for a constructed record, which names no entry.
A real `id()` is never `0`. So every constructed record in the corpus keeps meaning what it means
today.

**The put-back names the same entry.** `_CloseRegistry.put_back(sink, close)` (`:727`) returns the
sink to the owed record with `setdefault` and discharges `close`. A new event in
`tests/model_oracles.py`, `PutBack(entry: int, by: str = "")`, joins `SinkEvent`. The wrapper
works in this order:

1. it reads `by` from the caller's frame, as the arm and take wrappers do;
2. it calls the library's `put_back`;
3. once that has returned, it records `PutBack(entry=id(close), by=by)` for the sink.

At that moment the sink is back in the owed record, and the caller still holds `_state._lock`,
because `put_back`'s one caller, `_put_back_ordered` (`:3925`), is reached only with that lock held:
`_close_owed` takes it in its `finally` (`:5340-5342`), and `_put_back_rest` (`:3954`) takes it
around the call. So `by` reads `_put_back_ordered` at `6430b618`. An interrupt inside the library's
own `put_back` leaves no `PutBack` recorded, as an interrupt inside `take` leaves no `Take`.

**What the order guarantees.** A `PutBack` is recorded under the lock every `Arm` and `Take` is
recorded under, so its order against them is the true one. A `Note` recorded after a `PutBack` can
only be a log whose owed read followed the put-back's `setdefault`. Such a log finds the sink owed
unless a later `Take`, recorded after the `PutBack`, took it again.

**One entry, one take.** A `PutBack.entry` names exactly one `Take` for two reasons:

- **The record keeps every entry alive.** `_SoakRecord` holds each `_Close` its take wrapper is
  handed in a new attribute, `entries: list[object]`, for the length of the test, and lists it
  under its docstring's `Attributes:`. CPython reuses an `id()` once its object dies, and an entry
  dies once its close is discharged. Without this, a later take's entry could carry the `id()` of
  an earlier take that is still pending in the record, one whose entry finished with no `Close`
  recorded, and a `PutBack` would then match both. Only such a take can collide, since a take
  whose close was recorded is no longer pending, but keeping every entry alive closes the case
  without the walk having to know which takes those are. A `_Close` holds no sink (its docstring,
  `src/log_foundry/_lifecycle.py:282`), so keeping it alive keeps no sink alive, and the record
  and what it holds are dropped with the test.
- **The library hands an entry to one take at a time.** Every take site asks `Runtime.held` first,
  under `_state._lock`, and `held` answers true while any close of the sink is registered in
  flight (`:1644`). So no second take of a sink joins an entry that is still in flight. A take can
  join an entry that a wrapper's forwarded release registered (`_enter`, `:761`), and that entry is
  still named by that one take.

This is read from the code at `6430b618` and was not measured. FR-002 reads a `PutBack` that names
no pending take, or more than one, as `unpaired-put-back`, a failure no row explains, so a change
to either premise shows up as a named failure and cannot hide in the verdict. That signature has
a third cause, which is not a fault of the soak's record: a close the take's owner did not make,
such as a caller's wrapper closing its own member while the library holds a take of that member,
discharges the pending take as if it were the take's own, and the library's correct put-back of
that take then names a take already paired (`Take(X) Close PutBack(X)`). No night meets it today,
because the concurrent forms hand the library plain recorders and no caller's wrapper, so every
close of a sink is made by the take that owns it. It still fails the soak item, by name, which is
the safe direction: a reader of a red night finds it under its own signature, not in a verdict.

**Where it shows.** `_sink_record` (`tests/test_invariants_model.py:1316`) renders a `PutBack` as
`put-back(<by>)` among the marks before a close. `_projection` (`tests/test_soak_known.py:628`)
shows it as `("put-back", by)`, so a projection compared against a fixed record sees it.
`_SoakRecord`'s docstring names put-backs among what it records.

**The wiring.**

- `test_a_name_the_soak_cannot_wrap_fails_it` is parametrised over `_WRAPPED`, so it gains the item
  `test_a_name_the_soak_cannot_wrap_fails_it[_lifecycle._CloseRegistry.put_back]`.
- That item joins `WIRING` in `scripts/model-soak-report.py:73`, last, making nine. The existing
  check (13) in `tests/test_model_soak_workflow.py`, `check_selection`, holds the collected set
  equal to `WIRING`, so a `_WRAPPED` row without its `WIRING` item fails there.
- `test_the_soak_is_wired` asserts the installed names against the literal list of all five
  labels, not only against `_WRAPPED`, so dropping the row fails it too. It does not require a
  `PutBack` in the seeded run, because none was ever counted. It does assert that no sink's record
  has an unpaired put-back (FR-002), beside its existing `untaken` assertion.
- `test_the_soak_records_a_take_once_the_sink_has_left_the_owed_record` compares the recorded
  take's `by` with `"_close_owed"` instead of comparing the whole `Take` with a literal. It also
  asserts that the take's `entry` is the `id()` of the `_Close` the library's take returned, read
  by a spy installed beneath the soak's wrapper.

#### Acceptance Criteria:

- [ ] With `put_back` deleted from `_CloseRegistry`, `_install` fails the item with a message
      naming `_lifecycle._CloseRegistry.put_back` (invariant 5).
- [ ] `WIRING` holds nine items, the last being the `put_back` item, and `check_selection` passes at
      seeds 0-1. With the `_WRAPPED` row removed and `WIRING` unchanged, `check_selection` and
      `test_the_soak_is_wired` both fail (invariant 5).
- [ ] In the forced run of FR-004's first consequence, the sink's record holds exactly one
      `PutBack`. It comes after the first `Take`, its `entry` equals that `Take`'s `entry` and the
      `id()` of the `_Close` the interrupted take returned, and its `by` is `"_put_back_ordered"`
      (invariant 5).
- [ ] When that `PutBack` reaches `_SoakRecord.add`, `_state._closes.owes(sink)` is true and
      `_state._lock._is_owned()` is true (invariant 5).
- [ ] After that run, `soak.entries` holds the very object whose `id()` the `Take.entry` names
      (`is`, not `==`) (invariant 5).
- [ ] `_sink_record` over a record with a `PutBack` contains `put-back(_put_back_ordered)`, and
      `_projection` shows `("put-back", "_put_back_ordered")` (invariant 5).
- [ ] `test_the_soak_records_a_take_once_the_sink_has_left_the_owed_record` passes and asserts the
      take's `entry` against the spied `_Close` (invariant 5).

### FR-002: The repeat rule reads a put-back as its take's undoing

#### Description:

**One walk.** `tests/model_oracles.py` gains `pair_takes(events) -> Pairing`, the one walk over a
sink's events that every take-reading rule uses. It goes through the events in order and keeps a
list of pending takes:

- a `Take` is appended to the pending list;
- a `PutBack` removes the one pending take whose `entry` equals its own. If no pending take names
  that entry, or more than one does, the `PutBack`'s index is recorded as **unpaired**, and nothing
  is removed;
- a `Close` discharges the earliest pending take, as today, or gets `None` when none is left.

`Pairing` carries three lists: `owners`, one per close, as `take_of_each_close` returns today;
`undone`, the index of each take a `PutBack` removed; and `unpaired`, the index of each unpaired
`PutBack`. `take_of_each_close(events)` becomes `pair_takes(events).owners`, and its signature and
return type are unchanged.

**Why identity and not order.** A put-back removes the take it names, not the earliest pending one.
No second take of a sink can land between a take and its put-back: the taken entry stays in flight
until `put_back` discharges it (`finish`, `:744`), `held` is true all that time (`:1676-1677`), and
every take site refuses a held sink (`:5264`, `:6683`, `:6747`). But two takes can still be pending
in the record at once where a take's entry is discharged with no close. Three routes do that: a
put-back; a release `releasable` refuses (`:2851`, the refusal at `:3058-3062`), which is a forked
child's refusal of a sink its parent recorded; and a detached release whose closer thread never
starts (`_start_closer` returning `None`, `:3072-3076`). The last two leave a `Take` with no
`Close` and no `PutBack`. An entry never discharged at all is not a fourth route: it keeps `held`
true for good, so no second take of the sink can follow it. After either of the last two, a later
take of the sink, once re-armed, is pending beside the first. If that later take is put back,
removing the earliest would leave the take that was undone to discharge the next close. The
concurrent half forks nothing and has never failed to start a thread, so the two rules agree on
every record the soak makes today;
identity is what keeps the walk right where they would not, and FR-004's "two pending, the later
put back" case constructs it.

**The signature.** `check_unowed_repeat` (`:900`) reads `pair_takes` once. For each unpaired
`PutBack` it adds the key `unpaired-put-back@<index>`, where `<index>` is that `PutBack`'s position
in the sink's events. These keys come after the `untaken` keys and before the `repeat` ones. Like
`untaken`, it is most often a wiring failure of the soak itself, and it can also come from a close
the take's owner did not make (FR-001, *One entry, one take*). It is not in `KINDS`, so no row
explains it,
whatever row a clearing pull request plants, and a soak item carrying it fails. `KINDS`'s docstring
names it beside `untaken`.

**`owed_between` (`:940`) is unchanged in code.** A `PutBack` excuses nothing. It returns a sink
that was already owed to the record, so it is no writer's arm and no log's entry and write. Its
docstring says so, and FR-004 holds the rule to it with a mutant.

**A record with no `PutBack` is walked exactly as today.** The walk only adds a case. So every
existing case of `test_the_unowed_repeat_rule`, `test_each_close_discharges_the_earliest_take_left`
and the other oracle tests passes unchanged, and none of them is edited.

**The third consequence now reads as a repeat.** Here is the record §12 describes. A take is put
back. A second log's `Note` and `Write` follow. Then comes a Shape A pair: a take and its close at
count k, `arm(change:_swap_sink)`, and a take and its close at count k. Today the first close is
paired with the put-back take, and the second log's `Note` and `Write` lie between the two owners,
so `owed_between` excuses the repeat. With the put-back read, the first close is paired with the
pair's own first take. Only the sink change's arm lies between the two takes, so the record reads
`repeat@k`, exactly as it reads with no put-back at all. `test_no_known_row_explains_shape_a` keeps
passing, unchanged.

**The first consequence reads as what happened.** Here is that record: `note arm write take`, a
put-back, `note write` for a second log, then a take and a close at count 2. The close is paired
with the second take, which did close it, and not with the put-back one. The second log's `Note`
lies before the take that owns the close, so it reads as a log that passed its owed check before
that take. It did. The verdict is clean, as it is today, but now for the right reason.

#### Acceptance Criteria:

- [ ] A committed test, `test_a_record_with_no_put_back_pairs_as_before` in
      `tests/test_model_oracles.py`, runs over a fixed corpus of today's records: every record of
      `test_the_unowed_repeat_rule`'s parametrisation and of
      `test_each_close_discharges_the_earliest_take_left`, with `SHAPE_A` and `FENCED`. For each it
      asserts `pair_takes(events).owners` against a literal, the value `take_of_each_close`
      returns at `6430b618`, computed once at build and written in, and that `undone` and
      `unpaired` are empty (invariant 5).
- [ ] The third consequence's constructed record gives `{"CloseBroken:repeat@2"}`, the same set as
      the record with the `Take`/`PutBack` pair and the second log removed (invariant 5).
- [ ] The first consequence's constructed record gives `owners` naming the second `Take` and
      `undone` naming the first, and no signature (invariant 5).
- [ ] A `PutBack` naming no `Take`, a `PutBack` naming a take a `Close` already discharged, and a
      `PutBack` whose entry two pending takes carry each give `CloseBroken:unpaired-put-back@<its
      index>`. `explain_run` over each, with a planted row of kind `unpaired-put-back` whose
      predicate always holds, returns `[]` (invariant 5).
- [ ] A Shape A pair with a `Take` and its `PutBack` lying between the pair's two takes still gives
      `repeat@1` (invariant 5).

### FR-003: The late-write row reads only takes that were not undone

#### Description:

`orphan_late_write` (`tests/soak_known.py:85`) reads `pair_takes(events).undone` and makes two
changes:

- **Its last take is the last one no `PutBack` undid.** The row's two clauses that compare with the
  last take, "the late writer's last `Note` comes before it" and "nothing arms the sink after it",
  read that take.
- **It refuses when no take stands.** When every `Take` was undone, the row answers `False`, as it
  does today for a record with no `Take`. Its docstring's `Raises: None.` holds: without the guard,
  reading the last standing take would raise `IndexError`.
- **It refuses after a trailing put-back.** When any `PutBack` is recorded after that take, the row
  answers `False`. The sink was returned to the owed record after the last take that stood, so the
  library still owes it a close at the end of the record, and a late write before that close is not
  §12's orphan item. That item says its sink is owed nothing.

The pairing lives in `tests/model_oracles.py`, outside the clearing files, so the row reads the
same pairing as the repeat rule. The row's name, item and kind are unchanged.

**The second consequence stays red.** Here is the record: a close at count 1, a second log that
arms and writes, and then a second `shutdown()` whose take is put back, with
`_CloseRegistry.owes(sink)` still true. It gives `late-write@1`. Today the row explains it, because
the last `Take` is the put-back one and no `Arm` follows it. Under this FR the last take that stood
is the first `shutdown()`'s, and both the second log's `Arm` and the `PutBack` follow it. So the row
explains nothing, by either clause, and the sink's finding has no known shape.

**The first consequence, read by the row.** A log whose owed read followed a put-back take finds
the sink owed and arms nothing. Its `Note` can be anywhere before the next standing `Take`: before
the undone `Take`, between that `Take` and its `PutBack` (the take section and `_close_owed`'s
`finally` are separate sections of `_state._lock`, `:5256` and `:5341`), or after the `PutBack`.
Wherever it is, it precedes the next `Take` that stands. So if that log's write lands after the close that `Take` owns, the row reads it
against the take that stood. That is a log that passed its owed check before the take that closed
the sink, which is the orphan item's race, and the row explains it as it would with no put-back.

**Why the filter has no mutant of its own.** Reading the last take that stood, rather than the
last take recorded, changes the row's answer only when an undone take comes after the last one
that stood. That undone take's `PutBack` comes after it too, so the refusal fires either way. With
the refusal in place, reading the last recorded take instead is an equivalent mutant: no record
tells the two apart. The row still reads the take that stood, because that is the take its `Note`
and `Arm` clauses mean. FR-004 mutates the refusal two ways: removing it, and narrowing it to "the
last recorded `Take` is undone". Each is reddened by a record of its own below.

#### Acceptance Criteria:

- [ ] On every row of `test_the_late_write_predicate`'s existing corpus, which holds no `PutBack`,
      the live row answers as it does at `6430b618` (invariant 5).
- [ ] The second consequence's record, constructed and forced, gives `["CloseBroken:late-write@1"]`.
      The live row answers `False`, and `explain_run` over it with the live `KNOWN` returns `[]`
      (invariant 5).
- [ ] `[Note(T1), LOG_ARM, Write(T1), Note(T2), Take(entry=1), Take(entry=2), PutBack(entry=1),
      _close(1), Write(T2)]` with one late write gives a live-row answer of `False`. A `PutBack`
      follows the last take that stood, though the last recorded `Take` is not undone
      (invariant 5).
- [ ] `[Note(T1), LOG_ARM, Write(T1), Note(T2), Take(entry=1), _close(1), Take(entry=2),
      PutBack(entry=2), Write(T2)]` with one late write gives a live-row answer of `False`. The
      last take is put back and no `Arm` follows the take that stood, so only the refusal decides
      (invariant 5).
- [ ] `[Note(T1), LOG_ARM, Write(T1), Note(T2), Take(entry=1), PutBack(entry=1), Take(entry=2),
      _close(1), Write(T2)]` with one late write gives `True`. The late writer passed its check
      before the take that stood (invariant 5).
- [ ] `[Write(T1), Take(entry=1), PutBack(entry=1), _close(1), Write(T2)]` with
      `Closes(2, (1,), (1,))` gives `False` and raises nothing: no take stands (invariant 5).

### FR-004: The proof: a constructed corpus, forced runs through the library, and a mutant for every new check

#### Description:

This is a gate, so every new check owes a case that asserts its reason and a mutant that the case
reddens. A case asserts the signature, the pairing or the explanation, never only an outcome.

**The constructed corpus.**

In `tests/test_model_oracles.py`, `test_a_put_back_undoes_the_take_it_names` takes each record
below and asserts its `pair_takes` lists and its `check_unowed_repeat` signatures. `E1`, `E2` and
`E3` are distinct non-zero entries.

| Case | Record (the oracle file's helpers) | Asserted |
|---|---|---|
| the third consequence | `_NOTE _LOG_ARM _WRITE Take(entry=E1) PutBack(entry=E1) _NOTE2 _WRITE2 Take(entry=E2) _close(2) _SWAP_ARM Take(entry=E3) _close(2)` | `undone == [3]`; `{"CloseBroken:repeat@2"}` |
| the first consequence | `_NOTE _LOG_ARM _WRITE Take(entry=E1) PutBack(entry=E1) _NOTE2 _WRITE2 Take(entry=E2) _close(2)` | `owners == [7]`, `undone == [3]`; no signature |
| a re-arm and a second take after the put-back | `_NOTE _LOG_ARM _WRITE Take(entry=E1) PutBack(entry=E1) _LOG_ARM Take(entry=E2) _close(1)` | `owners == [6]`, `undone == [3]` |
| two pending, the later put back | `Take(entry=E1) _BY_WRITER Take(entry=E2) PutBack(entry=E2) _close(0)` | `owners == [0]`, `undone == [2]` |
| a put-back between Shape A's takes | `_NOTE _LOG_ARM _WRITE Take(entry=E1) _close(1) _SWAP_ARM Take(entry=E2) PutBack(entry=E2) Take(entry=E3) _close(1)` | `undone == [6]`; `{"CloseBroken:repeat@1"}` |
| a put-back naming no take | `_WRITE Take(entry=E1) PutBack(entry=E2) _close(1)` | `unpaired == [2]`; `{"CloseBroken:unpaired-put-back@2"}` |
| a put-back naming a discharged take | `_WRITE Take(entry=E1) _close(1) PutBack(entry=E1)` | `unpaired == [3]`; `{"CloseBroken:unpaired-put-back@3"}` |
| one entry on two pending takes | `_WRITE Take(entry=E1) Take(entry=E1) PutBack(entry=E1) _close(1)` | `unpaired == [3]`, `undone == []`; the unpaired signature at 3 |
| a put-back whose sink a later take closes | `_NOTE _LOG_ARM _WRITE Take(entry=E1) PutBack(entry=E1) Take(entry=E2) _close(1)` | `owners == [5]`; no signature |

In `tests/test_soak_known.py`:

- `test_the_late_write_predicate` gains FR-003's five put-back records as cases, each asserting
  the live row's answer and what `explain_run` gives against that row alone. Its existing cases are
  unchanged.
- `test_an_unpaired_put_back_is_never_known` asserts that a planted row of kind
  `unpaired-put-back`, whose predicate always holds, explains nothing over an unpaired record. The
  `untaken` case beside it is the model.

**The forced runs**, built from the side session's probes. Each run:

- installs the soak's wrappers on a fresh runtime with one registered `Recorder(0.0)`;
- forces a `KeyboardInterrupt` from `_lifecycle._inline_close_choice` between a `shutdown()`'s
  take and its close, so the library's own `_close_owed` `finally` puts the sink back;
- uses the model's own recorder feeding the record, as a soak item does;
- reads the record and makes every assertion first, and only then runs a plain cleanup
  `shutdown()` that closes whatever is still owed. The cleanup is outside the asserted projection
  and signatures: the second run's `owes(sink)` and `late-write@1` hold only before it;
- runs under `no_close_left_in_flight`.

The three runs are:

- `test_a_forced_put_back_before_a_second_log_reads_as_its_takes_undoing`, for the first
  consequence. One log, the interrupted `shutdown()`, a second log on a thread named `late-log`,
  then a `shutdown()`, which is part of the asserted steps. The projection is
  `note arm write take put-back note write take close@2`.
  FR-001's `PutBack` criteria hold. `owners` names the second take, and there is no signature.
- `test_a_forced_put_back_of_the_last_take_is_not_the_orphan_late_write`, for the second
  consequence. One log, a `shutdown()` closing at 1, a second log on `late-log` that arms and
  writes, and the interrupted `shutdown()`. `owes(sink)` is true. The signatures are
  `["CloseBroken:late-write@1"]`. The live row answers `False`, and `explain_run` with the live
  `KNOWN` returns `[]`.
- `test_a_forced_put_back_before_shape_a_reads_as_a_repeat`, for the third consequence. One log,
  the interrupted `shutdown()`, a second log on `late-log`, and a `shutdown()`. Then a planted
  change arm, made as the probe makes it: a function named `_swap_sink` calling the registry's
  `arm` under `_state._lock`, since the library's own swap is not forced. Then `_close_owed()`. The
  signatures are `{"CloseBroken:repeat@2"}`, read after that `_close_owed()` and before the
  cleanup, and they equal the control run's, which makes the same steps with no interrupted
  `shutdown()`. Read against `FIXTURE` and the record's projection, never
  against the live `KNOWN`.

**Which tests are live content.** The five new cases of `test_the_late_write_predicate` and the
second forced run read the live `orphan-write-after-close` row, so the spec that closes the orphan
item removes them with it. They join `LIVE_CONTENT_TESTS` in `tests/test_soak_future_edits.py`, so
`test_closing_the_orphan_item_costs_only_its_own_rows_tests` still expects exactly what closing the
item fails. No other new test reads a live row. `SPEC_099_TESTS` already lists
`tests/test_soak_known.py` whole, so the clearing scenario runs the new known-file tests, and the
oracle file's new test reads no live content and stays out.

**The mutants.** One each, planted once, reddened by the named case, and reverted.

| Mutant | Reddened by |
|---|---|
| `pair_takes` ignoring a `PutBack` | the third-consequence case (`repeat@2` expected, none found) |
| a `PutBack` removing the earliest pending take, not the one it names | the two-pending case (`owners == [0]`) |
| the no-take branch recording nothing | the put-back-naming-no-take case |
| the more-than-one branch removing the earliest of them | the one-entry-on-two-takes case |
| `check_unowed_repeat` dropping the `unpaired-put-back` keys | the put-back-naming-a-discharged-take case |
| `owed_between` returning `True` on a `PutBack` | the put-back-between-Shape-A's-takes case |
| the row's trailing-put-back refusal removed | FR-003's last-take-put-back-with-no-arm case |
| the refusal narrowed to "the last recorded `Take` is undone" | FR-003's two-takes-then-put-back case |
| the row's body reverted to `6430b618`'s, with neither the filter nor the refusal (a regression check, not a single-check mutant) | the second forced run, and FR-003's second-consequence case |
| the take wrapper recording `entry=0` | the first forced run's `entry` assertion |
| the record not keeping entries alive | FR-001's `is` criterion |
| the no-standing-take guard reading `takes` instead of `standing` | FR-003's every-take-undone case (`IndexError`) |
| `put_back` removed from `_WRAPPED` | `test_the_soak_is_wired`'s literal and `check_selection` |

**The future edits.** `tests/test_soak_future_edits.py` passes unchanged except for
`LIVE_CONTENT_TESTS`. The clearing scenario fails no test while the orphan and timing items are
open. Closing the orphan item fails exactly the enlarged `LIVE_CONTENT_TESTS`. The timing split
fails exactly itself.

#### Acceptance Criteria:

- [ ] Every row of the corpus table passes, asserting the lists and signatures it names, and so do
      the five new late-write cases, `test_a_record_with_no_put_back_pairs_as_before` and
      `test_an_unpaired_put_back_is_never_known` (invariant 5).
- [ ] Each forced run passes with the projection, signatures and verdict above, and asserts that
      the interrupt fired exactly once (invariant 5).
- [ ] Each mutant in the table is planted once and reddens its named case, and each is reverted.
      The build's pull request body lists each mutant with the case that reddened it
      (invariant 5).
- [ ] `tests/test_soak_future_edits.py` passes, with the six new live-content tests in
      `LIVE_CONTENT_TESTS` (invariant 5).
- [ ] `pytest --collect-only -q -k "<the nightly job's -k expression>"` under
      `LOG_FOUNDRY_MODEL_SOAK=1 LOG_FOUNDRY_MODEL_SEEDS=0-1` collects 6 soak items and the nine
      `WIRING` items, and no other test this spec adds (invariant 5).

### FR-005: The record says the soak reads a put-back

#### Description:

**§12's item.** *The soak records nothing when the library puts a taken sink back, so a take that
closed nothing reads as one that closed* (`docs/architecture.md:2398`) moves under `### Resolved`.
It is never deleted, by the register's rule (*An open item is closed by being fixed, settled, or
recorded as a constraint — never deleted*). Its lead is struck in place, its text kept, and it ends
with "→ **closed by SPEC-110**". That closing names the change: the fifth wrapped name, the
`PutBack` event paired by `entry`, the pairing walk that undoes the take, the `unpaired-put-back`
wiring signature, and the row's refusal after a trailing put-back. It also says the second
consequence now stays red, the third reads as `repeat`, and the first reads clean against the take
that closed.

**The counts in §12's timing item.** "one of the eight wiring items" (`:2249`) and "Of the eight
wiring items the paragraph above names, only the three … the other five make none" (`:2265`)
become nine and six. The night reports it quotes ("8 of 8 wiring items passed", `:1365`, `:2261`)
are measurements of their nights and are left as they are.

**The soak decision**,
`docs/decisions/working-rules/the-model-gates-its-close-count-only-where-one-caller-makes-it-exact-and-soaks-it-under-concurrency-on-request.md`:

- its body's "The four wrapped names are `_CloseRegistry.arm` and `.take`, `api._note_orphan_emit`
  and `_lifecycle._get_worker`" (`:16`) names five, with `.put_back`;
- "the eight wiring items" (`:23`) says nine;
- a paragraph states that a put-back undoes the take it names by `entry`, that an unpaired one is
  a wiring failure no row explains, and that the late-write row explains nothing after a trailing
  put-back;
- the fence is rewritten to carry "a put-back undoes the take it names". The fence was 776 bytes
  against `scripts/docs-lint.sh`'s 800-byte cap (`DIGEST_MAX_BYTES`), so the clause and SPEC-110's
  name cannot simply be added: the rewrite keeps "between the takes" and trims elsewhere, under
  the cap with headroom;
- *Do NOT build* gains "a put-back paired by order rather than by the entry it names, or read as
  an excuse";
- under the existing `### 2026-11-29` heading, a new first entry reads **Refined** by SPEC-110.

Then `sh scripts/gen-index.sh` regenerates `docs/decisions/index.yaml`.

**The docstrings and counts that say four names, eight items, or that the soak records nothing of
a put-back:**

- `tests/test_invariants_model.py`:
  - the module docstring's "four wrapped private names" (`:88`);
  - `_SoakRecord`'s docstring;
  - `_WRAPPED`'s docstring ("The four private names", `:1170`);
  - `_install`'s docstring: its summary line (`:1179`), and its paragraphs on what the order does
    not guarantee and on what a `Note` before a `Take` can be (`:1199-1220`), which now say the
    soak records the put-back and what each rule makes of it;
  - `test_the_soak_is_wired`'s "the four wrappers are installed" (`:1710`).
- `tests/model_oracles.py`: `Take`'s docstring (its second paragraph, "which the soak does not
  record"), and the docstrings of `take_of_each_close`, `check_unowed_repeat` and `owed_between`.
- `tests/soak_known.py`: the module docstring's paragraph beginning "The order guarantees that one
  direction and no more" (`:37-44`), and `orphan_late_write`'s docstring, its third paragraph. The
  Shape A paragraph is not touched (*Scope*). The rewritten module paragraph names neither
  `orphan_late_write` nor `ORPHAN_LATE_WRITE`, because `closing_edit` in
  `tests/test_soak_future_edits.py` asserts that neither name is left in the file once the row is
  removed (`:307`), and the module docstring is not one of the statements it removes.
- `tests/soak_verdict.py`: `KINDS`'s docstring and `explain`'s docstring (`:99`, which names
  `untaken` as never explained) both name `unpaired-put-back` beside `untaken`.
- `tests/test_soak_known.py`: the module docstring's "The late-write predicate's corpus isolates
  one clause per row, so each clause's mutant reddens its own row and no other" (`:3-4`) holds for
  the rows with no put-back only. The refusal-removed mutant reddens two of the new rows, the
  two-takes-then-put-back row and the last-take-put-back row. The docstring says so, and says that
  each put-back row is named by the mutant it reddens.
- `tests/test_soak_future_edits.py`: `LIVE_CONTENT_TESTS`'s docstring (`:77-81`, "The five … The
  sixth … The seventh …") counts the new members: the row's predicate corpus is now ten cases, the
  forced choreography and the new forced put-back run go with the row, and the closing test is
  last.
- `scripts/model-soak-report.py`: `WIRING`'s docstring, "The eight items" (`:83`).
- `tests/test_model_soak_workflow.py`: `check_selection`'s docstring, "the eight of the wiring set"
  (`:313`), and the JUnit builder's "all eight passing" (`:666`).
- `docs/component-inventory.md`: the model oracles row names `PutBack`, `Take.entry`, `pair_takes`
  and `Pairing`.

**The earliest-take rationale, checked against the code.** `take_of_each_close`'s docstring
(`tests/model_oracles.py:873-877`) justifies pairing a close with the earliest pending take this
way: a `configure()` hands its close to a closer thread that has not started when a `shutdown()`
takes the re-armed sink and closes it inline. The same justification is in
`test_each_close_discharges_the_earliest_take_left`'s docstring (`tests/test_model_oracles.py:1682`)
and in the soak decision's *Why a writer's arm, and the earliest take* (`:88-94`). Read at
`6430b618`, that interleaving cannot happen. The sink change's take leaves its entry in flight
until its closer's release discharges it (`release`, `finish`), and that comes after the closer's
`sink.close()` has entered and so after its `Close` is recorded. `held` is true for that whole time,
and `_close_owed` refuses a held sink (`:5264`). So a `shutdown()` cannot take the sink until the
sink change's close has been recorded, and the two closes cannot enter in the reverse of their
takes' order. The build reads the source again at the branch head:

- **If the sentence is stale there, as it is at `6430b618`,** the build rewrites it in all three
  places to say what is true. Earliest-take pairing stays, by the settled decision, whose
  *Rejected* list keeps latest-take pairing. In the library a sink's next take waits for its close,
  so a sink's takes and closes alternate in the record. The exceptions are a take whose entry is
  discharged with no close, by three routes: a put-back, which this spec now undoes; a release
  `releasable` refuses (`:3058-3062`), which is a forked child's; and a detached release whose
  closer thread never starts (`:3072-3076`). The concurrent half makes neither of the last two.
  An entry never discharged keeps `held` true for good, so it cannot precede a second take, and is
  not an exception. So in every record the soak makes
  today the earliest and the latest pending take are one take, and the rule's choice does not decide
  a verdict. The decision's History entry for SPEC-110 says the rationale was corrected and the
  rule was not.
- **If it is possible there,** because a change since `6430b618` lets a take land while a close of
  the sink is still in flight, the build leaves the sentence, names in the docstring the take site
  and the condition that admit it, and adds a constructed record of it to
  `test_each_close_discharges_the_earliest_take_left`.

The build greps again rather than trusting this list:
`git grep -n -i -w -E 'four|eight' -- tests scripts docs/decisions docs/architecture.md`, read for
the soak's wrapped names and wiring items. A line-based grep cannot see a clause wrapped across two
lines, so the build also reads each docstring above whole.

#### Acceptance Criteria:

- [ ] §12's put-back item sits under `### Resolved` with its lead struck and its text kept, closed
      by SPEC-110, naming the change. No bullet under `### Open` carries its lead.
- [ ] This FR serves no invariant: it is the record of the change, which prose and lint judge.
- [ ] The soak decision's body names five wrapped names and nine wiring items, its fence and *Do
      NOT build* carry the put-back, and its History's `2026-11-29` heading opens with **Refined**
      by SPEC-110. `docs/decisions/index.yaml` is regenerated.
- [ ] No docstring or comment in `tests/` or `scripts/`, and no sentence in the soak decision or in
      §12's open items, still says that the soak wraps four names, that the wiring set has eight
      items, or that the soak records nothing of a put-back. `explain`'s, `KINDS`'s,
      `LIVE_CONTENT_TESTS`'s and `tests/test_soak_known.py`'s module docstrings say what FR-005
      lists for them.
- [ ] `tests/soak_known.py`'s module docstring names neither `orphan_late_write` nor
      `ORPHAN_LATE_WRITE`, and the clearing and orphan-closing scenarios of
      `tests/test_soak_future_edits.py` pass.
- [ ] The earliest-take rationale in `take_of_each_close`'s docstring, in
      `test_each_close_discharges_the_earliest_take_left`'s and in the soak decision either names a
      take site and condition that admit two takes of one sink before their closes at the branch
      head, with a constructed record of it, or no longer claims the `configure()`/`shutdown()`
      interleaving. The pairing rule itself is unchanged.
- [ ] `sh scripts/docs-lint.sh`, `sh scripts/spec-lint.sh` and
      `poetry run python scripts/docstring-lint.py` pass.

---

## Data Model

```python
# tests/model_oracles.py
@dataclass(frozen=True)
class Take:
    by: str = ""
    entry: int = 0            # id() of the _Close the library's take returned; 0: none recorded

@dataclass(frozen=True)
class PutBack:
    entry: int                # id() of the _Close put_back discharged
    by: str = ""              # the caller's name: "_put_back_ordered" at 6430b618

SinkEvent = Arm | Take | Write | Close | Note | PutBack

class Pairing(NamedTuple):
    owners: list[int | None]  # per Close, in order: the take it discharges, or None
    undone: list[int]         # the index of each Take a PutBack removed, in record order
    unpaired: list[int]       # the index of each PutBack naming no pending take, or more than one

# tests/test_invariants_model.py
_WRAPPED = (
    ...,  # the four rows as at 6430b618
    (_lifecycle._CloseRegistry, "put_back", "_lifecycle._CloseRegistry.put_back"),
)

# scripts/model-soak-report.py
WIRING = (
    ...,  # the eight items as at 6430b618
    "test_a_name_the_soak_cannot_wrap_fails_it[_lifecycle._CloseRegistry.put_back]",
)
```

---

## API / Interface Contract

```python
# tests/model_oracles.py
def pair_takes(events: Sequence[SinkEvent]) -> Pairing:
    """Pairs each close with its take, after removing each take a put-back undid by its entry."""

def take_of_each_close(events: Sequence[SinkEvent]) -> list[int | None]:
    return pair_takes(events).owners      # signature and return type unchanged

# check_unowed_repeat: keys "untaken@<count>", then "unpaired-put-back@<index>", then
# "repeat@<count>".

# tests/test_invariants_model.py, inside _install
def take(registry: Any, sink: Any, rule: Any) -> Any:
    by = sys._getframe(1).f_code.co_name
    taken = real_take(registry, sink, rule)
    soak.entries.append(taken)            # held for the test, so an id() names one entry
    soak.add(sink, Take(by=by, entry=id(taken)))
    return taken

def put_back(registry: Any, sink: Any, close: Any) -> None:
    by = sys._getframe(1).f_code.co_name
    real_put_back(registry, sink, close)
    soak.add(sink, PutBack(entry=id(close), by=by))

# tests/soak_known.py, inside orphan_late_write
pairing = pair_takes(events)
standing = [i for i, e in enumerate(events) if isinstance(e, Take) and i not in pairing.undone]
if not standing:
    return False
last_take = standing[-1]
if any(isinstance(e, PutBack) for e in events[last_take + 1 :]):
    return False
```

## File & Folder Structure

```
tests/
├── model_oracles.py              # Take.entry, PutBack, Pairing, pair_takes; the rule's keys
├── test_invariants_model.py      # _WRAPPED's fifth row, the wrappers, _sink_record, wiring tests
├── soak_known.py                 # orphan_late_write's body and docstrings (a clearing file)
├── soak_verdict.py               # KINDS's docstring only
├── test_model_oracles.py         # test_a_put_back_undoes_the_take_it_names,
│                                 # test_a_record_with_no_put_back_pairs_as_before
├── test_soak_known.py            # the late-write cases, the unpaired case, three forced runs
├── test_model_soak_workflow.py   # docstrings only
└── test_soak_future_edits.py     # LIVE_CONTENT_TESTS
scripts/model-soak-report.py      # WIRING's ninth item
docs/architecture.md              # §12: the item resolved, the timing item's counts
docs/decisions/working-rules/     # the soak decision
docs/component-inventory.md       # the model oracles row
```

## Implementation Phases

One pull request. It changes `tests/model_oracles.py`, `tests/soak_known.py` and
`scripts/model-soak-report.py`, so its own `Model soak` job runs seeds 0 to 99 on the branch
(SPEC-099 FR-003). It touches nothing under `src/` or `scripts/pr-queue/`.

### Phase 1: The record and the wiring (FR-001)

- `Take.entry`, `PutBack` and `SinkEvent` in `tests/model_oracles.py`.
- `_WRAPPED`'s fifth row, the take wrapper's `entry` and kept entry, the put-back wrapper, and
  `_SoakRecord.entries`.
- `_sink_record`'s and `_projection`'s rendering.
- `WIRING`'s ninth item, `test_the_soak_is_wired`'s literal and unpaired assertion, and the
  take-order test's `entry` assertion.

### Phase 2: The oracle and the row (FR-002, FR-003)

- `Pairing` and `pair_takes`, `take_of_each_close` over it, and `check_unowed_repeat`'s
  `unpaired-put-back` keys.
- `orphan_late_write`'s standing take and its refusal after a trailing put-back.

### Phase 3: The corpus, the forced runs and the mutants (FR-004)

- The oracle corpus, the no-put-back pairing test, the late-write cases, the unpaired case and the
  three forced runs.
- `LIVE_CONTENT_TESTS`.
- Each mutant planted once, reddened by its case and reverted, with the list kept for the pull
  request body.

### Phase 4: The record (FR-005)

- §12's item resolved, and the timing item's counts.
- The soak decision, its History, and the regenerated decisions index.
- The docstrings, the counts and the inventory row.
- The earliest-take rationale, checked against the source at the branch head and rewritten where
  it is stale.

## Evidence

**The rate.** Both measurements are the side session *Investigate the soak's unforced double
close*, on `d307e376`. A counter on `_CloseRegistry.put_back` counted no put-back over 1,500 soak
items (seeds 0 to 499, in the three forms). A differential run counted none in 371,666 takes over
seeds 60000 to 64999. §12's item records the first as the counter of the first diff review of the
change that moved the soak's `Take` after the library's take (#432).

**The routes to a put-back, read from the code at `6430b618`.** `_close_owed`'s `finally` puts back
every taken sink it handed to no closer (`:5340-5342`). That covers a sink an interrupt cut off and
a sink the take's guard passed over because it lies beneath a sink still owed. `_put_back_rest`
puts back the ordered members a release took and did not hand on (`:3954`). Both go through
`_put_back_ordered`, `put_back`'s one caller. So a put-back is not only an interrupt's. The counts
above are the evidence that none happens at a measurable rate in the soak, which installs bare
recorders and no wrapper.

**The three consequences, re-run at `6430b618`** with the side session's probes, each forcing a
`KeyboardInterrupt` from `_inline_close_choice` between a `shutdown()`'s take and its close:

- the first (`put_back_probe.py --second`) recorded `note arm write take note write take close@2`,
  with the library owing the sink after the put-back and no signature;
- the second (`put_back_last_take.py`) recorded `note arm write take close@1 note arm write take`.
  `owes(sink)` was true, the signatures were `["CloseBroken:late-write@1"]`, `orphan_late_write`
  answered `True`, and the live row explained it;
- the third (`put_back_third.py`), through the library with the change arm planted, recorded
  `note arm write take note write take close@2 arm(change:_swap_sink) take close@2`, with owners
  `[3, 6]` and no signature. The control run, with no interrupted `shutdown()`, gave
  `["CloseBroken:repeat@2"]`. The same reading on the repository's fixed `SHAPE_A`, with a put-back
  take and a second log placed ahead of the pair, gave owners `[3, 6]` and no signature;
- `exactly_probe.py` forced the converse the item's `_install` paragraph describes: a log's `Note`
  before the `Take` whose owed read followed the pop and found the sink owed because of the
  put-back. It recorded `note arm write note take write`.
