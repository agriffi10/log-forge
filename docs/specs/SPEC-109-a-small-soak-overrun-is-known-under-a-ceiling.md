---
type: Spec
id: SPEC-109
title: "A Small Timing Overrun in the Nightly Soak Is a Known Shape Under a Nightly Ceiling, and the 1.0 s Bound Is Unchanged"
description: "Lets a nightly soak item whose only gating failure is a call given no timeout returning at most half a second past the model test's one-second bound end as a known shape filed under the open timing item of architecture.md section 12, counted against a nightly ceiling of 2, so that an isolated starved call no longer stops the PR queue while a surge of them, a larger overrun or an overrun of a call with a timeout still does, and leaves the 1.0 s bound itself unchanged everywhere."
spec_status: Draft
depends_on: [SPEC-099]
---

## Overview

Every call the model test makes must return within its own timeout plus `EPSILON`, one second.
That bound gates the default suite. It also runs inside every item of the nightly soak, where a
failure turns the night red and stops the PR queue until a pull request files it (SPEC-099). On a
loaded 4-CPU runner a call that returns at once has been measured taking 1.029 s to 1.263 s. The
night of 2026-11-27 failed this way on one item in 15,000, and that night had to be filed by hand
under §12's open item *Two timing tests fail `test (py3.12)` on a loaded 4-CPU runner*. Every
remedy that read the kernel's run-queue counters was measured and rejected (§12 says why). On
2026-11-27 Andrew decided what the bound means in the soak, and on 2026-11-29 he asked for it as a
spec of its own:

> "In the nightly soak a small overrun becomes a known shape under a nightly ceiling, so an
> isolated overrun no longer stops the PR queue and many still do. The 1.0 s bound stays as it is
> everywhere, which keeps stall detection sharp, but the gating CI job can still flake under load."

He has also said that a soak which keeps failing will be removed. So the aim is a soak that goes
red only on something worth his attention. A starved call is not worth it; a stall the library
adds is, and so is a surge of starved calls, which may be a stall behind an old name. This spec
makes a small overrun of a call given no timeout read as a known shape in a soak item, under a
nightly ceiling. Everything else stays as it is: the bound, the gating items, and the PR queue's
code. The library does not change. The audit's scope is frozen (2026-11-18), and Andrew gave his
yes to this spec specifically.

## Scope

### In Scope

- `_interleaving`'s bound check reads every call, and when any is over its bound it raises the
  same message as today, carried by an `AssertionError` subclass that also holds every over-bound
  call (FR-001).
- A soak item whose only gating failure is a small overrun of calls given no timeout ends as the
  known shape `starved-instant-call` (FR-001). The test lives in `tests/soak_verdict.py` and the
  row in `tests/soak_known.py` (FR-002).
- The shape's nightly ceiling, 2, in `tests/soak_ceilings.py`. The report needs no code change to
  count it, and its corpus proves that (FR-003).
- The fixture corpus, the planted stall, the report's rows, the future-edit scenarios and the
  mutants (FR-004).
- The record: §12's timing item narrowed, SPEC-099's superseded markers, `PROTOCOL.md`, the two
  decisions, and the docstrings and the workflow comment that say otherwise (FR-005).

### Out of Scope

- **Any change under `src/`.** The library is unchanged.
- **`EPSILON`'s value.** It stays 1.0 s in every check of the model test. `OVERRUN_LIMIT` is not
  `EPSILON`, and nothing here reads one in place of the other.
- **The gating CI job and the wiring items.** `test (py3.12)` and `test (py3.13)` run the gating
  model items, and they still hold the 1.0 s bound strictly, so they can still flake on a loaded
  runner, by Andrew's choice. So can the three `test_the_soak_is_wired` items, which run
  `_interleaving` without the soak's verdict. §12's timing item keeps that half open (FR-005).
- **The sequential half and the forked child's bound** (`_drive`, `_fork_step`). They call
  `_bounded` as today, with the same outcome and message.
- **Kernel run-queue counters** (`schedstat`). §12 records them as measured untruthful on the
  kernel tried: a sleeping thread's whole sleep was sometimes counted as waiting for a CPU.
- **The load average as a condition.** The soak's own `-n 12` keeps the 4-CPU runner loaded: the
  median 1-minute load was 16.5 to 21.9 in the unburned measurement runs, and 27.2 to 27.5 in the
  two burned ones (*Evidence*). So a load threshold would separate nothing. `_machine`'s docstring also rules out load as an excuse. The
  load average stays in the message for a reader.
- **Fewer soak workers.** §12 measured it once, and it said nothing either way.
- **Calls with a budget.** An over-bound call whose budget is above zero fails at any size. No
  measured starvation put one more than 0.3 s past its budget (*Evidence*).
- **`scripts/pr-queue/queue.sh` and `scripts/pr-queue/pre-push`.** A night within its ceilings
  concludes `success`, which the queue already reads as not blocking, so neither changes, and
  `pr-queue-test.sh` and `pr-queue-soak-test.sh` are not owed.
- **`docs/invariants.md`.** Invariant 3's *Guarded* sentence on the model test says that only the
  default seed range gates, and invariant 5's sentence on the soak says that a shape an open item
  records reads as known. Both stay true, so the page is unchanged.
- **The unforced double close** met in dispatch 46278679236 (`[deliver-seed73900]`). It belongs to
  SPEC-108's session.

---

## Functional Requirements

Line numbers are at `72c5001f`.

### FR-001: A soak item whose only gating failure is a small overrun of calls given no timeout ends as a known shape

#### Description:

**The bound check reads every call.** Today `_interleaving` ends its gating `try` block with
`worst = max(_bounded(call, picture) for call in ledger.calls)`
(`tests/test_invariants_model.py:1276`). It raises at the first over-bound call in ledger order.
That line becomes a call to `_check_bounds(ledger.calls, picture)`. The function evaluates every
call and returns the worst `elapsed - budget` when none is over its bound. When any is over, it
raises `_OverBound`, an `AssertionError` subclass:

- its message is the text `_bounded` builds today for the first over-bound call in ledger order;
- it chains that call's `Stalled` or `BoundExceeded`, as `_bounded` does with `from exc`;
- `calls` holds every over-bound call, in ledger order.

The gating item `test_the_accounting_identity_holds_under_every_interleaving` and the three
`test_the_soak_is_wired` items run `_interleaving` with no soak verdict. For them nothing changes:
the same outcome, the same message, and the 1.0 s bound. The other five wiring items make no
bounded call.

**Why only the bound.** The bound check is the last assertion of the gating `try` block. It comes
after every other gating assertion (`:1251-1275`) and after the soak has judged the close count
(`:1224`). So when the bound fails, every other gating assertion has passed. When any other
gating assertion fails, it fails first and is a plain `AssertionError`, which is never read as an
overrun. The type decides, not the message text.

**The shape.** In a soak item, `_OverBound` reads as the known shape `starved-instant-call` only
when all of these hold:

- every over-bound call has budget `0.0`, a call given no timeout, which `check_call` raises as
  `Stalled`;
- every over-bound call's elapsed time is at most `EPSILON + OVERRUN_LIMIT`, 1.5 s, inclusive;
- the soak's own close-count verdict is clean, or `explain_run` gives every finding a known shape.

The item then ends as the non-strict expected failure that known items already end in (SPEC-099
FR-002):

- the reason's first line is `soak_verdict.reason` over the close count's shapes, in
  `explain_run`'s order, followed by the overrun row, each shape named once. On its own it reads
  `known soak finding: starved-instant-call (§12: <the timing lead>)`, where the lead is the row's
  `item`, quoted in FR-002;
- the bound's message follows the reason, and then the soak's report when the close count found
  something;
- the `soak_known` property names the same shapes, comma-joined, in the same order.

Anything else fails as today and carries what it carries today: the bound's message, the soak's
report as a note when the close count found something, and the re-run note. That covers:

- an over-bound call whose budget is above zero, at any size;
- a call given no timeout that ran past 1.5 s;
- an overrun beside a close-count finding with no known shape, `untaken` included.

**Where the check sits.** `_soak_item` (`:1318`) catches `_OverBound` outside
`_rerun_on_failure`, for the reason SPEC-099 gave: inside it, an expected failure would be caught
as a `pytest.fail` exception and given a re-run note. A failure that does not read as known is
re-raised as the same exception object, so its notes survive.

**The limit's derivation: 0.5 s past the bound.**

- **What starvation measured on an unburned runner.** The one real overrun went 0.029 s past the
  bound, on night 45975518690. No other unburned run on the real runner had a call over the
  bound, the slow-mode dispatch 46279947238 included (*Evidence*).
- **What it measured under artificial load.** Two dispatches added busy loops beyond any real
  night. 46278694154 ran beside 8 of them, and 14 items went over the bound, at most 0.439 s past
  it. 46279952211 ran on a slow-mode runner beside 4 of them, and 28 items went over, at most
  0.880 s past it: 13 at or under 0.5 s and 15 past it. Elsewhere, §12's container reproduction
  overran by 0.263 s (1.263 s), and `_machine`'s docstring records about 0.35 s on macOS at loads
  of 81 to 112.
- **What the bound must still see.** The shortest stall the library can add to a call given no
  timeout is the 2.0 s closer grace (`DEFAULT_CLOSER_GRACE`, `src/log_foundry/_lifecycle.py:55`).
  The `EPSILON` decision calls it the shortest self-wait the cells must see. On a call given no
  timeout it lands at least 1.0 s past the bound.
- **Why 0.5.** The most starved overrun measured, 0.880 s under artificial load, is still short of
  the 1.0 s past the bound that a closer-grace stall would show. So no limit under 1.0 s excuses
  such a stall, and 0.5 s keeps a gap of 0.5 s below it.
- **The trade.** On a runner that starved, an item between 0.5 s and about 0.9 s past the bound
  fails outright, and so does the night. That is what Andrew's "many still do" intends.
- **The shorter fixed waits.** The library's shorter fixed waits already fit inside `EPSILON` and
  pass today. These are the drain thread's 0.05 s `_SWEEP_WAIT` (`src/log_foundry/worker.py:119`),
  a take's 0.1 s `_CLOSING_TAKE_WAIT` (`src/log_foundry/_diag.py:189`), and `HTTPSink`'s 0.1, 0.2
  and 0.4 s backoff, which the model patches out.

**Why only calls given no timeout.** The eight measurement dispatches ran 120,000 items, the
burned ones included. In them, 401 calls ran more than 0.3 s past their budget, and every one had
budget 0.0. No call with a budget did.

**What stays as it was, by Andrew's choice.** The gating CI job, `test (py3.12)` and
`test (py3.13)`, still holds the 1.0 s bound strictly and can still flake under load.

#### Acceptance Criteria:

- [ ] `_check_bounds` over calls none of which is over its bound returns the same worst margin
      that `max(_bounded(...))` returns over them (invariant 3).
- [ ] Over calls with at least one over its bound, `_check_bounds` raises `_OverBound`. Its
      message equals `_bounded`'s message for the first over-bound call in ledger order, apart
      from the load-average clause, which matches `load average [0-9.]+ / [0-9.]+ / [0-9.]+ on
      \d+ CPUs`. Its `calls` is every over-bound call, in ledger order (invariant 3).
- [ ] A soak item whose only gating failure is calls with budget 0.0, each at most 1.5 s, and
      whose close count is clean ends `xfailed`. Its reason's first line is
      `known soak finding: starved-instant-call (§12: <the timing lead>)` and its `soak_known`
      property is `starved-instant-call` (invariant 3).
- [ ] The same item with the close count's findings all known ends `xfailed`, and its reason and
      property name each close-count shape and `starved-instant-call` once (invariant 3).
- [ ] The soak item fails, with the bound's message as `str(exc)` and the re-run note among its
      notes, in each of these cases (invariant 3):
      - a call given no timeout past 1.5 s;
      - any over-bound call with a budget above zero;
      - over-bound calls of which any one is outside the shape;
      - an overrun beside a close-count finding with no known shape, which also carries the
        soak's report as a note.
- [ ] A gating assertion other than the bound fails the soak item with its own message. So does
      a plain `AssertionError` whose text is a bound message. Neither reads as an overrun
      (invariant 3).
- [ ] The gating item, given a call with budget 0.0 that took about 1.1 s, still fails, with the
      message `_bounded` builds for that call; `EPSILON` is still 1.0 (invariant 3).

### FR-002: The shape lives where a clearing pull request cannot widen it

#### Description:

`tests/soak_known.py` is a clearing file (SPEC-099 FR-006), so it holds only the row. That is the
data a clearing pull request may write:

```python
STARVED_INSTANT_CALL = Known(
    "starved-instant-call",
    "Two timing tests fail `test (py3.12)` on a loaded 4-CPU runner",
    "overrun",
)
```

The lead is §12's timing item verbatim and unchanged, which `FILED_NIGHTS` already names for
`45975518690-1`. `Known.predicate` becomes optional, `None` by default, and is `None` for the
overrun kind. `KNOWN` gains the row.

`tests/soak_verdict.py`, which is not a clearing file, holds:

- `OVERRUN = "overrun"`, the kind;
- `OVERRUN_LIMIT = 0.5`, with its derivation in its docstring;
- the whole test, as `explain_overrun(over_bound, known=KNOWN) -> Known | None`. It returns the
  first row of `known` whose kind is `OVERRUN` when `over_bound` is not empty and every call in it
  has budget `0.0` and `ended - began <= EPSILON + OVERRUN_LIMIT`. Otherwise it returns `None`. It
  never reads a row's predicate.

So the budget, the size and the quantifier are out of a clearing pull request's reach.

**The two readings stay apart.**

- `KINDS` stays `("repeat", "late-write")`, so `explain` over sink signatures never reads an
  overrun row, and a sink-kind row whose predicate is `None` explains nothing rather than raising.
- An overrun is never explained by a sink-kind row, because `explain_overrun` reads only rows of
  kind `OVERRUN`.
- `untaken` stays never honoured.

Neither `tests/soak_verdict.py` nor any test imports `STARVED_INSTANT_CALL` by name. Each finds
the row by kind or by name at test time, as `_live_row` does. So the spec that closes the timing
item can delete the row and its ceiling without failing a module's collection.

**The exposure that remains**, stated as SPEC-099 states its own. A clearing pull request could
add a second overrun row, or one naming another open item after the timing item closes. It cannot
change what reads as an overrun, only the item the overrun is filed under. A row it adds reads
`UNMEASURED_CEILING`, 3, and is added only once Andrew has answered that night's escalation.

**A row's life.** The existing open-item check, `test_every_known_shape_names_an_open_item`,
reads every `KNOWN` row, so it covers this one. When the timing item leaves `### Open`, the row
fails the default suite, and the spec that closes the item removes the row and its ceiling. From
then on a small overrun fails as it did before this spec.

#### Acceptance Criteria:

- [ ] `KNOWN` holds a row named `starved-instant-call`, of kind `overrun`, with `predicate is
      None`. Its `item` equals `FILED_NIGHTS["45975518690-1"]` and is a lead under `### Open`
      (invariant 3).
- [ ] `tests/soak_known.py` defines no function and no numeric constant for the overrun row.
      `OVERRUN_LIMIT == 0.5` and `OVERRUN == "overrun"` are defined in `tests/soak_verdict.py`
      (invariant 3).
- [ ] `explain_overrun` returns the overrun row:
      - for one call of budget 0.0 at 1.2 s;
      - for one call of budget 0.0 at exactly 1.5 s.

      It returns `None` (invariant 3):
      - for a call of budget 0.0 at 1.501 s;
      - for a call of budget 0.2 s at 1.3 s, 0.1 s past its bound and under 1.5 s;
      - for no calls;
      - for a table with no overrun row;
      - for a table holding only a `late-write` row whose predicate holds for everything.
- [ ] `explain` over a `late-write` signature returns `[]` for a table holding only the overrun
      row, and its `None` predicate is never called (invariant 3).
- [ ] `test_a_row_of_another_kind_is_never_honoured` and `test_every_known_shape_names_an_open_item`
      still pass with the row in `KNOWN` (invariant 3).

### FR-003: The shape has a nightly ceiling of 2, and the report counts it per item

#### Description:

`tests/soak_ceilings.py` gains `"starved-instant-call": 2`, with its derivation in a comment on
the entry's own line, in the form `test_every_ceiling_names_a_row_and_carries_its_derivation`
holds: a measurement, a commit sha, and "x2 under, x3 over".

**The derivation.** Twelve unburned runs of the real `ubuntu-latest` runner were measured, each
of 15,000 items:

- nights 45793914793 (`eee6737d`), 45975518690 (`35b2f55d`, 1 item), 46131448283 (`da282e8b`) and
  46248424269 (`a03c1fa9`);
- dispatches on `main` 45625671047 (`eee6737d`) and 46081483295 (`da282e8b`);
- this spec's six unburned measurement dispatches on `measure/spec-109-overrun`, 46278679236,
  46278684162, 46278689074, 46279936615, 46279941674 and 46279947238.

Every run but 45975518690 had 0 items over the bound. So the most measured rate is still 1 item a
night. Doubled, that is 2 items, which stays under the ceiling; tripled, it is 3, which passes it.
The commits on the measurement branch are measurement-only and are never merged.

**The slow-mode runner.** Some runs land on a slower runner: their sessions took 749 to 1,030 s,
against about 410 to 560 s for the rest. The ceiling rests most on the two unburned slow-mode runs,
because they are the most starved real conditions measured. Dispatch 46279947238 (794 s, median
1-minute load 21.9) had 0 items over the bound. Night 45975518690 (768 s) had 1.

**The report needs no code change.** `scripts/model-soak-report.py` takes a known item's shapes
from its `soak_known` property as a set (`:244`) and counts each shape once per item (`:251`).
It reads the rows from `soak_known.KNOWN` and the ceilings from `ceiling_of` (`:260-261`). So an
item with 16 over-bound calls counts once. Two such items in a night exit 0. Three print
`Ceiling broken` and exit 1, so the job fails, and a scheduled night blocks the PR queue as
SPEC-099 FR-006 says. The floor is unchanged: an overrun item is an `xfail` that carries the
property and a reason starting `known soak finding:`.

**Both burned runs would fail the night**, which is "many still do". In 46278694154 all 14 items
were within the limit, so 14 would read as known, over the ceiling of 2. In 46279952211, 15 of the
28 items were past the limit and would fail outright. The 13 within it would read as known, still
over the ceiling.

**The queue's code does not change.** A night within its ceilings concludes `success`, which
`queue.sh` already reads as a verdict that does not block. So `queue.sh` and `pre-push` are left
alone, and `pr-queue-test.sh` and `pr-queue-soak-test.sh` are not owed.

#### Acceptance Criteria:

- [ ] `CEILINGS["starved-instant-call"] == 2`, and
      `test_every_ceiling_names_a_row_and_carries_its_derivation` passes over the live file
      (invariant 3).
- [ ] Over the live rows and ceilings, the report exits 0 for 2 items whose property is
      `starved-instant-call` and prints `2 x starved-instant-call, ceiling 2`. For 3 such items it
      exits 1 and prints `Ceiling broken:** starved-instant-call held 3 items, ceiling 2`
      (invariant 3).
- [ ] An item that carries both a late-write shape and `starved-instant-call` counts once toward
      each shape's total (invariant 3).
- [ ] `git diff origin/main...HEAD -- scripts/pr-queue/queue.sh scripts/pr-queue/pre-push
      scripts/model-soak-report.py` is empty on the build's branch (invariant 3).

### FR-004: The verdict's own proof: a fixture corpus asserting the reason, a planted stall and its mutants

#### Description:

This is a gate, so every check in the new verdict owes a case that asserts its reason and a mutant
that the case reddens. A case asserts the reason or the message, never only the outcome. Each
case runs through `_ending`, so an `xfail` cannot escape and mark the test itself.

**The stand-in corpus**, through `_soak_item(..., run=<stand-in>, known=<fixture table>)`. The
stand-in sets `soak.judged` and `soak.report`, then raises `_OverBound`. It builds the message
with `_check_bounds` over the calls it is given, or it raises a plain `AssertionError`, as each
case says. The fixture table holds an overrun row with a fixture lead and the existing fixture
late-write row. The finite-budget case uses a budget of 0.2 s at 1.3 s because it is over its
bound and still under 1.5 s, so only the budget test fails it; a 0.5 s budget is over its bound
only past 1.5 s, where the size test fails it too and the budget test's mutant would survive.

| Case | Ends | Asserted |
|---|---|---|
| a call of budget 0.0 at 1.2 s | `xfail` | the reason's first line names the overrun row once; the property is its name |
| a call of budget 0.0 at exactly 1.5 s | `xfail` | as above |
| a call of budget 0.0 at 1.501 s | fails | `str(exc)` names `Stalled:info` and `1.501 s` |
| a call of budget 0.0 at 2.0 s, a closer-grace stall | fails | `str(exc)` names `2.000 s` |
| a call of budget 0.2 s at 1.3 s, 0.1 s past its bound and under 1.5 s | fails | `str(exc)` names `BoundExceeded:` |
| two calls of budget 0.0, the first at 1.2 s and the second at 1.6 s | fails | `str(exc)` names the first; `exc.calls` holds both |
| an overrun beside a known close-count finding | `xfail` | the reason and property name both shapes, once each |
| an overrun beside an unknown close-count finding | fails | the notes carry the soak's report and `Re-run it alone:` |
| an overrun beside an `untaken` sink | fails | as above |
| a plain `AssertionError` with SPEC-099's `_GATING` text (invariant 2) | fails | `str(exc) == _GATING`; no `soak_known` recorded |
| a plain `AssertionError` whose text is a bound message | fails | that text; no `soak_known` recorded |
| no over-bound call and a clean close count | clean | nothing recorded |

**A planted real stall.** Three real `_interleaving` runs each plant a wrapper on
`log_foundry.api._note_orphan_emit`, the private function every orphan `info()` runs through. The
wrapper holds its first call on a timed `threading.Event().wait` before calling through, with no
library lock held, so the run cannot hang. Each run asserts that the plant fired exactly once.
Around a close-count finding the hold itself may cause, the fixture table carries `repeat` and
`late-write` rows whose predicates hold for everything, so that the bound alone decides each
soak run:

- **soak, held 2.5 s:** the elapsed time is at least 1.0 s past the limit, and the soak item fails
  with `Stalled:info` in its message;
- **soak, held 1.1 s:** the item ends known, naming the fixture overrun row. The hold sits 0.1 s
  past the bound and leaves 0.4 s below the limit for the runner's own starvation. In 120,000
  measured items of 242 calls each, burned runs included, a call ran more than 0.3 s past its
  budget 401 times;
- **gating path, `soak=None`, held 1.1 s:** it fails with `_bounded`'s message, and `exc.calls`
  includes an `info` call of at least 1.1 s.

**The report's rows**, in `tests/test_model_soak_workflow.py`'s corpus:

- 2 overrun items over the live rows and ceilings: exit 0;
- 3 overrun items: `Ceiling broken`, exit 1;
- an overrun `xfail` with the reason but no `soak_known` property: `1 soak items were skipped`,
  exit 1.

The first two read the live row and ceiling. They are the report's proof of this row, so they are
named among the timing item's live-content tests below.

**The future edits**, in `tests/test_soak_future_edits.py`:

- `SPEC_099_TESTS` gains the stand-in corpus's item. The tests that read no live content and run
  a real interleaving, which are the planted stall's, stay out of the nested runs to bound their
  cost.
- A clearing pull request's edits still pass.
- A new scenario closes the timing item. It strikes the item, moves it under `### Resolved`, and
  removes its row and its ceiling, each located structurally and each asserting that it changed
  something. Its run fails exactly a named set: the report's two live rows, the test of FR-002's
  first criterion, which reads the live row by name, and the scenario's own test, whose job is the
  live item.
- The clearing scenario's expected failures become the union of the live-content sets of every
  item already closed in the copy, not only the orphan item's.

**The mutants.** One each, and each is reddened by the named case:

| Mutant | Reddened by |
|---|---|
| the budget-zero test removed | the 0.2 s-budget case |
| `<=` made `<` in the size test | the exactly-1.5 s case |
| `OVERRUN_LIMIT` removed from the size test | the 1.2 s case |
| the limit widened to 1.0 s | the 2.0 s case |
| the every-call quantifier made `any` | the two-calls case |
| `_OverBound.calls` holding only the first over-bound call | the two-calls case |
| the clean-or-known condition removed | the unknown close-count case |
| the kind lookup dropped, so any row explains | `explain_overrun`'s late-write-only table |
| `_soak_item` catching `AssertionError` in place of `_OverBound` | the bound-text plain `AssertionError` case |
| the overrun ceiling raised from 2 to 3 | the report's 3-items row |

#### Acceptance Criteria:

- [ ] Every row of the stand-in corpus passes. Each asserts its ending and the text the table
      names (invariant 3).
- [ ] The planted stall held 2.5 s fails the soak item naming `Stalled:info`. Held 1.1 s, the soak
      item ends `xfailed` naming the overrun row, and the gating path fails with `_bounded`'s
      message. Each run asserts that the plant fired once (invariant 3).
- [ ] The report's three rows pass with the exit status and text above (invariant 3).
- [ ] `tests/test_soak_future_edits.py` passes. The clearing scenario fails no test while the
      timing and orphan items are open. The timing closure fails exactly its named set
      (invariant 3).
- [ ] Each mutant in the table is planted once and reddens its named case, and each is reverted.
      The build's pull request body lists each mutant with the case that reddened it
      (invariant 3).

### FR-005: The record says a small overrun in the soak is known, and what is still open

#### Description:

**§12's timing item** is narrowed, kept open, and its lead is unchanged.

- **The soak half is answered by SPEC-109:** the limit and its derivation, the ceiling, and the
  numbers. That replaces the sentence that no row may excuse the gating bound inside a soak item
  (`docs/architecture.md:2201-2203`). It also replaces the closing paragraph's "a decision about
  what this bound means on a loaded runner" for the soak.
- **What remains is the gating half.** The default suite's gating model items and the three
  `test_the_soak_is_wired` items, which run in the soak's job, still hold the 1.0 s bound strictly
  and can still fail on a loaded runner.
- **What would close it** is a remedy for those items that keeps a real stall visible, or a
  decision recorded as a Known Constraint that the gating job may flake under load.
- **The item's counts are corrected.** It says the soak's eight wiring items hold the bound. Three
  of them make bounded calls.

**SPEC-099 gains a superseded marker at each sentence that still says a gating failure in a soak
item is never excused as known.** Each marker is a short blockquote saying what changed, that
SPEC-109 changed it, and where the decision lives. Grep finds these sites at `72c5001f`, and the
build greps again rather than trusting this list:

- *Out of Scope*'s "FR-002 never excuses a gating assertion, so a gating failure in a soak item
  stays red" (`:81-82`);
- FR-002's "any gating assertion `_interleaving` makes" (`:279`);
- FR-002's first criterion's "or any gating assertion failure ends `failed`" (`:354`);
- FR-003's "a gating failure in a soak item" among the reasons pytest exits non-zero (`:489`);
- FR-005's restated *Do NOT build* "a gating assertion excused as known" (`:672`);
- FR-006's "A finding no row can explain, such as a gating failure, is filed the same way" (`:872`).

The frontmatter's description and the Evidence sections are left as they are: the first is the
spec's one-line identity, and the second is a record of what was measured.

**`scripts/pr-queue/PROTOCOL.md`'s soak section** (`:280`, "A finding no row can explain, a
gating failure among them, is filed the same way") states the exception. A small overrun of calls
given no timeout is the known shape `starved-instant-call` under its ceiling. A night over that
ceiling, or an overrun past the limit or of a call with a timeout, is filed with its
`FILED_NIGHTS` entry and no row change.

**The two decisions.**

- *The model gates its close count only where one caller makes it exact, and soaks it under
  concurrency every night* is rewritten in place. Its fence and body gain the exception. Its *Do
  NOT build* "a gating assertion excused as known" becomes "a gating assertion other than
  SPEC-109's small overrun excused as known; an overrun of a call with a timeout excused at all".
  It gains a dated History entry, `2026-11-29`: **Reversed in part** by SPEC-109.
- *A red adversarial cell is pinned to its open item at its exact verdict, and a pin moves only
  after the owner hears why* gains, with a History entry **Refined**, that `EPSILON` is unchanged.
  The soak's `OVERRUN_LIMIT` is not `EPSILON`, and it changes only by revising SPEC-109 too.

**The docstrings and the comment that say otherwise:**

- `tests/test_invariants_model.py`'s module docstring: its soak paragraph ("anything else fails")
  and its bound paragraph;
- `_machine`, which keeps its rule that the bound is never widened and adds that the soak reads a
  small overrun as a known shape after the bound has failed;
- `_soak_item` ("a gating failure is never excused as known") and
  `test_a_gating_failure_in_a_soak_item_is_never_excused`. That test is renamed
  `test_a_gating_failure_other_than_a_small_overrun_is_never_excused`, and its entry in
  `SPEC_099_TESTS` is renamed with it;
- `tests/soak_verdict.py`'s and `tests/soak_known.py`'s module docstrings;
- `tests/test_soak_future_edits.py`'s module docstring, which names only the orphan closure;
- `.github/workflows/model-soak.yml`'s header comment ("Anything else turns the run red", `:7`).

#### Acceptance Criteria:

- [ ] §12's timing item is under `### Open` with its lead unchanged. It names SPEC-109 as
      answering the soak half, states the gating half as open with what would close it, and
      says that three wiring items make bounded calls. This FR serves no invariant: it is the
      record.
- [ ] `git grep -n -i -E "gating failure|gating assertion"` in SPEC-099 finds no site that says a
      gating failure in a soak item is never excused unless a SPEC-109 marker blockquote follows
      it.
- [ ] `PROTOCOL.md`'s soak section names `starved-instant-call`, its ceiling, and how a night over
      the ceiling or the limit is filed.
- [ ] The soak decision's fence and *Do NOT build* state the exception, and its History opens
      with `2026-11-29` and **Reversed in part** by SPEC-109. The pin decision's History has a
      **Refined** entry saying that `EPSILON` is unchanged and that `OVERRUN_LIMIT` is not
      `EPSILON`.
- [ ] No docstring in `tests/` and no comment in `.github/workflows/model-soak.yml` still says,
      without the exception, that a gating failure in a soak item is never known or that
      anything else turns the run red; `sh scripts/docs-lint.sh` and
      `test_the_record_no_longer_says_the_soak_runs_only_on_request` stay green.

---

## Data Model

```python
# tests/test_invariants_model.py
class _OverBound(AssertionError):
    """A run's calls over their bound: the first one's message, and every one of them."""
    calls: tuple[Call, ...]   # every over-bound call, in ledger order

# tests/soak_known.py (a clearing file)
@dataclass(frozen=True)
class Known:
    name: str
    item: str
    kind: str                 # "repeat", "late-write" or "overrun"
    predicate: Callable[[Sequence[SinkEvent], Closes], bool] | None = field(
        default=None, compare=False
    )                         # None for the overrun kind

# tests/soak_verdict.py (not a clearing file)
OVERRUN: str = "overrun"
OVERRUN_LIMIT: float = 0.5    # seconds past EPSILON; not EPSILON

# tests/soak_ceilings.py
CEILINGS["starved-instant-call"] = 2
```

---

## API / Interface Contract

```python
# tests/test_invariants_model.py
def _check_bounds(calls: Sequence[Call], where: str) -> float:
    """Every call's bound; the worst margin, or _OverBound naming the first over-bound call."""

# tests/soak_verdict.py
def explain_overrun(over_bound: Sequence[Call], known: Sequence[Known] = KNOWN) -> Known | None:
    """The first OVERRUN row when every call has budget 0.0 and elapsed <= EPSILON + OVERRUN_LIMIT."""

# In _soak_item, outside _rerun_on_failure:
table = soak_known.KNOWN if known is None else known
try:
    with _rerun_on_failure(request, seed, concurrent=True, soak=True):
        interleave(seed, form, monkeypatch, capfd, soak)
except _OverBound as exc:
    row = soak_verdict.explain_overrun(exc.calls, table)
    shapes = soak_verdict.explain_run(soak.judged, table) if soak.report else []
    if row is None or (soak.report and not shapes):
        raise
    record_property(SOAK_KNOWN, ",".join(s.name for s in [*shapes, row]))
    pytest.xfail(...)   # reason over [*shapes, row], the bound's message, the soak's report
_soak_verdict(soak, request, seed, record_property, known)
```

## File & Folder Structure

```
tests/
├── test_invariants_model.py     # _OverBound, _check_bounds, _soak_item, the corpus, the plant
├── soak_known.py                # Known.predicate optional; STARVED_INSTANT_CALL in KNOWN
├── soak_verdict.py              # OVERRUN, OVERRUN_LIMIT, explain_overrun
├── soak_ceilings.py             # "starved-instant-call": 2
├── test_soak_known.py           # explain_overrun's corpus
├── test_model_soak_workflow.py  # the report's three rows
└── test_soak_future_edits.py    # the timing closure, the clearing union
docs/architecture.md             # §12's timing item narrowed
docs/specs/SPEC-099-nightly-model-soak.md   # superseded markers
docs/decisions/working-rules/    # the two decisions
scripts/pr-queue/PROTOCOL.md     # the soak section
.github/workflows/model-soak.yml # the header comment
```

## Implementation Phases

One pull request. It changes `tests/soak_*.py`, so its own `Model soak` job runs seeds 0 to 99 on
the branch (SPEC-099 FR-003), and it touches nothing under `scripts/pr-queue/` but `PROTOCOL.md`.

### Phase 1: The mechanism (FR-001, FR-002, FR-003)

- `_OverBound` and `_check_bounds` in place of the `max(_bounded(...))` line.
- `Known.predicate` optional, `explain`'s `None` guard, the `STARVED_INSTANT_CALL` row in
  `KNOWN`.
- `OVERRUN`, `OVERRUN_LIMIT` and `explain_overrun` in `tests/soak_verdict.py`.
- `_soak_item`'s catch and the known ending.
- The ceiling and its derivation comment. The report's code is unchanged.

### Phase 2: The corpus and the mutants (FR-004)

- The stand-in corpus, `explain_overrun`'s corpus, the planted stall and the report's three rows.
- The timing closure scenario and the clearing union in `tests/test_soak_future_edits.py`.
- Each mutant planted once, reddened by its case and reverted, with the list kept for the pull
  request body.

### Phase 3: The record (FR-005)

- §12's timing item, SPEC-099's markers, `PROTOCOL.md`, and the two decisions with their
  History.
- The docstrings, the renamed test, and the workflow's header comment.

## Evidence

**The measurement method.** The branch `measure/spec-109-overrun` recorded three JUnit properties
on each soak item:

- every call's `elapsed - budget` above 0.3 s;
- the item's worst margin;
- the 1-minute load.

It uploaded `soak.xml`. Its commits are measurement-only and are never merged. Each dispatch ran
15,000 items.

| Run | Runner and extra load | Session | Worst margin | Over the bound |
|---|---|---|---|---|
| 46278679236 | unburned | 513 s | 0.664 | 0 |
| 46278684162 | unburned | 537 s | 0.901 | 0 |
| 46278689074 | unburned | 562 s | 0.724 | 0 |
| 46279936615 | unburned | 541 s | 0.733 | 0 |
| 46279941674 | unburned | 463 s | 0.838 | 0 |
| 46279947238 | unburned, slow mode | 794 s | 0.851 | 0 |
| 46278694154 | 8 busy loops | 628 s | 1.439 | 14 items, 16 calls, at most 0.439 s past |
| 46279952211 | 4 busy loops, slow mode | 1,030 s | 1.880 | 28 items, 42 calls, at most 0.880 s past |

- **The load.** The first three unburned runs' median 1-minute load was 16.5 to 17.9. The
  slow-mode unburned run's median was 21.9, with a maximum of 25.0. The 8-loop run's median was
  27.2, with a maximum of 29.8. The 4-loop slow-mode run's median was 27.5, with a maximum of 29.9.
- **The burned items' largest overrun past the bound**, one per item, sorted:
  - 46278694154: 0.024 0.039 0.05 0.05 0.06 0.087 0.107 0.12 0.182 0.26 0.29 0.325 0.333 0.439;
  - 46279952211: 0.031 0.065 0.067 0.139 0.167 0.247 0.276 0.312 0.315 0.323 0.343 0.44 0.494
    0.511 0.528 0.535 0.553 0.561 0.582 0.629 0.64 0.665 0.669 0.704 0.741 0.742 0.865 0.88. That
    is 13 at or under 0.5 s and 15 past it.
- **Items with a worst margin over 0.7 s**, recorded for the first batch only: 0, 4 and 1 in the
  three unburned runs, and 27 in 46278694154.
- **Calls with a budget.** Over the eight runs, 401 calls ran more than 0.3 s past their budget,
  and every one had budget 0.0. In the first four runs these were 200 calls, each an `info` or a
  `span`.
- **The red conclusions.** The first three runs concluded red because the measurement script
  itself crashed after pytest. 46278679236 also carried an unforced double close,
  `[deliver-seed73900]`, which belongs to another session. 46279936615 concluded red on a new
  unforced double close, `[emit-seed91476]` (invariant 5), which also belongs to another
  session.

**The real nights and dispatches.**

- Night 45975518690 (attempt 1, `35b2f55d`) failed on `[emit-seed32163]`:
  `Stalled:span, own time 1.029 s against a budget of 0.000 s; load average 21.7 / 9.5 / 3.6 on 4
  CPUs`. It was filed as `45975518690-1` under the timing item. Its pytest session took 768.50 s
  (§12), in the slow-mode range.
- Dispatch 45625671047's session took 749.9 s (`scripts/model-soak-report.py`'s `WINDOW`
  comment), also in the slow-mode range.
- Nights 45793914793, 46131448283 and 46248424269, and dispatches 45625671047 and 46081483295,
  had no item over the bound.

**Elsewhere.**

- §12's container reproduction of a starved call took 1.263 s.
- `_machine`'s docstring records 1.03 to 1.35 s at loads of 81 to 112 on a 10-core macOS machine.
