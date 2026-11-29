# Completed Spec — SPEC-109: A Small Timing Overrun in the Nightly Soak Is a Known Shape Under a Nightly Ceiling, and the 1.0 s Bound Is Unchanged

## What was completed?

- **A small overrun in a soak item is a known shape.** A soak item whose only gating failure is
  calls given no timeout, each returning at most `OVERRUN_LIMIT`, 0.5 s, past the 1.0 s bound
  (1.5 s in all, inclusive), with a clean or wholly known close count, ends as the non-strict
  expected failure `starved-instant-call`, filed under §12's timing item. A call with a budget
  fails at any size, and so does any other gating assertion. `EPSILON` is 1.0 s everywhere still,
  and the gating job and the wiring items are unchanged.
- **The mechanism.** `_check_bounds` in `tests/test_invariants_model.py` reads every call and
  raises `_OverBound`, an `AssertionError` with the same message and cause as before plus every
  over-bound call; the soak item catches it. A soak item failing on the bound therefore starts its
  crash line, its JUnit `failure message` and so the report's *New* line with
  `test_invariants_model._OverBound:` where they said `AssertionError:` (pytest's JUnit XML has no
  separate type attribute here), while the message after that prefix is byte-identical to
  before, so whoever files a night should match the message and not the prefix; a note before
  the re-run command lists every over-bound call and names what put the item outside the shape.
  The test of the shape is `explain_overrun` in
  `tests/soak_verdict.py`, beside `OVERRUN` and `OVERRUN_LIMIT`, outside the clearing files. The
  row `STARVED_INSTANT_CALL` in `tests/soak_known.py` is of kind `"overrun"` and carries no
  predicate; `Known.predicate` is now optional, and `explain` skips a sink-kind row with none.
- **The ceiling is 2 items a night** (`tests/soak_ceilings.py`), and the nightly report counts the
  row per item like any other.
- **The numbers it rests on.** The limit: the one overrun measured on an unburned runner went
  0.029 s past the bound (night 45975518690 at `35b2f55d`); two dispatches with artificial busy
  loops went at most 0.439 s and 0.880 s past it (46278694154 and 46279952211); the shortest stall
  the library can add to such a call, the 2.0 s closer grace, lands at least 1.0 s past it, so
  0.5 s leaves a gap of 0.5 s. The ceiling: twelve unburned 15,000-item runs on `ubuntu-latest`
  had at most 1 such item a night — night 45975518690 had 1, and six measurement dispatches of the
  library at `72c5001f` (46278679236, 46278684162, 46278689074, 46279936615, 46279941674 and the
  slow-mode 46279947238), nights 45793914793, 46131448283 and 46248424269, and dispatches
  45625671047 and 46081483295 had 0. Both burned runs would fail the night.
- **The proof.** A corpus asserting each ending by its reason (`tests/test_invariants_model.py`,
  `tests/test_soak_known.py`), a real stall planted in three real runs (held 2.5 s and 1.1 s in
  a soak item, 1.1 s in a gating one), the report's rows over the live ceiling
  (`tests/test_model_soak_workflow.py`), and a future-edit scenario that closes the
  timing item's gating half and requires the row to move to a soak-half item rather than end
  (`test_splitting_the_timing_item_keeps_the_row_open`, `tests/test_soak_future_edits.py`).
- **Deviations:** none from the reviewed spec.

## What changed from earlier specs?

- **SPEC-099's rule that no gating assertion is excused in a soak item** now has this one
  exception. Its decision is rewritten in place, **Reversed in part**: *The model gates its close
  count only where one caller makes it exact, and soaks it under concurrency every night*
  (`docs/decisions/working-rules/`). The pin decision records, **Refined**, that `OVERRUN_LIMIT`
  is not `EPSILON`. SPEC-099 carries a superseded marker at each sentence stating the old claim,
  and `scripts/pr-queue/PROTOCOL.md` and the `model-soak.yml` header state the exception.
- `test_a_gating_failure_in_a_soak_item_is_never_excused` is renamed
  `test_a_gating_failure_other_than_a_small_overrun_is_never_excused`.
- **§12's timing item is narrowed and stays open.** The soak half is answered; the gating half —
  `test (py3.12)`, `test (py3.13)` and the three bounded `test_the_soak_is_wired` items, which
  still hold the bound strictly and can flake under load — is what remains. The item's count is
  corrected: three of the eight wiring items make bounded calls.
  > **Superseded in part by SPEC-110:** the wiring set holds nine items, of which the same three make
  > bounded calls; the decision lives in
  > `docs/decisions/working-rules/the-model-gates-its-close-count-only-where-one-caller-makes-it-exact-and-soaks-it-under-concurrency-on-request.md`.
- **A new §12 item, found by the plan and not fixed:** `ceiling_findings` reads any 8 to 40 hex
  digits as the commit a ceiling was measured at, so a run id alone passes as one.
- Nothing under `src/` changed, so no release note is owed.

## Verification

`spec-lint`, `docs-lint` and the three soak test files green locally at completion. **Owed after
the merge:** a dispatched `Model soak` run on `main`, read and reported — its verdict, its known
counts per row against their ceilings and any `starved-instant-call` item.
