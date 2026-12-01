# Completed Spec — SPEC-119: The Swap's Residual and Cede Cost

## What was completed?

- **The withheld arm** (FR-001), in `_lifecycle.py`: where a sink change a stop's take withheld
  used to arm the sink it installs, it records `_CloseRegistry.arm_withheld` instead, into the new
  `withheld` record (in `_FORK_SKIP`). The sink stays owed and owes no close of its own; the kept
  sinks the section cedes are recorded with it. `_Operation.withheld_entry` carries the marking
  take's entry. A cede of a withheld sink folds its members into the new holder.
- **Rule A, from premise P1**: the arm stands only while the marking take's close ran or is in
  flight. `_CloseRegistry.unclosed` is its one home and sets the new `_Close.unclosed`. Four
  no-close discharge sites call it: `put_back`, and `release()`'s refused, spared and no-thread
  branches. `release()`'s performed path is unchanged, and `_start_closer` and `_close_taken` have
  no site. `flush()` skips a withheld sink by reading the withheld record, not `released()`.
- **The writers** (FR-002). `_CloseRegistry.owed_ordinarily` is the lock-free check, and
  `rearm_if_released` and `_note_orphan_emit` read "owed and not withheld". The worker census
  found two attempt kinds in `Worker._emit`. The engine run reads `self.sink` once, and that one
  local is the sink the offer, the arm check, SPEC-120's `ToDeadline` and `package_graph` and
  `run_delivery` all use; on a miss it arms only a sink `read_deliver` says the engine will write.
  Each 1.x attempt arms the sink its own `sink = self.sink` read returned, and writes and judges
  that sink. The rebase over SPEC-120 had left that spec's own second read below the check, so the
  run was handed a re-read sink the check never saw; the second read is deleted, and
  `test_an_engine_batch_writes_the_sink_its_check_read` holds it.
- **The takes** (FR-003). `_close_owed`'s take, the stale loop and the fenced branch settle a
  withheld sink (`_CloseRegistry.settle`): its members are taken in its place and the sink is not
  closed. The model and soak record `ArmWithheld` and `Settle`, and `pair_takes` walks a settle as
  a put-back.
- **The cede's attach** (FR-004): `_cede_holders` reads the caller's wrappers once before the first
  section, and `_attach_ceded` attaches every ceded written member to its closest one
  (§12 #38). **The stale take** (FR-005) takes only the sinks in its pre-section snapshot (§12 #61).
- **The record** (FR-006). §12's four items are moved under *Resolved*, invariant 5's four
  exceptions are struck, the README and the pending `v1.3.2` notes are corrected, and the four
  SPEC-108 probes pass `only=` through. `test_concurrent_callers_over_seeds` now asserts its last
  caller's outcome, and a forced variant proves the refusal. New tests are in
  `tests/test_swap_residual.py`.
- **Premises.**
  - P1 fails as planned: `spec-119-p1_probe.py` (kept outside the repository, with the session's
    notes) measured `released` False and `closes == 0` after a GRACED marking take whose closer
    never starts. Rule A was built for it. P3's and P6's plugins and the mutation harness are kept
    there too (`spec-119-p3_plugin.py`, `spec-119-p6_plugin.py`, `spec-119-mutate.py`).
  - P2 is false as worded: a sink whose `emit` logs with no span already reaches
    `_note_orphan_emit` on the drain thread, and recurses into an absorbed `RecursionError`.
  - P3 holds: no wait under `_state._lock` across 355 tests at `-n 0`. P4 holds by reasoning,
    unmeasured (it is in `rearm_if_released`'s docstring). P5 holds: only
    `LOAD_FAST_LOAD_FAST` on 3.13.1, or two `LOAD_FAST` on 3.12.12, between `settle`'s two
    `DELETE_SUBSCR`s.
  - P6 holds: 3 marking discharges, each with `participants == 1`. A forwarded `register` joined
    by the marking take behaves as today's ordinary arm.
  - P7 holds: `ValueError` `_RELEASED_MEMBER`, A closed once. P8: the predicate roster walks
    `_lifecycle` and `decorator` only, and the check is classified at `owed_ordinarily` and
    `rearm_if_released`'s two reads. P9 to P11 hold.
  - P13 holds by reading (`read_deliver` returns `_probe(sink)[0]`). The one unsafe disagreement
    is guarded by arming after the run (M31), and the planned agreement test was not added.
- **Deviations.**
  1. `unclosed` takes `_state._lock`, one new lock site (the `LOCK_SITES_AT_BASE` row and its
     docstring).
  2. `_Close.unclosed` is a new attribute, for a change that decides after its marking take's
     closer never ran.
  3. The fenced branch keeps its common path. The withheld path is a separate `elif` with its own
     `pending` list, after the interrupt corpus found 4 unexcused rows in a first rewrite.
  4. `_attach_written` gained a `holders` parameter.
  5. The P13 guard is in `Worker._emit`.
  6. Two decision fences were trimmed under the 800-byte cap, and their body text was kept.
  7. Tests: the residual test runs on the worker branch only, and the non-forwarding joins call the
     existing test with `forward=False`. FR-005's two criteria are one parametrised test (10 runs),
     and several FR-003 tests build the arm with `_withhold`.
  8. `scripts/model-soak-report.py` wiring went from 9 to 11.
  9. `spec108_cede.py`'s `cede` wrapper takes `*folded`.
  10. Diff review frame 1, after the rebase over SPEC-120: the engine path's second `self.sink`
     read is deleted (above); a no-worker withheld cede's attach gains a test of its own
     (`test_a_no_worker_withheld_cede_attaches_a_member_armed_after_the_graph_read`); the
     lock-count test makes 1,000 real batches and counts `_state._lock` on the drain thread; and
     the last caller's refusal is compared against literal messages.
  11. Diff review frame 2 found the change sound, with one minor finding, hardened rather than
     filed. `_close_owed`'s settle of a withheld R left a change in flight that installs R
     unmarked, so that change armed R ordinarily and the next `shutdown()` closed R a second time
     at one write count (it needs an R `configure()` never stamped, since SPEC-112's refusal blocks
     the real route; `main` behaves the same). A settle now marks that change as a take of R would,
     with R's own last marking entry, so the change records a withheld arm and does not read it as
     unclosed (`test_a_settle_marks_the_change_that_installs_the_settled_sink`). The stale loop and
     the fenced branch mark nothing, since only a stop's take marks a change; a settle there of an
     R that another change in flight installs needs that change to run beside the swap past
     `config._sink_lock`'s wait and the refusal patched out, and behaves as `main` did.

## What changed from earlier specs?

- SPEC-108's kept arm is now a withheld arm, and its six cede-cost tests in
  `tests/test_shutdown_mid_swap.py` pin one close, not two. SPEC-101's swap-start attach is joined
  by an attach at every cede. SPEC-116's orphan owed check and `flush()` skip a withheld sink.
- New decision *A withheld arm owes its sink no close until a writer arms it…* (`pipeline/`).
  These four were refined in place, each with a 2026-12-01 History entry:
  - `pipeline/a-shutdown-waits-for-a-swap-in-flight…`;
  - `pipeline/a-swap-keeps-the-sinks…`;
  - `pipeline/one-lifecycle-owner…`;
  - `working-rules/the-model-gates-its-close-count…`.
- **Census dispositions** (FR-006's sites, re-swept on the head):
  - Decisions: rewritten as above.
  - `_lifecycle.py` docstrings (`_CloseRegistry`, `_FORK_SKIP`, `arm`, `cede`, `take`,
    `put_back`, `_swap_sink`, `_close_owed`, `_order_after`, `_lies_beneath`, `_attach_written`,
    `_note_orphan_emit`, `rearm_if_released`, `_flush_live_sink`, `_clear_after_fork`) and
    `Worker._emit`: rewritten to the withheld arm. Each surviving "still arms" sentence is followed
    by its SPEC-119 correction.
  - `soak_known.py` and `test_soak_known.py`: `FENCED_LEAD` is closed, and the planted tests are
    re-aimed at an open lead.
  - `test_shutdown_mid_swap.py` and the predicate-roster reasons: rewritten.
  - Rosters (`test_child_sink_slots`, `test_lifecycle_inventory`, `test_lifecycle_races`,
    `test_fork_roster`, `test_runtime_holder`, `test_worker_predicate_roster`) classify the new
    record, lock site and predicate.
  - The four probes, the README sentence and the `v1.3.2` notes: corrected.
- **§12 gained** the open item *An interrupt in `_close_owed`'s take section after its takes loses
  every sink it took*. It was found by reading, not measured, and is unfixed.
- **The SWAPPING sighting** on the loaded-run item, for the `seed3` flake: no difference between
  `7974ffa3` and `11508cdd`. Forced, they failed 36 and 46 of 1,800 (z = 1.1). The mechanism is the
  worker's 1.0 s timer emit landing between the configure bracket and the swap token. It is
  recorded and not fixed.

## Verification

| Gate (3.13.1 and 3.12.12) | Result |
|---|---|
| ruff, mypy, docstring-lint, spec-lint, docs-lint | exit 0 |
| pytest | exit 0, 14,341 passed |
| CI's `pytest --cov` | exit 0, 97% |
| model-soak pytest seeds 0–99, soak report | exit 0, wiring 11/11 |
| spec-lint-test | exit 0 on 3.13 |
| collect-only against `ba44aedb` (its tests equal `11508cdd`'s) | no test lost, 69 added, none renamed or retired |

| Probe, 5 runs per form | `11508cdd`, corrected wrappers | head |
|---|---|---|
| `spec108_residual_no_write.py` | exit 1 | exit 0 |
| `spec108_cede.py`, all four forms (no-worker with the log moved) | exit 1 | exit 0 |
| `spec108_joins.py` fenced / declined | exit 1 | exit 0 |
| `spec108_joins.py` noforward forms | exit 3 | exit 0 |
| `spec108_fork.py` | exit 0 | exit 0 |

**Mutation**: 35 mutants (M1–M34, with M28a and M28b), and all went red. The first run left two
survivors from weak tests, and `59d9e78b` strengthened both:
- M13: the `held` check read the just-taken member as held. The test now also asserts R settled.
- M24: the swap-start attach already covered a pre-read member. A new unit test holds the fold.

M28a was re-aimed from the wrong statement at the outcome capture. Per-mutant identities beyond
these are not recorded here. Not run: the integration suite.
