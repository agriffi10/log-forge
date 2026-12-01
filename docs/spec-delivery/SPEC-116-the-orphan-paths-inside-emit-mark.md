# Completed Spec — SPEC-116: The Orphan Path's Inside-Emit Mark

## What was completed?

- **The mark** (FR-001), in `_lifecycle.py`: `_Mark`, `_enter_orphan` and `_leave_orphan`, which
  `api._log`'s orphan branch puts around its owed check and delivery, and `_flush_live_sink` around
  each sink flush, re-reading the owed record after the mark and skipping a sink a stop took.
  `Runtime._inside` (per thread, no lock, read through `marked_by`) and `Runtime._mark_waiters`
  join `_FORK_SKIP`; `_clear_after_fork` keeps only the forking thread's marks.
- **The take's order** (FR-002): the swap asks `Runtime.held` with the marks, `_close_owed` asks it
  without them and reads them itself through `marked_by`, and `_close_owed`, the swap's stale loop
  and its fenced branch re-read them after the withdrawal and put a marked sink back in
  the same section, with what lies beneath it.
- **Whose mark** (FR-003, FR-004): the caller's own mark is passed over and never waited for;
  another thread's is waited for by `_wait_for_marks` on a private `SimpleQueue`, within the call's
  one grace. `_Operation.exiting` decides the final take: `shutdown()` leaves a still-marked sink
  owed, the exit closes it (Andrew's ruling of 2026-12-01). At exit, marks on the exit's own
  thread, which can only be leaked ones, are ignored and the sink taken at once (first diff review).
- **#21** (FR-005): `_Operation.first_take`, `took` and `reached`, written by both branches of
  `_note_orphan_emit`, and a final pass that `_close_owed(only=…)` restricts to the reached sinks.
- **The record** (FR-006): the soak row `orphan-write-after-close`, its predicate and ceiling, the
  thirteen `LIVE_CONTENT_TESTS` and the pins `orphan-write-after-close` and `orphan-arm-in-close`
  retired (one pinned cell, 636 unpinned); a new pipeline decision and three rewritten in place;
  invariants 3, 4, 5, 6 and 12; §12 #20, #21 and #22 under *Resolved*, the new double-announcement
  item still under *Open*; a §13 bullet; the README; `docs/release-notes/v1.3.2.md`.
- **Beyond the spec's letter:** both swap takes put a taken sink back if an interrupt lands before
  the hand-off (Phase 1, found by `test_change_interrupts`); the plan review's N1 pops a sink the
  pass-over sets aside from `took`, and N2 keeps a no-worker stop undrained until its pass for a
  reached sink.

## What changed from earlier specs?

- SPEC-078 and SPEC-087: a take can now put back a sink for a mark, and `shutdown()` and the exit
  can spend the closer grace waiting on another thread's orphan call.
- SPEC-027 FR-004 and SPEC-068: the worker path still leaves a sink an expired drain thread is
  inside unclosed at exit; the orphan path closes it (invariant 6's recorded difference).
- SPEC-098: `rearm_if_released` re-arms nothing on the setter route now, and stays for the cede.
- SPEC-085 and SPEC-099: the late-write reproduction is unpinned, and the soak's `KNOWN` is
  `(STARVED_INSTANT_CALL,)`; `FILED_NIGHTS` keeps `46248424269-1`.

## Verification

- **Reddened per phase, and what was done.** Phase 1 (17): `test_change_interrupts[user]` (fixed in
  code, above); `test_child_sink_slots` (`_Mark` exempted); `test_lifecycle_races`' disposition
  table; `test_model_oracles`' reproduction check (a fixture pin); six
  `test_a_built_sink_written_after_a_release_is_closed_again` rows and three `_ROWS` rows of
  `test_reentrant_stop_signal` (to `emit close`, and 1/2→1/1, 2/2→2/1, 1/2→1/1 for
  `orphan-configure`, `orphan-shutdown`, `factory-orphan-configure`), its late-hand test
  (`refused=False`); `test_shared_sink_swap` and `test_shutdown_mid_swap` (re-arm made directly; A
  closed once at 2); `[flush-token]` carried to Phase 2, where the wait made it green. Phase 2 (1):
  an invariant citation of a Phase 3 file, moved there. Phase 3 (4): `_Operation.took` and
  `reached` exempted; three `_close_owed` doubles forward `only`, which then showed
  `test_a_withheld_no_worker_change_that_cedes_arms_the_holder` now meeting #21, its log moved
  after the stop; one `test_signal_handler_calls` watchdog flake under load, 5 of 5 serial passes.
- **Mutants**, each planted in one function and restored byte-exact, each reddening its named test
  with the named reason: M1 to M5b, M7, M8, M11 to M17, MN1 and MN2 on the first run. M6 (no tuple
  copy) survived until the growth test churned eight threads at a 1 µs switch interval, then died
  5 of 5. M9 (wait for no mark rather than the marks seen) survived one writer twice in three runs,
  so the test gained two writers 0.1 s apart, which killed it on 3 of 3. M10 (`drained` despite a
  seen mark) dies on the worker case; on the no-worker case it is equivalent, since a late worker
  may still come and the first pass is never the last there. From the first diff review: MR1
  (drop the exit's own-thread filter) leaves a sink whose mark leaked on the main thread unclosed
  at exit, `closes == 0`; MR-accept (refuse every reproduction pin) fails the roster's accepted
  fixture. The "no put with an empty table" half of the zero-lock test has no discriminating
  mutant: the waiter is removed before those rounds, so it cannot fail. The spec asked for it,
  and it costs nothing, so it stays. From the system-frame review: the `flush()` twin's skip moved
  from the owed record to `released`, and MF6 (skip on the owed record again) fails the new
  ceded-sink test while M17b (no skip) fails the S2 forced-order test; the review's `f1` is now
  `test_a_late_writer_that_missed_the_owed_record_rearms_and_is_closed_again`, which holds that the
  overlapping close finds the sink owed again and a later close follows the last write.
- **Names**, `pytest --collect-only` at `b3615b38` against `a92095fc`: the head loses exactly the
  thirteen (`test_closing_the_orphan_item_costs_only_its_own_rows_tests`, ten
  `test_the_late_write_predicate` ids and two record tests in `test_soak_known.py`) and gains 65,
  and the review rounds add three more (the leaked-mark exit, late-writer and ceded-flush tests),
  all in
  `test_orphan_mark.py`, `test_orphan_mark_wait.py`, `test_orphan_mark_final_pass.py` and the three
  `test_every_fork_collects_first` ids they add.
- **The mark's cost**, by `spec-116-mark-cost.py`'s method (`mark-cost-head.py`, kept with the
  session's notes): the build reported about 252 ns per entry and exit, about 3.1% of an orphan
  `info()`, at a load average near 24, on source unchanged from `7fa1422e` to `acef95f3`. That is
  twice the spec's 125 ns prototype. Re-run at `b3615b38`, Python 3.13.1, load near 33: 369 ns
  against 257 ns for `_note_orphan_emit` and 15.2 µs for `info()` (2.4%), 20 ns for the idle
  stop test. No quiet-machine figure exists on the head; the share, not the nanoseconds, compares.
- The exit-daemon test closed A exactly once with no write after the close, 3 of 3 at `b3615b38`.
- After the system-frame review's round, ruff, mypy, pytest (14234 passed), spec-lint, docs-lint
  and docstring-lint exit 0, and the model soak at seeds 0-99 ran 300 of 300 clean; at `b3615b38`
  pytest passed 14231;
  Python 3.12 passed in full (14229) at the source of `acef95f3`, before N1 and N2. Owed to CI:
  both matrix legs on the pushed head, and the nightly soak running with its row retired.

## For whoever lands second, SPEC-116 or SPEC-117

- FR-005's `asked = waited or stopping_worker is not None` in `_shutdown_worker` assumes a stopping
  worker is found only through `late_worker` or `op.publishing_worker`.
- The in-loop retake `_close_owed(op)` can now wait on marks, up to the closer grace, between
  `claim_stop()`, where SPEC-117 queues the sentinel, and `stop()`.
- `op.exiting` is set in the entry section after `claim_stop`, which must run no sink code on the
  stopping thread.

**Outcome.** SPEC-117 landed first and SPEC-116 second, squashed and rebased onto `c4f5d6ab` as
`0323292c`. All three notes were re-checked there and hold. The second was measured benign at T
of 0.5, 1, 3 and none: 0.505, 1.001, 2.002 and 2.005 s, with `unaccounted` 0. The combined sequence's system-frame review filed one item under §12, *A late
worker can be reported as timed out when nothing is wedged*. Combined gates at `0323292c`: full
pytest 14272 passed, and a model soak at seeds 0-499 ran 1500 of 1500 clean.

