# Completed Spec — SPEC-108: A Sink Change a Shutdown Withheld Arms Nothing Where the Shutdown Saw Its Worker Retired

## What was completed?

- **The keyed withhold** (`src/log_foundry/_lifecycle.py`, nothing else in `src/`).
  `_Operation.withheld_saw` records the worker a marking `_close_owed` take read, only when
  `Runtime.live_worker` says it had already retired.
  - On the worker branch the arm moves below `joins` and is withheld where the take saw the
    retargeted worker retired, or the retarget declined.
  - On both branches a withheld change still arms when its section cedes a kept sink.

  A retired worker was claimed in the section that retired it, so it cannot write the sink again.
  The soak's order and its same-sink sub-path now close the installed sink once.
- **Two cede gaps of 1.3.0 are closed**: a no-worker change, and a worker-branch change after a
  `declined` retarget. Each ceded a member and armed nothing, leaving it written after its last
  close and owed by nothing.
- **Recorded, not fixed.** These are invariant 5's two narrower exceptions and §12's narrowed item:
  - the residual: a take that saw no worker, or saw it unretired, keeps the arm;
  - the cede cost: a root already closed is closed again in sequence.

  The orphan-log sliver Andrew accepted reaches §12's orphan item. A new §12 item records a member
  that is never closed beneath a caller's wrapper that does not forward its close, which predates
  this spec.
- **Tests and probes.** The tests are in `tests/test_shutdown_mid_swap.py`. They cover the two
  windows with controls, the cede orders on both branches, the late-worker guard tests, the window
  rows 3a and 3c, the writers after the close, and the forked child, whose script is the new
  `tests/_spec108_fork_child.py`. Six probes are in `docs/audits/2026-11-14-probes/verification/`
  (`spec108_*.py`). The roster rows are in `tests/test_worker_predicate_roster.py`. The soak's
  `FENCED` record, its planted row and `tests/soak_known.py`'s docstring follow the narrowed item.
- **Deviations, recorded in the spec's revision history:**
  - The mechanism was replaced twice before the build: from a universal withhold, then from a
    worker-side arm, on the guard-path window.
  - The key became retirement rather than existence, because of the forked child.
  - The probes check premises first, in the order 2, 3, 1, 0.
  - The stale-take test's docstring stays, as it is still true.

## What changed from earlier specs?

- **SPEC-097 FR-001.** Its kept `fenced` and `unfenced` arm is narrowed to a take that saw no
  worker or saw it unretired, or a cede. The sentence is struck and marked superseded in that spec,
  in §12's resolved SPEC-097 item, in invariant 5, and in the pipeline decision *A shutdown waits
  for a swap in flight to decide…*, which is rewritten in place.
- **SPEC-054's reversed trade and SPEC-087's cede.** A withheld declined change that cedes now arms
  the holder. Recorded in *One lifecycle owner…* and *A swap keeps the sinks the graph it installs
  holds…*.
- **SPEC-099.** `FENCED` is now one close, the `fenced` lead is narrowed, and Shape A's record may
  now be the narrowed item's.
- **Renamed test.** `test_a_retarget_answering_fenced_keeps_its_arm_and_closes_the_sink_once_after_its_write`
  is now `test_a_retarget_answering_fenced_after_an_expired_wait_closes_the_sink_once`, and asserts
  one close.

## Verification

- **Probes.** Each was run in a fresh process, 10 times on `6430b618` and 10 times on the built
  tree:

  | Probe | `6430b618` | Built tree |
  |---|---|---|
  | retarget, forced | 1 | 0 |
  | retarget, control | 0 | 0 |
  | same-sink, forced | 1 | 0 |
  | same-sink, control | 0 | 0 |
  | residual | 1 | 1 |
  | cede, worker form | 1 | 1 |
  | cede, no-worker | 3 | 1 |
  | joins, declined | 3 | 1 |
  | joins, fenced | 1 | 1 |
  | joins, noforward | 3 | 3 |
  | fork | 0 | 0 |

  The probes' premises were not complete at first. The first diff review's park-removal sweep
  found, at `6b170123`, a park in the retarget probe whose removal hid the defect instead of exiting
  2. The build then added premises, each true on both trees (`21d83c85`, `99d42d9e`):
  - **retarget and same-sink:** they count S1's closes at the decide point;
  - **retarget, also:** it checks that the fence marker is queued while the worker is inside S1,
    and that S1's first close is stop-A's;
  - **same-sink, also:** it checks that S1's first close is stop-A's;
  - **residual and the worker-branch cede:** they check that stop-A is still held after its first
    take once the change has decided;
  - **fork:** it checks that the change's retarget starts only after A's take in the child.

  On the re-run sweep, removing any hold a form relies on exits 2 on both trees. The holds whose
  removal leaves a form at its usual result are ones that form does not rely on: the control
  forms' decide parks, `a_finally_go` in the no-worker cede form, and each `p_joins` mode's park
  for the other mode. No probe's exit codes in the table changed.
- **Tests.** Against `6430b618` the old test name is renamed and 18 new test IDs are added. A local
  model soak of seeds 0-99 was 300 of 300 clean, and the Python 3.12 leg passed the SPEC-108 files.
- **The last-mark test.** The second diff review found that a mutant in which the first marking
  take wins survived every behavioural test. So
  `test_the_last_marking_take_decides_what_a_withheld_change_saw` was added, a forced test of two
  marking takes. It is red against that mutant and against
  `0e96628a`, closing at `[1, 4, 4]`, and green on the branch.
- **A soak consequence of the accepted orphan sliver.** The second diff review ran the soak over
  seeds 300-2999 (8,100 items). `0e96628a` met 0 known items there. The branch met 2 in one run
  and 4 in another, all `orphan-write-after-close`, against that row's nightly ceiling of 800. So
  the nightly soak now reads that known item a few times per ten thousand. Forced, the review's
  `sliver.py` exits 0 on `0e96628a` (closes at `[2, 3]`) and 3 on the branch, 3 of 3 each. §12's
  orphan item says so.
- **The rebase onto SPEC-110** (`0e96628a`). `FENCED` left `_SHAPE_A_RECORDS`, since it is no
  longer a repeat, and `OWNERS_AT_6430B618["fenced"]` went from `[3, 6]` to `[3]`. That is a
  fixture change, not a pairing change.
- **The later diff-review frames' gates.** The second frame ran the soak over seeds 0-2999,
  `test_model_cells` (636 passed) and the Python 3.12 leg.
- **Filed, not fixed.** The second diff review found that `shutdown()`'s not-decided line can
  claim a sink may be left open when the withheld change armed nothing and the sink is closed. It
  is on `main` too, it is invariant 11's, and it is a new §12 item.
- **A flake fixed in the build.** The row 3c test flaked 2 of 20 until it joined the released
  worker's thread before its next `shutdown()`. After that it passed 40 of 40.
- **Owed against CI.** The model soak's pull-request run is owed, since the branch changes
  `tests/soak_known.py`.
