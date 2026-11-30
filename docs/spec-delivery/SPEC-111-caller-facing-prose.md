# Completed Spec — SPEC-111: Caller-Facing Prose and Diagnostics That Say What Did Not Happen

## What was completed?

- **A true line where the changed sink was taken for closing (FR-002).**
  `_announce_unsettled` (`_lifecycle.py`) returns before any lock when nothing is unsettled, reads
  each unsettled swap once under `_state._lock`, and writes `_NOT_DECIDED` (the old text, byte for
  byte) if any swap kept it, then `_TAKEN_FIRST` (199 characters) if any swap was withheld, its take
  saw the worker retired, and its installed sink is no longer owed. Its "the sink that change
  installs was taken for closing" clause is passive because the marks outlive the take that made
  them: `test_a_second_stop_that_took_nothing_still_writes_the_taken_line` records takes
  `[(1, 'A'), (1, 'B')]` and the new line from both of two sequential stops. Its "a sink the change
  keeps … may be left open until exit" clause is a hedge the condition does not read. The docstrings of
  `_Operation.unsettled`, `_close_owed`, `_await_swap_decisions` and `_shutdown_worker` agree.
  The rosters gained `("_announce_unsettled", "_state._lock")` in `LOCK_SITES_AT_BASE` and the new
  condition in the worker-predicate `ROSTER`; `LOCK_COUNTS` is unchanged. Each guard was watched
  red, in `tests/test_shutdown_mid_swap.py` unless named:

  | Mutant | Test that reddened | Failing assertion |
  |---|---|---|
  | `src/` at `dfda73c4` | the §12 order | `TAKEN_FIRST_LINE in err` |
  | no `owes` term | the put-back twin | `TODAYS_LINE in err` |
  | new line for every swap | the not-withheld twin | `TODAYS_LINE in err` |
  | no `withheld_saw` term | unit case `withheld-saw-none` | the list of lines |
  | no early return | `test_lock_counts_are_pinned` | the four shutdown and exit-drain rows |
  | a line written per swap | `test_two_swaps_of_one_kind_write_that_line_once`, both forms | the list of lines |
  | the writes inside the lock section | `test_the_announce_writes_no_line_under_the_state_lock` | `held == [False, False]` |
  | a reworded opening of `_TAKEN_FIRST` | `test_the_taken_first_line_is_written_whole` | `startswith(NOT_DECIDED)` |

- **Release notes (FR-003).** `docs/release-notes/v1.3.2.md` quotes both lines, says "taken for
  closing" with no actor, says what the line does not warn of (the cede order's re-arm of the
  installed sink), and closes 1.3.1's known gap; `v1.3.1.md` is unchanged.
- **Stop-signal docstrings (FR-001).** The phrase sweep found 12 sites at `dfda73c4` and finds 0 now.
  Rewritten: `LogstashSink`, `FilteringSink` and `TransformSink` (the `Attributes:` line and
  `_forward_stop_signal`), `MultiSink` and `SentrySink` (the `log_foundry_stop_signal` property and
  its `signal:` argument), and `_fork.py`'s `_fresh_primitive` and `_Repair`. The `ast` population
  (46 docstrings at `dfda73c4`, 44 now) was read in full, and every other docstring in it was left
  because none says a sink's signal is the worker's event: each names the worker in another role.
  The four sites the spec judged at authoring stay as it judged them: `refresh_stop_signal` and
  `_take_declines` (the worker's own `_stop`), `syslog.py`'s "shutdown event" (names no worker),
  and `Worker.draining` (the worker's own retry wait). The same claim outside `src/`, found by the
  second diff review, is rewritten too: `architecture.md` §9 (*A forked child repairs itself*) and
  the pipeline decision `only-the-forked-child-is-repaired-and-its-order-of-work-is-the-contract`,
  with a 2026-11-30 History entry and its fence unchanged.
- **`SQSSink`'s FIFO attributes (FR-004).** `fifo`, `message_group_id` and
  `message_deduplication_id`, worded as `SNSSink`'s, between `max_message_bytes` and
  `log_foundry_counters`.
- **Owed CI lines (FR-005).** Each run's `headSha` is the PR's `headRefOid` and its conclusion
  `success`; skip conditions were read in the tree at that commit, and for an integration line the
  file's `-n 0` progress line carries no `s` or `x`:

  | Line | PR, head | Runs | Verdict |
  |---|---|---|---|
  | SPEC-067 :73 | #294, `663d1d1f` | CI 41891158367 | struck; no skip markers in the named files |
  | SPEC-069 :71 | #307, `044f8193` | Integration 42307833132 | struck; `test_mongo.py ..`, `test_postgres.py .....` |
  | SPEC-070 :69 | #308, `9dad1fa2` | Integration 42396295068 | struck; `test_postgres.py ......`; the extras check's skip cannot fire (`LOG_FOUNDRY_EXTRAS: "1"`) |
  | SPEC-080 :57 | #299, `b753e907` | CI 41917283112 | struck; no skip markers |
  | SPEC-092 :182 | #411, `b47154d2` | CI 44389922256 | not settled: no `integration.yml` run on the head; dispatch 44387432616 ran on `3e3836b8`. Filed in §12 |
  | SPEC-093 :73 | #416, `2f8967f4` | Integration 45049526222 | struck; `test_rabbitmq.py ...` |
  | SPEC-095 :83 | #414, `db9d5130` | Integration 45037431788, CI 45037431841 | struck; `test_mongo.py ...` |

- **Suite times (FR-006), comment lines only.** In `ci.yml`: "~155 s a leg" deleted; "21 merges"
  attributed to `e565e221`; ~18 s, ~166 s, ~5 s and 141 s anchored to `e565e221`; ~49 s and ~70 s
  to run 33558952018 (PR #187's CI); 227 s and 206 s were already anchored to run 43739925007. In
  `pyproject.toml`: the pair is now "133.4 s -> 34.8 s" at `76db0f17` (the `e565e22` anchor was
  wrong for 34.8 s), with 18 s kept at `e565e22`; ~133 s -> ~35 s, ~133 s, 40.8 s -> 71.4 s with
  its 0.1 s spread, the worker-count table, ~72 s and 125.4 s anchored to `76db0f17`; "98 s"
  deleted as derived. In `integration.yml`, found by the second diff review: "~179 s against CI's
  ~70 s" deleted, the argument restated as the job also running the whole unit suite a second
  time; its 329 s is already anchored to run 43093189328. Configured bounds and designed waits (`timeout-minutes`, the 600 s per-test
  limit, the 30 s budget and tests) and the already-anchored 156 s were out of scope.
- **Deviations:** none from the reviewed spec. No inventory row: nothing reusable was added.

## What changed from earlier specs?

- **SPEC-108's not-decided line** is now one of two; the pipeline decision
  `a-shutdown-waits-for-a-swap-in-flight-to-decide-and-a-swap-releases-only-what-the-record-owes`
  was rewritten in place with a 2026-11-30 History entry. Its fence is unchanged.
- **§12:** five items moved to `### Resolved`. Three new open items: *`shutdown()`'s two
  not-decided lines can each still overstate*; *SPEC-092's owed
  conformance run never ran on the PR's head commit*; *`SQSSink` and `SNSSink` list none of their
  other public attributes*.
- **Seven delivery docs** (SPEC-067, 069, 070, 080, 092, 093, 095): one line each, struck or pointed
  at §12.

## Verification

Each FR-002 guard was watched red as above by the build; `spec-lint` and `docs-lint` ran green at
the completion ritual. Owed after the push: green CI on the pull request.
