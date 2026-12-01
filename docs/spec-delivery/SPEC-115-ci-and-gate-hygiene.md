# Completed Spec — SPEC-115: CI and Gate Hygiene

## What was completed?

Nothing under `src/` changed, and nothing a caller of the library can see, so no release note is
owed.

- **Coverage on both legs, with no floor (FR-001).** `ci.yml`'s *Test (pytest)* step runs
  `poetry run pytest --cov --cov-report=term --cov-report="markdown-append:${GITHUB_STEP_SUMMARY:-/dev/null}"`,
  and `release.yml` measures it too through its call of `ci.yml`. `pyproject.toml` gains
  `[tool.coverage.run]` with `source = ["log_foundry"]` and `core = "sysmon"`: statements only, no
  `branch` key, and no `[tool.coverage.report]`, which the build did not need. `addopts` is
  byte-identical, so a local `poetry run pytest` measures nothing; its comment changed by one
  clause. The step's comment gives the reproduction, says statements only and why, says the total
  is a lower bound, and says why coverage is not in `addopts`.
- **The `test` job's timeout, 20 to 30 minutes (FR-001).** The slowest successful leg in the last
  60 `Release` runs on `main` took 452 s (run 46435506785). The local pair at the closest loads,
  pair 3 below, gives a ratio of 1.20. Three times 452 s × 1.20 is about 1,627 s, which rounds up to
  30 minutes. The comment above `timeout-minutes` names the run, the ratio and the result.
- **A timeout on every job that can carry one (FR-002).** The re-read matched the spec's table, so
  all nine jobs take 10 minutes and none took the 200 s rule; each comment names its slowest run.
  `release.yml`'s `test` caller carries none. `tests/test_workflow_hygiene.py` holds the rule:
  `parse_jobs`, `job_findings` (rules 1 to 3) and `reference_findings` (rule 4), live tests over
  `.github/workflows/*.yml` and `*.yaml` and, for rule 4, the composite actions' `action.yml` and
  `action.yaml` under `.github/actions/`, and a corpus asserting each finding list. A job whose
  keys sit deeper than four spaces is reported as such rather than as having no timeout (found by
  the second diff review). The reader reads block-style YAML only, and its module docstring says
  which spellings it does not see; zizmor in code scanning still reports those.
- **The `$/` form (FR-003).** The five references read `uses: $/.github/actions/install-poetry`
  (four) and `uses: $/.github/workflows/ci.yml` (one); every job keeps its checkout. `zizmor.yml`'s
  *DECLINED* paragraph and `ci.yml`'s line-4 comment were rewritten. `check_pins` accepts `$/`,
  quoted or not, and reports `./` as not pinned; `_CI_CALLER_JOB` matches `$/` only. The same `$/`
  call is first made from a `v*` tag by the next release; `main`'s Release run exercises the
  identical caller job under `workflow_call`, so it is the evidence for the tag path too.
- **The record (FR-004).** The working-rules decision *CI measures coverage and bounds every job; a
  required status check and free-threaded builds were declined*.
- **The integration floors (FR-005).** Each `MODULE_FLOORS` value is its module's count in the
  newest successful run of `a1d27663`'s tree, the `pull_request` run 46544080719 on SPEC-113's head
  `2da7bfc3` (227 passed), since that tree had no `main` run before this push; none is below the
  spec's *Passed* column. Counts are read from the status characters of the `-n 0` step's
  progress output, continuation lines included. `test_postgres` 89 and `test_clickhouse` 107 came
  from SPEC-113, which landed while this spec was in the queue. The other seven were first set from
  the scheduled run 46373485816 (`main`, `ca654edf`), and 46544080719 repeats them:
  `test_kafka.py ....`, `test_logstash.py ..`, `test_mongo.py ...`,
  `test_nats.py .............`, `test_pubsub.py ..`, `test_rabbitmq.py .....` and
  `test_redis.py ..`. `test_clickhouse` and `test_postgres` wrap: their lines with the file name
  show 35 and 37 characters and the rest are on continuation lines with no file name, so counting
  only the named line under-counts them. The docstring now says what a floor is, how it is raised
  and that continuation lines count. Two
  default-suite tests in `tests/test_sink_integration_roster.py` call `pytest_sessionfinish` over a
  stubbed session: `test_the_floor_check_fires_one_test_short_of_each_floor` (one per module) and
  `test_the_floor_check_is_silent_at_every_floor`.
- **The unadjudicated roster (FR-006).** `_unadjudicated_writers` in `tests/test_http_rounds.py`
  imports `counts_unadjudicated` and `functions` from `tests/test_settlement_shape_roster.py`, so it
  reads the keyword spelling and walks `async def` methods and module-level functions. The new
  cases are `test_the_unadjudicated_roster_names_a_planted_writer[count-keyword]` and
  `test_the_unadjudicated_roster_walks_every_function_async_and_module_level`; each went red first
  against the old walk. Collected test ids: none removed.
- **Mutants.** Each mutant below was killed on its finding text, with no exception, and restored
  byte for byte. Two checks were not covered by the build's own sweep, and the first diff review
  found both by mutation: a single-quoted job key (no case quoted with `'`) and the check on a
  `jobs:` line holding a value. The first now has a case, H11. The second was deleted rather than
  given one, because no input can reach it that rule 3 does not already catch: a flow value holds
  every job on that line, so none is parsed (`flow-valued-jobs-line`), and an anchor or a tag
  before a block body leaves the body read normally. The second diff review found a job whose
  keys sit at six spaces reported as having no timeout; H12 now covers its finding. After each
  round the whole sweep was run again and every row held. H8 (caller detection at any indent) was planned and not run: only
  four-space lines are collected, so it is equivalent unless H6 is planted too. The hygiene cases are `test_job_findings[…]` (J) and `test_reference_findings[…]` (R);
  *live* is `test_every_workflow_job_carries_a_timeout_or_calls_a_workflow`:

  | Mutant | What it disables | Cases that reddened |
  |---|---|---|
  | H1 | rule 1 | J `job-without-timeout`, `timeout-only-at-step-indent`, `a-job-ends-at-the-next-key`, `commented-out-timeout`, `trailing-comment-and-quoted-keys`, `single-quoted-job-key` |
  | H2 | rule 2 | J `caller-with-timeout` |
  | H3a | rule 3, no job parsed | J `jobs-block-indented-four`, `flow-valued-jobs-line` |
  | H3b | rule 3, the unparseable two-space line | J `unparseable-two-space-line` |
  | H3c | rule 3, no `jobs:` block | J `no-jobs-block` |
  | H4 | rule 4 | R `step-level-dot-slash`, `job-level-dot-slash-call`, `single-quoted-dot-slash`, `double-quoted-dot-slash` |
  | H5 | the comment skip | J `comment-lines-between-key-and-body`; *live* |
  | H6 | the step-indent exclusion | J `timeout-only-at-step-indent`; *live* |
  | H7 | the caller exemption | J `caller-without-timeout`; *live* |
  | H9 | a trailing comment on a job key | J `trailing-comment-and-quoted-keys` |
  | H10 | a double-quoted job key | J `trailing-comment-and-quoted-keys` |
  | H11 | a single-quoted job key | J `single-quoted-job-key` |
  | H12 | a job whose keys are not at four spaces | J `keys-at-six-spaces`, `caller-at-six-spaces`, on "keys are at 6 spaces, not the four this reader reads" |
  | H13 | `indent != 4` narrowed to `indent == 6` (found by the fix round's review) | J `keys-at-eight-spaces`, `keys-at-five-spaces`, on "keys are at 8 spaces" and "keys are at 5 spaces" |
  | W1 | the lander's warm-up, removed, on 3.12 under coverage, each module run alone in a fresh process | `test_a_fresh_sink_on_a_dead_entrys_id_is_recorded_and_closed_by_its_owner` and `test_a_tripped_childs_heap_write_replaces_a_dead_entry`, each on "no object landed on the dead entry's id within 10,000 builds"; in a parallel run the failure is whichever lander comes first in its worker |
  | F5-1 | `<` to `<=` in the floor check | `test_the_floor_check_is_silent_at_every_floor` |
  | F5-2 | the breach's `problems.append` | `test_the_floor_check_fires_one_test_short_of_each_floor` |
  | F6-1, F6-2, F6-3 | the keyword, async and module-level reads | the `count-keyword`, `async-method` and `module-function` plants |
  | P1 | `check_pins` strips no quotes | `test_check_pins_reads_a_quoted_self_repository_reference_as_itself[double]` and `[single]`, with `not pinned with its version: '"$/.github/actions/install-poetry"'` |
  | P2 | `check_pins` accepts `./` again | `test_each_workflow_check_can_actually_fail[pins-workspace-relative]`, with "pins is silent over the planted edit" |
  | R1 | `_CI_CALLER_JOB` matches `[.$]/` | the roster mutant *release.yml calls ci.yml in the workspace-relative form zizmor flags*, with "name_prefix stayed green on a mutant it owns" |

- **A fixture warm-up for coverage on 3.12 (FR-001).** `dead_entry_and_lander` in
  `tests/test_ownership_record.py` first runs a throwaway landing (`_warm_the_landing_path`).
  Under coverage on Python 3.12 its first user in each process never landed in 10,000 builds,
  because the `sys.monitoring` core allocates on a path's first execution, which breaks the
  fixture's stated premise; the second diff review found it. The landing's bound and assertions
  are unchanged. With the warm-up, both users pass under coverage on 3.12 (macOS, the lock's
  coverage 7.14.3; and Linux in the cached `rvd617-py312` image, coverage 7.17.4). The spec allows
  such a change only where the premise was stated before it and a library mutant still reddens the
  test under coverage after it. Both hold: the "nothing allocated between the death and the build"
  premise is in the fixture's docstring from SPEC-081, and the fix round's review planted mutants
  in `src/log_foundry/_lifecycle.py` (`_entry_for` without its referent check; the fork heap
  writer reading the raw record) that redden the tests on their assertions with the warm-up in
  place, plain and under coverage, on 3.12 and 3.13. Re-run here on 3.12 under coverage, the first
  reddened five tests and the second two, `test_a_tripped_childs_heap_write_replaces_a_dead_entry`
  among them, none on the landing's text. That review also measured the cold warm-up at 8 to 19 ms,
  once per process, leaving no live `RecordingSink`.
- **Deviations.** The hygiene gate also reports a workflow file with no `jobs:` block (H3c), which
  the spec did not name; FR-002's rule 3 now says so. No inventory row beyond the hygiene gate's.

**The local pairs (FR-001)**, at `e2c5f731`, with `COVERAGE_CORE` and `GITHUB_STEP_SUMMARY` unset,
each pair run back to back on one shared machine. Load averages are 1, 5 and 15 minutes, before
and after:

| Run | Wall | User CPU | Result | Exit | Load before → after | Total |
|---|---|---|---|---|---|---|
| plain 1 | 217.85 s | 548.79 s | 13,734 passed, 48 skipped, 10 xfailed | 0 | 10.3/39.8/42.8 → 102.4/65.6/52.5 | — |
| coverage 1 | 193.12 s | 561.25 s | 1 failed (below), 13,733 passed, 48 skipped, 10 xfailed | 1 | 102.4/65.6/52.5 → 51.1/75.3/60.7 | 97% (340 missed) |
| plain 2 | 139.28 s | 543.04 s | 13,734 passed, 48 skipped, 10 xfailed | 0 | 37.5/70.6/59.3 → 105.3/74.3/61.7 | — |
| coverage 2 | 198.61 s | 563.13 s | 13,734 passed, 48 skipped, 10 xfailed | 0 | 105.3/74.3/61.7 → 97.4/71.7/62.3 | 97% (342 missed) |
| plain 3 | 222.61 s | 546.80 s | 13,734 passed, 48 skipped, 10 xfailed | 0 | 94.8/72.0/62.5 → 63.5/78.5/69.1 | — |
| coverage 3 | 266.88 s | 570.09 s | 13,734 passed, 48 skipped, 10 xfailed | 0 | 63.5/78.5/69.1 → 90.7/77.8/70.7 | 97% (343 missed) |

**The CI step's command on both Pythons**, at `47f6560b` with the round-two edits in the working
tree (the fixture warm-up and the hygiene reader's misindent finding), full suite, the same
variables unset. The 3.12 leg ran in a separate environment from the same `poetry.lock` (coverage
7.14.3, Python 3.12.12) with the worktree's `src` on its path; an earlier attempt without that path
failed 48 tests that start a child interpreter, on `No module named 'log_foundry'`, which is the
environment and not coverage:

| Run | Wall | User CPU | Result | Exit | Load before → after | Total |
|---|---|---|---|---|---|---|
| 3.12 coverage | 197.49 s | 593.09 s | 13,736 passed, 50 skipped, 10 xfailed | 0 | 79.8/67.2/58.0 → 52.6/55.2/54.5 | 97% (343 missed) |
| 3.13 coverage | 199.58 s | 591.88 s | 13,738 passed, 48 skipped, 10 xfailed | 0 | 15.2/41.0/48.7 → 110.7/71.7/59.3 | 97% (336 missed) |

Coverage 1's failure was `tests/test_sinks_nats.py::test_a_transient_stall_at_the_stop_loses_no_batch`
(ledger 198 of 200, `sink_lost=2`), already §12's *Five tests failed under a loaded parallel
run…*; it did not recur. No coverage run printed `Can't use core=sysmon`,
`COVERAGE_DEBUG=sys` reported `SysMonitor`, and every coverage run printed 44 `unclosed database`
`ResourceWarning` lines.

## What changed from earlier specs?

- **SPEC-022** left `release.yml`'s call of `ci.yml` workspace-relative; it is now `$/`, and
  `zizmor.yml`'s comment that declined the finding is rewritten.
- **SPEC-099's `check_pins`** accepts `$/` and no longer `./`.
- **SPEC-041's floors** rose in three modules (`test_kafka`, `test_mongo`, `test_rabbitmq`), and
  `MODULE_FLOORS`' docstring was replaced, keeping SPEC-113's sentence on its two raised floors.
- **SPEC-081's fixture** `dead_entry_and_lander` runs a throwaway landing first.
- **SPEC-106's roster** `_unadjudicated_writers` takes its predicate and walk from
  `test_settlement_shape_roster.py`.
- **PR #370's `test` timeout** of 20 minutes is now 30, re-derived for the coverage run.
- **The decision** *CI runs on Linux only: a macOS leg was offered and declined* had its clause
  saying the rest of §12's CI item stays open rewritten, with a 2026-11-30 History entry.
- **§12:** four items moved to `### Resolved`; three new open items, *the comment above
  `_CI_CALLER_JOB` says `release.yml` has a comment between the job key and its `uses:`, and it
  does not*, *`tests/test_engine_sinks_roster.py`'s `_stores` misses a count spelt with keywords,
  an `async def` method, an annotated store and a tuple target*, and *`tests/test_ownership_record.py`'s
  `test_a_fresh_sink_on_a_dead_entrys_id_is_recorded_and_closed_by_its_owner` survives every library
  mutant planted against it so far*; and two sightings added to *Five tests failed
  under a loaded parallel run…*.

## Verification

Locally: the pairs and mutants above, and `spec-lint` and `docs-lint` at the completion ritual;
a local zizmor 1.32.0 at the pedantic persona reports `self-repository` five times at `b52cd38e` and none
on the branch. Scorecard's verifier (`ossf/scorecard-infra`, `api/app/server/verify_workflow.go`)
checks only `scorecard.yml` and accepts a job-level `timeout-minutes`. The integration suite was
not run locally; the PR's `integration.yml` run settles the floors. The CI evidence, the criteria
settled on the PR's runs and read on its final head, and the evidence read at landing are in
comments on this spec's PR, which its squash commit on `main` names.
