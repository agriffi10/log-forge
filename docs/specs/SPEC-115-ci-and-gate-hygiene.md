---
type: Spec
id: SPEC-115
title: "CI and Gate Hygiene"
description: "Closes four open items in architecture.md §12 about what CI and the repository's own gates can see: CI measures coverage and every workflow job carries a timeout, the five same-repository references take the self-repository form, the integration floors rise to what each module passes, and a roster predicate reads the keyword spelling, for the maintainers who rely on those gates."
spec_status: Completed
depends_on: []
arc: section-12-triage
arc_order: 4
---

## Overview

The repository's gates are how a maintainer learns that something broke. Four open items in
`docs/architecture.md` §12 (`### Open`) each record a gate that sees less than it claims to. CI
measures no coverage, and nine jobs across six workflows can hold a runner for GitHub's six-hour
default. Five workflow references use a form zizmor flags, and code scanning has held those alerts open since
2026-09-08 while a comment says it holds none. The integration suite's per-module floors sit below
what four modules pass, so those modules can lose tests without the floor firing. And a structural
roster in the HTTP tests misses one spelling of the call it exists to find. This spec closes all
four. Nothing under `src/` changes, and nothing a caller of the library can see changes.

The four items, by their bold headlines in §12, with their row in
`docs/audits/2026-11-30-section-12-triage.md` §1:

1. *CI cannot see a hang, a platform difference or an untested line* (#55). Only the part ruling
   Q11 kept is built: coverage measurement and job-level timeouts. The rest is declined in a
   decision file.
2. *zizmor's `self-repository` finding is open on five workflows* (#70).
3. *`MODULE_FLOORS`' docstring says its numbers are what each module ships, and four are below
   that* (#75).
4. *`tests/test_http_rounds.py`'s `_unadjudicated_writers` recognises a count of
   `dropped_unadjudicated` only when the counter's name is a positional argument* (#81).

**Andrew's ruling Q11 (2026-11-30), which fences item 1.** "CI gains coverage measurement and
job-level `timeout-minutes`; a required status check and free-threaded builds are declined in a
decision file, which also records that `ResourceWarning` as an error and a property-based
sink-graph generator were not taken." He ruled *measurement*. A coverage floor that fails the job is
a new gate he did not rule on, so this spec adds none (*Out of Scope*).

## Scope

### In Scope

- FR-001: CI's `test` job measures statement coverage of `log_foundry` through coverage.py's
  `sys.monitoring` core on both Python legs, and shows the total in the job log and the job's step
  summary, with no floor. Branch coverage is not measured, because on 3.12 and 3.13 it needs the C
  tracer at about 1.7 times the suite's CPU. A local `poetry run pytest` is unchanged (item 1).
- FR-002: every workflow job that GitHub allows a `timeout-minutes` on carries one, derived from
  measured durations, and a new default-suite test holds that rule so the gap cannot regrow
  (item 1).
- FR-003: the five workspace-relative `uses: ./…` references become `uses: $/…`. The `zizmor.yml`
  comment says what was done, the two tests that pin the old form accept the new one, and the
  FR-002 test refuses a `./` reference so the finding cannot regrow (item 2).
- FR-004: a decision file in `docs/decisions/working-rules/` records what Q11 declined and what was
  not taken (item 1).
- FR-005: `MODULE_FLOORS` rises to what a full run of each module passes, read from the runner. Its
  docstring says what a floor is in words that stay true when a test is added, and a default-suite
  test shows that the floor check fires one test short of each floor and is silent at it (item 3).
- FR-006: `_unadjudicated_writers` reads the keyword spelling, an `async def` and a module-level
  function, each proved by a planted case (item 4).
- At completion, each of the four items moves to §12's `### Resolved`, following the section's
  convention. In `### Open` the item's headline is struck and followed by
  `→ **closed by SPEC-115**; struck and moved under *Resolved*`. Under `### Resolved` the full item
  appears with its headline struck, followed by `→ **closed by SPEC-115** (<date>):` and what closed
  it. The moves rest on what the PR's own runs settle.
- **Where a criterion that settles on CI is recorded.** The completion ritual runs on the branch
  before the push, so no criterion that a CI run settles can be recorded in the delivery doc. Two
  kinds are named below. A criterion **owed until the PR's green CI run** is read on the PR's
  **final head commit only**, before the merge, and recorded with its run ids and alert states in a
  comment on this spec's PR. Any commit pushed after the first push means every such criterion is
  read again on the new head: `pip-audit.yml` is dispatched again, the zizmor alert instances on the
  merge ref are read again, and the CI and integration runs are read again. No commit exists only to
  carry evidence. A criterion **settled at landing** (named in FR-002 and FR-003) can only be settled
  by `main`'s first runs; the landing session checks each one while it confirms `main` is green, and
  records it as a comment on the merged PR with the run ids and alert states. The delivery doc and
  the §12 *Resolved* entries say, in one sentence each, that the CI evidence is in a comment on this
  spec's PR, which its squash commit on `main` names. They carry no PR number, no run id from the
  PR's runs and no alert state, so they carry no "owed" line that someone must later strike, which
  is the failure §12's item on unstruck "Owed until CI" lines recorded. If a landing criterion reads
  wrong, the landing session files it as a new §12 open item through a follow-up PR. No docs-only
  follow-up PR is planned.
- At completion, *CI runs on Linux only: a macOS leg was offered and declined* gets one clause
  changed, because it says the rest of §12's CI item stays open and that becomes false. It also
  gets a dated `### 2026-11-30` History entry pointing at FR-004's new file.

### Out of Scope

- **Anything under `src/`.** No module, docstring or behaviour of the library changes.
- **A coverage floor.** No `fail_under`, no `--cov-fail-under` and no check that compares the total
  to a number. Q11 ruled measurement. Making it a gate is a later ruling of Andrew's, not this
  spec's.
- **Coverage of code that runs only in a forked child or a subprocess.** coverage.py's
  `[run] patch = ["_exit", "fork", "subprocess"]` is not set. The `_exit` patch makes every forked
  child that leaves through `os._exit` first write the coverage data file, which is a SQLite
  database. That is Python I/O and a SQLite connection in a child forked from a multi-threaded
  process, which is the hazard `pyproject.toml`'s hang-guard comment and the macOS `os_log` record
  (`01fd73cd`) describe. So code reached only in a child is counted as unrun, and the total is a
  lower bound. The `ci.yml` comment says so.
- **Coverage in any other job.** `integration.yml`'s two pytest steps, `model-soak.yml` and a
  plain local `poetry run pytest` measure nothing.
- **A required status check, free-threaded builds, `ResourceWarning` as an error, and a
  property-based sink-graph generator.** FR-004 records each one as declined or not taken. None is
  built, and `hypothesis` is not added.
- **A macOS leg.** It is already declined, in *CI runs on Linux only: a macOS leg was offered and
  declined*. That decision's fence and reasoning are not changed. Its only edit is the one clause
  and the History entry *In Scope* allows.
- **The timeouts that exist today.** `ci.yml`'s `test` (20 minutes until FR-001 re-derives it),
  `integration.yml`'s `integration` (30) and `model-soak.yml`'s `soak` (30) keep their values and
  comments. FR-002 adds timeouts only where there are none.
- **A step-level timeout.** Only job-level `timeout-minutes` is added.
- **Any other zizmor or Scorecard alert.** Code scanning's other open alerts, Scorecard's
  `PinnedDependenciesID` alert 22 at `release.yml:65` among them, are not touched.
- **Dismissing the zizmor alerts.** §12's item allows closing it by dismissal with a written reason.
  This spec rewrites the references instead, which is the remediation zizmor's documentation gives.
- **The floor check's logic.** `pytest_sessionfinish`, `_is_whole_suite`, `_ours` and
  `_collected_here` in `tests/integration/conftest.py` do not change. Only `MODULE_FLOORS`' values
  and its docstring change.
- **Any other roster's predicate.** `tests/test_settlement_shape_roster.py` and every other
  structural roster stay as they are. FR-006 may import from `test_settlement_shape_roster.py`, but
  it changes nothing there.
- **A new dependency.** The FR-002 test reads workflows as text, the way
  `tests/test_model_soak_workflow.py` and `tests/test_python_version_roster.py` already do, and adds
  no YAML parser. `pytest-cov` is already a dev dependency.
- **A finding outside these four items goes into §12 unfixed.** The build files it as a new open
  item and does not fix it, even when the fix is one line.

---

## Functional Requirements

### FR-001: CI measures statement coverage on both legs and reports the total, with no floor

#### Description:

**What changes.** `ci.yml`'s *Test (pytest)* step passes the coverage flags on its command line, so
the same step measures coverage on 3.12 and 3.13. `release.yml` calls `ci.yml`, so the release gate
measures it too. `pyproject.toml` gains `[tool.coverage.run]` with `source = ["log_foundry"]` and
`core = "sysmon"`, with no `branch` key, and `[tool.coverage.report]` as the build needs. `--cov` is
**not** added to `[tool.pytest.ini_options] addopts`, so a developer's `poetry run pytest`, the
pre-push gate, does the same work as before. The step writes the total twice: in the job log,
through a terminal report, and in the job's step summary, through a report appended to
`$GITHUB_STEP_SUMMARY`. pytest-cov 7.1 offers `markdown-append:<dest>` for that. The destination is
written `markdown-append:${GITHUB_STEP_SUMMARY:-/dev/null}`. With the variable unset, as on a
developer's machine, `markdown-append:$GITHUB_STEP_SUMMARY` makes pytest-cov open an empty path, and
pytest exits 3 with `INTERNALERROR> IsADirectoryError` after every test has passed. That was
reproduced at authoring with pytest-cov 7.1.0, and the `/dev/null` fallback exits 0. So the CI
command and the local reproduction are the same string. The variable is read by the shell in the
`run:` line, never through a `${{ }}` expression, so zizmor's template-injection audit has nothing
to flag.

**Statements through `sys.monitoring`, not branches through the C tracer.** coverage.py 7.14.3 (the
version `poetry.lock` resolves) can measure on 3.12 and 3.13 in two ways:

- **Statements, through its `sys.monitoring` core.** This is chosen. The core is named in the config
  file, not through the `COVERAGE_CORE` environment variable, so the CI step and a local
  reproduction of it select the same core. `core` is a `[run]` key in 7.14.3
  (`coverage/config.py`: `("core", "run:core")`). Its `sys.monitoring` core needs only
  `sys.monitoring`, which 3.12 has (`coverage/env.py`: `pep669`). A probe at authoring ran
  coverage 7.14.3 on Python 3.12.12 with `core = "sysmon"` in the config file and
  `COVERAGE_CORE` unset, and `--debug=sys` reported `core: SysMonitor`. `COVERAGE_CORE`, if set,
  still overrides the key (`coverage/config.py`), which the comment says.
- **Branches, through the C tracer.** This is rejected. On 3.12 and 3.13 the `sys.monitoring` core
  cannot measure branches (`coverage/env.py`: `branch_right_left` needs a version above
  3.14.0a5). With `branch = true` coverage warns `Can't use core=sysmon: sys.monitoring can't
  measure branches in this version` and falls back to the C tracer, which runs through
  `sys.settrace`. The same 3.12.12 probe with `branch = true` printed that warning and reported
  `core: CTracer`. That tracer costs about 1.7 times the suite's CPU (*Measured at authoring*).
  Paid on both legs of every pull request and on the release gate, that would take the slowest
  `test` leg from 452 s towards 800 s. Branch coverage is a candidate once the matrix's floor
  reaches 3.14, where the `sys.monitoring` core measures branches. That is not built here.

**Nothing in the suite disturbs the `sys.monitoring` core.** The core registers coverage's own
tool id, `sys.monitoring.COVERAGE_ID`, and does not use the trace function. The sites are derived
by `git grep -n -E 'settrace|setprofile|gettrace|sys\.monitoring|COVERAGE_ID|restart_events|free_tool_id|set_events' -- tests`.
At `b52cd38e` they sort into three groups:

- **Sites that use `sys.monitoring`.** `tests/test_final_refusal.py:74-97` and
  `tests/test_sinks_sqlite_fork.py:138-148` take the first tool id for which
  `sys.monitoring.get_tool` returns `None`. While coverage runs, its id is taken, so they get
  another. They set local `PY_START` events and register a callback on their own id only, and
  `test_final_refusal.py` frees only its own id. Tool ids are independent, so a `DISABLE` one tool
  returns does not silence another. The `test_sinks_sqlite_fork.py` site also runs in a forked
  child, which is not measured. No test calls `restart_events`, or names `COVERAGE_ID`.
- **Sites that use the trace or profile function** do not touch `sys.monitoring`:
  `tests/test_deferred_stop_bound.py:449-453` and `:704-709` (`sys.settrace`, then
  `sys.settrace(None)`), `tests/test_stable_stop_signal.py:1200-1206` (`sys.settrace`, restoring
  the previous value), and `tests/test_diag.py:1277-1281` (`sys.setprofile`). They are left
  alone.
- **Sites in a separate interpreter**, which coverage does not measure, are left alone:
  `tests/_change_interrupt_child.py` (`sys.settrace` and `threading.settrace`) and the child
  programs `tests/test_signal_handler_calls.py` runs, whose module docstring says each row runs in a
  fresh interpreter.

**The comment above the step.** It says today that the step is "Deliberately a BARE `pytest`" and
"the identical command a developer runs as the pre-push gate". After this change neither is true.
It is rewritten to say four things:

- the step runs the gate's pytest with coverage flags added and nothing else changed;
- the command a developer runs to reproduce the CI step exactly, written out in full;
- the coverage is statements only, and why branches are not measured;
- why coverage is not in `addopts`. There are two reasons. The pre-push gate stays as fast as it
  was, since a measurement nobody gates on does not need to run on every local push. And on the
  developer's macOS machine a coverage run leaves SQLite connections unclosed: both coverage runs
  that the spec's author made printed 44 `ResourceWarning: unclosed database` lines, where the
  plain run printed none, and coverage.py keeps its data in SQLite. An unclosed SQLite connection
  finalised in a forked child is the macOS crash `01fd73cd` records.

**The twin claim in `pyproject.toml`.** The comment above `addopts` says the parallel flags live
there "so the gate a developer runs before pushing is the same command CI runs, at the same speed".
After this change CI adds coverage flags to that command, so the comment changes by one clause,
saying CI's step adds only coverage flags and that `ci.yml` gives the exact reproduction. The
`addopts =` line itself does not change.

**The suite is timing- and fork-sensitive, so it is measured before the push.** It runs with
`-n 12 --dist worksteal`, a 600 s per-test `faulthandler_timeout`, and many tests that fork. Before
the push, once every change under `tests/` is final, the build runs the CI step's exact command
locally and the plain `poetry run pytest`, one after the other on the same machine. It records each run's wall time, user CPU, its pass, fail and
skip counts, and its exit code. Both must exit 0. The delivery doc records the load average beside
each run, because this machine is shared and loaded.

**A test that fails only under coverage is not loosened here.** If a test passes in the plain run
and fails under coverage, locally twice in a row or once on CI, the build does not widen its bound,
skip it under coverage or drop coverage from a leg. Any of those changes what this spec delivers,
so the build stops and asks Andrew, with the test, both runs and their load averages. One change
is not loosening, and is allowed and recorded in the delivery doc: a change that restores a test's
premise under the measuring tool, touching neither its assertion nor its bound, where the premise
was stated in the test before the change and a planted library mutant still turns the test red
under coverage after it. The warm-up in `tests/test_ownership_record.py` meets both: its fixture's
docstring stated "nothing allocated between the death and the build" before SPEC-115, and with
the warm-up in place, mutants in `src/log_foundry/_lifecycle.py` (`_entry_for` without its
referent check, and the fork heap writer reading the raw record) still redden the tests on their
assertions, plain and under coverage, on 3.12 and 3.13. Widening a bound, skipping a test or
dropping a leg is still a stop, and so is any change that cannot show both. A timing test
is the likeliest case: measuring slows some code more than other code, and
`tests/test_sanitize.py::test_the_finite_path_is_not_measurably_more_expensive`, already open in
§12 for failing once under load, failed once in a `sys.monitoring` run at authoring at a load
average near 80, and passed in another.

**The `test` job's timeout is decided before the push.** `ci.yml`'s comment above
`timeout-minutes: 20` says it must stay well above the 600 s per-test limit plus the rest of the
suite, and that raising one number means checking the other. The build decides the value from
three inputs, read at build time:

1. the slowest successful `test` leg in the last 60 `Release` runs on `main`, re-read the way
   FR-002's table was read (at authoring 452 s, run 46435506785, py3.13, on `dfda73c4`);
2. the ratio of the coverage run's wall time to the plain run's, from the build's own local pair
   below (about 1.17 in the orchestrator's runs at authoring);
3. the rule: three times the product of the two, rounded up to a whole five minutes.

At authoring that is 452 s × 1.17 ≈ 529 s, three times that is about 1,587 s, and so 30 minutes.
The comment above `timeout-minutes` names the run id of input 1, the ratio and the result, with no
date. The PR's run is then a check, not the source: its slower leg must take at most a third of the
chosen value. Only if it does not does a later commit raise the value by the same rule, applied to
that leg, with the comment naming the PR run whose slow leg triggered the raise. A comment cannot
name a run of the commit that carries it, so the run on the new head is read as the check, and is
recorded with the other CI evidence (*In Scope*).

**Measured at authoring, locally at `b52cd38e` on Python 3.13.1.**

- **The chosen configuration**, statements through `sys.monitoring`
  (`COVERAGE_CORE=sysmon pytest --cov=log_foundry --cov-report=term`), run back to back with a
  plain `pytest`:
  - plain: 203.66 s wall, user CPU 547.93 s, load average about 28 rising to 75, exit 0;
  - coverage: 238.27 s wall, user CPU 572.77 s, load average 75 falling to 53, exit 0, with
    13,686 passed, 48 skipped and 10 xfailed, and a total of 97% (12,167 statements, 338 missed).
  User CPU rose by about 5% and wall time by about 17%.
- **The rejected configuration**, branches through the C tracer (`--cov=log_foundry --cov-branch`),
  run back to back with a plain `pytest` at load averages 90 and 112: 199 s and 349 s wall, user
  CPU 561 s and 976 s, which is about 1.74 times. Both exited 0. The branch total was 96%.

The other runs are in *Revision history*. Runs at very different loads are not comparable with
each other.

#### Acceptance Criteria:

- [ ] `pyproject.toml` carries `[tool.coverage.run]` with `source = ["log_foundry"]` and
      `core = "sysmon"`, and no `branch` key. `[tool.pytest.ini_options] addopts` is byte-identical
      to `b52cd38e`'s and contains no `--cov`. The comment above it no longer says CI runs the same
      command as the pre-push gate without saying that CI adds coverage flags.
- [ ] `ci.yml`'s *Test (pytest)* step runs `poetry run pytest` with coverage flags and no other
      added argument, and sets no `COVERAGE_CORE`. Its `run:` line contains no `${{`. No
      `fail_under`, `--cov-fail-under` or comparison of the total appears in `ci.yml`,
      `release.yml` or `pyproject.toml`.
- [ ] The comment above the step no longer says the step is a bare `pytest` or the identical
      command a developer runs. It contains the full command that reproduces the step locally, the
      same string as the step's `run:` line. That command, run locally with `COVERAGE_CORE` and
      `GITHUB_STEP_SUMMARY` both unset, exits 0, writes a coverage total and prints no `no-sysmon`
      warning. The comment says the coverage is statements only, and why.
- [ ] The step's summary destination is written `markdown-append:${GITHUB_STEP_SUMMARY:-/dev/null}`.
- [ ] The one file under `tests/` that changes for FR-001 is `tests/test_ownership_record.py`:
      `dead_entry_and_lander` first runs a throwaway landing (`_warm_the_landing_path`), because
      coverage's `sys.monitoring` core on Python 3.12 allocates the first time it executes the
      landing path, which breaks the fixture's stated premise that nothing is allocated between a
      death and the build that lands on it. The landing's bound and every assertion are unchanged.
      Under coverage on 3.12 both of its users, in that file and in
      `tests/test_fork_heap_marking.py`, pass. With the warm-up removed, each, run alone in a fresh
      process, fails on "no object landed on the dead entry's id within 10,000 builds"; in a
      parallel run the test that fails is whichever lander comes first in its worker.
- [ ] The delivery doc records, from local runs before the push, the CI step's exact command and
      the plain `poetry run pytest`: each one's wall time, user CPU, pass, fail and skip counts, exit
      code and load average. Both exit codes are 0.
- [ ] `ci.yml`'s comment says the total is a lower bound, because code reached only in a forked
      child or a subprocess is not measured.
- [ ] **Owed until the PR's green CI run:** in the PR's `CI / test (py3.12)` and `(py3.13)` jobs,
      the *Test (pytest)* step's log shows coverage's `TOTAL` line and no `Can't use core=sysmon`
      warning, and the job's step summary shows the total. The comment on this spec's PR cites the
      run id and quotes both totals.
- [ ] Before the push, the `test` job's `timeout-minutes` equals three times the slowest leg
      (input 1) multiplied by the local ratio (input 2), rounded up to a whole five minutes. The
      comment above it names input 1's run id, the ratio and the result, with no date, and the
      delivery doc shows the arithmetic.
- [ ] **Owed until the PR's green CI run:** the PR's slower `test` leg's job time is at most a third
      of that `timeout-minutes`. If it is not, a later commit raises the value by the same rule
      applied to that leg, the comment above it names the PR run whose slow leg triggered the
      raise, and the new head's run is read as the check.
- [ ] This FR serves no invariant: it measures the test suite in CI and changes nothing the
      library does.

### FR-002: Every job that can carry a timeout carries one, and a test keeps it so

#### Description:

**Where a timeout is missing.** At `b52cd38e`, three jobs carry `timeout-minutes`: `ci.yml`'s
`test`, `integration.yml`'s `integration` and `model-soak.yml`'s `soak`. Nine do not:

| Workflow | Job | Successful runs read | Slowest (s) | Its run |
|---|---|---|---|---|
| `spec-lint.yml` | `spec-lint` | last 60 | 23 | 46281029403 |
| `zizmor.yml` | `zizmor` (named `audit`) | last 60 | 157 | 41521787437 |
| `pip-audit.yml` | `audit` | last 60 (54 successful) | 49 | 33427948353 |
| `scorecard.yml` | `analysis` (named `analyze`) | last 60 | 64 | 41693394755 |
| `dependency-review.yml` | `review` | last 60 | 17 | 44115657506 |
| `release.yml` | `build` | last 60 (57 that ran) | 57 | 44390955707 |
| `release.yml` | `publish-dev` | the last 40 on `main` before `02ce3de9` disabled it | 85 | 33666880088 |
| `release.yml` | `publish-release` | every tag run from `v0.9.0` to `v1.3.1` | 40 | 42059341202 |
| `release.yml` | `github-release` | the same tag runs | 33 | 41692539835 |

Each duration is the job's `completedAt` minus its `startedAt`, from `gh run view <id> --json jobs`.
`publish-dev` is `if: false` today. It is given a timeout anyway, so it has one when it is restored.

**The value: 10 minutes for each of the nine.** That is a little under four times the slowest run
in the table, zizmor's 157 s, which is itself several times that job's typical run. It is at least
seven times the slowest run of every other job, the next slowest being `publish-dev`'s 85 s. A
timeout exists to bound a hang far below the six-hour default, not to track a job's speed, so one
value with that much headroom is simpler to read than nine tuned ones and still bounds every hang
to ten minutes. The build re-reads the same
populations. If any job's slowest successful run is then above 200 s, that job's value is three
times its slowest run, rounded up to a whole five minutes, and its comment says why.

**Waiting for approval is not running.** `publish-release` waits for a required reviewer on the
`pypi` environment. GitHub's *Reviewing deployments* page calls such jobs "waiting jobs" that an
approval starts, and `timeout-minutes` is "the maximum number of minutes to let a job run". The run
record agrees: in v1.3.0's run 46282302194, `build` completed at 16:15:32 and `publish-release`
started at 17:47:39, after the approval, and ran for 25 s. So the 92 minutes spent waiting are not
part of the job's run, and a ten-minute timeout does not cancel a release that is waiting for
approval.

**The one job that cannot carry one.** `release.yml`'s `test` job is `uses: ./.github/workflows/ci.yml`,
a call to a reusable workflow. GitHub's reference, *Supported keywords for jobs that call a
reusable workflow*, lists `name`, `uses`, `with`, `secrets`, `strategy`, `needs`, `if`,
`concurrency` and `permissions` (and `cache-mode` where offered), and not `timeout-minutes`. The
called job's own `timeout-minutes` in `ci.yml` bounds it.

**The comment.** Each new `timeout-minutes` gets a comment on its own lines naming the job's slowest
measured run, with its run id, and the headroom. It carries no date. `scripts/docs-lint.sh` check
14 fails a comment block under `.github` in which "measured" or "as of" is followed by an ISO date
and no short SHA appears. A run id is eleven decimal digits and so counts as an anchor there, but
the rule the check enforces is that a number names what it was measured against, and the run id is
that.

**The test.** A new default-suite test, `tests/test_workflow_hygiene.py`, reads every file matching
`.github/workflows/*.yml` or `*.yaml` as text. It finds the `jobs:` block, each job key at two
spaces' indent, and each job's lines at four spaces' indent, the layout every workflow here uses. It
returns findings as strings, and each test asserts the list it expects. That is how
`check_pins` and its siblings in `tests/test_model_soak_workflow.py` work. Its rules:

1. A job with no job-level `timeout-minutes` is a finding, unless it has a job-level `uses:`.
2. A job with a job-level `uses:` **and** a `timeout-minutes` is a finding, because GitHub refuses
   that key there.
3. A workflow file that has a `jobs:` block from which no job is parsed is a finding, so a layout the
   reader does not understand fails instead of passing as an empty population. So is any code line
   at exactly two spaces' indent inside `jobs:` that is not a job key the reader can parse, so an
   unreadable line fails instead of thinning the population. A job key may be quoted (`"x":` or
   `'x':`) and may carry a trailing comment. A workflow file with no `jobs:` block at all is a
   finding too, which the build added beyond this rule's first draft so that such a file cannot
   pass as one with nothing to check.

A `timeout-minutes` at a step's indent does not count as the job's. A line whose first non-blank
character is `#` is not read. A job ends at the first line that is read and is indented less than
four spaces, so the comment skip is what keeps a comment at column 0 or at two spaces inside a job
from ending it; without that, deleting the skip would change nothing a fixture can see.

**This is a gate, so it carries its corpus.** Its fixtures are workflow texts written in the test
file, each with the exact list of findings it must return. A fixture that must pass asserts an empty
list. Every rule is mutation-tested: the build disables each rule in turn, watches a fixture that
names that rule's reason go red, and reverts. It does the same for the comment skip and the
step-indent exclusion, which are exemptions, and the working-rules decision on the docstring lint
says an exemption is mutation-tested like a check.

#### Acceptance Criteria:

- [ ] Each of the nine jobs in the table carries a job-level `timeout-minutes` of 10, or the value
      the 200 s rule gives, with a comment on its own lines naming its slowest measured run and run
      id and no ISO date. `release.yml`'s `test` job carries none.
- [ ] `tests/test_workflow_hygiene.py` exists and passes against the tree. Its live test reports no
      finding for any workflow under `.github/workflows/`, and it asserts that it parsed at least one
      job from every workflow file.
- [ ] The corpus holds at least these cases, each asserting its exact finding list:
      - a job with no timeout, which reports that job by file and job id and says it has no
        `timeout-minutes`;
      - a reusable-workflow caller with no timeout, which reports nothing;
      - a caller with a `timeout-minutes`, which reports that GitHub refuses the key on a caller;
      - a job whose only `timeout-minutes` is at a step's indent, which reports it as missing;
      - a job with a commented-out `# timeout-minutes: 10`, which reports it as missing;
      - a job with comment lines between its key and its body, carrying a timeout, which reports
        nothing;
      - a `jobs:` block indented four spaces, from which no job is parsed, which reports that no job
        was parsed from that file;
      - a `jobs:` block holding a job with a timeout, a job key with a trailing comment and a quoted
        job key, the last two without one, which reports those two as missing a timeout;
      - a two-space line inside `jobs:` that is not a parseable job key, which reports that line.
- [ ] Each of the three rules, the per-line half of rule 3, the comment skip and the step-indent
      exclusion is disabled once.
      Each time, at least one corpus case fails on its finding text, not on an exception, and the
      delivery doc names which. Each mutant is reverted.
- [ ] `sh scripts/docs-lint.sh` passes.
- [ ] **Owed until the PR's green CI run:** the PR's runs of `ci.yml`, `zizmor.yml`,
      `dependency-review.yml`, `spec-lint.yml` and `integration.yml` conclude `success`, and a
      `workflow_dispatch` run of `pip-audit.yml` on the PR's head commit concludes `success`. The
      PR's `model-soak.yml` run is held only to this: GitHub parsed the workflow and its `soak` job
      started. Its conclusion follows the soak's own rules, its `KNOWN` rows and its filing, which
      this spec does not change. The comment on this spec's PR cites each run id.
- [ ] **Settled at landing, recorded on the merged PR** (*In Scope*): `release.yml`'s run on the
      merge commit and `scorecard.yml`'s run, which the push to `.github/**` triggers, conclude
      `success`. A workflow GitHub cannot parse fails as a whole, so that run settles the keys on
      `publish-release` and `github-release` too. The PR comment cites both run ids.
- [ ] This FR serves no invariant: it bounds how long a CI job may hold a runner.

### FR-003: The five same-repository references take the self-repository form

#### Description:

**The finding.** Code scanning holds open alerts 23, 24, 25, 26 and 29 (zizmor 1.32.0, rule
`zizmor/self-repository`, severity `note`), read on 2026-11-30 from
`gh api repos/{owner}/{repo}/code-scanning/alerts?state=open`. They sit at `ci.yml:132`,
`integration.yml:87`, `pip-audit.yml:61`, `release.yml:14` and `model-soak.yml:77` at `b52cd38e`.
§12's text gives `ci.yml:131`, which is one line stale, and `model-soak.yml:75`, which is two
lines stale. Four of the
references are `uses: ./.github/actions/install-poetry` and one is
`uses: ./.github/workflows/ci.yml`.

**The remedy.** zizmor's documentation for `self-repository` says: replace each workspace-relative
`uses: ./…` with `uses: $/…`. GitHub's workflow syntax reference says a `$/` reference "resolves to
that repository at the running commit (the same SHA as the running workflow or action)", needs no
checkout, takes no `@ref`, and is not available on GitHub Enterprise Server. Its reference for
reusable workflows lists `$/.github/workflows/{filename}` as the recommended form for a workflow in
the same repository, and says the called workflow then comes from the same commit as the caller.
The workspace-relative form, by contrast, loads whatever is at that path in the runner's workspace,
so a step earlier in the job could put a different action there. The `install-poetry` action still reads `poetry.lock` from the
workspace, so each job that uses it keeps its `actions/checkout` step. `$/` changes only where the
action's own definition is read from.

**The population is derived.** `git grep -n -E "uses:[[:space:]]*[\"']?\./" -- .github` at
`b52cd38e` lists seven lines: the five references, and two comments that quote the old form (`ci.yml:4` and
`zizmor.yml:98`). The build re-runs that search, rewrites every reference it finds, and rewrites
each comment so it describes the tree after the change.

**The comment in `zizmor.yml`.** Above *Audit the workflows*, the paragraph headed "DECLINED"
says the finding was declined, that code scanning holds zero zizmor alerts, and that the change is
a one-line fix when the alert appears. It is rewritten to say that the alerts appeared on
2026-09-08, that SPEC-115 rewrote the five references to `$/`, and that
`tests/test_workflow_hygiene.py` refuses a new `./` reference.

**The tests that pin the old form.**

- `check_pins` in `tests/test_model_soak_workflow.py` lets a `uses:` through when it starts with
  `./`. It changes to let one through when it starts with `$/`, so a `./` reference in
  `model-soak.yml` becomes a "not pinned" finding. It reads a value in double or single quotes as
  the same reference, since YAML does.
- `_CI_CALLER_JOB` in `tests/test_python_version_roster.py` matches
  `uses: ./.github/workflows/ci.yml`. It changes to match `uses: $/.github/workflows/ci.yml`
  only. The message at about line 832, the corpus's `release.yml` text at about line 1050, and the
  *release.yml stops calling ci.yml at all* mutant and its expected message at about lines
  1179–1180 change with it.
- `tests/test_workflow_hygiene.py` (FR-002) gains rule 4: a `uses:` value at any indent, job or
  step, that starts with `./` is a finding naming the file and line and the `$/` form. A value in
  double or single quotes is the same reference, since YAML reads `"./x"` and `'./x'` as `./x`. It reads
  `.github/actions/**/action.yml` and `action.yaml` as well as the workflows, because zizmor's rule
  covers composite actions too. None uses a local action at `b52cd38e`.

The check-run names on `main` do not change. A check run is named `<caller job id> / <called job
name>`, and the caller job is still `test`. `tests/test_python_version_roster.py`'s
`check_name_prefix` holds the README to that name, and it is satisfied as long as
`_CI_CALLER_JOB` finds the `test` job.

#### Acceptance Criteria:

- [ ] `git grep -n -E "uses:[[:space:]]*[\"']?\./" -- .github` returns nothing. The five
      references read `uses: $/.github/actions/install-poetry` (four) and
      `uses: $/.github/workflows/ci.yml` (one), each with no `@` suffix. Every job that uses `install-poetry` still checks the repository out
      before it.
- [ ] The paragraph above *Audit the workflows* in `zizmor.yml` no longer says the finding is
      declined or that code scanning holds zero zizmor alerts. It says the five references were
      rewritten by SPEC-115 and names the test that refuses a new `./` reference.
- [ ] `check_pins` accepts a `$/` reference and reports a `./` reference as not pinned. Corpus or
      unit cases in `tests/test_model_soak_workflow.py` assert both, and a third asserts that a
      quoted `"$/.github/actions/install-poetry"` is accepted. The third fails if the quotes are not
      stripped, which is why it is the quoted case asserted.
- [ ] `_CI_CALLER_JOB` matches the `$/` call and does not match the `./` call. The corpus text,
      the *release.yml stops calling ci.yml at all* mutant and the messages name the `$/` form,
      and that mutant still fails on its expected message.
- [ ] `tests/test_workflow_hygiene.py` rule 4 has corpus cases for a step-level `./` reference and
      a job-level `./` call, each reporting its file and line; for a `$/` reference and a pinned
      remote, each reporting nothing; for `uses: "./…"` and `uses: './…'`, each reporting its file
      and line; and for a comment line that quotes `uses: ./…`, reporting nothing. Disabling rule 4
      turns its reporting cases red on their finding text.
- [ ] **Owed until the PR's green CI run:** the PR's `integration.yml` and `model-soak.yml` runs
      (both path-triggered by this change) and its `CI / test` legs pass their *Install Poetry* step
      through the `$/` reference. A `workflow_dispatch` run of `pip-audit.yml` on the PR's head
      commit does the same.
- [ ] **Owed until the PR's green CI run:** after the PR's `zizmor.yml` run, each of alerts 23, 24,
      25, 26 and 29 has an instance on the PR's merge ref whose state is `fixed`, read with
      `gh api 'repos/{owner}/{repo}/code-scanning/alerts/<n>/instances?ref=refs/pull/<PR>/merge'`.
      At authoring that endpoint answered for PR #423's merge ref, reporting alert 29's instance
      `open`. The build confirms during the landing that it reports these five. Where it does not,
      that alert's read moves to the criterion below. The comment on this spec's PR cites the zizmor
      run id and each alert's state.
- [ ] **Settled at landing, recorded on the merged PR** (*In Scope*): `release.yml`'s run on the
      merge commit calls `ci.yml` through `$/`, and its check runs are named `test / test (py3.12)`
      and `test / test (py3.13)`. After `scorecard.yml`'s run on `main`, no open Scorecard alert
      sits on any of the five rewritten lines. Any of the five zizmor alerts that the PR-ref read
      could not settle reads `fixed` on `main` after `zizmor.yml`'s run there. The PR comment cites
      the runs and the alert states. The same `$/` call is first made from a `v*` tag by the next
      release; `main`'s Release run exercises the identical caller job under `workflow_call`, so it
      is the evidence for the tag path too, and the delivery doc says so in one sentence.
- [ ] This FR serves no invariant: it concerns how the workflows reference their own files.

### FR-004: A decision file records what ruling Q11 declined and what was not taken

#### Description:

§12's item names nine measures. Two were already built: the hang guard (PR #370) and the nightly
soak (SPEC-099). One was declined separately: the macOS leg. FR-001 and FR-002 build two more. The
other four are recorded here so the item can close. Andrew declined two of them on 2026-11-30. The
other two were the orchestrating session's own proposals, which Q11 records as not taken.

The decision is one new file, `docs/decisions/working-rules/` with a slug the build chooses from
its title. Its `title` and `description` are its fence, and its body is the reasoning, ending in a
dated `## History`, in the shape of *CI runs on Linux only: a macOS leg was offered and declined*.
It records:

- **A required status check: declined by Andrew.** The `main` ruleset has no
  `required_status_checks` rule, and `ci.yml`'s opening comment says which check-run name a future
  rule would have to require (`test / test (py3.12)`, not a `Release /`-prefixed one).
- **Free-threaded builds: declined by Andrew.** No `3.13t` or later free-threaded leg is added to
  the matrix.
- **`ResourceWarning` as an error: not taken.** No `-W error::ResourceWarning` and no
  `filterwarnings` entry is added.
- **A property-based sink-graph generator: not taken.** `hypothesis` is not added, and the model
  test (`tests/test_invariants_model.py`) stays the suite's one generative test.
- **What was taken**, in one sentence each, pointing at where each lives: the hang guard
  (`faulthandler_timeout` in `pyproject.toml`), the nightly soak (`model-soak.yml`), coverage
  measurement (FR-001) and job timeouts (FR-002). Coverage is measured and is not a gate, and that
  too is recorded. It measures statements only: branch coverage on 3.12 and 3.13 needs coverage.py's
  C tracer at about 1.7 times the suite's CPU, and is a candidate once the matrix's floor reaches
  3.14.
- **A coverage floor awaits Andrew's ruling.** Q11 ruled measurement and did not rule on a floor, so
  the file records a floor as neither declined nor taken: it is not built until he rules on it, and
  the fence does not describe it as something to reopen.
- **Reopening any of the four is Andrew's call.**
- **No reason is recorded on Andrew's behalf.** Q11 gives none for the two he declined, and the
  file states none, as *CI runs on Linux only* does for the macOS leg.

The fence says what is not to be built, in the form the working-rules fences use: "Do not add …;
reopening this is his call."

#### Acceptance Criteria:

- [ ] One new file exists under `docs/decisions/working-rules/` with `type: Decision`, a `title`
      and a `description`. The description names the required status check and free-threaded
      builds as declined by Andrew on 2026-11-30, and `ResourceWarning` as an error and a
      property-based sink-graph generator as not taken. If it mentions a coverage floor, it says the
      floor awaits Andrew's ruling, not that it was declined or is to be reopened. The file name is
      the slug of the title.
- [ ] Its body records, for each of the four, what was offered and that reopening it is Andrew's
      call. It says coverage is measured and not gated, and points at Q11 in
      `docs/audits/2026-11-30-section-12-triage.md` §2.
- [ ] Its `## History` has one dated entry, `### 2026-11-30`, saying it was settled by Andrew's
      ruling Q11.
- [ ] `sh scripts/gen-index.sh` has been run, `docs/decisions/index.yaml` lists the new fence under
      the working-rules area, and `sh scripts/docs-lint.sh` passes.
- [ ] This FR serves no invariant: it records decisions about CI, not about the library.

### FR-005: The integration floors equal what each module passes, and the check is shown to fire

#### Description:

**The floors today and what the runner passes.** `MODULE_FLOORS` (`tests/integration/conftest.py:360`
at `b52cd38e`) holds the least each integration module may contribute to a full run. Two runs give
the same per-module pass counts, read from the `-n 0` step's progress output for each file in
`gh run view <id> --log`: the scheduled run 46373485816 on `main` at `ca654edf`, and the
`pull_request` run 46471621898 on SPEC-111's branch at `d5226499`. No integration file changed
between `ca654edf` and `b52cd38e`.

| Module | Floor at `b52cd38e` | Passed |
|---|---|---|
| `test_clickhouse` | 1 | 1 |
| `test_kafka` | 2 | 4 |
| `test_logstash` | 2 | 2 |
| `test_mongo` | 1 | 3 |
| `test_nats` | 13 | 13 |
| `test_postgres` | 4 | 9 |
| `test_pubsub` | 2 | 2 |
| `test_rabbitmq` | 1 | 5 |
| `test_redis` | 2 | 2 |

Four floors are below what their module passes. Each floor is set to the module's count in the
newest successful `integration.yml` run of the tree `main` holds before the push, or to the
*Passed* column above if that is higher. A count is read from the status characters of the
module's progress output on the `-n 0` step, and that output includes the continuation lines a long
module wraps onto: pytest prints one line per file only while the file's characters fit the
terminal width, then continues on lines that carry no file name, so counting only the line with the
file name under-counts. Two other sessions (SPEC-113 and SPEC-114) may add integration tests in
parallel. A floor set to an earlier count stays correct if they do, because a floor is a minimum,
and the PR's own run shows that no floor is set above what the module passes.

**The floors after SPEC-113 landed.** SPEC-113 merged to `main` as `a1d27663` while this spec
waited to land, and it raised `test_postgres` to 89 and `test_clickhouse` to 107 for its
hostile-value corpus. No `main` run of that tree exists before this spec's push, so the run of that
tree is the `pull_request` run 46544080719 on SPEC-113's head `2da7bfc3`, whose tree is
`a1d27663`'s (227 passed). Its counts are the floors: `test_postgres` 89 and `test_clickhouse` 107
come from SPEC-113, and the other seven are the counts this spec first set from 46373485816, which
46544080719 repeats (`test_kafka` 4, `test_logstash` 2, `test_mongo` 3, `test_nats` 13,
`test_pubsub` 2, `test_rabbitmq` 5, `test_redis` 2). In 46544080719 the first line of
`test_clickhouse`'s output shows 35 characters and `test_postgres`'s 37; the rest are on their
continuation lines.

**The docstring.** "The numbers are what each module ships today, not a target" becomes false the
first time a module gains a test. It is replaced by a sentence that stays true: each number is what
the module passed in a full run when the floor was last raised, a new test does not have to raise
it, and a floor is raised by reading a full run's per-module counts from the runner.

**Showing that the floor fires.** The comparison (`actual < floor`) does not change, but the floors
are a gate, and raising them to the exact count is what makes the loss of one test visible. A new
default-suite test calls `pytest_sessionfinish` in `tests/integration/conftest.py` directly. It
sets the gate variable with `monkeypatch`, and stubs a session and a terminal reporter so that
`_collected_here` and `_is_whole_suite` hold and the passed reports name each module's tests. It
needs no service. It is parametrised over `MODULE_FLOORS`. For each module it asserts that one test
short of the floor writes exactly
`INTEGRATION FLOOR: <stem> contributed <floor - 1> passing test(s), floor is <floor>` and sets
`exitstatus` to 1, and that a run exactly at every floor writes no `INTEGRATION FLOOR` line and
leaves `exitstatus` as it was. The floors are read from `MODULE_FLOORS`, not copied into the test,
so raising a floor later needs no edit there. The test lives in the default suite, for example in
`tests/test_sink_integration_roster.py`, which already imports `integration.conftest`. That way it
runs on every pull request, and the integration suite's own run is not needed to prove the check.

#### Acceptance Criteria:

- [ ] Every `MODULE_FLOORS` value equals the higher of two counts: that module's passed count in
      the newest successful `integration.yml` run of the tree `main` holds before the push, read
      from the status characters of its `-n 0` step's progress output, continuation lines
      included, and the *Passed* column above. While that tree has no `main` run, the run is the
      successful `pull_request` run on the head whose tree it is. The delivery doc names the run
      ids and which module's count came from which, quotes each progress line that fits on one
      line, and gives the count for a module whose output wraps.
- [ ] `MODULE_FLOORS`' docstring no longer contains "what each module ships today". It says a floor
      is the module's passed count in a full run when last raised, and that adding a test does not
      require raising it.
- [ ] The new test passes. For each module, one short of its floor reports exactly the line above
      and sets `exitstatus` to 1, and at every floor nothing is reported and `exitstatus` is
      unchanged.
- [ ] With the comparison mutated from `<` to `<=`, the at-floor case goes red. With the
      `problems.append` for a floor breach removed, the one-short cases go red. Both mutants are
      reverted, and the delivery doc names the failing cases.
- [ ] `pytest_sessionfinish`, `_is_whole_suite`, `_ours` and `_collected_here` are byte-identical
      to `b52cd38e`'s.
- [ ] **Owed until the PR's green CI run:** the PR's `integration.yml` run (path-triggered by
      `tests/integration/**`) concludes `success` with no `INTEGRATION FLOOR` line in its log, and
      each module's progress output, continuation lines included, shows at least its floor. The
      comment on this spec's PR cites the run id.
- [ ] This FR serves no invariant: it concerns the integration harness, not the library.

### FR-006: `_unadjudicated_writers` reads the keyword spelling and every function it misses

#### Description:

**The miss.** `_unadjudicated_writers` (`tests/test_http_rounds.py:817` at `b52cd38e`) names every
place in the HTTP family's modules that counts or stores `dropped_unadjudicated`. Its `count`
predicate looks for the counter's name only in `node.args`. The engine's signature is
`def count(self, owner, name, n, *, when)` (`src/log_foundry/sinks/_engine.py:599`), so
`count(self, name="dropped_unadjudicated", n=1, when=When.ALWAYS)` is legal and is not named. §12
records planting that spelling in `HoneycombSink._outcomes` at `0af1a70a` and watching the function
drop out of the list.

**Two siblings of the same shape.** The walk takes each `ast.ClassDef` and then only the
`ast.FunctionDef` nodes directly in its body. So an `async def` method is not walked, and neither
is a module-level function. A helper `def _lose(sink): sink.dropped_unadjudicated += 1` in
`http.py` would be missed, though the docstring promises "every place in the family's modules".
All three are taken here. They are the same predicate, and the fix for one is the fix for all
three.

**Reuse.** `tests/test_settlement_shape_roster.py` already has both pieces.
`counts_unadjudicated(fn)` reads the counter's name by position or keyword. `functions(sources)`
yields every `FunctionDef` and `AsyncFunctionDef` at module level or directly in a class body, at
any class depth, as `module.function` or `module.Class.method`, and walks each one whole. The build
may import them, which the test modules already do with each other (`test_http_rounds.py` imports
from `test_public_surface` and `test_sinks_http`). It may also extend the existing walk in place.
Either way the names in `test_only_unadjudicated_counts_dropped_unadjudicated`'s expected list
(`http.HTTPSink.__init__`, `http.HTTPSink._unadjudicated`) stay as they are.

#### Acceptance Criteria:

- [ ] `test_the_unadjudicated_roster_names_a_planted_writer` gains a case planting
      `run_context().count(self, name="dropped_unadjudicated", n=1, when=When.ALWAYS)` at its
      existing anchor, and asserts `honeycomb.HoneycombSink._outcomes` is named. Against the
      predicate as it stands at `b52cd38e`, that case fails.
- [ ] A planted `async def` method in `HoneycombSink` that does
      `self.dropped_unadjudicated += 1` is named as `honeycomb.HoneycombSink.<its name>`. A planted
      module-level function in `honeycomb.py` that stores the counter on its argument is named as
      `honeycomb.<its name>`. Both cases fail against `b52cd38e`'s walk.
- [ ] The four existing planted cases still pass, and
      `test_only_unadjudicated_counts_dropped_unadjudicated` still expects exactly
      `["http.HTTPSink.__init__", "http.HTTPSink._unadjudicated"]` and passes.
- [ ] The function's docstring says it reads the counter's name by position or keyword and walks
      every function at module level or in a class body, async included.
- [ ] Collected from the runner (`pytest --collect-only -q`), the test ids in
      `tests/test_http_rounds.py` on the branch are those on `b52cd38e` plus the new planted cases,
      with none removed.
- [ ] This FR serves no invariant: it is a structural roster over where code sits.

---

## Data Model

No library type changes. The test-side shapes, in the build's chosen form:

```python
# tests/test_workflow_hygiene.py
def job_findings(name: str, text: str) -> list[str]:
    """Rules 1-3: a job with no timeout, a caller with one, a jobs: block with no parsed job."""

def reference_findings(name: str, text: str) -> list[str]:
    """Rule 4: a `uses:` that starts with `./`, by file and line."""

# tests/integration/conftest.py: only the values and the docstring change
MODULE_FLOORS: dict[str, int]  # the newest successful run of main's tree, or the Passed column if higher
```

## API / Interface Contract

No public surface changes. The CI step's shape, with the report flags the build settles on:

```yaml
# .github/workflows/ci.yml, the Test (pytest) step
- name: Test (pytest)
  run: >-
    poetry run pytest --cov --cov-report=term
    --cov-report="markdown-append:${GITHUB_STEP_SUMMARY:-/dev/null}"
```

```toml
# pyproject.toml
[tool.coverage.run]
source = ["log_foundry"]
core = "sysmon"
```

## Configuration / Environment

`[tool.coverage.run]` (and `[tool.coverage.report]` if used) in `pyproject.toml`, read only when
`--cov` is passed. No environment variable is added, and the step sets no `COVERAGE_CORE`, which
would override `core`. `$GITHUB_STEP_SUMMARY` is GitHub's, and the step falls back to `/dev/null`
where it is unset.

## File & Folder Structure

```
.github/workflows/ci.yml                 # FR-001 coverage flags and comment; FR-001 test timeout comment; FR-003 $/ and line-4 comment
.github/workflows/spec-lint.yml, zizmor.yml, pip-audit.yml, scorecard.yml, dependency-review.yml  # FR-002 timeouts
.github/workflows/release.yml            # FR-002 four timeouts; FR-003 $/ call
.github/workflows/integration.yml, model-soak.yml, pip-audit.yml  # FR-003 $/ references
.github/workflows/zizmor.yml             # FR-003 the DECLINED comment rewritten
pyproject.toml                           # FR-001 [tool.coverage.*]
tests/test_workflow_hygiene.py           # FR-002 and FR-003: new
tests/test_model_soak_workflow.py        # FR-003 check_pins
tests/test_python_version_roster.py      # FR-003 _CI_CALLER_JOB, its message and corpus
docs/decisions/working-rules/<slug>.md   # FR-004: new
docs/decisions/index.yaml                # FR-004: regenerated
tests/integration/conftest.py            # FR-005 MODULE_FLOORS values and docstring
tests/test_sink_integration_roster.py    # FR-005 the floor-fires test (or another default-suite file)
tests/test_http_rounds.py                # FR-006
docs/architecture.md                     # completion: four items to Resolved
```

## Implementation Phases

### Phase 1: The test-side fixes (FR-005, FR-006)

- Write FR-006's three planted cases, watch each fail against `b52cd38e`'s predicate, then widen the
  predicate. Diff the collected test ids against `b52cd38e`.
- Write FR-005's floor test against today's floors, then mutate the comparison and the append and
  revert each. Rewrite the docstring. Raise the floors to the counts of the newest successful
  integration run of the tree `main` holds, continuation lines included, or the *Passed* column
  where higher, and confirm them against the PR's integration run before the merge.

### Phase 2: Coverage (FR-001)

- Add `[tool.coverage.run]`, the step's flags, the rewritten comment and the one-clause change to
  the `addopts` comment.
- Run the CI step's command and the plain `poetry run pytest` locally, and record both, once every
  change under `tests/` is final (after Phase 3), and derive the `test` job's timeout from that
  pair.

### Phase 3: The workflows and their gate (FR-002, FR-003)

- Write `tests/test_workflow_hygiene.py` and its corpus. Watch the live test report the nine jobs
  and the five references, then add the timeouts and rewrite the references until it is silent.
  Mutate each rule and exemption and revert each.
- Update `check_pins`, `_CI_CALLER_JOB` and their corpus in the same commit as the `$/` rewrite, so
  no commit is red, and rewrite the comments in `zizmor.yml` and `ci.yml`.

### Phase 4: The record (FR-004, completion)

- Write the decision file and regenerate the indexes.
- Move the four §12 items to `### Resolved`, and give *CI runs on Linux only* its one-clause
  update and History entry.
- After the PR's run on its final head, settle the owed criteria before merging, including the
  zizmor alerts on the PR's merge ref and the check on the `test` job's timeout, and record them in
  a comment on this spec's PR.
- At landing, while confirming `main` is green, read `main`'s Release and Scorecard runs and any
  zizmor alert the PR-ref read could not settle, and record them as a comment on the merged PR.

## Revision history

- **2026-11-30, drafted.** Measurements taken while authoring, all from `gh` against the live
  repository on 2026-11-30 except the local suite runs:
  - FR-002's table: every successful job in the last 60 completed runs of each workflow, the last 40
    `Release` runs on `main` before `02ce3de9` for `publish-dev`, and every tag run from `v0.9.0` to
    `v1.3.1` for the two tag-only jobs.
  - FR-003's alerts: the open code-scanning alerts on 2026-11-30.
  - FR-005's counts: runs 46373485816 and 46471621898.
  - FR-001's local runs, at `b52cd38e` on Python 3.13.1, all on the same shared machine:
    - plain, load average 12: 196 s, exit 0, 13,686 passed, 48 skipped, 10 xfailed;
    - `--cov=log_foundry --cov-branch`, load average 46 rising to 77: 378 s, exit 0, the same
      counts, total 96% (12,167 statements, 379 missed, 3,616 branches, 174 partial), and 44
      `ResourceWarning: unclosed database` lines where the plain run had none;
    - `COVERAGE_CORE=sysmon --cov=log_foundry` (statements only), load average 80: 342 s, exit 1,
      `test_the_finite_path_is_not_measurably_more_expensive` failed (0.1253 s against 0.0029 s),
      total 97%;
    - the paired branch runs FR-001 quotes for the rejected configuration, plain then coverage,
      load averages 90 and 112: 199 s and 349 s wall, user CPU 561 s and 976 s, system CPU 357 s
      and 1,208 s, both exit 0.
  - A probe of coverage 7.14.3 on Python 3.12.12, in a separate virtual environment, with
    `core = "sysmon"` in a config file and `COVERAGE_CORE` unset: `--debug=sys` reported
    `core: SysMonitor`. With `branch = true` added it warned `Can't use core=sysmon` and reported
    `core: CTracer`.
- **2026-11-30, FR-001 revised by the orchestrating session's decision, taken on a measurement.**
  The orchestrator ran, back to back at `b52cd38e` on Python 3.13.1, a plain `pytest` and
  `COVERAGE_CORE=sysmon pytest --cov=log_foundry --cov-report=term` (statements only):
  - plain: 203.66 s wall, user CPU 547.93 s, system CPU 269.88 s, load average about 28 rising to
    75, exit 0;
  - statements: 238.27 s wall, user CPU 572.77 s, system CPU 240.27 s, load average 75 falling to
    53, exit 0, 13,686 passed, 48 skipped and 10 xfailed, total 97% (12,167 statements, 338
    missed).

  That is about 5% more user CPU, against about 74% for branches through the C tracer. So FR-001
  now measures statements through the `sys.monitoring` core, named by `core = "sysmon"` in
  `pyproject.toml`, and the branch measurement stays as the rejected alternative's figure. The
  draft's change to the two `sys.settrace(None)` sites in `tests/test_deferred_stop_bound.py` is
  dropped, because the `sys.monitoring` core does not use the trace function. The lower bound keeps
  only its fork and subprocess reason. The timeout estimate is redone for the new cost. The
  orchestrator's message said a leg at that cost "stays well under a third of 20 minutes". That
  is not so: a third of 20 minutes is 400 s, and the 452 s leg is already above it without
  coverage. So the rule most likely raises the timeout to 25 or 30 minutes.
- **2026-11-30, revised after the spec review.**
  - **The summary destination.** `markdown-append:$GITHUB_STEP_SUMMARY` made a local run exit 3
    with `IsADirectoryError` after every test passed, because the variable is unset there. The step
    now writes `markdown-append:${GITHUB_STEP_SUMMARY:-/dev/null}`, so the CI command and the local
    reproduction are one string. Both were reproduced at authoring: exit 3 without the fallback,
    exit 0 with it.
  - **Criteria that settle after the merge.** These had no place to land, since the completion
    ritual runs on the branch. The zizmor alerts are now read on the PR's merge ref before the
    merge. Release's run, its check-run names, Scorecard's run, and any alert the PR-ref read cannot
    settle are checked at landing and recorded as a comment on the merged PR. The delivery doc
    points there and carries no owed line.
  - **The `test` job's timeout.** It is now decided before the push: the slowest leg in the 60-run
    population times the local coverage ratio, by the 3× rule, which gives 30 minutes at authoring.
    The PR's run checks the value rather than setting it.
  - **Smaller fixes.**
    - FR-005's floors come from the newest *successful* run on `main`, or the *Passed* column if
      higher, and the Data Model comment agrees.
    - §12's stale line numbers are stated exactly.
    - *CI runs on Linux only* may take a one-clause update and a History entry at completion.
    - The PR's `model-soak.yml` run is held to parsing, starting and *Install Poetry*, not to its
      conclusion.
    - Rule 4 and `check_pins` read a quoted `uses:` value as the same reference, with corpus cases.
- **2026-11-30, corrected at the start of the build, on the orchestrator's rulings on the plan.**
  - **CI evidence goes in a comment on this spec's PR.** Every criterion owed until the PR's green
    CI run is read on the final head commit only and recorded there with its run ids and alert
    states; any commit after the first push means all of them are read again on the new head. The
    delivery doc and the §12 *Resolved* entries say that the evidence is in that comment and carry
    no PR number and no alert state. No commit exists only to carry evidence.
  - **A raised `test` timeout's comment names the PR run whose slow leg triggered the raise.** The
    draft said "the run on the final head commit", which a commit cannot name for itself.
  - **`pyproject.toml`'s `addopts` comment** changes by one clause, since CI no longer runs the
    identical command. The `addopts =` line does not change.
  - **FR-001's measurement pair runs once `tests/` is final**, so the counts it records are the
    pushed tree's, and the timeout is derived from it then.
  - **FR-002's reader** ends a job at the first read line indented less than four spaces, which is
    what makes the comment skip observable; it accepts a quoted job key and a trailing comment; and
    any unparseable two-space line inside `jobs:` is a finding, with corpus cases and a mutant.
  - **The tag path** of the `$/` call is evidenced by `main`'s Release run, said in the delivery doc.
  - **FR-004** records a coverage floor as awaiting Andrew's ruling, and its file name is the slug of
    its title.
- **2026-11-30, corrected after the second diff review, which found it.** Under coverage on Python
  3.12, `test_a_fresh_sink_on_a_dead_entrys_id_is_recorded_and_closed_by_its_owner` and
  `test_a_tripped_childs_heap_write_replaces_a_dead_entry` each failed when run alone in a fresh
  process, on macOS and on Linux, and passed without coverage and on 3.13 either way (in a
  parallel run the first lander in each worker fails, whichever test that is): `land_on` never landed, because the
  `sys.monitoring` core allocates on a path's first execution. FR-001's "no file under `tests/`
  changes" criterion now names the fixture's warm-up, and the stop-and-ask rule now separates a
  change that restores a test's stated premise under the measuring tool, without touching its
  assertion or bound, from loosening the test.
- **2026-11-30, corrected after the review of the second fix round.** The FR-001 criterion and the
  entry above said the two tests failed "every time"; that holds only run alone in a fresh process,
  and a parallel run fails whichever lander comes first in its worker. The stop-and-ask rule's
  allowance now requires the premise to have been stated before the change and a planted library
  mutant to redden the test under coverage after it, as that review showed for the warm-up.
- **2026-12-01, corrected after the rebase onto SPEC-113.** SPEC-113 landed on `main` as
  `a1d27663` while this spec waited in the PR queue, raising `test_postgres` from 4 to 89 and
  `test_clickhouse` from 1 to 107 and adding a sentence to the floors docstring. This spec was
  rebased onto it, and the merged floors keep SPEC-113's two values and this spec's other seven.
  FR-005 now ties the floors to the newest successful run of the tree `main` holds rather than to a
  run on `main`, because that tree had no `main` run: the run is the `pull_request` run 46544080719
  on SPEC-113's head `2da7bfc3`, whose tree is `a1d27663`'s, and its per-module counts equal the
  merged floors exactly, the seven repeating 46373485816's. Reading it showed a counting trap: once
  a module's status characters pass the terminal width, pytest continues them on lines that carry
  no file name, so the line with the file name showed 35 for `test_clickhouse` and 37 for
  `test_postgres` against 107 and 89 passed. The rule that a count is read from the status
  characters now includes the continuation lines, in FR-005, its criteria, Phase 1 and the
  docstring.
