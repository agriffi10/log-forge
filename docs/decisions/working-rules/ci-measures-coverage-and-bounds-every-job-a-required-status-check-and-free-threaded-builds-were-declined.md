---
type: Decision
title: "CI measures coverage and bounds every job; a required status check and free-threaded builds were declined"
description: "CI gains no required status check on `main` and no free-threaded Python leg, both declined by Andrew on 2026-11-30 (ruling Q11), and `ResourceWarning` as an error and a property-based sink-graph generator were not taken. Coverage is measured, statements only, and is not a gate; a coverage floor awaits Andrew's ruling and is not built until he gives one. Do not add any of the four; reopening this is his call. (2026-11-30 triage)"
---

The 2026-11-14 audit's finding 23, filed in `docs/architecture.md` §12 as *CI cannot see a hang, a
platform difference or an untested line*, named nine measures. Andrew settled the last of them on
2026-11-30 in ruling Q11 (`docs/audits/2026-11-30-section-12-triage.md` §2): "CI gains coverage
measurement and job-level `timeout-minutes`; a required status check and free-threaded builds are
declined in a decision file, which also records that `ResourceWarning` as an error and a
property-based sink-graph generator were not taken." This file is that record. He gave no reason
for the two he declined, and none is recorded here on his behalf, as *CI runs on Linux only: a
macOS leg was offered and declined* records none for the macOS leg.

**Declined by Andrew.**

- **A required status check.** The `main` ruleset carries no `required_status_checks` rule, so a
  merge does not wait on CI by rule. `.github/workflows/ci.yml`'s opening comment says which
  check-run name such a rule would have to require (`test / test (py3.12)`, not a
  `Release /`-prefixed one). Reopening it is Andrew's call.
- **Free-threaded builds.** The test matrix gains no `3.13t` or later free-threaded leg. Reopening
  it is Andrew's call.

**Not taken.** These two were the orchestrating session's own proposals for the arc's CI track,
never his decision, and Q11 records them as not taken.

- **`ResourceWarning` as an error.** No `-W error::ResourceWarning` and no `filterwarnings` entry.
  Reopening it is Andrew's call.
- **A property-based sink-graph generator.** `hypothesis` is not added, and the model test
  (`tests/test_invariants_model.py`) stays the suite's one generative test. Reopening it is
  Andrew's call.

**Taken, and where each lives.**

- The hang guard: `faulthandler_timeout` in `pyproject.toml` (PR #370).
- The nightly soak of the model test: `.github/workflows/model-soak.yml` (SPEC-099).
- Coverage measurement: the *Test (pytest)* step of `ci.yml`'s `test` job, on both legs, with
  `[tool.coverage.run]` in `pyproject.toml` (SPEC-115 FR-001).
- Job timeouts: a job-level `timeout-minutes` on every workflow job that GitHub allows one on, held
  by `tests/test_workflow_hygiene.py` (SPEC-115 FR-002).

**Coverage is measured, not gated.** The total is written to the job log and the step summary, and
nothing compares it to a number. It counts **statements only**, through coverage.py's
`sys.monitoring` core: on 3.12 and 3.13 that core cannot measure branches, so branch coverage needs
coverage.py's C tracer, at about 1.7 times the suite's CPU on both legs of every pull request and
the release gate. Branch coverage is a candidate once the matrix's floor reaches 3.14, where the
`sys.monitoring` core measures branches. The total is also a lower bound, since code reached only
in a forked child or a subprocess is not measured (`ci.yml`'s comment says why).

**A coverage floor awaits Andrew's ruling.** Q11 ruled measurement and said nothing of a floor, so a
floor is neither declined nor taken here: no `fail_under`, `--cov-fail-under` or comparison of the
total is built until he rules on one.

**Do NOT build:** a required status check, a free-threaded leg, `ResourceWarning` as an error or a
property-based sink-graph generator. Reopening any of the four is Andrew's call.

## History

### 2026-11-30

- **Settled** by Andrew's ruling Q11 in `docs/audits/2026-11-30-section-12-triage.md` §2, and
  recorded at SPEC-115's completion, which built the coverage measurement and the job timeouts.
