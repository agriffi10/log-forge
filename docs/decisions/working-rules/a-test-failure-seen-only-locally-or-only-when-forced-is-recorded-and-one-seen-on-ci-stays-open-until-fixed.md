---
type: Decision
title: "A test failure seen only locally or only when forced is recorded, and one seen on CI stays open until fixed"
description: "a test failure seen only on a developer's machine, or only when a race is forced, is recorded with its load and not fixed; once CI shows it, its §12 item opens, or stays open, until a change to the test or the library fixes it, unless a spec has ruled that CI failure an accepted limit and recorded it in §13, as SPEC-109 ruled the gating timing items' failures on a loaded runner. (SPEC-121)"
---

**A test failure seen only locally or only when forced is recorded, and one seen on CI stays open
until fixed.** A developer's machine runs other work beside the suite, and a forced race shows
that a window exists, not that it is met; a failure seen only there costs a session to chase and
may never recur. So it is recorded, with the load it was seen under and the test's name, and not
fixed. CI is where a failure costs every session, so once CI shows it, its item in
`architecture.md` §12 opens, or stays open, until a change to the test or the library fixes it.
**The one exception** is a CI failure a spec has ruled an accepted limit and recorded in §13: the
gating model items hold invariant 3's 1.0 s bound strictly by Andrew's choice, so SPEC-109's ruling
that a loaded runner can fail them is a Known Constraint, not an open item, and a maintainer
re-runs the job.

Recorded under this rule:

- **Seventeen tests that assert a falsy `flush()` over a drain nothing holds back** (2026-11-27,
  the second diff review of the change that fixed the fast-return test). Each submits to a live
  worker whose batch completes on arrival and asserts `not worker.flush(...)`; a drain that emits
  and abandons the batch before `flush()` stamps its marker makes `flush()` answer true,
  correctly. Ten fail with a 1 ms pause forced before the stamp and seven more at 0.15 s;
  unforced, in a Linux container on two CPUs with twelve workers, the review saw 1 failure in
  6,000 runs. None has failed on CI. **Rejected:** giving each call site a held batch, as
  `tests/test_worker.py` does, with a test that derives the sites, the item's closer, until CI
  shows one of them; then the change is that one.
- **`tests/test_sanitize.py::test_the_finite_path_is_not_measurably_more_expensive`**, seen twice
  in full local parallel runs under other load (the third diff review of the 1.3.0 release
  preparation, 2026-11-29, and SPEC-104's build), passing alone. **Rejected:** reproducing it
  under a recorded load and changing the test or the library as that shows, the item's closer,
  until CI shows it.

`architecture.md` §12's item on the tests that have failed under a loaded run stays open under
this rule, since three of its tests have failed on CI.

**Do NOT** close an item whose failure CI has shown by recording it here; do NOT open one for a
failure seen only locally or only when forced.

## History

### 2026-12-01

- **Settled** by SPEC-121 from `architecture.md` §12's items on the seventeen falsy-`flush()`
  tests and the sanitize timing test, and the rule the 2026-11-30 triage applied to the
  loaded-run item, which CI has since met.
