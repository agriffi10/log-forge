# Completed Spec — SPEC-110: The Soak Records a Put-Back, and Reads It as the Undoing of the Take It Names

## What was completed?

- **The soak records a put-back.** `_CloseRegistry.put_back` is the fifth name the soak wraps
  (`_WRAPPED` in `tests/test_invariants_model.py`). Once the library's put-back has returned, under
  `_state._lock`, the soak records a `PutBack` naming by `id()` the in-flight entry it discharged.
  Every `Take` now records the same identity as `entry`, and the record keeps each entry alive for
  the test so that one `id()` names one entry. The wiring set holds nine items, the new one being
  `test_a_name_the_soak_cannot_wrap_fails_it[_lifecycle._CloseRegistry.put_back]` (`WIRING` in
  `scripts/model-soak-report.py`).
- **One pairing walk.** `pair_takes` in `tests/model_oracles.py` returns a `Pairing` (`owners`,
  `undone`, `unpaired`), and `take_of_each_close`, `check_unowed_repeat` and the late-write row all
  read it. A put-back removes the pending take it names, by identity rather than by order. A
  put-back that names no pending take, or more than one, is `unpaired-put-back`, which no known
  row may explain, since `KINDS` in `tests/soak_verdict.py` excludes it: a wiring failure of the
  soak, or a close the take's owner did not make, which no night meets today.
  A record with no put-back pairs exactly as before.
- **The late-write row reads the take that stood.** `orphan_late_write` in `tests/soak_known.py`
  reads the last take no put-back undid, and explains nothing once a put-back follows that take,
  because the library then still owes the sink a close.
- **The proof.** A constructed corpus in `tests/test_model_oracles.py` and `tests/test_soak_known.py`
  asserts each pairing and signature, and three forced runs through the library, each interrupting
  a `shutdown()` between its take and its close, hold the three consequences §12 named. The first
  now reads clean against the take that closed the sink, the second stays red as `late-write@1`
  with no known shape, and the third reads `repeat@2`, as the same steps do with no put-back. The
  six new live-content tests join `LIVE_CONTENT_TESTS` in `tests/test_soak_future_edits.py`.
- **The measured rate.** No put-back has been met unforced so far: a counter on `put_back` counted
  none over 1,500 soak items, and a differential run counted none in 371,666 takes (SPEC-110
  *Evidence*, measured on `d307e376`). The consequences were reached only by forcing an interrupt.
- **Deviations:** none from the reviewed spec. The unowed-repeat parametrisation and the
  earliest-take record moved into module constants, unchanged in content, and the collected test
  ids for them are identical. Nothing under `src/` changed, so no release note is owed.

## What changed from earlier specs?

- **§12's put-back item is closed.** *The soak records nothing when the library puts a taken sink
  back, so a take that closed nothing reads as one that closed* (SPEC-099) moved to `### Resolved`
  in `docs/architecture.md` with its closing note, and §12's timing item counts nine wiring items.
- **The earliest-take rationale is corrected and the rule kept.** SPEC-086 paired each close with
  the earliest undischarged take because a sink change's close could be overtaken by a
  `shutdown()`'s inline close. That cannot happen: a sink's next take waits for its close. In every
  record the soak makes today the earliest and latest pending take are one take, so the choice
  decides no verdict, and earliest-take pairing stays with latest-take still rejected. The decision
  `docs/decisions/working-rules/the-model-gates-its-close-count-only-where-one-caller-makes-it-exact-and-soaks-it-under-concurrency-on-request.md`
  was rewritten in place, fence and History included, and superseded markers were added to the
  SPEC-086, SPEC-099 and SPEC-109 sites that still said "four names", "eight items" or gave the old
  reason.
- **What stays open:** none of this spec's own. Whether earliest-take pairing should stay now that
  its old reason is gone was left unasked, because it decides no verdict on any record the soak
  makes today.

## Verification

`spec-lint`, `docs-lint` and the soak's four test modules ran green locally. Owed after the push:
green CI on the pull request, including its `Model soak` run and `test (py3.12)`, which could not
run locally.
