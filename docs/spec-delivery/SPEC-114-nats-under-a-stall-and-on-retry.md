# Completed Spec — SPEC-114: NATSSink Under a Stall and on Retry

## What was completed?

- **The header and the resend** (FR-001, FR-002), in `sinks/nats.py`: `_key_of` builds the
  `Nats-Msg-Id` `<subject>:<log_id>` only when the event's `log_id` is an exact, non-empty `str`,
  running none of the value's code (the subject since Andrew's amendment of 2026-11-30, because
  JetStream de-duplicates per stream and a bare `log_id` dropped a fan-out to two subjects); `_publish_bounded` passes `headers=` on every keyed JetStream publish and wraps a
  raise of the awaited publish in the private `_PublishRaisedError`, so a raise while encoding or
  building the call is never marked. `_Published` gains `keyed`, `timed_out` and `reached`, and
  `_marked_of` gives the indices a round marks with `may_have_landed`. In a round that published
  something a keyed publish that timed out or was abandoned is `RETRYABLE` and marked; in one that
  published nothing a keyed raise is marked unless `_classify` clears it. Core mode marks nothing.
- **The floor** (FR-003): `RESUME_FLOOR = 0.25`, and `NATSSink._below_floor`, the one builder of
  the round's and the flush's refusal texts, checked in `_round_on_loop` and `_flush_on_loop` only
  after `_await_stuck` waited.
- **The probe's date** (FR-004): the probe `_confirm` leaves behind is dated at its send;
  `_send_probe` loses its dating parameter.
- **`emit`'s further round** (FR-005), in `sinks/_engine.py`: `RunContext._want_further`, which
  only `NATSSink`'s round calls, and `_run`'s `further` predicate, which only `emit_via_deliver`
  passes (`_further_wanted`); the further round has no wait, no decline and no stop signal.
- **The call budget** (FR-006): `_engine.CALL_BUDGET`, `call_budget` and `declared_call_budget`;
  `NATSSink` sets `_log_foundry_call_budget`; `_wrapper.copy_budget` forwards it; and
  `Worker._rate_target` is the one expression `_set_target` and a declined exit batch's restore use.
- **The tests.** New: `tests/test_sinks_nats_keyed.py` (the keyed run of every JetStream matrix
  case, the worked example, the `[X]` shapes, the marks, the hostile exception) and
  `tests/test_sinks_nats_emit_rounds.py`; ports in `tests/test_sinks_nats.py` (the floor),
  `tests/test_multi_engine_children.py` (the `MultiSink` tail) and `tests/test_backlog_batching.py`
  (the cap); an integration test in `tests/integration/test_nats.py`. The pin `jetstream-ack-lost`
  is retired, `NATSSink` leaves `EXEMPT`, and every JetStream double keyed events reach accepts
  `headers=`.
- **The record** (FR-007): seven decisions rewritten in place, dated 2026-11-30; invariants 2, 3,
  4, 7 and 13; the five §12 items moved under *Resolved*, with their cross-references; the README;
  `docs/release-notes/v1.3.2.md`.
- **Corrections to the spec at completion**, in its revision history: the keyed table's
  `raise-after-the-deadline` row is `resent` 2; the hostile-exception test's home; the
  `sink_factory=` twin path; FR-003's mutation evidence; the phase of the bare-`emit` `[X]` row;
  `cycle_backoff(0)`; the `SETTLED_LAST` lines; the orphan path's `orphan_lost`; `RunContext.last`;
  and the eight `emit` departures as measured.

## What changed from earlier specs?

- SPEC-047 and SPEC-061: a keyed JetStream publish whose ack wait expired, or that the driver never
  returned from, is resent and counted in `resent`, where it was resent uncounted or lost. A keyed
  batch whose only publish was abandoned, under a stall longer than its rounds, now fails: the
  worker's `flush()` turns falsy, a bare `emit` raises the latch's error, and an orphan call counts
  in `orphan_lost`. An injected client whose JetStream `publish` refuses `headers=` fails every
  keyed publish, counted and named (invariant 13's new exception).
- SPEC-061's diff review dated the left-behind probe from the start of its call; it is now dated at
  its send, so on an owned core client a call within its window waits on it, on the application's
  thread on the orphan path (invariant 4).
- SPEC-102's unattempted-remainder line was `LAST`; it is `SETTLED_LAST`, as are the new resent
  lines, because a round that published something can now end a failed run.
- SPEC-074's `emit` was one round for `NATSSink`; it can be two, so under `MultiSink` or
  `configure(sink_factory=)` an exit can overrun the `shutdown()` budget by up to four
  `publish_timeout`s (invariant 3). The worker's and the orphan path's rounds are unchanged.
- SPEC-090's size target is capped by a sink's declared per-call budget; at the defaults it never
  binds. `MultiSink` and `_FactorySink` are not capped.
- SPEC-104's orphan test sees 3 `orphan_lost` where it saw 2; twelve `emit3` matrix cells, four
  SPEC-061 liveness tests and the eight engine-matrix `emit` cells moved, each named in the spec.

## Verification

- At completion, on the ritual's commit: `spec-lint`, `docs-lint` and `docstring-lint` exit 0, and
  `tests/test_conformance_gate.py` and `tests/test_resend_marks.py` pass, the gate reading §12's
  open leads after the five items moved.
- The build, at `ecf9149d` on Python 3.13 in CI's no-extras environment: ruff, mypy, pytest
  (13775 passed), `spec-lint` with its corpus, `docs-lint` and `docstring-lint` all exit 0; with
  every extra installed, the integration job's unit re-run exits 0 (13805 passed); the new and
  changed NATS test files pass serially; eleven NATS, engine and worker test files pass on 3.12.12.
- Mutation, one function at a time with the file's bytes restored exactly: each of the sixteen
  silent guards the plan names (the key reader, the wait's re-read, core's missing key, the
  build-time raise left unmarked, the `may_have_landed` check, both floors, the probe's dating,
  the further round's predicate, its count, its skipped wait, its counted resend, its "published
  something" condition, the budget reader's `isfinite` and `bool` checks, the declined batch's
  restore and `copy_budget`'s forward) and a fate named from `type(err).__name__` reddened its
  test.
- Against a real server (`tests/integration/docker-compose.yml`, project `spec114`): the whole
  integration suite exits 0 (42 passed), including the new de-duplication test.
- Twenty parallel runs of `tests/test_sinks_nats.py` and `tests/test_sinks_nats_keyed.py` at load
  averages of 27 to 53 passed. One earlier parallel run failed the floor unit cases and the five
  twin-paths port cells together and did not recur; the unit cases now run at a 2 s budget.
- Owed to CI: FR-002's integration criterion settles on the `integration.yml` run.
