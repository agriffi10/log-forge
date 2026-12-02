# Completed Spec — SPEC-121: Record What Section 12 Will Not Build

## What was completed?

- **Forty rows left §12** (the triage page's RECORD and FOLD rows). Each became a struck line
  under *Open* naming its destination by paraphrase, and its full text moved under *Resolved*
  with a closing paragraph dated 2026-12-01. No §12 line quotes a §13 lead. Where they went:

  | Rows | Destination |
  |---|---|
  | #40, #41, #42, #43, #44 (folded into #45's case), #45, #63 | §13, the entry on an exception raised into library code from a signal handler, finalizer or audit hook (six cases) |
  | #24 | §13, a span whose close a `BaseException` interrupts stays current |
  | #5, #6, #33, #48, #49, #50 | §13: a child's `NATSSink` (new entry), a child's `SQLiteSink` (paragraph of the macOS entry), and four fork entries |
  | #18, #26, #32, #47, #80 | §13, five new entries |
  | #62 | §13, residual 1 of the bounded ownership record, extended to `_written` and `_after` |
  | #7, #8 | §13, two `NATSSink` driver entries |
  | #66 | §13, the gating items' strict bound; its soak half is a new *Open* item |
  | #10 | `sink-delivery/a-failing-rotation-is-retried-once-per-event-…` (new) |
  | #11, #12, #13 | `sink-lifecycle/a-driver-wait-with-no-bound-gets-a-library-default-…` (new) |
  | #35, #36 | `sink-lifecycle/`, two new decisions |
  | #3 | `pipeline/a-worker-guard-asks-one-of-three-questions-…` (History) |
  | #4 | `pipeline/worker-py-and-lifecycle-py-stay-unsplit-…` (new) |
  | #54 | `working-rules/the-model-gates-its-close-count-…` (History) |
  | #67, #68 and #79, #69, #71, #82 | `working-rules/`, five new decisions; #68 and #79 sit under the flake rule |
  | #74 | `docs/process/operational-traps.md`, RabbitMQ added to the readiness trap |
  | #51 | closed as already ruled in `sink-delivery/a-resend-after-a-send-that-may-have-landed-…` |

- **Rows that needed nothing:** #38 and #61, closed by SPEC-119 FR-004 and FR-005, and #59, closed
  by SPEC-112.
- **Still open in §12:** #76 under its corrected lead (*Nine tests have each failed under a loaded
  run, at least three of them on CI, and seven are still unfixed*), with the CI run 46746564511
  sighting of `test_a_tripped_childs_heap_write_replaces_a_dead_entry`; the soak half of the timing
  item (*The nightly soak's own load can starve a call past invariant 3's bound…*), which
  `starved-instant-call` now names with its ceiling unchanged; and *A `sink_factory` that returns
  a sink the library is closing has it accepted as the live sink*.
- **Invariants.** Exceptions added: 2 and 7 (#7: a dead driver reader leaves both the loss
  uncounted and `flush()` truthy, and invariant 2 gained a sentence naming #7's §13 entry), 3
  (interrupt cases 1–4, #32, #33, #50), 5 (#43, #44's holder, #49, #63, and #80, whose sink is
  not closed at exit though a `shutdown()` the handler makes closes it), 6 (#48's difference), 9
  (#24, its first *Recorded exceptions*) and 12 (#33, #48, #49, #50; #5 and #6 re-pointed at §13). No exception is owed for invariant 1: a
  deadlock raises nothing to the caller. None is owed for #18, #47 or #62 either. `flush(2)` returns
  at its bound and an expired `shutdown()` is invariant 5's existing exception (#18). The deferred
  stop does what `shutdown(timeout=0)` does (#47). Invariant 5 already holds such a sink "for life"
  (#62). Model carve-outs in invariants 2, 3, 5 and 12 now say "or held as departures".
- **The registers.** `tests/model_pins.py` gains `Departure`, `DEPARTURES` and `entry_of`, and
  `fork-mid-swap` is a departure, a strict `xfail` at `ChildBroken:two-sinks` whose record is its
  §13 lead. `register_faults` in `tests/test_model_oracles.py` holds the register: a phrase in
  `docs/architecture.md` must sit between `## 13.` and `## 14.`, and an entry at an empty verdict is
  refused, in this register and the conformance one. `reply-counted-lost` is a
  conformance departure whose record quotes "Lost, flush falsy (Recommended)", and
  `test_conformance._params` takes the register as an argument so the strict-mark check can plant
  a pin. `test_splitting_the_timing_item_keeps_the_row_open` and its helpers are retired, since the
  split it rehearsed is now made.
- **Docstrings corrected, not only re-pointed:** `_close_owed`'s "contains no call", which #63
  showed false, and `tests/integration/conftest.py`'s `_PROBES` claim that every other service
  answers a connect honestly enough. `_PROBES` itself is unchanged.
- **#32's measurement**, at `68129652` on Python 3.13.1, 84 runs, with probes kept outside the
  repository. `configure(sink=S)` while S's close is in flight is refused since SPEC-112 FR-001,
  and so is S behind a caller's wrapper (40 of 40). Through `sink_factory=` returning S,
  `reinstall_built_signals` clears S's event, and S's close waits out its whole 3.0 s backoff (23 of
  23). The §13 entry names that as the one remaining route, and is to be struck if the new factory
  item's closer refuses the hand-back. That item also names the wrapped hand-backs, five runs each
  at `1c391e0e` (`spec-121-item32-run-wrapped.py`): `configure(sink=MultiSink(S))` is refused;
  `sink_factory=lambda: MultiSink(S)` is accepted, clears S's event and waits the 3.0 s; and
  `sink_factory=lambda: W(S)`, with `W` a caller's wrapper, is accepted with no clear.
- **#24's remedy is measured** (`spec-121-item24-remedy.py`, Python 3.13.1, at `1c391e0e`): after a
  `KeyboardInterrupt` from the span's close is caught, a later traced call is run in each way below.

  | Run in | Parent is the stuck span | Baggage set before the call kept |
  |---|---|---|
  | the same context | yes | yes |
  | `asyncio.create_task(...)` | yes | yes |
  | `asyncio.create_task(..., context=before.copy())` | no | yes |
  | a new thread | no | no |
  | `contextvars.Context().run` | no | no |
  | `before.run(...)`, with `before = copy_context()` taken before the call (twice) | no | yes |

  So the §13 remedy is to capture `copy_context()` before the call and run later work in a copy of
  it.
- **Andrew's ruling of 2026-12-01 on #48:** "Add a departure form (Recommended)". The pin decision
  is refined in place with a History entry citing it. #51, #66, #32 and #76 were reported to him,
  and none needed a ruling.
- **Triage page:** §3 row R reads "Landed as SPEC-121"; `docs/specs/ARCS.md` records the arc's
  close at SPEC-112 to SPEC-121.
- **Dates.** Every History entry and *Resolved* paragraph is dated 2026-12-01, the ruling's day and
  the build's. The build ran past midnight into 2026-12-02 local time.

## What changed from earlier specs?

- SPEC-085's model register now has a departure form beside its pins, and `PINS` is empty. Three
  gate tests were retired into `register_faults`, and two were rewritten onto planted pins
  (SPEC-121 FR-008).
- SPEC-092's `reply-counted-lost` pin is now a departure. The conformance totals are 0 pins and 15
  departures over 39 rows, with 236 rows that must pass.
- SPEC-109's split of the timing item is made. The `starved-instant-call` row's lead moved, and the
  rehearsal test is gone.
- No library behaviour changed. The five `src/` files touched are the same AST as at `68129652`
  once string-constant statements are dropped (`_lifecycle.py`, `decorator.py`, `sinks/file.py`,
  `sinks/nats.py`, `worker.py`).

## Verification

- **The sweep:** `python docs/spec-delivery/SPEC-121-sweep.py`, committed beside this doc; `-v`
  prints every hit and every pointer with its verdict. Every hit outside a row's own text and its
  destination is a keep in the script's `KEEPS`, keyed by row and file with the exact number of
  lines it keeps and why: 38 kept lines in 28 keeps, all used. A count that differs fails the run,
  so a new hit in a kept file is never absorbed. Every `§12` line has a verdict: from
  `POINTER_KEEPS` per file, `DECISION_POINTERS` for a decision, and `ARCH_POINTERS` by region of
  `docs/architecture.md`. It exits 0 at the head with no unexplained hit, no miscounted keep and no
  line without a verdict. Three faults were planted in copies of it (a dropped keep, a stale keep, and a
  pointer with no verdict), and each copy exited 1 for its reason.
- **Collected tests:** 14,603 at the base, 14,624 at the head.
  - Removed (4): `test_model_oracles.py`'s `test_every_pin_names_an_open_item`,
    `test_every_pinned_cell_is_in_the_table_and_under_one_pin` and `test_no_pin_expects_a_crash`,
    and `test_soak_future_edits.py`'s `test_splitting_the_timing_item_keeps_the_row_open`.
  - Added (25), 23 in `test_model_oracles.py`: `test_the_model_register_is_sound_over_the_repository`,
    `test_a_departing_cell_is_an_expected_failure_only_at_its_departures_verdict`,
    `test_a_planted_departure_withholds_what_a_pin_would`,
    `test_a_departing_cell_is_never_withheld_by_another_entry`, and 18 cases of
    `test_the_model_register_faults_name_each_problem_and_only_those`: pin-cell-outside-table,
    departure-cell-outside-table, cell-under-two-pins, cell-under-two-departures,
    cell-under-a-pin-and-a-departure, pin-item-struck, pin-item-absent, pin-item-only-resolved,
    record-file-not-read, phrase-absent, phrase-only-in-section-12, phrase-only-in-section-14,
    pin-at-a-crash, departure-at-a-crash, pin-at-an-empty-verdict, departure-at-an-empty-verdict,
    silence and silence-other-record; and 2 in `test_conformance_gate.py`, cases
    `[a-pin-at-an-empty-verdict]` and `[a-departure-at-an-empty-verdict]` of
    `test_register_faults_names_each_problem_and_only_those`. The conformance pair closes a gap
    older than SPEC-121: a conformance pin at an empty verdict would have held a green row as a
    strict expected failure. The spec's collect-only criterion allows additions in both files.
  - One addition the spec's *Added* list did not name:
    `test_the_model_register_faults_name_a_missing_section_12[no-section-12]`. It is the fixture
    for the register's missing-§12 check, which the gate rule requires.
- **Mutation:** 24 mutants, all killed for their stated reason, and each restored run exited 0.

  | Mutant | Check broken | Killed by |
  |---|---|---|
  | R1, R1b | a cell outside the table | `[pin-cell-outside-table]`, `[departure-cell-outside-table]` |
  | R2 | a cell in two entries | the three two-entry cases |
  | R3 | a missing §12 | `[no-section-12]` |
  | R4, R5 | a struck or absent pin item | `[pin-item-struck]`, `[pin-item-absent]`, `[pin-item-only-resolved]` |
  | R6, R7 | a record file not read; a phrase absent | `[record-file-not-read]`, `[phrase-absent]` |
  | R8, R8b | the §13 scoping dropped or widened | `[phrase-only-in-section-12]`, `[phrase-only-in-section-14]` |
  | R9, R9b | a crash verdict, pin and departure | `[pin-at-a-crash]`, `[departure-at-a-crash]` |
  | G | the §12 reader's `> 20` guard | `test_the_model_register_is_sound_over_the_repository` |
  | C1 | the conformance strict mark | `test_every_pinned_row_and_only_those_carry_the_strict_mark` ("carries 0 marks") |
  | J1, J2 | `judge` on a departure | the departing-cell and pinned-cell judge tests |
  | J3, J4 | `withheld` over departures | the strict-mark test (planted pass), `test_a_planted_departure_withholds_what_a_pin_would` |
  | J5, J6 | the mark builder for a pin and a departure | `test_every_scheduled_pinned_cell_carries_the_strict_mark` (planted pass) |
  | E | the model register's empty-verdict check | `[pin-at-an-empty-verdict]`, `[departure-at-an-empty-verdict]` |
  | E-conf | the conformance register's empty-verdict check | `[a-pin-at-an-empty-verdict]`, `[a-departure-at-an-empty-verdict]` |
  | W | `withheld`'s guard reading `pin_of`, not `entry_of` | `test_a_departing_cell_is_never_withheld_by_another_entry` |
  | S1-margin | the cells' margin line reading xfailed reports too (`tests/conftest.py`) | `test_the_session_prints_the_worst_margin_line[serial]` and `[distributed]` |

  **The #48 removal walk.** #48 was fixed in `_lifecycle.py` with the reviewer's change, `DEPARTURES`
  emptied and the §13 record struck, and `tests/test_model_cells.py`, `tests/test_model_oracles.py`,
  `tests/test_fork_lifecycle.py` and `tests/test_conformance_gate.py` were run: 1 failed and 1,569
  passed. The one failure was `test_the_table_and_the_pins_hold_these_counts`, with its instruction
  to write the register's new counts there (SPEC-121). The fork cell passed once fixed, and every
  file was restored.

  Four mutants first went red for the wrong reason, and none was counted until it went red for the
  right one. C1 first failed on a `ValueError`; the check now asserts the mark count before
  unpacking. R5, R8 and R8b were re-run with the reason tightened to an empty result list.
- **Gates:** spec-lint, docs-lint and docstring-lint pass at the completion commit.
- **Outside finding, recorded and not fixed:** `docs/architecture.md` near line 740 still points at
  "(§12, *Whether a full client queue is retried*)", an item SPEC-113 closed. The text sits just
  above that paragraph's SPEC-113 superseded marker. It names no row this spec moved.
