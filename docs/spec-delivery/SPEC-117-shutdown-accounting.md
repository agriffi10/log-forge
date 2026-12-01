# Completed Spec — SPEC-117: Shutdown Accounting

## What was completed?

- **The sentinel at the claim (FR-001, #19).** `Worker.claim_stop` queues `_SHUTDOWN` when it wins
  the gate fresh, inside its `_lock` section, unless the drain has finished, swallowing
  `queue.Full`; `stop()` no longer queues it, and `_join_taken_over` is deleted.
  `_lifecycle._shutdown_worker` is unedited. The worker queue's mutex is a leaf under `_lock` and
  under `Worker._lock`.
- **The bound record and the line (FR-002, #17).** `_CountingQueue.past_bound`, set by
  `fix_bound()` where `_final_drain` reads its bound and `_terminal_failure` its figure, by `_run`'s
  end and by the two fork branches no drain reads; `put_reading_bound()` returns it from the
  submit's own put section, and `Worker._offer` returns `LATE` or `LATE_UNTAKEN`, carried through
  the four-tuple `_SweepResult` to `_settle_late(late, late_untaken)`. The line counts
  `Worker._late_untaken` only; `submitted_after_shutdown` keeps its generous count.
- **The factory's clear (FR-003, #34).** `configure()` reads `_lifecycle.retirement_count()`
  before `reinstall_signals` and calls `_lifecycle.record_factory_install(wrapper, seen)` after it
  when it built a `_FactorySink`; `_FactorySink._hand` calls
  `reinstall_built_signals` before its offer. The adopted child wrapper keeps the parent's record.
- **The record (FR-004).** §12: the three items under *Resolved*, five new *Open* items; three
  decisions dated 2026-12-01 (two in `pipeline/`, one in `sink-lifecycle/`); invariant 3; README;
  the triage page; two inventory rows; `docs/release-notes/v1.3.2.md`. New tests:
  `tests/test_shutdown_accounting.py`. Probe: `core-pipeline/spec117_submit_cost.py`.
- **Reading (b), adjudicated in the spec.** The clear as first written marked entries unhanded
  and hung a forked child inside SPEC-083 FR-004's setter (3 of 3). Clearing in place and keeping
  the handed mark ran the full suite green, its only red the predicate roster asking for the new
  sites; it does not re-run the setter, the one divergence from `reinstall_signals`.
- **Deviations.** The build's decision reads the count before the stop tokens (the spec allowed
  either order), so a park in `_no_stop_running` has both reads behind it. `_lifecycle` narrows the
  `object` wrapper to a `_FactoryRecord` Protocol by exact class instead of casting to the class.
  `test_the_builds_decision_is_made_inside_the_record_lock` drops the reinstall test's
  "set while parked" assertion, because the first stop already set the event. Docstrings beyond
  FR-004's list that described the changed code were corrected too: `config._change_sink`,
  `decorator`'s `_HandIn`, `_SweepResult` and both sweeps, and `decorator._flush`.
- **Diff review frame 2 changed two mechanisms the spec first stated.** The fresh win's sentinel
  put moved inside `claim_stop`'s `_lock` section, so a losing `shutdown()` cannot return and set
  the worker's event before a direct `stop()`'s put lands; this adds `Worker._lock` then the queue's
  mutex to the lock order (`Runtime`'s docstring and the pipeline decision say so). And
  `configure()` now reads the count before its clear (`_lifecycle.retirement_count()`) and passes
  it to `record_factory_install(wrapper, seen)`, which records only when the count still equals
  it, so a whole `shutdown()` between the clear and the record leaves the factory unrecorded. With
  that comparison, the record's count-then-token order is one of two guards for a stop entering
  between its reads, so swapping them (M3.g) is now an equivalent mutant; the order is kept.

## What changed from earlier specs?

- SPEC-068 FR-006's takeover flag `_join_taken_over` is gone; the takeover never needed a put.
- SPEC-030's after-shutdown line, and SPEC-091's late count through `_offer`, now announce only a
  put past the final drain's bound (SPEC-090 FR-002).
- SPEC-098's stop-signal decision: a factory's build clears what a stop left set, in place.
- The README's 1.3.0 and 1.3.1 `sink_factory` exception is closed.

## Verification

Red on `a92095fc`, as the build ran them: both sentinel races left `_SHUTDOWN` queued; a late put
inside the bound wrote the line on submit and through both sweep callers; the running-total test
read lines 1 to 5; the #34 repro read the event as set.

**Mutants: 32; 31 killed, and M3.g equivalent since frame 2.** The build's 26, re-run on `ddd6fe3a`: M1.a–f, M2.a–i with M2.e2,
and M3.a–j. M1.a (the put moved back into `stop()`) fails both race tests; since `6c491c9f` they
assert `health().queued` first, and fail with `AssertionError: the sentinel was stranded behind the
final drain: queued=1` / `assert 1 == 0`. M2.h (the terminal figure sets no flag) is killed only by
`test_a_late_put_during_the_terminal_line_is_announced_at_its_put`, added for it; M3.h (the clear
as first written) by SPEC-083's fork test. Diff review frame 1 added four: X1, the sweeps summing
the offer code (`late += offered`), and X2, `range(late)` in `_settle_late`, both killed by the
past-the-bound sweep rows ("each counted once: 3"); X3, the build clearing only the built sink and
not its graph, killed by `test_a_factory_that_builds_a_wrapper_clears_the_graph_beneath_it` ("the
build did not reach S beneath the wrapper it built"); X4, `_reinit_after_fork` not zeroing
`_late_untaken`, killed by the retired-child test (`lines=[]`). Diff review frame 2 added two: Y1,
the sentinel put moved back after `claim_stop`'s `_lock` section, killed by
`test_a_direct_stop_that_wins_holds_off_a_losing_shutdown_until_its_put` ("the sentinel was
stranded behind the final drain: queued=1"); Y2, the install record without its comparison with
the count read before the clear, killed by
`test_a_whole_stop_between_the_clear_and_the_record_keeps_the_event_set` ("the build cleared an
event a stop set after configure()'s clear"). After frame 2's fix, M3.g (the record's two reads
swapped) survives as an equivalent mutant: the `seen` comparison catches the same stop.

**The mutex census, re-run on the base `a92095fc`.**
`test_no_thread_holding_the_queue_mutex_takes_the_lifecycle_locks` passes against
`git archive a92095fc src`: no thread holding the queue's mutex took `_state._lock` or
`Worker._lock` across a submit, a flush with a registry sweep, a sink swap and `shutdown()`. The
code lines that hold the mutex there: `worker.py:310-313` (built as an `RLock` with three
`Condition`s on it), `:1276` (`_enqueue`'s `put_nowait`), `:1377-1386` (`_offer`'s bounded
acquire, notify and release), `:1609` (`health`'s `qsize`), `:1863` (a marker's `put(timeout=)`),
`:2313` (`stop`'s sentinel `put_nowait`), `:2366` (`_queued_submissions`), `:2603`
(`_release_waiters`), `:2650` (`_terminal_failure`'s `qsize`), `:2737` and `:2752` (`_drain`'s
`get` and `empty`), `:3397` and `:3402` (`_final_drain`'s `qsize` and `get_nowait`), and
`_lifecycle.py:6541` (`_library_locks`, listing it for `in_section()`). Each runs only queue
internals under the mutex; the one library call, `_diag.is_a`, is a type read that takes no lock.

The submit cost was measured during the build with the probe, 21 interleaved samples per tree on
3.13.1: head median 609.7 ns against base `a92095fc` 717.8 ns, recorded in `ddd6fe3a`'s message;
re-run the probe rather than reuse the figures. Local gates on 3.13; Python 3.12 ran only the
touched modules. Not run: the integration suite.
