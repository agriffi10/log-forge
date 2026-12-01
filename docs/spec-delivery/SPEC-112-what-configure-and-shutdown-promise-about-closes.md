# Completed Spec — SPEC-112: What configure() and shutdown() Promise About Closes

## What was completed?

Built in six commits on `spec-112-closes`: `db2a4a0f` (Phase 0, spec corrections), `5066f0e0`
(FR-005, FR-003), `32c8f71d` (FR-004), `bf06137b` (FR-001), `1d38c8c5` (FR-002), `fbf2a3ea`
(release notes). Names are in `docs/component-inventory.md` (*released-sink refusal*, *handed-sink
exit close*, *refused frame read*).

- **FR-001, a released sink is refused at `configure(sink=…)`** (Q1 and its same-day sub-ruling).
  `refuse_released` beside `require_sink`, outside a library lock section, and the same check in
  `stamp(..., handed=True)`'s write section; the rule's one home is `_released_at`, over
  `_refusal_graph` (`_walk_beneath`, so a duck-typed wrapper is seen into). `_Entry.closing`,
  raised by `_begin_close` with the epoch read and dropped where `_settle_close` sets `closed`,
  closes both race windows. New: `tests/test_released_sink_refused.py`.

  **FR-001's measured set, by test id, with each disposition.** An instrumented `stamp` over a
  full run before the change recorded the first 36; the full run after it added the last four.
  Ids are as they were measured; where a test was renamed, the new name follows.

  - `tests/test_delivery_paths.py::test_a_swap_between_emit_and_deliver_sinks_takes_effect_per_batch`:
    rewritten, the third sink is a second engine sink rather than the first handed back.
  - `tests/test_delivery_paths.py::test_counts_survive_a_shutdown_and_a_new_worker`: flipped to
    the refusal, renamed `test_counts_survive_a_shutdown_and_a_hand_back_is_refused`.
  - `tests/test_delivery_paths.py::test_counts_survive_a_swap_and_back`: flipped to the refusal;
    `health().sink` now reads B, still configured.
  - `tests/test_invariants_model.py::test_the_sequential_driver_holds_the_state_table[seedN]`, for
    seeds 1, 2, 5, 7, 8, 10, 13, 14, 16, 18, 19, 20, 21, 22 and 23: rewritten, the install draw no longer wraps a recorder the library closed.
  - `tests/test_orphan_sink_handoff.py::test_a_sink_a_retired_worker_holds_still_gets_a_usable_signal`:
    flipped to the refusal, renamed `test_a_sink_a_retired_worker_holds_keeps_its_set_event_and_is_refused_again`.
  - `tests/test_orphan_sink_handoff.py::test_a_sink_emitted_to_after_shutdown_still_backs_off[reconfigured]`:
    flipped to the refusal; the next log finds the event set, as `logged-again` does.
  - `tests/test_owed_closes.py::test_a_sink_written_to_after_its_close_is_owed_another[orphan]` and
    `[worker]`: became FR-001's AC-1 test, renamed `test_a_sink_a_swap_closed_is_refused_when_handed_back`,
    with `BufferingSink` and `FileSink`.
  - `tests/test_ownership_record.py::test_a_sink_re_handed_while_its_close_is_parked_stays_strong_and_unclosed`:
    became AC-2, renamed `..._is_refused_and_ends_closed`.
  - `tests/test_reentrant_stop_signal.py`: `test_a_build_inside_a_stops_second_pass_close_keeps_that_close_short`,
    `test_a_late_hand_after_a_fresh_worker_leaves_the_sink_its_own_set_event`,
    `test_a_retarget_inside_a_stops_second_pass_close_keeps_that_close_short`,
    `test_a_retarget_onto_a_sink_a_shutdown_is_closing_hands_it_nothing_again`,
    `test_a_retarget_onto_a_sink_a_shutdown_is_closing_leaves_that_close_the_shutdowns_signal[built-elsewhere]`
    and `[built-on-it]`, `test_a_retarget_with_no_stop_running_hands_at_once_during_a_close`,
    `test_a_worker_built_in_a_stops_tail_delivers_on_the_set_event_until_a_configure` and
    `test_an_orphan_log_after_the_last_take_finds_the_sinks_own_set_event`: each flipped to assert
    the hand-back's refusal; the SPEC-098 paths after it are a §12 item.
  - `tests/test_shared_sink_swap.py::test_a_swap_during_a_shutdown[forward]`: flipped to the
    refusal.
  - `tests/test_stable_stop_signal.py::test_configuring_a_wrapper_of_sinks_a_shutdown_set_clears_every_event[factory]`
    and `[multi]`, and `test_one_hand_per_installation_across_the_sequence`: rewritten on a sink a
    `shutdown()` set and never closed (one that expired with the drain thread inside the sink), so
    they still exercise the reinstall clear on a sink that is not released; a mutant that clears
    nothing reddens all three.
  - Added by the run after the change: `tests/test_invariants_model.py::test_the_install_draw_reaches_both_wrappers_in_half_the_seeds`
    (the `Mine` floor below); `tests/test_shared_sink_swap.py::test_a_swap_during_a_shutdown[reverse]`
    (accepts either outcome, since FR-001 leaves the take race to whichever comes first and the
    sink is closed once either way); `tests/test_ledger_write_sites.py::test_every_ledger_write_is_single_writer_or_locked`
    (the slot was named `handed`, a ledger count's name, and is `given`);
    `tests/test_worker_predicate_roster.py::test_every_worker_predicate_is_classified` (rows added).
- **FR-002, a handed sink nothing wrote to is closed once at exit** (Q2, Q16). `_close_handed`
  after the drain's closes, within its one grace, under one keep seeded with the released sinks;
  the drain handler binds `_exit_drain` at its five sites, and `stamp` registers `_exit_closes`
  only while no library handler exists; the latch `Runtime._handed_closes_ran` is reset in a
  forked child and by `tests/conftest.py`. The spec's 22 rows are
  `tests/test_handed_sink_exit_close.py`, with the first diff review's `swapped-holder` and
  `swapped-duck` rows, which kill a mutant dropping the handed sinks from condition 5's holders.
  **A caller's handler that runs after the library's exit handler** and logs to a handed,
  never-written sink now finds it closed, so that log is refused, counted and announced, where at
  `b52cd38e` it was delivered: #80's shape under Q15, decided as document and pin, and pinned by
  `test_a_log_after_the_exit_closes_finds_a_handed_sink_closed` with and without a drain handler.

  **FR-002's measured set, by test id, with each disposition** (the full run after the change):

  - `tests/test_lifecycle_inventory.py::test_every_lifecycle_entry_has_a_home`: rows for
    `Runtime._exit_closes_registered` and `Runtime._handed_closes_ran`.
  - `tests/test_runtime_holder.py::test_the_lock_sites_are_the_base_commits`: the two
    `_state._owned_lock` sites `_register_exit_handler` and `_close_handed` add, said so.
  - `tests/test_sink_ownership.py::test_the_record_lock_is_last_in_the_process_order`:
    `atexit.register` permitted under the record lock, with its reason.
  - `tests/test_sink_release_roster.py::test_every_library_close_states_what_it_does_about_the_latch`,
    `::test_every_library_closer_goes_through_the_release_helper` and
    `::test_the_detached_requesters_still_bind_the_thread_they_are_handed`: `_close_handed_now`
    filed as an unjoined requester with its latch disposition.
  - `tests/test_worker_predicate_roster.py::test_every_worker_predicate_is_classified`: rows added.
  - `tests/test_signal_handler_calls.py::test_a_handler_that_raises_system_exit_has_its_held_stop_run`
    `[level-…]`, `[trace-first-…]` and `[trace-first-async-…]`: flipped from `closes=0` to
    `closes=1`, the exit's close of a sink handed and never written.
  - `tests/test_signal_handler_calls.py::test_a_held_configure_is_never_left_after_the_drain_it_would_race[stop-0]`:
    flipped to `other_closes=1`, made at exit, under Q2 and Q16; after the fourth diff review it
    reads `other_closes=0` again under Andrew's ruling of 2026-11-30, since `other` is the caller's
    own class, and its docstring says so. The `level`, `trace-first` and `trace-first-async` rows
    of `test_a_handler_that_raises_system_exit_has_its_held_stop_run` read `closes=0` for the same
    reason; `tests/test_api.py::test_configure_without_ever_logging_is_closed_once_at_exit` became
    a `shipped`/`callers-own` pair (1 and 0); and `tests/test_runtime_state.py`'s handed-sink setup
    now hands a `FileSink` beside a `MemorySink` worker sink.
- **FR-003, `shutdown()` is terminal once it has stopped a worker** (Q3). README, docstrings, §9,
  §13 and two decisions; the gate in `tests/test_lifecycle_transitions.py` now reads the README and
  every fence. The sweep of `README.md`, `docs/` (less specs, delivery docs, audits and release
  notes) and `src/` for `terminal`, `never comes back`, `stop for good`, `idempotent` and `only the
  first call` on a line with `shutdown` finds, besides the corrected sites, only: `worker.py:1317`
  (the retired-worker line, kept by the spec), `worker.py:1548` (`Worker.shutdown`'s own expired
  path), `architecture.md` §13's and the inventory's "terminal failure" of the drain loop, and
  §12's record of the item.
- **FR-004, a refused frame read is read as no frame.** `caller_frame`; `open_command_swap` and
  `end_command_swap` take `FrameType | None` and never match `None`; `_on_stack` reads a refusal as
  not on the stack. New: `tests/test_frame_read_refused.py`. **Measured, not fixed:** a
  `KeyboardInterrupt` from the hook on the second read makes `configure()` raise it, the token and
  slot end clean, and the taker stays with one deferred deadline that `_live_taker` then drops, so
  the stop deferred to that change never runs; a later explicit `shutdown()` works (§12).
- **FR-005**, invariant 3's closer-grace sentence and the closing-sink decision (Q13).
- **After the second diff review: the selection rewritten, not patched.** Three defects of one
  class had recurred in condition 5's per-candidate test (a sink filtered by truth, so a falsy
  one, or one whose `__bool__` raised, cost the handed sinks their closes; two candidates holding
  each other never closed; a caller's wrapper over a sink an expired drain was still inside
  closed). `_handed_selection` now reads each holder's graph once (`_holder_graphs`, under one
  `_MARKING_CEILING` budget for the whole exit), builds a member-to-holders map, excuses a
  candidate by an outside holder or by a candidate it does not hold back, closes a cycle with no
  outside holder together, skips a caller's wrapper reaching a released, owed or in-flight sink,
  absorbs a fault per sink, and fails closed with one line past the budget. A corpus in
  `tests/test_handed_sink_exit_close.py` holds it: a falsy sink, a raising `__bool__`, a dead
  proxy, a mutual pair, a 3-cycle, a cycle with an outside holder, a chain, a diamond, a candidate
  that holds its outside holder back, a fault reading one sink, the budget, and the
  expired-drain caller's wrapper beside its `MultiSink` twin. Each rule was mutated once and each
  mutant killed: cycle, outside holder, owed skip, per-sink absorb, budget. The close-only
  handler's stop is now published as a running stop (a mutant that does not publish it makes a
  handed sink's nested `shutdown()` wait 2.01 s). `configure()` reads the graph once and hands it
  to `stamp`. FR-003's gate gained "stops for good", "doesn't"/"won't come back" and any "is
  terminal", a subject rule, and lost the "found no worker" exemption. **A `weakref.proxy` to a
  released sink is accepted**, root or member: the read does not go through a proxy (§13).
- **After the third diff review (an execution frame).** Its seven probes found the class still
  open (q1 a shipped wrapper over a caller's wrapper over a written sink, q2 caller's wrappers in a
  cycle, q3 the configured sink closed under a detached close's log, q6 an outside holder's read
  fault). It brought U (released, owed and in-flight sinks, and the graph of every live holder
  outside the candidates), the keep seeded with U, the configured sink closed inline before the
  detached closes, fail-closed on an outside holder's fault, and
  **`tests/test_handed_exit_property.py`**: random small sink graphs and states, the real exit run
  per seed in a child, judged against an oracle from the run and the drawn edges, sixty fixed
  seeds and more under `LOG_FOUNDRY_EXIT_PROPERTY_SEEDS`. Its rules 1 and 2 over caller's
  wrappers were removed in the fourth round, below. **The budget, measured (the q4 probe):** a
  graph of about 100,000 sink-shaped objects costs about 0.93 to 0.99 s of CPU to read before
  failing closed, and the cap is exact: one visit short of a small graph's need closes none.
- **What the property test does not draw, and why.** A caller that closes its own sink graph
  during the exit, through a wrapper the library never held, is drawn only as a shipped wrapper
  over one leaf. With a second member, or a caller's wrapper beneath, the exit can close a sink
  that graph is about to close: a close holds no sink (`_Close`, SPEC-079), so the exit sees only
  the members already closing. The same holds for a close of such a graph that finished before
  the exit drain began. Recorded under invariant 5's exceptions; not fixed here.
- **After the fourth diff review (a guard-power frame): the exit's close stops at shipped sinks.**
  A `weakref.proxy` (as the root, or under `MultiSink` or `FilteringSink`), a caller's `Sink`
  subclass holding its member through a helper object or a nested container, a bound method and a
  closure each hid a member from `_walk_beneath`, and the exit closed `x` twice where `b52cd38e`
  closed it once. **Andrew ruled (2026-11-30)** that the exit closes a handed, never-written sink
  only when its whole graph is the package's own with no proxy; a caller's own sink class stays
  open as in 1.3.1. `_handed_selection` now qualifies a candidate by `_the_packages_own` over
  every sink its read finds, and adds a non-qualifying candidate's graph to U.
  - **Removed, each vacuous under the ruling:** rule 1 (a caller's wrapper in a candidate's graph
    reaching U) and rule 2 with its in-graph half, `_tangled` (a caller's wrapper whose member is
    reached a second way), because no qualifying graph holds a caller's wrapper; the direct-member
    read `_GraphReads.members`, used only by `_tangled`; the excusing of a candidate held by
    another, since a package sink holding one through an attribute never forwards to it, so every
    qualifying candidate now takes itself and the keep skips it in any forward; and the chosen
    test against the in-flight ids, which a candidate in flight already fails as released.
  - **Kept:** U, the keep seeded with U, the one budget, per-sink absorption, the configured sink
    closed inline first, and `in_flight_at_start`. Under the ruling the last is equivalent: every
    member of a qualifying graph has a record entry (the stamp records a package graph by
    position), so a member closing at the drain's start is already marked released. Its mutant
    and the in-flight half's both survive the property test for that reason.
  - **Two extensions, both following the ruling's reason, flagged for Andrew.** A `CallbackSink`
    whose `on_close` is set runs the caller's code at close, so it does not qualify
    (`_fork._CLOSE_HOOK_SLOTS`, `_close_runs_a_hook`). And a live holder outside the candidates
    that is not all the package's own fails the exit closed with one new line (`_HANDED_HIDDEN`):
    with `x` handed and never written, a written caller's sink whose `close` called `x.close`
    through a closure or a bound method had `x` closed twice under the ruling as first built
    (measured, `outside_hidden.py`); it is closed once now.
  - **The read reaches every forward**, checked by building each shipped wrapper whose `close`
    releases a sink (`MultiSink`, `MultiSink` over one member twice, `FilteringSink`,
    `TransformSink`, a `MultiSink` subclass, a nested mix, a built `_FactorySink`, `LogstashSink`
    and `SentrySink`) over recorded package leaves, reading its graph as the selection does, closing
    it, and recording every sink `release()` was asked to close: none was missing from the graph.
    By grep, those six classes are the only shipped `close` bodies that release a sink; the others
    close a transport.
  - **Tests.** The rows' `Rec` is now a `MemorySink` whose shipped `close` the child records on the
    class itself; rows 19, 22, 23 and 24 change; rows `proxy-root`, `multi-proxy`,
    `filtering-proxy`, `helper`, `outside-closure`, `outside-bound`, `callers-own` and
    `callback-hook` are added. The property test draws every hidden edge kind, judges from the
    drawn edges, attributes a close to the exit by time and by handed root, and adds a liveness
    check; its fixed seeds draw each fourth-review shape. Mutants killed: a proxy allowed, one
    non-shipped node allowed, the outside holder not failed closed, the keep unseeded, the callback
    hook ignored; a selection that closes nothing is killed by the liveness check and survives
    without it. The removal of the in-flight half of U and of `in_flight_at_start` each survive:
    equivalent under the ruling, as above. Over 2,060 seeds (the sixty and 2,000 more) the test
    passed. Its oracle leaves out of U what a candidate that is not the package's own reaches,
    since the library never closes that candidate, and exempts what such a candidate reaches from
    the liveness check, since the selection adds the part it can read to U.
  - **`_exit_drain`'s docstring corrected:** a daemon thread's `shutdown()` does not make the drain
    merge. The drain runs alongside it, waits within its own grace for the close in flight, then
    runs the handed closes (measured: the written sink closed once, by the daemon's stop).
- **After the fifth diff review: a latch, the closed guard, and `in_flight_at_start` removed.**
  - **The latch.** The live-holder rule saw only live caller's sinks: one written, closed by a swap
    and collected (b05, over all five hidden edges), or kept only inside a collected `MultiSink`
    (b09), let the exit close `x` a second time. `_CloseRegistry.foreign` is set, under the
    registry's leaf lock, in `arm` and in `_enter` (which every release reaches) the first time the
    sink is not the package's own (`_not_the_packages_own`, a failed read counting as not), and
    `_handed_selection` fails closed on it with the `_HANDED_HIDDEN` line. `_clear_after_fork`
    clears it (a child releases none of the parent's sinks) and so does `tests/conftest.py`'s
    reset (one test's caller sink would otherwise turn off another test's exit closes). The live
    check stays beside it. Rows `collected-helper`, `-nested`, `-bound`, `-closure`, `-proxy` and
    `collected-wrapper`; the property test drops holders (`del` and `gc.collect()`) in some seeds,
    and its oracle reads "ever written or closed" for a caller's sink.
  - **The closed guard.** `_closed_by_its_guard` skips a candidate whose `ClosedGuard`, or its
    socket transport's, reads past `OPEN`, from instance namespaces only. Guarded: `FileSink`,
    `RotatingFileSink`, `SQLiteSink`, `PostgresSink`, `RabbitMQSink`, `ClickHouseSink`,
    `EventHubsSink`, `KafkaSink`, `MongoDBSink`, `RedisSink`, and `SyslogSink` and `LogstashSink`
    in socket mode through their transport. Not guarded, so closed again when the caller closed
    them: `MemorySink`, `StdoutSink`, `NullSink`, `CallbackSink`, `LoggingSink`, the HTTP and cloud
    sinks, every wrapper, and any member a caller closed itself. Recorded under invariant 5, in
    the README and the release notes. Rows `caller-closed-memory` and `caller-closed-multi`, and
    `test_a_shipped_sink_the_caller_closed_is_skipped_where_its_guard_says_so` (`file`, `stdout`).
  - **The in-flight half of U** gets `test_a_handed_sink_beneath_a_holder_whose_close_is_in_flight_is_left_to_it`
    (g02, with the closer grace cut to 0.3 s so the drain stops waiting before the holder's 1 s
    close returns). It kills both of the review's mutants, the in-flight holders dropped and no
    in-flight ids, which the property test does not.
  - **`in_flight_at_start` removed** (the review's mut3 is equivalent): the record's closing and
    closed marks hold a close the drain waited for, and `_exit_drain`'s docstring now says so.
- **After the sixth diff review: injected clients, and the latch moved into `release()`.** A
  shipped sink over a client the caller injected is not the package's own
  (`_fork._holds_an_injected_client`, reading `_OWNERSHIP_FLAGS`): eight sinks gained the flag
  the other eight had (`AzureEventHubsSink`, `KafkaSink`, `GooglePubSubSink`, `FirehoseSink`,
  `KinesisSink`, `SNSSink`, `SQSSink`, `SentrySink`), and
  `test_every_injected_client_sink_records_whether_it_owns_its_client` holds all sixteen, set
  before the build rebinds the parameter. The latch is set by `_CloseRegistry.note_release`, which
  `release()` calls once `releasable` has passed; the arm-site and `_enter` sets are gone. A
  written caller's sink the library never closes runs none of its code, and one still alive at
  exit is caught by the live check. Rows `injected-producer`, `-written` and `-collected` (k01,
  k02), `caller-closed-syslog` (the socket-transport guard), and the fork tests with a latched
  parent and with a refused inherited take (m02). `NATSSink` is named among the unguarded sinks.
- **Mutation runs:** every guard named above was mutated once and each mutant killed. The
  once-only latch survived until the ordering test gained a sink handed in a later `atexit`
  handler.
- **Deviations.** `MINE_SEEDS_FLOOR` lowers SPEC-101's coverage floor for `Mine` from 12 to 8 seeds
  (measured 9): FR-001 removed the draws that wrapped a closed recorder, and wrapping other
  recorders added none; accepted by the orchestrator. The model's exit step stays
  `_shutdown_worker()` alone. One FR-004 test assertion was dropped as SPEC-078 behaviour rather
  than this spec's. The API example's import was corrected at completion.

## What changed from earlier specs?

- **SPEC-045:** a hand-back is refused, not "supported"; its delivery doc carries a marker.
- **SPEC-098:** the reinstall clear now applies only to a sink not released.
- **SPEC-097:** the held-configure `[stop]` row closes `other` once at exit.
- **SPEC-101:** the `Mine` floor above.
- **Decisions rewritten, each with a 2026-11-30 History entry:** sink-lifecycle *A sink factory
  builds each process's own sink lazily…* (widened, with the sub-ruling), *A `shutdown()` that
  stopped a worker, and a captured sink…* (retitled) and the closing-sink decision (Q13); pipeline
  *The close is once-only…* (partly reversed, "after the emit" corrected to "before"), *Two drains,
  deliberately distinct* and *A shutdown waits for a swap in flight…*; public-api *Concurrent sink
  changes are serialized…*. Invariants 3, 5, 10 and 13.
- **§12:** the five items moved to *Resolved*. New open items: a member a caller's wrapper closed
  itself is accepted; a forked child accepts a sink its parent closed; a change published with no
  frame and never bound stays published; a `KeyboardInterrupt` on the second frame read drops a
  deferred stop; SPEC-098's re-install paths are no longer reachable through `configure()`.

## Verification

Gates green locally on the branch. The integration suite, which Docker's absence left owed, ran
green on PR #443's CI at `84d088a0` ("sinks against real services"), with the other eight checks.
