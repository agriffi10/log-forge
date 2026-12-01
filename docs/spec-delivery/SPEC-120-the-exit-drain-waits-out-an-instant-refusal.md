# Completed Spec — SPEC-120: The Exit Drain Waits Out an Instant Refusal

## What was completed?

- **The run to the deadline (FR-001, FR-002, #30).** `Worker._emit` reads `self.sink` once and
  hands `_engine.run_delivery` a `ToDeadline(room=Worker._exit_room, wake=Worker._exit_wake)` for
  an exit batch under a `shutdown()` deadline whose sink graph `_sink_arg.package_graph` calls the
  package's own. `_run` makes the budget's `(s + 1) × (w + 1)` rounds unchanged, then goes on:
  `_wait_to_deadline` waits `min(delay, room)` on the wake, clears a set wake and asks the room
  again, and answers `go`, `declined` (room spent) or `abandoned` (deadline replaced by none).
  `RunContext.last` is true from the budget's last round on with no edit. `Delivery` gains
  `past_budget` and `waited`; `_exit_longest` takes the run's time less `waited`, and
  `_exit_past_budget` sends a batch past its budget to `_emit_pending`'s failed branch, so it
  records no rate. `claim_stop`'s takeover sets `_exit_wake` after `_lock` is released;
  `_reinit_after_fork` rebuilds it. New tests: `tests/test_exit_to_deadline.py`.
- **The record (FR-005).** §12: #30 under *Resolved*; three new *Open* items (the `sink_factory=`
  and `MultiSink` parity gap, the late recovery that can outrun the deadline by one round, beside
  *The exit drain sizes a batch from a rate it measured earlier…*, and a child forked inside a
  round); the timing item's sighting of 2026-12-01. Seven decisions dated 2026-12-01 (three in
  `sink-lifecycle/`, two in `sink-delivery/`, two in `pipeline/`); invariants 3 and 6; the
  architecture engine and stop-signal paragraphs; README; inventory; the triage page;
  `docs/release-notes/v1.3.2.md`.
- **Deviations.** Docstrings beyond FR-005's list that the sweep found unqualified were corrected
  at completion: `sinks/base.py`'s `Sink` (the 1.x total holds for a caller's sink at exit) and
  `sinks/kafka.py`'s class docstring (a `RETRYABLE` full-queue refusal goes on past the budget; an
  `UNKNOWN` never does).
- **An outside finding, already recorded.** `HTTPSink.close()` releases nothing, so a closed
  `HTTPSink` still answers `RETRYABLE` and its exit run goes on to the deadline. That is the
  settled *A sink that released its transport refuses; one that released nothing keeps accepting*
  (`docs/decisions/sink-delivery/`), so no §12 item was filed; the exit-drain decision and the
  release notes state the consequence.

## What changed from earlier specs?

- SPEC-072's engine budget is the whole run only for runs not handed a `ToDeadline`; SPEC-062's
  decline is now the only end of a run to the deadline short of delivering it.
- SPEC-068's takeover also wakes the exit wait. SPEC-105's rate rule skips a batch past its budget.
- `tests/test_exit_drain_batches.py`: the refused-`HTTPSink` cap test and the three slow-`SQSSink`
  rows now use subclasses (`_CallersHTTPSink`, `_CallersSQSSink`), which keep the 1.x exit they
  measure.

## Verification

**The reproduction.** `docs/audits/2026-11-14-probes/core-pipeline/spec104_nats_exit_latch.py` fails at base
and head alike: its fake `JS.publish` rejects the keyword arguments `NATSSink` now passes (every
round reads `NATSSink publish, TypeError`). A copy whose two fake `publish` methods take
`**kwargs`, at `2d379c5f`, met the criterion on 3.13.1 and 3.12.12, two runs each: `reconnect exit
1000 2 10` delivered 2,000 (`batch_lost=0`) in 3.5 to 3.7 s; `dead exit 1000 2 10` took 9.90 to
9.91 s, every event acked or in `batch_lost`, `lines=2`, as `dead exit 1000 2 3` (2.90 to 2.91 s).
The copy at the base lost 1,980 in 0.02 s on `reconnect`. The audit file stays frozen.

**The stop-signal census (FR-003), re-run at the build's base `9f212b92`** (its `src/` is
`11508cdd`'s), over `src/log_foundry/sinks/` for `log_foundry_stop_signal`, `stop_signal_of`,
`_retry.wait`, `pause_on` and `.is_set()`: the readers inside a round are `KafkaSink._await_reports`
and `GooglePubSubSink._await_round` (each answers `UNKNOWN` once the set signal ends its wait, so a
down broker's batch gains no wait; a full local queue, `BufferError` or `FlowControlLimitError`,
answers `RETRYABLE` and is retried until the deadline, which the diff review found and a test row
now pins) and
`HTTPSink._send`'s nested run (off `deliver`'s chunk path). Every other hit is a constructor
attribute, a docstring, a wrapper's forwarding setter (`FilteringSink`, `TransformSink`,
`LogstashSink`, `MultiSink`, `SentrySink`, `_FactorySink`, `_wrapper`) or the engine's own reads.
No shipped `deliver` answers `RETRYABLE` because its signal is set.

**FR-005's sweep** (`git grep` for its six phrases over `src/`, `docs/decisions/`,
`docs/architecture.md`, `docs/invariants.md` and `README.md`, the generated index left out; line
numbers at this ritual's commit):

- *Qualified for the rounds past the budget:* README 1167; architecture 524, 528 (the blockquote
  after them); invariants 308; the verdict-engine decision 4, 13; the FIFO decision 4;
  *A shutdown shortens a wait* 7; the exit-drain decision 17, 30; `_engine.py` 1743, 1938, 2315;
  `_socket.py` 333, 335; `sns.py` 61, 63; `sqs.py` 92, 94; `http.py` 2088; `file.py` 698, 1120;
  `stdout.py` 131, 439; `base.py` 211; `kafka.py` 231.
- *History entries:* the backlog decision 174; the verdict-engine decision 26; *A shutdown
  shortens a wait* 23; architecture 4547 (a *Resolved* item's closer).
- *A wait FR-001 left unchanged* (a sink's own wait, the inline adapter, a close, a swap, a forked
  child): README 1839; architecture 6439, 6567; invariants 344, 368, 419, 420; the swap decision
  202; the client-buffered decision 38, 71; the forked-setter decision 138; the worker-build
  decision 17, 85; the hand-while-a-stop decision 62; `_lifecycle.py` 1778, 2844, 6811;
  `_retry.py` 337; `kafka.py` 229, 724, 725; `pubsub.py` 97, 104, 437, 443, 595; `verdict.py` 363;
  `nats.py` 506 (struck).
- *Another sense* (a body or a write cut short, "nothing waits to be sent"): README 947; invariants
  846; the two 2xx decisions 17, 31, 37; *After a status line* 28; the delivery-report decision
  43; the file-write decision 13; `file.py` 234; `honeycomb.py` 327; `http.py` 3073, 3556;
  `otlp.py` 263; `kafka.py` 225.

**Mutants: 14 planted** (the plan's M1 to M13 and M5a), each killed but M5a, the eligibility's
deadline check alone, an equivalent mutant as FR-002 records; M5 and M5a together hang T3.4's
shutdown. **Tests past the
budget elsewhere:** only the four `test_exit_drain_batches.py` rows above, with and without extras;
none at teardown. **Integration:** all nine services, `--all-extras`, `tests/integration -n 0`:
229 passed; the unit suite with `LOG_FOUNDRY_EXTRAS=1`: 14,346 passed, 18 skipped, exit 0.

**The pending line (system-frame diff review, invariant 2).** A supervisor that kills the process
inside the past-budget wait left the exit backlog unannounced: the reviewer's probe, a 30 s exit
drain against a dead `HTTPSink` holding 900 events, killed at 5 s, wrote only the steady batch's 30
events' lines, where `11508cdd` announced all 900 in 0.04 s. The first exit run of a drain that
passes its budget now writes one pending line at once, outside the exit fold
(`Worker._announce_retrying`, through `ToDeadline.passing`): `retrying N event(s) to <Sink> until
the shutdown() deadline, X.Xs away`, with `; M submission(s) still queued`. Re-run with that probe
against this branch, killed at 5 s: `retrying 30 event(s) to HTTPSink until the shutdown()
deadline, 30.0s away; 280 submission(s) still queued`, the only record of the 870 held. It is a
pending line, never a loss, so each loss is still announced once by the line that settles it.
Tests: the line once across three exit batches that each pass their budget, and on stderr before
the first wait ends; none for a run delivered within its budget. The mutant that drops the write
turned the first red on the line count.

**A worker built during a shutdown that has spent its deadline** (probed for the system frame).
A shutdown that found no worker parks inside the orphan sink's close; a `@trace` then builds the
late worker over a dead bare `HTTPSink`, five spans are logged just before the close is released
with 0.05, 0.1 or 0.2 s of the 2.0 s budget left, and `_shutdown_worker` stops that worker with
what remains (the same `stopping_worker.stop(...)` call stops an `_Operation.publishing_worker`).
At 0.05 and 0.1 s its exit batch made one round and was declined inside its budget, 15 events in
`batch_lost` with the declined line; at 0.2 s it made its four budget rounds and one past them,
wrote the pending line (`0.2s away`), and was declined. Every run: the shutdown returned in 1.90
to 1.95 s against 2.0, the late worker's thread had ended, `unaccounted == 0`. So such a worker's
events are counted and announced (declined), and the bound holds.

**A coverage limit: no model or soak cell reaches the new wait.** The model's HTTP family is
`HTTPRecorder(HTTPSink)`, a subclass, so `_sink_arg.package_graph` answers `None` and its exit
keeps the 1.x budget; every other model sink is the test's own class. The run to the deadline is
covered by `tests/test_exit_to_deadline.py` and the suite's shipped-sink tests only. Adding a model
family for it is out of this spec's scope.
