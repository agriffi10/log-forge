---
type: Decision
title: "A sink's wait is bounded, interruptible, and never taken on a destination's word"
description: "one drain thread means a sink's backoff pauses *all* delivery and spans `shutdown()`, so every sink waits on its own stop signal, which every stop sets (SPEC-098), and `time.sleep` is the wrong primitive. (SPEC-027, SPEC-038, SPEC-047, SPEC-098)"
---

> **Refined by SPEC-098 (2026-11-20).** The event a sink waits on is its own, assigned once per
> installation and set by every stop, not the worker's stop event; it stays set for a delivery
> after a stop with no `configure()` between, and a `configure()` that installs the sink again
> clears it. Read *the worker's stop event* below as *its own stop signal* for a sink; the
> worker's own retry still waits on the worker's event.

**A sink's wait is bounded, interruptible, and never taken on a destination's word** — one drain thread means a sink's backoff pauses *all* delivery, and it spans `shutdown()`, so `time.sleep` is the wrong primitive: every sink waits on the worker's stop event, pushed onto it by the worker (`hasattr` probe, as with `losses()`) so `sinks` still never imports `worker`. A wrapper sink forwards it to whatever actually holds the retry loop — set on a wrapper the signal reaches nothing, which moves the defect rather than fixing it. `Retry-After` is advice, not an instruction: clamped to `max_retry_after`, and rejected outright when non-positive or non-finite (the test is `not (value > 0)`, because `value <= 0` reads `False` for `NaN`). Zero is rejected too — a rate-limiting destination saying "wait zero seconds" is far more likely truncated than meant. `shutdown()` is bounded because a sink blocked *in* a call still holds the thread, and an expired one leaves the sink **open**: the drain thread may still be inside `emit`, and a leaked resource in an exiting process beats a corrupt write. It reports through `stopped_reason` (`"ShutdownTimeout"`) rather than a new field, extending SPEC-019's vocabulary as that spec intended. (SPEC-027, arch §9) **A bound belongs to the BATCH, and whose bound it is decides whether to add one or expose it** (SPEC-047). `NATSSink` awaited a JetStream ack per *event* over an unbounded batch — measured 25.01 s for five against a stalled server, with `_final_drain` handing the exit backlog over as one batch — which is SPEC-038's "a bound applied per item is `n × timeout`, not a bound" in a sink that spec did not reach. One `publish_timeout` now covers the call (since SPEC-114 FR-005, each round: `emit` makes up to two), each publish taking `min(DEFAULT_ACK_TIMEOUT, remaining)`; the bare remainder would give the *first* event a longer ack wait than the driver's own default. It reads no stop signal and declares no `log_foundry_stop_signal`: that await is **work**, not an inter-attempt wait. So is SPEC-104's wait, in which a `NATSSink` call waits for a publish abandoned at an earlier deadline until one `publish_timeout` after its abandonment: it continues that ack wait, ends inside the call's own deadline, and reads no stop signal, so a round of the exit drain waits too (*A driver's liveness flag is not evidence*). A call left with less than `RESUME_FLOOR`, a quarter of its `publish_timeout`, after that wait refuses rather than publishing into what remains, a round `RETRYABLE` and a `flush()` by raising (SPEC-114 FR-003); the wait itself is unchanged. `KafkaSink` gets **no** retry and no new bound — `produce()` is a 0.0001 s local hand-off and librdkafka's own retry is real (measured: the delivery callback at 300.18 s), so a second loop could only re-send messages the producer already owns, duplicating downstream against SPEC-018 and multiplying the worst case rather than bounding it. What was missing there was **reachability**, so `producer_config=` exposes librdkafka's bound and the five-minute default stands, since lowering it would drop what a process surviving a short outage delivers today. An argument the receiving backend cannot consume is a `ValueError`, never an ignore (SPEC-043) — but `publish_timeout` is outside that set, being the sink's own bound rather than a connect-time request. ~~The exit drain is still `(max_retries + 1) × publish_timeout` and can exceed `shutdown()`'s join; recorded in §12 rather than closed, because bounding the worker's retry of an already-bounded batch is every sink's question.~~ Superseded by SPEC-062: it was answered at the worker, which declines a retry predicted to end after the `shutdown()` deadline, so the exit drain fits the join plus up to two emits. **Superseded in part by SPEC-090:** `_final_drain` no longer hands the exit backlog over as one batch; it sends it in batches of at most 1,000 events unless a batch holds at most `batch_size` submissions, and the two-emit bound holds with the exit drain's first batch as the one whose first attempt is never declined (*The exit drain declines a retry, or a later batch, predicted to end past the shutdown deadline*). (SPEC-047, arch §12, §13)

## History

### 2026-11-30

- **Noted** SPEC-114 beside SPEC-104's wait: a `NATSSink` call left below the resume floor after
  that wait refuses rather than publishing, and `publish_timeout` bounds each round, of which
  `emit` now makes up to two. The wait itself, and this rule, are unchanged.

### 2026-11-20

- **Refined** by SPEC-098: a sink waits on its own event, every stop setting it; a hand ran on both paths before it, the orphan log's and the worker's (the build and `Worker.retarget`), and one offer now serves both (invariant 6).

### 2026-11-18

- **Noted** SPEC-104's wait on an abandoned publish beside the ack wait as work that reads no stop
  signal, so a reader of "every sink waits on the worker's stop event" does not take it for a
  backoff. Nothing here changes.

### 2026-11-16

- **Marked** where it measured `_final_drain` handing the exit backlog over as one batch: since
  SPEC-090 the exit drain sends it in batches by the steady drain's rule. A bound applied per item
  is still not a bound, since a batch of up to 1,000 events is still a batch; nothing here changes.

### 2026-08-06

- **Settled.**
