---
type: Decision
title: "A shutdown shortens a *wait*; it must never skip *work*"
description: "the stop event is set for the whole of `_final_drain`, so any sink consulting it to do *less* degrades itself on the exit drain — the one path a serverless process has; past the retry budget of an exit batch of a bare shipped engine sink the shutdown bounds the engine's wait by its deadline rather than shortening it. (SPEC-038, SPEC-120)"
---

**A shutdown shortens a *wait*; it must never skip *work*** — `Worker.shutdown` sets the stop event **before** joining the drain thread, so it is set for the whole of `_final_drain`. Any sink consulting it to do *less* is therefore degrading itself on the exit drain, which is the one path a serverless process has. Measured four times in one spec: `HTTPSink` ending its 413 search delivered **nothing** of a 2,000-event backlog that had been going out in 30 requests; `KafkaSink` cutting its flush to zero delivered **0 of 11**, since `produce()` is a local hand-off and `flush()` is the only thing that drains the producer. `_retry.wait` is the one place the signal belongs — it shortens a backoff and cancels no attempt. (SPEC-038 FR-001 AC-4a, FR-006 AC-3) **Refined by SPEC-062:** the worker may decline the *start* of a retry predicted to end after the `shutdown()` deadline, because that retry is not work the process gets; ~~the first attempt is never declined~~ and no attempt in flight is cut short. **Refined again by SPEC-090:** only the first attempt of the exit drain's first batch is never declined, since the exit drain now sends its backlog in several batches; a later exit batch predicted to end after the deadline is declined unattempted and counted, which is not work the process gets either. See *The exit drain declines a retry, or a later batch, predicted to end past the shutdown deadline* (`docs/decisions/sink-lifecycle/`). **Refined again by SPEC-120** (Andrew's rulings Q5 and Q17 of 2026-11-30 and of 2026-12-01): an exit batch of a shipped engine sink configured bare makes its budget's rounds as before, their waits still cut short by the set stop, and then goes on retrying until the `shutdown()` deadline. For those rounds past the budget a shutdown no longer shortens the engine's wait; **it bounds it**, each wait capped to the room the deadline leaves, on the worker's private `_exit_wake` rather than the stop event. Nothing here is reversed: no round does less, no attempt in flight is cut short, and the stop event is still set for the whole of `_final_drain`, where a sink's own waits still end at it. The difference is more work, not less: a destination back before the deadline takes the batch.

## History

### 2026-12-01

- **Refined** by SPEC-120 FR-001 and FR-002, on Andrew's rulings Q5 and Q17 of 2026-11-30 and his
  ruling of 2026-12-01: past the retry budget of an exit batch of a bare shipped engine sink the
  shutdown bounds the engine's wait by its deadline rather than shortening it. The fence names
  that case; title and file name unchanged, since every wait the stop shortened before is still
  shortened, and no work is skipped.

### 2026-11-16

- **Refined** by SPEC-090, not reversed: the entry of 2026-11-03 below says the first attempt of
  every batch is always made, which now holds for the exit drain's first batch only. A sink still
  does no less inside an attempt and no attempt in flight is cut short; the worker declines a later
  exit batch before its first attempt when the longest attempt seen predicts it would end after
  the deadline. The decision it points to was retitled in place, from *The exit drain declines
  only a retry predicted to end past the shutdown deadline*.

### 2026-11-03

- **Refined** by SPEC-062, not reversed. A sink still does no less inside an attempt, and the first attempt of every batch is always made. The worker declines only the start of a retry predicted to end after the caller's deadline, which the join would abandon anyway with the sink left open. The reasoning is in *The exit drain declines only a retry predicted to end past the shutdown deadline*.

### 2026-08-10

- **Settled.**
