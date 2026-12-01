---
type: Decision
title: "An event a NATS round never handed to the driver is resendable"
description: "in a `NATSSink` round where something was published, an event `_publish_all` never handed to the driver is `RETRYABLE`, not sink-counted, and its `publish_timeout` line is `SETTLED_LAST`: a definitive non-delivery a resend cannot duplicate. A keyed JetStream publish that timed out or was abandoned is `RETRYABLE` and marked there too, resent under `Nats-Msg-Id`; any other raise there stays `REJECTED`, while a round that publishes nothing is answered whole as before, its raised publish resent and counted once per call it raised in. `emit` runs up to two rounds. (SPEC-102, SPEC-114)"
---

**An event a NATS round never handed to the driver is resendable.** `NATSSink` bounds a whole round
by one `publish_timeout`, and when the budget runs out partway through a batch, the events it never
reached are left unattempted. Until SPEC-102 a round where something else was published answered
them `REJECTED` and announced them `ALWAYS`, so the worker never offered them again. Since SPEC-090
a batch under a backlog grows to what the sink delivers in half a flush interval, so a JetStream
`NATSSink` whose budget was shorter than that lost the tail of a backlog batch: 193 of 400 events
acked at `be686953` with a 2 ms ack, 200 spans and a 0.2 s budget, where 1.x acked all 400.

**The rule.** `_verdict_of` answers an `unattempted` event `RETRYABLE` in a round where at least one
event is `ok` or `abandoned`, and leaves it out of the sink-counted set; `_register` registers the
round's `lost <n> event(s); NATSSink publish_timeout <t>s` line `When.SETTLED_LAST` (SPEC-102
registered it `When.LAST`; SPEC-114 changed it, below), so it is written only when the run settles
on that round with those events unresolved, and the engine then counts them once, through
`unresolved`. When the run ends on a later round, that round names what it left; if the
abandoned-publish latch refused it, the engine's `refused by NATSSink after others landed` line names
the refused events instead. The resends are the engine's existing rounds, inside `max_retries + 1`
and its backoff, so no wait is added. A direct `deliver` outside any run is its own last round and
commits its line at once. ~~`emit` runs one round and records what 1.x recorded~~ — since SPEC-114
FR-005 `emit` runs at most one further round, with no wait, when its first round published
something (an `ok` or `abandoned` fate) and left events `RETRYABLE`, so a `NATSSink` under
`MultiSink` or a wrapper's 1.x `emit` gets the resend of its tail too.

**Since SPEC-114 a keyed JetStream publish that may have landed is resent the same way** (ruling
Q9). Every JetStream publish of an event whose `log_id` is an exact, non-empty `str` carries
`Nats-Msg-Id` `<subject>:<log_id>` (the subject since Andrew's amendment of 2026-11-30), so the
server discards a second copy inside its `duplicate_window`. In a
round that published something, such a publish whose awaited publish raised a `TimeoutError`
subclass, or that was abandoned at the deadline, is answered `RETRYABLE`, marked with
`RunContext.may_have_landed` and not sink-counted, and the engine counts each later offer in
`resent`. Its line (`NATSSink publish, <Type>` or `NATSSink unconfirmed, JetStream publish
abandoned`) is `SETTLED_LAST`. **Why `SETTLED_LAST` and not `LAST`, for these lines and the
unattempted remainder's:** a round whose only publish is a keyed abandoned one answers every event
`RETRYABLE`, so it can now end a run that fails, and a failed run's catcher names its events (the
worker's `batch abandoned` or `retry declined` line, or the raise `emit` makes). A `LAST` line
named them a second time: 400 events announced for 200 lost when the build first met it, before
the resume floor existed. `test_a_failed_run_ending_on_a_round_that_published_names_its_batch_once`
in `tests/test_sinks_nats_keyed.py` holds the rule; each line planted back to `LAST` reddens it.
Before SPEC-114 no round that published
something could end a failed run, since its published events were `ACCEPTED` or `UNKNOWN`, so for
every such round the two rules wrote the same lines.

**Why resending is safe.** An unattempted event is a *definitive non-delivery*: `_publish_all` never
handed it to the driver, so no attempt wrote it and a resend cannot duplicate it, which is what *No
shipped sink declares itself idempotent* asks of any resend. That is the footing of *A client
exception costs its chunk, and is provable non-delivery for it*. SPEC-094, a Draft when this was
settled, answers its definitive reports `REJECTED` because each is a refusal every attempt would
meet again; this one is a spent
budget, and the next round brings a fresh one. It covers the events after a publish abandoned at the
deadline too: ~~the latch refuses every later round `RETRYABLE` before it publishes while that
publish is pending~~ no later round publishes while that publish is pending, so a resend never
overtakes it, and the tail is delivered only if the publish finishes before the rounds run out.
~~On the exit drain the waits between rounds are zero, which leaves it little room to, so such a
tail is lost there unless it does, counted once and named.~~

> **Refined by SPEC-104.** A round made within one `publish_timeout` of the abandonment waits for
> that publish on the loop until the window ends, and is refused `RETRYABLE` only if it is still
> pending then, or once the window has aged; so on the exit drain too, where the engine's waits
> between rounds are zero, a tail behind a publish that finishes inside its window is delivered,
> and one behind a longer stall is still counted once and named. The latch's rule lives in *A
> driver's liveness flag is not evidence* (`docs/decisions/sink-lifecycle/`).

**The bound.** A backlog batch is delivered when its delivery fits in `max_retries + 1` rounds, four
at the default, of one `publish_timeout` each. At a 0.2 s budget that is 0.8 s against SPEC-090's
0.5 s target. One probe run in twenty on 3.13.1 outlasted it, losing 39 events
counted and named, and so did one of the diff review's sixty, under CPU starvation. ~~That residual
is `architecture.md` §12's open item~~ — **closed by SPEC-114 FR-006**: the worker caps a batch's
size target at `rate × publish_timeout / 2` for a sink that declares a per-call budget, which
`NATSSink` does privately, so a batch fits half of one round at the rate just measured (*A backlog
drains in larger batches, and capacity is not a setting*, `docs/decisions/pipeline/`). P3, a 2 ms
ack, 200 spans, a 0.15 s budget, 20 runs a cell under 20 to 40 busy loops: SPEC-090's rule lost a
tail in 4, 0 and 10 of 20 runs across three sets, and the cap in 0 of 20.

**What stays as it was, and the asymmetry it widens.** A publish that raised stays `REJECTED` in a
round where something was published, unless it is a keyed JetStream publish whose raise is a
`TimeoutError` subclass (SPEC-114, above). A core publish, or a publish of an event with no usable
`log_id`, abandoned at the deadline stays `UNKNOWN`, or `ACCEPTED` where a core confirmation judges
it, and is never resent. A round that published nothing
is answered whole, every event `RETRYABLE` and sink-counted with its `SETTLED_LAST` line (SPEC-088),
and that holds for a round resending a tail: when such a round's only publish raises, the next round
resends it and it is counted in `failed` once per round it raised in, in either mode, which before
SPEC-102 could arise only in a batch's first round. For a deterministic raise, such as nats-py's
`MaxPayloadError` or `OutboundBufferLimitError`, that is an over-count of `failed` only, which the
event ledger counts once: invariant 2's NATS exception, 1.x's own per-call count. For a JetStream
ack wait that expired it was also the asymmetry invariant 2 recorded, since the server may have
persisted the event; since SPEC-114 a keyed one is marked, its resend is counted in `resent`, and
the server discards the copy inside its window.

**Rejected.** A run-context signal telling a resend round from a first round, so that a resend
round's raised publish could stay `REJECTED`: declined by the orchestrating session at the spec
review, because the nothing-published rule is 1.x's ledger and the `Nats-Msg-Id` header, landed by
SPEC-114, is what makes any such resend safe. A larger default budget, or a per-event budget: the
batch rule is SPEC-090's, and `publish_timeout` keeps its meaning, one bound for one round. ~~A cap
on the batch `NATSSink` is handed~~ — struck by SPEC-114 FR-006, which caps it by the per-call
budget the sink declares, because P3 measured the cap closing the residual above, and the cap
leaves `publish_timeout` its meaning. Also rejected by SPEC-114: capping by the worker's whole
rounds, `(max_retries + 1) × publish_timeout`, which also closed P3 but leaves a round's deadline
free to fall mid-batch; and two or three further `emit` rounds, which P2 measured buying nothing
over one.

**Do NOT** count an unattempted event a later round delivered.

## History

### 2026-11-30

- **Refined** by SPEC-114 FR-002, FR-005 and FR-006. The fence no longer says an abandoned publish
  is never resent: a keyed JetStream publish that timed out or was abandoned is `RETRYABLE`,
  marked and resent under `Nats-Msg-Id`. The unattempted remainder's line, which SPEC-102 made
  `LAST`, is `SETTLED_LAST`, as are the lines of the keyed publishes now resent, so a failed run's
  catcher alone names its events. `emit` runs up to two rounds. The bound's residual is closed by
  FR-006's cap, and the rejection of a cap on the batch is struck with its reason. The Do-NOT line
  keeps only its last clause.

### 2026-11-18

- **Marked** where it said the latch refuses every later round while the abandoned publish is
  pending: since SPEC-104 a round in the publish's first window waits for it, so a tail behind a
  transient stall is delivered on the exit drain too. The rule here, and its order, are unchanged.

### 2026-11-17

- **Settled** by SPEC-102 FR-001 to FR-003, measured with `spec090_nats_ack_backlog.py 0.002 200 0.2`
  at `b35ad63a`, `00ec9029` and `06b7ff41`: 19 of 20 runs on 3.13.1 and 3 of 3 on 3.12.12 acked 400 of 400.
