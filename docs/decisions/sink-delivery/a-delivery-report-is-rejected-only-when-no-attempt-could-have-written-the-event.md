---
type: Decision
title: "A delivery report is `REJECTED` only when no attempt could have written the event"
description: "a client retries a message on its own, so a refusal is `REJECTED` only when it judges what every attempt carries unchanged: `KafkaSink`'s `DEFINITIVE_CODES` are 21 and 87, and `GooglePubSubSink`'s set is `InvalidArgument`, read by class; every other report, size and authorization refusals among them, and no report, is `UNKNOWN`, except a Kafka message with no report once the producer's queue reads empty, which is `ACCEPTED`. A full client queue, Kafka's `BufferError` or Pub/Sub's `FlowControlLimitError`, is neither: it is `RETRYABLE` in every round, resent after the backoff and never counted in `resent`. (SPEC-094, SPEC-113)"
---

**Why a refusal is not enough.** A client retries a message on its own, and a later attempt's
refusal says nothing about an earlier attempt that timed out. In librdkafka v2.16.0 a timed-out
attempt leaves a message `POSSIBLY_PERSISTED`, and a later error never downgrades it to
`NOT_PERSISTED`, but confluent-kafka does not expose that status. google-cloud-pubsub 2.43.0 retries
a publish on `DeadlineExceeded` among others, so a later `NotFound` or `PermissionDenied` can follow
an attempt the server kept. So `REJECTED`, which fails a batch of nothing else and makes `flush()`
falsy, is kept for a refusal no attempt of the message could have escaped: one that judges something
every attempt carries unchanged. A refusal that judges
what an attempt carried beside the message, such as the batch the client built around it, does not
qualify, because the client builds that again for each attempt. Everything else is `UNKNOWN`:
counted in `failed`, announced as may-have-landed, never resent.

**`KafkaSink`: `DEFINITIVE_CODES = frozenset({21, 87})`.** 21, `INVALID_REQUIRED_ACKS`, judges the
producer's `acks` setting, which is the producer's for its life. 87, `INVALID_RECORD`, is the broker's
per-record validation naming the record, whose key, value and headers go unchanged into every attempt.
Left out: 10, `MESSAGE_TOO_LARGE`, and 18, `RECORD_LIST_TOO_LARGE`, which judge the record batch
librdkafka rebuilds for each attempt (against a real broker a 2 MB message with the producer's
`message.max.bytes` above the topic's read `UNKNOWN`); 29 and 31, authorization, which can change
between attempts; 2, `CORRUPT_MESSAGE`, which can be one attempt's transient corruption; and 17,
`INVALID_TOPIC_EXCEPTION`, which could not be verified never to follow an earlier attempt. A code is
read through `_diag.is_a(value, int)`, which admits an `int` subclass, compared as the `int` it holds.
That neither 21 nor 87 follows an attempt that wrote the message is an inference from the Kafka
protocol and librdkafka's source, not a measurement: a broker or topic setting changed between
attempts, such as a topic made compacted, would break it for 87.

**`GooglePubSubSink`: `InvalidArgument`, resolved through `_classify.driver_classes`, so nothing
is imported.** The server returns `InvalidArgument` for a
publish request it refuses whole, and the client sets that error on every future in its batch, so it
does not judge one message's own bytes. What holds is that no attempt wrote it: the server applies a
publish request whole or not at all, and the publish retry does not retry `InvalidArgument`. That the
refused request is applied to none of its messages is an inference from the API's meaning.
`FlowControlLimitError` left this set at SPEC-113: it is a full client queue, below. `PermissionDenied`,
`Unauthenticated` and `NotFound` are `UNKNOWN`, because the publish retry can end in one of them after
a `DeadlineExceeded` attempt the server kept.

**No report.** A Kafka message with no report is `ACCEPTED` when the wait ended on `flush(slice)`
returning the `int` 0, meaning nothing waits to be sent, acknowledged or served, and `UNKNOWN`
otherwise. A producer configured with `delivery.report.only.error` sends no report for a success, so
its round ends when the queue reads empty and its unreported messages are `ACCEPTED`; with another
message stuck the queue never reads empty, so the round waits its timeout and those successes read
`UNKNOWN`, a recorded constraint in `docs/architecture.md` §13. A stand-in whose `flush` returns
something other than an `int` gives no empty reading. A Pub/Sub future with no result by the deadline
or the stop is `UNKNOWN`.

**A full client queue is resent, on both sinks** (SPEC-113 FR-001, Andrew's ruling Q6 of
2026-11-30: a full client queue is transient). A Kafka `produce()` raising `BufferError`, and
Pub/Sub's `FlowControlLimitError`, whether set on a future or raised by `publish()`, each name a
message the client never sent. Each is `RETRYABLE` in every round, with a `When.LAST` line,
`KafkaSink produce, N attempt(s), BufferError` or `GooglePubSubSink publish, N attempt(s),
FlowControlLimitError`, written only if no later round lands it, and the engine resends it after
its backoff. The resend counts nothing in `resent`, because nothing reached the destination. A
message still refused when the rounds run out is counted once in `failed`, and a batch of nothing
else fails, so `flush()` reads false. Before, `KafkaSink` read a `BufferError` beside a hand-off
that worked as `DROPPED`, counted in `rejected` and never retried (`probe_misc.py` case 4: 10 of 25
landed), and `GooglePubSubSink` read `FlowControlLimitError` as `REJECTED`, so the two sinks read
one condition two ways, a difference invariant 6 recorded and SPEC-113 removed. Any other Kafka
`produce()` raise keeps 1.x's reading, `DROPPED` and counted in `rejected` beside a hand-off that
worked and `RETRYABLE` in a round where nothing was produced, and any other Pub/Sub error keeps its
reading above. **The cost is Kafka's per-key order across a resend:** a message resent after a
full queue lands after the later messages of its key that its first round produced. *A sink round
resends only what failed* already forbids any sink but the FIFO ones from holding an event back
for order, so this is the resend Q6 asks for, not a new trade.

**Do NOT** add a code or class to either set without showing that no attempt of the message could
have been written; do NOT read a size or authorization refusal as definitive; do NOT read an
unreported Kafka message as `ACCEPTED` unless the queue read empty; do NOT read a full client queue
as `REJECTED` or `DROPPED`, or count its resend in `resent`.

## History

### 2026-11-30

- **Refined** by SPEC-113 FR-001, on Andrew's ruling Q6 (a full client queue is transient): Kafka's
  `BufferError` and Pub/Sub's `FlowControlLimitError` are `RETRYABLE` in every round and resent
  after the backoff, uncounted in `resent`, where Kafka read the first as `DROPPED` beside a
  hand-off that worked and Pub/Sub the second as `REJECTED`. `FlowControlLimitError` leaves the
  definitive set, so the fence no longer names "a message the client never sent" as a ground for
  `REJECTED`; the full-client-queue paragraph is rewritten and names the per-key order cost.

### 2026-11-20

- **Settled** by SPEC-094 FR-001 and FR-002. The corpus's Kafka double reports code 87 and its
  Pub/Sub double raises a stub `google.api_core.exceptions` class, so the definitive set is read by
  class (FR-003's re-plant with the double's local class reads `ambiguous-when-knowable`).
