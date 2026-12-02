# Invariants — what the library promises, as things you can observe

One page, numbered, loaded before a spec is written and before a diff is reviewed. Each entry is a
promise stated as an **observable** — something a probe can measure and a test can assert — with
where the exceptions to it are recorded and where it is guarded today. It is not the decisions
register (`docs/decisions/` holds the *fences*: what was built, what was rejected and why) and it is
not the constraints list (`architecture.md` §13 holds what the design accepts it cannot do). A
fence explains a mechanism; an invariant is what every mechanism, present and future, must keep.

**How it is used.** A spec's acceptance criteria name the invariant(s) each FR serves, by number
— `scripts/spec-lint.sh` fails a Draft or In Progress spec whose FR names none, or names a number
this page lacks; an FR that keeps no invariant says so with the exact phrase `serves no invariant`,
and the template gives the spellings.
The second diff reviewer — the one that starts from the system rather than the change
(`docs/process/reviewer-contract.md`) — starts from this page: for each invariant the diff touches, it asks whether
the change keeps it on **every twin path** (invariant 6), not only the one the spec names. An
audit's "not covered" list is a list of invariants nobody has measured lately. A *behavioural*
finding that breaks no invariant here is a candidate for a new one; prose, lint and hygiene
findings are judged by their own rules (`docs/process/completion-ritual.md`).

**Where an open defect against an invariant lives:** `architecture.md` §12, never here. This page
states what is true when the library is correct; it does not carry a changelog.

---

## 1. The library never fails the caller

Every public call returns normally on a fault of the library's own. A `@trace`d function's own
exception is re-raised unchanged, with the span recorded as an error. The guards catch
`Exception`, never `BaseException`, so a `KeyboardInterrupt`, `SystemExit` or `CancelledError`
raised inside a library fault still reaches the caller, because those are the operator's or the
runtime's intent (SPEC-025).

*Observable:* once a call has been accepted, no exception whose innermost frame is in
`log_foundry` reaches application code, on any input, on any thread, in any lifecycle state.
*Recorded exceptions:* a constructor, `configure()` or `@trace` may refuse an unusable argument
at the call that supplies it — that is invariant 13, and it is the *opposite* promise for the
moment of construction. So may `flush()` and `shutdown()`, for their `timeout` alone: a NaN is a
`ValueError` and a value that is not an `int`, a `float` or `None` a `TypeError`, raised at entry
before anything is drained, claimed or counted, so the call was never accepted and a retry with a
good value works (SPEC-066).
*Guarded:* `tests/test_api.py`, `tests/test_decorator_sync.py`, `tests/test_sanitize.py`,
`tests/test_assembly_budget.py` (a hostile argument returns on both delivery paths before a
deadline), `tests/test_baggage_header.py` (a hostile baggage value, on either intake route, leaves
`current_baggage_header()` returning before a deadline, SPEC-064), `tests/test_inbound_totality.py`
(every hostile probe, in each of `continue_trace`'s arguments, returns before a deadline and runs
none of its own code, SPEC-067), `tests/test_numeric_doors.py` (a refused `flush()` or `shutdown()`
timeout moves no counter and does not retire, SPEC-066), `tests/test_driver_error_corpus.py` (a
hostile driver exception class runs none of its own code where `_driver_error` copies it, and a
file sink raises it as the dual type, or as the original when the class refuses the subclass);
`tests/test_invariants_model.py` asserts it over random interleavings.

## 2. Every accepted event is delivered, or counted and announced — exactly once

Once a level call or a span close has returned, the event has one of three futures: it reaches
the sink, or it is counted in exactly one loss term and announced on stderr (throttled where it
can repeat, invariant 11), or it is still queued where a `shutdown()` left it — in which case
`retired` is set and `submitted_after_shutdown` counts it (SPEC-030). Nothing is lost silently
and nothing is counted twice.

*Observable:* the ledger balances, in events (SPEC-088 FR-001). Every event is credited to
`health().events.accepted` at the call that asks for it, and at rest, with no library call in
progress, `accepted == open_spans + queued + in_flight + delivered + skipped + in_span_lost +
orphan_lost + overflow_lost + batch_lost + sink_lost + drain_lost + stranded`, with
`health().events.unaccounted == 0`, the events the terms cannot place; at rest after a `flush()`
with every span closed, the three gauges are zero. An event that could not be *built* is in
`in_span_lost` or `orphan_lost`; loss a sink absorbed inside an `emit` that returned is in
`health().sink`, where the ledger ends. `shutdown()` reports a non-zero `unaccounted` on stderr
and raises nothing, and the suite's autouse fixture fails a test whose process does not balance.
~~For spans, `span.end` delivered + `queued` + `dropped` equals spans started; for orphan logs,
delivered + `orphan_lost` equals calls made~~ — superseded by SPEC-088: those two identities
counted in submissions and calls and could only be closed by adding up stderr lines.
*Recorded exceptions:* `dropped` counts submissions, not events, and a sink's `failed` is an upper
bound (`health()` docstring); `queued` also counts a `flush()` marker stranded by a racing
`shutdown()`, for the life of the process (`Health.queued` docstring, SPEC-050 FR-001); ~~three
losses are counted but never retried, because a retry would duplicate — an unadjudicable batch
response, an SQS sender fault, an oversized event (SPEC-018, SPEC-016, SPEC-017)~~ — superseded
by SPEC-058: five losses are counted but never retried by the sink — an unadjudicable batch
response (since SPEC-070, a Kinesis or Firehose failed count its coded records contradict among
them), an SQS or SNS sender fault (SNS since SPEC-070), an oversized event (SPEC-018, SPEC-016,
SPEC-017), a wrapper's or
an SQS or SNS FIFO id callable's per-event failure when its siblings were delivered (SNS since
SPEC-100, through the module the two FIFO sinks share), and an event a sink
cannot encode — first an unrenderable HTTP event (SPEC-058), and since SPEC-069 an event any
record-building sink's encode step refuses — because a retry would re-deliver what landed beside
them, or fail the same way.
A sixth joins them with SPEC-061 FR-003: a core `NATSSink` batch whose confirming round trip went
unanswered is counted in `failed` and announced once, never retried, because the bytes are in
flight to a server that may yet process them (five of five did after a `docker unpause`) and a
retry would duplicate them; the next call is refused instead (since SPEC-114 FR-004 a call within
one `publish_timeout` of the left-behind probe's send waits on that probe first, and publishes if
the server answers), so the stall is still reported.
So is a `NATSSink` publish the driver never returned from within the budget, on every path where
no confirmation will judge it — JetStream, and an injected client of either mode — counted as
unconfirmed where it is abandoned, ~~with every later call refused while it is still pending~~
and no later call publishes while it is pending: since SPEC-104 a call made within one
`publish_timeout` of the abandonment waits for it until that window ends and goes on if it
finished, and one that finds it still pending then, or that comes after the window, is refused
(SPEC-061 FR-001, SPEC-104 FR-001 and FR-002). That leaves a JetStream asymmetry, recorded rather than removed: an ack wait
that expires raises in the driver, is counted as a raised publish, and a batch in which nothing
else landed goes back to the worker, which retries it (SPEC-047's behaviour) — and every ack wait
the budget caps does expire, because the sink hands the driver a timeout that ends inside its own
wait (`DRIVER_DEADLINE_MARGIN`; before that margin the two tied and every such wait read as
abandoned, SPEC-061's diff review frame 3); a publish the driver never returns from — a force-flush
into a peer that stopped reading, or a driver ignoring its own timeout — is abandoned, counted as
unconfirmed, and never retried. Both mean the same thing — no ack, and the event may have been
persisted — so the first can duplicate while the second can lose. Since SPEC-102 the resend of a
raised publish also occurs in a round that resends a batch's unattempted tail and publishes
nothing: such a round is answered whole like any round that publishes nothing, so a publish that
raised in it, in either mode, is resent by the next round and counted once per round it raised in,
where before that could happen only in a batch's first round. For an expired JetStream ack wait
that is the duplicating half above, since the server may have persisted the event; for any other
raise, a deterministic one such as the driver's `MaxPayloadError` or `OutboundBufferLimitError`
included, it is an over-count of `failed` alone, which this invariant records below as `NATSSink`'s
per-call count. ~~The
closure is `architecture.md` §12's `Nats-Msg-Id` deduplication item, which
makes a retry safe.~~ — **closed by SPEC-114 for a keyed event**, below.
**Since SPEC-114 a keyed JetStream publish is resent, marked and counted** (FR-001, FR-002; an
event is keyed when its `log_id` is an exact, non-empty `str`, as every assembled event's is). It
carries `Nats-Msg-Id`, `<subject>:<log_id>` (per stream, so two sinks on two subjects of one
stream each keep theirs), so the server discards a second copy inside its stream's
`duplicate_window`. In a round that published something, a keyed publish whose ack wait expired or
that was abandoned is answered `RETRYABLE`, marked as possibly landed and not counted where it
failed; the run's later rounds resend it, each resend counted in `resent`, and its line is written
only if the run settles on that round. In a round that published nothing, a keyed publish that
raised from the driver is marked too, unless `_classify.may_have_landed` clears its exception. So
the asymmetry above now holds only for a core publish and for an event with no usable `log_id`: an
abandoned keyed JetStream publish is no longer lost, and an expired one is no longer resent
uncounted. **A keyed JetStream batch whose only publish was abandoned now fails where it settled**,
when the stall outlasts the rounds: nothing in the run is accepted and the event is still
`RETRYABLE`. The worker counts it in `batch_lost` and `failed_batches` and `flush()` turns falsy; a
bare `emit` raises the latch's `SinkDeliveryError` after its two rounds; and an orphan-path call
counts it in `orphan_lost`, where the sink counted it in `failed`. The event is counted either way,
by whoever caught the failure. Since SPEC-114 `emit` also runs one further round, with no wait,
after a first round that published something and left events `RETRYABLE` (FR-005), so a `NATSSink`
under `MultiSink`, built by `configure(sink_factory=)`, or under a wrapper's 1.x `emit` gets the
resend of its tail too; a round whose wait for
an abandoned publish leaves it below `RESUME_FLOOR` refuses whole rather than publishing into the
sliver (FR-003); and the worker caps a backlog batch at half of what the sink delivers in one
`publish_timeout` (FR-006).
At every shipped site that decides a per-event drop, a `dropped` count is made only by an `emit`
that returned; one that raised counts none of them, and whoever caught it — the worker, the
orphan path or `MultiSink` — owns the batch. The sites are the drops `TransformSink`,
`FilteringSink`, `SQSSink._chunks` and `HTTPSink._items` decide and `MultiSink`'s absorbed count
(SPEC-058), and the oversize drops of the record-building sinks and the socket transport, the
hand-offs `KafkaSink` and `GooglePubSubSink` see refused, and `HTTPSink._drop_refused`'s `413`
(SPEC-059), and the encode step every record-building sink runs before its first bulk call,
`sinks/_encode.encode_events`, whose count lands in `_unencodable` (or `rejected` for `KafkaSink`
and `GooglePubSubSink`, and on `SocketTransport` for `SyslogSink` and socket-mode `LogstashSink`)
(SPEC-069). Since SPEC-094 `KafkaSink` and `GooglePubSubSink` are on the delivery engine: a refused
hand-off beside one that worked is `DROPPED` and counted in `rejected`, now an assignable property
over `dropped_events`, only when the run settles, and a round in which every hand-off was refused
is `RETRYABLE`, resent by the engine rather than raised to the worker. A full client queue is not
such a refusal since SPEC-113: Kafka's `BufferError` and Pub/Sub's `FlowControlLimitError` are
`RETRYABLE` in every round and resent after the backoff, counted nowhere if a later round lands
them and once in `failed` if none does. On the delivery engine the commit is the run's (SPEC-073): the HTTP family's drop
sites — `HTTPSink._items`, `_drop_refused` and a chunk whose request could not be built — register
on the engine's **run context** as `SETTLED`, committed by `_engine._commit` only when the run
settles, so a run that fails counts none of them and its catcher owns the batch. A counter some
`losses()` reports as `dropped` is written only by that commit: the counters are derived from the
tree and the rule checked over it (`tests/test_deferral.py`). The
exception is a sink's own `failed` count, the upper bound above: on a sink still off the engine it
can land before a raise and again each time the worker retries that batch — the batch size a
`SQLiteSink` adds to `failed` when its driver raises, before it raises in turn (SPEC-069 FR-004).
~~`FileSink` and `RotatingFileSink` added it the same way~~ — superseded by SPEC-082: the file
sinks are on the engine, where each event that did not land is in `failed` once per run. Their
`failed` has an upper bound of its own. An event whose line a write cut partway, and which the run
will not be offered again, is reported `UNKNOWN` and counted, though the next section on the sink
writes the rest of its line and it may land; its line says it may have landed. And a torn event
a round left `RETRYABLE` is counted when the worker then declines the run, or the sink is closed
during the backoff, and if nothing else landed it is in `failed_batches` too, the bound for a
failed run stated below; in both cases `close()` or the next section finishes the line, and
nothing is written twice. The stream sinks joined the engine with SPEC-084: they counted no
`failed` in 1.x, and now each event that did not land is in `failed` once per run. A line handed to
the stream before it raised is reported `UNKNOWN`, or `REJECTED` while the sink's fault latch is
set, and counted though the stream may still write it, so it joins the same upper bound; its line
says it may have landed. ~~The SQS and SNS sender faults and a failure the retry predicate
refuses, counted before `emit` raised (SPEC-070)~~ — superseded by SPEC-074: those sinks are on the
engine, where each lost event lands in `failed` once per run. The HTTP family's `failed` lands once per batch since SPEC-073: it
is registered on the run context and committed when the run ends, once per request refused for
good and once per request of the last round still retryable, and a shipped family sink is never
resent whole by the worker, which calls its `deliver`. A third-party subclass kept on its 1.x path
(SPEC-073 FR-004), or a subclass of one of SPEC-074's engine sinks that overrides `emit` (SPEC-072's
override rule), is resent through its `emit`, and its `failed` lands again on each attempt, once
per `emit` call as in 1.x. A third-party sink that counts
a drop before raising is outside what the library can hold to this (`MultiSink.emit` names the
cost).
A sink that offers `deliver` (SPEC-072) reports instead of counting: the delivery engine is the one
writer of its `SinkCounters`, committing once at the end of a run through one `Deferral`.
`dropped_events` is committed only by a run that settles, and is exact; a run that fails commits
only `failed_events` and hands the batch to its catcher — the worker's abandon or declined line and
`failed_batches`, the orphan path's `orphan_lost`, or the inline adapter's raise — so a catcher's
retry of an adapter's raise counts no drop twice. `failed_events` takes each event at most once per
run, never once per round, and is the same upper bound as every `failed`: an event of a failed run
is also in its catcher's term. The engine is a fourth catcher, for a `deliver` that raised. The
contract gives the never-retried losses above their outcomes — `UNKNOWN` for an unadjudicable
response and both NATS cases (but a keyed JetStream abandoned publish, which since SPEC-114 is
`RETRYABLE` and marked in a round that published something), `REJECTED` for a sender fault, `DROPPED` for an oversized,
unencodable or id-callable failure, and `SKIPPED`, counted in the wrapper's own `_dropped`, for a
wrapper's per-event failure (SPEC-072 FR-003) — and the engine resends none of them unless
the sink declares itself idempotent, which no shipped sink does. The HTTP family defines
`deliver` since SPEC-073 and returns those outcomes; since SPEC-074 so do the queue, database,
broker and socket sinks, whose drops — an oversize, an unencodable event, an SQS id-callable failure
— register on the run context `SETTLED`, committed with the `SinkCounters` totals under one
acquisition, so an engine sink's drop is counted only by a run that settled, and whose sub-counts
(`dropped_oversized`, `dropped_unadjudicated`) commit in that same acquisition. A refusal — a closed
sink, a NATS latch, an SQS batch whose every id callable raised, and since SPEC-075 a wrapper call
whose every event's predicate or transform raised — is marked on the run context and
counted by its catcher alone; `NATSSink` registers 1.x's own per-publish counts for a round in which
nothing was published, so its `failed` still moves once per raised publish per call — since
SPEC-102 that includes a round resending a batch's unattempted tail, so an event whose publish
raises in several resend rounds is counted in `failed` once per round, in either mode and for a
deterministic raise too, a pure over-count of `failed` since the ledger counts the event once —
and counts and announces the round's unattempted events itself only when the run settles on that round, which has
no catcher (`When.SETTLED_LAST`). A sink whose own counters count something other than events — `HTTPSink.failed` counts
requests — registers them on the engine's run context, which commits them once per run through
one `Deferral` per owner, `SETTLED` for a drop.
**A wrapper on the engine keeps the wrapped sink's single ledger** (SPEC-075). `FilteringSink`,
`TransformSink` and `LogstashSink` offer `deliver` exactly when what they wrap does, and then hold
the inner sink's or backend's **own** `SinkCounters` object, so the engine commits a run through
the wrapper into exactly the object, and through exactly the run-context counts, the bare sink's
run would use. The wrapper counts only its own decisions: a declined event is `SKIPPED` and
counted nowhere, except in a round the engine fails as raising (the inner `deliver` raised or its
marks did not fit), where SPEC-072's raising-round upper bound puts every event of the round,
`SKIPPED` ones included, in the shared `failed_events`; a caller-code failure beside other events is `SKIPPED` and registered on the
wrapper's `_dropped`, `SETTLED`, so it is in `dropped` once and only if the run settles. Socket-mode
`LogstashSink` therefore counts each lost event once per batch on the worker path, where it counted
once per worker attempt. `MultiSink` offers no `deliver`: an engine child's `emit` is the adapter,
which commits a failed run's events into the child's `failed_events` before raising, and
`MultiSink`'s absorbed count takes them again — the recorded upper bound on `failed`, never a
second count in `dropped`.
**A sink counts what its backend did not confirm** (SPEC-093, SPEC-094). A TCP frame written to a
connection its peer closed, an SQS, SNS, Kinesis, Firehose or `_bulk` reply entry that names no
verdict, a `confirm=True` `RabbitMQSink` publish whose confirm was lost, and a `KafkaSink` or
`GooglePubSubSink` message with no definitive report when its round's wait ended are `UNKNOWN`,
counted once per run in `failed` and announced as may-have-landed, never resent; on `SQSSink` and
`SNSSink` such an entry is also in `dropped_unadjudicated`, there a sub-count of `failed`. An event
the Sentry SDK discarded at capture is counted in `SentrySink.discarded`, reported as `dropped`,
through the `emit`'s `Deferral`. A Kafka or Pub/Sub report that arrives after its round settled moves
no counter, so nothing about a batch is counted after its verdict. A core `NATSSink` whose driver's
reader died while the client still reads CONNECTED reads its batch as delivered with no round trip,
so an event the destination never received is neither delivered nor counted and announced
(`architecture.md` §13, *A `NATSSink` cannot see a driver reader that died while the client reads CONNECTED*; SPEC-121).
*Guarded:* `tests/test_worker.py`, `tests/test_sink_losses.py`, `tests/test_deferral.py`,
`tests/test_encode.py` and `tests/test_sinks_encode.py` (the encode step over a roster derived from
the tree, SPEC-069), `tests/test_classify.py` (every retry loop counts once at the attempt that
failed, the sender faults and the contradictory counts, SPEC-070), `tests/test_delivery_engine.py`
(the engine's counting table and run-failed rule) and `tests/test_delivery_paths.py` (each catcher
of a failed run, SPEC-072), `tests/test_run_context.py` (the run context's commit rules) and
`tests/test_http_rounds.py` (the HTTP family's counts on both paths and both forms, SPEC-073),
`tests/test_engine_shipped_verdicts.py` (the refusal marker, final rejections, sink-counted rounds
and the one-lock commit), `tests/test_engine_announces_every_loss.py` (every loss of a round that
registered no line, or whose verdict the engine set aside, is in the engine's settled line for the
round that decided it unless
the sink counted it or a refusal line names it, over every engine sink the roster derives, and the
`sink_counted` callers derived from the tree, each of which counts what it marks), `tests/test_sinks_{queue,db,broker}_engine.py`, `tests/test_socket_engine.py`
and `tests/test_engine_sinks_roster.py` (every engine sink's counts and the derived roster,
SPEC-074), `tests/test_wrapper_verdicts.py` and `tests/test_multi_engine_children.py` (a wrapper's
ledger against the bare sink's over real HTTP, SQS and NATS sinks, and an engine child's counts
under `MultiSink`, SPEC-075), `tests/test_sinks_nats_engine_matrix.py` (NATS held to 1.x's ledger as recorded,
except the eight cells SPEC-102 names on the worker path and SPEC-114 on the `emit` path) and
`tests/test_sinks_nats_unattempted.py` (a NATS round's unattempted tail resent and counted once,
SPEC-102); `tests/test_sinks_nats_keyed.py` (a keyed JetStream publish resent, marked and counted,
every JetStream matrix case run keyed against unkeyed, SPEC-114) and
`tests/test_sinks_nats_emit_rounds.py` (`emit`'s one further round, SPEC-114);
`tests/test_file_sink_deliver.py` (the file sinks' counts once per run, the torn event's
`UNKNOWN` and the declined-run residue, SPEC-082); `tests/test_stream_sink_deliver.py` (the stream
sinks' counts once per run, a handed line's `UNKNOWN` or latched `REJECTED`, SPEC-084);
`tests/test_invariants_model.py` is the identity itself, for an `emit` sink, for a `deliver` sink,
holding each term to its exact share, and for an `HTTPSink` behind a scripted opener;
`tests/test_model_cells.py` that both ledger identities balance, with a batch the worker abandoned
counted, in every cell whose sink calls back from its own code, except the cells pinned to
`architecture.md` §12 open items or held as departures, and the cells those entries withhold
(SPEC-085, SPEC-121);
`tests/test_resend_count.py` (each resend of an event a send may have landed counted once in
`resent` on the worker, the orphan path and `emit_via_deliver` and through a wrapper, every
`SinkLosses` in `src/` built with `resent=`, and no ledger term moved), `tests/test_resend_marks.py` (each shipped sink's marked and unmarked calls, over a
roster derived from the tree) and `tests/test_sinks_mongodb_resend.py` (a duplicate driver-stamped
`_id` on `MongoDBSink`'s own resend counted delivered, SPEC-095);
`tests/test_conformance.py` that every shipped sink, per constructor variant, under each fault of
its acknowledgement class and on the worker path only, leaves what its fake backend holds matching
what it reported, event by event for the variants whose judged sink runs the delivery engine
(41 of 53 at SPEC-092, 45 of 55 at SPEC-093 and SPEC-094, 46 of 56 since SPEC-100) and per batch for those whose judged
sink offers no `deliver`, with a line for every batch that
lost or left an event ambiguous and SPEC-088's ledger balanced, except the rows pinned to §12
open items and the permitted departures (SPEC-092); `tests/test_socket_close_corpus.py` and
`tests/test_socket_ack_check.py` (a TCP round's checks and its end-of-round wait),
`tests/test_sentry_discard.py`, `tests/test_reply_names_no_event.py` and
`tests/test_rabbitmq_confirm.py` (SPEC-093), and `tests/test_kafka_report_wait.py` and
`tests/test_pubsub_round_wait.py` (each round's wait for its own reports, SPEC-094).

## 3. A wait is bounded by the caller's timeout, and is idle while it waits

`flush(timeout)`, `shutdown(timeout)` and `configure(sink=…)` return within their budget, and a
bound is measured in CPU as well as wall clock, so a busy-spin cannot pass as a wait (SPEC-038).
A sink's backoff waits on its own stop signal, never `time.sleep`: one event per sink, set by
every stop and cleared by a `configure()` that installs the sink again with no stop running, so a
shutdown cuts it short (SPEC-027, SPEC-098); a sink a `sink_factory` builds is installed by the
`configure()` that installed the factory, so its build clears what a stop left set when no stop
has begun since that `configure()` (SPEC-117), except a sink the factory returns while the
library is still closing it, whose close then waits out its backoff (`architecture.md` §13,
*A sink a `sink_factory` returns while the library is still closing it has that close's stop signal cleared, so the close waits out its backoff*; SPEC-121); a delivery after a stop with no `configure()` between
finds it set, and its waits collapse while every attempt is still made. The worker's own retry
waits on the worker's stop event. A shutdown shortens a wait; it never skips work (SPEC-038): what the exit drain
declines, a retry or a later exit batch predicted to end past `shutdown()`'s deadline, is not work
the process gets, and the first attempt of the exit drain's first batch is always made (*The exit
drain declines a retry, or a later batch, predicted to end past the shutdown deadline*,
`docs/decisions/sink-lifecycle/`; SPEC-062, refined by SPEC-090). The delivery engine's waits
between the budget's rounds are the same (SPEC-072): each goes through `sinks._retry.wait`, capped at `MAX_WAIT`,
on the worker's `_stop` or, on the orphan path and in the inline adapter, on the sink's
`log_foundry_stop_signal`; a server's hint is bounded by the sink's `max_retry_after`; and SPEC-062's
prediction is asked before every further round, so on the exit drain an engine run declines a round
predicted to end past `shutdown()`'s deadline, as the 1.x `emit` loop does. **Past the budget, at
exit, the wait is bounded by the deadline rather than cut short by the stop** (SPEC-120, Andrew's
rulings Q5 and Q17 of 2026-11-30 and of 2026-12-01): an exit batch of a shipped engine sink
configured bare (its graph the package's own, under a `shutdown()` deadline) makes its
`(s + 1) × (w + 1)` budget rounds as above, their waits collapsed on the set `_stop` while every
attempt is still made, and then goes on with the backoff continued, each wait `min(delay, room)`
where the room is `Worker._exit_room`, the decline rule above read as time left, taken through
`sinks._retry.wait` on the worker's private `_exit_wake` (never a sink's signal nor `_stop`), and
ending declined once the room is spent. It holds no lock and is idle, and a takeover that records
a shorter deadline wakes it. So such a run leaves the drain thread by the deadline less the join
margin, plus at most one round longer than the run's longest so far, and a destination that is dead
rather than recovering holds `shutdown(timeout)`, and the exit, for the whole timeout. Every other
route, the 1.x `emit` loop, `sink_factory=`, `MultiSink`, a sink of the caller's and
`shutdown(timeout=None)` included, keeps the budget and the collapsed waits. Since SPEC-074 no sink
module but the engine waits or holds a backoff constant (`pubsub`'s wait on its own futures is not a
backoff, nor since SPEC-094 is `kafka`'s on its own delivery reports or since SPEC-093 `_socket`'s on
the peer's acknowledgement of its own frames, and nor is `NATSSink`'s wait on its own abandoned publish, which ends one `publish_timeout`
after the abandonment and inside the call's own deadline, SPEC-104, and after which a call left
below `RESUME_FLOOR`, a quarter of its budget, refuses rather than publishing, SPEC-114): every SDK, driver and socket sink waits through the engine, and none holds its transport
lock across a wait, so a `close()` during a backoff returns at once and the next round is refused.
Since SPEC-076 the overlap of a `close()` with a call still inside one sink is bounded too: a
`SERIAL` guard's close waits for at most the one section holding the transport lock when it
began, never for a queue of callers, and a `CLOSE_ONLY` guard's close waits idly, on an event, for
at most `CLOSE_OVERLAP_WAIT` before it releases.

*Observable:* elapsed wall time ≤ the timeout plus the sink's one in-flight call; CPU time ≈ 0.
*Recorded exceptions:* `Sink.close()` takes no timeout and is unbounded on both delivery paths:
the release itself is as unbounded as the driver's, and a `SERIAL` close's wait for its one
section is bounded only by that driver call's own timeout, where it has one (SPEC-076);
`DEFAULT_CLOSER_GRACE`, carved from the shutdown budget, bounds the wait for a swapped-out
sink's close, which runs detached on a closer thread, and since SPEC-116 the wait of a
`shutdown()` or the exit for another thread's log call outside a span, or the sink flush
`flush()` makes, still inside a sink it would close, both within the call's one grace; the live
sink's close runs inline on the
thread that called `shutdown()`, or on the exit drain's, and is unbounded, so a slow one holds
`shutdown(timeout=t)` and the exit past `t` (`architecture.md` §13, *`shutdown()`'s timeout
bounds the drain, not the sink's `close()`*; Andrew's ruling Q13 of 2026-11-30). A sink blocked *inside* a network call holds the thread for that call.
`GooglePubSubSink.close()` waits up to `overflow_timeout`, not cut short by the stop signal, on
the publishes its rounds left `UNKNOWN`, so a normal exit against a server that never answers
pays that one bounded wait (SPEC-094 FR-002, Andrew's "Wait at close (Recommended)",
2026-11-22; held to the bound by `tests/test_pubsub_round_wait.py`). Because the live sink's
close runs inline, an explicit `shutdown(timeout=t)` over such a server can return up to
`overflow_timeout` past `t`, the shape of 1.x's close and of `KafkaSink.close()`'s
`flush(flush_timeout)` (measured: `shutdown(timeout=1.0)` took 6.06 s at `overflow_timeout=6`;
`architecture.md` §13, *`shutdown()`'s timeout bounds the drain, not the sink's `close()`*).
Since SPEC-114 FR-005 a `NATSSink` the worker reaches through `emit` — under `MultiSink`, or
built by `configure(sink_factory=)`, whose `_FactorySink` offers no `deliver` — can take two
`publish_timeout`s per attempt, since its `emit` runs one further round after a first round that
published something and left events to resend. The exit drain's arithmetic, the `shutdown()`
budget plus up to two attempts (the one in flight when the budget runs out and the exit drain's
first batch's first attempt), counts one `publish_timeout` an attempt, so such an exit can overrun
the budget by up to four `publish_timeout`s, beside the other children's time (`nats.py`,
`DEFAULT_PUBLISH_TIMEOUT`). A `NATSSink` the worker holds bare or under `FilteringSink` or
`TransformSink` is reached through `deliver`, and keeps the one-`publish_timeout` attempt.
An engine run whose stop event's `wait` raises announces it once and sleeps the rest of its waits,
each still capped, rather than letting the exception out or skipping a wait; and an engine sink that
declares no `log_foundry_stop_signal` sleeps its waits on the orphan path and in the adapter, as a
1.x sink without the attribute backs off uninterruptibly (SPEC-072). A `sink_factory` that starts
a thread of its own which logs, and joins it with no timeout, hangs: the thread's first emit waits
on the build the factory is running, and the library cannot see a wait in the caller's code
(`docs/decisions/sink-lifecycle/`). A child forked from inside a sink's stop-signal setter has its
backoff on the event that sink holds cut short by its `shutdown()` (SPEC-083; since SPEC-098 the
child keeps every event the library made, re-initialised in place, and its stop sets them all).
However, a setter that forks before it stores the event leaves that wait uncut. After the child's
`shutdown()`, that sink keeps the set event, as every sink does after a stop, so its later
backoffs do not wait until a `configure()` installs it again. A grandchild forked by another
thread of such a child, while a lock-holding setter is still running, hangs on its first log. That
is the generic hazard of forking while another thread holds a lock the caller's code owns
(`architecture.md` §13). A child forked while another parent thread is inside a sink's first
stop-signal setter whose lock that thread holds, or is writing to `sys.stderr`, hangs the same way,
with no bound
(`architecture.md` §13, *A child forked while another parent thread is inside a sink's first stop-signal setter can run that setter in its fork repair*; *A child forked while another parent thread is writing to `sys.stderr` hangs on its first diagnostic*; SPEC-121). An exception raised into library code from a signal handler, a
finalizer or an audit hook can leave a library lock owned, and a later call that takes it then
waits its budget or, given none, for good: a `with` whose `__exit__` the exception skipped or an
instruction no exception-table range covers, with `config._sink_lock` left held among them, a
handler's `shutdown()` inside `_FactorySink`'s claim read, a handler's echo inside
`ConsoleWriter._lock`, and a handler inside an `Event`'s own lock (`architecture.md` §13,
*An exception raised into library code from a signal handler, a finalizer or an audit hook can leave a library lock held or a close never made*, cases 1 to 4; SPEC-121).
*Guarded:* the wall-clock half by `tests/test_worker.py` (against a wedged sink),
`tests/test_sink_retry.py` (only the engine waits, derived over `sinks/`, SPEC-074),
`tests/test_sinks_db_engine.py`, `tests/test_sinks_broker_engine.py` and `tests/test_socket_engine.py`
(a `close()` during a backoff), `tests/test_sinks_nats_liveness.py` (every `NATSSink` wait, the
backstop and the latch, SPEC-061), `tests/test_sinks_nats_matrix.py` (those waits and both latches
as a mutation-gated corpus, including the next and the queued caller's latency), `tests/test_worker_exit_budget.py` (the exit drain's
retries fit the `shutdown()` budget, SPEC-062 — qualified: as far as each attempt is no longer than
predicted, so a retry after a call that failed at once, a sink that slows during the exit and a
first exit batch longer than the budget can still overrun it, `architecture.md` §13, *The exit drain predicts an attempt from the longest it has seen, so a longer one can outrun the `shutdown()` deadline and leave the sink open*,
and so can the first good round of a destination that comes back near the deadline after instant
refusals, `architecture.md` §12, *An exit run past its retry budget can outrun the deadline by one round when the destination comes back near it*),
`tests/test_exit_to_deadline.py` (an exit run past its budget waits capped to the room, idly, ends
declined by the deadline, and is woken by a takeover; every route outside it keeps the budget,
SPEC-120), `tests/test_exit_drain_batches.py` (a later exit
batch held to what the last delivered exit batch's rate fits in the time left, SPEC-105), `tests/test_concurrent_configure.py` (a
`configure(sink=…)` waiting on a concurrent one spends its own swap budget, idly), `tests/test_shutdown_mid_swap.py` (a `shutdown()` waiting on a sink change spends its own budget: one closer grace at most, never the drain's share, never on itself, and never on a no-worker swap's stop-signal setter) and `tests/test_delivery_paths.py` (the same cases
through `deliver`, SPEC-072); the CPU half by `tests/test_sinks_pubsub.py`,
`tests/test_concurrent_owed_closes.py` (a `shutdown()` with no close in flight),
`tests/test_closed_guard.py` and `tests/test_sinks_kafka.py` (a `CLOSE_ONLY` close's bounded wait,
through the measuring helper, SPEC-076),
`tests/test_worker_exit_budget.py` (each of its D/T cases' `shutdown()` over the exit drain,
through one measuring helper), and through that helper `tests/test_delivery_engine.py` (a stop cuts
a hinted engine wait short, idly; the 1.x schedule, the hint's bounds and a raising stop event,
SPEC-072) and `tests/test_delivery_paths.py` — `flush()` has no CPU-time assertion, listed so the
gap is visible. `tests/test_reentrant_stop_signal.py` holds the calls in its table, made from inside a
sink's stop-signal setter on each path that hands a signal, to returning, in a forked child with
a bounded wait: at `624d817f` fifteen of its twenty rows hung the process.
`tests/test_factory_reentrant.py` does the same for the calls a `sink_factory` makes that wait on
the drain thread: at `9f4d4dfd` two of its five rows hung and three stalled for their whole budget.
`tests/test_reentrant_stop_signal.py` also holds a `shutdown()`'s close to the signal that shutdown
set when a `@trace` builds the late worker inside it (`9f4d4dfd`: 4.00 s against a 4 s backoff
under `shutdown(timeout=1)`), and the same close when a `configure(sink=…)` retargets a worker onto
the sink inside it (`a8e91fac`: 4.01 s); it holds the shutdown's take to that signal when an orphan
log or a `flush()` lands between the stop setting the signal and the take
(`test_a_hand_before_the_take_leaves_the_close_the_shutdowns_signal`, `a8e91fac`: 4.00 s to 4.01 s
on all four of its rows), and to a set signal when a worker is built since the stop's entry
(`test_a_stop_never_closes_on_the_unset_event_of_a_worker_built_since_its_entry`, `864d71e5`:
4.0 s on its settle, `flush()` and tail rows, 1.01 s for each of two stops). Since SPEC-098 each
of those closes runs on the sink's own event, which the stop's entry set, and no hand gives the
sink another; the readings above are the defects those rows were written against.
`tests/test_stable_stop_signal.py` holds SPEC-098's promises: one hand per installation, every
stop setting every event, a first delivery during a stop made set, a `configure()`'s clear unable
to race a stop's set, the late delivery's collapsed wait and the reconfigured sink's full one, a
child keeping its events and running no setter, and the README's sinks cut short.
`tests/test_fork_mid_hand.py` holds a child forked inside a setter to a wait cut short by its
`shutdown()`, on the orphan path, inside a `FilteringSink`, on the worker build and on
`Worker.retarget`, and holds a setter that holds its own lock to never being run again inside
itself: in the child, from the forking thread, from another thread of the child and from its
resumed drain thread through a factory wrapper, and, during a retarget, in the parent (SPEC-083).
`tests/test_model_cells.py` holds every call a sink makes from its own stop-signal setter, `emit`,
`close` or factory, on both paths, to its budget plus one second of its own time, and a waiting
sink's wait to ending within a second of the stop that should cut it, for a wait in `emit` or
`close` in the parent and in `emit` in a forked child, except in the cells pinned to `architecture.md` §12
open items or held as departures, and the cells those entries withhold (SPEC-085, SPEC-121).
`tests/test_signal_handler_calls.py` ports `spec097_signal_in_section.py`: each of its eleven rows
raises `SIGTERM` at the first line run inside a library lock section, in a fresh interpreter
under a watchdog, and holds the handler's call to returning at once and, once the interrupted call
has returned, a held `shutdown()` to having run (SPEC-097 FR-004); at `ead40798` nine of them hung.
The same file ports `spec097_held_sweep.py`
(`test_every_public_call_that_takes_a_library_lock_runs_the_calls_held_inside_it`): it runs every
callable in `log_foundry.__all__`, failing on one with no recipe, raises `SIGTERM` at the first
library line run holding a library lock, and holds every call that fired to having run the
handler's held `shutdown()` by its own return, so the public calls that must run held calls at
their end are derived, not listed (SPEC-097 FR-004).
`tests/test_deferred_stop_bound.py` holds a `configure(sink=…)` whose sink's `emit` calls
`shutdown()` to its 5 s swap budget plus a second, under a second of CPU, with a slow `close()`
(SPEC-097 FR-002), and
`tests/test_reentrant_flush.py` a `flush(timeout=None)` on the drain thread to returning
`"re-entrant"` within the suite's stall allowance (FR-003).
`tests/test_invariants_model.py` holds every call its two halves make with a passive sink to
returning within its own timeout plus one second: in the concurrent half each `info()` and traced
call (budget zero), `flush()`, `shutdown()` and `configure(sink=…)` from four threads, and in the
sequential half every step, the fork and each of a forked child's three calls; the session prints
the worst margin over the passing runs, and only the default seed range gates (SPEC-086).

## 4. Inside a span, the caller's thread never carries sink I/O; outside one, it does

A `@trace`d function hands its buffer to the worker and returns; the sink is reached on the drain
thread. A level call with no active span emits synchronously on the caller's thread, against the
same sink object the worker drains into — which is why a sink must tolerate concurrent callers
(SPEC-028) and why the orphan path can block on a sink's lock or backoff (`architecture.md` §13).

*Observable:* inside a span, `info()` latency is independent of the sink; outside one, it is the
sink's.
*Recorded exceptions:* a core `NATSSink.emit` costs two server round trips on the calling thread,
one before its first publish and one after its last, which on the orphan path is the application's
own (SPEC-061 FR-003); measured at `71e42dd` against the prototype, a one-event emit went from
0.04 ms to 0.47 ms and a 500-event emit from 0.90 ms to 1.26 ms, the price of a publish that is
confirmed rather than believed. And since SPEC-104 a `NATSSink` call made within one
`publish_timeout` of a publish abandoned at an earlier deadline waits for that publish until the
window ends, where it was refused at once, and three such waits fall on the application's thread.
A level call on the orphan path, and the step of `log_foundry.flush()` that runs the live sink's
own `flush()` on the caller's thread after the drain, which `flush`'s timeout does not bound, can
each block it for up to one `publish_timeout` (10 s at the default), and for about two when the
call queues on the sink's lock behind the round that abandoned the publish; so a
`flush(timeout=T)` can overrun T by that much. `configure(sink=…)` waits on the drain thread,
whose round now waits too, and can spend its whole swap budget (`DEFAULT_SWAP_TIMEOUT`, 5 s).
That is the price of not losing a batch to a stall a little longer than one budget, and a call
after the window is still refused at once. Probes:
`docs/audits/2026-11-14-probes/core-pipeline/spec104_nats_queued_orphan.py`, and
`spec104_nats_flush_overrun.py` and `spec104_nats_swap_cost.py` beside it.
Since SPEC-114 two more such waits fall there. A level call on the orphan path that reaches the
`NATSSink` through `emit`, under `MultiSink`, under `configure(sink_factory=)`'s `_FactorySink`
or a wrapper's 1.x `emit`, can make two rounds of
one `publish_timeout` each (FR-005), so it can block the caller's thread for up to two
`publish_timeout`s, and about three when it queues on the sink's lock behind another round. And
on an owned core client, a call made within one `publish_timeout` of the probe a confirmation left
behind waits on that probe, where it was refused at once (FR-004).
Since SPEC-094 a `KafkaSink` or `GooglePubSubSink` round waits for the client's reports on its own
messages, so an `emit` costs a broker round trip on the calling thread, which on the orphan path is
the application's own, beside core `NATSSink`'s; against a broker that never answers, a level call
outside any span holds the caller's thread for the sink's whole timeout, `flush_timeout` (10 s by
default) or `overflow_timeout` (30 s), measured at 0.50 s for a 0.5 s timeout on SPEC-094's
prototype (`architecture.md` §13). Since SPEC-093 a TCP `SyslogSink` or `LogstashSink` round waits
up to 0.25 s for the peer's acknowledgement, on the caller's thread on the orphan path, unless
`ack_wait=False`.
Since SPEC-116 the orphan path marks the sink it is inside, on its own thread, with no lock
and no wait: the caller's thread gains a dictionary store on the way in and one on the way out,
and a wake-up only while a stop waits on a mark.
*Guarded:* `tests/test_api.py` (which path each call takes), `tests/test_sink_concurrency.py`;
`tests/test_stable_stop_signal.py` that a marked orphan log on an armed, handed sink takes no
lock, and `tests/test_orphan_mark.py` that the mark's wake-up re-enters without hanging
(SPEC-116);
the NATS exception's bound by `tests/test_sinks_nats_matrix.py` (the orphan level call in and
after a young window); its `flush()` and `configure(sink=…)` routes by no test; the Kafka and
Pub/Sub waits' bound by `tests/test_kafka_report_wait.py` and `tests/test_pubsub_round_wait.py`,
on the sink, not on the caller's thread. Otherwise not
measured as a latency bound by any test — listed so the gap is visible.

## 5. A sink the library wrote to or was handed is closed, once, by one owner, and a close in flight is waited for

Whoever is delivering owns the close: the worker for its sink, the orphan path for a sink it
reached with no worker, the swap for the sinks the graph it installs no longer holds. A sink that
graph still holds is kept: it leaves the owed record with no close and joins the graph, closed
once when its holder is released (SPEC-087), and, where that holder is a caller's wrapper, closed
by the library after each close of the holder it makes, if the library wrote to it (SPEC-101). One decision — one swap, or one take by
`shutdown()` or the exit drain — closes a sink once: a shipped wrapper's forwarded release made
inside it skips a sink that is kept, lies beneath a sink still owed, or that the decision already
closed; the closer's take passes over a sink lying beneath one it leaves owed, and the swap's
stale take one lying beneath a sink still in use, each left owed for a later call (SPEC-087).
Ownership is recorded when the library is *handed* a sink and consulted by every close, so a
process releases only a transport it acquired here (SPEC-042). The record is a set, so arming a second sink never discards the first
(SPEC-045); closes run concurrently and are all joined (SPEC-046); a second caller finding a
close already running waits for it rather than returning through it (SPEC-050). Inside one sink
the rule is the closed guard's (SPEC-076): the eleven sinks that release a transport release it
once, a second `close()` waits for the first's release, and a close that overlaps a call still
inside waits for it rather than releasing under it — for the one section holding a `SERIAL`
guard's lock, or for at most `CLOSE_OVERLAP_WAIT` on a `CLOSE_ONLY` guard, after which the release
runs and the call it overtook is counted (Kafka) or meets the closed client (MongoDB, Redis).
A sink the library was handed with `sink=` and never wrote to is closed once, at exit, and
never by `shutdown()` (SPEC-112; Andrew's rulings Q2 and Q16 of 2026-11-30), when it is the
package's own, all of it: the exit's close stops at shipped sinks (Andrew's ruling of
2026-11-30), so a caller's own sink class handed and never written stays open, as in 1.3.1; a
sink the record marks released is refused by `configure(sink=…)` rather than handed back
(SPEC-112, Q1).

*Observable:* after `shutdown()`, every sink that received an event has `close()` called on it;
at exit, once, by the exit, so has every sink passed as `sink=` to a `configure()` before the
exit's closes ran that is still alive, that the library never wrote to, whose whole graph is the
package's own with no `weakref.proxy`, whose closed guard does not show it closed already, and
that no other live sink handed to the library or held by it reaches, unless the library has
closed, in this process, a sink whose `close` is not entirely the package's, or one it has
written to is alive, when the exit closes none of them; and no sink is closed by a process that
did not open it.
*Recorded exceptions:* a swap whose drain cannot be confirmed leaves the old sink open until a
later `shutdown()` finds the drain thread ended (SPEC-050); an expired `shutdown()` leaves the sink
open, and only a later call that finds the drain thread ended closes it — so in an `atexit` exit
after an expired call, a sink still inside an emit is not closed at all (SPEC-027 FR-004, decided
final by SPEC-068); a sink written to after its close is owed a second close, which is correct
rather than a double (SPEC-045), and a swap between two graphs that share a sink no longer
reaches it, because the swap keeps the shared sink open (SPEC-087); a sink a swap keeps is closed
by the graph that holds it, so where that holder is not a shipped wrapper the library cannot
spare it (SPEC-087 FR-004, `docs/architecture.md` §13): a caller's wrapper that closes its member
itself closes a kept sink it is displaced from while the sink is still live; a caller's wrapper
that closes its member closes it once itself, and the library closes it again after, in sequence
and never overlapping (SPEC-101)~~, save for a sink armed in the swap's unlocked graph-read window,
which `architecture.md` §12 holds open~~ (struck by SPEC-119, whose stale take takes only the sinks
it read); a member ordered behind a caller's wrapper is closed only when
that wrapper's `close()` returns, so a slow close delays the member and one that never returns
leaves it unclosed (SPEC-101); a sink the library first writes through a caller's wrapper is that
wrapper's to close (SPEC-101); and a
sink the swap's read does not reach — beneath a `sink_factory` that has not built, or past the
read's bound — is released as it was before SPEC-087, every event it then refuses counted and
announced; a `shutdown()` that a sink change in flight does not let take
its decision within the closer grace, nor by the call's last take, or a sink change that starts after it and retargets a worker
built during it, ~~or a re-entrant `shutdown()` (from a sink's own code on the drain thread or the
changing thread, or a signal handler) landing between that change's retarget and its decision,~~ may
leave the sink that change installs open until a later `shutdown()` or the exit closes it — only
the first with a `pending` line (`docs/decisions/pipeline/`); the re-entrant `shutdown()` is struck
by SPEC-097, which merges it into a running stop, defers it to the change's end or holds it until
the interrupted call returns, so it no longer drains under the change; ~~and where such a
`shutdown()` gave up waiting on a change whose retarget answered `fenced`, that change arms again
the installed sink the `shutdown()` closed, which is then closed a second time at the same write
count (`architecture.md` §12)~~ (struck by SPEC-108, which closed that window by keying the
withhold); ~~a change whose installed sink a stop's take closed keeps its arm when it retargets a
worker that take saw unretired or did not see at all, so where that worker writes nothing to the
sink afterwards, the sink is closed a second time in sequence at the same write count (SPEC-108; `architecture.md`
§12)~~ (struck by SPEC-119, whose withheld arm owes that sink no close of its own until something
writes it); ~~a withheld change whose section cedes a kept sink into the graph it installs still arms that
graph, so where a stop had already closed it, that graph's root, a caller's wrapper in the measured
case, is closed a second time in sequence at the same write count~~ (struck by SPEC-119, whose
withheld arm records the kept sink and whose take settles the root by closing that member in its
place), and its member is closed after
its last write where the wrapper forwards its close or the member was armed before the swap read
the graph (SPEC-108~~; `architecture.md` §12, which also holds the member that neither reaches~~,
struck by SPEC-119, whose every cede attaches the member beneath the wrapper); a
forked child that cannot tell what
it inherited — its heap scan after a tripped marking raised or met a frozen heap, or its walk
raised — records a sink it is handed with `sink=` that has no record of its own as `_FOREIGN` and
never closes it, with one `pending` line, while the lazy default, a `sink_factory=` sink and an
inherited sink the repair reached whose `reacquire_after_fork` returned are still closed — not
one a walk that raised first never reached (SPEC-081 FR-006); a sink handed and never written is
closed only at exit, so a frozen serverless process, which never runs `atexit`, never closes it,
and one handed after the exit's closes ran is not closed; a caller's own sink class handed and
never written is never closed at exit, nor is a sink whose graph holds one or a `weakref.proxy`,
nor a `CallbackSink` whose `on_close` is the caller's code, nor a shipped sink holding a
client, producer or connection the caller injected, so the caller closes them, as in 1.3.1
(Andrew's ruling of 2026-11-30); once the library has closed, in this process, a sink whose `close` is not entirely the package's (one of the caller's own class, a `CallbackSink` with `on_close`, a `weakref.proxy`, or a shipped sink holding a client, producer or connection the caller injected),
alive or collected since, or while one it has written to is alive, the exit closes no handed sink
and says so on one line, because that sink's `close()` may have reached one, or may yet, where no
read can see; a
shipped sink the caller closed itself is skipped where its closed guard shows it (the eleven
guarded sinks, SPEC-076), and closed again at exit where it has none (a `MemorySink`,
`StdoutSink`, `NullSink`, `CallbackSink`, `LoggingSink`, `NATSSink`, the HTTP and cloud sinks and every
wrapper), as is a member of a handed shipped wrapper that the caller closed itself, by that
wrapper's forward, which for a guarded member releases nothing a second time; a handed sink that another live
sink handed to the library, or held by it, reaches is that holder's to close, so beneath a
caller's wrapper that leaves its member alone it is never closed; a caller that closes its own
sink graph while the exit runs, through a wrapper the library never held, can see a sink that
graph is about to close closed by the exit too, since a close holds no sink and the exit sees
only the members already closing; a log from a thread of the caller's that lands while the exit
closes a handed sink can reach it during that close (a daemon thread's first log, measured once in
fifteen runs), the emit racing a close that the library accepts rather than prevents for a written
sink too — SPEC-030's record (`docs/decisions/sink-lifecycle/`, *A `shutdown()` that stopped a worker,
and a captured sink, are both reported, not prevented*) covers a log after the close, refused at the closed sink,
and this one, landing during it, is recorded here; a handed sink collected before exit is not closed, which keeps the record bounded, and a member of
a handed wrapper that was collected is never closed by the exit, which closes only a `sink=` root,
while a handed sink that cannot be weakly referenced is held for life and is closed at exit; the
reads of the handed sinks' graphs share one visit budget, and past it, or on a fault reading a
holder that is not one of them, the exit closes none of them and says so on one line; and a caller's `atexit` handler that runs after the library's exit handler
finds a handed sink the exit closed already closed, as it finds a written one the drain closed,
so what it logs there may be refused, counted and announced, and nothing closes that sink again
(SPEC-112; Andrew's ruling Q15 of 2026-11-30). A sink a caller's `atexit` handler configures and
writes after the library's exit drain has run is not closed at exit, by that same ruling, though
a `shutdown()` the handler makes closes it
(`architecture.md` §13, *A sink configured and written from an `atexit` handler that runs after the library's exit drain is not closed at exit*; SPEC-121).
Since SPEC-116 a log outside a span, or a sink flush `flush()` makes on the caller's thread, marks
the sink it is inside, and no take hands off a sink a mark names when it reads the marks after its
withdrawal; a late writer whose log marks after that read misses the owed record, arms the sink
again and may overlap the close the take handed off (the SPEC-030/045 race), and is owed a second
close after its write. The observable above is false in five more cases, each recorded in
`architecture.md` §13 with its remedy:

1. **the caller's own mark**: a `shutdown()` or `configure(sink=…)` made from a sink's own `emit`,
   stop-signal setter or `flush()` on the caller's thread leaves that sink owed, and a later
   `shutdown()` or the exit closes it once, after that call returned. *Remedy:* make the call from
   outside the sink's code;
2. **another thread's mark at `shutdown()`'s final take**: a sink another thread is still inside
   when the grace runs out, or is inside again by the final take, is left owed for a later
   `shutdown()` or the exit, so **in a frozen serverless process, which never runs the exit, it is
   never closed** unless a later `shutdown()` closes it. *Remedy:* stop the threads that log
   outside a span before `shutdown()`, or have them log inside a span;
3. **a sink an orphan log reaches inside the final pass's own closes** is left owed for a later
   call or the exit, since the final pass runs once. *Remedy:* do not log from a sink's `close()`
   to a sink that close configured; otherwise call `shutdown()` again;
4. **the exit's close of a sink another thread is still inside**: by Andrew's ruling of
   2026-12-01 the exit drain's final take closes it after its wait, so that thread's write lands
   on a closed sink, or is refused and counted. *Remedy:* stop daemon threads that log outside a
   span before the process exits, or have them log inside a span;
5. **a leaked mark**: an asynchronous exception landing in the few bytecodes around the mark's
   store leaves it for good, so a later `shutdown()` leaves the sink owed, at once on the thread
   that leaked it and after its grace on any other. The exit closes it: at once for a mark leaked
   on the exit's own thread, the main thread, where signals are delivered and whose every frame
   has unwound by then, so the exit ignores marks on its own thread; after its grace for a mark
   leaked on another thread. Nothing a caller does avoids it, short of not interrupting the
   library with an exception raised from a signal handler.

The observable is false in three more cases, where an exception raised into library code from a
signal handler, a finalizer or an audit hook lands inside a section, each recorded in
`architecture.md` §13, *An exception raised into library code from a signal handler, a finalizer or an audit hook can leave a library lock held or a close never made*: an interrupt between `_swap_sink`'s `took` of a displaced sink and
the `release` that starts its closer leaves that sink, though it was given events, never closed
(case 5); an interrupt on the clear of `config._sink_holder` leaves later changes on that thread
read as re-entrant, so the sinks they displace are left open for the exit rather than closed by
`shutdown()` (case 1); and a `KeyboardInterrupt` in `release()`'s preamble leaves a member neither
owed nor closed, its entry in flight, so a later exit waits out its grace (case 6) (SPEC-121).
A child forked from inside a sink's `close()` during a `shutdown()` that found no worker cannot
stop: its later `shutdown()` returns `RUNNING` and closes nothing (`architecture.md` §13, *A fork from inside a sink's `close()` during a `shutdown()` that found no worker leaves the child unable to stop*;
SPEC-121).
*Guarded:* `tests/test_handed_sink_exit_close.py` that each handed sink nothing wrote to is closed
once at exit by its owner, row by row of SPEC-112's table, never by `shutdown()`, within the
exit's one closer grace, and not in a forked child that inherited it (SPEC-112);
`tests/test_handed_exit_property.py` that over seeded random sink graphs, with edges a read cannot
see, and states, each sink the exit's handed closes touch is closed once, from a root that is the
package's own, never in another owner's reach and never
during an emit (SPEC-112); `tests/test_owed_closes.py`, `tests/test_shutdown_lifecycle.py`,
`tests/test_sink_ownership.py`; `tests/test_concurrent_configure.py` that two concurrent
`configure(sink=…)` calls close each sink once; `tests/test_shutdown_mid_swap.py` that a
`shutdown()` or the exit drain landing mid-swap closes the displaced sink once and the installed
one before it returns, and that a swap whose worker such a `shutdown()` retires after the
reassign closes the displaced sink once and leaves the installed one owed, counting no incomplete
swap when that shutdown took the displaced sink and one when it left it owed, and that a sink
change a stop's take withheld closes the sink it installs once where that take saw the worker
retired, records a withheld arm where the take saw no worker or saw it unretired, in a forked child
included, and for a cede, closing the sink it installs once and the ceded member after its last
write, with no close overlapping a write (SPEC-108, SPEC-119); `tests/test_swap_residual.py` that
the withheld arm owes its sink, that a writer turns it ordinary before it writes, that each take
site settles it by closing its members and not its sink, that a discharge of the marking take's
entry with no performed close turns it ordinary, that every cede attaches a written member
beneath a caller's wrapper, and that the stale take takes only the sinks it read (SPEC-119);
`tests/test_invariants_model.py`
that every sink written to is closed and no two closes overlap, in both halves, and in its
sequential half, where one caller makes the count exact, that no close enters at the write count of
the close before it, after every step, and that no sink is written after its last close returned,
after every `shutdown()` and exit drain (SPEC-086), its sequential half installing a caller's
wrapper of either kind, one that leaves its member alone and one that closes it, over a recorder
the library wrote to, with the repeat rule telling the wrapper's close from the library's
(SPEC-101); its soak judges the same count under four callers by the library's own arms and
takes and the orphan path's entries, every night on `main` through `.github/workflows/model-soak.yml`
and on a pull request that changes it, reads a red item of a shape an open item of
`docs/architecture.md` §12 records as known, and stops the PR queue on a failed scheduled night
until that night is filed (SPEC-099; `tests/test_soak_known.py`, `tests/test_model_soak_workflow.py`);
`tests/test_sinks_nats_liveness.py` that a `NATSSink` close in flight is waited for under its
lock, its connection released once, and a forked child releases nothing (SPEC-061);
`tests/test_closed_guard.py`, `tests/test_sink_post_close.py` and `tests/test_sinks_kafka.py` that
the guard releases once, waits for the call inside, and counts a call its release overtook
(SPEC-076); `tests/test_ownership_record.py` that a sink on a reused `id` is closed once by its
owner, and `tests/test_fork_heap_marking.py` that a last-resort child closes the sinks the library
built and no `sink=` (SPEC-081); `tests/test_model_cells.py` that, with a sink that calls back
from its own code, every sink written to has had a close when the `shutdown()` returns, no two closes enter at one
count unless two sink changes overlapped, and no write enters after the last close once the exit
drain has run, except in the cells pinned to `architecture.md` §12 open items or held as
departures, and the cells those entries withhold (SPEC-085, SPEC-121);
`tests/test_shared_sink_swap.py` that a sink both graphs hold is closed once, after its last event, for every shipped wrapper in each direction and on every
twin path, and that each recorded exception above for a caller's wrapper holds as stated
(SPEC-087); and `tests/test_after_holder_close.py` that a written sink beneath a caller's wrapper
is closed after each library close of it, once behind a wrapper that leaves it alone and twice in
sequence behind one that closes it, on every twin path, through an interrupt and in a forked child
(SPEC-101); `tests/test_orphan_mark.py` that no take hands off a sink a log outside a span is
inside, at each take site and on either side of the withdrawal, `tests/test_orphan_mark_wait.py`
that a stop passes its own thread's mark over, waits for another thread's within one grace and
leaves or closes what is still marked as the five cases above say, and
`tests/test_orphan_mark_final_pass.py` that a sink an orphan log first reaches during a
`shutdown()`'s closes is closed by it (SPEC-116).

## 6. Twin paths keep the same promises

The library has pairs of code paths that must behave identically under invariants 1–5, 7–8 and
13: the **worker** path and the **orphan** path, ~~and the bookkeeping around them~~; the **sync**
and **async** decorator bodies; a sink's `emit` and its `flush`; the `_drain` loop and
`_final_drain`; `flush()` and `shutdown()` as the two answerers of a flush marker. A fix applied to
one twin is a recurring shape in this repo's history — SPEC-033's two same-day regressions, the
SPEC-035 guard sites, SPEC-050's daemon-thread close on both paths. This invariant is a review
obligation rather than a mechanism: a spec names the twins its FRs touch, and the system-frame
reviewer checks each.

**The two delivery paths are still twins for the *emit*; their bookkeeping is not** (SPEC-054).
Thirteen twin pairs — the retirement latch, the stop event, the owed-close record, the closer, the
in-flight gate, the grace arithmetic, the swap, the `Health` assembly and the rest — were one
mechanism implemented once per path, and they are one mechanism now. That is the strongest form
this invariant takes: not a review obligation but a shape in which the fix cannot land on one side.
What remains a twin is what the two paths genuinely do differently, which is where the event goes
and on whose thread.

**A sink's `deliver` and its `emit` are a twin pair too** (SPEC-072), and both delivery paths run
the same engine over `deliver`. The worker and the orphan path each call `run_delivery` first, so
one probe and one engine serve both, and fall back to `emit` unchanged for a sink that does not
offer it; the worker spends the engine's budget with no whole-batch resend around it, and the
orphan path runs the sink's own `max_retries` on the caller's thread. A sink's `emit` that is
`emit_via_deliver` runs the same engine inline, so a wrapper calling `inner.emit(batch)` and the
worker calling `deliver` keep one ledger in the sink's `SinkCounters`.

**A wrapper on the engine and the sink it wraps are twins, and so are the wrapper's `deliver` and
its `emit`** (SPEC-075). `FilteringSink`, `TransformSink` and `LogstashSink` offer `deliver`
exactly when what they wrap does, hold its own `SinkCounters` and copy its `max_retries` and
`max_retry_after` as the engine reads them, so a wrapped engine sink gets the rounds, the waits
and the ledger it gets alone, with one engine loop rather than the worker's loop around the inner
sink's. Each wrapper's 1.x `emit` is kept and still runs whenever a caller or a `MultiSink` calls
it; on the same batch and inner behaviour the two forward the same events and end with the same
`losses().dropped` and catcher term (`failed`, the upper bound, is reached by different counts).
`MultiSink` is not a twin of anything here: it offers no `deliver` and calls each child's `emit`.

~~**A known difference, not a twin: a full client queue** (SPEC-094). `KafkaSink` and
`GooglePubSubSink` are on the same engine and wait for their reports under the same rule, but their
clients report a full queue differently. librdkafka refuses the `produce()` call, which `KafkaSink`
keeps reading as 1.x did: `DROPPED`, counted in `rejected`, beside a hand-off that worked, and resent
when nothing was handed over. google-cloud-pubsub returns a future carrying `FlowControlLimitError`,
which `GooglePubSubSink` reads as `REJECTED` in the round, so a batch of nothing else fails. Whether
a full queue should be retried is open in `architecture.md` §12 (*Whether a full client queue is
retried*).~~ — superseded by SPEC-113 FR-001, on Andrew's ruling Q6: the two sinks are twins here
now. Kafka's `BufferError` and Pub/Sub's `FlowControlLimitError`, on a future or raised by
`publish()`, are each `RETRYABLE` in every round and resent after the backoff, uncounted in
`resent`, and one still refused when the rounds run out is counted once in `failed`
(`docs/decisions/sink-delivery/`, *A delivery report is `REJECTED` only when no attempt could have
written the event*).

**At exit, a bare shipped engine sink retries to the deadline and every other shape keeps the 1.x
budget: a recorded difference** (SPEC-120, Andrew's ruling of 2026-12-01, "Keep the split"). An
exit batch whose sink graph is the package's own and offers `deliver` (a shipped engine sink alone,
or under `FilteringSink` or `TransformSink`) goes on past its retry budget until the `shutdown()`
deadline; the same sink built by `configure(sink_factory=…)` or placed under `MultiSink`, both of
which the worker reaches through the 1.x `emit` loop, a sink of the caller's own or a subclass,
and any exit under `shutdown(timeout=None)` keep the 1.x budget and its collapsed waits.
`KafkaSink` and `GooglePubSubSink` are bare shipped engine sinks too: a batch a down broker leaves
unconfirmed settles `UNKNOWN` in one round and gains no wait, while a full local queue answers
`RETRYABLE` and is retried until the deadline like any refusal. Each
twin still delivers or counts and announces every event once; what differs is how long the exit
waits for a destination to come back. The gap between the bare sink and the `sink_factory=` and
`MultiSink` shapes is open in `architecture.md` §12 for a later spec.

**At the final take, the two paths differ at exit** (SPEC-116, Andrew's ruling of 2026-12-01).
A sink an expired stop's drain thread is still inside is left unclosed at exit on the worker path
(SPEC-027 FR-004, decided final by SPEC-068); a sink another thread is still inside on the orphan
path, a log outside a span or a sink flush, is closed by the exit drain's final take after its
wait. Before the exit the two agree: a `shutdown()` leaves either sink owed for a later call, and a
call made from the sink's own code on the thread inside it leaves it to a later call too, through
`Worker.may_be_inside` on the drain thread and the caller's own mark on the orphan path.

*Observable:* a probe run against one twin and its sibling produces the same ledger.
*Recorded exceptions:* in a child forked during a sink change the worker path reaches the sink the
child inherited and the orphan path the newly configured one, so the two twins deliver to different
sinks for as long as that child lives (`architecture.md` §13, *A child forked during a sink change can send its spans and its orphan logs to different sinks*;
SPEC-121).
*Guarded:* `tests/test_worker_predicate_roster.py` derives the guard sites from the AST rather
than a hand list; `tests/test_invariants_model.py` drives both delivery paths in one run and
catches the races reached at an unforced rate — a window a few instructions wide needs an
injected preemption point, which is `tests/test_lifecycle_races.py`'s job, one race at a time;
`tests/test_delivery_paths.py` sends each of six outcomes, a raising `deliver` and a malformed
verdict as one event through the worker and through the orphan path and holds the two to the same
`SinkLosses`, and drives `emit` and `deliver` of one sink through a real `Worker` (SPEC-072);
`tests/test_wrapper_verdicts.py` holds each wrapper's `deliver` path to its `emit` path row by row,
and the wrapped sink to the bare one on rounds, requests, `losses()` and `failed_batches`
(SPEC-075); `tests/test_reentrant_stop_signal.py` holds every path that hands a sink its stop
signal — the orphan log, `flush()`, the no-worker swap, the worker build, a sweep's build, the
factory wrapper's build and `Worker.retarget` — to returning when the setter calls back into the
library, and holds `flush()` to the orphan log's rule that no sink is reached before it holds
its signal; `tests/test_stable_stop_signal.py` holds the drain thread to the same rule, a batch
offering the sink its own event before it emits (SPEC-098);
`tests/test_injected_ownership_roster.py` holds every sink's own `close()` to one ownership rule,
deriving each argument that hands a sink an object from the constructors and checking every
injected client, producer, connection, stream and logger by behaviour, so no sink is the twin that
closes what the caller still uses (SPEC-118).

## 7. A sink that delivered nothing raises; one that delivered something reports

Total failure raises `SinkDeliveryError`, so the worker's retry engages and `failed_batches`
moves. Partial failure returns and reports through `losses()`; a client exception costs its own
chunk and nothing else (SPEC-026, SPEC-043, SPEC-048). A redirect is a delivery failure, not a
route to follow (SPEC-048). A sink that released its transport refuses after `close()`; one that
released nothing keeps accepting (SPEC-032). Since SPEC-076 the refusal starts when the `close()`
begins, not when its release does, and comes from the closed guard: a closed or closing engine
sink's `deliver` calls `RunContext.refuse` with its 1.x error and answers `REJECTED`, so a run
that fails moves no sink counter and the adapter raises that error by identity; an emit-only sink
raises it. That error, and a forked child's `SQLiteSink` or `NATSSink` refusal, is built by
`sinks/_refusal.final_refusal`: exactly `SinkDeliveryError`, with a private mark the worker reads to
abandon the batch at the attempt that raised it rather than resend it, since no retry can cure it —
but only when the sink that refused is one the package's own graph forwarded the batch to and no
frame outside the package carried it, so a sink of the caller's own that re-raises it or routes
`emit` to it keeps the resend.

**A sink that offers `deliver` states the same promise per event** (SPEC-072): it returns a
`Verdict` rather than raising, and the engine applies the rule to the run. A run **fails** when no
event was `ACCEPTED` (`SKIPPED` is not), at least one ended `REJECTED`, still `RETRYABLE` when the
rounds ran out or were declined, or in a round whose `deliver` raised, and none ended `UNKNOWN` or
in a round whose verdict could not be read; otherwise it settles. A failed run is a failed batch:
the worker moves `failed_batches` once with no whole-batch resend, the orphan path moves
`orphan_lost`, and the inline adapter raises `SinkDeliveryError`, so a wrapper calling
`inner.emit(batch)` sees what a 1.x `emit` showed it. A settled run moves no failed-batch counter
and its losses are counted in `SinkCounters`; across the rounds the engine offers again only the
events still to send, so no event a verdict called `ACCEPTED` is sent again.

**A wrapper on the engine states it for its own batch** (SPEC-075). `FilteringSink` and
`TransformSink`, when they offer `deliver`, map the inner verdict to their own indices and call a
declined or failed event `SKIPPED`, which is not accepted, so with a destination that fails every
call a batch holding either still fails. A call whose every event the caller's code failed on is
`REJECTED` with the refusal marker: it fails at once, costs one attempt and is not resent by the
worker, and the wrapper's `emit` still re-raises the first exception. `LogstashSink` returns its
backend's verdict unmapped. `MultiSink` re-raises only when every child raised, as before
(SPEC-017 FR-004); a child whose engine run settled raises nothing.

*Observable:* with a destination that fails every call, `flush()` is falsy and a counter moved;
with one that fails some calls, nothing raised, `losses()` is non-zero, and no event landed twice
— except through a resend after a lost reply (SPEC-095): a `RETRYABLE` event whose previous call
may have landed it is resent, within the 1.x total of sends (16 at the defaults) and never
beyond it, so it can land more than once, up to that total, and each such resend is counted in `losses().resent`
and announced by one `log-foundry: resent <n> event(s)` line per run. The count's exact bound is
*A resend after a send that may have landed is counted, and its key is the event's `log_id`*
(`docs/decisions/sink-delivery/`).
*Recorded exceptions:* an `emit` may return normally having delivered nothing, because what it did
not deliver was counted — an all-oversized batch, a batch of nothing but events the sink cannot
encode (an HTTP batch it cannot render, SPEC-058, and since SPEC-069 the same batch on every
record-building sink, each event counted `dropped`; since SPEC-073 also an HTTP batch whose every
chunk's request cannot be built — a `_body`, `_prepare` or `_apply_auth` that raises, or a
`Request` that cannot be built — each event counted `dropped` on `_unrenderable`; `NATSSink` and `SentrySink`, the declared
exceptions, still count such an event `failed` and raise for a batch of nothing else), a wrapper
batch of one failure and otherwise deliberate drops, an SQS or SNS FIFO batch of an id failure and
an oversized or unencodable event (SPEC-058, SPEC-069; SNS since SPEC-100, whose FIFO `SNSSink`
given one event whose id callable raises and one oversized event returns with both counted in
`dropped` and nothing sent), and an SQS or SNS batch rejected wholly as sender faults
(SPEC-016 for SQS, SPEC-070 FR-003 for SNS). Nothing in such a batch is helped by a retry, which is
the test this page's rule turns on. So a `_bulk` server answering every POST with a `2xx` the sink
cannot adjudicate — a body it cannot read or that is not an object, since SPEC-093 an object
carrying neither `errors` nor `items`, since SPEC-113 one whose `items` is empty for a chunk
that sent events, or a truthy `errors` with a short `items` array — leaves `flush()` truthy and `failed_batches` at zero, with the loss in
`health().sink`: the events may have landed, so a retry could duplicate them. A Honeycomb batch
`200` the sink cannot adjudicate — a body it cannot read, not an array of objects, the wrong length,
or an entry whose `status` is not an integer — leaves the same three signs. An HTTP `2xx` is a
verdict however its body ends: a body cut short, stalled or reset after the status line settles its
chunk — delivered for a sink that ignores the body, unadjudicated for the `_bulk` sinks,
`HoneycombSink` and `OTLPSink`, whose verdict is in the body (SPEC-070 FR-004) — and is never
re-sent; before any status line, a protocol error is retried and counted like a connection error.
An OTLP server answering every POST with a `2xx` whose `partialSuccess` is present but cannot be
read, or whose body cannot be read, or with a `2xx` over the 4 MiB response bound, leaves the same three signs for the same
reason (SPEC-056); only a `2xx` rejecting every record of every chunk raises there or, through
`deliver`, fails the run, because nothing landed — and the same holds for a Honeycomb `200`
rejecting every event of every chunk. Since SPEC-073 such a run is sent once and not re-sent, since
the worker calls the family's `deliver` and a `REJECTED` event is final. A core
`NATSSink` batch whose confirming round trip went unanswered leaves them too (SPEC-061 FR-003):
`emit` returns having counted the batch in `failed` and announced it once, because its bytes are in
flight to a server that may yet process them, and the next call is refused by the probe or its
latch (since SPEC-114 FR-004 a call within one `publish_timeout` of that probe's send waits on it
and publishes if the server answers, and only a later one is refused at once), so a sustained
stall is still reported as failed batches and only the one batch that straddles its onset is
counted rather than raised.
Since SPEC-093 a `SentrySink` batch with at least one event the Sentry SDK discarded at capture and
none sent returns rather than raising, its discards counted in `discarded` (reported as `dropped`)
and its failures in `transport_errors`, because a resend would roll the sampler again and hand
`before_send` an event it had already dropped; a batch of nothing but failures still raises. And
since SPEC-094 a `KafkaSink` or `GooglePubSubSink` batch whose reports are indefinite — an error
outside the sink's definitive set, authorization and size refusals among them, or no report by the
round's deadline or stop — settles with its messages `UNKNOWN`, counted in `failed`, and
`flush()` stays truthy, by Andrew's "Truthy, counted" answer of 2026-11-16: a truthy `flush()` means
every event was acknowledged or counted. Only a batch whose every report is definitive fails.
The recorded exception extends to `deliver` (SPEC-072 FR-004): a run whose verdict marks an event
`UNKNOWN`, or whose verdict cannot be read — not a `Verdict`, outcomes that are not exact `Outcome`
members, the wrong length, or a field that raises when read — settles even when nothing else was
accepted, its events counted in `failed_events` and resent only by a sink that declares
`log_foundry_idempotent = True`, because `deliver` returned and the events may have landed. So does
a run of nothing but `DROPPED` events, counted in `dropped_events`, and a run of nothing but
`SKIPPED` events, a deliberate non-send the engine counts nowhere. An exception escaping `deliver`
is not this exception: no response is in hand, so its round's events fail the run.
**A keyed JetStream `NATSSink` publish abandoned at the deadline is no longer such an `UNKNOWN`**
(SPEC-114 FR-002, a 1.x change accepted by ruling Q9). It carries `Nats-Msg-Id`, so it is answered
`RETRYABLE`, marked and resent, and a run of nothing else, whose stall outlasts its rounds, ends
with nothing accepted and fails where it settled: the worker's `flush()` turns falsy and the batch
is counted in `failed_batches`, a bare `emit` raises the latch's `SinkDeliveryError` after its two
rounds, and the orphan path counts it in `orphan_lost`.
A second recorded exception, separate from the may-have-landed ones above: a write that fails
partway. ~~A stream write that fails partway can land events twice, accepted for 1.2.0 (Andrew's
ruling, 2026-11-13). A `StdoutSink` or `StderrSink` stream that raises after it took earlier lines
of the batch leaves them there and raises, and the worker's retry writes the whole batch again,
so a fault that clears between the attempts duplicates the batch's lines, up to all of them.~~ —
superseded by SPEC-084, below. ~~A `FileSink` or
`RotatingFileSink` write did the same (69 to 200 of a 200-event batch, measured at `a8e91fac`
with the file size capped, and at some caps one unparseable line where a partly written line was
glued to the retry's first)~~ — superseded by SPEC-082: the file sinks offer `deliver` and report
each event by the bytes the file took, so the engine resends only what did not land, a line cut
partway is finished once before anything else reaches its file, and a run that cut a line settles
and is never resent whole. The price is on a run of one round, an inline `emit` or a `MultiSink`
child: the events after a failure are counted in `failed` and not written, where 1.x could
deliver them with duplicates. The measurement and the rejected remedies are in *A sink's own
driver error is counted, announced and raised as both types*, the closure in *A file write
reports each event by the bytes taken, and a torn line is finished once*
(`docs/decisions/sink-delivery/`).
**The stream sinks since SPEC-084** offer `deliver` and report each event by which call the
stream raised in: a round flushes first, hands the stream one `write` per line, then flushes
once. A line the sink handed is never handed again: it is `UNKNOWN`, counted and announced as one
that may have landed, because after a raise the stream does not say whether it kept or dropped
what it had not yet written. A line not handed is resent only when the sink's `errno` predicate
says a resend can cure the error. A raise that is not an `OSError` took nothing, since the `io`
contract raises `ValueError` for a closed stream before any I/O, so a closed `StringIO` fails
every batch rather than settling it; so did `io.UnsupportedOperation`, which a stream opened for
reading raises before any I/O though it is also an `OSError`. On the exact shape `python -u`
gives `sys.stdout`, a `write` that raised took nothing, and one that returned landed on a blocking
descriptor. **The fault latch is the NATS case above
in another sink:** once a round leaves a handed line `UNKNOWN`, later rounds call such lines
`REJECTED` until a round's final flush returns. So a stream that keeps nothing after a fault, such
as a dead pipe block-buffered at 4096 or 8192 bytes, fails every batch after the one that
straddles the fault's onset, and only that one is counted rather than raised. Measured at
`864d71e5`, with the file size capped partway through a 200-event batch and lifted before the next
round: 1.x wrote 43 to 200 of the 200 events twice, and the spec's prototype of the round wrote
none twice at any of six caps, block- or line-buffered. Seven residues stay, because the sink
cannot see inside a stream it does not own. (1) A stream that discards the unwritten tail of a
line it cut leaves a torn prefix, which the next line joins into one unparseable line: at the
block-buffered 10,500 and 12,000-byte caps, and three times in one run on a non-blocking stream.
(2) A short write on the unbuffered shape tears a line that is called `ACCEPTED`, at every cap
the review's prototype tried, as in 1.x; over a non-blocking descriptor a write that would block
writes nothing, so whole lines are lost while called `ACCEPTED`, with no line and `losses()`
`None` (200 `ACCEPTED` and 64 landed for 200 events of about 1 KB to a pipe, on macOS and Linux),
as in 1.x. (3) The batch during which a fault begins settles, and
every later batch fails; a buffered stream handed at least one line before the raise in every
sustained-fault configuration probed. (4) While the latch is set, a line a partial write did land
is reported `REJECTED`, an over-count within invariant 2's bound. (5) A latched run that fails
hands those lines to a catcher that resends whole: a `MultiSink` whose every child raised, a
subclass that overrides `emit`, or a caller's own retry. That duplicates a line only when a
partial write landed it during the fault and the fault clears before the resend; probed through
an `emit` override, two lines landed twice, and none with the latch never set. (6) Another
writer's fault on the same stream can make the text layer drop this sink's pending lines, which
its returned flush then calls `ACCEPTED`: 67 lines in the review's probe, as in 1.x. (7) A forked
child's flush writes the parent's kept bytes too (`architecture.md`'s fork-hazard paragraph). The
closure is *A stream sink reports what the stream took and never resends it*
(`docs/decisions/sink-delivery/`). A `NATSSink` whose driver's reader died while the client still
reads CONNECTED returns from `flush()` with no round trip, so `flush()` can be truthy over a
failing destination and its batch reads delivered, with no counter moved (`architecture.md` §13, *A `NATSSink` cannot see a driver reader that died while the client reads CONNECTED*; SPEC-121).
*Guarded:* `tests/test_sink_losses.py` (a roster over the remote transports), the per-sink tests,
`tests/test_sinks_encode.py` (an all-unencodable batch settles on every record-building sink,
SPEC-069), `tests/test_classify.py` and `tests/test_sinks_sns.py` (a batch lost only to sender
faults returns, one with a recoverable loss beside it raises, SPEC-070), `tests/test_driver_error.py` (a SQLite or file driver error raises with `failed` moved,
SPEC-069), `tests/test_sinks_http_body_read.py` (real sockets, every HTTP subclass),
`tests/integration/` against real services (SPEC-041), `tests/test_verdict.py` (a malformed
`Verdict` refused where it is built), `tests/test_delivery_engine.py` (the run-failed rule, the
unknown outcomes and the unreadable verdict), `tests/test_delivery_paths.py` (a failed run on
the worker, the orphan path and the adapter, a settled one on each, SPEC-072) and
`tests/test_http_rounds.py` (the HTTP family's total and partial failures through `emit`, the
worker and the orphan path, and a third-party override on its 1.x path, SPEC-073), and
`tests/test_wrapper_verdicts.py` and `tests/test_multi_engine_children.py` (a wrapper's mapped
verdict and refusal, and an engine child under `MultiSink`, SPEC-075), and
`tests/test_sink_post_close.py` (a closed or closing sink's refusal on every adopter and path,
and every sink that releases nothing still delivering after `close()`, SPEC-076), and
`tests/test_final_refusal.py` (a final refusal costs one `emit` call, every other raise the 1.x
resend, and every closed-guard section refuses through `final_refusal`), and
`tests/test_file_sink_deliver.py`, `tests/test_rotating_file_sink_deliver.py`,
`tests/test_file_sink_partial_write.py` and `tests/test_file_sink_interrupt.py` (a file write
that fails partway: each event by the bytes taken, the tail before anything else, no event twice
through the worker, `MultiSink`, an inline `emit` and a direct `deliver`, under a real file-size
limit and a real signal on a pipe, SPEC-082), and `tests/test_stream_sink_deliver.py` and
`tests/test_stream_sink_partial_write.py` (a stream that raises partway: each event by which call
raised, no handed line resent, a closed stream and a sustained fault raising from the second
batch, no event twice under a real file-size limit in three buffering modes, and a dead pipe,
SPEC-084), and `tests/test_resend_count.py`, `tests/test_resend_marks.py` and
`tests/test_sinks_mongodb_resend.py` (a resend after a lost reply counted in `resent` and
announced, the calls each shipped sink marks, and `MongoDBSink`'s duplicate `_id` on its own
resend read as delivery, SPEC-095), and `tests/test_conformance.py` (every shipped sink, per
constructor variant and on the worker path only, reporting landed only what its fake backend holds and lost only what it does
not, per event for the variants whose judged sink runs the delivery engine (41 of 53 at SPEC-092,
45 of 55 at SPEC-093 and SPEC-094, 46 of 56 since SPEC-100) and per batch for those that offer no `deliver`, with an
outcome it could not know read as ambiguous and refused
where the call was knowable, except the rows pinned to §12 open items and the permitted
departures, SPEC-092), and `tests/test_sentry_discard.py` (a batch with a discard and nothing sent
returns, SPEC-093), `tests/test_kafka_report_wait.py` and `tests/test_pubsub_round_wait.py` (a
definitive refusal fails the batch and an indefinite one settles counted, SPEC-094).

## 8. An event is safe by construction, once, at assembly

`build_event` coerces and bounds every value, so assembly's promise holds, and a sink encodes under
a guard (SPEC-069: an event a sink still cannot encode costs only itself); the ceilings bound
each *value*, and each coercion pass is bounded as a whole at 131,072 values visited and 16 MiB
of text charged, which bounds the work and not the event's size at a destination; an
unserializable value becomes a type name, never a `repr`; a number too large to render is
replaced, never clipped; a reserved word has exactly one route through (SPEC-017, SPEC-020,
SPEC-025, SPEC-034, SPEC-057). A route that returns the caller's object, or lets its method decide
a measurement, admits it only by exact type or through an unbound builtin accessor, and builtin
text, bytes and containers are routed by their real type, ahead of every branch that renders through
`str()`: an `Enum`, `UUID` or `Decimal` claim through `__class__` cannot send one there, though an
`int` or `float` claim makes it the type-name placeholder, since those branches refuse what they
cannot convert; a container
mapping key is coerced as a value and written as the JSON of the result, not as its `repr`
(SPEC-063). The premise holds at assembly **and at a
transform's coercion**: a `TransformSink` runs its function after assembly, so it checks each
result with the observable's JSON check — `json.dumps(result, allow_nan=False)` and a strict UTF-8
encode — and replaces one that fails with a coercion by assembly's per-type rules (SPEC-058).

*Observable:* for any value, the call returns, every string in the event encodes as UTF-8 and
`json.dumps(event, allow_nan=False)` succeeds, every leaf of the event is of type exactly `str`,
`int`, `float`, `bool` or `NoneType` and every container exactly `dict` or `list`, every configured
ceiling holds exactly, `truncated` marks every cut and every non-finite
substitution (a type-name placeholder is visible on its own and does not set it), and no
top-level key was overwritten. A lone surrogate is replaced by U+FFFD and marked; a key that
cannot be rendered becomes a marked key placeholder and costs no sibling (SPEC-055). A pass
visits at most 131,072 values (`sanitize._MAX_NODES`) and charges at most 16 MiB of text
(`sanitize._MAX_RENDERED_BYTES`); the value that crosses either budget is a `<node limit>` or
`<size limit>` that sets `truncated`, and nothing after it is visited (SPEC-057). A key that is a
`tuple`, `list`, `dict`, `set` or `frozenset` by its real type (an `Enum` member excepted) spends
one node and its members' nodes and bytes as a value would, and is written as the JSON text of its
coerced form, so no member's `repr` is written inside it; a `bytes` or `bytearray` key is priced
before it is rendered (SPEC-063).
*Recorded exceptions:* a destination can refuse what assembly allows, and two sinks repair it
after assembly, on a marked copy, never mutating the batch (SPEC-069 FR-003): `PostgresSink`
replaces every U+0000 in a string value or key, the config stamps included, with U+FFFD, because
JSONB and its text columns refuse it; `MongoDBSink` replaces an integer outside the signed 64-bit
range with assembly's `<int: ~N digits>` placeholder (`sanitize.int_placeholder`) and a NUL in a
key with U+FFFD, because `bson.encode` refuses them. Each repaired event carries `truncated`, as
assembly marks the same substitutions; a repair is not a loss and is neither counted nor announced.
`SQLiteSink` and `PostgresSink` bind a projected column value their driver cannot bind — a
container, and for SQLite an integer outside the signed 64-bit range — as its JSON text; the event
is unchanged, so it is not marked, and nothing is counted (SPEC-069 follow-up fix, 2026-11-13). A
lone surrogate, which only a direct `emit` can bring, is not repaired: `PostgresSink`, and
`SQLiteSink` when it sits in a projected column, drop that event alone, counted and announced, and
`PostgresSink` does the same for a non-finite float, which JSONB refuses and assembly and
`TransformSink` replace with their marker. ~~**`ClickHouseSink` neither repairs nor drops alone, so
there one bad event still costs its whole insert chunk:** with the column types `create_table`
provisions — `Nullable(String)`, and `Nullable(Float64)` for `duration_ms` — a projected value that
is neither a `str` nor `None` in a string column (`AttributeError`; measured for `dict`, `list`, `int`, `float`
and `bool`), a `str` holding a lone surrogate there (`UnicodeEncodeError`), or a `str`, `list` or
`dict` in `duration_ms` (`DataError`) fails the chunk's one `insert`, which is not retried, and
every event in that chunk is counted in `failed` and announced. Assembly always writes those keys
with their columns' types, so only a direct `emit` brings one, or a `TransformSink` whose function
rewrites a projected key with a wrong type (it replaces a lone surrogate, so that kind is direct
`emit` only). Measured against ClickHouse 24 and clickhouse-connect 1.4.2 at `1545113c`: one such
event in four lost all four. The fix is deferred until
after 1.3.1: Andrew's choice of 2026-11-13 deferred it past 1.2.0, and neither 1.3.0 nor 1.3.1
ships it.
Nothing guards this yet.~~ — superseded by SPEC-113 FR-007: `ClickHouseSink` binds a `Nullable(String)` column's
value that is not a `str` or `None` as its JSON text and drops a string that does not encode as
UTF-8 alone, counted and announced, and binds `duration_ms` as a `float` from a `float` or an
`int` and as `None` from anything else; the event is unchanged, so nothing is marked or counted.
`tests/column_corpus.py` guards it, one bad event per kind through every column-projecting sink,
against real ClickHouse and PostgreSQL and in-process SQLite.
The three config stamps `service`, `version` and `env` are copied from
the config without a ceiling — `configure()` refuses one that is not a `str` or cannot encode
(invariant 13), but an over-long one is stamped unbounded (SPEC-055, Out of Scope). A boundary
event takes two passes, `build_event`'s and `backfill_baggage`'s, so `span.start` and `span.end`
can each hold up to twice each budget (SPEC-057). A key that is an arbitrary object, or any
`Enum` member, keeps its own `str()`, which for a default object is its `repr`: the no-`repr` rule
holds for a value and inside a container key, not for such a key, whose `__str__` is the caller's
code (SPEC-063). An `Enum` member whose real type is a builtin container or bytes is the exception
to that exception: its text, as a value and as a key, is computed as `Type.NAME`, never by
`str()`, which for a `ReprEnum` or an mro-forged member is the builtin's `repr` (SPEC-063). An
object that is not a builtin and claims `UUID`, `Decimal`, `datetime` or `Enum` through `__class__`
renders through that claim, by its own `str()`, `isoformat()` or `.value`: that is the transparent
proxy route, kept on purpose, so the no-`repr` rule does not cover it, and such an object's
`__str__` can write what its `repr` would (SPEC-063). A transform's result that passes the JSON
check is delivered as the transform returned it, so what a transform adds may hold a builtin
subclass: the exact-type clause of the observable holds at assembly and for a transform's
coercion, not for a passing transform result (SPEC-058, SPEC-063). The
ceilings bound the values of an assembled event and do not bound what a transform adds: a
transform's coercion is for type only, under no configured ceiling, outside the two pass budgets,
and with one fixed depth bound of 100, marked as assembly marks a depth cut, because what a transform adds is the caller's code
choosing the size (SPEC-058).
*Guarded:* `tests/test_sanitize.py`, `tests/test_model.py`, the reserved-word route-through
by `tests/test_public_surface.py`, `tests/test_sanitize_corpus.py`, which holds every
hostile value to the whole observable on both delivery paths, and `tests/test_assembly_budget.py`,
which holds both budgets exactly and the reads to the ceiling;
`tests/test_assembly_keys_and_scalars.py`, which holds the container-key rule, the exact-type
routes and the real-type routing (SPEC-063); a transform's output by
`tests/test_transform_coercion.py` (SPEC-058); the sink-side repairs by `tests/test_encode.py`,
`tests/test_sinks_encode.py`, `tests/integration/test_postgres.py` and `test_mongo.py`
(SPEC-069); the projected-column binding and the lone-surrogate drop by
`tests/test_sinks_column_binding.py` and `tests/integration/test_postgres.py`.

## 9. Context is scoped, and an adopted context confers nothing

Baggage and an adopted trace context are released when the root span closes — baggage restored,
the adopted context cleared, because an inbound context is a one-shot handoff (SPEC-024). A
malformed `traceparent` never reaches the event stream; adopting one grants no authority
(SPEC-014). Threads and tasks see their own span and never a sibling's (arch §5).

*Observable:* the next root span after a released one starts a fresh trace with the prior
baggage; a task's events carry its own `span_id`.
*Recorded exceptions:* a `BaseException` raised while a span closes leaves that span current in
the caller's context, so in that context, and in an asyncio task created from it, the next traced
call is a child of that span rather than a fresh trace; a copy of the context captured before the
call still starts one with the prior baggage
(`architecture.md` §13, *A span whose close is interrupted by a `BaseException` stays current in the caller's context*; SPEC-121).
*Guarded:* `tests/test_context.py`, `tests/test_trace_continuation.py`,
`tests/test_decorator_async.py`.

## 10. The public surface only grows, and hands out nothing the library reads

Every public dataclass is keyword-only and grows by appending; results grow by new reason values
and by appended keyword fields, never by a changed `__bool__` (SPEC-089);
`Mapping` in, copies out; `Sink`'s members are abstract so a typo cannot instantiate; the worker's
tunables are unreachable from `configure()` (SPEC-034, SPEC-051).

*Observable:* a typed consumer written against the frozen surface (SPEC-034) type-checks and
runs against every later release of the same major; mutating anything a getter returned changes
no later event. *Approved exception:* SPEC-100's construction refusals on `SQSSink` — a `fifo` that
is not a `bool` or `None`, `fifo=True` on a URL not ending in `.fifo`, an id argument on a queue
that is not FIFO, and a `queue_url` that is not a `str` — refuse calls 1.x accepted, so the typed
consumer's `SQSSink` id call moved to a `.fifo` URL; each refusal is invariant 13's, and the
compatibility list of `docs/release-notes/v1.3.0.md` names them. SPEC-112's refusal, at
`configure(sink=…)`, of a sink the library has closed or is closing, and of a sink whose graph, as
the library reads it beneath a sink, reaches one through any object, refuses a call 1.x accepted
(Andrew's ruling Q1 of 2026-11-30, and his ruling the same day that a sink which keeps accepting
after `close()` is refused too). It is invariant 13's refusal, the typed consumer makes no such
call, and the *Changed* section of `docs/release-notes/v1.4.0.md` names it. Two more under
SPEC-118, each named in the *Changed* section of `docs/release-notes/v1.4.0.md`: under Andrew's ruling Q10 of
2026-11-30, `AzureEventHubsSink` and `NATSSink` leave a `producer=` or `client=` the caller passed in
open at `close()`, where 1.x closed it, so a caller who relied on that close now closes the client
itself; and under Andrew's ruling of 2026-12-01, a value above `threading.TIMEOUT_MAX` is refused
at construction on `RabbitMQSink`'s `blocked_connection_timeout`, `socket_timeout` and
`stack_timeout` and on the UDP `SocketTransport.timeout` (`SyslogSink` and `LogstashSink` with
`transport="udp"`), four arguments that accepted `1e10` and delivered. That refusal is invariant
13's, the bound every other `require_timeout` caller refuses too, and the typed consumer makes no
such call.
*Guarded:* `tests/test_public_surface.py`, `tests/typed_consumer/` (SPEC-051).

## 11. A diagnostic names a type, never a value, says what happened, and one module writes them all

Every stderr line the library writes about itself goes through `_diag`, is throttled where it can
repeat, and names an exception by its type's stored name (`_diag.type_name`) — never `repr`, which
reprints a psycopg statement with its bound parameters (SPEC-029). What the line says happened — how many, after how
many attempts, on which path — is true, or the line is a defect.

*Observable:* `grep` of the library's stderr output for any caller value, header, token, URL or
statement finds nothing; every count a line carries reproduces from the ledger.
*Guarded:* `tests/test_diag.py` (a roster over every site) for the first half; the second is
asserted line by line in the tests of the site that writes it, and the throttle by
`tests/test_worker.py` and `tests/test_console_echo.py` (SPEC-055).
`tests/test_inbound_totality.py` holds `continue_trace`'s `"rejected"` to a written line on every
hostile probe (SPEC-067).

## 12. A forked child is repaired; the parent is untouched; the child releases only what it acquired

`_diag`'s exit fold window withdrawn first (SPEC-103), then the inherited record pinned, then
the package's global locks and events from one roster,
then one walk from the runtime's roots, inherited buffers next, registered handlers last; `before`
never runs for a C-level fork; a value the child inherits is stranded, not detached (SPEC-039,
SPEC-042, SPEC-079, SPEC-081). For the file sinks that value is no longer a buffer: their handle
is unbuffered, so there is nothing to strand, and what a child inherits is the parent's pending
tail, the rest of a line a write cut partway, which the child's hook drops unwritten because the
parent finishes it (SPEC-082).

A child keeps only the forking thread's marks (SPEC-116 FR-001): every other thread's mark names a
call whose thread is not in the child, so `_clear_after_fork` drops it, with every waiting stop's
queue, while a sink that forks from inside its own orphan delivery is still inside it in the
child, under the same thread ident, until the child's `finally` clears it.

*Observable:* a child forked mid-drain delivers its own events, never hangs on a parent's lock,
and closes no transport the parent opened.
*Recorded exceptions:* a forked child's `NATSSink` refuses every `emit` and `flush` and its
`close()` returns without touching anything, because the child acquired no thread, loop or
connection and `reacquire_after_fork` is not implemented (SPEC-061 FR-001; `architecture.md` §13,
*A forked child's `NATSSink` refuses every call; a child that needs NATS builds its own sink with `sink_factory=`*). The pid is compared before the sink's lock, since a lock a caller
held at fork time stays held in the child. A forked child's `SQLiteSink` refuses every `emit` and
its `close()` returns without touching the connection, for the same reason and with the pid read
before the lock, and a fork handler strands every live sink's inherited connection so the child
never finalizes it, because on macOS both using and freeing it fault inside `os_log`
(`architecture.md` §13, *On macOS a forked child dies of `SIGSEGV` if it finalizes an inherited, unclosed `sqlite3.Connection`*, whose last paragraph is the child's `SQLiteSink`). The walk replaces locks only on this package's
objects, so a sink of your own is repaired only if it subclasses `Sink` or a shipped sink. Since
SPEC-079 a package object behind a third-party holder, or two containers down, is reached from what
the walk's repair frontier forwards to its marking frontier and is repaired and re-acquired
**within that frontier's ceiling**; past a tripped ceiling it is not. Every live `SinkCounters` is
repaired from a registry the walk reads rather than searches, whatever holds it, so an engine
sink's counters no longer hang a child however they are held. A package object reachable only
through a bound method, a closure cell or a `functools.partial` is neither repaired nor marked
(`architecture.md` §13). A sink handed to the library — the configured sink, a value in a package
wrapper's child-sink slot, a live worker's sink — is recorded by position whatever it looks like,
so a `weakref.proxy`, `super(Sub, inst)` or `__getattr__` proxy there is never claimed by a child;
but a sink **behind a `weakref.proxy`** is not repaired, because its referent is reachable only by
calling into the proxy, so a lock it holds at the fork stays held in the child (`architecture.md`
§13). Past a tripped marking ceiling the child marks the sink-shaped objects on its inherited heap
instead, so a parent's sink it hands over again is still refused; where that scan raises or meets
a frozen heap, or the walk raises, the child refuses a sink it is handed with `sink=` that has no
record of its own and that the library did not build, while one the repair reached whose
`reacquire_after_fork` returned is reclaimed and closed (SPEC-081; `architecture.md` §13 lists what the bounded record leaves). A
sink's closed guard
(SPEC-076) is on the walk at `self._guard`, so its locks and its event are replaced, and its state
is adopted lazily by pid: the child counts no parent section inside, turns a `CLOSING` it
inherited back to `OPEN`, since no parent closer runs there, and keeps `CLOSED`. A child forked
during a sink change sends its spans and its orphan logs to different sinks, so its two events do
not land in one sink (`architecture.md` §13, *A child forked during a sink change can send its spans and its orphan logs to different sinks*; SPEC-121).
Three more children break the observable, each recorded in `architecture.md` §13: a child forked
while another parent thread is inside a sink's first stop-signal setter, or is writing to
`sys.stderr`, can hang on that thread's lock (*A child forked while another parent thread is inside a sink's first stop-signal setter can run that setter in its fork repair*; *A child forked while another parent thread is writing to `sys.stderr` hangs on its first diagnostic*), and a child forked from inside a
sink's `close()` during a `shutdown()` that found no worker has its span undelivered when its own
later `shutdown()` returns (*A fork from inside a sink's `close()` during a `shutdown()` that found no worker leaves the child unable to stop*) (SPEC-121).
*Guarded:* `tests/test_fork_lifecycle.py` (including an engine sink's counters, SPEC-072, and
the closed guard driven through `configure()`, SPEC-076), `tests/test_fork_roster.py`,
`tests/test_fork_one_walk.py`, `tests/test_fork_static_reads.py` and
`tests/test_fork_child_state.py` (SPEC-079),
`tests/test_sink_ownership.py`, `tests/test_ownership_record.py` and
`tests/test_fork_heap_marking.py` (SPEC-081),
`tests/test_fork_mid_hand.py` (a child forked inside a stop-signal setter: the seed re-initialises
every event the library made in place, marks the sink being offered handed and runs no sink code,
SPEC-083, SPEC-098), `tests/test_stable_stop_signal.py` (a child keeps its sinks' events and runs
no setter, including a member holding a released wrapper's event, SPEC-098),
`tests/test_sinks_nats_liveness.py` (the `NATSSink` child, under a real `os.fork`),
`tests/test_sinks_sqlite_fork.py` (the `SQLiteSink` child, under a real `os.fork` and through a
child's interpreter exit),
`tests/test_sinks_rabbitmq_fork.py` (the `RabbitMQSink` child, under a real `os.fork`: its
`close()`, also while a parent thread holds the guard, and the reset after a failed publish close
nothing on a connection the child did not open, a borrowed child opens no channel after a failed
publish and refuses the rest, counted, and a child that reconnected or built its own sink closes
what it opened, SPEC-118) and `tests/integration/test_rabbitmq.py`'s two forked-child tests
(against a real broker, the parent's next `emit` delivers after a child's `close()`, and the
caller's own channel and the sink survive a borrowed child's failed publish, SPEC-118),
`tests/test_file_sink_fork.py` (a file sink's child writes none of its parent's pending tail,
under a real `os.fork`, SPEC-082),
`tests/test_invariants_model.py` (a child forked at a step boundary of the sequential driver,
from each lifecycle state, SPEC-077),
`tests/test_model_cells.py` (a child forked from inside a sink's setter, `emit` or `close`, on
both paths and during a sink change: it closes nothing it inherited, its two events land in one
sink or move a counter, and it ends `CLOSED`, except in the cell held as the departure
`fork-mid-swap`, whose record is `architecture.md` §13, *A child forked during a sink change can send its spans and its orphan logs to different sinks*, SPEC-085,
SPEC-121).

## 13. A bad argument is refused where it is written, never later on the drain thread

A constructor, `configure()` or `@trace` that is handed an argument no backend can use raises at
that call — `TypeError` or `ValueError`, with the argument named — rather than accepting it and
failing on every `emit` for the life of the process, or silently delivering nothing (SPEC-043 at
run time; SPEC-051 for the static half, where a mistyped forwarded keyword is a `mypy` error;
SPEC-049 extended the run-time rule to timeouts, chunk sizes, the rotation interval, headers, URLs,
the Sentry DSN and an argument the selected backend cannot consume, and floored what still works;
SPEC-066 refused a non-`int` at every `int` floor and range check in a sink constructor and the
worker, and a `max_retry_after` that is not an `int` or `float`, judged before any client is
built, and gave `flush()` and `shutdown()` a verdict for their `timeout` — `inf` waits unbounded,
a NaN or non-number is refused at the call; SPEC-100 refused, on `SQSSink` and `SNSSink`, a `fifo`
that is not a `bool` or `None` with `TypeError`, and with `ValueError` `fifo=True` on a queue URL
or topic ARN not ending in `.fifo` and a `message_group_id` or `message_deduplication_id` on a sink
that is not FIFO, each before any client is built, through one judgement both sinks call,
`sinks/_fifo.judge`, which also refuses a queue URL or topic ARN that is not a `str` with a
`TypeError` naming it; SPEC-112 refused a `sink=` that is, or holds, a sink this process's
ownership record marks released, with a `ValueError`; SPEC-118 bounded every timeout at
`threading.TIMEOUT_MAX`, refusing a value above it through `require_timeout` on every caller and
flooring it through `usable_timeout`, as `inf` is on each side, and judged `NATSSink`'s
`connect_timeout`, `reconnect_time_wait` and `drain_timeout` where they are written, refusing a
`connect_timeout` of `0`, a negative or `nan` and a non-number for any of the three, and flooring
the rest that cannot bound anything).

*Observable:* no argument a constructor accepted later raises from `emit` or makes `emit` return
having delivered nothing; no argument is silently ignored because another was given.
*Recorded exceptions:* a required argument that a constructor documents as ignored beside an
injected connection is accepted, because refusing it would break every such caller —
`SQLiteSink.database`, the one such argument, pinned by name in
`tests/test_injected_client_roster.py` (SPEC-071 FR-003). A `sink_factory` is called lazily, on
the first emit in each process (Andrew's decision of 2026-11-04, SPEC-079 FR-006), so one that
raises or returns no sink is accepted by `configure()`, and each emit until it builds fails,
counted and announced, and the next retries. A `sink=` that `configure()` cannot prove unpatchable
is accepted (SPEC-079 FR-005): only exactly one of a closed list of builtin types is refused, and,
since SPEC-112, a sink graph holding a sink this process has closed or is closing, reached through
any object beneath the sink by the read the library makes of what a sink holds (`_walk_beneath`). A
sink released outside the record (closed by the caller, by a caller's wrapper's own `close()`, or
by a forked child's parent) is accepted, and every event it refuses is counted and announced
(`architecture.md` §12). A user class that never gains an `emit` loses its batches counted and
announced. A sink graph that
loops back through a package wrapper is refused where it is formed, but four loops the static walk
cannot see are accepted and recurse (`architecture.md` §13, the sink-loop item).
`GooglePubSubSink`'s `max_pending` is accepted, validated and floored and, since SPEC-094, bounds
nothing, because each round gives every future its verdict and none awaits one between emits; it is
frozen 1.x surface, so it is kept rather than refused, and its docstring says it has no effect.
`fifo=False` on a queue URL or topic ARN ending in `.fifo` is accepted on `SQSSink` and `SNSSink`,
because AWS requires every FIFO name to end so but does not say a standard name cannot; on a real
FIFO destination its every send fails, counted and announced (SPEC-016 FR-006, SPEC-100 FR-001).
An injected `client=` whose JetStream `publish` refuses the `headers=` argument is accepted by
`NATSSink`, and since SPEC-114 every keyed publish through it raises `TypeError` at the call that
builds the publish, before anything reaches the driver: each is a raised publish, counted in
`failed` and named on a `NATSSink publish, TypeError` line, so nothing is silent, but the client
delivers no keyed event until it accepts the argument. Every nats-py client does. It is a 1.x
change accepted by ruling Q9, and an exception here because the refusal surfaces on the drain
thread rather than at the constructor that accepted the client (SPEC-114 FR-001).
*Guarded:* `tests/test_sentry_backend.py`, `tests/test_sinks_nats.py`, the per-sink construction
tests; `tests/test_config.py` for the stamps and, since SPEC-065, the four payload ceilings (a
non-`int` refused, an `int` subclass stored exact); `tests/test_decorator_sync.py` for what
`@trace` refuses (SPEC-055), and for a value lying about its type being refused where it is
written or traced, never absorbed on every call (SPEC-080); the wider population is SPEC-049's —
`tests/test_socket_transport.py`,
the per-sink refusal tests it added, and the floor-side pins in `tests/test_sink_retry.py`, which
also holds SPEC-065's spoofed-subclass pins for the three validators, and
`tests/test_sinks_pubsub.py` — whose spec Overview was the
measured list of what still constructs and should not; `tests/test_numeric_doors.py` for the
`int` doors and the `flush()`/`shutdown()` `timeout`, and `tests/test_numeric_door_roster.py`,
which derives the `int` doors from the AST and fails naming one left unjudged (SPEC-066);
`tests/test_config.py` and `tests/test_sink_factory.py` for `sink=` and `sink_factory=` (SPEC-079);
`tests/test_sink_loops.py` for a sink graph that contains itself (the sink-loop fix);
`tests/test_type_doors.py` for a value lying about its type at every argument door, the HTTP
sinks' `auth` and the seven callable arguments, and `tests/test_type_door_roster.py`, which derives
the doors from the AST and fails naming one that asks the value rather than its type;
`tests/test_socket_ack_check.py` and `tests/test_rabbitmq_confirm.py` for `ack_wait` and `confirm`
refused when not a `bool`, and `ack_wait` for UDP or beside `url=` (SPEC-093);
`tests/test_sinks_sns_fifo.py` and `tests/test_sinks_sqs_fifo.py` for `fifo=True` without the
`.fifo` suffix refused and `fifo=False` on a `.fifo` name accepted, the first file and
`tests/test_sinks_sqs_id_failures.py` for an id argument on a standard destination refused, and
`tests/test_type_doors.py` for a `fifo` that is not a `bool`, each on both FIFO sinks (SPEC-100);
`tests/test_sink_retry.py` for the `threading.TIMEOUT_MAX` bound, its census deriving every
`require_timeout` caller from the AST and refusing each above the bound, `tests/test_sinks_nats.py`
for `NATSSink`'s three float doors, `tests/test_sinks_nats_liveness.py` for its waits at the bound
and `tests/test_sinks_pubsub.py` for a close past it (SPEC-118);
`tests/test_sinks_args.py` for the build options refused beside an injected client, and
`tests/test_injected_client_roster.py`, which derives each constructor's build options and fails
naming one ignored beside it; `tests/test_extras_sites.py` for a missing extra refused at the
constructor that needs it, and `tests/test_extras_roster.py`, which fails naming an extra imported
other than through `import_extra` (SPEC-071); `tests/test_sinks_http_auth.py` for `auth` refused
beside an `Authorization` header in any case, a one-shot `auth` copied once and sent on every
request, a pair that is not two `str` refused, an empty or blank token or empty pair refused
after the conflict while a pair with one empty half is sent, and its scan failing naming any
`extra_headers=` key in `src/` that folds to `Authorization`; `tests/test_sinks_http_header_names.py`
for a header name holding whitespace, `tests/test_sinks_http_header_merge.py` for a non-mapping
`headers=` refused, a platform sink's non-`dict` one sent, `gzip=True` refused beside a
`Content-Encoding` in any case naming another coding and `gzip=False` beside one naming any coding
but `identity`, each value read by the bytes it sends, across every class forwarding `gzip`, and
compression fixed at construction when `gzip` is changed afterwards;
`tests/test_sinks_http_body_hook.py` for that `gzip=False` refusal held to the library's own
`_body`, a subclass encoding its own body sending the bytes it sent, and `gzip` read once;
`tests/test_sinks_http_credentials.py` for an empty or blank platform credential argument refused,
over a derived roster;
`tests/test_sinks_http_header_values.py` for a header value that is not a `str` copied once at
construction, sending the bytes it sent before and running none of the caller's code on any
`emit`, across every class taking `headers`; and
`tests/test_sinks_http_header_collisions.py` for a caller header naming a platform sink's own
credential header or two names folding to one, with an AST scan naming any subscript write or
`.update`/`.setdefault` on a `headers` attribute and any `"headers"` key write, and
`tests/test_sinks_http_header_roster.py`, which builds every HTTP sink with default options,
replays each header its first emit sends as a caller header and fails naming one not refused (the
HTTP auth fix and the 1.2.0 follow-up fix, no spec).
