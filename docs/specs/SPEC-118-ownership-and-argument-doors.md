---
type: Spec
id: SPEC-118
title: "Ownership and Argument Doors"
description: "Closes four open items in architecture.md §12 for callers who hand a sink their own client or a timeout: AzureEventHubsSink and NATSSink leave an injected client open, as every other sink does, and a roster derived from the constructors holds every sink to that; a forked child's RabbitMQSink.close() touches nothing; NATSSink judges its three float timeouts where they are written; and a timeout above threading.TIMEOUT_MAX is refused or floored instead of failing every emit."
spec_status: Completed
depends_on: [SPEC-049, SPEC-061, SPEC-066, SPEC-071, SPEC-107, SPEC-112, SPEC-114]
arc: section-12-triage
arc_order: 7
---

## Overview

A caller who hands a sink their own client expects to get it back open. The README's *Ownership*
sentence says a sink's own `close()` leaves an injected resource for the caller to manage, with two
named exceptions: `AzureEventHubsSink` closes a `producer=` it was handed, and `NATSSink` closes a
`client=` it was handed. Because of those exceptions, an application that goes on using such a
client after `shutdown()` finds it closed. With a
real NATS client the caller connected on its own loop, the close also lost an event the sink had
accepted: it was still in the client's buffer when the sink closed the client, and nothing counted
it. Andrew ruled on 2026-11-30 (ruling Q10) that both sinks leave an injected client open, as
`RabbitMQSink` has since 1.3.0, so that one ownership rule covers every sink. "Every sink" has never
been checked against the code, so this spec also builds a roster, derived from the constructors,
that holds each sink to the rule.

Three narrower defects sit beside it. On Linux, a forked child that calls `close()` on a
`RabbitMQSink` it inherited closes the channel the parent is still publishing on, and so does a
child whose publish raises, since that runs the same release. After that, the
parent's next publish on a borrowed connection is lost silently, and with an owned connection the
parent's next `emit` hangs. `NATSSink` passes `connect_timeout`, `reconnect_time_wait` and
`drain_timeout` to the driver without checking them. A `0`, a negative or a `nan` connect timeout
never connects, and on macOS a `nan` kills the sink's event loop thread so that the constructor
never returns. Finally, a timeout above what Python's waits accept is accepted when the sink is
built and then fails later: `HTTPSink(timeout=1e10)` fails every `emit`, and
`NATSSink(publish_timeout=1e10)` fails every `emit` and every `flush`.

These are Spec F of the triage page `docs/audits/2026-11-30-section-12-triage.md` (§2, ruling Q10;
§3, row F). Each FR builds the item's closer and rewrites every site it reaches. The items, by their
bold headlines in §12 *Open* (the `#` is the triage page's label, not a §12 number):

1. *`AzureEventHubsSink` and `NATSSink` each close a client the caller passed in, against the
   README's Ownership sentence* (#72, ruling Q10): FR-001 and FR-002.
2. *`RabbitMQSink.close()` in a forked child closes the channel and the owned connection it
   inherited* (#73): FR-003.
3. *`NATSSink`'s float timeouts are forwarded to the driver unchecked* (#15): FR-004.
4. *A `float` timeout too large for a socket constructs and fails every `emit`* (#16): FR-005 and
   FR-006.

Every *today* figure below was measured at `a92095fc`. The commands and raw output are in the
measurements file named under *Revision history*, labelled M1 to M6.

## Scope

### In Scope

- FR-001: `AzureEventHubsSink` and `NATSSink` leave an injected client open. They still stop their
  own loop and thread, close what they opened themselves, and refuse after `close()` (Q10).
- FR-002: a roster derived from every sink constructor classifies each argument that hands the sink
  an object, and asserts what the ownership rule says of the sink's own `close()` against every
  injected resource. It fails closed on an argument it cannot classify.
- FR-003: in a forked child, `RabbitMQSink.close()` returns having touched nothing, and the reset
  after a failed publish drops the child's references without closing anything it inherited.
- FR-004: `NATSSink` judges `connect_timeout`, `reconnect_time_wait` and `drain_timeout` before
  anything is built. A value that cannot work is refused, and one that works is floored to a value
  that delivers.
- FR-005: `_retry.require_timeout` refuses a value above `threading.TIMEOUT_MAX`, with a settled
  message, at every one of its six call sites, which judge eight arguments.
- FR-006: `_retry.usable_timeout` floors a value above `threading.TIMEOUT_MAX` to the caller's
  default, and `NATSSink`'s own waits on its loop never exceed that bound.
- Every site listed under *Sites each item reaches* is rewritten or re-pointed in the FR that
  changes it. Each decision rewrite carries a dated History entry. At completion the four items move
  under §12's `### Resolved`, and two new §12 items are filed (Phase 6).

### Out of Scope

- **What the exit's closes do with a shipped sink that holds an injected client.** SPEC-112 treats
  such a sink as the caller's own (`_fork._holds_an_injected_client`, read by
  `_lifecycle._the_packages_own`), because its `close()` called into the caller's object. After
  FR-001, `AzureEventHubsSink` and `NATSSink` no longer do. The classification stays as it is,
  because changing it is a change to the exit in `_lifecycle.py`, which two other specs of this arc
  are changing in parallel. The `_lifecycle.py` docstring that gives the old reason (`:5250-5251`)
  is left too. Phase 6 files both as one new §12 item. The `_owns_producer` and `_owns_client`
  flags stay, and `_fork` keeps reading them.
- **A caller's direct `close()` in a forked child on the other guarded sinks.** `ClickHouseSink`,
  the socket sinks (through `SocketTransport`), the file sinks, `AzureEventHubsSink`, `KafkaSink`,
  `MongoDBSink`, `PostgresSink` and the Redis pair compare no pid in `close()`. Whether a child's
  close of any of them releases a transport the parent still uses was not measured. Phase 6 files
  this as one new §12 item. This spec changes `RabbitMQSink` alone, as #73's closer asks.
- **A forked child's ordinary publishing on an inherited `RabbitMQSink`.** Until its first failed
  publish, a child still publishes over the parent's channel and connection, as today. FR-003
  changes only what the child closes: nothing, at `close()` or at the reset after a failed publish.
  The README's *Forking* paragraph already tells callers to build such a sink with
  `sink_factory=`.
- **A non-number `publish_timeout`, `flush_timeout` or `overflow_timeout`.** These still raise
  `usable_timeout`'s unnamed comparison `TypeError`, which the sink-delivery decision on bad
  arguments records as the floor side's settled behaviour.
- **A positive timeout too short to work.** `NATSSink(connect_timeout=1e-9)` never connects
  (measured: `NoServersError` after 4.27 s). It is a value of the declared kind, and no rule here
  judges how short is too short.
- **`MongoDBSink`'s driver ceiling.** pymongo refuses `socketTimeoutMS` and
  `serverSelectionTimeoutMS` of one billion milliseconds or more at construction, naming its own
  option (M3). After FR-005, a value between 1,000,000 s and `threading.TIMEOUT_MAX` still meets that
  refusal, unchanged.
- **The public waits.** `flush(timeout=)` and `shutdown(timeout=)` go through `_retry.wait_budget`,
  where a value above `threading.TIMEOUT_MAX` already means an unbounded wait (SPEC-066, settled).
- **`HTTPSink.max_retry_after`.** It is judged for type only (`exact_seconds`), and
  `clamp_server_delay` caps its value at `MAX_WAIT`, so a huge value cannot overflow a wait.
- **The JetStream publish over a client connected on another loop.** It takes 5.00 s per `emit`
  both before and after FR-001 (M5). ~~That is~~ The build measured more (D8): the `emit` raises
  after its ack wait, counted, rather than returning, and a JetStream request the caller makes over
  that client after the sink's `close()` times out, because the client's response inbox was set up
  on the sink's loop, which is now closed. Both are the M10 constraint in §13, which this spec does
  not change.
- **An Event Hubs emulator.** `tests/integration/docker-compose.yml` has none, so FR-001 is held for
  `AzureEventHubsSink` by unit tests and the FR-002 roster only.
- **The release's version number.** It is Andrew's call when the release is tagged.

---

## Functional Requirements

### FR-001: `AzureEventHubsSink` and `NATSSink` leave an injected client open

#### Description:

Ruling Q10. `AzureEventHubsSink._release` (`sinks/eventhubs.py:435-450`) calls
`self.producer.close()` without checking who built the producer. The constructor sets
`self._owns_producer` (`:92`), but no line of the sink reads it. Its one reader is
`_fork._OWNERSHIP_FLAGS` (`_fork.py:375`), which the exit has used since SPEC-112. After this FR,
`_release` closes the producer only when `_owns_producer` is true.

`NATSSink._close_on_loop` (`sinks/nats.py:1962-2022`) reads the client's `close` attribute and runs
it as a task, whoever built the client. After this FR, step two, `client.close()` under what is
left of the deadline, runs only when `_owns_client` is true. Everything else that `close()` does on
an injected client is unchanged:

- step one, the closing round trip, is still skipped, as it always was for an injected client (M10);
- step three still cancels and settles every task the sink left on its own loop, so an abandoned
  publish task or an orphaned probe is still settled;
- the loop is still stopped, the thread joined, and the sink marked closed.

The sink therefore makes no call on an injected client during `close()`: no `close`, no `flush` and
no `drain`.

Measured (M5): a real client that the caller connected on its own loop, injected, then `emit` and
`close()`. Today the client is closed, and the core event, still in the client's buffer, never
reaches a subscriber, with `losses()` at zero. With this FR's change applied, the client stays
connected, and the caller's own later publish and flush deliver both events. JetStream behaves the
same, except that its first event landed before the close.

The closed state does not change. A closed sink still refuses every later round, as the
sink-delivery decision *A sink that released its transport refuses; one that released nothing keeps
accepting* requires: the refusal follows whether the sink is released, never who owns the client.

#### Acceptance Criteria:

- [ ] `AzureEventHubsSink(producer=p).close()` makes no call on `p`. A sink that built its own
      producer still closes it once (invariants 6 and 10).
- [ ] `NATSSink("s", client=c).close()`, after one `emit`, makes no call on `c`'s `close`, `flush`
      or `drain`. The sink's loop is closed and its thread has ended afterwards, and the same holds
      when the close follows an abandoned publish (invariants 5 and 6).
- [ ] A `NATSSink` that connected its own client still runs the round trip and `client.close()`
      under one deadline, unchanged. `tests/test_sinks_nats_liveness.py`'s close tests for an owned
      client pass unchanged (invariant 3).
- [ ] After `close()`, either sink built over an injected client refuses `emit` and `deliver`
      exactly as it does today (invariant 6).
- [ ] With a real nats-py client connected on a loop of the caller's own, a core event emitted
      before `close()` reaches a subscriber once the caller flushes its client afterwards, and the
      client reports itself connected (invariant 2).
- [ ] The sites listed under *Sites of FR-001* say what this FR built. The README's *Ownership*
      sentence has no exception for these two sinks, and the release notes name the change as a 1.x
      behaviour change under Q10: a caller who relied on the close now closes the client itself
      (invariant 10).

### FR-002: A roster derived from the constructors holds every sink to the ownership rule

#### Description:

#72's closer asks for this roster, and SPEC-107 deliberately did not build it. It lives in a new
test module, `tests/test_injected_ownership_roster.py`. It imports `_SINKS` from
`tests/test_injected_client_roster.py`, so both rosters scan the same tree, ~~and reuses nothing else
from it~~ and `EXPECTED_CLASSES`, only to compare its own rows against (correction D1, below). It
reuses no logic from it. In particular it does not reuse `_params`, which keeps no annotation and never reads a
`*args` or `**kwargs` parameter. The roster reads every parameter itself, with its annotation,
from `posonlyargs`, `args`, `kwonlyargs`, `vararg` and `kwarg`, so `MultiSink(*sinks)` and
`LogstashSink(**http_kwargs)` become candidates.

**Population, derived.** The classes are every public class in `src/log_foundry/sinks/*.py` that
defines or inherits `emit`. Inheritance is resolved across every module in `sinks/`, not only
same-module bases: a base named in a class statement is looked up among the classes of all the
modules the roster parses, through the name the module imports it under (`StderrSink(StdoutSink)`,
`OpenSearchSink(ElasticsearchSink)`, the platform sinks on `HTTPSink`). Membership therefore does
not depend on which file a base sits in, which is the register's rule that a roster is scoped on
defines-or-inherits (SPEC-038). A class's parameters are read from the `__init__` it defines or,
when it defines none, from the nearest base's within `sinks/`, so each class is checked against the
constructor it actually has. Each parameter whose annotation is not a plain value is a candidate. A
plain-value annotation uses only `str`, `int`, `float`, `bool`, `bytes`, `None`, `dict`, `list`,
`tuple`, `Mapping`, `Sequence`, `Literal` and `...`, with their subscripts and unions. Anything
else is a candidate: `Any`, `object`, `TextIO`, `logging.Logger`, `sqlite3.Connection`, any
`Callable`, `Sink`, a type alias, or `Unpack[...]`. `object` is deliberately outside the plain set,
even inside a subscript, so that a bare `object` annotation stays a candidate. The one parameter
this makes a candidate today, `KafkaSink.producer_config: dict[str, object] | None`, has its own
`VALUE` row below.

Each candidate is classified by its parameter name in one table, and every class in that table is
decided here:

| Class | Names | What the roster asserts |
|---|---|---|
| `RESOURCE`, an object whose lifetime the caller manages | `client`, `producer`, `connection`, `stream`, `logger` | the behavioural check below |
| `CALLABLE`, a function the sink calls, with no lifetime to end | `opener`, `fn`, `on_close`, `predicate`, `message_group_id`, `message_deduplication_id` | nothing about `close()`; listed so that a new callable is classified rather than missed |
| `CHILD_SINK`, a sink the wrapper holds | `inner`, `sinks` | nothing; the pipeline decision *A swap keeps the sinks the graph it installs holds* governs a wrapper's forwarded close of its inner sink, which is a different rule from this one |
| `FORWARDED`, keyword arguments for `HTTPSink` | `http_kwargs` | nothing for the forwarding class; `HTTPSink`'s own `opener` row covers it |
| `VALUE`, a plain value behind an alias, or a mapping of driver settings | `backend`, `producer_config` | nothing |

`opener=` is `CALLABLE`, not `RESOURCE`. The HTTP sinks call it once per request, and `urllib`
builds a new connection for each request, so the sink holds no connection between calls that could
be left open. `on_close` is `CallbackSink`'s documented close hook, and calling it is the hook's
purpose.

**Behavioural check, for each `RESOURCE` row.** The roster builds the sink over a recording double
for that argument, makes one `emit` of one event, then calls the sink's own `close()` directly. It
asserts three things:

- (a) no close-like call (`close`, `aclose`, `stop`, `disconnect`, `shutdown`, `terminate`,
  `drain`, `release`, `dispose`, `__exit__`, `__aexit__`) is made on the injected object, or on an
  object the caller's object already held before the sink got it;
- (b) every method called on those objects during `close()` is in the row's allowed set;
- (c) the double is still usable afterwards.

Today's allowed sets, read from each sink's `close` and release bodies:

| Sinks | Allowed during `close()` |
|---|---|
| `KafkaSink` | `flush` |
| `StdoutSink`, `StderrSink` | `flush` |
| `SentrySink` | `flush` |
| `PostgresSink`, `SQLiteSink` | `commit` |
| every other `RESOURCE` row, `LoggingSink` included (its `close()` does nothing) | none |

The README's *Ownership* sentence is written from this table. An object the sink opened from the
injected one is the sink's own, and closing it is allowed: a pika channel from
`connection.channel()`, a psycopg cursor, a Redis pipeline, an Event Hubs batch. An object the
caller's object already held, such as a logger's handler, is the caller's, and a close-like call
on it fails the row as one on the injected object would.

**What each recording double must model**, so that the roster sees what the real driver would:

- Whether each method is a coroutine. nats-py's `close`, `flush`, `publish` and `drain` are
  `async def`. With a synchronous double, `_close_on_loop` would raise while scheduling the call
  and fail the row for the wrong reason.
- The return values the sink reads during `close()`. Kafka's `flush(timeout)` returns the count
  still queued, `0` when the queue has drained, and SQL `commit()` returns `None`.
- The liveness the sink checks before it acts: nats-py's `is_connected` and pika's `is_open` read
  true, so the sink takes the path it takes with a live client.
- Which derived objects belong to whom. An object the sink opened (`channel()`, `cursor()`,
  `pipeline()`, `create_batch()`) is a separate double whose close is not the injected object's
  close, as in pika, psycopg, redis-py and azure-eventhub. An object the caller's object already
  held, such as a logger's handlers, records under the injected object's row.
- That a close ends the object for everyone holding it. After a close-like call, the double raises
  on its next use, as the real client raises its closed error, so (c) sees what the caller would.

The doubles of `tests/sink_rigs.py` are reused where a rig exists, wrapped to record every method
call by name. ~~`NATSSink`, `SentrySink` and `LoggingSink` get new doubles that model the points
above.~~ `NATSSink`, `SentrySink` and `LoggingSink` reuse the existing conformance doubles of
`tests/conformance_doubles.py`, `NATSClient`, `SentrySDK` and `Handler`, wrapped the same way; they
already model the points above (D2).

**Fails closed.** The roster fails, naming `<file>:<Class>.<param>`, on:

- a candidate with no row in the classification table;
- a table name that matches no candidate;
- a `RESOURCE` row the roster's builder table cannot build;
- a builder for a row that does not exist.

It also asserts that its `client`, `producer` and `connection` rows equal
`tests/test_injected_client_roster.py`'s `EXPECTED_CLASSES`, so the two rosters cannot drift
apart, and that its derived `RESOURCE` rows equal `EXPECTED_RESOURCE_ROWS`, a set of 19
`<file>:<Class>.<param>` rows the module declares itself, so the population cannot shrink silently
(D1).

#### Acceptance Criteria:

- [ ] On today's tree with FR-001 built, the roster passes for every `RESOURCE` row, ~~and its
      derived classes equal the `EXPECTED_CLASSES` it declares~~ its derived `RESOURCE` rows equal
      the `EXPECTED_RESOURCE_ROWS` it declares, and the classes of its `client`, `producer` and
      `connection` rows equal the client roster's imported `EXPECTED_CLASSES` (D1) (invariant 6).
- [ ] With `AzureEventHubsSink._release` restored to an unconditional `self.producer.close()`,
      the roster fails naming `eventhubs.py:AzureEventHubsSink.producer` and the call `close`. The
      same holds for `NATSSink`'s step two restored, naming `nats.py:NATSSink.client` (invariant 6).
- [ ] A fixture corpus of synthetic sink sources asserts each failure by its reason: an
      unclassified candidate (`session: Any`), a stale table name, a `RESOURCE` row with no
      builder, a close-like call under a new name (`dispose`), and a call outside the allowed set.
      It also asserts that a correctly classified source produces no failure (invariant 6).
- [ ] The corpus includes a sink whose `close()` closes a channel it opened from an injected
      connection, and the roster stays silent on it (invariant 6).
- [ ] The corpus includes a sink class in one module whose `emit` and `__init__` are inherited from
      a base in another module, and a constructor taking `*sinks: Sink` and `**kw: Unpack[...]`.
      Each becomes a population member or a candidate as described, and leaving either out of the
      classification table fails naming it (invariant 6).
- [ ] The sites listed under *Sites of FR-002* say what this FR built. The RabbitMQ ownership
      decision's rejected bullet, *A roster over every sink that takes an injected client*, is
      struck and points to the new decision (invariant 6).

### FR-003: `RabbitMQSink` in a forked child closes nothing it inherited

#### Description:

`RabbitMQSink.close()` (`sinks/rabbitmq.py:448-467`) hands `_release` to the closed guard. In a
forked child, the guard adopts the inherited state and runs the release, `_reset`, which closes the
channel and, when the sink opened it, the connection. These are the parent's channel and
connection.

Measured (M4) on Linux with pika 1.4.4 against a real broker:

- On a borrowed connection with `confirm` off, after the child's `close()` the parent's next `emit`
  returned normally with `losses()` at zero, and the event never reached the queue. The broker had
  also closed the caller's connection.
- With `confirm` on, the parent's next event was counted as `failed` with a "no confirm before the
  connection was lost" line.
- With an owned connection, the parent's next `emit` was still blocked when the 70 s bound killed
  it.
- On macOS, the same runs showed the child releasing its references while the parent kept
  delivering. Why the broker never saw the child's frames there was not established.

**The twin path.** `_reset` also runs in a child that never calls `close()`: after a failed
`_active_channel()` (`:533-535`), after a `basic_publish` that raises anything but a broker refusal
(`:552-554`), and after a failed confirm probe (`:672-674`). ~~The class docstring says so
(`:361`).~~ `_round`'s docstring says so (`:361`; D9).
Each of those closes the same inherited channel, and owned connection, over the parent's socket.
This was read from the code, not run; it is the release M4 measured, reached by another caller.

After this FR (as corrected by D6, the coordinator's ruling in the plan review of 2026-12-01: **a
process sends close frames only on a connection it opened itself**):

- ~~The constructor records `self._pid = os.getpid()` as its first statement.~~ The constructor
  records `self._conn_pid = os.getpid()` as its first statement, and `_active_channel` records it
  again whenever `_connect()` opens a connection, so `_conn_pid` is always the process that opened
  the connection the sink holds. A borrowed connection is never replaced, so for a borrowed sink it
  stays the constructing process.
- `close()` returns at once when ~~`os.getpid() != self._pid`~~ `os.getpid() != self._conn_pid`.
  The comparison runs before the guard, as `NATSSink.close` and `SQLiteSink.close` do it, because a
  lock that a parent thread held at the fork may still be held in the child. In the child the close
  touches neither the guard, the channel nor the connection, owned or borrowed, and a second
  `close()` there does the same. It does mark the sink closed in that process (D14, the execution
  frame's review): `self._closed_in = os.getpid()`, set before the early return and read with no
  lock, so every later round in that child, through `emit` or `deliver`, is refused with a final
  refusal, "RabbitMQSink published none of N message(s): a forked child closed it", counting
  nothing, before any `channel()` or `basic_publish`, as SPEC-076 FR-002 requires of every round
  after a close, and `_closed` reads true there. The reason differs from 1.x's "the sink is
  closed" because SPEC-076's roster (`tests/test_sink_concurrency.py`) holds that message to the
  guard's refused branch alone and refuses a second copy before the guard; the child's check
  must run before the guard, as `SQLiteSink`'s forked-child refusal does, and carries its own
  reason as that one does.
- **A forked child opens a channel only on a connection it opened** (Andrew's ruling of
  2026-12-01, after the second diff review; D12). When `_active_channel` needs a channel in a
  process other than `_conn_pid`, an owned sink first drops the inherited connection through
  `_reset`, which closes nothing there, and reconnects with one of its own. A borrowed sink opens
  nothing: it raises a final refusal (`_refusal.final_refusal`, the private `_INHERITED` reason),
  which `_publish` turns into a `REJECTED` message, counted in `failed`, announced with the sink's
  usual `lost 1 message(s); RabbitMQSink, …` line and never resent. Until its first failed publish
  a borrowed child keeps publishing on the channel it inherited. A borrowed child that inherited no
  channel, its parent never having published, refuses from its first publish, for the same
  reason: its first `channel()` would take number 1, the one the parent's own first publish opens
  (D13, the build's reading of the ruling, which names only the post-failure case).
- `_reset` compares the pid too. ~~In a child it closes nothing it inherited~~ It closes the channel,
  and an owned connection, only when `os.getpid() == self._conn_pid`. Anywhere else it drops the
  channel reference, and, when the sink opened the connection, the connection reference, without
  calling `_safe_close` on either. A borrowed connection's reference is kept, as the RabbitMQ
  ownership decision requires in every process. The store of `None` over `self._connection` stays
  inside the body of the `if self._owns_connection` test, so `connection_release_sites` in
  `tests/test_sinks_rabbitmq.py:325` still holds the module, and `_reset` stays the one place the
  ownership test is written.

So a child's next publish after a failed one goes as follows. An owned sink finds no connection
and `_active_channel` connects one of the child's own (`:697-698`), and records the child's pid, so
from then on that child closes and resets what it opened normally, through the guard, as the parent
does. ~~A borrowed sink opens a new channel on the borrowed connection, over the parent's socket, as
it does today, and since the borrowed connection keeps the parent's pid, the child never closes
that channel either, including when its `confirm_delivery` raises: `_active_channel`'s close of such
a channel compares the pid too (diff review frame 1).~~ **Superseded by Andrew's ruling of
2026-12-01 (D12):** a borrowed sink opens nothing and refuses that publish and every later one,
counted and not retried. Measured by the second diff review on Linux with pika 1.4.4 against a real
broker: each process's copy of the connection numbers its channels on its own, so the child's new
channel took number 2 over the parent's socket, the caller's own next `channel()` opened 2 again,
and the broker closed the caller's connection with `504 CHANNEL_ERROR - second 'channel.open'
seen`, losing the caller's publish and the sink's next event. Since a channel is now opened only on
the process's own connection, `_active_channel`'s close of a channel whose `confirm_delivery`
raised is always that process's to send, and its pid test is gone. Until its first failed publish
a child publishes over the inherited channel, unchanged (*Out of Scope*).

In the parent nothing changes: `close()` closes the channel, and the connection only when the sink
opened it, and a failed publish resets as before. A `RabbitMQSink` built in the child, by a
`sink_factory=` for example, records the child's pid and closes and resets normally there.

#### Acceptance Criteria:

- [ ] Under a real `os.fork`, a child's `close()` on an inherited sink, called twice, returns
      `None` and makes no call on the channel or the connection, in both ownership modes. The child
      reports through `os.write` on a pipe and exits with `os._exit`, under a bound the parent
      enforces (invariant 12). A later `emit` in that child raises a final refusal naming the
      child's close, with no `channel()` and no `basic_publish` under the child's pid (D14,
      invariant 12).
- [ ] The same holds when a parent thread was inside a guarded round, holding the guard's lock,
      at the moment of the fork: the child's `close()` returns within 1 s. The sink in this test is
      not handed to `configure()`, since the fork walk replaces a configured sink's guard locks and
      the held lock would then not be held in the child (invariant 12).
- [ ] Under a real `os.fork`, a child's `emit` whose `basic_publish` raises a retryable error makes
      no `close` call on the inherited channel or connection, in both ownership modes. The child's
      next `emit` opens a new connection when owned and ~~calls `channel()` on the borrowed
      connection when borrowed~~ is refused, counted in `failed` with the sink's loss line and
      not retried, with no `channel()` call, when borrowed (D12), and the parent's doubles record
      no ~~call~~ `close` made in the child (D5). An owned child that reconnected and then fails
      and closes again closes the connection and channel it opened, and nothing it inherited; a
      borrowed child's `close()` closes nothing (D6) (invariant 12).
- [ ] Under a real `os.fork`, with doubles that number channels per process and close a
      connection for both processes on a second `channel.open` of one number, as the real broker
      does: after a borrowed child's failed publish, the caller's own `channel()` in the parent
      opens, the connection stays open, and the sink's next `emit` delivers; and a borrowed child
      with no failed publish keeps delivering on the inherited channel. The same caller case runs
      against a real broker in `tests/integration/test_rabbitmq.py` and reddens on Linux (D12,
      invariant 12).
- [ ] After the child exits, the parent's `emit` delivers, and the parent's `close()` closes the
      channel, and the connection only when owned, each once (invariants 5 and 12).
- [ ] A sink constructed in the child closes its own channel and owned connection there, and a
      failed publish there resets them as in the parent (invariant 5).
- [ ] `connection_release_sites` reports no release site outside an ownership test, unchanged
      (invariant 5).
- [ ] The sites listed under *Sites of FR-003* say what this FR built. Invariant 12's *Guarded*
      list names the new tests (invariant 12).

### FR-004: `NATSSink` judges its three float timeouts before anything is built

#### Description:

`connect_timeout`, `reconnect_time_wait` and `drain_timeout` reach `nats.connect` exactly as given
whenever they are not `None` (`sinks/nats.py:716-722`). `drain_timeout` also passes through
`usable_timeout` for the sink's own close deadline (`:740-744`). Each is judged by the sink-delivery
rule: refuse a value that cannot work, floor one that works. The judgement depends on what the
driver does with each value, so it was measured for each value and server (M1), not reasoned out.

Common to all three:

- A value whose type is not `int` or `float` is a `TypeError` through `_retry.exact_seconds`, in
  its existing message shape: `NATSSink connect_timeout must be a number of seconds, not str`.
- A `bool`, `int` or `float` subclass is read as the exact builtin number it holds.
- A floored value is **not forwarded**, so the driver applies its own default, exactly as if the
  caller had passed `None`. The exception is `reconnect_time_wait`'s floor to `0`, below.
- Forwarding nothing was chosen over forwarding a copy of the driver's default. The sink keeps no
  copy of a nats-py constant that could drift from the driver, and the documented `None` already
  means exactly this.
- "Above the bound" means above `threading.TIMEOUT_MAX`, the bound of FR-005 and FR-006. Such a
  value is treated as `inf` is.

**`connect_timeout`.** nats-py gives each connection attempt this long, through `asyncio.wait_for`.

- `0`, a negative or `nan` is refused with `ValueError`: `NATSSink connect_timeout must be a
  positive number of seconds, not <value>; no connection attempt completes within it`. The value
  is rendered as `require_timeout` renders one.
  - Measured: `0`, `-1.0` and `0.0` never connected to a healthy server (`NoServersError`, about
    4 s, on macOS and on Linux 3.12).
  - `nan` never connected on Linux, and on macOS 3.13 it killed the sink's loop thread inside
    `kqueue`, after which the constructor waited without end.
- `inf`, or a value above the bound, is floored. It connected to a healthy server and waited without
  end on a server that accepted the connection and never answered.
- A value greater than 0 and at most the bound is forwarded as the exact number it holds.

**`reconnect_time_wait`.** nats-py sleeps this long before retrying a server it tried recently
(`aio/client.py:1572-1574`). It also bounds `_close`'s wait for a reconnection task (`:822-828`),
which runs under the sink's own close deadline.

- `0` keeps working and is forwarded, as documented.
- A negative or `nan` is floored **to `0`** and `0` is forwarded. Both behaved exactly as `0` did:
  against an unreachable server with two attempts, 0.05 s and 0.06 s, against 0.06 s for `0`. The
  driver's test `now < last_attempt + wait` is false for both, so it never sleeps. This floors to
  the documented value they already behave as, as `RotatingFileSink(max_bytes=-1)` is floored to
  `0`. Flooring to the driver's 2 s default instead would change how a working configuration
  behaves.
- `inf`, or a value above the bound, is floored and not forwarded. Against an unreachable server
  the constructor waited without end, whatever `max_reconnect_attempts` said, while a healthy
  server connected at once.
- A value greater than 0 and at most the bound is forwarded as the exact number it holds.

**`drain_timeout`.** nats-py reads it only in `Client.drain()`, which the sink has not called since
SPEC-061, and it is refused beside `client=`. So the forwarded value bounds nothing, and every value
of the type works.

- A value that `usable_timeout` would replace, which after FR-006 is `0`, a negative, `nan`, `inf`
  or a value above the bound, is floored: the sink's own close deadline is `DEFAULT_CLOSE_TIMEOUT`,
  as today, and the value is no longer forwarded.
- Any other value is forwarded and is also the sink's close deadline, as today.

The judgement is a module-level function in `nats.py`, `_judge_drain_timeout`, which checks the
type with `exact_seconds` and then calls `usable_timeout` by name, exactly once, in place of the
constructor's call today. The value is forwarded only when `usable_timeout` returned it rather than
the default, judged by identity (`usable_timeout(...) is exact`), never by equality, so a caller's
`1.0`, equal to `DEFAULT_CLOSE_TIMEOUT`, is still forwarded (D4). So `tests/test_sink_retry.py`'s
`test_the_four_shipped_usable_timeout_calls_stay_on_the_floor_side` keeps its exact population of
four calls (`kafka.py`, `nats.py` twice, `pubsub.py`), and `tests/test_declared_exceptions.py`'s
row 1, which resolves one module-level helper, still finds `NATSSink`.

**Order.** The three are judged after `max_reconnect_attempts`, in signature order, each type check
before its value check, and before `refuse_with_injected` and before the loop, thread or client is
created. `refuse_with_injected` keeps testing the caller's raw values with `is not None`, so
`NATSSink(client=c, connect_timeout=inf)` is still refused as an argument the backend cannot use.

#### Acceptance Criteria:

- [ ] Each of the three arguments, given `"2"` or `b"2"`, raises a
      `TypeError` that names `NATSSink` and the argument, with no thread started and no loop created
      (invariant 13).
- [ ] `connect_timeout` given `0`, `0.0`, `-1` or `nan` raises the settled `ValueError` before any
      thread or loop exists (invariant 13).
- [ ] `connect_timeout` given `inf` or `1e10` forwards no `connect_timeout` key to `nats.connect`,
      and a value of `1.5` is forwarded as `1.5` (invariant 13).
- [ ] `reconnect_time_wait` given `-1` or `nan` forwards `0`, given `0` forwards `0`, given `inf`
      or `1e10` forwards no key, and given `0.25` forwards `0.25` (invariant 13).
- [ ] `drain_timeout` given `0`, `-1`, `nan`, `inf` or `1e10` forwards no key and leaves
      `_drain_timeout == DEFAULT_CLOSE_TIMEOUT`, while `0.3` is forwarded and is the close deadline
      (invariant 13).
- [ ] Each floored value beside `client=` is still refused with the existing `ValueError`
      (invariant 13).
- [ ] The sites listed under *Sites of FR-004* say what this FR built. The sink-delivery decision on
      bad arguments records the three judgements and their measurements in a dated History entry
      (invariant 13).

### FR-005: `require_timeout` refuses a timeout above `threading.TIMEOUT_MAX`

#### Description:

`_retry.require_timeout` accepts any positive, finite number (`_retry.py:159-198`). Every socket
and thread wait measured refuses a value above the range of `PyTime_t`, which is 2**63 − 1
nanoseconds, or 9223372036.854775807 s. That bound held on macOS 3.13, Linux 3.12 and Linux 3.13
(M2). Above it, the value is accepted at construction and fails later.

The census below covers every caller of `require_timeout` in `src/`, found with `git grep`, with
`1e10` (M3):

| Caller | What `1e10` does today |
|---|---|
| `HTTPSink.timeout` (`http.py:2318`), and every class built on it whose caller sets it (not `SentrySink`'s HTTP fallback, which passes no `timeout`, `sentry.py:215-217`; D3) | `emit` counted in `failed`, line `connection error, OverflowError`, every `emit` |
| `SocketTransport.timeout` (`_socket.py:437`), TCP for `SyslogSink` and `LogstashSink` | the same, line `SocketTransport, 1 attempt(s), OverflowError` |
| `SocketTransport.timeout`, UDP | delivers, because UDP never sets the timeout |
| `ClickHouseSink.send_receive_timeout` (`clickhouse.py:135`) | an unnamed `OverflowError` from the driver, at construction |
| `MongoDBSink.socket_timeout` and `.server_selection_timeout` (`mongodb.py:151`, `:157`) | pymongo's `ValueError`, naming its own option, at construction |
| `RabbitMQSink.blocked_connection_timeout`, `.socket_timeout` and `.stack_timeout` (`rabbitmq.py:172`) | delivers against a real broker, because pika turns each into a timer and caps its poll at 5 s |

With `10**400`, pika's `socket_timeout` and `stack_timeout` raised `OverflowError` at construction.

After this FR, `require_timeout` refuses any exact value above `threading.TIMEOUT_MAX` with
`ValueError`: `<owner> <name> must be at most threading.TIMEOUT_MAX (9223372036.0) seconds, not
<value>`. The value is rendered as today, through `_int_text` for an `int` and `repr` for a float.

The bound is `threading.TIMEOUT_MAX` rather than the measured socket ceiling. It is Python's
published, portable constant. It is 0.85 s below the socket ceiling on every platform measured, and
it is the same line `wait_budget` already draws for the public waits. A value in that 0.85 s sliver
delivered through `HTTPSink` (M3) and is refused now. Every number on the far side of the bound is
292 years or more, so the sliver protects no real configuration.

**Andrew's ruling, 2026-12-01: refuse on all callers.** `require_timeout` is bounded at
`threading.TIMEOUT_MAX` for every caller, with no exemption. Four arguments accept `1e10` and
deliver today: `RabbitMQSink`'s `blocked_connection_timeout`, `socket_timeout` and `stack_timeout`,
and the UDP `SocketTransport.timeout`. Refusing them refuses a call 1.x accepted, and the ruling
makes that an approved exception to invariant 10, dated 2026-12-01. The ruling matches the decision
on bad arguments, under which `require_timeout`'s callers already refuse `inf` whatever the backend
would do with it: a value above the bound is the same kind of value as `inf`, an effectively
unbounded wait. The rejected alternative was to exempt those four arguments from the bound, which
would also have left `10**400` raising pika's unnamed `OverflowError` at construction for two of
them. The comparison against the bound is exact, so
`10**400` never overflows the check, as in `wait_budget`. The existing message for zero, negative,
infinite and `nan` values is unchanged.

#### Acceptance Criteria:

- [ ] Each caller in the census table, given `1e10` and given `10**400`, raises the settled
      `ValueError` naming its class and argument, before any client, socket or connection is built
      (invariant 13). `MongoDBSink` resolves the `pymongo` module before it judges its two
      timeouts, so without the `mongo` extra a too-large timeout raises the missing-extra
      `ImportError` first; no client is built before the judgement either way, and the census test
      installs a stand-in module (D7).
- [ ] `threading.TIMEOUT_MAX` itself is accepted and returned exact. `HTTPSink(timeout=
      threading.TIMEOUT_MAX)` delivers one event to a local HTTP server (invariant 13).
- [ ] The value just above the bound, `math.nextafter(threading.TIMEOUT_MAX, math.inf)`, is
      refused (invariant 13).
- [ ] `-10**400`, `0`, `inf` and `nan` keep today's message exactly, and
      `tests/test_numeric_doors.py`'s `_HUGE_DOORS["require_timeout"]` row passes unchanged
      (invariant 13).
- [ ] `RabbitMQSink(blocked_connection_timeout=1e10)`, `(socket_timeout=1e10)` and
      `(stack_timeout=1e10)`, with `url=`, and `SyslogSink(transport="udp", timeout=1e10)` each
      raise the settled `ValueError` and open no connection or socket (invariants 10 and 13).
- [ ] The sites listed under *Sites of FR-005* say what this FR built. Invariant 10's approved
      exceptions and the pending release notes name the four arguments that accept `1e10` today,
      with Andrew's ruling of 2026-12-01, and the sink-delivery decision on bad arguments records
      the ruling (invariant 10).

### FR-006: `usable_timeout` floors a timeout above the bound, and `NATSSink`'s waits stay within it

#### Description:

`_retry.usable_timeout` returns its caller's default for `0`, negatives, `inf` and `nan`, and
passes every other value through (`_retry.py:128-156`). The census below covers its four callers
(M3):

| Caller | What a too-large value does today |
|---|---|
| `KafkaSink.flush_timeout` | `1e10` works: rounds slice their waits, and confluent-kafka's `flush(1e10)` returned once the message expired (aarch64) |
| `GooglePubSubSink.overflow_timeout` | `1e10` works for a round. `close()` waits on an unresolved future with `future.result(timeout=deadline - now)`, which raises past the bound and is suppressed, so the close does not wait at all |
| `NATSSink.publish_timeout` | from `9223372036.0` up, every `emit` is counted as raised and every `flush()` raises `OverflowError`, because `_run` waits `publish_timeout + CALL_SLACK` on a thread |
| `NATSSink.drain_timeout` | from `9223372036.0` up, `close()` raises `OverflowError` and leaves the loop thread running and the sink unclosed, and every later `close()` raises again |

`10**400` fails every round and every `close()` on all four, with `int too large to convert to
float`.

After this FR, `usable_timeout` returns the default for any value not in
(0, `threading.TIMEOUT_MAX`], and returns every value in that range as the exact number it holds. The bound is FR-005's. A value above it is the same kind as `inf`, which
SPEC-047 floors because it "restores the unbounded one the bound exists to remove" (`usable_timeout`'s docstring), so it is
floored the same way.

Clamping to the bound instead was considered. It would keep a `KafkaSink(flush_timeout=1e10)` caller
waiting effectively without end, but it would treat `1e10` and `inf` differently, and that is the
two-rules-for-one-value outcome the decision on bad arguments rejected for `overflow_timeout=inf`.

`NATSSink._run` also caps the bound it waits with at `threading.TIMEOUT_MAX`. Every caller of
`_run` adds `CALL_SLACK` to a judged timeout, so a timeout at the bound would otherwise still
overflow the thread wait. This is one site (`sinks/nats.py:802-835`), and it covers the round
(`:1079`), the close (`:1944`) and the flush (`:2286`).

#### Acceptance Criteria:

- [ ] `KafkaSink`, `GooglePubSubSink` and `NATSSink` built with `1e10` and with `10**400` for each
      of these timeouts store the module default. `tests/test_sink_retry.py`'s
      `test_the_four_shipped_usable_timeout_calls_stay_on_the_floor_side` passes unchanged
      (invariant 13).
- [ ] `NATSSink(publish_timeout=threading.TIMEOUT_MAX)` over a fake client delivers an `emit`, and
      `flush()` and `close()` return with no `OverflowError` (invariant 13).
- [ ] `NATSSink(drain_timeout=threading.TIMEOUT_MAX).close()` returns, and the loop is closed and
      the thread has ended afterwards (invariant 5).
- [ ] `GooglePubSubSink(overflow_timeout=1e10).close()`, holding one unconfirmed future that
      resolves 0.2 s after the close begins, returns only after that future resolved; on
      `a92095fc` it returns at once (invariant 5).
- [ ] The sites listed under *Sites of FR-006* say what this FR built. The release notes say that a
      floor-side timeout above `threading.TIMEOUT_MAX` now means the sink's default, as `inf` does
      (invariant 13).

---

## Sites each item reaches

Each site was derived by sweep at `a92095fc`: `docs/decisions/index.yaml` and then `git grep` for
the decisions, plus `docs/invariants.md`, `README.md`, `docs/architecture.md`, docstrings under
`src/`, tests, and the pending release notes. Each FR's last criterion holds its list. "Stays"
marks a site the sweep found that still reads true after the FR, so it is checked and left alone.
No test, model pin, conformance pin or soak row names any of the four items by headline
(`git grep` over `tests/`, `src/`, `scripts/` and `.github/` found none), so no pin has to move for
that reason.

### Sites of FR-001 (#72, Q10)

- **Decisions:**
  - **New:** `docs/decisions/sink-lifecycle/a-sinks-own-close-leaves-an-injected-client-open-and-a-derived-roster-holds-every-sink-to-it.md`.
    Its fence is the rule, the allowed flush and commit calls, and the roster (FR-002). Its body
    covers Q10, the measured core loss (M5), the rejected alternative of keeping the two
    exceptions, and the exit classification left to the new §12 item.
  - `rabbitmqsink-closes-the-channel-it-opened-and-never-a-connection-it-was-handed.md`:
    - its *What this does not settle* paragraph (`:71-79`) is retired. The first half is struck as
      answered by Q10, and the fork half by FR-003;
    - "do NOT read this as the rule for another sink" points to the new decision;
    - a dated History entry is added.
  - `a-drivers-liveness-flag-is-not-evidence-…md:7`:
    - "it drives its own round trip and `client.close()` under one deadline" is qualified to a
      client the sink connected;
    - the **Do NOT** gains "or close" beside "probe, confirm or drain an injected `client=`";
    - a dated History entry is added.
  - `pipeline/the-close-is-once-only-across-both-delivery-paths-…md:21`: "since its close calls
    into the caller's object" gets a superseded marker for these two sinks, naming SPEC-118 and the
    new §12 item. The rule there stays.
- **Invariants:** invariant 10's approved exceptions (`docs/invariants.md:1016-1025`) gain Q10's
  1.x change. Stays: invariant 5's injected-client sentence (`:559-560`), because the exit's
  classification is unchanged.
- **Architecture:**
  - the §12 item (`docs/architecture.md:2276-2333`) moves to *Resolved* together with FR-002;
  - §13's *`NATSSink` cannot drive a client it did not connect* (`:5200-5206`): "and is closed
    rather than drained" becomes "and is left open";
  - stays: the §12 *Resolved* SPEC-061 text at `:5114-5117`, which describes owned clients.
- **README:**
  - *Ownership* (`README.md:680-684`): the injected half becomes "It leaves an injected one open
    for you to manage: `KafkaSink`, `SentrySink` and the stream sinks flush it, and `PostgresSink`
    and `SQLiteSink` commit on it", matching FR-002's allowed table;
  - the NATS note (`:1209-1212`) adds that an injected `client=` is left open at `close()`.
- **Docstrings:**
  - `sinks/eventhubs.py:416-433` (`close`, "Closes the producer (FR-009)") and `:435-450`
    (`_release`);
  - `sinks/nats.py`, the constructor's `client` argument (`:649-651`), `close` (`:1892-1935`,
    including "An injected client is not drained: its subscriptions are closed rather than
    drained", `:1923-1924`), and `_close_on_loop` (`:1962-1992`);
  - `_fork._holds_an_injected_client` (`_fork.py:385-406`): "Such a sink's close or flush calls
    into the caller's object" is qualified. `_lifecycle._the_packages_own` (`:5250-5251`) is left
    (*Out of Scope*) and named in the new §12 item.
- **Tests that move:**
  - `tests/test_sinks_eventhubs.py:100` `test_close_closes_producer`, which becomes an injected
    producer left open plus an owned one closed (D11: replaced by
    `test_close_leaves_an_injected_producer_open` and `test_close_closes_a_producer_it_built_once`);
  - `tests/test_sinks_nats.py:115` `test_close_closes_the_client_and_never_drains` (D11: renamed
    `test_close_leaves_an_injected_client_open_and_never_drains`);
  - `tests/test_sinks_nats_liveness.py:1726`
    `test_an_injected_client_is_closed_under_the_deadline_and_never_flushed_or_drained`, whose
    second half (a `close_gate` the sink waits on) becomes "an injected client's `close` is never
    called, even when it would block" (D11: renamed
    `test_an_injected_client_is_never_closed_flushed_or_drained_at_close`);
  - `tests/test_sinks_nats_matrix.py:729-731` (`"close" in fake.calls` for every close cell): the
    four injected cells, `injected-{core,js}-close-{healthy,after-stuck}`, assert `"close" not in
    fake.calls`;
  - `tests/test_handed_sink_exit_close.py:435` `injected-producer-written` and `:462`
    `injected-producer-collected`. Their producer's `close` is no longer called, so `P` and `x` are
    never noted. The rows' expectation becomes `{}`, and the module docstring's k01/k02 paragraph
    (`:537-541`) says why, naming the new §12 item. Stays: `injected-producer` (`:409`), which
    passes unchanged.

  These nine are every failure of the full suite (`-n 12`, 14,196 passed) with FR-001's change
  applied (M6). Stays: `tests/test_sinks_nats_liveness.py:1726`'s first half,
  `sink.flush()` on an injected client, since `flush` is not `close`.

### Sites of FR-002 (the roster)

- **New:** `tests/test_injected_ownership_roster.py`, with its fixture corpus.
- **Decisions:** the new decision of FR-001 holds the roster's rules, its bound (the shapes it
  reads), and the allowed table. The RabbitMQ ownership decision's *Rejected* bullet "A roster over
  every sink that takes an injected client" (`:87-88`) is struck, with a pointer.
- **Invariants:** invariant 6's *Guarded* list names the roster.
- **Architecture:** the §12 item #72 moves to *Resolved* naming the roster.

### Sites of FR-003 (#73)

- **Decisions:** the fork half of the RabbitMQ decision's *What this does not settle* (`:77-79`) is
  struck. A dated History entry names the pid comparison in `close()`, before the guard, and in
  `_reset`, which in a child drops references without closing; its *The ownership test is written
  once* paragraph stays true, since `_reset` is still that one place.
- **Invariants:** invariant 12's *Guarded* list (`docs/invariants.md:1086-1105`) names the new
  fork test and the integration test. Stays: its *Recorded exceptions* for `NATSSink` and
  `SQLiteSink`.
- **Architecture:** the §12 item (`docs/architecture.md:2335-2355`) moves to *Resolved*.
- **Docstrings:** `sinks/rabbitmq.py`'s `close` (`:448-467`), `_reset` (`:712-730`), ~~the class
  docstring's sentence~~ `_round`'s docstring's sentence (D9) "A publish that raises runs
  :meth:`_reset`" (`:361`), and `_active_channel`
  (`:676-695`), which say what a child's close and reset do and how its next publish reconnects.
- **README:** *Forking* (`README.md:686-694`) stays. It speaks of the library's own closes, and a
  child's direct close is now a no-op there too.
- **Tests:** new `tests/test_sinks_rabbitmq_fork.py` (the close, held-lock and emit-failure cases),
  and a new integration test (see *Integration*). Stays: `connection_release_sites` and the
  behavioural tests in `tests/test_sinks_rabbitmq.py`.

### Sites of FR-004 (#15)

- **Decisions:**
  - `sink-delivery/a-bad-argument-is-floored-…md`: its fence gains the NATS float doors, reworded to
    fit the fence cap without dropping a clause; its body gains a paragraph with the per-value
    judgements and M1; a dated History entry is added;
  - `sink-delivery/the-sinks-keep-four-declared-exceptions-to-their-shared-rules.md:17`: row 1's
    `NATSSink` cell names `connect_timeout` and `reconnect_time_wait` beside `publish_timeout` and
    `drain_timeout`. `tests/test_declared_exceptions.py` row 1 stays as a class set, which is
    unchanged.
- **Invariants:** invariant 13's opening list (`docs/invariants.md:1110-1125`) gains SPEC-118, and
  its *Guarded* list names the new tests.
- **Architecture:** the §12 item (`:1204-1214`) moves to *Resolved*.
- **README:** the `NATSSink` table row (`README.md:1253`): "the four `None` timeouts are forwarded
  to `nats.connect` only when set" becomes "forwarded only when set to a value the driver can use;
  `0`, a negative or `nan` `connect_timeout` is a `ValueError`".
- **Docstrings:** `sinks/nats.py`'s constructor `Args:` for `connect_timeout`,
  `reconnect_time_wait` and `drain_timeout` (`:648-687`), including the struck SPEC-047 sentence
  "The raw value is still forwarded" (`:683-687`), and `Raises:` (`:691-708`).
- **Tests that move:**
  - `tests/test_sinks_nats_liveness.py:1645`
    `test_drain_timeout_sets_the_close_deadline_and_is_still_forwarded` (the `0`, `-1`, `inf` and
    `nan` cases no longer forward; D11: renamed
    `test_drain_timeout_sets_the_close_deadline_and_is_forwarded_only_when_it_bounds_it`);
  - `tests/test_sinks_nats_matrix.py:823` `test_matrix_drain_timeout_that_bounds_nothing_falls_back`
    (`forwarded == value` becomes the key absent).
  Stays: `tests/test_sinks_nats.py:662` (all values in range) and `:689` (`reconnect_time_wait=0`
  forwarded). Re-run: `tests/test_type_door_roster.py`, which derives argument doors from the AST,
  and `tests/test_numeric_door_roster.py`.

### Sites of FR-005 (#16)

- **Decisions:** `sink-delivery/a-bad-argument-is-floored-…md`: its fence names the upper bound,
  and its body states the bound and the census. A dated History entry records **Andrew's ruling of
  2026-12-01** to refuse above the bound on every caller, with no exemption, naming the four
  arguments that accept `1e10` today and the rejected exemption.
- **Invariants:**
  - invariant 13's opening list gains the bound;
  - invariant 10's approved exceptions (`:1016-1025`) gain, dated 2026-12-01 under Andrew's ruling,
    the refusal of a value above `threading.TIMEOUT_MAX` on `RabbitMQSink`'s
    `blocked_connection_timeout`, `socket_timeout` and `stack_timeout` and on the UDP
    `SocketTransport.timeout`, four arguments that accept `1e10` today.
- **Architecture:** the §12 item (`:1215-1225`) moves to *Resolved*.
- **Docstrings:** `_retry.require_timeout` (`_retry.py:159-191`) and `HTTPSink`'s and
  `SocketTransport`'s `timeout` `Args:`/`Raises:`.
- **Tests:** stays: `tests/test_numeric_doors.py:1049` (the negative path's message). New: the
  census rows in `tests/test_sink_retry.py`.

### Sites of FR-006 (#16, floor side)

- **Decisions:** the same decision states the floor side's bound, with the clamp rejected; its
  History entry is shared with FR-005.
- **Docstrings:**
  - `_retry.usable_timeout` (`_retry.py:128-156`);
  - `NATSSink._run` (`sinks/nats.py:802-835`);
  - the `publish_timeout` `Args:` (`:640-647`), `KafkaSink.flush_timeout` (`kafka.py:250`, `:293`)
    and `GooglePubSubSink.overflow_timeout` (`pubsub.py:119`, `:152`).
- **Tests:** stays: `tests/test_sink_retry.py:1128`, whose four-call population is unchanged.

### Release notes (every FR)

`docs/release-notes/v1.3.2.md` is the pending notes file. Each FR changes what a caller sees, so the
completion ritual adds:

- under *Changed*:
  - FR-001: an injected client is left open; close it yourself;
  - FR-004: NATS timeouts refused or floored;
  - FR-005 and FR-006: a timeout above `threading.TIMEOUT_MAX`;
- under *Fixed*: FR-003, a forked child's `RabbitMQSink.close()`.

The FR-005 entry names, as an approved exception to invariant 10 under Andrew's ruling of
2026-12-01, the four arguments that accept `1e10` today and are now refused above
`threading.TIMEOUT_MAX`: `RabbitMQSink`'s `blocked_connection_timeout`, `socket_timeout` and
`stack_timeout`, and the UDP `SocketTransport.timeout` (`SyslogSink` and `LogstashSink` with
`transport="udp"`). The framing paragraph (`:3-12`) is corrected to count the new entries. Its claim
"one argument added, nothing removed or renamed" stays true. It names FR-001's change and FR-005's
refusal of those four as 1.x behaviour changes, as SPEC-112's refusal is named there. The released notes, including
`v1.3.0.md`'s *Known gaps* passage on these two sinks (`:1021`, `:1211`), are history and stay.

### Sites of the record (no FR)

- **Architecture:** §12's open item *Five tests failed under a loaded parallel run and were not
  reproduced, two of them `NATSSink`'s* (`docs/architecture.md:2370`) gains one sighting, dated
  2026-12-01. `tests/test_socket_close_corpus.py::test_frames_a_closed_peer_discarded_are_every_one_counted_on_one_line[rst-before-end-unread-ack-wait]`
  failed once in a full run for SPEC-114 and passed three isolated reruns. SPEC-118's session did not
  reproduce it at `a92095fc` on macOS: four full parallel suites, at one-minute load averages of
  5.27, 88.81 and 23.59 when the first three started, the fourth running in the background while
  the corpus file ran 15 times under `-n 6` at load averages from 176.68 down to 91.59. Every run
  exited 0. The raw note is `spec-118-socket-corpus-flake.md` in the shared side-session notes
  folder. The item stays open; the sighting changes nothing in the socket transport.

### Integration

- **NATS** (`tests/integration/test_nats.py`): a new test injects a real client that the caller
  connected on its own loop thread, in core and JetStream mode. After `sink.close()` the client
  reports itself connected, the caller publishes and flushes, and the stream or a subscriber holds
  both events (M5). On `a92095fc` the client is closed and, in core mode, the first event is lost.
  In JetStream mode the sink's `emit` raises after its ack wait, so the test tolerates that raise,
  and the caller's follow-up is a core publish in both modes, as M5's was, because a JetStream
  request from the caller's loop after the close times out (D8). `MODULE_FLOORS["test_nats"]`
  rises by the new test count, to 17 (D10).
- **Event Hubs:** no emulator exists in `tests/integration/`; *Out of Scope*.
- **RabbitMQ** (`tests/integration/test_rabbitmq.py`): a new test, parametrized over an owned and a
  borrowed connection with `confirm` off, forks after one `emit`. The child calls `close()` twice
  and `os._exit`s under the parent's bound. The parent's next `emit` runs on a daemon thread joined
  with a 10 s bound, so the old code fails the test rather than hanging the job; it must return
  within that bound with its event on the queue, and a borrowed connection is still open after the
  parent's `close()`. On Linux CI on `a92095fc` this fails both ways (M4). A second new test
  (D12) has a borrowed child's publish fail and the child emit again, then the caller opens a
  channel of its own on the borrowed connection and publishes, and the sink emits again: the
  caller's connection stays open and the queue holds the parent's first event, the caller's
  message and the sink's next event. In a Linux `python:3.12` container on `46252042` it fails with
  `504 CHANNEL_ERROR - second 'channel.open' seen`; on macOS it passes on both trees, as M4 found
  for the close. `MODULE_FLOORS["test_rabbitmq"]` rises with them, ~~to 7 (D10)~~ to 8 (D12).

---

## Data Model

```python
# src/log_foundry/sinks/_retry.py
def require_timeout(value: float, name: str, owner: str) -> float: ...
    # TypeError: not int|float (exact_seconds, unchanged)
    # ValueError (unchanged text): not (0 < exact < inf)
    # ValueError (new text): exact > threading.TIMEOUT_MAX, compared exactly (no float conversion)
    #   f"{owner} {name} must be at most threading.TIMEOUT_MAX ({threading.TIMEOUT_MAX!r}) seconds, not {shown}"
def usable_timeout(value: float, default: float) -> float: ...
    # exact if 0 < exact <= threading.TIMEOUT_MAX else default   (non-number: comparison TypeError, unchanged)

# src/log_foundry/sinks/nats.py
class NATSSink:
    def __init__(...):
        # after max_reconnect_attempts, before refuse_with_injected and the loop:
        connect = _judge_connect_timeout(connect_timeout)          # float | None  (None = not forwarded)
        wait = _judge_reconnect_time_wait(reconnect_time_wait)     # float | None  (0 for negative/nan)
        drain = _judge_drain_timeout(drain_timeout)                # float | None  (None = not forwarded)
        self._drain_timeout = DEFAULT_CLOSE_TIMEOUT if drain is None else drain
        supplied = {k: v for k, v in {"connect_timeout": connect, "max_reconnect_attempts": ...,
                    "reconnect_time_wait": wait, "drain_timeout": drain}.items() if v is not None}
    def _run(self, coro, bound: float) -> T:
        # future.result(min(bound, threading.TIMEOUT_MAX))
    async def _close_on_loop(self):
        # step two only when self._owns_client

# src/log_foundry/sinks/eventhubs.py
    def _release(self) -> None:
        # if self._owns_producer: self.producer.close()

# src/log_foundry/sinks/rabbitmq.py   (D6: _pid became _conn_pid, reset where a connection opens)
    def __init__(...):  self._conn_pid = os.getpid()     # first statement
    def _active_channel(self):
        # if self._channel is None and os.getpid() != self._conn_pid:     # D12, Andrew 2026-12-01
        #     if not self._owns_connection: raise final_refusal(self, ...) # no channel() inherited
        #     self._reset()                                                 # owned: reconnect below
        # if self._connection is None:
        #     self._connection = self._connect(); self._conn_pid = os.getpid()
    def close(self) -> None:
        # if os.getpid() != self._conn_pid: return        # before self._guard.close(self._release)
    def _reset(self) -> None:
        # mine = os.getpid() == self._conn_pid
        # if self._channel is not None:
        #     if mine: _safe_close(self._channel)
        #     self._channel = None
        # if self._owns_connection and self._connection is not None:
        #     if mine: _safe_close(self._connection)
        #     self._connection = None                # still inside the ownership test's body

# tests/test_injected_ownership_roster.py
RosterClass = Literal["RESOURCE", "CALLABLE", "CHILD_SINK", "FORWARDED", "VALUE"]
CLASSIFIED: dict[str, RosterClass]              # parameter name -> class (FR-002's table)
CLOSE_LIKE: frozenset[str]                      # close, aclose, stop, disconnect, shutdown, ...
ALLOWED: dict[str, frozenset[str]]              # sink class -> calls allowed during close()
EXPECTED_RESOURCE_ROWS: frozenset[str]          # the 19 "<file>:<Class>.<param>" RESOURCE rows (D1)
BUILDERS: dict[str, Callable[[pytest.MonkeyPatch], Built]]   # row -> sink over a recorded double
```

## API / Interface Contract

No public signature changes. What moves:

```python
AzureEventHubsSink(producer=p).close()             # p left open (was: p.close())
NATSSink("s", client=c).close()                    # c left open (was: c.close() on the sink's loop)
NATSSink("s", connect_timeout=0)                   # ValueError (was: NoServersError after the attempts)
NATSSink("s", reconnect_time_wait=-1)              # forwards 0 (was: forwards -1, which behaved as 0)
NATSSink("s", drain_timeout=float("inf"))          # forwards nothing; close deadline 1.0 s (was: forwards inf)
HTTPSink("http://h/x", timeout=1e10)               # ValueError at construction (was: every emit failed)
RabbitMQSink(exchange="", routing_key="q", url=u, socket_timeout=1e10)  # ValueError (was: accepted)
KafkaSink("t", flush_timeout=1e10).flush_timeout  # 10.0, the default (was: 1e10)
```

## File & Folder Structure

```
src/log_foundry/sinks/
├── _retry.py            # FR-005, FR-006
├── nats.py              # FR-001, FR-004, FR-006
├── eventhubs.py         # FR-001
└── rabbitmq.py          # FR-003
src/log_foundry/_fork.py # FR-001: one docstring qualified, no code change
tests/
├── test_injected_ownership_roster.py   # new (FR-002)
├── test_sinks_rabbitmq_fork.py         # new (FR-003)
├── integration/test_nats.py, test_rabbitmq.py, conftest.py   # Integration
└── the moved pins under *Sites each item reaches*
docs/decisions/sink-lifecycle/   # one new decision, two rewrites
docs/decisions/sink-delivery/    # two rewrites
docs/decisions/pipeline/         # one superseded marker
docs/invariants.md, docs/architecture.md, README.md, docs/release-notes/v1.3.2.md
```

No change reaches `src/log_foundry/_lifecycle.py`, `worker.py` or `sinks/_engine.py`.

## Implementation Phases

### Phase 1: The bound (FR-005, FR-006)

- `require_timeout`'s upper bound and message, and `usable_timeout`'s.
- `NATSSink._run`'s cap.
- The census tests over every caller, and the NATS and Pub/Sub wait tests.

### Phase 2: NATS float doors (FR-004)

- The three judgements, the forwarded dict, and the moved drain-forwarding pins.

### Phase 3: Ownership and the roster (FR-001, FR-002)

- `AzureEventHubsSink._release` and `NATSSink._close_on_loop`, with the nine moved pins.
- The roster module, its doubles and its fixture corpus. Then the roster is mutation-run against
  both reverted sinks and against each corpus case, asserting the failure reason.

### Phase 4: RabbitMQ in a child (FR-003)

- The pid, `close()`'s early return, `_reset`'s child branch, and the real-fork tests: the close,
  the held-lock case and the emit-failure path.

### Phase 5: Integration

- The NATS injected-client test, the RabbitMQ fork test and the two `MODULE_FLOORS`. These are owed
  until the PR's integration run, as the session rhythm says.

### Phase 6: Docs and the record

- Every site under *Sites each item reaches*: the new decision, the dated rewrites, the invariants,
  §13, the README and the docstrings.
- §12: the four items move under *Resolved* by §12's convention. Two new open items are filed:
  - *The exit still treats `AzureEventHubsSink` and `NATSSink` over an injected client as the
    caller's own, though their `close()` no longer reaches it.* It names
    `_fork._holds_an_injected_client`, `_lifecycle._the_packages_own`'s docstring (`:5250-5251`)
    and the two `test_handed_sink_exit_close.py` rows.
  - *A caller's direct `close()` in a forked child of a guarded sink with no pid comparison.* It
    names the eight classes under *Out of Scope*, not measured.
- §12: the sighting under *Sites of the record*, added to the open item *Five tests failed under a
  loaded parallel run and were not reproduced…*.
- `docs/release-notes/v1.3.2.md`, with Andrew's ruling of 2026-12-01 named in FR-005's entry.
- The rest of the completion ritual.

---

## Revision history

- **2026-12-01, drafted** from the triage page's §2 ruling Q10, its §3 row F and its §4 notes, and
  from §12's four items as they stand at `a92095fc`. Their line citations predate SPEC-113 and
  SPEC-114, so this spec cites `a92095fc`'s lines. Every *today* figure was measured by the
  authoring session. The raw commands and output are in the side-session notes file
  `spec-118-measurements.md`, sections M1 to M6:
  - M1: the NATS doors against a real `nats` 2.10 container, a refused port and a silent listener,
    on macOS 3.13.1 and Linux `python:3.12`;
  - M2: the bound, by bisection on macOS 3.13.1, Linux 3.12.16 and Linux 3.13.18, all aarch64.
    Linux x86-64 was not measured, and the bound comes from `PyTime_t`'s 64-bit range there;
  - M3: the census of every caller;
  - M4: the RabbitMQ fork against a real `rabbitmq` 3 container, on macOS and Linux;
  - M5: an injected real NATS client, before and with FR-001's change applied;
  - M6: the full suite with FR-001's change applied.
- **The triage note that `AzureEventHubsSink` "stores `_owns_producer` and never reads it" is
  stale.** The sink never reads it, but since SPEC-112 `_fork._holds_an_injected_client` does, for
  the exit's closes (M5). That reader is why the exit classification is *Out of Scope* here.
- **#73's §12 text says the defect was "read from the code, not run"**, and SPEC-107's reviewer saw
  no harm on macOS. M4 reproduces that on macOS and shows the loss and the hang on Linux, which is
  why FR-003's integration test is the one that reddens on CI.
- **#16's §12 text gives the bound as "about `9.2e9`".** M2 measures it as `PyTime_t`'s range,
  9223372036.854775807 s. The spec uses `threading.TIMEOUT_MAX`, 9223372036.0, for the reason
  FR-005 gives.
- **2026-12-01, revised after the spec review and Andrew's ruling on FR-005.**
  - FR-005 records Andrew's ruling of 2026-12-01: refuse above `threading.TIMEOUT_MAX` on every
    caller. The four arguments that accept `1e10` today are named in FR-005, invariant 10's site,
    the release notes and the decision's History.
  - FR-002 (M1): `object` stays outside the plain set, and `KafkaSink.producer_config` gets a
    `VALUE` row, so a bare `object` annotation remains a candidate.
  - FR-002 (M2): the roster no longer reuses `_params`; it reads every parameter, `*args` and
    `**kwargs` included, with its annotation.
  - FR-002 (m1): `emit` inheritance is resolved across modules within `sinks/`, with a corpus case.
  - FR-003 (M3): the review found the twin path, `_reset` after a failed publish or probe in a
    child, read from the code. The coordinator decided to fix it rather than record it: `_reset`
    compares the pid too, with a real-fork test of the emit-failure path. The FR is retitled.
  - FR-003 (m4): the held-lock case uses a sink not handed to `configure()`.
  - Integration (m3): the parent's `emit` runs on a daemon thread under a 10 s join.
  - FR-004 (m2): `_judge_drain_timeout` calls `usable_timeout` by name, so the four-call pin keeps
    its population.
  - FR-006 (m6): the range is written as "not in (0, `threading.TIMEOUT_MAX`]".
  - Overview (m5): it says the README names the two sinks as exceptions, which Q10 removes.
  - Phase 6 records the socket-close corpus sighting under §12's loaded-run item.
- **2026-12-01, plan review, with the coordinator's rulings.** The implementation plan
  (`spec-118-plan.md` in the side-session notes folder named above) found six defects in this text,
  each corrected in place above with its label.
  - D1, FR-002: the text said the roster reuses nothing from the client roster but `_SINKS`, and
    also that it compares its rows with that roster's `EXPECTED_CLASSES`, which it can only do by
    importing it. It imports `EXPECTED_CLASSES` for that comparison alone, and declares its own
    `EXPECTED_RESOURCE_ROWS`, the 19 `RESOURCE` rows: the 16 classes of `EXPECTED_CLASSES` plus
    `StdoutSink.stream`, `StderrSink.stream` and `LoggingSink.logger`. AC-1 says so.
  - D2, FR-002: the NATS, Sentry and Logging rows reuse the conformance doubles `NATSClient`,
    `SentrySDK` and `Handler` from `tests/conformance_doubles.py` rather than new doubles.
  - D3, FR-005: no Sentry argument reaches `require_timeout`. `SentrySink` builds its HTTP fallback
    with no `timeout` (`sentry.py:215-217`), so the census names no Sentry caller.
  - D4, FR-004: `drain_timeout` is forwarded by identity, `usable_timeout(...) is exact`, so a
    caller's `1.0`, equal to the default, is forwarded.
  - D5, FR-003 AC-3: "no `close`" made in the child, not "no call", because a borrowed child calls
    `channel()` on the borrowed connection.
  - D6, FR-003, ruled by the coordinator: a process sends close frames only on a connection it
    opened itself. The sink keys on `_conn_pid`, set at construction and again whenever
    `_active_channel` opens a connection through `_connect()`. `_reset` closes the channel and an
    owned connection only when `os.getpid() == self._conn_pid`, and otherwise drops the references
    without closing; `close()` returns before the guard when `os.getpid() != self._conn_pid`. So a
    child that reconnected closes its own connection normally. The Description, the Data Model and
    AC-3 say so.
- **2026-12-01, the build and the completion ritual.** Phases 1 to 5 were built at `adbc2f83` to
  `19a1eee9`; the build found five more corrections, applied above.
  - D7, FR-005 AC-1: `MongoDBSink` imports `pymongo` before it judges its timeouts, so without the
    extra a too-large timeout raises the missing-extra `ImportError` first. No client is built
    before the judgement.
  - D8, Out of Scope and *Integration*: over a client connected on the caller's loop, a JetStream
    `emit` raises after its ack wait, and the caller's later JetStream request times out (the M10
    constraint). The integration test follows up with a core publish in both modes.
  - D9, FR-003 and its sites: the sentence cited at `rabbitmq.py:361` is in `_round`'s docstring,
    not the class docstring.
  - D10, *Integration*: `MODULE_FLOORS` are `test_nats` 17 and `test_rabbitmq` 7, read from a full
    local `-n 0` run.
  - D11, *Sites*: four moved tests were renamed or replaced, as listed beside each.
  - Owed, not settled before the push: FR-003's RabbitMQ fork integration test reddens only on
    Linux, so that criterion settles on the PR's `integration.yml` run. The build ran it in a Linux
    `python:3.12` container against `a92095fc`'s `rabbitmq.py`, where it failed both ways, and
    against this branch, where it passed.
- **2026-12-01, revised after the second diff review (D12), on Andrew's ruling: refuse after a
  failure.** A borrowed `RabbitMQSink` in a forked child keeps publishing on its inherited channel
  until its first failed publish, then opens nothing on the inherited connection and refuses every
  later publish, counted in `failed`, announced and not retried; an owned child still reconnects
  with a connection of its own, and the child's `close()` still touches nothing. The replaced
  mechanism, a borrowed child opening a new channel on the parent's connection, is struck in
  FR-003's Description and AC-3, and the Data Model shows the new branch. The frame-2 reviewer
  measured the replaced mechanism closing the caller's connection on Linux with pika 1.4.4
  (`504 CHANNEL_ERROR - second 'channel.open' seen`); the fork doubles had missed it because they
  did not number channels per process, and now do. D5's reason ("a borrowed child calls
  `channel()`") no longer holds; AC-3 now says the borrowed child makes no `channel()` call.
  D13: a borrowed child that inherited no channel refuses from its first publish, since its first
  `channel()` collides with the parent's first the same way; `tests/test_engine_sinks_roster.py`'s
  forked-child row for `RabbitMQSink` now expects the refusal, as `NATSSink`'s does.
- **2026-12-01, revised after the execution-frame review (D14 and D15).** D14: in a forked child
  `close()` returns before the guard, so the guard never reached `CLOSED` there and a later round
  published on the inherited channel, dropping SPEC-076 FR-002's refusal of every round after a
  close; the child now marks the sink closed in `_closed_in`, read with no lock, and `_round`
  refuses before the guard and before any I/O, with its own reason ("a forked child closed it"),
  since SPEC-076's roster keeps the closed message to the guard's branch. D15: the owned twin of
  D13, an owned child that inherited no channel reconnecting rather than opening one on the
  parent's connection, had no test; a fork test now guards it. The fork doubles' broker also
  models a publish on a channel number it has closed, which a real broker answers with
  `504 CHANNEL_ERROR - expected 'channel.open'`, closing the connection.
