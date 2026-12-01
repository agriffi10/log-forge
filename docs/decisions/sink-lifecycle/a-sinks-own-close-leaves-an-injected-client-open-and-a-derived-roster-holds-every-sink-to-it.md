---
type: Decision
title: "A sink's own `close()` leaves an injected client open, and a roster derived from the constructors holds every sink to it"
description: "A sink's own `close()` makes no close-like call on a client, producer, connection, stream or logger the caller handed it, nor on an object that one already held; on it, only `KafkaSink`, `SentrySink` and the stream sinks may `flush`, and `PostgresSink` and `SQLiteSink` `commit`. What the sink opened from it is the sink's own. `tests/test_injected_ownership_roster.py` derives every argument that hands a sink an object from the constructors, checks each resource row by behaviour, and fails closed on one it cannot classify. (SPEC-118, ruling Q10)"
---

**Andrew's ruling Q10, 2026-11-30: both sinks leave an injected client open.** The README's
*Ownership* sentence said a sink's own `close()` leaves an injected resource for the caller to
manage, with two named exceptions: `AzureEventHubsSink` closed a `producer=` it was handed, and
`NATSSink` a `client=`. An application that went on using such a client after `shutdown()` found
it closed. With a real NATS client the caller connected on its own loop, the close also lost an
event the sink had accepted: a core event still in the client's buffer when the sink closed the
client never reached a subscriber, and `losses()` stayed at zero (M5 in `spec-118-measurements.md`,
cited by SPEC-118's revision history). With the change applied, the client stays connected and the
caller's own later publish and flush deliver both events. So one ownership rule now covers every
sink, as `RabbitMQSink` has followed it since SPEC-107 (*`RabbitMQSink` closes the channel it
opened, and never a connection it was handed*, in this area).

**What each of the two does now.** `AzureEventHubsSink._release` closes the producer only when
`_owns_producer` is true; before SPEC-118 no line of the sink read that flag. `NATSSink._close_on_loop`
runs its step two, `client.close()` under what is left of the deadline, only when `_owns_client` is
true. Everything else its `close()` does on an injected client is unchanged: the closing round trip
is still skipped, as it always was for a client the sink cannot drive (M10, §13); every task the
sink left on its own loop is still cancelled and settled; the loop is stopped, the thread joined
and the sink marked closed. So the sink makes no call on an injected client during `close()`: no
`close`, no `flush` and no `drain`. A closed sink still refuses every later round, as *A sink that
released its transport refuses; one that released nothing keeps accepting*
(`docs/decisions/sink-delivery/`) requires: the refusal follows whether the sink is released, never
who owns the client.

**The rule, by the roster's table.** An object whose lifetime the caller manages, handed to a sink
as `client`, `producer`, `connection`, `stream` or `logger`, receives no close-like call (`close`,
`aclose`, `stop`, `disconnect`, `shutdown`, `terminate`, `drain`, `release`, `dispose`, `__exit__`,
`__aexit__`) from the sink's own `close()`, and neither does an object it already held when the sink
got it, such as a logger's handler. The only other calls allowed on it during `close()` are
`flush`, for `KafkaSink`, `StdoutSink`, `StderrSink` and `SentrySink`, and `commit`, for
`PostgresSink` and `SQLiteSink`; `LoggingSink`'s `close()` does nothing, and every other row is
allowed nothing. An object the sink opened from the injected one is the sink's own and closing it is
allowed: a pika channel from `connection.channel()`, a psycopg cursor, a Redis pipeline, an Event
Hubs batch. The README's *Ownership* sentence is written from this table.

**The roster** (`tests/test_injected_ownership_roster.py`, SPEC-118 FR-002) holds it. Its
population is every public class in `src/log_foundry/sinks/*.py` that defines or inherits `emit`,
with a base resolved across every module it parses through the name the module imports it under, so
membership never depends on which file a base sits in (SPEC-038's defines-or-inherits rule). A
class's parameters come from the `__init__` it defines or the nearest base's, read from
`posonlyargs`, `args`, `kwonlyargs`, `vararg` and `kwarg` with their annotations, so
`MultiSink(*sinks)` and `LogstashSink(**http_kwargs)` are read. Every parameter whose annotation is
not a plain value is a candidate; `object` is deliberately outside the plain set, even inside a
subscript, so a bare `object` annotation stays a candidate. Each candidate is classified by name in
one table of five classes: `RESOURCE` (the five names above, the only class checked), `CALLABLE`
(`opener`, which the HTTP sinks call once per request over a connection `urllib` builds anew, so
there is nothing to leave open, and `fn`, `on_close`, `predicate` and the two FIFO id sources),
`CHILD_SINK` (`inner`, `sinks`, governed by the pipeline decision on a wrapper's forwarded close),
`FORWARDED` (`http_kwargs`) and `VALUE` (`backend`, `producer_config`). For each `RESOURCE` row it
builds the sink over a recording proxy around the existing doubles (`tests/sink_rigs.py`, and the
conformance doubles `NATSClient`, `SentrySDK` and `Handler`), makes one `emit` that must reach the
double, calls the sink's own `close()`, and asserts the three rules above and that the double is
still usable afterwards. The proxy classifies calls only once `close()` begins, so a SQLite
connection's `with conn:` in the schema setup, which commits, is not read as a close. It fails,
naming `<file>:<Class>.<param>`, on a candidate with no row, a table name matching no candidate, a
`RESOURCE` row with no builder, a builder with no row, and an `emit` that handed the double
nothing. Its `RESOURCE` rows are held equal to the 19 it declares (`EXPECTED_RESOURCE_ROWS`), and
its `client`, `producer` and `connection` classes to `tests/test_injected_client_roster.py`'s
`EXPECTED_CLASSES`, so neither roster drifts from the other or shrinks silently. A fixture corpus
asserts each failure by its reason and each silent case, including a channel the sink opened from an
injected connection, a cross-module inherited constructor and a `*args`/`**kwargs` one. With either
of the two sinks restored to its old close, the roster fails naming
`eventhubs.py:AzureEventHubsSink.producer` or `nats.py:NATSSink.client` and the call `close`.

**Its bound.** It reads `sinks/*.py` and no subpackage; it follows a base only through a class
statement in a parsed module; and it checks a sink's own `close()` only, never the library's exit,
which `tests/test_handed_sink_exit_close.py` holds. A future `SQLiteSink.close` that wrote
`with self._conn:` would fail its row, although `sqlite3.Connection.__exit__` commits and does not
close; the row would then need `__exit__` in its allowed set, with the reason beside it.

**What this does not settle: the exit's classification.** Since SPEC-112 the exit treats a shipped
sink over an injected client as the caller's own (`_fork._holds_an_injected_client`, read by
`_lifecycle._the_packages_own`), because its close called into the caller's object. After SPEC-118
`AzureEventHubsSink` and `NATSSink` no longer do, but the classification is unchanged for them,
since changing it is a change to the exit in `_lifecycle.py`. `docs/architecture.md` §12 holds it
open as "The exit still treats `AzureEventHubsSink` and `NATSSink` over an injected client as the
caller's own…". The `_owns_producer` and `_owns_client` flags stay, and `_fork` keeps reading them.

**Rejected:**

- **Keeping the two exceptions and their README wording.** It kept a close that lost an accepted
  core event uncounted (M5), and left the ownership rule with exceptions a caller had to look up
  sink by sink.
- **Reusing the client roster's `_params`.** It keeps no annotation and never reads a `*args` or
  `**kwargs` parameter, so `MultiSink` and `LogstashSink` would have been invisible to the scan.

**Do NOT** make a close-like call on an injected client, producer, connection, stream or logger, or
on an object it already held, from a sink's own `close()`; do NOT add a call to the allowed table
without the reason beside it and the README's *Ownership* sentence in step; do NOT give a new
constructor argument that hands a sink an object a name the classification table lacks without
classifying it, which the roster refuses anyway; do NOT read this as a ruling on what the library's
exit closes.

## History

### 2026-12-01

- **Settled** by SPEC-118 FR-001 and FR-002, under Andrew's ruling Q10 of 2026-11-30.
  `AzureEventHubsSink` and `NATSSink` leave an injected client open, the README's *Ownership*
  sentence lost its two exceptions, and the roster SPEC-107 deliberately did not build now holds
  every sink. It is a 1.x behaviour change, named in the pending release notes: a caller who relied
  on the close now closes the client itself.
