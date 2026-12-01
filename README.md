# Log Foundry

[![PyPI](https://img.shields.io/pypi/v/log-foundry?label=pypi)](https://pypi.org/project/log-foundry/)
[![Python](https://img.shields.io/pypi/pyversions/log-foundry)](https://pypi.org/project/log-foundry/)
[![Build](https://img.shields.io/github/actions/workflow/status/agriffi10/log-forge/release.yml?branch=main&label=build)](https://github.com/agriffi10/log-forge/actions/workflows/release.yml)
[![License](https://img.shields.io/pypi/l/log-foundry)](https://github.com/agriffi10/log-forge/blob/main/LICENSE)

Consistent, structured (JSON) logs for every decorated function call — correlated by shared
trace/span IDs, ready to ship to any of 30-plus built-in sinks (stdout by default; SQS → ELK is
the headline production path).

`log-foundry` owns the **logs** pillar of observability. You decorate a function with `@trace`;
it emits one identically-shaped JSON record when the call starts and another when it ends
(with duration and status), stitched together by W3C-compatible trace and span IDs so nested
calls form a tree you can query later.

- **Zero runtime dependencies** — the core pulls in nothing; every sink that needs a third-party client (boto3, kafka, redis, …) sits behind its own optional extra, lazily imported.
- **Fully typed** — `mypy --strict`, ships a PEP 561 `py.typed` marker.
- **Structured, never free-form** — every event is the same named-field JSON shape.
- **Safe by default** — never captures your arguments or return values (no accidental PII/secret leakage), and the decorator **never swallows exceptions**.
- **Correct under threads and asyncio** — context propagates via `contextvars`.
- **Non-blocking delivery from a traced call** — a span's events are handed to a background
  worker, about once a second while the span is open and the rest when it closes, so code inside
  `@trace` never blocks on sink I/O, and a graceful drain at exit means buffered events aren't
  lost. Two things you can do *deliberately* are synchronous:
  a level call with **no open span**, which emits on your own thread, and `flush()`, which by
  definition waits for the drain it asked for.

**The public API is frozen for the whole of `1.x`.** Everything in `log_foundry.__all__`, the
`Sink` protocol, and every shipped sink class **at the import path documented for it below** —
together with the public names those signatures use, such as `GroupIdSource`, `DedupIdSource` and
`Backend` — stays put: nothing is removed, renamed or moved, and no signature changes in a way
that breaks a caller, until `2.0.0`. The import path is part of that promise because it has to
be — no concrete sink is exported from the top level, so `from log_foundry.sinks.sqs import
SQSSink` is the only way to reach one, and a class pinned at a path free to move is not pinned at
all. `1.0.0` is where they last moved; the upgrade note below says which.

Behaviour is not frozen by that promise — a defect is still a defect, and fixing one can change
what a broken path does. The private half is genuinely private: underscore-prefixed modules —
`_lifecycle`, `_fork`, `_diag`, and the `sinks/_*.py` helpers — move without notice.

`1.0.0` was a reliability release rather than a feature release: three audit arcs worked through
the paths where the library could lose an event, fail its caller, block forever, or report health
it could not back up. If you are coming from any `0.x`, read its release notes before you bump —
several of the changes are silent, and they are written against `0.10.1`, the release immediately
before this one:
[`docs/release-notes/v1.0.0.md`](https://github.com/agriffi10/log-forge/blob/v1.0.0/docs/release-notes/v1.0.0.md).
[`CHANGELOG.md`](https://github.com/agriffi10/log-forge/blob/main/CHANGELOG.md) indexes every version.

---

## Requirements

- **Python ≥ 3.12** — the full gate (ruff, mypy, pytest) runs on 3.12 and 3.13 in CI.

## Installation

Published on PyPI as **[`log-foundry`](https://pypi.org/project/log-foundry/)**:

```bash
pip install log-foundry           # core, zero dependencies
pip install 'log-foundry[aws]'    # + boto3 for the SQS/SNS/Kinesis/Firehose sinks
pip install 'log-foundry>=1,<2'   # pin to the frozen API above
```

> **Breaking in `1.0.0`, if you are upgrading from any `0.x`.** Three public shapes changed once,
> in the release that froze the API, because none of them could have been changed afterwards
> without a major version:
>
> - **`health()` and `sink.losses()` return frozen dataclasses**, not `NamedTuple`s. Attribute
>   access (`h.dropped`, `losses.failed`) is unchanged and is the whole contract; `len(h)`,
>   `h[0]` and the four-way `queued, dropped, failed_batches, stopped_reason = health()` now
>   raise `TypeError`. `Health` gains fields, and will gain more — with no positions to
>   preserve, that stops being a breaking change.
> - **`flush()` returns a `FlushResult` and `continue_trace()` a `ContinueResult`**, each truthy
>   or falsy with a `reason` naming *why*. `if lf.flush():` is unchanged; **`lf.flush() is True`
>   is not** — the result is an object. A one-bit return could not grow a reason later without
>   silently changing what `if flush():` means, which is why it moved before the freeze.
> - **`SQSSink`'s injected client is keyword-only** (`SQSSink(queue_url, client=…)`), **`SentrySink`
>   injects through `client=`** rather than the old `sdk` keyword, with no alias, and the sink attribute the
>   library assigns for interruptible backoff is **`log_foundry_stop_signal`**, not
>   `stop_signal` — a prefixed name cannot silently overwrite one your own sink already uses.
>   Since 1.3.0 that event is its own, one per sink:
>   it is set when a shutdown starts,
>   stays set for a delivery after it, and is cleared when `configure()` installs it again.
>
> Those are the three changes of *shape*, and not the three most likely to reach you:
> `log_foundry.sinks.util` was deleted with no alias — the `MemorySink`, `NullSink` and
> `StderrSink` it held are now at `log_foundry.sinks.memory`, `…null` and `…stdout` — and
> several new construction-time refusals land, all of which rank above two of the three above in
> the release notes' own ordering. Read the full list of twenty-two before you upgrade —
> [`docs/release-notes/v1.0.0.md`](https://github.com/agriffi10/log-forge/blob/v1.0.0/docs/release-notes/v1.0.0.md).
>
> `echo`, `message` and `fields` are reserved parameter names on the emitters; pass fields of
> those names through `fields={...}`, which also takes keys that are not Python identifiers.

> **Why `log-foundry`, when the repository is `log-forge`.** The distribution and the import
> package match each other — `pip install log-foundry`, then `import log_foundry`. The project was
> originally called *log-forge*, but PyPI rejects that name as too similar to the unrelated,
> pre-existing [`logforge`](https://pypi.org/project/logforge/) project — its similarity check
> collapses separators, so `log-forge` and `logforge` count as the same name. Rather than keep a
> distribution and an import name that disagreed, everything became `log-foundry` / `log_foundry`
> in `0.2.0`.
>
> If you are still on `0.1.x`, there is no compatibility shim: migrating is a find-and-replace on
> `log_forge` → `log_foundry`; no module moved and no public API changed. A handful of *emitted*
> defaults carry the name and shift with it: `LoggingSink`'s default logger
> (`logging.getLogger("log_foundry")`), `SyslogSink(app_name=…)`, `SplunkHECSink(source=…)`,
> Datadog's `ddsource`, and Sentry's client tag. Override them explicitly if a downstream query
> or dashboard pins the old string.

```python
import log_foundry

print(log_foundry.__version__)     # the installed version
```

To work on the library itself, install from a clone:

```bash
# the version is derived from Git tags, so clone with history (not --depth 1)
poetry self add "poetry-dynamic-versioning[plugin]"   # one-time, resolves the version locally
poetry install --with dev                             # or: pip install -e .
```

### Optional extras

The core is dependency-free. Each sink built on a third-party client lives behind its own extra
(the client is imported lazily, only when you construct that sink, and a missing one is refused
with a `ModuleNotFoundError` naming the extra to install). All other sinks — stdout,
file, SQLite, the stdlib-`logging` bridge, and every HTTP/socket platform sink (Elasticsearch,
Loki, Logstash, Syslog, Datadog, Splunk, New Relic, Honeycomb) — need **no** extra.

| Extra | Installs | Enables |
|---|---|---|
| `aws` | `boto3` | `SQSSink`, `SNSSink`, `KinesisSink`, `FirehoseSink` |
| `sentry` | `sentry-sdk` | `SentrySink` via the SDK (a raw-HTTP fallback works without it) |
| `kafka` | `confluent-kafka` | `KafkaSink` |
| `redis` | `redis` | `RedisStreamsSink`, `RedisListSink` |
| `amqp` | `pika` | `RabbitMQSink` |
| `nats` | `nats-py` | `NATSSink` |
| `gcp-pubsub` | `google-cloud-pubsub` | `GooglePubSubSink` |
| `azure-eventhubs` | `azure-eventhub` | `AzureEventHubsSink` |
| `mongo` | `pymongo` | `MongoDBSink` |
| `postgres` | `psycopg[binary]` | `PostgresSink` |
| `clickhouse` | `clickhouse-connect` | `ClickHouseSink` |

## Quickstart

```python
import log_foundry as lf

# Call once at startup. These values are stamped onto every event.
lf.configure(service="billing-api", version="1.4.2", env="prod")

@lf.trace
def charge(order_id: str) -> int:
    return compute_tax(order_id)

@lf.trace(name="tax.compute", defaults={"component": "tax"})
def compute_tax(order_id: str) -> int:
    return 42

charge("ord_123")
```

With no sink configured, events are written as JSON lines to stdout. The call above emits
four events — a `span.start` / `span.end` pair per function — all sharing one `trace_id`,
with the child span pointing at its parent via `parent_span_id`:

```json
{"timestamp": "2026-07-10T00:57:10.411Z", "level": "INFO", "message": "span.start", "trace_id": "8ab2add1480f8f6a52fe97cd23ae6f36", "span_id": "6aeb63c0eba85bf4", "parent_span_id": "b02197e75f40eb81", "log_id": "754adb40e10c445f9ec9e23a2f3dcbf2", "function": "tax.compute", "service": "billing-api", "version": "1.4.2", "env": "prod", "fields": {"component": "tax"}}
{"timestamp": "2026-07-10T00:57:10.411Z", "level": "INFO", "message": "span.end", "trace_id": "8ab2add1480f8f6a52fe97cd23ae6f36", "span_id": "6aeb63c0eba85bf4", "parent_span_id": "b02197e75f40eb81", "log_id": "3af73c51540848afbeaba9fdf7a9dce8", "function": "tax.compute", "service": "billing-api", "version": "1.4.2", "env": "prod", "fields": {"component": "tax"}, "duration_ms": 0.0233328901231289, "status": "ok"}
{"timestamp": "2026-07-10T00:57:10.411Z", "level": "INFO", "message": "span.start", "trace_id": "8ab2add1480f8f6a52fe97cd23ae6f36", "span_id": "b02197e75f40eb81", "parent_span_id": null, "log_id": "e789f7e5268b46d8b779c9cbcdde8656", "function": "charge", "service": "billing-api", "version": "1.4.2", "env": "prod", "fields": {}}
{"timestamp": "2026-07-10T00:57:10.411Z", "level": "INFO", "message": "span.end", "trace_id": "8ab2add1480f8f6a52fe97cd23ae6f36", "span_id": "b02197e75f40eb81", "parent_span_id": null, "log_id": "8f3dbfcfcf4a45f688c738eefef882b0", "function": "charge", "service": "billing-api", "version": "1.4.2", "env": "prod", "fields": {}, "duration_ms": 0.342666869983077, "status": "ok"}
```

> **Note on ordering:** the child span (`tax.compute`) finishes first, so its events flush
> before the parent's. Correlate by `trace_id` / `parent_span_id`, not by line order.

## How it works

![log-foundry pipeline: a traced call opens a span, gathers events, then closes and hands off to a background worker that batches events and ships them to a sink. Steps 1–4 run on your thread; the worker and sink run on a background thread. Support modules — config, ids, model, context, console — assist every step.](https://raw.githubusercontent.com/agriffi10/log-forge/main/docs/assets/pipeline.svg)

A traced call travels through a small pipeline. The first four steps run on your own thread
and are deliberately fast; the last two run on a background thread so your code never waits on
the destination. That is the traced path. A level call with no **open** span takes the
synchronous route instead, described under
[Flushing and shutdown](#flushing-and-shutdown) — and "open" is the operative word: a task
that outlives its span still sees that span, but it has closed, so the call takes the
synchronous route too.

1. **You call the code** — a `@trace` function, or one of the `debug`/`info`/… emitters.
2. **A span opens** — a record of this one call. It inherits the current trace and parent (see
   below), or starts a fresh trace if nothing is active.
3. **Events gather on the span** — an automatic `span.start`, then any events you emit, held in
   memory rather than written line by line. While the span is open, the background worker takes
   the events you have emitted about once a flush interval (a second by default) and ships them,
   so a long-running call's logs do not wait for it to return. `span.start` stays on the span.
4. **The span closes and hands off** — on return *or* exception, a `span.end` event is added
   (with duration and status), and what the span still holds, `span.start`, `span.end` and any
   events logged since the worker last took from it, is handed to the background worker. This
   hand-off is instant and never blocks; on an exception the original error is re-raised unchanged.
5. **The worker batches** — the worker groups bundles and flushes them together (see below).
6. **The sink ships them out** — `StdoutSink` by default, or `SQSSink` in production.

Supporting this path are a handful of single-concept modules: `config` (the process-wide
`service`/`version`/`env` and the sink), `ids` (trace/span/log ids), `model` (assembles the one
JSON shape), `context` (holds the current span and baggage), and `console` (the optional
instant `echo=` line).

### Building the trace tree

Nested calls form a tree through a stack of open spans kept in a `contextvars` context — the
top of the stack is the "current" span. When a traced function starts, it reads the current
span: if one exists, the new span copies its `trace_id` and records its `span_id` as
`parent_span_id`; if the stack is empty, the new span starts a fresh trace with no parent. The
new span is then pushed, so anything it calls sees *it* as the parent. On exit the span is
popped by restoring the stack to its exact prior state (via a token, not a blind pop), which
stays correct even when code branches into concurrent tasks. Because the stack lives in a
context variable, every asyncio task gets its own isolated copy — so `asyncio.gather` children
share their parent's trace, and baggage set in one task never leaks into a sibling. A new thread
gets a fresh context rather than a copy, so nothing follows it there unless the caller copies one
(as `asyncio.to_thread` does).

### When the worker flushes

The worker is one background thread with a bounded queue in front of it. A closing span drops
what it holds into the queue and returns. About once a flush interval the worker also takes what
every open span has buffered, past its `span.start`, and queues each span's take as a bundle of its
own; that sweep makes the time trigger due, so those events leave within about one interval when
nothing else is waiting. The worker drains the queue into a small pending pile and flushes that
pile to the sink on whichever of two triggers fires first:

- **By count** — once ~10 span bundles have accumulated and nothing more is waiting in the queue
  (note: that's 10 *spans*, and each span carries at least its start/end pair, so a flush is
  usually well over 10 records). All pending bundles are flattened into a single `sink.emit` call.
  **When a backlog is waiting**, the batch keeps growing by whole spans, up to what the sink
  delivered in half a flush interval on its last batch and never past 1,000 events, so a burst
  drains in a few large calls instead of hundreds of small ones. A span's events are never split
  across batches, so a batch of ten spans can still be larger than 1,000 events, as it always
  could. After a batch fails, after a sink change, and in a forked child, the next batch is ten
  spans again until the sink has been measured. None of these sizes is a setting.
- **By time** — once ~1 second has passed since the last flush, so an idle app never holds logs
  indefinitely. (The loop advances its flush timestamp even when idle, so an empty queue sleeps
  quietly instead of busy-spinning.)

A failing `sink.emit` is retried a few times with growing backoff; past that the batch is
abandoned with a counted warning and draining continues — a broken sink degrades logging but
never crashes the worker or the app. If the bounded queue fills completely, new submissions are
dropped (newest-first) and counted rather than blocking your code. On `shutdown()` the worker
stops, sends whatever was queued at that moment in batches by the same rule, answering any
`flush()` marker it meets in queue order, and closes the sink. If a batch is predicted to end
after the `shutdown()` deadline — judged from the longest call the exit has made so far — that
batch and every later one are not attempted: they are counted in `failed_batches` and in
`health().events.batch_lost`, and one stderr line names them, so the exit normally finishes
inside its budget and the sink is closed. The first batch of the exit is always attempted. Once
a batch of the exit has been delivered, each later batch is also held to what that batch's rate
fits in the time left before the deadline, less a 0.1 s margin, so a tight budget hands the sink
fewer events and still closes it, and a healthy sink's batch does not outgrow the time left. The
prediction still assumes no call runs much longer than the sink's recent pace: a first batch that
alone takes longer than the budget, a retry after a call that failed at once, a sink that turns
much slower partway through the exit, or a destination that comes back just before the deadline
after refusing at once can still run past the deadline, and then `shutdown()`
returns at its timeout and leaves the sink open.

**A destination that refuses every send holds `shutdown()` for its whole `timeout`.** When a batch
of the exit still fails after its retries and the sink is one of the library's own that reports
per event (a built-in sink with a `deliver` method, passed to `configure(sink=…)` itself or inside
`FilteringSink` or `TransformSink`), the exit does not give up there: it keeps retrying, with
growing waits, until the `shutdown()` deadline, so a destination that comes back within your
timeout still takes the backlog. The cost is that a destination that is down for good holds
`shutdown(timeout)` for the whole of `timeout`, and the interpreter's exit, which shuts down with
the default, for 30 seconds. It is paid once: every later batch of that exit is then counted and
announced without being tried. In AWS Lambda a handler or extension that calls
`shutdown(timeout)` pays that timeout against a dead destination; a frozen environment never runs
the exit, and `flush()` is unchanged. It does **not** apply to a sink built by
`configure(sink_factory=…)` or placed under `MultiSink`, which keep the 1.x exit (their retries at
once, then counted and announced), so a deployment that follows the gunicorn, uWSGI and Celery
advice under *Forking* (in *Sinks*, below) and uses `sink_factory=` keeps the 1.x exit, while one that calls
`configure()` from gunicorn's `post_fork` hook gets the retry. `KafkaSink` and `GooglePubSubSink`
are built-in sinks like the rest, with one difference in what they retry: a batch a broker that
is down leaves unconfirmed is settled as unknown in one round and never sent again, so that case
gains no wait; but a full local queue (librdkafka's `BufferError`, Pub/Sub's
`FlowControlLimitError`) is retried until the deadline like any refusal, so a long outage that
fills the client's queue makes the exit wait its full timeout. The retry does not apply to a sink
of your own or a subclass of a built-in one, or to `shutdown(timeout=None)`, which has no
deadline to retry until and keeps the 1.x exit. If your
exit cannot afford the wait, pass `shutdown()` a shorter `timeout`.

When the exit first starts retrying past its budget it writes one line to stderr at once,
`log-foundry: retrying N event(s) to <Sink> until the shutdown() deadline, X.Xs away` (with
`; M submission(s) still queued` when more is waiting). It reports what is pending, not a loss:
the lines that settle the batch later carry the counts. **A supervisor whose stop grace is shorter
than `timeout` cuts the drain short** — `docker stop` sends `SIGKILL` after 10 s, against the 30 s
the interpreter's exit waits — and then that pending line is the only record of what was still
held. Pass `shutdown(timeout)` a value below your supervisor's grace (for `docker stop`, under
10 s) so the exit ends, and counts what it lost, before the kill.

Once one batch
of the exit has been abandoned, the stderr lines a sink writes for each later batch are folded:
each distinct line is written once more at the end of the exit, with its summed count and
`; <k> line(s) folded at exit`, so a sink that died while the process ran writes a few lines at
exit rather than one per batch. The worker's own lines are never folded.

Both triggers can be pre-empted: `flush()` puts a marker in the queue and the worker emits the
pending pile the moment it reaches it, ignoring the count and time triggers. Because the queue
is FIFO, everything submitted before the call is necessarily ahead of that marker — which is
exactly why the guarantee is "events submitted before this call", together with what the call
itself swept from open spans just before it queued the marker, and why concurrent submissions
from other threads may or may not be included.

**`flush()` also empties the sink's own client buffer**, when the sink has one. A sink that
buffers in a driver rather than writing through — `SentrySink` hands to the SDK's background
transport — used to be unreachable this way, so `flush()` could return truthy with events sitting
in a client. If that client cannot be emptied the result is falsy with `reason="sink-flush"`, which
is distinct from `"abandoned"`: the events are past this library and inside a driver. `KafkaSink`
and `GooglePubSubSink` hand each message to a client that sends it later, but each batch waits for
the client's report on every message it handed over before it returns, so their `flush()` hook
has nothing left to wait for and never makes the result falsy (*Queue & stream*, below). A **custom sink** that
buffers should implement `flush()` — it is optional, probed by name, and a sink without one is
unaffected.

**`flush()` also sweeps the spans that are still open**, so an in-span event does not have to wait
for its span to close to be delivered. The span stays open and usable afterwards: its events go
now and its `span.end` arrives later, in its own batch. Two consequences worth knowing. Your own
spans (the ones open where you call `flush()`) ship whole, and their boundary events swept this
way carry the baggage as of the **flush** rather than as of the close, since that completion has
to happen before they leave. And the sweep reaches **every** open span in the process, including
other threads' and tasks': for those it ships what they have buffered and leaves `span.start` on
the span, so it still carries the span's final baggage when the span closes. A span's events can
therefore reach the sink in several batches, with `span.start` and `span.end` last.

## Usage

### `configure(...)`

Set process-wide settings once at startup. Every argument is keyword-only and optional;
repeated calls **compose** (only what you pass is applied) rather than reset.

```python
lf.configure(
    service="billing-api",     # stamped as "service" on every event
    version="1.4.2",           # stamped as "version"
    env="prod",                # stamped as "env"
    sink=MyCustomSink(),       # defaults to StdoutSink if never set
    defaults={"region": "us-east-1"},  # base fields merged into every event's "fields"
)
```

If you never set a `sink`, the first decorated call falls back to `StdoutSink()`, so `@trace`
works with zero configuration.

**Passing `sink=` after logging has started swaps the live destination.** The background worker
captures its sink when it is built, so a later `configure(sink=...)` has to do more than update
what `get_config()` reports — otherwise the config and the behaviour disagree silently, which is
what it used to do. The swap drains everything submitted so far to the **previous** sink, closes
it, and points the worker at the new one:

```python
lf.configure(sink=StdoutSink())
do_some_work()                       # these events go to stdout

lf.configure(sink=SQSSink(queue_url=QUEUE_URL))
do_some_more_work()                  # these go to SQS; the earlier ones were drained to stdout
```

The drain is bounded at 5 s. If it cannot be confirmed in that time the swap still takes effect —
you asked for that sink — but the previous sink is left **open** rather than closed, because the
drain thread may still be inside its `emit`, and `health().incomplete_swaps` records it. Passing
the sink that is already live is a no-op: no drain, no close. The previous sink **is** closed,
and handing it back to a later call raises `ValueError`: build a new sink, or pass
`sink_factory=` to build one in each process. A sink the new one still holds is not closed, and
can be handed back.
Adding a destination beside a sink, `configure(sink=MultiSink(file, other))` after
`configure(sink=file)`, closes nothing, and dropping it again with `configure(sink=file)` closes
`other` only; `file` is closed once, at `shutdown()`, at exit, or by a later call whose sink no
longer holds it.

The 5 s covers the **whole** call — both drains and the previous sink's `close()`. `Sink.close()`
takes no timeout of its own — though `KafkaSink` bounds its own flush at `flush_timeout=10.0` —
so that close runs on its own daemon thread and is joined
for whatever is left of the budget. A hung `close()` therefore costs you the budget, once, and the close carries on in the
background afterwards.

Nothing is *reported* when that join expires — a slow close is not a failed swap, and a counter
that could not tell the two apart would be worse than none. What you get instead is a live
reading: `health().closing_sinks` is how many swapped-out sinks are inside `close()` at the moment
you ask. Non-zero once is a swap in progress; non-zero every time you look is a destination that
is not coming back, still holding its resources.

**What happens to that background close when the process exits.** The exit is not just one call to
`shutdown()`. It runs the same drain, which drains the live sink and, unless its timeout expires
first, closes it (a forked child does not close a sink it inherited, as the end of this section
says), and then closes, once, each sink you passed to `configure(sink=…)` that never received an
event; `shutdown()` alone never closes those. It then gives any still-running swapped-out close a
short grace — 2 s, per call, carved from that call's own timeout — to finish. The same 2 s also
bounds its wait for another thread's log call outside a span, or the sink flush `flush()` makes,
that is still inside a sink it is about to close: the exit waits for that call to end, then closes
the sink even if the thread is inside it again, so a daemon thread still logging outside a span at
exit may write to a closed sink. A close that was merely slow completes. One that is genuinely stuck
is abandoned there, and **its own buffered data is lost**: for a sink whose `close()` still pushes a
client buffer, like `KafkaSink.close()` flushing the producer, that is whatever the producer still
held, messages a batch already counted as may-have-landed when its wait for their reports ran out.
`health().closing_sinks` is the only warning you get, which is why it is worth watching.

The closer runs as a daemon thread deliberately. A non-daemon one is worse: CPython joins
non-daemon threads **before** running `atexit`, so a single stuck `close()` would stop the exit
drain from ever running — the live sink never drained, and your own `atexit` handlers never run
either. The grace is what recovers the slow-close case that the daemon flag alone would lose.

`configure()` is still a startup call. Two threads passing `sink=` (or `sink_factory=`) at once
are safe: the calls run one after the other, whichever runs second wins both `get_config()` and
delivery, and the wait for the first comes out of the second's own swap budget. A span finishing
on another thread mid-swap may still land on either sink. The library closes every sink you
pass here once: one that receives events by the `configure()` that replaces it, by `shutdown()`
or at exit, and one of the library's own that never does only at exit, never by `shutdown()`,
however many swaps are outstanding and whatever races the call (SPEC-045, SPEC-112). **A sink of
your own class that never receives an event is not closed at exit: close it yourself.** Neither
is a sink of the library's that holds one of yours, or holds a sink through a `weakref.proxy`,
nor a `CallbackSink` whose `on_close` you supplied, nor a library sink over a client, producer or
connection you passed it, which the exit treats as yours, since several such sinks flush or commit
on it as they close. And once the library has closed, in
this process, a sink whose close is not entirely the library's (any of those), or while one it
delivers to is alive, the exit closes none of these, since that sink's `close()` may have reached
one of them where the library cannot see. If you close one of the
library's sinks yourself and never log to it, the exit skips it where the sink can show it is
closed (`FileSink`, `SQLiteSink` and the other sinks that release a transport), and otherwise
closes it again (a `MemorySink`, `StdoutSink`, `NATSSink`, the HTTP and cloud sinks, a wrapper),
which for a `StdoutSink` over a stream you closed writes one absorbed-failure line. There are three further exceptions, described
elsewhere: a `shutdown()` or exit drain that runs out of time while the drain thread is still inside
the sink leaves it open (*When the worker flushes*), and it is closed only if a later `shutdown()`,
sink change or the exit finds that thread ended; a forked child does not close a sink it inherited
(*Forking*, under *Sinks*); and a sink held by a wrapper of your own whose `close()` leaves it alone
is left unclosed where the library first delivers to it after a `configure()` installing that
wrapper has read what it holds (*Leave the member's close out of your wrapper's `close()`*, under
*Sinks*). A fourth is described nowhere else: an `atexit` handler of yours that runs after the
library's own exit handler finds every sink the library closed at exit already closed — one that
took events, and one you passed here and never logged to — so what it logs there may be refused,
counted and announced, and the sink is not closed again. And since 1.3.2 a sink a log outside a span
is inside is not closed under it (a log that reaches the sink just after a `shutdown()` took it
can still overlap that close, and the sink is closed again after its write), which leaves five
shapes: a `shutdown()` or `configure(sink=…)`
made from a sink's own `emit`, stop-signal setter or `flush()` leaves that sink to a later
`shutdown()` or the exit (make the call from outside the sink's code); a `shutdown()` that still
finds another thread logging to a sink outside a span once its 2 s grace is spent leaves it to a
later call or the exit, so a frozen serverless process never closes it (stop such threads, or log
inside a span, before `shutdown()`); a sink you first log to from inside a `close()` that
`shutdown()`'s last pass runs is left to a later call (call `shutdown()` again); the exit closes a
sink a daemon thread is still logging to outside a span, and that write lands on a closed sink (stop
such threads first); and an exception raised from a signal handler at the wrong instant can leave a
sink only the exit closes. A sink can be closed more than once:
after it takes events again following a close, as when it is logged to after `shutdown()`; and,
where a wrapper of your own closes a sink it holds that the library also writes, once by your
wrapper and once by the library after it, in sequence, with nothing written between. The
protocol's idempotent `close()` absorbs each of these. A shipped sink that never
receives an event, such as an unused `FileSink`, is closed at exit; close it yourself where the
process is frozen rather than exited, which never runs the exit, where it sits beneath a wrapper
of your own whose `close()` leaves it alone, or where a sink of your own class is in use, as
above. The guarantee is
about closes, not about buffers — an event still in flight when a `configure()` lands can arrive at
a sink whose close has already run, and nothing owes that sink another.

### `@trace`

Decorate a function, sync or async. Usable bare or with arguments:

```python
@lf.trace                                  # span name = func.__qualname__
def handler(): ...

@lf.trace(name="checkout", defaults={"component": "cart"})
def process(): ...
```

- `name` — override the span name (defaults to the function's `__qualname__`; a callable with
  none — a `functools.partial`, a callable instance — is named after its type).
- `defaults` — per-decorator fields merged into every event this span emits.

`@trace` refuses at decoration what it cannot trace, with a `TypeError` naming the function:
a `@classmethod` or `@staticmethod` written *below* it (put them above), a bare string
(`@trace("checkout")` meant `@trace(name="checkout")`), anything not callable, and a
**generator function** (sync or async, including one behind `@contextmanager`, `@lru_cache` or
any `functools.wraps` wrapper) — its body runs after the wrapper has returned, so the span would
close before it started. Trace the consumer instead: the function that iterates it.

The **outermost** decorated call starts a new trace; every nested decorated call becomes a
child span within it. On an exception, the decorator records `status="error"` plus an `error`
sub-document carrying the exception's type, module, message and formatted stack, then
**re-raises the original exception unchanged** — it never swallows errors.

**Async is supported.** Apply `@trace` to an `async def` and it traces the coroutine's actual
run — the span opens when the coroutine starts and closes when the awaits complete, not when the
coroutine object is created. `contextvars` keeps the trace correct across `await` points and
concurrent tasks: children awaited under one parent (e.g. via `asyncio.gather`) share the
parent's `trace_id` and link to its `span_id`, and baggage set in one task never leaks into a
sibling. A cancelled coroutine is recorded as `status="error"` and the `CancelledError` re-raised.

```python
@lf.trace
async def fetch(user_id: int) -> dict:
    lf.info("fetching", user_id=user_id)
    return await load(user_id)

@lf.trace
async def load(user_id: int) -> dict:
    ...

await fetch(4127)   # one trace_id; load's parent_span_id == fetch's span_id
```

### Logging inside a span

Emit your own structured events from inside a decorated call with the level functions
`debug` / `info` / `warning` / `error` / `critical`. Each appends one event to the current
span, so the whole call's logs flush together and share its `trace_id` / `span_id`. Keyword
arguments land in the event's `fields` — except the three reserved names below; the function
name is captured, but arguments and return values never are.

```python
@lf.trace
def process_payment(user_id: int) -> str:
    lf.set_baggage(request_id="req-123")     # rides every event emitted below, in this trace
    lf.info("charging card", user_id=user_id)
    lf.info("payment complete", echo=True)   # also printed to the console, immediately
    return "ok"
```

- **`set_baggage(**kv)`** — attach trace-scoped context that is merged into the `fields` of
  every subsequent event in the same execution flow. Precedence, lowest to highest: config
  `defaults` → span `defaults` → baggage → per-call fields (`fields=` first, then `**kwargs`
  over it). **Trace-scoped means it ends
  with the trace:** when the outermost `@trace` call returns *or raises*, the baggage in effect
  before it is restored, so one request's keys do not reach the next request's events. Nested
  calls do not reset — baggage set three calls deep stays visible to its parent and to the
  siblings after it. Set with no span open it becomes a process-level default that later traces
  inherit and restore to (`configure(defaults=...)` is the better tool for that) — and a process
  that logs *without* `@trace` has no root span to release anything, so it needs
  [`reset_context()`](#clearing-context-in-a-long-lived-process).
- **`echo=True`** — *additionally* write a human-readable `LEVEL   message` line to the console
  (`sys.stderr` by default), synchronously, without waiting for the async flush. The event
  still rides the normal pipeline to the sink — echo never redirects. A console that has gone
  away for good (a broken pipe, a closed stream) is announced once and echo is switched off for
  the rest of the process; any other console fault is announced on a throttle.
- **`fields={...}`** — the escape hatch. `message`, `echo` and `fields` are **reserved**: they
  are parameters, so `info("x", echo="the payload we echoed back")` would switch on the console
  line instead of recording a field. Pass them — and any key that is not a Python identifier —
  through `fields=`:

  ```python
  lf.info("proxied", fields={"echo": "the payload we echoed back", "content-type": "text/json"})
  ```

  It reaches its own name too (`fields={"fields": ...}`), so every reserved word has exactly one
  route through. A key given both ways takes the keyword's value, since `**kwargs` is what you
  wrote at the call site and `fields=` is usually a mapping built elsewhere.
- **Orphan logs** — a level call made with no **open** span is not dropped: it emits a standalone
  one-event span with a fresh `trace_id`, flushed straight to the sink.

### Continuing a trace across processes

A trace stops at the process boundary: `@trace` mints a fresh `trace_id` whenever no span is
open, so two processes cooperating on one logical operation produce two unrelated traces. Pass
the context across and they join up. Nothing here is serverless-specific — the same two calls
join an HTTP client to its server, or a Celery caller to its worker.

**The producer publishes where it is:**

```python
@lf.trace
def enqueue_check(location: str) -> None:
    sqs.send_message(
        QueueUrl=QUEUE_URL,
        MessageBody=json.dumps({
            "location": location,
            "traceparent": lf.current_traceparent(),      # "00-<trace_id>-<span_id>-01"
            "baggage": lf.current_baggage_header(),       # "request_id=req-123,tenant=acme"
        }),
    )
```

**The consumer adopts it — one line, and make it the first line.** On the entry point's first
line it always applies, because nothing has been logged yet. Called after the root span has
logged, it can be refused, and the verdict depends on timing: about once a flush interval the
worker takes the span's buffered events, and any `flush()` on any thread does the same, and once
those events have left under the old trace id the span cannot be re-parented without splitting it
across two traces. So the later the call, the likelier the refusal, and once any `flush()` has
run after the log it is certain. A refused call returns `reason="rejected"`, and its stderr line
says "the current span's events have already been handed to the worker; trace context refused".

```python
@lf.trace
def _handler(event, context):
    lf.continue_trace(event.get("traceparent"), baggage=event.get("baggage"))
    lf.info("inspecting")          # same trace_id as the producer; parent is its span
    return inspect(event)


def handler(event, context):       # the entry point, deliberately not decorated
    try:
        return _handler(event, context)
    finally:
        lf.flush()                 # the span has closed, so its events are drained
```

`flush()` works either side of the traced function. Putting it outside, as above, is still the
clearer shape — the span has closed, so there is nothing to reason about. But a `flush()`
*inside* an open span is no longer a mistake: it sweeps every open span, hands their buffered
events to the worker and drains them, leaving the spans open. When the queue is full, other
threads' spans keep their events for the next sweep or their close. It does not
deliver a `span.end` that has not happened yet. Before `1.0.0` a flush inside a span swept
nothing, and this recipe with the `flush()` moved into the traced function delivered **nothing**
with every counter clean.

| Call | Does |
|---|---|
| `continue_trace(traceparent=None, *, trace_id=None, parent_span_id=None, baggage=None)` | Adopt an inbound context. Returns a `ContinueResult`: truthy if adopted, else falsy with `reason` of `"nothing-supplied"` or `"rejected"`. The verdict is about the **trace context** — `baggage=` is merged independently and does not make it truthy. Never raises. |
| `current_traceparent()` | This span as a W3C `traceparent` string, or `None` if no span is active. |
| `current_trace_context()` | `(trace_id, span_id)`, for when moving two fields beats moving a string. |
| `current_baggage_header()` | Current baggage in W3C `baggage` format (`""` when empty). Each value is coerced as an event's fields are, then rendered as text, so a `datetime` arrives in ISO form, a dict as its repr with its contents coerced, and a value nothing can render as `<unserializable: Type>`. The header is capped at 8192 bytes, the size the receiving parser accepts, by whole members in order: the first member that does not fit ends it, a member with an empty key is left out, and a drop is announced on stderr as a count. Never raises. |
| `get_baggage()` | Current baggage as a `dict`. A shallow copy — rebinding a key does not reach the library, but a nested mutable value is shared. |
| `reset_context()` | Clear baggage and any adopted context. `@trace` users do not need it. Never raises. |

Details worth knowing:

- **Call `continue_trace()` on the first line.** `@trace` opens the handler's span *before* the
  body runs, so the call re-parents that span in place and rewrites the events it has already
  buffered. A child span that already finished has been handed to the worker and can no longer
  be moved.
- **Only a root span is re-parented.** A nested span already belongs to an in-process trace, and
  moving it would sever it from its own parent. The adopted context still applies to the next
  root span opened in that context.
- **Your `span_id` is never overwritten.** The adopting span keeps its own identity and takes the
  inbound span as its `parent_span_id` — otherwise two processes would share a span id.
- **`parent_span_id` may be omitted.** With only `trace_id` you join the trace as another root,
  which beats being in a fresh trace when you know the trace but not the specific parent.
- **Inbound context is untrusted and validated strictly** — 32/16 lowercase hex, all-zero ids
  rejected, higher `traceparent` versions accepted per the W3C forward-compatibility rule.
  Anything unusable is ignored with a single bounded warning on stderr and a fresh trace is
  minted; a malformed id never reaches the event stream. Adopting a context grants **nothing**
  — it selects a correlation id and confers no authority.
- **Baggage fails independently of the trace.** A malformed `baggage` header is skipped with a
  warning while the trace is still adopted: losing correlating fields is bad, losing the trace
  join because one field was malformed is worse. Headers over 8192 bytes are rejected. Values
  are percent-encoded, so `,` `=` and non-ASCII round-trip; non-string values are coerced as an
  event's fields are and then serialized with `str()`, so a dict arrives as its repr with its
  contents coerced. The outbound header is capped at 8192 bytes by whole members.
- **An adopted context is consumed by one root span.** It applies to the next root span opened
  and does not survive it, so the invocation after it starts a fresh trace unless it adopts
  again. That is what stops a warm container from logging every later invocation into the first
  caller's trace. A batch that fans out to several *sibling* root spans therefore needs one
  `continue_trace()` per item — or, better, one `@trace` entry point so the items are nested
  spans of a single trace.
- **Sampling is not honoured.** `traceparent`'s flags byte is parsed and ignored, and outbound
  is always `01`: this library records every span, so respecting another system's sampling
  decision would mean dropping them.

#### Clearing context in a long-lived process

`@trace` releases both baggage and the adopted context when the outermost decorated call returns
or raises, so **most callers never need `reset_context()`**. It exists for the two cases where no
root-span exit releases them in *your* context:

```python
lf.reset_context()      # clears baggage *and* any adopted trace context
```

- **You use the emitters without `@trace`.** An orphan log opens no span, so nothing releases
  what `set_baggage()` or `continue_trace()` set. In a process that reuses one thread across
  requests — the main thread, a pooled worker, a warm Lambda container — that state reaches the
  next request. Call `reset_context()` when a unit of work ends. (An orphan log never joins an
  adopted trace either: it mints its own `trace_id`, and the adoption simply waits to claim the
  next root span, whenever one happens to run.)
- **You adopt outside the span and dispatch into a task.** The release runs in whichever
  context the root span's `finally` runs in, so `continue_trace()` here followed by
  `asyncio.run(main())` clears the adoption in the task's copy of the context while this one
  keeps it. `contextvars` has no way to write back to a parent context, so clear it yourself.
  Adopting on the entry point's first line — the documented placement — is inside the span and
  needs nothing.

It clears rather than restores: a process-level baggage default set before any span is erased
too — permanently when you call it outside a span. Prefer that. Called *inside* a span it also
empties the `span.start` / `span.end` events of baggage, because those are stamped with the
span's *final* baggage at close, and that span's exit then restores the pre-span baggage anyway,
undoing the erasure. It never raises.

### Sinks

A **sink** is the swappable output transport — any object satisfying the `Sink` protocol. It
receives already-built, batched event dicts and knows nothing about spans or context:

```
emit(batch: list[dict[str, object]]) -> None
close() -> None
```

Satisfy it **structurally** — any object with those two methods is a sink, and every sink shipped
here is one. You do not need to inherit. If you prefer to, `from log_foundry import Sink` gives you
the protocol to annotate against or subclass; both methods are abstract, so a subclass that
misspells `emit` fails at construction rather than silently accepting every batch and delivering
nothing.

Wire one up by passing an instance to `configure(sink=...)`; if you never do, the first decorated
call falls back to `StdoutSink()`. The **protocol** is a top-level export, alongside
`SinkDeliveryError`, `SinkLosses`, `read_losses` and `flush_sink` — the last two being the probes
a wrapper sink needs to ask a child for its losses and to push its client-side buffer — the
optional per-event contract `Outcome`, `Verdict`, `SinkCounters`, its probe `read_deliver` and
its adapter `emit_via_deliver` (also importable from `log_foundry.sinks.verdict`; see *Reporting
per event* below), plus the
two default bounds, `DEFAULT_SHUTDOWN_TIMEOUT` and `DEFAULT_SWAP_TIMEOUT`. The
**concrete sinks** are not exported, so import each from its own module, e.g.
`from log_foundry.sinks.sqs import SQSSink`.

**Construct `SinkLosses` with keywords**, as the example below does. The public dataclasses are
keyword-only from `1.0.0`, so a positional `SinkLosses(0, 3)` raises `TypeError` — and it raises
*inside* your `losses()`, where `read_losses` deliberately swallows it so a broken reporter cannot
take `health()` down. The symptom is not an error: your sink's loss reporting silently becomes
`None`.

A few conventions hold across every sink below:

- **Extras.** The core is dependency-free. A sink built on a third-party client sits behind the
  optional extra named in its table (blank = zero-dependency, stdlib only); the client is imported
  lazily, so `import log_foundry.sinks.<x>` never fails for a missing dependency — only *constructing*
  the sink without an injected client does, and `AzureEventHubsSink` with one, since it builds every
  event from the extra's own class. See [Optional extras](#optional-extras).
- **Injection.** Sinks backed by an external resource accept an injected client/connection/stream
  (`client=`, `connection=`, `producer=`, `stream=`, `opener=`) for testing or bespoke configuration.
  An option the sink would build its client from (`url=`, `dsn=`, `uri=`, a connect timeout), passed
  beside an injected `client=`, `producer=` or `connection=`, is a `ValueError` at construction,
  since nothing would read it; `SQLiteSink`'s required `database` is the one exception.
  The tables show the destination-defining arguments only; sinks that retry also take `max_retries`.
- **Ownership.** A sink's `close()` closes a resource the sink opened itself, except that the four
  AWS sinks and `GooglePubSubSink` never close the client they build, and `KafkaSink` flushes the
  producer it builds without closing it. It leaves an injected one open for you to manage:
  `KafkaSink`, `SentrySink` and the stream sinks flush it, and `PostgresSink` and `SQLiteSink`
  commit on it, and no sink closes it. When the library calls a sink's `close()`,
  and when it may not, is under *`configure(...)`* above.
- **Forking.** A forked child repairs the library automatically — it rebuilds the worker so it keeps
  delivering, re-initialises every lock (without which the child's *first* log call can deadlock),
  and re-opens any file it inherited, leaving unwritten whatever the parent still had pending, so
  the parent's bytes are not written twice.
  What it does **not** do is give the child a sink of its own: the child inherits the same object, so
  one socket, one SQLite handle or one file is now written by two processes. It will generally not
  be *closed* by both — the library records which process it was handed each sink in, and a child
  refuses to close one it inherited — but a shared connection is still a shared connection, and
  there are two exceptions below.
  **Under gunicorn, uWSGI or Celery, build a connection-holding sink in the worker process.** The
  simplest way is `configure(sink_factory=lambda: LogstashSink(host="logs", port=5000))` in the
  master: the library calls the factory on the first event each process sends, never in the master
  unless it logs and never in the fork handler, so every worker opens and closes its own
  connection. The factory must build a new sink on each call. Otherwise call `configure()` from
  gunicorn's `post_fork` hook rather than under preload, and don't log from the master. Reconfiguring in the child is harmless **for a sink the library was handed in this
  process** — but if the master *built* a connection sink and never called `configure()` with it,
  a child that then does is the first process to hand it over, so it owns it and closes it at exit.
  That is the one case the record cannot decide, and it is the case this advice avoids. A master
  that must log should use a
  sink whose `close()` costs nothing to share, such as `StdoutSink` or `FileSink`. A sink you wrote
  yourself is repaired only if it subclasses `Sink` or a shipped sink; one that satisfies the
  protocol structurally is outside the repair, along with any third-party client's own locks and
  buffers — except that every live `SinkCounters` is repaired, so an engine sink of your own never
  hangs a child on its counters, however it is held. A library sink inside a wrapper of your own is
  repaired too, within a bound on how far the child reads, unless your wrapper holds it only through
  a bound method or a closure. The second exception: if you subclass a shipped sink **and add a transport of your
  own**, override `reacquire_after_fork()` — inheriting it claims the whole object on the strength
  of re-opening only the part the parent class knows about, after which the child *will* close
  your connection.
- **Never crashes the app.** A broken destination degrades logging and nothing more. A sink that
  delivered *part* of a batch counts what it lost (`.failed`, `.dropped_oversized`,
  `.dropped_unadjudicated`, …) and returns, since retrying would re-deliver what already landed.
  A sink that delivered **none** of it raises instead (a sink on the delivery engine, such as the
  HTTP family, reports its run failed), so the worker's bounded retry engages for whatever can
  still land and `health().failed_batches` records the loss. A resend can duplicate an event only
  when the sink cannot tell whether an earlier send landed it — a reply lost to a timeout or a
  dropped connection, which a destination may have stored — and the shipped sinks, a core-mode
  `NATSSink` excepted, count each such resend their delivery engine makes in
  `health().sink.resent`, as an upper bound, and say so once per batch on stderr
  (`log-foundry: resent <n> event(s) a lost
  reply may have landed; they may be duplicated; <Sink>`). Some copies go uncounted; the
  `health()` section below says which. Four
  cases are excepted, each because a retry would be wrong rather than merely futile: an oversized
  event (it can never fit), a response or delivery report the sink could not adjudicate, or a
  write it cannot confirm (it cannot prove nothing landed), an SQS or SNS sender fault (a
  byte-identical re-send can only fail again), and an event the Sentry SDK discarded (a re-send
  would be sampled or filtered again). Within a
  sink, only a failure its driver documents as transient — a dropped connection, a timeout, a
  throttle — is retried; anything else, a `TypeError` from your own client or a value the server
  refuses, is counted and announced at its first attempt, and the batch still raises if nothing
  landed. Either way the exception never reaches your code — inside a span the worker catches it, and on the orphan path
  (`log_foundry.info(...)` outside any span, which emits synchronously) the emitter does.

#### Built-in, zero-dependency

| Sink | Import from | Configure |
|---|---|---|
| `StdoutSink` | `log_foundry.sinks.stdout` | `StdoutSink(stream=None)` — one JSON line per event; `None` resolves to `sys.stdout` **at construction** and is not re-read per write. The zero-config default |
| `StderrSink` | `log_foundry.sinks.stdout` | `StderrSink(stream=None)` — same, resolving to `sys.stderr` (twelve-factor) |
| `NullSink` | `log_foundry.sinks.null` | `NullSink()` — discard everything; `.dropped` counts events |
| `MemorySink` | `log_foundry.sinks.memory` | `MemorySink(maxlen=None)` — collect into `.events` (a bounded ring when `maxlen` is set) |

```python
from log_foundry.sinks.stdout import StdoutSink
lf.configure(sink=StdoutSink())          # explicit; also the zero-config default
```

#### Composition & adapters (zero-dependency)

`configure(sink=...)` takes a single sink, so compose these to filter, reshape, fan out, or bridge
to a plain callable.

| Sink | Import from | Configure |
|---|---|---|
| `MultiSink` | `log_foundry.sinks.multi` | `MultiSink(*sinks)` — forward each batch to every child; a failing child is isolated and counted on `.failed`, unless *every* child failed, which re-raises |
| `FilteringSink` | `log_foundry.sinks.filtering` | `FilteringSink(inner, *, predicate=None, min_level=None)` — forward only events passing `predicate` and/or at/above `min_level` |
| `TransformSink` | `log_foundry.sinks.transform` | `TransformSink(inner, fn)` — map each event through `fn` before forwarding; return `None` to drop one |
| `CallbackSink` | `log_foundry.sinks.callback` | `CallbackSink(fn, *, on_close=None)` — hand each batch to any callable |

```python
from log_foundry.sinks.multi import MultiSink
from log_foundry.sinks.filtering import FilteringSink
from log_foundry.sinks.stdout import StdoutSink
from log_foundry.sinks.sqs import SQSSink

lf.configure(sink=MultiSink(
    StdoutSink(),                                                    # echo everything locally
    FilteringSink(SQSSink(queue_url="…"), min_level="WARNING"),      # only WARNING+ to SQS
))
```

`min_level` is one of `DEBUG`/`INFO`/`WARNING`/`ERROR`/`CRITICAL` (case-insensitive); an event whose
level is unknown or missing fails open (is forwarded).

**Wrapping a sink that reports per event.** When the sink inside `FilteringSink` or `TransformSink`
offers `deliver`, as the HTTP family, `SyslogSink`, `FileSink`, `RotatingFileSink` and the SDK
and driver sinks do, the wrapper offers it too. The
library then retries the wrapped sink exactly as it would retry that sink configured alone: the
same number of attempts, its own `max_retries` and `max_retry_after`, and only the events that can
still land. The wrapped sink's losses are reported where they would be alone, and the wrapper adds
only the events your own code failed on. Each wrapper copies the inner sink's `max_retries` and
`max_retry_after` as read-only attributes when it is built, so set them on the inner sink. Within one
delivery a `TransformSink` runs your function once per event, however many retries the delivery
makes, and a `FilteringSink` asks your predicate once per event, sending a retry of an event it
forwarded without asking again. A transform with side effects, or a predicate that keeps state
(dedupe, rate limit, sampling), sees fewer calls than it did when the worker resent whole batches. If your predicate or function raises on **every** event of a batch, the batch is tried
once and counted as failed, not retried. Your first exception is still what a direct `emit`
raises. Whenever your code raises during such a delivery, the wrapper writes one stderr line for
that attempt naming its class and the exception's type, never its message
(`absorbed a failure while filtering a batch (ValueError); …`). `LogstashSink` passes its HTTP or
socket backend's verdict through unchanged. `MultiSink` still calls each child's `emit`, so a child
that reports per event retries inside the one fan-out call.

#### Standard-library `logging` bridge (zero-dependency)

| Sink | Import from | Configure |
|---|---|---|
| `LoggingSink` | `log_foundry.sinks.logging_sink` | `LoggingSink(logger=None, *, default_level="INFO")` — emit each event as a `logging.LogRecord` |

Hands every event to a `logging.Logger` (default `logging.getLogger("log_foundry")`) so your existing
handlers, formatters, and `logging.config` apply. Identity fields and the nested `fields` are
attached to each record; the sink never configures or tears down logging itself.

#### Local file & embedded (zero-dependency)

| Sink | Import from | Configure |
|---|---|---|
| `FileSink` | `log_foundry.sinks.file` | `FileSink(path, *, encoding="utf-8")` — append NDJSON to one file |
| `RotatingFileSink` | `log_foundry.sinks.file` | `RotatingFileSink(path, *, max_bytes=0, backup_count=1, when=None, interval=1)` — rotate by size and/or time, keeping `backup_count` numbered backups. **`backup_count=0` truncates**: every event since the last rotation is destroyed. The default keeps one generation, costing 2 × `max_bytes` on disk under a size trigger, or one full rollover period under a time-only one — and `max_bytes` defaults to `0`, which bounds nothing |
| `SQLiteSink` | `log_foundry.sinks.sqlite` | `SQLiteSink(database, *, table="log_events", create_table=True)` — batch-insert into an embedded SQLite DB |

`RotatingFileSink`'s time trigger uses a `when` unit code — `"S"`/`"M"`/`"H"`/`"D"` — times `interval`
(either trigger, or both, can be enabled). `SQLiteSink` stores each event as full JSON plus projected
`log_id`/`trace_id`/`span_id`/`timestamp`/`level`/`function` columns; pass `create_table=False` when
you provision the table yourself.

```python
from log_foundry.sinks.file import RotatingFileSink
lf.configure(sink=RotatingFileSink("app.log.jsonl", max_bytes=10_000_000, backup_count=5))
```

#### HTTP & self-hosted platforms (zero-dependency)

All build on `HTTPSink` (stdlib `urllib`): they POST batches with bounded `429`/`5xx` retry
(honoring `Retry-After`) — `OTLPSink` alone retries OTLP's own set, `429`/`502`/`503`/`504`, and
abandons a `500` on the first request — and need **no** extra. Each offers `deliver`, so the
library's delivery engine runs the retries: every chunk of a batch goes in one request, and a
retry carries only the chunks that failed retryably, never one that landed or was refused for good
(a `4xx`, or a record the destination's `2xx` rejected), which is sent once. One wait covers every
chunk of a round, and the batch keeps `max_retries + 1` attempts per worker attempt, as before. On the specialized sinks, `**http_kwargs` forwards
to `HTTPSink` (`headers=`, `auth=`, `gzip=`, `timeout=`, `max_retries=`, `max_retry_after=`,
`max_batch_count=`, `max_batch_bytes=`, `opener=`).

Each sink **re-chunks** a batch to its destination's limits, so one large `emit` — a backlog
batch of up to 1,000 events, for instance — becomes several requests the destination will
accept rather than one it rejects whole. Every subclass sets its own defaults from its vendor's
documentation where there is one; override with `max_batch_count=` / `max_batch_bytes=`. An event
too large to be sent on its own is dropped and counted in `health().sink.dropped`.

| Sink | `max_batch_count` | `max_batch_bytes` | Where the figure comes from |
|---|---|---|---|
| `DatadogSink` | 1,000 | 5,000,000 | both documented by Datadog for the logs intake |
| `NewRelicSink` | 1,000 | 1,000,000 | the Log API's documented 1 MB (10⁶ bytes) per POST |
| `HoneycombSink` | 1,000 | 1,000,000 | Honeycomb's documented 1 MB of uncompressed JSON |
| `ElasticsearchSink` / `OpenSearchSink` | 1,000 | 10,000,000 | chosen below the documented 100 MB `http.max_content_length` |
| `LokiSink` | 1,000 | 4,000,000 | chosen; Loki's own cap is an operator-tunable server setting |
| `SplunkHECSink` | 1,000 | 1,000,000 | chosen; Splunk publishes no fixed HEC payload limit |
| `LogstashSink` (HTTP mode) | 1,000 | 5,000,000 | inherits the generic defaults |
| `OTLPSink` | 1,000 | 5,000,000 | inherits the generic defaults, well under the 64 MiB OTLP recommends a server accept; the envelope is charged per record |
| `HTTPSink` (generic) | 1,000 | 5,000,000 | chosen, for an endpoint the library knows nothing about |

A count of 1,000 is Datadog's published array limit and a conservative default elsewhere — no
destination in this family documents a smaller one. `DatadogSink` additionally enforces a
1,000,000-byte limit on a *single* log, which is the one case where a destination's per-event cap
is stricter than its per-request one.

Two consequences worth knowing. An event too large to be sent on its own is **dropped**, not
attempted — including in `LogstashSink`'s HTTP mode, which previously put any size on the wire.
And because a request now carries one chunk rather than the whole batch, a partial failure is
reported through `health().sink` rather than raised: `flush()` returning `True` means the drain
completed, not that every chunk of it landed.

| Sink | Import from | Configure |
|---|---|---|
| `HTTPSink` | `log_foundry.sinks.http` | `HTTPSink(url, *, method="POST", headers=None, auth=None, body_format="ndjson", timeout=5.0, gzip=False, max_retries=3, max_retry_after=30.0, max_batch_count=None, max_batch_bytes=None, opener=None)` — generic POST. `auth` is a bearer-token `str` or `(user, pass)` for basic; `body_format` is `"ndjson"` or `"json_array"`; the two `max_batch_*` default to `None`, meaning "use this class's limits" from the table below (1,000 / 5,000,000 here); `opener` injects a `urlopen`-shaped callable for tests |
| `ElasticsearchSink` | `log_foundry.sinks.elasticsearch` | `ElasticsearchSink(url, *, index, auth=None, **http_kwargs)` — POST to `_bulk`, parsing per-item errors (`.item_errors`). A `2xx` it cannot adjudicate, unreadable bodies included, is counted on `.dropped_unadjudicated` and not retried; those events may have landed, and a non-zero value can mean a proxy answered rather than the cluster. That includes an object carrying neither `errors` nor `items`, such as `{}` or an error document, and an empty `items` for events that were sent; an object with a non-empty `items` and no truthy `errors` is read as success |
| `OpenSearchSink` | `log_foundry.sinks.elasticsearch` | same signature as `ElasticsearchSink` (identical bulk protocol) |
| `LokiSink` | `log_foundry.sinks.loki` | `LokiSink(url, *, labels=("service", "env", "level"), **http_kwargs)` — Grafana Loki push API |
| `OTLPSink` | `log_foundry.sinks.otlp` | `OTLPSink(endpoint="http://localhost:4318/v1/logs", **http_kwargs)` — OTLP/HTTP JSON logs, for a Collector or any OTLP backend; `endpoint` is used exactly as given, `method` must be `"POST"`, `body_format` is pinned. Retries `429`/`502`/`503`/`504` only, bounds the response it reads at 4 MiB, and counts a `2xx` partial success on `.rejected_records` (never retried) or, when it cannot read the verdict, on `.dropped_unadjudicated`. What it sends: *OTLPSink* below |
| `LogstashSink` | `log_foundry.sinks.logstash` | `LogstashSink(url=…, body_format="json_array", **http_kwargs)` for HTTP, **or** `LogstashSink(host=…, port=…, transport="tcp", ack_wait=None)` for a raw TCP/UDP socket, with the same TCP checks and `ack_wait` as `SyslogSink`. HTTP mode posts a JSON array as `application/json`, which a **stock** `http` input parses into one event per element; pass `body_format="ndjson"` for an input configured with `additional_codecs => {"application/x-ndjson" => "json_lines"}`, which that setting *replaces* the default map to provide |
| `SyslogSink` | `log_foundry.sinks.syslog` | `SyslogSink(host, port=514, *, transport="udp", facility="user", app_name="log-foundry", max_datagram_bytes=65507, ack_wait=None)` — RFC 5424 over UDP/TCP. A UDP frame over the limit is dropped and counted rather than sent, retried and abandoned; TCP is a stream and is unaffected. Over TCP each batch checks the connection before it writes, replacing one the collector closed, and ends by waiting up to 0.25 s for the collector to acknowledge what it wrote, usually one round trip plus the collector's delayed acknowledgement; frames written to a connection the collector turned out to have closed are counted in `.failed` with one line, `written to a connection its peer closed; may have landed, not retried`, and never re-sent. `ack_wait=False` keeps the checks and drops the wait, which can miss a close whose reset arrives late; a value that is not a `bool` is a `TypeError`, and `ack_wait` with UDP, which has nothing to acknowledge, a `ValueError` |

```python
from log_foundry.sinks.elasticsearch import ElasticsearchSink
lf.configure(sink=ElasticsearchSink("https://es.internal:9200", index="app-logs",
                                     auth=("elastic", "…")))
```

##### OTLPSink: what it sends

`OTLPSink` speaks OTLP/HTTP JSON to a Collector or to any backend that ingests OTLP, so your logs
arrive under the OpenTelemetry names those backends already index. The mapping is private — the
output is the contract, and these are the names a query can rest on. Each event is one
`LogRecord`: `timeUnixNano` and `observedTimeUnixNano` from `timestamp`; `severityNumber` for the
five levels (`DEBUG` 5, `INFO` 9, `WARNING` 13, `ERROR` 17, `CRITICAL` 21) with `severityText`
verbatim; `body` from `message`; `traceId` and `spanId` as lowercase hex with the sampled `flags`;
and `eventName` for `span.start` and `span.end`. Each distinct `(service, version, env)` is one
`resourceLogs` carrying `service.name`, `service.version` and `deployment.environment.name`, under
the `log_foundry` scope and the schema URL for semantic conventions **1.44.0**.

Record attributes: `code.function.name`, `log.record.uid`, `log_foundry.parent_span_id`,
`log_foundry.truncated`, `log_foundry.duration_ms`, `log_foundry.status`, `exception.type`,
`exception.message`, `exception.stacktrace` — each present only when the event carries it —
followed by one attribute per key of `fields`, in order. The `log_foundry.` prefix is reserved: a
field named with it is dropped, as is a field colliding with a library attribute set on that
record, and every drop is counted in `droppedAttributesCount`. An integer within int64 is an
`intValue`; beyond it, its digits as a `stringValue`. `exception.type` is `module.Type`, bare for
a builtin. `code.function.name` carries the name the span recorded — the function's
`__qualname__` or your `name=` — not a module-qualified one.

A `2xx` carrying `partialSuccess` is counted on `.rejected_records` and never retried, because a
retry would re-send what landed; a `2xx` whose verdict cannot be read — a count that is not a
usable integer, a body over the 4 MiB bound — is counted on `.dropped_unadjudicated`, also never
retried, and so is a `2xx` whose body could not be read at all (cut short, stalled or reset after
the status line); a `2xx` with an empty body is success. Both feed `health().sink.failed`. A batch whose every record was rejected fails —
`emit` raises, and `failed_batches` shows a permanent rejection — and is sent once, never retried.
A `413` still halves the byte budget and re-sends in smaller requests, since nothing landed.

```python
from log_foundry.sinks.otlp import OTLPSink
lf.configure(service="payments", version="2.14", env="prod",
             sink=OTLPSink("https://collector.internal:4318/v1/logs",
                           headers={"x-api-key": "…"}, gzip=True))
```

#### SaaS platforms

Also HTTP-based. All are zero-dependency **except** `SentrySink`, which prefers the `sentry-sdk`
(the `sentry` extra) and falls back to raw HTTP envelopes when it cannot deliver through one.

| Sink | Import from | Extra | Configure |
|---|---|---|---|
| `DatadogSink` | `log_foundry.sinks.datadog` | — | `DatadogSink(api_key, *, site="datadoghq.com", service=None, ddtags=None)` |
| `SplunkHECSink` | `log_foundry.sinks.splunk` | — | `SplunkHECSink(url, token, *, host=None, source="log-foundry")` — HTTP Event Collector |
| `NewRelicSink` | `log_foundry.sinks.newrelic` | — | `NewRelicSink(api_key, *, region="US")` — `region` is `"US"` or `"EU"` |
| `HoneycombSink` | `log_foundry.sinks.honeycomb` | — | `HoneycombSink(api_key, dataset, *, url="https://api.honeycomb.io")` — reads the per-event `status` array in Honeycomb's `200`, positionally: an event rejected there is counted on `.rejected_events` (never retried); a `200` whose array it cannot read — empty or unreadable, the wrong length, a status that is not an integer — is counted on `.dropped_unadjudicated` and not retried, since those events may have landed |
| `SentrySink` | `log_foundry.sinks.sentry` | `sentry` | `SentrySink(dsn=None, *, min_level="ERROR", backend="auto")` — sends only `min_level`+ events |

`SentrySink` captures via `sentry_sdk.capture_event` when the SDK can deliver — you initialize it
yourself with `sentry_sdk.init(...)` — and POSTs Sentry envelopes over HTTP to `dsn=` otherwise.
With neither a deliverable SDK nor a `dsn=`, a batch is **refused** rather than silently dropped.
`backend=` decides:

| `backend=` | What it uses |
|---|---|
| `"auto"` (default) | the SDK when it can deliver, otherwise the HTTP fallback; re-decided on every batch, so an `init(...)` that arrives after the sink was built is picked up |
| `"sdk"` | the SDK only. A client that cannot deliver **refuses the batch** rather than quietly switching transport |
| `"http"` | the HTTP fallback only. No SDK is held, consulted or flushed |

"Can deliver" means the SDK's client reports itself active *and* holds a transport. An
uninitialized process, an `init()` with no DSN, and a `close()`d client all fail that — the first
reports itself inactive, the other two report themselves active with nothing to send through, and
all three drop events silently.

An event the SDK discards when it is captured — sampled out by your error sample rate, dropped by
`before_send` or an event processor, or refused for any other reason the SDK reports by returning
no event id — is counted in `.discarded` and in `losses().dropped`, with one
`SentrySink, discarded by the Sentry SDK at capture` line per batch, and is never re-sent. That
includes deliberate sampling: the SDK reports a sampled-out event and an undeliverable one the same
way, so the sink cannot tell them apart. A batch with a discard returns rather than raising. What the
SDK drops after it accepted an event, a full transport queue or a rate limit, it never reports.

An argument the chosen backend can never use is a `ValueError` rather than a silent ignore:
`opener=` where no HTTP fallback is built, `client=` under `backend="http"`. Until this release
`opener=` was accepted and then ignored whenever the SDK happened to import — including when it was
installed as somebody else's transitive dependency.

#### AWS — the durable-buffer path (`aws` extra)

`pip install 'log-foundry[aws]'` (pulls `boto3`). Credentials and region come from boto3's standard
chain — log-foundry adds none of its own. Each re-chunks every batch to its per-request limits: the
service's for `FirehoseSink`, and the sink's own limits for `KinesisSink`, `SQSSink` and
`SNSSink`. Each retries partial failures and drops any single event larger than the sink's message
limit (counted on `.dropped_oversized`). For `FirehoseSink` that limit is the service's; for
`KinesisSink`, `SQSSink` and `SNSSink` it is yours to set: `KinesisSink`'s here, and `SQSSink`'s
and `SNSSink`'s as below.

`KinesisSink` caps a record, its data and partition key together, at 1 MiB, the limit of a stream
left at its default. A stream whose `MaxRecordSizeInKiB` you raised takes larger records: pass
that setting times 1024 as `max_record_bytes`, from 1,048,576 to 10,485,760; any other value is
refused with `ValueError` when the sink is built. Requests stay at 5 MiB unless the record limit is
larger, when each request may be as large as one record, up to the 10 MiB `PutRecords` allows. A
record above the limit is dropped, counted on `.dropped_oversized` and named on stderr with the
limit it exceeded.

`KinesisSink` and `FirehoseSink` learn which records failed **positionally** — the response carries a
parallel array with no ids — so they check that it describes as many records as were sent before
acting on it. A response that doesn't is not used to adjudicate any record in the chunk: the chunk is
abandoned rather than re-sent (some of it almost certainly landed), counted on
`.dropped_unadjudicated`, and named on stderr. A non-zero value there is real loss, and normally
means the client isn't AWS-shaped. A response with neither a failed count nor a record array
adjudicates none of its chunk the same way, and so does an empty record array, whatever count
stands beside it; one with a `0` count and no array is delivered.
`SQSSink` and `SNSSink` correlate by explicit `Id` instead, read
by the same all-or-none rule: a `Failed` list that names an unknown or repeated `Id`, or holds an
item that is not a mapping, adjudicates none of the chunk, which is counted on `.failed` once and
named on stderr, never re-sent. So does a reply with neither `Failed` nor `Successful`, such as
`{}`. A reply that lists `Successful` delivers the entries it names; an entry named in neither list
may have landed, so it is counted on `.failed` and named on stderr, never re-sent. A reply with only
`Failed` reads every entry it does not name as delivered. Each entry these sinks could not
adjudicate is also counted on `.dropped_unadjudicated`, which on `SQSSink` and `SNSSink` is part of
`.failed`, so the two are not added together, and on `KinesisSink` and `FirehoseSink` is outside
`.failed` and adds to it in `losses()`.

Each makes **one call per chunk per round**: a chunk that failed retryably is re-sent in the next
round, after the round's later chunks, and only the entries that failed are re-sent — so one entry
that keeps failing costs only itself, within `max_retries + 1` rounds of your own for each of the
worker's attempts. A **FIFO** message group, on an SQS FIFO queue or an SNS FIFO topic, keeps a
later call from overtaking an earlier message of the group for that message's `max_retries + 1`
sends, as `SQSSink` did before.

| Sink | Import from | Configure |
|---|---|---|
| `SQSSink` | `log_foundry.sinks.sqs` | `SQSSink(queue_url, *, max_retries=3, fifo=None, message_group_id=None, message_deduplication_id=None, max_message_bytes=None)` — the headline production path: a durable buffer in front of ELK, absorbing downstream spikes/outages. Standard **and** FIFO queues |
| `SNSSink` | `log_foundry.sinks.sns` | `SNSSink(topic_arn, *, max_retries=3, max_message_bytes=None, fifo=None, message_group_id=None, message_deduplication_id=None)` — standard **and** FIFO topics |
| `KinesisSink` | `log_foundry.sinks.kinesis` | `KinesisSink(stream_name, *, partition_key_field="trace_id", max_retries=3, max_record_bytes=None)` |
| `FirehoseSink` | `log_foundry.sinks.firehose` | `FirehoseSink(delivery_stream, *, max_retries=3)` |

```python
from log_foundry.sinks.sqs import SQSSink
lf.configure(service="payments",
             sink=SQSSink(queue_url="https://sqs.us-east-1.amazonaws.com/123456789012/logs"))
```

By default `SQSSink` and `SNSSink` each drop a message larger than 256 KiB. To match your queue or
topic, pass its `MaximumMessageSize`, in bytes, as `max_message_bytes`: `1048576` for a queue
created at the service default, or whatever value you gave a topic or queue yourself. The argument
takes 1,024 to 1,048,576 and refuses anything else when the sink is built, and neither sink ever
sends a message or a request larger than 1 MiB. Pass your destination's own value and nothing
larger. The service refuses a message above it, and an SNS topic also refuses a request whose
messages together exceed it; when the service refuses the whole request, every event in that request
is lost with it, including the ones that would have fit. That is why the sinks do not default to
1 MiB, although a new queue does: against a queue still at 256 KiB, or any SNS topic left at its
256 KiB default, a 1 MiB sink would have whole requests refused.

```python
SQSSink(queue_url=QUEUE_URL, max_message_bytes=1_048_576)  # a queue at the 1 MiB default
```

Consuming from the buffer and indexing into ELK is a separate component, outside this library.

`SQSSink` and `SNSSink` do not retry a message the service rejects as a **sender fault** — the
retry would re-send it byte-identical, so it can only fail the same way. Those are counted on
`.failed` immediately and the service's error code is named on stderr; a batch lost only to sender
faults returns rather than raising. Throttles and internal errors are still retried, in later
rounds.

##### FIFO queues

A queue URL ending in `.fifo` switches `SQSSink` into FIFO mode automatically — AWS requires the
suffix on every FIFO queue, so nothing needs configuring:

```python
SQSSink(queue_url="https://sqs.us-east-1.amazonaws.com/123456789012/logs.fifo")
```

Each message then carries a **`MessageGroupId`**, which defaults to the event's own `trace_id`.
SQS guarantees ordering *within* a group, and a trace is exactly the unit whose events should stay
ordered — while separate traces land in separate groups, so the queue delivers them in parallel
instead of serializing your whole process behind one group. (`KinesisSink` partitions on `trace_id`
by default for the same reason.) The **`MessageDeduplicationId`** defaults to the event's `log_id`,
already a per-event UUID, so SQS's five-minute deduplication window never collapses two distinct
records.

A **de-duplication id longer than 128 characters**, which only your own callable can produce, is
sent as the SHA-256 hex digest of the id with surrounding whitespace stripped: 64 characters,
different for different ids, so two events whose ids share their first 128 characters are never
sent under one id and discarded as duplicates. An id of up to 128 characters is sent as it is, and
a blank one is replaced by a fresh random id. The group id is cut to its first 128 characters,
which can merge two groups but never loses an event.

Override the group with a constant or a callable:

```python
# One group for the whole process — strict global ordering, capped at ~300 msg/s.
SQSSink(queue_url=FIFO_URL, message_group_id="payments")

# Group by anything on the event. Baggage lands in `fields`, so this groups by tenant
# and falls back to per-trace when unset:
SQSSink(queue_url=FIFO_URL,
        message_group_id=lambda e: str(e["fields"].get("tenant_id") or e["trace_id"]))
```

`fifo=False` overrides the detection for a standard queue whose name happens to end in `.fifo`.
`fifo=True` is accepted only on a URL that ends in `.fifo`, since AWS requires the suffix on every
FIFO queue, and anything other than `True`, `False` or `None` is refused. Standard queues are
entirely unaffected — their messages carry neither parameter — and passing `message_group_id` or
`message_deduplication_id` for a standard queue is refused when the sink is built, rather than
ignored. The same rules hold for `SNSSink` and topic ARNs.

Two things worth knowing:

- **Ordering holds for the sink's own retries, and is best-effort past them.** A message is held
  back from a later call while an earlier message of its group is still being retried within
  `max_retries + 1` sends; once that one has used its sends, a later message may land first.
  Inside one call the order is the service's: if an earlier entry of a call fails, what happens
  to that call's later entries of its group is up to the service, and they may land ahead of it. Holding a group for
  the worker's whole budget would trade log delivery for ordering you can rebuild from
  `timestamp`, so the sink doesn't. The delivery's last round holds nothing, so a waiting message
  is sent right after the earlier one's final send. A delivery the worker ends early, or a direct
  `deliver()` call, can leave one unsent, counted on `.failed` and named on stderr as held behind an earlier message of its
  group.
- **FIFO queues cap throughput** at 300 messages/second (3,000 with batching), or higher in
  high-throughput mode. That's queue-side configuration, not something the library sets.

##### FIFO topics

`SNSSink` writes SNS FIFO topics the same way. A topic ARN ending in `.fifo` switches it into FIFO
mode, and each message then carries a `MessageGroupId`, the event's `trace_id` by default, and a
`MessageDeduplicationId`, the event's `log_id` by default. `message_group_id` and
`message_deduplication_id` take the same constants and callables as on `SQSSink`, and a later
message of a group is held behind an earlier one exactly as above:

```python
from log_foundry.sinks.sns import SNSSink
SNSSink(topic_arn="arn:aws:sns:us-east-1:123456789012:logs.fifo")
```

Each message's two ids are worked out once per delivery and sent unchanged on every retry, so when
a reply is lost and the sink sends a message again, the topic can discard the copy. It does that
only within its de-duplication interval, 5 minutes at least, and, when the topic's
`FifoThroughputScope` is `MessageGroup`, only for a copy with the same group id as well. A callable
id is asked once per event per delivery, so it stays the same across the library's own retries,
but not across a batch you send again yourself, or that a `MultiSink` around the sink sends again:
each `emit` asks it afresh, so a callable that answers differently each time gives the copy a new
id, and the topic keeps both. The default `log_id` is the same every time. Both ids count toward
the message limit, beside the body. The sink still counts every such resend in `.resent`.

#### Queue & stream

Each needs its own extra (lazy-imported). All publish within a bound and close cleanly. **Where the
bound lives differs, and it was measured rather than assumed** (SPEC-041 FR-004, SPEC-047): the
Redis, RabbitMQ and Event Hubs sinks retry through the library's delivery engine, one attempt per
pipeline, message or pack per round, so their backoff is bounded *and* cut short by a shutdown, and
none holds its lock across a wait. The one exception is the exit: once a batch's retries are
spent there, a dead destination is retried until the `shutdown()` deadline (*When the worker
flushes*, above).

**`RabbitMQSink` can ask the broker to confirm each publish**, with `confirm=True`, for a connection
it opened or one you passed in. Each channel it opens is then put in confirm mode and each publish
is sent `mandatory`, so a message the broker acked is delivered, one no queue took or the broker
refused is counted in `.failed` and not re-sent, and one whose connection was lost before the confirm
arrived is counted as may have landed and not re-sent. Before each batch it checks a connection it
opened, so one that died while idle is reopened before anything is written; a connection you passed
in is not checked, since that would run your own consumer callbacks on the worker's thread, so a
publish on one that died while idle reads as a lost confirm. Confirms cost a broker round trip per
message: a 1,000-event batch took about 0.25 s at a 0.2 ms round trip and about 5.4 s at 5 ms, longer
than `flush()`'s 5 s default. A confirm wait ends only with the confirm or when the connection
closes. The default, `confirm=False`, publishes as before, and a publish that returned is all it
knows.

**A `RabbitMQSink` given a connection closes only its own channel.** Pass `connection=` to have the
sink publish on a `pika` connection you built: the sink opens its own channel on it and, at
`shutdown()`, or whenever the sink is closed, closes only that channel. The connection is left
open, and it is yours to close. `pika` does not allow one connection to be used from several
threads at once, and the sink uses the connection from the library's worker thread, from your own
thread for a log call made outside any span, and from the thread that closes the sink. So leave a
connection you pass in to the sink until `shutdown()` has closed the sink; a `shutdown()` whose
timeout expires first leaves the sink open and still publishing. A connection the sink opened
itself from `url=` is closed with the sink.

`KafkaSink` and `GooglePubSubSink` hand each message to a client that sends it later, and **each
batch waits for the client's report on every message it handed over** before it returns, within
`flush_timeout` (10 s by default) or `overflow_timeout` (30 s by default), and only one 50 ms slice
once a shutdown has begun, or after one until a `configure()` installs the sink again. A message the broker acknowledged is delivered. One refused where no
attempt the client made could have delivered it — Kafka's `INVALID_REQUIRED_ACKS` and
`INVALID_RECORD`, and Pub/Sub's `InvalidArgument` — is counted in `.failed`, and a batch of nothing
else fails, so `flush()` reads false. A message the client refused because its own queue was full
(Kafka's `BufferError`, Pub/Sub's `FlowControlLimitError`) is sent again after the sink's backoff;
only one still refused when the retries run out is counted in `.failed`, with one line naming the
refusal. On Kafka a message sent again this way lands after later messages of its key that went
out the first time. Every other
report, size and authorization refusals among them, and no report in time, is counted in `.failed`
with one `may have landed, not retried` line and never re-sent, and `flush()` stays truthy: a truthy
`flush()` means every event was acknowledged or counted. A report that arrives after its batch
returned changes nothing. The wait costs about one broker round trip per batch; with one Kafka
partition stuck, only that partition's messages wait the timeout, and each later batch pays one
50 ms slice; against a broker that never answers, every batch waits the whole timeout, on your own
thread for a log call outside any span. A Kafka producer with `delivery.report.only.error` reports
nothing for a success, so with another partition stuck its unreported successes are counted as may
have landed. Within those bounds the clients still retry on their own threads: for Kafka within
`message.timeout.ms`, five minutes by default (measured: the delivery callback fires at 300.18 s),
reachable through `producer_config=`; for Pub/Sub, a 600 s deadline. A shutdown's batches end
after one slice, so `GooglePubSubSink.close()` then waits up to `overflow_timeout`, whatever the
shutdown, for the publishes they counted as may have landed: a normal exit lets the client
finish sending them rather than ending its sending thread, and the wait counts nothing.

> ~~and for NATS a JetStream publish bounded by its 5 s ack timeout with no retry at all~~ —
> **superseded by SPEC-047 FR-001.** That was true per *event* and false per *batch*: the awaits
> were sequential and nothing bounded how many there were, so a stalled server cost `n × 5 s` on
> the single drain thread (measured: 25.01 s for five events), and `_final_drain` hands the exit
> backlog over as one batch.
>
> The exit drain no longer hands its backlog over as one batch: it sends it in batches of at most
> 1,000 events (see *When the worker flushes*), each still bounded by one `publish_timeout`.

`NATSSink` bounds each delivery round with one `publish_timeout` (10 s by default; a direct
`emit` makes up to two rounds, below), giving each JetStream publish the lesser of the driver's
ack timeout and the budget remaining; ~~a core publish
takes no timeout and is bounded between events~~ — **superseded by SPEC-061**, below. Its connect,
reconnect and drain timeouts are reachable from the constructor — at the driver's defaults,
construction against an unreachable server blocks for a measured 120.17 s. ~~It refuses a batch
outright while its client reports itself disconnected, so a sustained outage moves
`health().failed_batches` instead of being absorbed.~~

> **Superseded by SPEC-061.** The driver's `is_connected` flag was the only guard, and it stays
> true for minutes against a server that has stopped answering, because the driver's ping task
> only ran while a call was in progress. `NATSSink` now runs its event loop on a thread it owns
> for its whole life, and for a client it connected itself it asks the **server** before it
> publishes: `emit` sends a PING and publishes only after the PONG arrives, inside the same
> `publish_timeout`, so a stalled server is refused within that budget and a sustained outage
> moves `health().failed_batches`. A core batch is then confirmed by a second round trip after its
> last publish, or counted in `health().sink.failed` and announced when the server does not answer
> in time — counted rather than raised, because the bytes may still land and a retry would
> duplicate them. After an outage the sink resumes on its own once the driver reconnects.
> `close()` is bounded by the sink: `drain_timeout` is now the deadline of its own close sequence,
> 1 s by default, and the driver's `drain()` is no longer called. An injected `client=` keeps the
> flag as its only guard and is never probed, because the sink cannot drive a loop it did not
> connect on, and `close()` leaves it open, without closing, flushing or draining it: close it
> yourself. In a forked child the sink refuses rather than reconnects.

**JetStream publishes carry `Nats-Msg-Id`, and a publish that may have landed is resent.** In
JetStream mode each publish carries the `Nats-Msg-Id` header `<subject>:<log_id>`, the sink's
subject and the event's `log_id`, so the server discards a second copy it already stored within
its stream's `duplicate_window` (120 s by default), while two sinks sending the same event to two
subjects of one stream each keep theirs. Two sinks sending the same event to the same subject of
one stream share a key, so the stream keeps only the copy that arrives first, whatever the two
bodies are, and both sinks report no loss; 1.3.1 sent no header and kept both. Give each sink its
own subject. A publish whose ack wait expired, or that the driver never returned from before the
budget ran out, may have been stored, so it is resent by the batch's later rounds rather than
lost, and each resend is counted in `health().sink.resent` and announced. The sink cannot see
your stream's window, so with a short window or a very long `publish_timeout` a resend can still
store a second copy; that is why it is counted. A batch whose only publish never returned, while
the server stays stalled, is now a failed batch: `emit` raises and `flush()` returns falsy. An
injected `client=` must accept the driver's `headers=` argument on its JetStream `publish`, as
every `nats-py` client does; one that refuses it fails every such publish, counted and named on
stderr. A core publish carries no header, since core NATS de-duplicates nothing.

A call that meets a stall a little longer than one budget waits rather than failing: a later round
waits for a publish the sink abandoned less than one `publish_timeout` ago, and on a client the sink
connected itself, for a PING it left unanswered less than one `publish_timeout` ago; only a call
made after that window is refused at once. A round left with less than a quarter of its
`publish_timeout` after such a wait refuses rather than publishing, and the next round resends the
batch with a full budget. A direct `emit` — which `MultiSink`, a wrapper's `emit` and a sink built
by `configure(sink_factory=)` make — runs one further round, with no wait, when its first round
published something and left events to resend, so it can take up to two `publish_timeout`s. The
worker's delivery of a `NATSSink` it holds directly, or under `FilteringSink` or `TransformSink`, is
unchanged; one built by `configure(sink_factory=)` is reached through `emit`, so it gets the further
round there too. Under a backlog the worker also keeps each batch to half of what the sink delivered
in one `publish_timeout` at its last measured rate, so a small `publish_timeout` does not cut a
large batch's tail. That holds for a `NATSSink` the worker holds directly or under `FilteringSink`
or `TransformSink`; one under `MultiSink`, or built by `configure(sink_factory=)`, is not capped, so
keep its `publish_timeout` above `flush_interval` there.

| Sink | Import from | Extra | Configure |
|---|---|---|---|
| `KafkaSink` | `log_foundry.sinks.kafka` | `kafka` | `KafkaSink(topic, *, flush_timeout=10.0, bootstrap_servers="…", key_field="trace_id", producer_config=None)` — `producer_config` is merged **beneath** the sink's own keys, so it reaches `message.timeout.ms` and friends without displacing `bootstrap.servers`; passing it with `producer=` is a `ValueError`. Each batch waits up to `flush_timeout` for its messages' delivery reports, as above |
| `RedisStreamsSink` | `log_foundry.sinks.redis` | `redis` | `RedisStreamsSink(stream, *, url=None, maxlen=None)` — `XADD`. `maxlen` caps the stream (`approximate=True`); trimming happens **at Redis**, after delivery, so it is invisible to `health()` — which is why the default is unbounded |
| `RedisListSink` | `log_foundry.sinks.redis` | `redis` | `RedisListSink(key, *, url=None, maxlen=None)` — `RPUSH` + `LTRIM` to the newest `maxlen`; same destination-side trimming caveat |
| `RabbitMQSink` | `log_foundry.sinks.rabbitmq` | `amqp` | `RabbitMQSink(*, exchange, routing_key, url=None, blocked_connection_timeout=None, socket_timeout=None, stack_timeout=None, confirm=False)` — persistent messages; `confirm=True` asks the broker to confirm each publish, at a round trip per message, as above, and a value that is not a `bool` is a `TypeError`; `pika` leaves `blocked_connection_timeout` unset, so a broker under a memory or disk alarm blocks every publish indefinitely — the sink applies `DEFAULT_BLOCKED_CONNECTION_TIMEOUT` (30 s) unless the URL's query names one, and an explicit keyword overrides the URL. **Read from `pika` 1.4.4 and not executed against a broker** — verify it against yours |
| `NATSSink` | `log_foundry.sinks.nats` | `nats` | `NATSSink(subject, *, jetstream=False, servers=None, publish_timeout=10.0, connect_timeout=None, max_reconnect_attempts=None, reconnect_time_wait=None, drain_timeout=None)` — a non-positive `max_reconnect_attempts` is a `ValueError` at construction, since `nats-py` retires a server from its pool only under `max_reconnect_attempts > 0` and a non-positive value therefore never returns; `publish_timeout` bounds each delivery round (a direct `emit` makes up to two) and applies to an injected `client=` too; the four `None` timeouts are forwarded to `nats.connect` only when set to a value the driver can use; `0`, a negative or `nan` `connect_timeout` is a `ValueError`, a negative or `nan` `reconnect_time_wait` is sent as `0`, and an unbounded `connect_timeout` or `reconnect_time_wait`, or a `drain_timeout` that bounds nothing, is not sent, so the driver's default applies; passing one with `client=` is a `ValueError` |
| `GooglePubSubSink` | `log_foundry.sinks.pubsub` | `gcp-pubsub` | `GooglePubSubSink(topic, *, client=None, max_pending=None, overflow_timeout=30.0)` — each batch waits up to `overflow_timeout` for its publish futures, and `close()` up to `overflow_timeout` for those still in flight, as above; `max_pending` is still accepted and checked, and has no effect |
| `AzureEventHubsSink` | `log_foundry.sinks.eventhubs` | `azure-eventhubs` | `AzureEventHubsSink(*, connection_str="…", eventhub=None)` |

```python
from log_foundry.sinks.kafka import KafkaSink
lf.configure(sink=KafkaSink("app-logs", bootstrap_servers="broker:9092"))
```

#### Databases

Write-only inserts (querying is the downstream tool's job); each needs its own extra.

| Sink | Import from | Extra | Configure |
|---|---|---|---|
| `MongoDBSink` | `log_foundry.sinks.mongodb` | `mongo` | `MongoDBSink(*, uri="…", database="…", collection="…", socket_timeout=None, server_selection_timeout=None)` — `pymongo`'s `socketTimeoutMS` default is `None`, so a read that never returns holds the drain thread; the sink applies `DEFAULT_SOCKET_TIMEOUT` (30 s) only when neither the keyword nor the URI query names one |
| `PostgresSink` | `log_foundry.sinks.postgres` | `postgres` | `PostgresSink(table, *, dsn="…", create_table=False, connect_timeout=None)` — `None` means 5 s; JSONB `event` column + extracted columns. Reconnects an **owned** connection the server has closed; a reconnect the server refuses — a wrong password, an unknown role or database, recognised from libpq's English message — fails at once rather than spending the retries; a `connection=` you inject is never reopened. `connect_timeout` is passed to libpq explicitly, so it **overrides** any `connect_timeout` in your DSN |
| `ClickHouseSink` | `log_foundry.sinks.clickhouse` | `clickhouse` | `ClickHouseSink(table, *, dsn="…", create_table=False, chunk_size=1000, send_receive_timeout=None)` — MergeTree, columnar insert; the driver's own 300 s `send_receive_timeout` is finite so it is left alone, and forwarded only when you set it |

`PostgresSink` / `ClickHouseSink` default `create_table=False` (you own the schema and indexes); set
it `True` for an idempotent `CREATE TABLE IF NOT EXISTS` convenience.

Prefer a destination not listed here? Implement the `Sink` protocol yourself, or wrap any callable
in `CallbackSink`.

#### Writing your own sink

`Sink` is two required methods, `emit(batch)` and `close()`, plus three rules about *how* `emit`
fails and one about *when* it is called. They are not stylistic — the library's whole
loss-reporting apparatus is built on them:

- **Tolerate concurrent calls.** `emit` may run on more than one thread at once, and `close` may
  be called while an `emit` is in flight. The worker drains on its own thread, but a level call
  made with no active span emits synchronously on the *caller's* thread — which is any thread of
  your application. If your sink holds mutable transport state (a stream it rebinds, a socket it
  reuses, a connection with transaction scope), guard it with a `threading.Lock` held for the
  whole operation that assumes exclusivity. If it holds none, you need do nothing. The library
  cannot serialize this for you: it does not own the calling thread.

- **The batch is borrowed, not given.** The list and the dicts in it may go to other sinks after
  you — `MultiSink` hands the same objects to every child in turn — so copy before you redact or
  reshape. A child that cleared the list in place left the next child with nothing, and no error
  anywhere.
- **Raise when you delivered none of the batch**, after your own retries are spent. That is the
  signal the worker's bounded retry and `health().failed_batches` depend on, and the case where a
  retry duplicates nothing, provided nothing did land. A request whose reply you lost may have
  landed, so the worker's retry can deliver it twice, and `resent` does not count that copy.
  Raise `SinkDeliveryError` (from
  `log_foundry`) or any exception of your own — the contract is that *something* propagates.
- **Do not raise when you delivered some of it.** The worker retries whole batches, so raising on a
  partial success re-delivers the records that already arrived, and duplicates downstream are worse
  than a counted loss.
- **Raise after your own `close()`, if `close()` released anything.** A batch handed to a
  released transport has delivered nothing, so it is the first rule again by another route — and
  it is easy to miss, because the sink looks like it worked. Three of the shipped sinks got this
  wrong for four releases: one accepted a produce into a client buffer nothing would flush again,
  one appended a delivery future nothing would resolve, and one transparently *reconnected*,
  leaking a connection nothing would reap. Set the flag before you release, and read it in `emit`.
  If your `close()` releases nothing — you open a fresh connection per request, or the client is
  the caller's — then **keep accepting**: refusing a batch you would have delivered is loss you
  invented. `emit([])` stays a no-op either way.

A sink that absorbs a total failure and returns normally is a sink the worker believes: the retry
never engages, `failed_batches` stays at zero, and `flush()` returns `True` while every event is
lost.

Optionally add `losses()` to report what you absorbed. It must never raise and must be safe to call
while `emit` is running (`health()` is a poll) — which means the counters need their own lock, kept
separate from the transport one so a poll never waits on an in-flight send:

```python
import threading
from log_foundry import SinkDeliveryError, SinkLosses

class MySink:
    def __init__(self) -> None:
        self._dropped = self._failed = 0
        self._closed = False
        self._lock = threading.Lock()          # transport state
        self._counter_lock = threading.Lock()  # counters only, never held across I/O
        self.log_foundry_stop_signal: threading.Event | None = None  # optional; see below

    def emit(self, batch: list[dict[str, object]]) -> None:
        if not batch:
            return
        delivered = 0
        with self._lock:                       # your connection, socket or stream
            if self._closed:                   # refuse: nothing here can deliver it
                raise SinkDeliveryError(
                    f"MySink delivered none of {len(batch)} event(s): the sink is closed"
                )
            for chunk in self._chunks(batch):
                if self._send(chunk):          # your own bounded retry
                    delivered += len(chunk)
                else:
                    with self._counter_lock:   # transport -> counter, never the reverse
                        self._failed += len(chunk)
        if batch and not delivered:
            raise SinkDeliveryError(f"MySink delivered none of {len(batch)} event(s)")

    def losses(self) -> SinkLosses:
        with self._counter_lock:               # both fields from one instant
            return SinkLosses(dropped=self._dropped, failed=self._failed)   # keywords required

    def close(self) -> None:
        with self._lock:                       # never release under an active writer
            if self._closed:                   # idempotent: atexit races your own cleanup
                return
            self._closed = True                # set the flag, *then* release
            ...
```

`losses()` is optional and probed by name, so a sink written before it existed keeps working and
simply contributes nothing to `health().sink`. `SinkLosses` also has a `resent` field, which
defaults to `0`, so a `SinkLosses` built with `dropped=` and `failed=` by keyword, as here, needs
no change. `emit([])` must be a no-op: an empty batch has not
failed to deliver.

`log_foundry_stop_signal` is optional in the same way, and is an attribute rather than a method.
Declare it as a plain `threading.Event | None` initialised to `None` and the library assigns your
sink an event of its own the first time it delivers to it; leave it out and you are simply never
offered one. The event is set when a shutdown starts. It stays set for a delivery after it, so a
sink the library reaches after `shutdown()` with no `configure()` between backs off not at all,
though every attempt is still made; it is cleared when `configure()` installs it again, and the sink
is then assigned it again. A `sink_factory` that returns a sink it built before was the exception
in 1.3.0 and 1.3.1, keeping an event a `shutdown()` set; after 1.3.1 the factory's build clears it
when the factory was configured after that `shutdown()`, as configuring the sink itself does. A
forked child keeps the same object, and its own `shutdown()` sets the child's copy. **Honour it
in your retry backoff** — pass it to `Event.wait(timeout)` instead of calling `time.sleep`:

```python
        if self.log_foundry_stop_signal is not None:
            self.log_foundry_stop_signal.wait(delay)   # returns early when shutdown starts
        else:
            time.sleep(delay)
```

The library assigns it with none of its locks held that a call from your setter would wait on,
so a setter of yours may log or call `configure()`, `flush()` or `shutdown()`. It may be assigned more than once, from more than one
thread at the same moment, so keep the setter safe to run that way: two threads reaching your
sink's first delivery together may both assign it, the same object, and each `configure()` that
installs it again assigns it again. A sink that sets the attribute to `None` itself is handed its
event again only when a `configure()` installs it again.

There is one drain thread, so your backoff pauses *all* log delivery, and it is held across
`shutdown()` — which joins that thread. A sink that sleeps through a 30-second backoff holds
process exit for 30 seconds. The name is prefixed because the library assigns this attribute onto
an object it does not own: a bare `stop_signal` would silently overwrite one you already had.

If you write a **wrapper** sink, forward it to whatever actually holds the retry loop — a plain
attribute on the wrapper is assigned, stops there, and the inner sink never sees it. Measured: a
wrapper built from the leaf template above left an inner sink's 4-second backoff uninterrupted,
`shutdown(timeout=30)` ran the full 30 seconds, `stopped_reason` read `"ShutdownTimeout"` and the
sink was left open — against 0.00 s for the same sink configured directly. Use a property:

```python
class MyWrapper:
    def __init__(self, inner) -> None:
        self._inner = inner
        self._stop_signal: threading.Event | None = None

    @property
    def log_foundry_stop_signal(self) -> threading.Event | None:
        return self._stop_signal

    @log_foundry_stop_signal.setter
    def log_foundry_stop_signal(self, signal: threading.Event | None) -> None:
        self._stop_signal = signal
        self._inner.log_foundry_stop_signal = signal   # the one line that matters
```

`MultiSink` and `SentrySink` do exactly this. A wrapper that **also offers `deliver`** must store
the signal as a plain instance attribute as well as forwarding it, because the delivery engine
reads it without running a property and reads a property as no signal. `FilteringSink`,
`TransformSink` and `LogstashSink` do that, with a descriptor that writes the value into the
instance and then forwards it. `SyslogSink` holds the signal itself, because its own delivery runs
the engine.

A wrapper also decides who closes the sink it was handed, and the library closes a sink the new
sink still holds only through that holder: a `configure(sink=...)` leaves such a sink open, and it
is closed when its holder is. For the shipped wrappers the library does that itself, once. For
your own wrapper there are two ways to lose nothing, in either direction of a sink change and on
both delivery paths:

- **Build it on a shipped wrapper and inherit its `close()`** — `class MyWrapper(TransformSink)`,
  or `FilteringSink` or `MultiSink`. Its member then sits where the library can see it, and the
  library closes the member exactly once. The inherited `close()` must run on the thread that
  calls your wrapper's `close()`: a `close()` that hands `super().close()` to another thread
  forwards the member's close where the library cannot tell it is part of a sink change, so it
  cannot spare a member the new sink still holds.
- **Leave the member's close out of your wrapper's `close()`.** The library closes a member it has
  delivered to directly after each close of your wrapper that the library makes, except a member
  it first delivers to directly after a `configure()` installing your wrapper has read what it
  holds, which is left unclosed (a known gap in 1.3.1's release notes). A member it never delivered to directly is yours to close.

When the library closes a wrapper that closes its member itself, the member gets a second
`close()` from the library, after the wrapper's own, wherever the library has delivered to that
member directly; the protocol's idempotent `close()` absorbs it. Either way, the library closes
such a member only once your wrapper's `close()` has returned, so a slow `close()` delays that
member's close.

A wrapper that closes a sink it was handed must not have that sink configured directly after it:
`configure(sink=MyWrapper(file))` then `configure(sink=file)` lets your wrapper's `close()` close
`file` while it is the live sink, and every event `file` then refuses is counted and announced as
lost. There is no third way, because a wrapper has no public means to declare its members to the
library.

##### Reporting per event: `deliver` (optional)

Instead of raising for a whole batch, a sink may say what happened to **each** event by adding
`deliver(batch) -> Verdict`. When it does, the worker and the no-span path call `deliver` instead
of `emit`, and the library's delivery engine does the rest: it resends only the events you marked
retryable — never one that already landed — waits between attempts on the shutdown signal, and
counts what was lost.

```python
import threading
from log_foundry import Outcome, SinkCounters, SinkLosses, Verdict, emit_via_deliver

class MyBatchSink:
    def __init__(self) -> None:
        self.log_foundry_counters = SinkCounters()   # required: the engine counts here
        self.max_retries = 3                         # optional: read as an exact int
        self.log_foundry_stop_signal: threading.Event | None = None

    def deliver(self, batch: list[dict[str, object]]) -> Verdict:
        statuses = self._post(batch)                 # your transport; never mutate `batch`
        return Verdict(
            outcomes=tuple(
                Outcome.ACCEPTED if ok else Outcome.RETRYABLE for ok in statuses
            ),
            retry_after=None,                        # or the server's hint, in seconds
        )

    def emit(self, batch: list[dict[str, object]]) -> None:   # still required, see below
        emit_via_deliver(self, batch)

    def losses(self) -> SinkLosses:
        return self.log_foundry_counters.losses()

    def close(self) -> None: ...
```

- **One `Outcome` per event, by index**: `outcomes[i]` is the fate of `batch[i]`.
  `ACCEPTED` landed; `RETRYABLE` did not and may on a resend; `REJECTED` was refused for good
  (counted in `failed`); `DROPPED` is one you refused to send because it could never be accepted
  (counted in `dropped`); `UNKNOWN` may have landed, such as a `2xx` whose body you could not read
  (counted in `failed`, and resent only if you declare `log_foundry_idempotent = True`); `SKIPPED`
  is a deliberate non-send the engine counts nowhere.
  Build a `Verdict` with keywords; `Verdict.uniform(Outcome.ACCEPTED, len(batch))` gives every
  event one outcome. A verdict of the wrong length, or anything that is not a `Verdict`, is
  counted as unknown for the whole call.
- **Total failure still fails.** When nothing was accepted and something was rejected, still
  retryable after the last attempt, or in a call whose `deliver` raised — with nothing unknown —
  the batch counts in `health().failed_batches` and `flush()` returns falsy (outside a span, in
  `health().orphan_lost`), exactly as a raising `emit` would. Anything else settles, with what was lost counted in your `SinkCounters`.
- **Retries keep the 1.x numbers.** A batch gets `max_retries + 1` attempts of yours for each of
  the worker's, 16 at the defaults of 3 and 3, and outside a span your own `max_retries + 1`, as
  with `emit`, with the same backoff — but each attempt after the first carries only the events
  still retryable. A `retry_after` hint replaces the backoff, bounded by your `max_retry_after` (30
  seconds if you declare none). An exception escaping `deliver` fails that call's events and is
  resent only if you declare `log_foundry_idempotent = True` *and* the sink's `_retryable_error(exc)`
  — the retry predicate a subclass of a shipped sink inherits — returns `True`; catch your client's
  transient errors inside `deliver` and return `RETRYABLE` instead. This holds for a sink of yours
  at exit too: the retry until the `shutdown()` deadline described under *When the worker flushes* is
  for the library's own sinks only.
- **Counted once, by the library.** Never write to `SinkCounters` yourself: the engine adds each
  run's losses at the end of the run, and `losses()` returning `log_foundry_counters.losses()`
  makes `health().sink` read them, `resent` included. `resent` counts the events the engine sent
  again after a call the sink marked as one that may have landed them; that mark is the shipped
  sinks' own, so a `deliver` of yours leaves `resent` at `0`, and a `SinkLosses` built by keyword
  needs no change.
- **`emit` is still required**, and is what a wrapper calling `inner.emit(batch)` reaches; the
  worker never calls it on a sink that offers `deliver`. Keep it to the three rules above. Make
  it `emit_via_deliver(self, batch)`, as in the example: it runs the same engine inline and keeps
  the 1.x `emit` contract, returning when anything landed and raising `SinkDeliveryError` when the
  run failed outright. `sink` and `batch` are its only positional parameters; `deliver=` names the
  callable to run instead of the sink's own. A
  subclass that overrides `emit` — to stamp or scrub a batch before calling `super().emit()` — is
  not offered `deliver` at all, so its override always runs, and a class attribute
  `deliver = None` opts a subclass out explicitly. `deliver` must not call its own `emit`.
- `read_deliver(sink)` returns a sink's bound `deliver` when the library would use it and `None`
  otherwise, for a wrapper that wants to know. Nothing changes for a sink that does not add it.
- **A direct `deliver(batch)` call outside the library's delivery is one attempt with no memory.**
  A loop of your own calling it sees a sink's still-failing or held line on every call, and a
  FIFO `SQSSink` or `SNSSink` message held behind an earlier one is never released. To get the retries, call
  `emit_via_deliver(sink, batch)` instead.

### Flushing and shutdown

Delivery is off the hot path. When a span ends, its events are handed to a per-process
background worker via a fast, non-blocking submit, and while it is open the worker takes what it
has buffered about once a flush interval — your function returns without waiting on
the sink. A level call with no **open** span has no span to end, so it emits synchronously on
the calling thread — including a call from a task that outlived the span it inherited, whose
span is present but closed. That path needs no worker, and in a process that only ever logs
that way none is ever built; it is the first span opening that builds it.
The rest of this paragraph is about the buffered path.
The worker batches events (by count and time), emits them on its own thread, retries
a failing sink with backoff, and applies backpressure so a slow or down sink can never block or
back-pressure the app: when its bounded queue is full it drops the newest submissions and counts
them rather than stalling.

Those losses are deliberate, so the library gives you a way to notice them. `log_foundry.health()`
returns a snapshot of the worker's counters:

```python
h = log_foundry.health()
if (
    h.dropped or h.failed_batches or h.stopped_reason or h.incomplete_swaps
    or (h.sink and (h.sink.dropped or h.sink.failed))
    or (h.retired and h.submitted_after_shutdown)
    or h.orphan_lost or h.in_span_lost
):
    ...  # logs were silently lost — worth an alert
```

`closing_sinks` is deliberately not a term here: it is briefly non-zero during a perfectly healthy
sink swap, so a single reading is not a fault. Watch it over time instead — see the table below.
`inherited_sink` is not a term either, for a different reason: it reports a *state* the process is
in rather than a loss it took, and in a prefork deployment it is `True` on every worker by design.

They tell you different things, and they want different responses:

| Field | Means | What to do |
|---|---|---|
| `dropped` | The queue filled — the destination is not keeping up. Delivery continues. It counts **submissions** — one per span close, or per `flush()` made inside a span whose own buffer met the full queue — so the events lost are a multiple of it. The worker's interval sweep and a `flush()`'s sweep of other threads' spans never drop: a full queue leaves those events on their spans, and the close ships them. | Make the destination keep up: scale the sink, or reduce what you log. The worker's batch size, flush interval and queue depth are **not** reachable from the public API, so tuning them is not an option this version offers you. |
| `failed_batches` | A sink stayed broken through the whole retry budget, or the exit drain declined a batch's retry, or a whole later batch unattempted, because it was predicted to end after `shutdown()`'s deadline. Delivery continues while the process runs; after a decline on the exit drain the process is shutting down and nothing follows. | Fix the destination. |
| `stopped_reason` | The background thread **died** on that exception type. Nothing further will be delivered, ever. | Restart the process; investigate the named exception. |
| `sink.dropped` | The sink discarded events **before** attempting delivery — an oversized record, or one the client refused while the rest of its batch was handed off. A batch the client refused **whole** is not counted here: the sink raises, and it is counted where the raise is caught — in `failed_batches` by the worker once its retries are spent, in `orphan_lost` outside a span, or in the fan-out's `sink.failed` when a `MultiSink` sibling delivered. | Read the stderr line: it names the cause. An oversized record means shrink what you log; a refused local produce/publish (Kafka, Pub/Sub) points at the client — a bad topic, a credential, a message it cannot serialize (a full client buffer is retried, and counted in `failed` only if it never drains). |
| `sink.failed` | The sink attempted delivery and could not confirm it — abandoned requests, partially-failed batches, responses it could not adjudicate. | Fix the destination. |
| `retired` + `submitted_after_shutdown` | `shutdown()` was called and the process **kept logging**. Those events are queued where nothing will drain them — total loss, for as long as the process runs. | Use `flush()`, not `shutdown()`, in a process that logs again. This is the serverless mistake below. |
| `incomplete_swaps` | A late `configure(sink=...)` could not confirm the previous sink was drained. The swap took effect; that sink was left open and some queued events may have gone to the new one. | Investigate the previous sink — it was hung or failing. Configure the sink before the first log where you can. |
| `inherited_sink` | This process is delivering to a sink it **inherited across a `fork`** and may not release, so it will not be closed here. Not a loss and not an alert term. | Nothing, usually. It explains a handle still open after `shutdown()`, and tells you a deployment shares one sink across a fork at all. `True` for a shared `StdoutSink` too, whose `close()` only flushes — so a `True` is not by itself evidence that anything is held. If you want the child to own its transport, build the sink in the worker process (see Forking). |
| `orphan_lost` | An event logged **with no open span** never reached the sink. That call emits on your own thread with no worker behind it, so no other field here can carry it — it is not a batch, there was no retry, and there may be no worker at all. Covers a sink that failed to *construct* as well as one that raised. | Fix the destination, or the data. The stderr line names the exception type. If a process logs this way at all, this is the field to alert on: nothing else describes that path. |
| `in_span_lost` | An event logged **inside a span** was lost before delivery: **the data** — a value that could not be turned into an event, or a span that could not be opened or closed, which counts its boundary events too — or **no drain thread at all** — the process could not start the worker, and the span's whole buffer is counted at once (SPEC-050). A `KeyboardInterrupt` or `SystemExit` raised inside the library's own build, open or close of an in-span event is counted here as well (SPEC-088); one your own code raises inside a traced function closes the span normally, and its events are delivered. Never a destination that failed at delivery; that is `failed_batches`. | Read the stderr line: it names the site. A failed build: fix the call site — a non-string message (an exception object, say) is the common cause. A whole buffer at once: the process cannot start a thread. |
| `closing_sinks` | Swapped-out sinks inside `close()` **right now** — a live gauge, not a counter. It and `queued` are the two fields here that fall as well as rise; the other integer counters only climb. Non-zero on a single read is normal during a swap. | Nothing, unless it stays non-zero. That means a destination is stuck in `close()` and will not release its resources. |

#### The event ledger: `health().events`

The fields above count in three units — submissions, batches and events — so they cannot be added
up to say where every event went. `health().events` is an `EventLedger` that can: every event is
counted once when it is asked for, in `accepted`, and is then in exactly one other term.

| Term | An event is in it when |
|---|---|
| `open_spans` | it is buffered on a span and not yet handed to the worker (a gauge) |
| `queued` | it is in the worker's queue and the worker's thread is still draining (a gauge; events, where `h.queued` counts submissions) |
| `in_flight` | the worker's thread has taken it and not finished with it, or its orphan log call is still running (a gauge) |
| `delivered` | an `emit` returned for its batch, or `deliver` answered `ACCEPTED` |
| `skipped` | `deliver` answered `SKIPPED` |
| `in_span_lost`, `orphan_lost` | the two fields above, the same values |
| `overflow_lost` | its submission met a full queue (the events of what `dropped` counts) |
| `batch_lost` | its batch was abandoned after its retries, or its retry was declined, or the exit drain declined the batch unattempted |
| `sink_lost` | a `deliver` run settled and it ended neither `ACCEPTED` nor `SKIPPED` |
| `drain_lost` | the worker's thread died holding it |
| `stranded` | it is in the queue of a worker whose thread has stopped draining for good: from the end of the thread's run, a moment before the thread itself ends, or as soon as a dying thread has counted what it held |

With no library call in progress, `accepted == pending + delivered + skipped + lost`, where
`pending` and `lost` are properties summing the gauges and the seven loss terms. `unaccounted` is
not a term: it is the events the ledger cannot place, and it is zero in a correct library. If it is
ever above zero when `shutdown()` ends, one stderr line says so; nothing is raised. The ledger ends
where a sink's `emit` returns, so a loss a sink takes inside an `emit` that returned is in
`h.sink`, not here. After a `flush()` returns, `open_spans` is the events still buffered on spans
that have not closed: each open span's `span.start`, which stays on it until it closes, and
whatever was logged after the call swept it.

```python
e = log_foundry.health().events
print(e.accepted, e.delivered, e.pending, e.lost, e.unaccounted)
```

`orphan_lost` and `in_span_lost` are deliberately two fields and their sum is deliberately not
reported. They aggregate different failure populations — one can mean the destination *or* the
data; the other never the destination — the data, or no drain thread at all (SPEC-050) — so a
single number would hide which fix applies.

`h.sink` is a `SinkLosses`, carrying `dropped`, `failed` and `resent`, or `None` — `None` when no
sink has been configured at all, and `None` when the configured sink reports nothing (`losses()` is
optional, and a sink whose `losses()` raises reports `None` too). It is **not** `None` merely
because no worker exists: since SPEC-054 it is answered
from the configuration, so it reports on the orphan path too. Note the two `dropped` fields count
different things: the worker's is backpressure at *its* queue, the sink's is an event that never
reached the wire. They are separate because the remedies do not overlap — and `sink.dropped` is
itself several causes, which is why the diagnostic line matters. Most sinks drop only what can
never fit, and an event they cannot encode at all (which only a third-party wrapper sink or a
direct `emit` can hand them, since assembly makes every event valid JSON); `KafkaSink` and
`GooglePubSubSink` also count an event their client refused while the rest of its batch was handed
off, and `SentrySink` an event the Sentry SDK discarded when it was captured. A batch refused whole raises instead and is counted where the
raise is caught: in `failed_batches` once the worker's retries are spent, in `orphan_lost`
outside a span, or in the fan-out's `sink.failed` under a `MultiSink` whose other children
delivered, since a fan-out absorbs a partial failure rather than re-raising it. A
refusal may be backpressure one layer further out than the worker's, or a misconfiguration — the
stderr line carries the exception type that distinguishes them. Every one of these drops is
counted only when the sink's `emit` returns, so a batch the worker retries counts each drop once,
and one it abandons is counted by the worker alone. And `TransformSink`,
`FilteringSink`, a FIFO `SQSSink` or `SNSSink` and the HTTP sinks count an event that your own code — the
transform, the predicate, an id callable — or the sink's render failed on, dropped alone so the
rest of its batch is still delivered, and every other sink that builds a record per event does
the same for an event it cannot encode (`NATSSink` and `SentrySink` count that one in `failed`
instead). Each such batch writes one `log-foundry: lost N event(s)` line to stderr naming the sink
and the exception type; at `shutdown()`, after a batch of the exit has been abandoned, such lines
are folded into one per distinct line. A batch in which the sink could encode nothing is not a failed batch: it
returns, counted in `sink.dropped`, because sending it again would fail the same way — so if you
alert on `failed_batches` alone, add `sink.dropped`.

`sink.failed` is an **upper bound** on loss, not a count of it. A sink that raises on total failure
counts the attempt *and* hands the batch back to the worker, whose retry may then deliver it — so a
transient outage leaves it non-zero with nothing actually lost. `failed_batches` is the record of a
batch given up on for good.

`sink.resent` is not a loss. It counts the events a shipped sink's delivery engine sent again after
a send that may have landed them — a timeout, a dropped connection or a `5xx` after the request
left — so each may be held twice at the destination, and a consumer can de-duplicate on the
event's `log_id`. It is an upper bound for those resends: a FIFO queue or topic inside its
de-duplication interval, or a client that retried inside the call and never landed anything, adds no copy but is
counted. It does not see every copy, though. A client library's own retries inside a call that
then returned, an entry a reply names as failed after an earlier attempt inside the same call had
landed it, and the worker resending a whole batch to a sink with no `deliver` can each leave a copy
that `resent` does not count. `PostgresSink` and `SQLiteSink` write each batch in one transaction
whatever mode the connection you hand them is in, autocommit included, so a batch that fails
partway leaves no rows behind to copy. An event no later send landed is still counted in
`sink.failed`.

`stopped_reason` is a type name (e.g. `"SystemExit"`), never the exception's message — a sink's
error text can carry event data. It reads `None` for a healthy worker, for a process that has never
logged, and after a clean `shutdown()`, so a plain truthiness check is safe. Without it a dead
thread showed up only indirectly, as `dropped` climbing once the queue filled — the wrong signal,
pointing at the wrong fix.

`orphan_lost` climbing is on its own a reason to look: unlike `dropped`, it is never
backpressure and never transient. Each increment is one event that reached no destination, and on
a process that logs only outside a span it is the *only* field that can say so.

`retired` is deliberately **not** alerted on by itself. A process that shuts down and then stops
logging is doing the right thing; it is the *pair* — retired, and still being handed events — that
means every log line since the shutdown has gone nowhere. That state used to read as perfectly
healthy: `stopped_reason` is `None` after a clean shutdown, and the queue simply grows.

**Seven of the thirteen fields report for a process that has no worker at all** — `sink`,
`retired`, `closing_sinks`, `inherited_sink`, `orphan_lost`, `in_span_lost` and `events`. That set
is not a list to maintain by hand: it is exactly the fields in `_lifecycle`'s `Health(...)` assembly
that are *not* guarded by `counters is None`, and re-reading that call is how to check it. A program that only
ever calls `info()`/`error()` outside a span emits synchronously and builds no background worker,
so the other six describe something that does not exist and read their empty value — zero for the
five counters, `None` for `stopped_reason` — which is why that path needs counters of its own. Until it had them, such a process
reported `queued=0 dropped=0 failed_batches=0 stopped_reason=None` over total, permanent loss, and
the only thing that said otherwise was a line on stderr. Its
`shutdown()` still closes the sink, exactly once and without starting a thread, and `retired` reads
`True` afterwards rather than staying vacuously `False`. `submitted_after_shutdown` stays `0` there
by design: a later level call is *refused* at the closed sink and announced on stderr — if the sink
guards its own post-close state — rather than queued where nothing will drain it, and those are not
the same claim. A stateless sink such as the default `StdoutSink` still accepts it.

Read a snapshot **by attribute** (`h.dropped`), as above — that is the whole contract. `Health`
and `SinkLosses` are frozen dataclasses, so `len(h)`, `h[0]` and the four-way
`queued, dropped, failed_batches, stopped_reason = health()` all raise `TypeError`. They were
`NamedTuple`s before `1.0.0`, and the tuple shape is deliberately gone: `Health` gains fields
as the library learns to report more, and while it was a tuple every one of those additions
had to argue that the positions before it were undisturbed. There are no positions to disturb
now, and adding a field is not a breaking change.

`dropped` counts submissions discarded because the queue filled; `failed_batches` counts batches
abandoned after the retry budget was spent. Overflow also warns on stderr — on the first drop and
every thousandth after it, since overflow is a high-rate condition and a line per drop would be its
own outage. A process that has never logged has no worker, and asking after its health does not
create one.

Because delivery is asynchronous, drain before the process exits. There are two drains, and
which one you want depends on whether the process is about to end:

```python
import log_foundry as lf

lf.flush()      # drain to the sink and keep going; truthy when the drain finished. What the
                # process lost during the call (its window) is counted in .lost, the sum of the
                # five fields under FlushResult below; process-wide, so it can over-count, and
                # a zero covers only the terms the ledger counts
lf.shutdown()   # drain, close the sink, and stop the worker if one started; blocks until
                # drained (30s cap on the drain — the sink's own close() is not bounded by it,
                # see below)
```

Both take a deadline, because both can be called somewhere with one. `flush(timeout=5.0)`
is falsy if the drain did not complete; `shutdown(timeout=30.0)` returns having stopped
what it could, and reports `health().stopped_reason == "ShutdownTimeout"`. Passing `None` to
either waits indefinitely, which is unsafe in any environment with an execution deadline.

**What `shutdown()`'s timeout does not bound is the live sink's own `close()`**, which runs
inline on either delivery path. A sink that blocks for a minute inside `close()` holds
`shutdown()` — and the process — for that minute, whatever you passed. Measured 6.01 s against
`shutdown(timeout=2.0)` with a 6-second close. This is deliberate rather than an oversight: both
ways of bounding it were built and reverted (a daemon closer is killed at interpreter exit
wherever it has reached, which for `SQLiteSink` can be inside `commit()`), and bounding it
properly needs `close()` itself to be interruptible, which the sink contract does not require.
If your sink's close can block, give it its own internal timeout.

**Nor does `flush()`'s timeout bound the live sink's own `flush()`**, the step that empties a
client buffer (*When the worker flushes*). It runs on your thread after the drain, whichever way
the drain went, so a slow one holds `flush()` past its timeout. A `NATSSink`'s takes up to one
`publish_timeout` of its own, 10 s by default, plus up to one more when it waits for the sink's
lock behind a delivery round; while a publish the sink abandoned less than one
`publish_timeout` ago is still pending, it spends its own share waiting for that publish rather
than being refused at once, and if the publish finishes with less than a quarter of the budget
left it raises rather than flushing with what remains. Where the caller has a hard deadline, as
a serverless handler does,
keep `publish_timeout` well inside it.

**What a broken destination can cost you.** There is one drain thread, so a sink's backoff pauses
*all* log delivery, and it spans `shutdown()`. At the defaults (`max_retries=3`) that is 0.7 s of
backoff per batch (the socket-backed sinks included, since each round re-sends every frame still
failing), and up to 90 s for an HTTP sink whose destination is sending
`Retry-After` — clamped to `max_retry_after=30.0` per wait, which you can lower. Every wait is cut
short by a shutdown, and `shutdown()`'s own timeout bounds the total either way — for the
*drain*; a wait taken inside the sink's `close()` is not bounded by it (above). Each sink's class
docstring states its own worst case.

| | `flush()` | `shutdown()` |
|---|---|---|
| Drains buffered events | yes | yes |
| Closes the sink | no | yes, unless its timeout expires first, and a forked child does not close a sink it inherited; a sink you passed to `configure()` that never received an event is closed by the exit, not by `shutdown()`; a sink a log outside a span is still inside — one made from the sink's own code, or another thread's after the 2 s grace — is left to a later call or the exit (see *`configure()` is still a startup call*) |
| Worker survives | yes | **no**, once it has stopped one; after a `shutdown()` that found no worker, a later traced call starts one |
| Repeatable | yes | yes: a later call closes what was written since, and stops a worker started since |
| Use it | before returning from a handler, or at a checkpoint | once, as the process exits |

The exit runs the same drain through `atexit`, so a normal exit flushes automatically, and then
closes each sink you passed to `configure()` that never received an event — call `shutdown()`
explicitly when you need to be certain the tail reached the sink before a fast exit, e.g. at the
end of a short script. Calling it again is safe: a later call closes only what was written
since the last one, and stops only a worker started since.

**A call made from inside the library never waits on the call it is inside.** A sink's own code,
and a signal handler or finalizer that interrupts the library, can call `flush()`, `shutdown()` or
`configure()` while the library is in the middle of something those calls would wait for:

- **A `flush()` made on the background drain thread**, from a sink's `emit` or a `sink_factory`
  the worker built, returns at once, falsy, with `reason == "re-entrant"`. The drain it would wait
  for is the thread it is running on.
- **A `shutdown()` made from a sink's own code while a `shutdown()` is running**, from the sink's
  `close()` for instance, returns at once: the shutdown already running is its effect.
- **A `shutdown()` made from a sink's own code while `configure(sink=...)` is changing the sink**,
  from its stop-signal setter or its `emit` on the drain thread, returns at once, and the shutdown
  runs when that `configure()` finishes, before it returns, within its swap budget. A close that
  shutdown starts and that outlives the budget goes on in the background, counted in
  `health().closing_sinks`, and the next `shutdown()`, or the exit, waits for it for a short
  grace carved from its own timeout. So a sink that calls `shutdown()` there and then waits for
  its own backoff to be cut short waits until the change is over. Under an audit hook that refuses
  `sys._getframe`, the library cannot tell which call is the change, so such a `shutdown()` runs at
  once instead. A `configure()` that gave up
  waiting for another sink change and runs alongside it, as its `pending` line says, takes no
  shutdown: one from its stop-signal setter runs there and then, and one from the drain thread
  runs when the other change finishes. If a `KeyboardInterrupt` or `SystemExit` cuts that
  `configure()` short, the shutdown still runs as the change unwinds, before the exception reaches
  you. Only an interrupt landing in the library's last step of the change, where it ends it, drops
  the shutdown, and then it is never left for a later call: the next `shutdown()`, or the exit,
  runs as it would have.
- **A `shutdown()` or `configure(sink=...)` made from a sink's own `emit` or `flush()` on your
  thread**, a log outside a span or a `flush()` reaching that sink, returns without closing it:
  the sink is still inside the call that made it, so it is left owed, and the next `shutdown()`,
  or the exit, closes it once, after that call has returned. A `shutdown()` made there does not
  wait on the call it is inside.
- **A signal handler or a finalizer** runs wherever it interrupts the thread, which can be inside
  one of the library's locks. A `shutdown()` or `configure()` made there returns at once and runs
  when the interrupted library call returns, before any later `shutdown()`; a `flush()` made there
  returns `"re-entrant"`. A `configure(sink=...)` held during a `shutdown()` runs once that
  shutdown is over, as a `configure()` made after `shutdown()` does — or sooner, at the end of a
  library call your sink's own code makes on that thread while the shutdown runs, such as a
  `close()` that logs.

That last case matters for a `SIGTERM` handler. One that calls `shutdown()` and then `os._exit()`
drains nothing when the signal landed inside the library, because it exits before the held
shutdown runs. Have the handler raise `SystemExit` instead, as `sys.exit()` does: the interrupted
call unwinds, running the held shutdown as it goes, and the exit drain runs after it. That holds
in a process's very first log or traced call too, before the library has set up its exit drain:
the held shutdown still runs as the call unwinds, and since nothing has been written to the sink
yet, nothing is owed a close; a shipped sink you passed to `configure()` and never wrote to is
still closed at exit. A held call that fails while the call unwinds is reported on
stderr and never replaces the `SystemExit`.

`flush(timeout=5.0)` returns a **`FlushResult`**, truthy when **the drain that carried your
events finished and abandoned no batch while the call was outstanding** — the drain it forces
ran, and so did anything else the worker emitted while it waited its turn. A truthy result is not
a promise that the sink took every event: a sink that settles a batch having dropped events, or
having answered them unknown, leaves the result truthy. **The result counts that loss instead.**
`result.lost` is the total of five counts, each named for the [event ledger](#the-event-ledger-healthevents)
term it reads: `overflow_lost`, `batch_lost`, `sink_lost`, `drain_lost` and `stranded`. Each is
the change in that term over the call's **window**, from just before the call sweeps your open
spans to the moment the drain answers it (or, where no drain answers, to when the call stops
waiting).

The counts are process-wide, so they **over-count**: they include other threads' events that
were queued ahead of yours, other threads' submissions that overflowed while you waited, and any
log made outside a span whose event the sink dropped in the window. A non-zero `lost` says the
process lost events while the call ran, not that yours were among them. A **zero** count covers
only the terms the ledger counts: a loss a sink takes inside an `emit` that returned — a failed
Kafka delivery report, a `MultiSink` child that raised beside one that accepted, an `emit`-only
sink's own internal loss — is in none of them and shows in `health().sink`, and events still
buffered on an open span, its `span.start` or what was logged after the sweep, are in
`health().events.open_spans`. `repr()` and `==`
include the counts, so a result whose window lost something is not equal to
`FlushResult(ok=True)`.

Falsy carries a `reason` saying which of these happened, because they need different fixes:

| `reason` | Means |
|---|---|
| `"timed-out"` | The drain did not finish inside your timeout — the destination is slow. |
| `"retired"` | `shutdown()` was already called. Your lifecycle is wrong, not the sink. |
| `"thread-died"` | The drain thread is gone; see `health().stopped_reason`. |
| `"queue-full"` | Backpressure — the queue could not even accept the marker. |
| `"abandoned"` | The drain that would have carried those events did not confirm delivery of them. A broken destination is one cause, but not the only one — an expiring bounded `shutdown()` answers waiting calls pessimistically, and the drain may still deliver afterwards. So this is not by itself evidence that anything was lost: `health()` is what says whether it was. |
| `"sink-flush"` | The drain finished, but the sink's own `flush()` raised — a client-side buffer that did not go out. Distinct from `"abandoned"`: the drain ran to its end, and what it lost is in the result's counts, which cover only the terms the ledger counts; the client buffer is past them. |
| `"re-entrant"` | The call was made where it would wait on itself — on the background drain thread, from a sink's `emit` or a `sink_factory` the worker built, or from a signal handler or finalizer that interrupted the library inside one of its locks — so it returned at once having done nothing, and its counts are zero. Call `flush()` from your own code instead. |

```python
result = lf.flush(5.0)
if not result:
    print(f"undelivered: {result.reason}")
```

`if lf.flush():` works exactly as it always did. `lf.flush() is True` does **not** — the result is
an object, not a bool. New `reason` values may appear in any release, so treat an unrecognised one
as "some other failure" rather than matching exhaustively.

The window starts when you call it. A batch abandoned *before* that is deliberately not its
business: the loss is already counted in `health().failed_batches` and reported on stderr, and
folding it in would make every later `flush()` in the process report a failure it did not incur.
So `flush()` answers "did the drain carrying my logs finish, and what did the process lose while
I waited", and `health()` answers "has anything been lost at all" — **check both**, as the handler
below does. A `flush()` whose drain thread dies under it waits, within its timeout, until that
thread has counted the events it held, so they are in `drain_lost`; that comes before the thread
writes its stderr line, so the wait never includes the write.

It never raises once it has accepted its `timeout` — a logging call must not be the reason
your function fails. The one refusal is of the argument itself, at entry and before anything is
drained: a NaN `timeout` raises `ValueError`, and one that is not an `int`, a `float` or `None`
raises `TypeError` (`shutdown()` does the same). Passing `timeout=None`, `math.inf` or anything
above `threading.TIMEOUT_MAX` waits indefinitely, which is unsafe anywhere with an execution
deadline.

#### Serverless / short-lived processes

In AWS Lambda (and anything else that freezes rather than exits) the rules are different, and
getting them wrong is silent:

- **Flush before the handler returns.** Lambda freezes the execution environment the instant
  your handler returns, so the worker's interval-based flush stops mid-interval and whatever is
  still queued is lost when the container is eventually reaped. `atexit` does not save you —
  a frozen environment is killed without running exit handlers, so `flush()` is the *only*
  guaranteed drain there, and a sink you configured and never logged to is not closed there
  either.
- **Put it in a `finally`.** A flush written as the last line of the handler body is precisely
  the line that does not run when the handler raises, and the invocation whose logs are most
  worth having is the one that failed.
- **A kill loses what is buffered.** A Lambda timeout or an out-of-memory kill ends the process
  with no drain. The worker ships an open span's events about once a flush interval, so a
  `SIGKILL`, a `SIGTERM` without a `shutdown()`, or `os._exit` loses up to about one interval of
  an open span's events, every still-open span's `span.start`, and whatever is queued or in a
  batch the sink has not yet accepted, and no counter survives to show it. The worker takes from
  open spans between sends, so a kill that lands while it is sending a batch, or waiting to retry
  one, loses everything logged on open spans since it last took from them.
- **Never call `shutdown()` per invocation.** Once it has stopped a worker it is terminal: that
  worker does not come back, so the first invocation on a warm container would log and every later
  one would silently log nothing. That failure reads as "works locally, broken in production". In
  a handler that only logs outside spans, `shutdown()` closes the sink on every call, so a sink
  that refuses after `close()` loses every later event.

  It is no longer silent. Logging after `shutdown()` is accepted and undeliverable, and
  `health()` says so: **`retired` is `True` and `submitted_after_shutdown` is non-zero** — that
  pair, and only that pair, is this mistake. The first such submission that nothing will drain
  also writes one stderr line naming `flush()` as the remedy, throttled to the first and every
  thousandth after it; one made while `shutdown()` is still draining, which that drain then
  delivers, is counted and writes no line.
  `stopped_reason` stays `None` throughout, because nothing failed; someone used the terminal
  drain where the repeatable one belonged.

```python
import log_foundry as lf
from log_foundry.sinks.sqs import SQSSink

lf.configure(service="billing-api", env="prod", sink=SQSSink(queue_url=QUEUE_URL))

@lf.trace
def _handler(event, context):
    lf.info("received", records=len(event["Records"]))
    return do_work(event)


def handler(event, context):
    # NOT decorated, so the span closes when `_handler` returns and its events reach the queue
    # before `flush()` runs. A `flush()` *inside* the traced function also works — it sweeps
    # every open span — but keeping it out here means there is nothing to reason about.
    try:
        return _handler(event, context)
    finally:
        # In `finally`: the failed invocation is the one worth logging. NEVER shutdown() here —
        # the worker it stops does not come back, and every later invocation on this warm
        # container would log nothing.
        drained = lf.flush()
        h = lf.health()
        if (not drained or drained.lost or h.failed_batches or h.dropped or h.stopped_reason
                or h.retired or (h.sink and (h.sink.dropped or h.sink.failed))
                or h.orphan_lost or h.in_span_lost):
            # `drained` is falsy when the drain carrying this invocation's tail did not finish.
            # `drained.lost` counts what the process lost while the call ran, and a truthy
            # `drained` can still carry a non-zero `lost`: a sink that settles a batch having
            # dropped events does not make the flush fail. Its counts cover only the terms the
            # ledger counts; a loss a sink takes inside an `emit` that returned is in `h.sink`.
            # The counters cover anything the worker lost earlier — a batch its own interval
            # trigger already gave up on, for instance.
            # `orphan_lost`/`in_span_lost` cover the two paths no worker field can describe: a
            # log made outside any span, and an event that could not be built.
            # `h.retired` catches the mistake above: inside a handler it can only mean something
            # called shutdown(), and from here on this container logs nothing.
            # Emitting this through your platform's own logger keeps it outside the pipeline
            # that just failed.
            print(f"log-foundry: undelivered logs ({drained=}, {h=})")
```

By default each invocation is its own trace, so N invocations produce N `trace_id`s. To join
them into one — a step function, a producer and its consumer — pass the context across with
[`continue_trace()`](#continuing-a-trace-across-processes).

## Event schema

Every event is the same shape (arch §6). Boundary events add a few fields:

| Field | Always | Description |
|---|---|---|
| `timestamp` | ✓ | UTC ISO-8601, millisecond precision, `Z` suffix |
| `level` | ✓ | `INFO` / `ERROR` / … |
| `message` | ✓ | `span.start` / `span.end` for boundaries |
| `trace_id` | ✓ | 16 bytes / 32 hex — shared across a trace (W3C-compatible) |
| `span_id` | ✓ | 8 bytes / 16 hex — unique per call |
| `parent_span_id` | ✓ | parent's `span_id`, or `null` at the trace root |
| `log_id` | ✓ | UUID, unique per event |
| `function` | ✓ | span name |
| `service` / `version` / `env` | ✓ | from `configure(...)` |
| `fields` | ✓ | merged user fields (config `defaults` → span `defaults` → …) |
| `duration_ms` | span.end | wall time from a monotonic delta, unrounded — full float precision |
| `status` | span.end | `"ok"` or `"error"` |
| `error` | on failure | `{"type": ..., "module": ..., "message": ..., "stack": ...}` |
| `truncated` | when a ceiling fired | `true`; absent otherwise, never `false` |

IDs are [W3C Trace Context](https://www.w3.org/TR/trace-context/)-compatible by design, so the
logs can later correlate with distributed traces cheaply.

### Field values are coerced and bounded

Every value you pass is made JSON-safe and given a size ceiling once, when the event is assembled
— so no sink can be handed a payload JSON refuses, and no single field can grow without limit.
Strings are clipped to `max_value_bytes` (8192 by default), mappings and sequences to `max_keys`
entries and `max_depth` levels. `datetime`, `UUID`, `Decimal`, `bytes` and friends render as
strings; anything with no JSON form becomes `<unserializable: TypeName>` — the type name only,
never a `repr`, so coercion can never leak a value the library was careful not to capture. The
exception is an object that claims, through `__class__`, to be a `UUID`, `Decimal`, `datetime` or
`Enum`, as a transparent proxy does: it renders through that claim with its own `str()`,
`isoformat()` or `.value`.

**Floats that are not finite are replaced.** `NaN`, `Infinity` and `-Infinity` are values Python
produces readily — a division that underflowed, a ratio over an empty window — and `json.dumps`
writes all three happily. RFC 8259 defines none of them, so a strict consumer (Fluent Bit, a
Logstash `json` codec, Jackson behind Elasticsearch) rejects the **whole record**, with nothing on
this side to see. Each becomes `<float: nan>`, `<float: inf>` or `<float: -inf>` — which one it
was is kept, because that is the only information the field still carried. Ordinary floats,
including `-0.0` and subnormals, pass through untouched.

Integers are the other case worth knowing about. They are passed through unchanged — an ID or an
amount stays a number, at full precision — but an integer too long to *render* is replaced by
`<int: ~N digits>`. CPython refuses to convert an integer past `sys.get_int_max_str_digits()`
decimal digits (**4300** by default) and raises, and `json.dumps` inherits that refusal, so with
the default configuration the interpreter's limit — not `max_value_bytes` — is what binds. You are
unlikely to meet it deliberately; `int.from_bytes(blob, "big")` over a couple of kilobytes gets
there. Any ceiling firing sets `truncated: true` on the event.

`max_value_bytes` therefore carries two units: **UTF-8 bytes** for a string, **rendered decimal
length** (sign included) for an integer. They coincide for ASCII digits, and one ceiling for "how
big may a single value get" was preferred to a second config key.

Each coercion pass over an event's fields also has two budgets, 131,072 values visited and
16 MiB of text: the value past either becomes `<node limit>` or `<size limit>`, the event is
marked `truncated`, and nothing after it is written. Note that all four ceilings bound each
*value*, and the 131,072-value and 16 MiB budgets bound the work on your thread, not the event's
size at a destination, so an event of many bounded values can still be large; see
[Known constraints](https://github.com/agriffi10/log-forge/blob/main/docs/architecture.md#known-constraints).

**Two destinations refuse values JSON allows, and their sinks repair them.** PostgreSQL cannot
store U+0000 in `jsonb` or a text column, so `PostgresSink` replaces every U+0000 — in a value, a
key, or the `service`, `version` and `env` stamps — with U+FFFD. MongoDB's BSON cannot hold an
integer outside the signed 64-bit range or a NUL in a key name, so `MongoDBSink` replaces such an
integer with the same `<int: ~N digits>` placeholder and the NUL in the key with U+FFFD (a NUL in a
value is stored as it is). Each repair is made on a copy, so another sink beside it under a
`MultiSink` sees your original value; the repaired event is delivered with `truncated: true`, as
when assembly makes the same substitution, and nothing is counted as lost. The six characters
`\u0000` written as text are not a NUL and are left alone.

**`SQLiteSink` and `PostgresSink` store a projected column value their driver cannot bind as its
JSON text, and `ClickHouseSink` binds its typed columns the same way.** In a ClickHouse
`Nullable(String)` column, a value that is not a string is stored as its JSON text; in
`duration_ms`, a `Nullable(Float64)`, a number is stored as a float and anything else, a numeric
string included, as `NULL`. Only a direct `emit` or a `TransformSink` rewriting a top-level key can
bring such a value, the event column keeps it as it was, and nothing is counted. A string that
cannot be encoded as UTF-8 in a text column costs only its own event, which is dropped, counted and
announced.

## Development

```bash
poetry install --with dev      # set up (Python 3.12+)
poetry run pytest              # test (runs in parallel by default; see addopts)
poetry run pytest -n 0         # ...serially, when debugging a failure
poetry run ruff check .        # lint (line-length 100)
poetry run mypy                # typecheck (strict, over src/)
sh scripts/spec-lint.sh        # lint the design specs
sh scripts/docs-lint.sh        # the always-loaded docs tier — NOTHING IN CI RUNS THIS
poetry run python scripts/docstring-lint.py   # the docstring rule over src/ — ALSO NOT IN CI
```

All six run before a push. The last two are the ones to remember, because they are deliberately
not CI jobs: they hold the documentation and the docstrings to rules a reviewer would otherwise
have to carry, and keeping them local means the failure lands on whoever caused it rather than on
a shared branch. Each of the three linters has a `-test.sh` beside it that proves its own checks
still fire; run that one too if you change the linter.

The library uses a src layout (`src/log_foundry/`) with a single concept per module: `config`,
`ids`, `model`, `context`, `decorator`, `api`, `console`, `worker`, `sanitize` and `results`,
the internal `_lifecycle`, `_fork` and `_diag`, and the `sinks/` package (the `base` protocol,
`stdout`, and one module per sink family — see [Sinks](#sinks)). Anything underscore-prefixed
is internal and moves without notice.
Deeper design docs live in [`docs/`](https://github.com/agriffi10/log-forge/tree/main/docs/) — start with [`docs/architecture.md`](https://github.com/agriffi10/log-forge/blob/main/docs/architecture.md).

### Continuous integration

The checks below guard this repository. Most run on every pull request; a check whose verdict
cannot change on the tree in front of it is path-filtered rather than run to the same answer
twice, and two run only after the merge — so the *When* column is part of the contract and is
worth reading before assuming a PR was audited:

| Check | Does | When | Fails the build |
|---|---|---|---|
| [`ci.yml`](https://github.com/agriffi10/log-forge/blob/main/.github/workflows/ci.yml) | ruff → mypy → pytest, on 3.12 **and** 3.13 | every PR | yes |
| [`spec-lint.yml`](https://github.com/agriffi10/log-forge/blob/main/.github/workflows/spec-lint.yml) | lints the design specs under `docs/specs/` | specs touched | yes |
| [`dependency-review.yml`](https://github.com/agriffi10/log-forge/blob/main/.github/workflows/dependency-review.yml) | fails a PR that *introduces* a dependency with a known advisory (`moderate`+) | every PR | yes |
| [`zizmor.yml`](https://github.com/agriffi10/log-forge/blob/main/.github/workflows/zizmor.yml) | static analysis of the workflow files themselves | workflow, action, dependabot or zizmor config touched; also weekly | no — reports to code scanning |
| CodeQL | `python` + `actions`, `extended` query suite; also weekly | every PR | no — reports to code scanning |
| [`integration.yml`](https://github.com/agriffi10/log-forge/blob/main/.github/workflows/integration.yml) | the extras-backed sinks against nine real services in containers | sinks, `tests/integration/`, `pyproject.toml`, `poetry.lock` or that workflow touched; also weekly | it goes red, and like every check here it is advisory — `main` requires no status check at all, and this one is furthest from earning that: nine service containers are a flakiness budget |
| [`pip-audit.yml`](https://github.com/agriffi10/log-forge/blob/main/.github/workflows/pip-audit.yml) | advisories across every extra, `--strict` | **not on PRs at all** — on the merge to `main` when the lockfile, extras, the ignore list or that workflow moved, and weekly | yes, on `main` |
| [`scorecard.yml`](https://github.com/agriffi10/log-forge/blob/main/.github/workflows/scorecard.yml) | OpenSSF Scorecard over the repository's own supply chain | **not on PRs** — on the merge to `main` when `.github/`, `scripts/`, `SECURITY.md`, `LICENSE` or the lockfile moved, and weekly | no — reports to code scanning |

**`scripts/docs-lint.sh` is deliberately not in that table**, because nothing in CI runs it. It
holds the always-loaded documentation tier to its budgets and is a local pre-push gate, so its
failure lands on whoever caused it rather than on a shared branch. Contributors run it, along
with `scripts/spec-lint.sh`, before pushing.

On a push to `main` the full `ci.yml` matrix still runs, but as the first job of
[`release.yml`](https://github.com/agriffi10/log-forge/blob/main/.github/workflows/release.yml), which `uses:` this same workflow before it would
be allowed to publish — so on main the checks are listed under the *Release* workflow, named
`test / test (py3.12)` and `test / test (py3.13)`. `ci.yml` deliberately carries no `push`
trigger of its own; it had one, and the result was that every merge ran the identical matrix
twice. A `v*` tag is gated the same way, by that same reusable call.

CodeQL runs as GitHub's **default setup** — a repository setting, not a workflow file, which is
why there is no `codeql.yml` here (adding one would disable the default setup and silently stop
the uploads). The two scanners that don't fail a build report findings to code scanning
deliberately: the alert count is the verdict there, not the green check mark.

[`dependabot.yml`](https://github.com/agriffi10/log-forge/blob/main/.github/dependabot.yml) opens scheduled version updates for `pip` and
`github-actions` on top of the security updates GitHub raises against advisories. Both ecosystems
use a cooldown so a freshly published release isn't adopted within hours of appearing, and `pip`
uses `increase-if-necessary` so an update never narrows a floor this library publishes to its
consumers.

## Security

Please report a vulnerability through GitHub's **private** reporting rather than a public issue:
[**open a draft advisory**](https://github.com/agriffi10/log-forge/security/advisories/new).
[`SECURITY.md`](https://github.com/agriffi10/log-forge/blob/main/SECURITY.md) covers what to include and what to expect — an acknowledgement
within 7 days, an assessment within 30. Fixes land on the latest released minor; there are no
long-term support branches.

Three properties of the supply chain are worth stating, since a logging library sits inside
everything it instruments:

- **Zero runtime dependencies in the core.** A default `pip install log-foundry` pulls in no
  third-party code at all; every sink needing a client sits behind an extra you opt into.
- **Every action is pinned to a commit SHA**, Dependabot maintains the pins, and every workflow
  declares least-privilege `permissions` instead of inheriting the repository default.
- **Releases publish over OIDC**, so no PyPI token is stored in the repository — see
  [Releasing](#releasing).
- **Every release ships a CycloneDX SBOM** as a release asset
  ([latest release](https://github.com/agriffi10/log-forge/releases/latest),
  `log-foundry-X.Y.Z.cdx.json`), describing the published wheel with every extra installed.
  [`SECURITY.md`](https://github.com/agriffi10/log-forge/blob/main/SECURITY.md#software-bill-of-materials) has the detail.

Scanning runs continuously rather than at release time: CodeQL over the source and the workflows,
zizmor over the workflows, `dependency-review` on every pull request, `pip-audit` across all
eleven extras, and OpenSSF Scorecard. Findings go to code scanning; `dependency-review` and
`pip-audit` are the two that fail a build — but note **where**: only `dependency-review` runs
on a pull request. `pip-audit` runs weekly and on the merge to `main`, so a floor change is
audited after it lands, not before. The weekly re-examination is the point of it: an advisory
is published on the advisory database's clock, not on this repository's.

## Releasing

**The version is never hand-edited.** It is derived from Git tags at build time by
`poetry-dynamic-versioning`, so `pyproject.toml` carries no literal version and the published
number can't drift from what Git says.

[`release.yml`](https://github.com/agriffi10/log-forge/blob/main/.github/workflows/release.yml) reuses the CI suite as a gate, then builds an
sdist and a wheel:

| Trigger | Version built | Published to PyPI as |
|---|---|---|
| merge to `main` | `X.Y.Z.devN` | **nothing, for now** — `publish-dev` is disabled |
| push tag `vX.Y.Z` | `X.Y.Z` | stable release |

Dev pre-releases **kept** the upload path exercised on every merge, so a real release was never
the first time it ran. That property is suspended along with the job, so **every** tag is now the
first upload attempted since the previous one — `v1.0.0` was the first to sit in that position
after `publish-dev` was disabled, and it succeeded, but nothing between releases exercises the
path any more, so the next tag is always exposed the same way. `pip install log-foundry` resolves
to the latest **stable** version either way — pip ignores pre-releases unless you pass `--pre`.

Cutting a release is one tag:

```bash
git tag -a v1.2.3 -m "log-foundry 1.2.3"
git push origin v1.2.3
```

**One precondition, because it fails quietly.** If `docs/release-notes/<tag>.md` exists in the
**tagged commit's tree**, the release job uses it as the release body; otherwise it generates
one from the commit range. Both are valid, but the lookup is by exact tag name and the checkout
takes the tag, so notes written for one version do nothing for another and notes added after
the tagged commit are not seen. A release body cannot be amended once published — this
repository has immutable releases — so check the file is there and named for the tag before
pushing it. **Add the version's section to [`CHANGELOG.md`](https://github.com/agriffi10/log-forge/blob/main/CHANGELOG.md) in the same commit** —
it is user-facing and no gate holds it to the tags, so it goes stale by being forgotten.
[`docs/release-notes/`](https://github.com/agriffi10/log-forge/tree/main/docs/release-notes/) holds the notes written so far, and
[`docs/spec-delivery/RELEASES.md`](https://github.com/agriffi10/log-forge/blob/main/docs/spec-delivery/RELEASES.md) records which specs each
version carried — its top row is written in the commit that version's tag is cut from, so it can
name a tag that does not exist yet.

Uploads authenticate with PyPI [Trusted Publishing](https://docs.pypi.org/trusted-publishers/)
(OIDC) through the `pypi` GitHub Environment — there is no API token stored in the repository.
A tagged build refuses to publish if the derived version doesn't match the tag, and the tagged
job deliberately omits `skip-existing` so re-pushing an already-published version fails loudly.

Every action on this path is pinned to a commit SHA, `pypa/gh-action-pypi-publish` included —
deliberately off the rolling `release/v1` branch PyPA recommends, because this is the job holding
`id-token: write` against PyPI and a mutable reference there reaches every consumer's
`pip install`. Dependabot moves the pins, so they stay maintained rather than frozen.

## License

[MIT](https://github.com/agriffi10/log-forge/blob/main/LICENSE) © Andrew Griffith
