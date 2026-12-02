# Changelog

Every released version, newest first. Where a release has notes they are the authority and this
page links them rather than restating them; the older entries predate the notes and are one-line
summaries, with the tag and the built artifacts as the record behind them.

Versions follow [semantic versioning](https://semver.org/) from `1.0.0` onward. The `0.x` line
predates that promise and broke compatibility freely.

Every version is a Git tag and the version is derived from it at build time, never hand-edited.
**The artifacts are on [PyPI](https://pypi.org/project/log-foundry/)**, not on GitHub: a
[GitHub Release](https://github.com/agriffi10/log-forge/releases) exists only for `0.10.1` and the
tags cut after it, because `release.yml` has created one for every tag since, and each carries
exactly one asset — the CycloneDX SBOM. `0.0.1` is the one tag never published at all.

**Maintaining this file:** add a section when a release is cut, newest first, linking its notes if
it has any — or, when a tag is being prepared, in the commit the tag will be cut from, which is
required whenever that version's notes link this file at `blob/<tag>/…`, since the link resolves
against the tagged tree. Nothing gates this file against the tags, so it goes stale by being
forgotten rather than by failing.

## 1.4.0 — 2026-12-02

**Sinks lose, duplicate and miscount fewer events, fewer races close a sink twice, under a write
or never, and `KinesisSink` takes `max_record_bytes`; nothing removed or renamed.** A minor release under
the `1.x` freeze, numbered 1.4.0 because `max_record_bytes` adds to the public API. Three changes
are approved `1.x` exceptions: `configure(sink=…)` refuses a sink the library has already closed,
`AzureEventHubsSink` and `NATSSink` leave a client you passed them open when they close, and a
timeout above `threading.TIMEOUT_MAX` is refused when a sink is built, on four arguments that
accepted one before. At exit a built-in sink configured bare now retries a refusing destination
until the `shutdown()` deadline, so a dead one holds `shutdown()` and the interpreter's exit for
the whole timeout, 30 s by default. A JetStream `NATSSink` batch whose only publish never returned
now fails, an injected NATS client must accept `headers=`, and a `KafkaSink` message resent after a
full queue lands after later messages of its key. It closes three of 1.3.1's four known gaps and
narrows the fourth; the notes' opening lists the changes most callers will notice and which
callers change code, and their *Known gaps* what is still open around this release's changes.
[**Full release notes**](https://github.com/agriffi10/log-forge/blob/v1.4.0/docs/release-notes/v1.4.0.md).

## 1.3.1 — 2026-11-30

**A sink `configure()` installs during a `shutdown()` is closed once; nothing added, removed or
renamed.** A patch release under the `1.x` freeze. A `configure(sink=…)` that a `shutdown()` on
another thread overtook could have its sink closed twice, one close after the other, and in two
narrow cases a sink held by the one it installed was left unclosed; both are fixed. No signature,
default or diagnostic line changes. Two other orders of that race can still close a sink twice, and
a sink held by a wrapper of your own whose `close()` leaves it alone can still be left unclosed. In
one narrow order, a log made outside any span during the race now leaves the sink written after its
last close, where 1.3.0 closed it again by accident, and in one of the fixed orders `shutdown()` can
still print that the sink may be left open. The notes' *Known gaps* describes all four.
[**Full release notes**](https://github.com/agriffi10/log-forge/blob/v1.3.1/docs/release-notes/v1.3.1.md).

## 1.3.0 — 2026-11-29

**Sinks count what their destination did not confirm, and the file and stream sinks no longer
write a batch's lines again after a write that failed partway; nothing removed or renamed.** A
minor release under the `1.x` freeze, numbered
1.3.0 because it adds public API: `EventLedger`, a new public name (`log_foundry.__all__` goes
from 35 to 36) behind the new `health().events`, which places every accepted event in exactly one
term; keyword-only arguments on five sinks, `max_message_bytes` on `SQSSink` and `SNSSink`,
`fifo`, `message_group_id` and `message_deduplication_id` on `SNSSink`, which now writes SNS
FIFO topics, `ack_wait` on `SyslogSink` and `LogstashSink`, and `confirm` on `RabbitMQSink`; and
new fields on `FlushResult`, `Health`, `SinkLosses` and `SinkCounters`. `FileSink`,
`RotatingFileSink`, `StdoutSink` and `StderrSink` move onto the delivery engine, which is what
ends that rewrite, and now count and announce what they lose; `KafkaSink` and
`GooglePubSubSink` move onto it too, and each batch waits for its delivery reports. Sinks count,
with a line, what their destination did not confirm, and a resend after a lost reply is counted
in `SinkLosses.resent`. Under a backlog the worker sends larger batches, and the exit drain sends
its backlog in batches sized to finish inside the `shutdown()` budget, which a first batch longer
than the budget, a retry after a call that failed at once, or a sink that slows partway through
the exit can still overrun. An open span's events ship about once a flush interval. A `flush()`,
`shutdown()` or `configure()` made from inside the
library no longer waits on the call it is inside. `RabbitMQSink` no longer closes a connection
you passed in; `AzureEventHubsSink` and `NATSSink` still close a client you passed in. No
existing argument's default changed and no `configure()` setting was added, but several
counters, stderr lines and timings move, and some calls 1.2.0 accepted are refused. The notes'
opening lists the forty cases that can break a working caller, and *Known gaps* lists fourteen
things that are still open; read both before you bump a `>=1,<2` pin.
[**Full release notes**](https://github.com/agriffi10/log-forge/blob/v1.3.0/docs/release-notes/v1.3.0.md).

## 1.2.0 — 2026-11-14

**One delivery engine, and a sink per process; nothing removed or renamed.** A minor release under
the `1.x` freeze: a sink may now offer an optional `deliver(batch) -> Verdict` that reports each
event's fate, and one engine resends only what can still land. The HTTP family, most SDK and
driver sinks, and the `FilteringSink`, `TransformSink` and `LogstashSink` wrappers when what they
wrap does, now offer it and stop re-sending events that already landed or can never land; every
other sink, among them `KafkaSink`, `GooglePubSubSink`, `SentrySink`, `MultiSink`, `CallbackSink`
and the file, stdout and SQLite sinks, keeps its 1.1.0 retries. `Outcome`, `Verdict`, `SinkCounters`,
`read_deliver` and `emit_via_deliver` are new public names, `log_foundry.__all__` goes from 30 to
35, and `configure(sink_factory=)` builds a sink per process, lazily, in every process, including
a forked child. One event a sink cannot encode now costs only itself, at encoding, in every sink.
The library's
lifecycle, fork and shutdown handling was rebuilt around one owner, closing a run of hangs and
double closes. `emit`'s contract, `losses()`, `SinkLosses` and every documented counter keep their
names and units, but several counters move, some configurations that were silently broken are now
refused, some error messages read differently, three wrappers' retry settings are now read-only,
and a list `PostgresSink` projects into a column now reads as JSON. The notes' opening paragraph
lists what can break a working caller, and *Known gaps* names what is still open (one
`ClickHouseSink` case, and lines a failed file or stream write can leave twice); read both before
you bump a `>=1,<2` pin.
[**Full release notes**](https://github.com/agriffi10/log-forge/blob/v1.2.0/docs/release-notes/v1.2.0.md).

## 1.1.0 — 2026-11-05

**An OTLP log sink, and fixes; nothing removed or renamed.** A feature release under the `1.x`
freeze: `from log_foundry.sinks.otlp import OTLPSink` is the one new public import path, posting
each batch as OTLP/HTTP JSON to a Collector or any backend that ingests OTLP, and the core still
has no runtime dependency. `log_foundry.__all__` is unchanged and so is every shipped sink's
constructor signature. The fixes, though, can break a caller that worked on `1.0.2`: several sink
arguments, `configure()` ceilings and `flush()`/`shutdown()` timeouts that were accepted, some of
them working and some misbehaving later, are now refused; some sink URLs and DSNs are refused or
post elsewhere; some field keys, header values, stderr lines and counters read differently;
`flush(math.inf)` now waits rather than returning at once; and `NATSSink` waits on its server
before it publishes and raises `TimeoutError` from a `close()` against a stalled server. The notes open with the list of what can break you, the
silent changes first and each item linked to its entry; read it before you bump a `>=1,<2` pin.
[**Full release notes**](https://github.com/agriffi10/log-forge/blob/v1.1.0/docs/release-notes/v1.1.0.md).

## 1.0.2 — 2026-11-03

**Behaviour corrections; no public name, signature or default changed.** A patch under the `1.x`
freeze: `log_foundry.__all__` is unchanged and so is every sink constructor. Several counters now
move where they were silent, so read the notes before you bump if you alert on `health().sink`.
`ElasticsearchSink` and `OpenSearchSink` count a `2xx` `_bulk` response they cannot read in
`dropped_unadjudicated` rather than ignoring it (and a too-deeply nested one no longer re-sends
indexed events); a drop is counted once however often the worker retries, in every shipped sink;
one bad event now costs only itself in `TransformSink`, `FilteringSink`, `SQSSink` and the HTTP
sinks; assembly is bounded in work, so a shared-sublist structure that hung the calling thread now
ends at `<node limit>` (SPEC-057, SPEC-058, SPEC-059); an HTTP sink no longer re-sends, or raises
over, a `2xx` whose body was cut short, and a status whose body could not be read is decided by its
status; and `LokiSink` timestamps are exact to the microsecond. The HTTP family now refuses at
construction a URL, method, header or credential `http.client` could never send, rather than
raising uncounted out of every `emit`, and strips surrounding whitespace from a URL. `SPEC-056`,
the OTLP sink, is a Draft and ships nothing here.
[**Full release notes**](https://github.com/agriffi10/log-forge/blob/v1.0.2/docs/release-notes/v1.0.2.md).

## 1.0.1 — 2026-09-22

**No library code changed.** Upgrading from `1.0.0` is a no-op for behaviour. This release exists
to publish the README work that landed after the `v1.0.0` tag was cut, since PyPI only rebuilds a
project page when a new version is published: the README now reads as a released `1.0.0` — badges,
a statement of what the `1.x` freeze covers, a `>=1,<2` pin example and an upgrade callout for any
`0.x` reader — its links resolve on PyPI instead of 404ing, the pipeline diagram renders, and the
project lists a Changelog URL. The freeze wording it carries is the **widened** one, covering a
sink at its documented import path; that is the first time a published page has said so.
[**Full release notes**](https://github.com/agriffi10/log-forge/blob/v1.0.1/docs/release-notes/v1.0.1.md).

## 1.0.0 — 2026-09-08

**The first release under semantic versioning, and the API freeze.** Everything in
`log_foundry.__all__`, the `Sink` protocol, and every shipped sink class at its documented import
path is fixed for the whole of `1.x`. Not a feature release but a reliability one: three audit
arcs worked through the paths where the library could lose an event, fail its caller, block
forever, or report health it could not back up.

**Upgrading from any `0.x` — read the notes first, because several of the changes are silent.**
[**Full release notes**](https://github.com/agriffi10/log-forge/blob/v1.0.0/docs/release-notes/v1.0.0.md)
— twenty-two upgrade items, ordered by how likely each is to reach you. The notes' own top four,
and one further down that bites early:

- `Health` and `SinkLosses` are frozen keyword-only dataclasses, not `NamedTuple`s. `len(h)`,
  `h[0]` and `queued, dropped, failed_batches, stopped_reason = health()` now raise `TypeError`.
  Read them by attribute.
- `Config`, `ContinueResult`, `FlushResult`, `Health` and `SinkLosses` are keyword-only, so
  positional construction raises `TypeError` — and `case Health(a, b):` no longer matches, since
  keyword-only empties `__match_args__`.
- A bad sink argument is refused where it is written rather than where it first breaks delivery,
  so an upgrade can fail at process start where `0.10.x` started fine. It reaches every
  HTTP-family sink and every subclass built on one.
- `@trace` refuses a generator function at decoration, so an upgrade can fail at import rather
  than at runtime. Trace the consumer that iterates it instead.
- Further down but early to bite: `log_foundry.sinks.util` is deleted with no alias, so
  `MemorySink`, `NullSink` and `StderrSink` move to `log_foundry.sinks.memory`, `…null` and
  `…stdout` — an `ImportError` at import time.

The quietest one is worth reading for even if nothing above applies: `continue_trace()` is now
one-shot, applying to the next root span and not surviving it. No exception and no counter, just
shorter traces than you expected.

`flush()` and `continue_trace()` also return result objects rather than booleans (`if flush():`
is unchanged; `flush() is True` is not), and a `flush()` inside an open span now sweeps it —
before `1.0.0` that delivered nothing, with every counter reading clean.

## 0.10.1 — 2026-08-02

The first release carrying a CycloneDX SBOM as a release asset.

## 0.10.0 — 2026-08-02

Supply-chain transparency, shipped **without** its SBOM. The wheel is still on PyPI, but its
GitHub Release no longer exists, and releases here are immutable so it cannot be re-cut under the
same tag. **Use `0.10.1` instead** — same contents, with the SBOM attached.

## 0.9.0 — 2026-07-31

Continuous security scanning, plus a raise to the optional extras' version floors.

## 0.8.0 — 2026-07-30

Cleanup of items left open by the preceding releases.

## 0.7.1 — 2026-07-30

Bounds on integer field values, so an integer too long to render can no longer break the record.

## 0.7.0 — 2026-07-29

Batch-response adjudication — a partially-failed batch is counted rather than blindly retried —
and worker liveness, so a dead drain thread is reported instead of showing up as a rising drop
count.

## 0.6.0 — 2026-07-27

Payload and failure safety: values are coerced and bounded once at assembly, so no sink can be
handed a payload JSON refuses.

## 0.5.0 — 2026-07-22

SQS FIFO support — message group and deduplication ids.

## 0.4.0 — 2026-07-22

Baggage on boundary events, so trace-scoped context reaches `span.start` and `span.end`.

## 0.3.0 — 2026-07-22

AWS Lambda compatibility, and cross-process trace continuation: `current_traceparent()` on the
producer, `continue_trace()` on the consumer.

## 0.2.0 — 2026-07-22

**Renamed `log_forge` → `log_foundry`**, so the import package matches the distribution name.
No compatibility shim; migrating from `0.1.x` is a find-and-replace on the import. PyPI rejects
`log-forge` as too similar to the unrelated, pre-existing
[`logforge`](https://pypi.org/project/logforge/) — its similarity check collapses separators.

## 0.1.0 — 2026-07-22

The first stable release, and a large one: the span pipeline, the logging API and console echo,
async `@trace`, the background worker, and the whole sink family — stdout, file, SQLite, the
stdlib-`logging` bridge, composition and adapter sinks, every HTTP/socket platform sink, the
queue and stream sinks, and the databases. Published as **`log-foundry`** — the distribution
carried that name from the very first upload, because PyPI rejected `log-forge` before anything
was published — while the *import* package was still `log_forge` until `0.2.0` below.

**Yanked on PyPI**, reason `Outdated API`: a range like `>=0.1.0` skips it silently and an exact
pin installs with a warning. It is the only yanked release.

## 0.0.1 — 2026-07-22

The first tag, cut before the package was published under this name.
