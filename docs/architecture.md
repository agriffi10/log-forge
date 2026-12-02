# log-foundry — Architecture

> A Python library for generating **consistent, structured logs** per function call,
> correlating them with shared IDs, and shipping them to a configured output sink
> (e.g. an SQS queue) for consumption by something like the ELK stack.

This document is the design reference. It records *what* we're building and *why*,
including the decisions made during initial design. It is intentionally ahead of the
code — sections describe the target design, not necessarily what's implemented yet.

---

## 1. Purpose & scope

log-foundry owns the **logs** pillar of observability. It does **not** ship metrics, and
OTLP traces are a planned arc item, not a built one. It deliberately uses tracing
vocabulary and ID conventions so its output correlates with — or is promoted into — traces.
The direction for what goes outward is the OpenTelemetry data model over plural transports:
OTLP is one sink among several, never the only way out.

> **Superseded in part, 2026-10-05.** This section said the library "does **not** (yet) ship
> metrics or traces" and stays logs-only. The direction is reversed for traces and for the
> data model; in-library metrics stay out. Full entry: `docs/decisions/public-api/`; first
> slice: SPEC-056.

The unit of work is a **decorated function call**. Each call:

1. opens a **span** (start time, IDs, inherited defaults),
2. accumulates **log events** that user code emits while it runs,
3. records its own **end** on completion *or* exception,
4. hands the whole buffered queue to a background worker that flushes it to the sink.

Because the queue is buffered and flushed only at the *end* of the call, log-foundry
always knows the call's outcome (success/error, duration) before it sends — see
[§10 Sampling](#10-sampling-deferred).

---

## 2. Vocabulary

We adopt standard observability terms (matches OpenTelemetry / ELK conventions):

| Term | Meaning in log-foundry |
|------|----------------------|
| **trace** | One logical end-to-end flow. Shares a single `trace_id` across every nested decorated call. |
| **span** | One decorated function call. Has its own `span_id`, a start, an end, a duration, and a status. |
| **log event** | One structured record a user emits inside a span (`info`, `error`, …). Has its own `log_id`. |
| **queue** | The in-memory buffer of log events belonging to one span. ~~Flushed together at span end.~~ Since SPEC-091 the worker takes what it holds past `span.start` about once a flush interval while the span is open, and the close hands over the rest. |
| **sink** | The configured output destination (SQS, stdout, file, HTTP, …). |

---

## 3. ID model (two tiers + hierarchy)

Correlation is the whole point (see "Correlation ID Journey" in the design brief).
We use **four** IDs:

- **`trace_id`** — shared by *every* span and *every* log event in one logical flow.
  This is what groups related events in ELK. Generated at the **root** span; inherited
  by all descendants.
- **`span_id`** — unique per decorated call (per queue).
- **`parent_span_id`** — the `span_id` of the enclosing decorated call, or `null` for the
  root. This is what makes the call hierarchy reconstructable. *(Decision: nested calls
  inherit + build hierarchy.)*
- **`log_id`** — unique per individual log event, so a single record can be referenced.

### 3.1 ID formats — W3C Trace Context compatible

`trace_id` and `span_id` use the **W3C Trace Context** wire formats rather than arbitrary
UUIDs:

- **`trace_id`** — 16 bytes, rendered as 32 lowercase hex chars.
- **`span_id`** — 8 bytes, rendered as 16 lowercase hex chars.
- **`log_id`** — internal-only, so a UUID is fine here.

The cost today is negligible, but it means a future "adopt the inbound request's trace"
feature is just *parse the `traceparent` header* (see §12), and the emitted records stay
compatible with standard distributed-tracing tooling — not only the SQS → ELK path.

### 3.2 Span relationships (current + future)

The only relationship modeled in v1 is **parent → child** (a nested decorated call runs
*within* its parent). A second, looser relationship — **"follows-from"**, for work that
is causally linked but does *not* block the parent (fire-and-forget tasks, queue handlers
that outlive the caller) — is anticipated but deferred. The ID model already accommodates
it: such a span keeps the parent's `trace_id` but records the link as follows-from rather
than child-of.

```
trace_id = 7f3a9e...                         (one flow)
└─ span A  span_id=a1  parent=null           process_payment()
   ├─ log_id=L1  "charging card"
   ├─ log_id=L2  "gateway ok"
   └─ span B  span_id=b2  parent=a1          write_ledger()   ← nested decorated call
      └─ log_id=L3  "row inserted"
```

---

## 4. Lifecycle of a decorated call

```
@log_foundry.trace
def process_payment(...):       # ── on enter ──────────────────────────────
                                #  • build the process worker if none exists yet
                                #  • resolve context: parent span? → inherit trace_id,
                                #    set parent_span_id;  else → new trace_id, parent=null
                                #  • mint span_id, record start_ts, capture function name,
                                #    merge config defaults
                                #  • push this span onto the context stack, then register
                                #    it as open
    log_foundry.info("charging")   #  • append a log event (trace_id + new log_id stamped)
    ...                         #  ── while open, about once a flush interval ──
                                #  • the worker's thread takes the buffered events past
                                #    span.start, in place, and ships them (SPEC-091)
                                # ── on exit (success OR exception) ─────────
                                #  • unregister the span, before span.end is built
                                #  • record end_ts, duration, status (ok|error)
                                #  • on error: capture exception type + traceback,
                                #    then RE-RAISE (log-foundry never swallows)
                                #  • pop the context stack
                                #  • enqueue what the span still holds to the worker
```

The decorator is **non-swallowing**: exceptions are recorded and re-raised unchanged.

---

## 5. Context propagation

*(Decision: support threads **and** asyncio.)*

- The "current span" is tracked with **`contextvars.ContextVar`**, not thread-locals.
  `contextvars` is correct under both threads and `async`/`await` (each task gets its
  own context), so users never pass the queue around manually.
- The context holds a **stack** of active spans. Entering a decorated call pushes;
  exiting pops. The top of the stack is the target for `log_foundry.info(...)` etc., and
  the source of `parent_span_id` for the next nested call.
- **Logging outside any span:** a top-level `log_foundry.info(...)` with no active span
  emits a standalone single-event queue with a fresh `trace_id` (an "orphan" log) so
  records are never silently dropped. It mints that `trace_id` unconditionally, so an orphan
  log never joins a context adopted via `continue_trace` — the adoption waits for the next
  root span. A caller on this path releases both values with `reset_context()` (SPEC-024).
- **A task that outlives its span** takes that same orphan path (SPEC-036 FR-004). `contextvars`
  copies the *same* `Span` object into every task created inside a span, so a fire-and-forget
  `create_task` can log after its parent has returned and its buffer has been handed to the
  worker. The span carries a `closed` flag set at close, and `api._log` reads it **at append
  time** — the only place that can, since nothing in the library looks at a span again once
  `_close_span` returns. The event is therefore delivered as a standalone one-event span rather
  than appended to a buffer nothing will emit, and it is counted in `orphan_lost` if the emit
  fails. What it gives up is its correlation: a fresh `trace_id`, so it leaves the trace and not
  just the span, and no ordering guarantee relative to the `span.end` that preceded it. Await the
  task inside the span if its logs must stay in the trace.

### 5.1 Baggage — trace-scoped dynamic context

`configure(defaults=...)` sets fields that are static for the whole process, and a
per-decorator `defaults=` sets fields for one call tree. **Baggage** fills the gap
between them: key/values set *at runtime* on the current trace that are then
auto-stamped onto **every span and log event at or below** the point they were set.

```python
@log_foundry.trace
def handle_request(req):
    log_foundry.set_baggage(tenant=req.tenant, request_id=req.id)
    process_payment(req.user_id)   # tenant + request_id appear on its logs too
```

- Baggage lives in the same `contextvars` context as the span stack, so it propagates
  across nested calls and `async` tasks automatically. **A new thread does not inherit it** —
  a thread starts with a fresh context, and only an explicit `copy_context()` (as
  `asyncio.to_thread` does) carries anything into it. That context then persists for the life
  of the thread, which is the mechanism behind the leak the next bullet closes.
- **The scope ends at the root span** (SPEC-024). "At or below the point they were set" is
  where baggage *starts*; where it stops is the close of the **root** span — the one opened
  when no other was active — at which point the baggage in effect before that span is
  restored. Nested spans deliberately do **not** reset: baggage set three calls deep must
  stay visible to its parent and to the siblings that follow it inside the same trace, which
  is the whole point of the feature. Without that boundary the scope is the whole
  `contextvars` context forever, and a long-lived process serving requests sequentially on
  one thread — the main thread, a pooled worker, a warm Lambda container — stamps one
  request's `user_id` onto the next request's events.
- **Set outside any span, baggage is a process-level default** and is restored *to* rather
  than erased, so it survives the traces beneath it. `configure(defaults=...)` is the better
  tool for that; `reset_context()` is what erases it, and is the only release available to a
  caller who uses the emitters without `@trace` (there is no root span to hang one on).
- The adopted inbound trace context (§12, SPEC-014) is released at the same point but is
  **cleared** rather than restored — it is a one-shot handoff to the trace it names.
- It is merged into each event's `fields` (see §6) at emit time. Precedence, lowest to
  highest: global `defaults` → per-decorator `defaults` → baggage → explicit per-call
  fields.
- Baggage crosses a process boundary **only when the caller carries it** (SPEC-014, §13):
  `current_baggage_header()` publishes it in W3C `baggage` format, `continue_trace(baggage=...)`
  adopts it. Nothing is auto-instrumented. The header is rendered from the same coercion an
  event's fields pass through and is capped at the 8192 bytes the receiving parser accepts, by
  whole members (SPEC-064).

---

## 6. Log event schema

Every emitted record is JSON with named fields (structured, never free-form text —
this is what turns logs into queryable data). Base fields stamped on **every** event:

```json
{
  "timestamp":      "2024-01-15T14:23:01.842Z",
  "level":          "INFO",
  "message":        "charging card",
  "trace_id":       "7f3a9e2b1c...",
  "span_id":        "a1...",
  "parent_span_id": "null or b2...",
  "log_id":         "L1...",
  "function":       "process_payment",
  "service":        "payments",
  "version":        "2.14",
  "env":            "prod",
  "fields":         { "user_id": 4127 }
}
```

- **Auto-capture:** the decorator captures the **function name** only (`func.__qualname__`
  where the callable has one, its type's name otherwise — SPEC-055), resolved once at
  decoration and used as both the span name and the `function` field. *(Decision: function name only — no
  automatic capture of arguments or return values, to avoid leaking secrets/PII.)*
- **Span boundary events:** span start and span end are themselves log events.
  The end event additionally carries `duration_ms`, `status` (`ok`/`error`), and on
  failure `error.type` + `error.stack`.
- **User fields** go in a nested `fields` object (arbitrary key/values) to keep them
  separate from reserved/base fields. High-cardinality values (`user_id`) are fine
  here — cardinality is a *metrics* concern, not a logs concern, **as long as we never
  auto-promote these into metric labels**.
- **A value that cannot be *rendered* is replaced, never passed through or clipped.** Two cases,
  and they share one rule: an integer past `sys.get_int_max_str_digits()` becomes
  `<int: ~N digits>` (SPEC-020), and a non-finite float becomes `<float: nan>` / `<float: inf>` /
  `<float: -inf>` (SPEC-037 FR-003). `json.dumps` writes `NaN` and `Infinity` happily and RFC
  8259 defines neither, so passing them through hands a strict consumer a record it rejects
  whole — the same shape as the integer, which raises instead. Both keep *which* value it was
  rather than coercing to `None` or `0.0`: a wrong number is worse than a visibly elided one.
  Both set `truncated: true`, because a substitution nobody can see is a silent change to the
  caller's data. Both live in `sanitize`, not at the sinks — one pass at assembly is ~~correct by
  consequence for all 40-odd `json.dumps` call sites~~ — superseded in part by SPEC-058 — correct
  for every event assembly built, and reaches the non-JSON sinks too. It is not correct by
  consequence for an event a `TransformSink` returns, because the function runs after assembly and
  can put any value back in. So the transform checks each result with invariant 8's observable and
  coerces one that fails, for type only — the same `sanitize` rules, no configured ceiling, one
  fixed depth bound — and an HTTP sink drops an event whose render still raises, alone, rather
  than losing the batch.

  > **Superseded in part by SPEC-069.** Not only an HTTP sink: every record-building sink now
  > encodes the batch through one guarded step before its first bulk call, so an event any of
  > them cannot encode is dropped alone, counted `dropped`, and a batch of nothing encodable
  > settles. And "at the sinks" is no longer empty: `PostgresSink` and `MongoDBSink` repair a
  > value their destination refuses, after assembly, marked `truncated`. The decisions live in
  > `docs/decisions/sink-delivery/` (*An event a sink cannot encode costs only itself*) and
  > `docs/decisions/event-assembly/` (*A destination's refusal is repaired at the sink*).
- **The rule holds for what the library says about *itself*, not just for events.** A stderr
  diagnostic is also a place caller data was not asked to reach, and an exception's message
  routinely carries the value that provoked it — so an absorbed failure is reported by its
  type's stored name (`_diag.type_name`), never its message, and `sanitize`'s placeholder is a type name for the
  same reason (as is SPEC-019's `Health.stopped_reason`). Every such line goes through one
  module, `src/log_foundry/_diag.py`, whose docstring states this rule and the two that travel
  with it. A test asserts no other module *calls* `stderr.write` (or `print(file=…)`, or
  `traceback.print_*`) — a lint on the idiom, not a sandbox. (SPEC-029)

### 6.1 Two ways to emit, from inside a function

While a span is active, user code has two complementary capabilities:

1. **Add a log to the span** (the default) — `log_foundry.info("msg", user_id=4127)`
   appends a structured event to the current span's queue. It rides the async pipeline
   to the sink (→ ELK). This is the bread-and-butter path.

2. **Echo a message to the console** — for surfacing something to an **end user at a
   terminal** or to a **Lambda's captured console output** (→ CloudWatch) *immediately*,
   without waiting for the async flush. It goes to **stderr**, not stdout (SPEC-031 FR-003
   corrected the earlier claim here and in §12). Triggered per-call via `echo=True`:

   ```python
   log_foundry.info("payment complete", echo=True)
   ```

Console echo characteristics:

- **Synchronous & immediate** — written at call time, independent of the background
  worker and sink. Bypasses buffering entirely.
- **Human-readable, not JSON** — emits a plain line, fixed as `f"{level:<7} {message}"`, meant
  for a person or a log scraper, distinct from the structured record sent to the sink. It is
  not a default in the sense of something overridable; there is no format setting (SPEC-031
  FR-003, as the struck-through bullet below records).
- **Additive, not a redirect** — an echoed event *still* goes into the span queue and on
  to the sink. Echo just gives it a second, instant audience.
- ~~**Configurable** — global defaults set the destination (stdout/stderr), the line
  format, and an optional `echo_level` (e.g. auto-echo everything `>= WARNING`)~~ —
  **corrected by SPEC-031 FR-003**, which found this describes a configuration surface that
  was never built and that §12 Resolved had already declined. What shipped: **per-call
  `echo=` only**, a fixed `LEVEL   message` line, and a stream chosen at `ConsoleWriter`
  construction (stderr by default) — there is no global echo destination, format or
  threshold, and no `set_stream()`. Implemented behind a tiny `ConsoleWriter`, kept separate
  from the async `Sink`.

---

## 7. Configuration

Two layers:

- **Global, once at startup** — `log_foundry.configure(...)`: `service`, `version`, `env`,
  the `sink`, and a `defaults` dict merged into every event.
- **Per-decorator overrides** — `@log_foundry.span(name=..., defaults={...})` to add or
  override fields for one call tree.

```python
import log_foundry

log_foundry.configure(
    service="payments",
    version="2.14",
    env="prod",
    sink=log_foundry.sinks.SQSSink(queue_url="https://sqs..."),
    defaults={"team": "checkout"},
)
```

**Everything but the sink is read per event; the sink is captured.** `service`, `version`, `env`,
`defaults` and the payload ceilings are looked up through `config._live_config()` as each event
  is built — the internal read, which hands back the live object rather than the copy
  `get_config()` owes a caller (SPEC-034 FR-003), so
a later `configure()` changes them immediately. The sink is different: the background worker (§9)
takes it once, when it is lazily built on the first flush. A later `configure(sink=...)` therefore
has to retarget the worker, or the config and the behaviour disagree — which is what it did until
SPEC-030, updating `get_config().sink` while every event continued to the sink captured first.

**Sink-swap semantics** (SPEC-030 FR-003). A `sink=` passed once a worker exists:

1. drains everything submitted so far to the **previous** sink — those events were submitted for
   that destination and are not carried over;
2. reassigns the worker's sink, which keeps the queue, the drain thread, the counters and the
   `atexit` registration intact (rebuilding the worker would drop what was queued and register a
   second drain), and hands the new sink its own stop signal (§9, SPEC-027, SPEC-098), a sink
   already handed being assigned nothing;
3. drains once more — a fence, not a delivery: it proves the drain thread is not still inside the
   old sink's `emit`, the one way `close()` could be called under a writer (SPEC-028);
4. closes the previous sink — except a sink the new one still holds (SPEC-087). The swap reads
   the graph it installs once, from the sink it is handed, and a sink in that graph is kept: it
   is not closed here, nor by the outgoing wrapper's forwarded release, and it joins the new
   graph, which closes it once when it is itself released, at `shutdown()`, at exit or by a later
   change that drops both. `configure(A)` then `configure(MultiSink(A, B))` closes nothing, and
   the reverse closes B only. The rule and what it rejected: `docs/decisions/pipeline/`, *A swap
   keeps the sinks the graph it installs holds, and one decision closes a sink once*; what the
   read cannot reach: §13.

One deadline covers all four steps, so a destination that hangs in any of them cannot make
`configure()` block for a multiple of the budget. Step 4 gets what is left of it: `Sink.close()`
takes no timeout, so it runs on its own **daemon** thread and is joined for the remainder — only
the waiting is bounded. Nothing is derived from an expired join: no counter moves and no line is
written, because a slow close and a stuck one are indistinguishable at that moment and a signal
that cannot tell them apart is worse than none. What is published instead is a *live* fact,
`health().closing_sinks` — the closes running at the instant it is read, which is unambiguous in a
way an expired join is not. Both
guards are re-taken after the first drain, since it blocks: a `shutdown()` landing mid-swap must
abandon the swap, or it installs a sink nothing will ever close. A drain that cannot be confirmed
does **not** cancel the swap — the caller asked for the
new sink, and silently keeping the old one is the defect being fixed — but the previous sink is
left **open for now** and `health().incomplete_swaps` records it, on SPEC-027 FR-004's reasoning
that a leaked resource in a running process beats a close raced against a write.

> **Superseded in part, SPEC-050 FR-004.** "Open" used to mean *forever*. The objection is about
> that instant — the drain thread may still be inside the old sink's `emit` — and it expires when
> that thread does, so the sink is recorded and closed by the first `shutdown()` that finds
> `is_alive()` false, detached and bounded by the same closer grace a swapped-out close already
> gets. An expired `shutdown()` still leaves it open, because the thread is still live, and the
> next call performs the close instead. What changed the decision was measuring the cost: for a
> sink whose `close()` *is* the delivery, "left open" is nine events lost, not a leaked handle.
> Full entry in `docs/decisions/sink-lifecycle/`.

Passing the sink already live is a no-op. After `shutdown()` the worker swaps nothing: it is retired, so the config is
updated and the retirement signals (§9) continue to apply — but the sink adopted by that call is
still delivered to and is closed by the orphan path below, since a retired worker owns nothing
further.

**The swap covers both delivery paths, but only the *close* is shared** (SPEC-033 FR-002). A
process that has only ever logged outside a span builds no worker, and steps 1–3 above have
nothing to do there: those events were emitted synchronously on the caller's thread and returned
before `configure()` was entered, so there is no queue to drain and no drain thread to fence out.
What remains is step 4, on the same terms — the same daemon closer, the same shared budget, the
same `closing_sinks` gauge, and the same refusal to derive anything from an expired join. The
consequence is that `incomplete_swaps` stays at zero on that path *by design*: it records a drain
that could not be confirmed, and there is no drain. Which sink to close comes from the identity
the orphan emitter recorded, not from the config, which by then names the new one; that record is
re-pointed at the new sink rather than cleared, so a process that swaps and then exits without
logging again still closes what it swapped to. The one writer neither path can fence out is an
orphan emitter on another application thread, which is why `sinks/base.py` requires `close()` to
tolerate a concurrent `emit` (§9, SPEC-028).

`configure()` remains a startup call. Two calls passing a sink at once are serialized by
`config._sink_lock`, held from the config write to the end of the swap, so whichever runs second
wins both the config and delivery and every sink is closed once; the wait comes out of the second
call's swap budget, and a wait that outlasts it proceeds unserialized with a `pending` line. Before
the lock, the two swaps' post-retarget decisions interleaved: measured at `641dfc86`, 12 of 100
runs closed a sink twice and 15 of 100 left the config naming one sink while delivery went to the
other. A span finishing on another thread during a swap may land on either sink; what is
guaranteed is that everything submitted *before* the call reached the old one. The `_worker` read that selects between the two paths *is* taken under
the process lock, because it decides whether this call may close a sink at all — unlocked, a first
`@trace` mid-construction on another thread would have its sink closed underneath it.

---

## 8. Output sinks (pluggable)

A sink is a small interface so the transport is swappable:

```python
class Sink(Protocol):
    def emit(self, batch: list[dict]) -> None: ...   # ship a batch of events
    def close(self) -> None: ...                      # flush + release resources
    # optional, each probed by name — never required, so no sink stops satisfying this:
    # def losses(self) -> SinkLosses | None: ...      # cumulative loss absorbed (SPEC-026)
    # log_foundry_stop_signal: threading.Event | None # interruptible backoff (SPEC-027)
    # def reacquire_after_fork(self) -> None:  # strand a forked child's inherited
    #                                                 # buffer (SPEC-039)
    # def deliver(self, batch) -> Verdict: ...        # per-event outcomes (SPEC-072), with
    # log_foundry_counters: SinkCounters              # required for deliver to be offered
    # log_foundry_idempotent: bool                    # only `True` counts
```

`sinks/base.py` is authoritative for all of these — what each promises, and for
`reacquire_after_fork` which sinks are actually asked, which is narrower than "whichever define
it"; `sinks/verdict.py` and `sinks/_engine.py` are authoritative for `deliver`.

**A sink carries two reporting obligations** (SPEC-026), because the worker's retry and
`health()` are built on them:

- **Total failure raises.** A sink that delivered *none* of a batch must let something
  propagate out of `emit`, after its own retries are spent. That is the only case where the
  worker's retry cannot create duplicates — nothing landed downstream to duplicate.
- **Partial failure does not.** A batch where some records landed must be counted, not raised:
  the worker retries whole batches, so raising would re-deliver what already arrived.

A sink that absorbs a total failure and returns normally is a sink the worker *believes* — the
retry never engages, `failed_batches` stays at zero and `flush()` returns `True` while every
event is lost. `losses()` is optional (`Sink` is structural, so a pre-SPEC-026 sink must keep
satisfying it) and is read through `sinks.base.read_losses`, which treats absent, non-callable,
raising and wrong-shaped alike as "reports nothing".

~~Three~~ cases where nothing landed and the sink still must not raise, each settled by an earlier
spec: an **unadjudicable** batch response (SPEC-018 — the sink cannot prove nothing landed, so a
retry risks duplicating), an **SQS sender fault** (SPEC-016 FR-006 — provably rejected, and a
byte-identical re-send can only fail the same way; an **SNS sender fault** too since SPEC-070,
below), and an **oversized** event (it can never fit,
so there is nothing to retry). All three are reported through `losses()` instead. — Superseded
in part by SPEC-058, which settles three more cases the same way, counted rather than raised: an
**unrenderable** event in the HTTP family, alone or beside oversized ones (the sink's own render
of identical input fails identically), a wrapper batch of **one failure and every other event
deliberately dropped**, and an SQS batch of **an id-callable failure and an oversized event**.
Beneath those three sits SPEC-058's principle: a raising `emit` counts nothing, and whoever
catches the raise — the worker, the orphan path, or a `MultiSink` that swallowed it — owns the
batch's count. It holds at every shipped site that decides a per-event drop: SPEC-058 applied it
to the drops `TransformSink`, `FilteringSink`, `SQSSink._chunks` and `HTTPSink._items` decide and
to `MultiSink`'s absorbed count, and SPEC-059 to the rest — the oversize drops of the
record-building sinks and the socket transport, the hand-offs `KafkaSink` and `GooglePubSubSink`
see refused, and `HTTPSink._drop_refused`'s `413`. So a `dropped` count is made only by an `emit`
that returned, and a check in `tests/test_deferral.py` holds every counter some `losses()`
reports as `dropped` to being written by that commit alone. What can still land before a raise
and again on the worker's retry is a sink's own `failed` count, an upper bound, the SQS and SNS
sender faults included — `SQSSink._send` and, since SPEC-070, `SNSSink._send` count one before
`emit` raises for a recoverable loss beside it.

> **Superseded for the HTTP family by SPEC-073:** its drops (`HTTPSink._items`, `_drop_refused`'s
> `413`, and a chunk whose request could not be built) register `SETTLED` on the delivery engine's
> run context and are committed by `_engine._commit` only when the run settles, and its `failed`
> commits once when the run ends rather than before a raise and again on the worker's retry, which
> no longer resends a shipped family sink's batch. Decision: *The HTTP family delivers in rounds on
> the engine, and a run context keeps its counters' units* (`docs/decisions/sink-delivery/`).

> **Superseded for the SDK, driver and socket sinks by SPEC-074:** `SQSSink`, `SNSSink`,
> `KinesisSink`, `FirehoseSink`, `ClickHouseSink`, `MongoDBSink`, `PostgresSink`, both Redis sinks,
> `RabbitMQSink`, `AzureEventHubsSink`, `NATSSink` and `SocketTransport` (which `SyslogSink` forwards
> to and socket-mode `LogstashSink`'s `emit` runs the adapter over) define `deliver` — one attempt
> per chunk, message or frame per round — and an `emit` that is the inline adapter. Their retry
> loops, backoff constants and hand-built `SinkLosses` are gone: `losses()` returns the engine's
> `SinkCounters`, `failed` is a property over `failed_events` (assignable), and a drop registers
> `SETTLED` on the run context, committed with the totals under one acquisition. SQS and SNS read
> `Failed` and MongoDB `writeErrors` through `_batch.adjudicate_keyed`; a sender fault is a final
> rejection, so a batch lost only to them still returns; a closed sink's round, a NATS latch and an
> SQS batch whose every id callable raised are refusals counted by their catcher alone; an SQS FIFO
> group keeps its order for `max_retries + 1` sends and holds nothing in a run's last round. Decisions: *A sink round resends only what
> failed, and an SQS FIFO group keeps its order* and *No shipped sink declares itself idempotent*.
>
> **Widened to SNS FIFO topics by SPEC-100:** a FIFO `SNSSink` holds a group's later message and
> drops an event whose id callable raised exactly as `SQSSink` does, through `sinks/_fifo.py`, the
> one module the two FIFO sinks share; the hold decision above names both.

SPEC-070 widens the first two of the original three cases. An **SNS sender fault** joins the SQS
one — the same required `SenderFault` field, read through the same `sinks/_classify.sender_fault`,
counted and never retried, a batch lost only to sender faults returning — and a Kinesis or Firehose
reply whose failed count its coded records contradict is an unadjudicable response (*A sink that
delivered nothing raises; one that delivered something reports*).

**The same rule reaches the sink's own lifecycle** (SPEC-032): a sink whose `close()` released or
invalidated a transport must **raise** on a later non-empty `emit` rather than absorb it — a
produce into a batch nothing will flush again, or a future nothing will resolve, is total failure
by a different route. A sink holding nothing to release keeps **accepting**, because refusing a
batch that would have delivered is loss the library invented. Which applies is a property of the
sink, so each records its answer in its class docstring and a lint holds every sink to one.
`emit([])` remains a no-op either way.

**A sink may report per event instead of raising for the batch** (SPEC-072). The optional
`deliver(batch) -> Verdict` returns one `Outcome` per event, by index — `ACCEPTED`, `RETRYABLE`,
`REJECTED`, `DROPPED`, `UNKNOWN` or `SKIPPED` — and an optional `retry_after` hint. `Outcome`,
`Verdict`, `SinkCounters`, the probe `read_deliver` and the adapter `emit_via_deliver` are public
(`sinks/verdict.py`, re-exported from `log_foundry`); `deliver` is never declared on the `Sink`
Protocol. The probe reads the sink's **type** and never runs a `__getattr__`, a property or a metaclass hook: `deliver` must be a plain
function in a class namespace, the `emit` ordinary lookup resolves must be a plain function on
or below that class, defined by some class and not one set on the instance, and no class may
define `__getattribute__` as a plain function (so an `emit` override that stamps or scrubs keeps
running, in a subclass, on the instance or through `__getattribute__`), and `log_foundry_counters` must be exactly a
`SinkCounters`; a class attribute `deliver = None` opts out.

One private engine, `sinks/_engine.py`, runs the rounds. The worker and the orphan path call
`run_delivery` first and fall back to `emit` unchanged when the sink does not offer `deliver`; an
engine sink's own `emit` is `emit_via_deliver`, which runs the same engine inline and keeps the 1.x
`emit` contract for a wrapper calling `inner.emit(batch)`. Only the events a verdict called
`RETRYABLE` are offered again, within the 1.x total of attempts — `(s + 1) × (w + 1)` on the worker
path, `s + 1` on the orphan path and in the adapter, `s` and `w` the sink's and the worker's
`max_retries` read as exact `int`s — and the 1.x wait schedule: the sinks' 0.1 s backoff restarting
each cycle, the worker's `cycle_backoff` between cycles, a usable hint replacing the wait it falls
on under the sink's `max_retry_after` (30 s when it declares none), every wait cut short by the
stop event when there is one, and SPEC-062's prediction asked before every further round.
> **Past that total, at exit, a run goes on (SPEC-120, 2026-12-01).** An exit batch of a shipped
> engine sink configured bare, under a `shutdown()` deadline, makes the total as above and then
> keeps retrying, each wait the continued backoff capped to the room before the deadline, on the
> worker's private `_exit_wake` rather than the stop event, until a round is declined. Every other
> run keeps the total and the cut-short waits. The decision: *The exit drain declines a retry, or
> a later batch, predicted to end past the shutdown deadline* (`docs/decisions/sink-lifecycle/`).

The worker does not resend a whole
batch around an engine run. The engine holds no lock while `deliver` runs.

The engine is the one writer of the sink's `SinkCounters`, at the end of the run through one
`Deferral`. A run **fails** when nothing was accepted and some event ended `REJECTED`, unresolved
or in a raising round, with none `UNKNOWN` or unreadable; a failed run commits only
`failed_events` and its catcher owns the batch — the worker's `failed_batches` and abandon or
declined line, `orphan_lost`, or the adapter's `SinkDeliveryError`. A settled run commits
`dropped_events` too and is announced in one `_diag.lost` line. **This extends SPEC-058's
principle to `deliver`:** a `deliver` counts nothing itself, and the engine is a fourth catcher, for
a `deliver` that raised. An exception escaping `deliver` fails its round's events (it is not a
response); an `UNKNOWN` outcome or an unreadable verdict settles, counted, because the events may
have landed; either is resent only by a sink declaring `log_foundry_idempotent = True`, and the
exception only when the sink's `_retryable_error` accepts it. The fork repair reads
`log_foundry_counters` on a sink it does not enter and replaces that one lock (invariant 12). No
shipped sink defines `deliver` at SPEC-072. The decisions are *A raising `emit` counts nothing,
nor does a `deliver`* and *A sink may report per event* in `docs/decisions/sink-delivery/`.

**A wrapper stands on the engine when what it wraps does** (SPEC-075). `FilteringSink`,
`TransformSink` and `LogstashSink` offer `deliver` exactly when their inner sink or backend offers
it: socket-mode `LogstashSink` offers on the `SocketTransport`'s counters, as `SyslogSink` does,
because the transport defines no `emit` for the probe to judge. An offering wrapper holds the
inner sink's own `SinkCounters`, so the engine's totals for a run through it land where the bare
sink's would. It copies the inner sink's `max_retries` and `max_retry_after` at construction, as
the engine reads them, into new public read-only names, and stores its stop signal where the
engine's static reader finds it while still forwarding it. So the worker runs one engine loop
with the wrapped sink's own budget, where it used to run its whole-batch loop around the inner
sink's inline engine. `FilteringSink` and `TransformSink` map the inner verdict back to their own
indices and count only their own decisions: a declined event is `SKIPPED`, a caller-code failure is
`SKIPPED` and counted on the wrapper's `_dropped` `SETTLED`, and a call whose every event failed is
`REJECTED` with the refusal marker. `RunContext.delegate` moves the inner round's marks into the
wrapper's positions, and for a malformed inner verdict inside a run sets aside what the inner
call registered, as the engine does for a bare sink. Caller code runs once per event per run:
`TransformSink` keeps each event's result and `FilteringSink` each forwarded event's decision, so a
later round forwards the same object without asking the function or the predicate again. That
is a requirement on any wrapper that forwards `deliver`, a third party's included: a file sink
matches the event whose line a write cut partway by identity (SPEC-082), so a wrapper that copies
the events between rounds has the torn line written whole after its tail, a second copy counted
nowhere. `LogstashSink` returns its backend's verdict unmapped. No wrapper
declares idempotence or calls its inner sink's `emit` from `deliver`, and each wrapper's own `emit`
keeps its 1.x body. `MultiSink` offers no `deliver`: it cannot give one verdict for an event one
child took and another refused, so it keeps calling each child's `emit`, and an engine child's
rounds run inside that one call. A failed engine child's events land in its own `failed` and again
in `MultiSink`'s absorbed count, invariant 2's recorded upper bound. The decision is *A wrapper
offers `deliver` exactly when what it wraps does, and counts only its own decisions*.

Planned implementations:

- **`StdoutSink`** — JSON lines to stdout. The **default**; zero-dependency, great for
  local dev and container log scraping.
- **`SQSSink`** — batches events to an SQS queue (the headline use case → ELK).
- (later) `FileSink`, `HTTPSink`/Logstash, `KafkaSink`.

Sinks receive **already-serialized, batched** events from the worker; they should not
know about spans or context.

---

## 9. Flush pipeline (background, non-blocking)

*(Decision: background, non-blocking flush.)*

**An explicit `flush()` drains three places, not one** (SPEC-036): the worker's queue, the events
still buffered on **open** spans (FR-001; ~~in the calling context~~ every open span in the
process since SPEC-091, below), and whatever the sink is holding
in its own **client** (FR-002 — `KafkaSink` hands to librdkafka, ~~`GooglePubSubSink` to an
unresolved future,~~ `SentrySink` to the SDK's background transport, `LoggingSink` to a handler
chain). *Corrected 2026-11-20 (SPEC-094):* `KafkaSink` and `GooglePubSubSink` now wait, in each
round, for the client's reports on the messages the round handed over, so `GooglePubSubSink` holds
no future awaiting a verdict between emits and its `flush()` only refuses when closed (*corrected
2026-11-22:* it keeps the futures its rounds left `UNKNOWN`, already counted, for `close()` to
wait on up to `overflow_timeout`), and `KafkaSink`'s serves any
pending report with `flush(0)` and never raises for a remainder, which its rounds already counted. The third runs **after** the queue drain, because the queue's events have to reach the
client buffer before it is emptied, and it is an optional `flush()` probed by `sinks.base.flush_sink`
— which **propagates** a failure where `read_losses` swallows one, since a swallowed flush failure
is a sink the worker believes. A wrapper sink forwards it, or a buffering child is unreachable
behind it (the SPEC-027 lesson about the stop signal, repeated). Without the second, a
`flush()` made inside a `@trace`d function had by construction nothing to drain — an in-span
event lives on `span.events` until the span closes — so the serverless recipe the README
published delivered nothing while every counter read clean.

The sweep leaves each span open, hands its buffer to the worker by **swap** (clearing would empty
the same list object the worker was just handed), and completes the boundary events' baggage
*before* they leave, because SPEC-015 does that at close by iterating `span.events`. A swept
`span.start` therefore carries the baggage as of the flush rather than as of the close, which is a
real semantic change and the alternative is mutating an event the worker already owns (§9.2,
SPEC-028). It builds the worker when it has something to submit, which narrows SPEC-013's
"a process that never logged has nothing to drain" rather than contradicting it. Since SPEC-091
the first span's open builds the worker, so that build is reached only when the open's failed.

~~Its bound is the calling context, and that is honest rather than incidental: `contextvars` offers
no way to enumerate another thread's or task's context.~~ **Widened by SPEC-091.** Every open span
is registered (`decorator._open_spans`) from its push until its close begins, so the bound is no
longer the calling context. A `flush()` ships the calling context's spans whole, as above, and then
hands in what every other thread's and task's open span has buffered past its `span.start`. The
worker does the same on its own thread about once a flush interval, so an open span's events
leave before it closes and a kill loses about one interval of them rather than the whole span
(§13). Those takes are **in place**: the span keeps its list, `span.start` stays on it for the
close's backfill, and a span whose close has begun is never taken from. Every write to a span's
buffer other than an append, and `continue_trace()`'s check and re-parent, happens inside one
sweep hold, an `RLock` no thread re-enters; the drain waits for it at most `_SWEEP_WAIT`. The rule,
what was measured and what was rejected: *An open span's events ship on the worker's interval*
(`docs/decisions/pipeline/`).

A span a sweep has taken from is marked, and a later `continue_trace()` on it refuses the trace
context rather than re-parenting a buffer whose events have already left — otherwise one span
carries two trace ids, which is the SPEC-024 category of wrong data rather than lost data. Since
SPEC-091 that refusal depends on timing: any sweep, the worker's or any thread's `flush()`, marks
the root span, so a `continue_trace()` made after the root span has logged can be refused, and one
made on the entry point's first line never is.

```
decorated call ends, or the worker's interval sweep takes from an open span
   │  enqueue the span's events  (fast, in-process handoff)
   ▼
[ in-memory worker queue ]  ──►  background worker thread
   │                                • drains the queue
   │                                • batches events (size/time window)
   │                                • calls sink.emit(batch)
   │                                • retries with backoff on failure
   ▼
                                  sink (SQS / stdout / …)
```

- The decorated function **returns immediately**; SQS latency and outages never block
  application code.
- **Graceful shutdown:** an `atexit` (and explicit `log_foundry.shutdown()`) hook drains
  the worker queue and `close()`s the sink so buffered events aren't lost on exit.
- **Backpressure policy:** if the worker queue is full (sink is down / slow), default to
  **drop-newest with a counted warning** rather than blocking the app. Making drop-vs-block
  configurable is **not built** and is a constraint rather than a wart — blocking would put sink
  latency back on the caller's thread, which is the one thing this section exists to prevent
  (§12, §13).
- **One drain thread, but not one caller.** The worker drains on a single thread by design —
  everything below about backoff and ordering follows from that. It is not, however, the only
  thread that reaches the sink: a level call made with no active span emits synchronously on the
  *caller's* thread (§12 Resolved), which may be any of the application's, and it does so against
  the same sink object the worker is draining into. An audit probe measured one sink entered by
  two application threads and `log-foundry-worker` at once, with overlapping calls. So `emit` and
  `close` **may be called concurrently, and a sink must tolerate it** — a requirement on
  implementations rather than something the library serializes on their behalf, since it does not
  own the orphan path's thread. `sinks/base.py` states the contract for third-party ones
  (SPEC-028).

  Which shipped sinks lock is **decided per driver, and the decision is recorded in each sink's
  docstring** — it is the vendor's contract, not something derivable from this tree. A rebindable
  stream (`FileSink`, `RotatingFileSink`), a reused socket (`SocketTransport`, `RabbitMQSink`), a
  connection with transaction scope (`SQLiteSink`, `PostgresSink`), a session-bound client
  (`ClickHouseSink`), a single-entry event loop (`NATSSink`) and a producer that is not published
  as shareable (`AzureEventHubsSink`) all take one. The sinks whose client documents its own
  thread-safety — `MongoDBSink`, the boto3 four, the Redis pair, `KafkaSink`, `SentrySink`,
  `GooglePubSubSink` — take no *transport* lock, and say why; several still guard a small piece
  of their own state (Mongo's close flag, ~~Pub/Sub's pending-futures list~~ Pub/Sub's closed flag,
under `_futures_lock`, since SPEC-094 removed the list, *corrected 2026-11-20*, and with it the
futures its rounds left unconfirmed, kept for `close()` to wait on, *corrected 2026-11-22*). A lint (`test_every_driver_backed_sink_records_a_concurrency_decision`) fails
  any driver-backed sink that neither locks nor records a reason, because the first pass at this
  worked from a hand-written roster and missed three sinks — one of which could hang an
  application thread permanently. That is the SPEC-027 roster lesson, repeated once and now
  enforced.
- **A sink's backoff pauses the single drain thread** (SPEC-027). There is one drain thread by
  design, so a sink sleeping between attempts is not making a local decision — it is a global
  pause on log delivery, and it spans `shutdown()`, which joins that thread from `atexit`. Every
  sink therefore waits on its own stop signal rather than `time.sleep`, an event every stop sets
  (SPEC-098), so a shutdown cuts an in-progress backoff short; a server-supplied `Retry-After` is clamped (it is advice from a
  destination, not an instruction the application must obey); and `shutdown()` itself takes a
  timeout, because a sink blocked *in* a network call can still hold the thread. Each retrying
  sink's docstring states its worst-case total delay.

  **The signal reaches a sink with no worker too** (SPEC-033 FR-004). `Worker._offer_stop_signal`
  was the only caller, so an orphan-only process handed its sink nothing and the guarantee above
  was simply false there — a backoff on an application thread ran to completion through
  `shutdown()` and interpreter exit, and the inline close at exit could sit behind it via the
  emit lock. ~~The orphan path now offers its own event, skipped only for a sink a live worker
  owns, and the event is replaced with a fresh one whenever it is already set~~ — superseded by
  SPEC-098: **every sink the library delivers to holds one event of its own**, assigned at its
  first delivery on whichever path reaches it first (`_lifecycle.offer_once`), set by every stop,
  and cleared in place by a `configure()` that installs the sink again with no stop running. A
  delivery after a stop with no `configure()` between finds it set, so that sink's own waits
  collapse while every attempt is still made: the cost Andrew accepted on 2026-11-16 (option 2),
  which supersedes SPEC-033 FR-004 AC-6's "the same sink logged to again". A sink installed again
  backs off as before. The worker's own retry and its drain loop wait on the worker's stop event,
  which no sink is handed, and so do the delivery engine's waits between a worker run's budget
  rounds. Since SPEC-120 one wait is on neither event: an exit batch of a bare shipped engine sink
  waits past its budget on `Worker._exit_wake`, which no sink is handed either, capped to the room before the `shutdown()` deadline (*The exit drain declines a
  retry, or a later batch, predicted to end past the shutdown deadline*,
  `docs/decisions/sink-lifecycle/`).
- **"Retries with backoff on failure" means: on a failure the sink reports.** The worker can
  only retry what reaches it as an exception, so the guarantee is conditional on §8's
  raise-on-total-failure rule. A sink that swallows its own total failure gets no retry, no
  `failed_batches`, and a `flush()` that returns `True` — the library's loss reporting is the
  sink's contract as much as the worker's code (SPEC-026). A sink that offers `deliver` is the
  other form (SPEC-072, §8): the worker runs the delivery engine instead of its `emit` loop, the
  engine's budget already holds the worker's share of retries, and a failed run moves
  `failed_batches` once with the 1.x abandon or declined line.
- **Loss the sink absorbs on purpose is reported, not retried** — a partially-failed batch, an
  oversized record, an unadjudicable response. `health().sink` carries the configured sink's
  `losses()` snapshot so the documented alert idiom covers it; it is nested rather than folded
  into the worker's own counters because `dropped` at the queue and `dropped` at the sink count
  different things. The sink's is what never reached the wire — usually an event that can never
  fit, but for the sinks whose client owns a local buffer (`KafkaSink`, `GooglePubSubSink`) also
  what that buffer refused, which is backpressure one layer further out. *Corrected 2026-11-20
  (SPEC-094):* that holds for a hand-off the client refused by raising; a full Pub/Sub client queue
  instead sets `FlowControlLimitError` on the message's future, which `GooglePubSubSink` counts in
  `failed` as a definitive refusal (§12, *Whether a full client queue is retried*).

  > **Superseded by SPEC-113 FR-001.** A full client queue is no longer absorbed by either sink:
  > Kafka's `BufferError` and Pub/Sub's `FlowControlLimitError` are `RETRYABLE` in every round and
  > resent after the engine's backoff, counted once in `failed` only if no round lands them, so a
  > full queue is not in `dropped`. What the sink's `dropped` still holds from the client is a
  > hand-off refused for any other reason. The decision: `docs/decisions/sink-delivery/` (*A
  > delivery report is `REJECTED` only when no attempt could have written the event*).
- **A forked child repairs itself, in a fixed order, and only the child** (SPEC-039). `fork`
  copies the memory and leaves the threads behind, so a child inherits a worker whose drain
  thread does not exist and locks held by threads that do not exist — measured, the child's
  events were never delivered while `health()` read clean on every term, and 19 of 60 children
  hung permanently in `info()` on the application's own thread. `_fork.py` registers **one**
  `os.register_at_fork(after_in_child=…)` handler, whose order of work is the contract:

  1. **Pin the inherited record.** Every record entry whose sink is alive is held strongly before
     anything else runs (SPEC-081). The record holds a sink the library no longer holds only
     weakly, so without the pin a sink the child stops referencing could be collected there and
     its finalizer could close the parent's transport. The pin takes no lock and its fault is
     absorbed; it runs before the roster, and before the rebind of the published re-acquisition
     list, which drops a list that may hold one.
  2. **Re-initialise every lock and event the library owns**, in two steps sharing one identity memo
     (SPEC-079). First the package's **global** primitives, listed in one roster,
     `_fork._GLOBAL_PRIMITIVES` — the runtime's state, stop, record and close-registry locks, the
     config and sink-change locks, the decorator's two and the console's — which
     `tests/test_fork_roster.py` holds complete from a live sweep of every module global and an AST
     scan of every class that assigns a primitive to `self`. Then **one walk from the runtime's
     roots**, the configured sink, the worker and the late worker: its repair frontier enters this
     package's objects and sinks, reads a container one level deep and replaces every lock and event
     on each package holder; its marking frontier follows what the repair frontier forwarded, a
     third-party wrapper's namespace and the containers, first in first out under a visit ceiling,
     then the record's live entries other than a closed package sink; a trip marks the inherited
     sinks on the heap instead (SPEC-081). A closed package sink here means an instance of a shipped
     class exactly (`_fork._defined_here(type(sink))`), never a subclass of one or of `Sink`, whose
     `close()` is the caller's code. A lock that was not held is replaced too — asking whether one
     is held has no answer that is not itself a race — and the memo keeps two holders of one
     primitive sharing it, which is what stops the worker's `_stop` drifting from the roster's
     `_state._stop`, the one object `Runtime.refresh_stop_signal` gives both. A sink's
     `log_foundry_stop_signal` is its own event since SPEC-098, not the worker's: the walk's first
     step, `_seed_signals_after_fork`, enters each such event in the memo as its own replacement,
     so a sink and every wrapper forwarding to it keep one object. Every read the walk makes is
     static, so no attribute hook of a sink runs. A registry of live `SinkCounters` repairs every engine sink's
     counters whatever holds them. An AST lint forbids building a primitive anywhere the repair
     cannot write it back.
  3. **Re-acquire what can be re-acquired.** A child must not write what its parent had
     pending, and leaves it unwritten through the optional `reacquire_after_fork()` hook
     `sinks/base.py` documents (§8). ~~A fork landing inside a file sink's `emit`, after the
     write loop and before the flush, leaves both processes holding the same pending bytes; the
     child strands its copy (`dup2` to `/dev/null`, then reopen in **append** mode)~~ —
     superseded by SPEC-082: the file sinks write through an unbuffered handle and have no such
     window, so their hook drops the parent's pending tail, the rest of a line a write cut
     partway, and reopens in **append** mode with no `dup2`. The decision is *A value the child
     inherits is stranded, never merely detached* (`docs/decisions/pipeline/`). The name says the
     larger half (SPEC-042 FR-005): a sink that returns from it has claimed the transport as
     **this process's own**, which is what makes releasing it safe later. Which hooks returned
     is published, not acted on — ownership is `_lifecycle`'s.
  4. **Run the registered handlers**, in order: the reclaim of every sink whose hook returned,
     the clearing of what no thread will finish (in-flight closes, the token sets, the
     no-worker shutdown count and the late worker, then a re-settle of the stored state), the
     adoption of a `sink_factory` (FR-006 of SPEC-079), and the worker rebuild. The worker is rebuilt **in place** with a fresh
     queue and zeroed counters, so ownership guards keyed on `_worker.sink is X` survive; a
     retired parent forks a retired child, since a fork does not undo a `shutdown()`.

  The order is the whole of it: a lock re-initialised *after* a handler that takes it is a
  handler that hangs, on the child's only thread with nothing left to interrupt it. Nothing is
  registered for the parent side — `before` does not run for a C-level fork at all (uWSGI calls
  `PyOS_AfterFork_Child` only), so the child handler has to be sufficient regardless, and a
  parent-side handler would buy a partial fix for a measured 1.20 s hold on the forking thread.

  **The child's contract is three verbs: repair, deliver, and release only what it acquired
  here** (SPEC-042). The first two are the steps above. The third is the one a fork makes
  non-obvious: the child inherits the parent's sink *object* — one socket, one SQLite handle,
  one file, two processes — and beyond the re-acquisition the library neither clones nor
  re-opens it, so closing it is the parent's transport going away. It used to do exactly that,
  twice over (§13, both struck). Now the library records which process was **handed** each sink,
  at `configure()` and at the lazy default, and every close it performs consults that record —
  the three lifecycle sites and the five shipped wrapper sinks alike. A child refuses the object
  it inherited and closes the one it built itself.

  **Unrecorded has to be unclaimable, not merely unreleasable**, which is why the child marks
  what it inherited and the parent never recorded, *before* any handler runs. Write-once alone
  defends only a record that already exists, so where the parent's walk recorded nothing a child
  could `configure()` its way into genuine ownership and destroy the transport legitimately —
  measured, through a third-party wrapper the stamp walk may not descend into.

  The deployment advice survives as the **recommendation** rather than as an "or else": build a
  connection-holding sink in the worker process. Call `configure()` from gunicorn's `post_fork`
  rather than at preload, or give the master a sink whose `close()` costs nothing to share.
  `README.md` says the same where a user deploying prefork will find it.

  Reconfiguring in the child is no longer harmful for a sink the library was handed here **and
  whose ownership the record therefore decides correctly** — the child either refuses it, or has
  re-acquired a copy of its own through the hook and is closing that. Two exceptions, and both
  are §13 residuals rather than wrinkles in the wording. A master that *builds* a connection sink
  and never configures it leaves the child as the first process to hand it over, so the child
  acquires it legitimately and closes it (#1). And a sink that **returns from the hook without
  having re-acquired everything it holds** — the reachable case being a subclass of a shipped sink
  that adds a transport — has told the record it owns the whole object, so the child closes the
  part the parent class never knew about (#2). Note the mechanism differs between the safe cases:
  refusal covers the sinks with no hook, and re-acquisition covers the ones with it. Naming only
  refusal would be wrong for every `FileSink`, which reads *releasable* in the child by design. Third-party state is out of scope by construction — a driver's locks, threads
  and descriptors are not the library's to swap, and reaching into them would be a fork fix
  that breaks a driver (§13).

- **A retired worker still receiving submissions is a reported state, not a prevented one**
  (SPEC-030). Once `shutdown()` has stopped a worker it is terminal and that worker never comes
  back, but `submit()` keeps
  accepting — so a process that logs again queues events nothing will drain. `health().retired`
  and `submitted_after_shutdown` name that pair, and the first such submission writes one
  throttled stderr line. It is a *pair* because `retired` alone is correct usage, and it is not
  `stopped_reason`, which stays `None` for a clean shutdown by SPEC-019's design and would
  otherwise make every well-behaved process read as failed. Neither refusing the submission nor
  restarting the thread was chosen: the second fights a process trying to exit, and the first
  would hide the mistake rather than surface it.

### 9.1 The sink is a durable buffer, not the final store

A core design principle: **log-foundry ships to a buffer, never directly to ELK.** The
pipeline has two distinct stages of decoupling, each absorbing a different failure mode:

```
app  ──►  in-memory worker queue  ──►  durable sink (SQS)  ──►  consumer  ──►  ELK
          └ smooths short bursts ┘     └ absorbs sustained spikes ┘   └ owns indexing ┘
```

- The **in-memory worker queue** smooths *short* bursts so the app never blocks on I/O.
- The **durable sink (SQS)** absorbs *sustained* spikes and outages: if the downstream
  consumer or ELK is slow or down, events accumulate safely in the queue instead of
  being lost or back-pressuring the app. This is exactly why a durable queue is the
  default headline sink rather than a direct `HTTPSink` to Elasticsearch — a direct
  writer couples application availability to ELK availability.
- log-foundry's responsibility **ends at the sink.** A separate consumer drains SQS and
  owns indexing into ELK; that component is out of scope for this library (§13).
- **Batching honors the sink's limits, but the worker stays sink-agnostic** — the worker
  flushes on fixed count/time thresholds and hands the sink whatever it accumulated; each
  sink re-chunks that batch to its own transport constraints. For SQS that means splitting
  into sends of ≤ 10 messages, each message and each send within the sink's message limit,
  256 KiB by default and at most 1 MiB (SPEC-096). This keeps the worker dumb and lets each
  sink own the limits only it knows about.


### 9.2 Three questions a guard can ask about the worker

> **Superseded by SPEC-054 FR-004.** This section read *four questions* until the owed-close
> record was merged. With one record, "who owns this sink's close" has one answer and is no
> longer a question a call site can get wrong, so **ownership** and **ownership ∧ moment** are
> gone and what remains of the conjunction is the moment on its own — carrying **two**
> predicates, because an abandoned drain answers them oppositely. The full entry is
> `docs/decisions/pipeline/` → *A worker guard asks one of three questions*.

Every guard that mentions the worker is classified as exactly one of three categories, and
answering with the wrong one is this codebase's most repeated defect: three reviewers told
SPEC-033 "ownership, not liveness", each naming a different call site, each was fixed, and a
fourth shipped broken (SPEC-035 FR-001) — whose own first draft then prescribed a predicate that
would have re-broken SPEC-033 in the opposite direction.

Since SPEC-040 each question is **one method on `_lifecycle._state`**, and a call site *selects*
one rather than composing a predicate. `_state` is the one instance of `Runtime`, the class that
holds all of the lifecycle bookkeeping. SPEC-077 renamed it from `_Lifecycle` and moved onto it the
closer roster, the in-flight-close registry, the ownership record and their locks, which had been
module globals. The state and the guards live in `_lifecycle.py`. `decorator.py` keeps the
decorator and the span machinery and reaches the worker only through `_lifecycle._get_worker()`.

| Category | Method | What it decides |
|---|---|---|
| **Existence** | `_state.worker_exists()` | is there anything to do, or a worker to build |
| **Liveness** | `_state.live_worker()` — the worker while its `_epoch` is the current retirement count | who **performs** an action; a retired worker performs nothing. Reading the count to *report* it is the same question, not a fourth |
| **Moment** | `_state.held(sink)` for the close, and `_state.marked_by(sink)` for whose call on a caller's thread is inside it (SPEC-116); `worker.claim_stop(deadline)` for the stop | is anything using this sink **now**, or is a stop already under way; `claim_stop` is the same question asked as a transition. ~~`_state.in_flight(sink)` for the signal refresh~~ — deleted by SPEC-098 with the refresh, its one reader; it and `held` were two predicates because an abandoned drain answers them oppositely |

**None of the three takes the lifecycle lock.** Several guards ask a question with it already
held (`_get_worker`'s inner check, `_close_owed` and `_swap_sink`), so a non-reentrant acquire
inside a question would deadlock them; and `_get_worker`'s outer check is deliberately unlocked on the `@trace` hot path. Each
read is a single atomic reference load, and a caller needing consistency across two reads takes
the lock itself. The added call costs ~6.6 ns, measured, against an ~18.6 µs span. The moment
predicate `held` does take a leaf lock — the close registry's, `_state._closes._lock`, since
SPEC-078 merged `_closing_now_lock` and `_closers_lock` into it — which is the order the shipped
code already established: the signal refresh (`_offer_orphan_signal`, then `_will_hand` until
SPEC-098 deleted it) reached that lock under the lifecycle lock before SPEC-054 folded the read
into the question, and nothing acquires the lifecycle lock beneath it.

**No sink's stop-signal setter runs under a library lock a call from inside it would wait on**
(fix after SPEC-079; `docs/decisions/sink-lifecycle/`). The setter is the sink's own code, and
one calling back into the library on the same thread hung the process wherever the hand ran under
the lifecycle lock, the sweep lock or the factory wrapper's build lock. Each path arms under the
lock and offers after releasing it (`_lifecycle.offer_once`, SPEC-098): a sink holds one event of
its own, assigned once per installation and marked handed only when a setter given it has
returned, so any thread that reaches a sink before then (an orphan log, a `flush()`, the drain
thread's next batch) offers it the same event itself, and no sink is reached before it holds its
event. ~~A hand token covered what a deciding section published, and the drain thread could emit
before a build's hand landed~~ — both gone with SPEC-098. A first hand takes `_owned_lock` only to
find or create the sink's entry. The factory call itself runs under no lock either, and a factory
inside `flush()`, `shutdown()` or a sink-changing `configure()` makes the emits waiting on its
build refuse rather than wait, because that call can be waiting on a drain thread that is one of
them. ~~During a stop, a worker build whose sink has a close in flight marks that close instead
of handing~~ — gone with SPEC-098: the build hands the sink its own event, which that stop set,
so the close keeps a set signal (`docs/decisions/sink-lifecycle/`).

**The close registry holds every owed close and every close in flight** (SPEC-078 FR-001).
`Runtime._closes`, a `_CloseRegistry`, replaced `_owed`, `_closing_now`, `_closers` and the
closer's local thread list. `take` moves a sink from owed to in flight in one call under the
lifecycle lock, and each in-flight entry records its rule — `INLINE` on the calling thread,
`JOINED` (a shutdown's fan-out, joined in full, SPEC-046) or `GRACED` (detached, given the
shutdown's one grace) — and its thread, and holds no sink. Both moment predicates end in
`_CloseRegistry.in_flight`; `health().closing_sinks` counts the `GRACED` entries whose thread is
alive. **A shutdown spends the closer grace once**: every graced wait of one call ends at that
call's `grace_end`, fixed at its first graced wait, less whatever the call already spent waiting
for a swap in flight to take its decision (`_Operation.grace_spent`). That wait comes first: a
`shutdown()` landing between a swap's retarget and its decision drained into a sink the swap had
installed but not yet armed and returned with it open, so it waits on each such swap's
`_Operation.decided`, within the grace, before it drains. A swap releases the sink it displaced
only while the owed record still owes it (`_CloseRegistry.owes`), since a sink the record no
longer owes was taken, and closed, by somebody else. `docs/decisions/pipeline/` → *A shutdown
waits for a swap in flight to decide* has the measurements.

**`State` is stored and decides** (SPEC-078 FR-003, FR-004). `Runtime._current` holds the
settled state — `RUNNING`, `CLOSED` or `UNCONFIGURED`, from the worker, the retirement count and the
owed record, never the config — written only by `Runtime._move` at the end of the four critical
sections that can change it. `Runtime._column()` reads the token sets and then `_current`, under
the lock the caller holds, and is the column of the transition table, which is total over six
calls by five states. Only `_swap_sink` consults it, because its `DRAINING` cell is the one whose
answer differs: with no live worker a swap during a drain declines, while that drain still has a
take of the owed record ahead of it (its `_Operation.drained` is unset; `Runtime._take_ahead()`). `Runtime.state` stays the
lock-free reporting view and still reports a resolved-but-unwritten config as `RUNNING`; no guard
selects it. `CLOSED` keeps its arrows (a span after a worker-less `shutdown()` builds a live
worker). `Runtime` holds three locks, `_state._lock`, the registry's leaf and `_owned_lock`, and
`docs/decisions/pipeline/` → *Lifecycle state has one holder, Runtime* says why they are not
one.

**The moment is one category with two predicates, and a transition**, and that is stated here rather
than left to be rediscovered at a site. The transition is `worker.claim_stop(deadline)` (SPEC-062):
it asks the moment as an act, setting `_stopped`, recording the deadline and taking `Worker._lock`,
so it is not a third predicate. `in_flight(sink)` asks whether the worker is *draining* into it, so
an abandoned drain counts as **over** and the sink gets a fresh stop event rather than SPEC-033
FR-004's tight retry loop. `held(sink)` asks whether the worker's thread is *alive* and may be
inside it, so the same state counts as **still inside** and the sink is left open (SPEC-027 FR-004);
since SPEC-116 it also asks whether a log outside a span, or a sink flush `flush()` makes, is inside
it on some caller's thread, read from the marks with no lock, and every take reads those marks again
after it has withdrawn the sink (`marked_by`). Both were measured on the expired-shutdown state —
SPEC-033 FR-002 closing under a live writer, SPEC-035 FR-001 the fresh event never arriving — and a
single predicate is wrong for one of the two sites whichever way it is written.

Liveness and the moment diverge the instant the retirement count moves — which is **entry** to
`shutdown()`, not its completion. One question is answered by a **return value** rather than a
predicate: `Worker.retarget` reports what it did, because the decline is taken between its two
lock acquisitions and nothing outside observes it.

The rule is enforced, not just written down: `tests/test_worker_predicate_roster.py` derives
every expression **in boolean position** naming the worker from the ASTs of `_lifecycle.py`
**and** `decorator.py` and fails
unless each one is declared with a category and a reason. Position rather than node shape is
load-bearing — `if _worker.retired:` asks exactly what `if not _worker.retired:` asks, and a
draft that matched on shape recognised only the second, which let a real guard through with the
whole suite green. Three limitations are measured and disclosed in the test rather than
hidden: the subject is recognised by **name**, matched as a substring, so
`if owner is None:` is invisible while `if owner.retired:` is caught and `if networker:` is
over-matched; a question hoisted through anything but a bare boolean operator
(`alive = bool(_worker)`, a tuple target, a container literal) is not followed, though in a test
position all of those are caught; and a lambda body is searched only when it is itself boolean.
`match` is likewise uncovered and unused here. Each is a scope decision: following every value an
arbitrary expression could carry is a walker nobody can reason about. A new call site cannot be added without deciding which
question it asks. That is deliberately a *derived* roster and not a hand-written list, for the
reason the sink rosters are (SPEC-028, SPEC-032): the completeness is the point, and a
hand-maintained list rots.

What it is complete about is guards that **name the worker**, which is narrower than the
ownership question itself. The orphan path decides who owns a close with no worker in the
expression — `_note_orphan_emit`'s `sink is _state._orphan_sink`, `_close_orphan_sink`'s
`owed is None`,
`_adopt_declined_swap`'s re-arm guard, `_swap_sink`'s `old is None or old is new_sink` — and none
is filed. SPEC-035 FR-003's own defect lived in that family, as an assignment rather than a
predicate, so a green roster is not evidence about it. Widening the sentinels to reach it would
match every sink comparison in the module, so it is recorded here instead of quietly extended.


---

## 10. Sampling (deferred)

*(Decision: send everything for now.)* Every span's queue is flushed unconditionally.

Sampling is deferred **in prose only — nothing is reserved in code.** There is no
`should_send` stub, `Protocol`, or config knob today. The shape a future hook would take:

```python
def should_send(span_summary) -> bool: ...   # default: always True
```

Its natural call site is `_close_span`, immediately before `_flush`, where this span's
`status` and `duration_ms` are already known. The hook should be **loadable from
configuration**, so policy can change without a code redeploy.

**Scope limit — that is span-outcome sampling, not tail sampling.** Tail sampling decides
per *trace*, once the trace completes. This pipeline cannot do that today:

- the buffer unit is a single span (`Span.events`), not a trace;
- each span flushes at its own close, so children are already emitted before the root
  learns its outcome;
- the worker is deliberately type-erased (`Queue[object]`) and never groups by `trace_id`;
- nothing signals trace completion — `pop_span` is a bare contextvar reset.

Real tail sampling would need a trace-scoped buffer and a root-completion signal — a
redesign of §9, not a hook. A per-span policy ("keep errors and slow calls") does plug in
at the call site above, but applied naively it emits structurally broken traces (kept
parent, dropped child), since siblings decide independently.

---

## 11. Public API sketch

```python
import log_foundry

log_foundry.configure(service="payments", version="2.14", env="prod",
                   sink=log_foundry.sinks.SQSSink(queue_url="..."))

@log_foundry.trace                      # root call: starts a new trace; captures "process_payment"
def process_payment(user_id: int):
    log_foundry.info("charging card", user_id=user_id)   # → span queue → sink
    write_ledger(user_id)            # nested span: same trace_id, parent=this span
    log_foundry.info("payment complete", echo=True)      # → queue AND printed to console now
    return "ok"

@log_foundry.trace
def write_ledger(user_id: int):
    log_foundry.debug("inserting row", user_id=user_id)

# Levels: log_foundry.debug / info / warning / error / critical
# Each appends to the current span's queue via contextvars; pass echo=True to also
# print the message to the console immediately.
```

> `@log_foundry.trace` decorates a function. The outermost decorated call starts a new
> **trace**; every decorated call (outer or nested) is a **span** within it.

---

## 12. Open items

This list predates the first line of code; the three questions it carried are settled under
*Resolved*, and SPEC-021 reconciled it so that nothing here reads as open unless it is. An item
leaves this section by being *resolved* (with the spec that settled it) or by moving to §13 as a
stated constraint — never by being deleted quietly. An item recorded rather than built leaves the
same way, struck and moved under *Resolved*, its struck line naming the §13 entry or the decision
that records it (SPEC-121).

**What belongs here rather than in §13.** §13 states what the design *will not* do — limits that
are correct and permanent. This section holds what is genuinely unfinished: a defect nobody has
scheduled, or a question deliberately left for later. The two had drifted together, and until
SPEC-045's completion this heading read "**None.**" while §13 carried six such items among its
constraints — a register saying it was empty when it was not. Each entry below names what would
close it.

**Every item open on 2026-11-30 has a disposition.** `docs/audits/2026-11-30-section-12-triage.md`
sorts each into building or recording, records Andrew's seventeen rulings of that day, and groups the
work into proposed specs. Read an item's row there before writing a spec that takes it; the item
itself stays here until a spec resolves it or a change moves it to §13.

### Open

- ~~**One value `ClickHouseSink`'s typed columns refuse costs its whole insert chunk**~~ → **closed by SPEC-113**; struck and moved under *Resolved*.

- ~~**A sink can be released while it is still live inside the graph that replaced it.**~~ →
  **closed by SPEC-087**; struck and moved under *Resolved*, with two corrections to its
  **Closed by** sentence.
- ~~**A sink the library has released loses every later event when it is handed back, and two documents disagree about whether handing it back is allowed**~~ → **closed by SPEC-112**; struck and moved under *Resolved*.
- ~~**A sink the library wrote to and never closes, behind a wrapper that leaves its member alone**~~ → **closed by SPEC-101**; struck and moved under *Resolved*.
- ~~**A kept sink a straddling orphan log put back in the record can be handed a stop signal on its own**~~ → **closed by SPEC-098**; struck and moved under *Resolved*.
- ~~**Whether the predicate roster still earns its weight**~~ → **recorded by SPEC-121** in `docs/decisions/pipeline/a-worker-guard-asks-one-of-three-questions-and-the-set-is-enforced-rather-than-remembered.md`; struck and moved under *Resolved*.
- ~~**`worker.py` and `_lifecycle.py` are unsplit and unscheduled**~~ → **recorded by SPEC-121** in `docs/decisions/pipeline/worker-py-and-lifecycle-py-stay-unsplit-until-a-spec-needs-the-split.md`; struck and moved under *Resolved*.
- ~~**A forked child's `NATSSink` refuses rather than reconnects**~~ → **recorded by SPEC-121** in §13 (a forked child's `NATSSink` refuses; build a child's own with `sink_factory=`); struck and moved under *Resolved*.
- ~~**A forked child's `SQLiteSink` refuses rather than reopens**~~ → **recorded by SPEC-121** in §13 (the macOS `SIGSEGV` entry, now naming a child's `SQLiteSink`); struck and moved under *Resolved*.
- ~~**A driver reader that dies while the status stays CONNECTED is invisible to the probe**~~ → **recorded by SPEC-121** in §13 (a `NATSSink` cannot see a dead driver reader); struck and moved under *Resolved*.
- ~~**A `NATSSink` whose driver has spent its reconnect budget is closed for good**~~ → **recorded by SPEC-121** in §13 (a `NATSSink` past its reconnect budget refuses until restart); struck and moved under *Resolved*.
- ~~**A timed-out JetStream publish is not retried, and cannot safely be**~~ → **closed by SPEC-114**; struck and moved under *Resolved*.
- ~~**`GooglePubSubSink.close()`'s bound does not cover an unboundable future**~~ → **closed by SPEC-094**; struck and moved under *Resolved*.
- ~~**A `RotatingFileSink` whose rotation keeps failing retries it once per event**~~ → **recorded by SPEC-121** in `docs/decisions/sink-delivery/a-failing-rotation-is-retried-once-per-event-trading-io-for-the-rotation-the-caller-asked-for.md`; struck and moved under *Resolved*.
- ~~**`MongoDBSink` bounds `pymongo`'s socket wait at 30 s; the server-selection wait stays the driver's**~~ → **recorded by SPEC-121** in `docs/decisions/sink-lifecycle/a-driver-wait-with-no-bound-gets-a-library-default-and-a-finite-driver-default-is-exposed-not-overridden.md`; struck and moved under *Resolved*.
- ~~**`RabbitMQSink` bounds `pika`'s blocked-connection wait at 30 s; `socket_timeout` and `stack_timeout` stay the driver's**~~ → **recorded by SPEC-121** in `docs/decisions/sink-lifecycle/a-driver-wait-with-no-bound-gets-a-library-default-and-a-finite-driver-default-is-exposed-not-overridden.md`; struck and moved under *Resolved*.
- ~~**`ClickHouseSink` exposes `clickhouse-connect`'s 300 s `send_receive_timeout` rather than overriding it**~~ → **recorded by SPEC-121** in `docs/decisions/sink-lifecycle/a-driver-wait-with-no-bound-gets-a-library-default-and-a-finite-driver-default-is-exposed-not-overridden.md`; struck and moved under *Resolved*.
- **`ElasticsearchSink` reads a `2xx` object with `items` and no truthy `errors` as success,
  unverified.** *Rewritten 2026-11-20 by SPEC-093:* ~~a `2xx` object without a truthy `errors`~~ an
  object carrying neither `errors` nor `items`, `{}` or an error document such as
  `{"error": {"type": "auth"}, "status": 500}`, is counted on `dropped_unadjudicated` since SPEC-093
  and never resent (*A batch reply that names no event adjudicates none of it*,
  `docs/decisions/sink-delivery/`). *Narrowed 2026-11-30 by SPEC-113 (ruling Q14):* an `items`
  that is a list with no entries, for a chunk that sent events, is counted the same way whatever
  `errors` says, so `{"items": []}` and `{"errors": false, "items": []}` have left this item. What
  stays is an object with a non-empty `items` and `errors` absent or false: the sink does not check that it is `_bulk`-shaped, so a server answering every POST with
  `{"items": [{"index": {"error": "x"}}, {"index": {"error": "x"}}]}` leaves `flush()` truthy,
  `failed_batches` at zero, `health().sink` at `failed=0` and stderr empty (reproduced at
  `6399298`). Undecodable and non-object bodies, and objects with neither key, are counted; this
  residue is not, because routing an absent `errors` to `dropped_unadjudicated` would charge every
  success from an endpoint that omits the key. **Closed by** deciding it with the Astra `_bulk`
  profile spec, which is where an endpoint's response shape gets settled.

- ~~**`NATSSink`'s float timeouts are forwarded to the driver unchecked**~~ → **closed by SPEC-118**; struck and moved under *Resolved*.
- ~~**A `float` timeout too large for a socket constructs and fails every `emit`**~~ → **closed by SPEC-118**; struck and moved under *Resolved*.
- ~~**The after-shutdown submission line announces a loss the final drain can still deliver**~~ → **closed by SPEC-117**; struck and moved under *Resolved*.
- ~~**`flush()` called on the drain thread waits on itself**~~ → **closed by SPEC-097**; struck and moved under *Resolved*.
- ~~**A `flush()` made inside the event ledger's registration lock waits on a drain that waits on that lock, when the sink logs through the library**~~ → **recorded by SPEC-121** in §13 (a `flush()` under the ledger's registration lock); struck and moved under *Resolved*.
- ~~**A shutdown sentinel can still strand behind the final drain on the ordinary path**~~ → **closed by SPEC-117**; struck and moved under *Resolved*.
- ~~**A `shutdown()` called inside an orphan-path sink's `emit` closes that sink from inside its own emit**~~ → **closed by SPEC-116**; struck and moved under *Resolved*.
- ~~**A sink first written by an orphan log made inside a `shutdown()`'s close is not closed by that `shutdown()`**~~ → **closed by SPEC-116**; struck and moved under *Resolved*.
- ~~**A sink a swap installs is closed twice with nothing written between when an orphan log armed it and a re-entrant `shutdown()` closed it before the swap decided**~~ → **closed by SPEC-097**; struck and moved under *Resolved*.
- ~~**A sink a swap installs is closed twice with nothing written between when a concurrent `shutdown()` took it before the swap decided**~~ → **closed by SPEC-097**; struck and moved under *Resolved*.
- ~~**An orphan log that passed its owed check before a `shutdown()` took its sink writes after the close, and the sink is owed nothing**~~ → **closed by SPEC-116**; struck and moved under *Resolved*.
- **A stop-signal setter that `flush()` or a worker build reaches before any mark closes its own
  sink from inside the setter** (SPEC-116's system-frame diff review; invariants 5 and 6). A setter
  that calls `shutdown()` is reached outside the orphan path's mark by two routes: the offer loop
  of `_flush_live_sink`, which hands each owed sink its stop signal before it marks the sink for
  its own flush, and the worker build's offer on the caller's thread. There the setter's
  `shutdown()` finds no mark of its own thread, takes the sink and closes it inside the setter;
  with the setter and `close()` sharing a non-reentrant lock it hangs. Measured with the review's
  `f2_setter_twins.py` and `f2b.py` (kept outside the repository): the orphan route leaves the sink
  owed and closes it once later, outside the setter; the `flush()` and build routes record the close
  inside the setter, and with the shared lock both hang until killed at 10 s. The same at
  `a92095fc`, so not a regression. **Closed by** the same mark around those two offers, so the
  setter's own `shutdown()` passes the sink over as the orphan route's does.
- **A late worker can be reported as timed out when nothing is wedged** (the system-frame review
  of SPEC-116 and SPEC-117 combined; invariants 6 and 11). On `_shutdown_worker`'s no-worker
  branch the first pass's graced waits, SPEC-116's mark wait and the older bystander wait, spend
  the call's one closer grace before a late worker is claimed and joined. With
  `shutdown(timeout=T)` and T at most 2 s that leaves the late worker's join about 0 s, so the call
  writes `shutdown timed out after 1s; the sink is left open because the worker thread is still
  using it; N event(s) in flight` and sets `stopped_reason="ShutdownTimeout"`, though the worker
  finishes milliseconds later with nothing queued and `unaccounted` 0. The worker-path twin joins
  first and reports nothing. Reproduced 3 of 3 by `probe_bound.py late 1 30` and
  `probe_bound_spam.py late 1 30`, kept outside the repository with SPEC-116's build notes
  (`spec-116-build/`). The shape predates SPEC-116: `probe_bystander.py 1` writes the same false
  line at `c4f5d6ab` through the bystander wait. SPEC-116 adds a trigger, an orphan log on another
  thread whose `emit` outlasts the budget while a `@trace` starts during the shutdown. **Closed
  by** deferring the no-worker branch's first-pass graced waits until a registered late worker is
  claimed and its event set.
- ~~**`test_concurrent_callers_over_seeds` does not assert its last caller's outcome**~~ → **closed by SPEC-119**; struck and moved under *Resolved*.
- **A one-event orphan round whose only attempt raised is announced twice** (SPEC-114's report,
  with `NATSSink`; filed by SPEC-116; invariant 2, *announced exactly once*). With no span active,
  `info()` runs the engine on the caller's thread, and when the sink's round loses the event the
  sink writes its own loss line and `api._log` then writes a second for the same event. Measured
  at `a92095fc` on macOS with Python 3.13.1, by `spec-116-double-announce.py` (kept outside the
  repository), 1 of 1 for each sink: a `FileSink` whose stream's `write` raises `ENOSPC` writes
  `lost 1 event(s); FileSink, 1 attempt(s), OSError errno=28` and then `lost 1 event(s); orphan
  log not delivered after 1 delivery round(s)`; an `HTTPSink(max_retries=0)` at a port nothing
  listens on writes `lost 1 request(s); HTTPSink, 1 attempt(s), connection error, URLError
  errno=61` and then the same orphan line. The ledger is right: `orphan_lost=1`,
  `unaccounted=0`, and the sink's own `losses().failed=1`, which is a sink counter where the
  ledger ends rather than a second term. SPEC-114's report saw the same two lines from a
  `NATSSink` and found the output identical at `b52cd38e`, so SPEC-114 did not cause it. It is not
  new in 1.3.0 either: `docs/release-notes/v1.3.0.md` (*The file sinks resend only what did not
  land*) describes the `FileSink` pair as shipped behaviour, and 1.x wrote two lines there too,
  the sink's and `absorbed a failure while emitting an orphan log (OSError); the event was lost`.
  **The worker path has the same shape**, measured the same way with one traced call to that
  `HTTPSink` (`spec-116-double-announce-worker.py`): `lost 1 request(s); HTTPSink, 4 attempt(s),
  …` and then `lost 2 event(s); batch abandoned after 4 emit attempts`, with `batch_lost=2` (the
  span's two events), so the fix is owed on both twins (invariant 6).
  `tests/test_delivery_paths.py::test_the_api_reports_an_orphan_loss_by_count_only` and a pattern in `tests/test_invariants_model.py` pin the orphan line's text. **Closed by** one
  line per lost event on each path, either the library's line alone when the sink announced its
  loss, or the sink's line alone with the library counting the event in its own term, once the
  spec that takes this has settled which line a caller reads and what becomes of the two test
  pins.

- ~~**`KinesisSink`'s limits predate Kinesis's 10 MiB records**~~ → **closed by SPEC-113**; struck and moved under *Resolved*.

**Filed from the 2026-11-14 audit.** Every item from here to *Resolved* was filed from
`docs/audits/2026-11-14-post-1.2.0-audit.md`, whose findings table gives each its number: the
pipeline's accounting first, then the lifecycle, the sinks, and the verification that should have
found them. Each measurement was taken at `a0f44b5f` by the probe the item names, and
`docs/audits/2026-11-14-probes/README.md` gives the command that re-runs it. The last three items
are things a frame raised and nobody verified, and each says what verifying it takes. Arc
`audit-2026-11-14` (`docs/specs/ARCS.md`) says how the remediation is cut and what Andrew decided;
an item leaves this list when a spec closes it, not because the arc names it.

- ~~**`flush()` is truthy when the sink lost some or all of the events it flushed, and the settled record is divided on whether it should be**~~ → **closed by SPEC-089**; struck and moved under *Resolved*.
- ~~**`health()` has no event unit, so invariant 2's ledger closes only by adding up stderr lines**~~ → **closed by SPEC-088**; struck and moved under *Resolved*.
- ~~**A submission that overflows the queue after `shutdown()` is counted in two loss terms**~~ → **closed by SPEC-088**; struck and moved under *Resolved*.
- ~~**A drain thread that dies leaves the batch it was holding in no counter**~~ → **closed by SPEC-088**; struck and moved under *Resolved*.
- ~~**A span that fails to open loses its two boundary events uncounted, and a failed close undercounts by one**~~ → **closed by SPEC-088**; struck and moved under *Resolved*.
- ~~**A `span.end` built while another thread sweeps the span lands on a buffer already handed over, and is lost uncounted once the drain has taken it**~~ → **closed by SPEC-088**; struck and moved under *Resolved*.
- ~~**A forked child's `health()` reports the parent's `orphan_lost` and `in_span_lost` as its own**~~ → **closed by SPEC-088**; struck and moved under *Resolved*.
- ~~**The events of a call a `BaseException` cuts short are in no counter**~~ → **closed by SPEC-088**; struck and moved under *Resolved*.
- ~~**A `BaseException` raised while a span closes leaves that span current in the caller's context**~~ → **recorded by SPEC-121** in §13 (an interrupted span close leaves the span current); struck and moved under *Resolved*.
- ~~**A JetStream `NATSSink` whose `publish_timeout` is shorter than half the flush interval loses the tail of a backlog batch**~~ → **closed by SPEC-102**; struck and moved under *Resolved*.
- ~~**A JetStream `NATSSink` backlog batch whose delivery outlasts the worker's rounds still loses its tail**~~ → **closed by SPEC-114**; struck and moved under *Resolved*.
- ~~**A dead sink whose target is already zero at the stop is handed the exit backlog in `batch_size` submissions, and its own per-batch lines are not aggregated**~~ → **closed by SPEC-103**; struck and moved under *Resolved*.
- ~~**The exit drain sizes a batch from a rate it measured earlier, and predicts its next attempt from the longest one it has seen, so an attempt the exit budget never saw can outrun the `shutdown()` deadline and leave the sink open**~~ → **recorded by SPEC-121** in §13 (the exit drain's prediction from the longest attempt seen); struck and moved under *Resolved*.
- **An exit run past its retry budget can outrun the deadline by one round when the destination
  comes back near it** (SPEC-120, Out of Scope; invariants 3 and 5; reasoned from the code, not
  measured). Since SPEC-120 an exit batch of a bare shipped engine sink retries past its budget
  until `Worker._retry_declined` refuses a round, and that rule predicts the next round from the
  run's longest so far. After instant refusals the longest is a refused connect, so a destination
  that comes back just inside the deadline less `_JOIN_MARGIN` can make a first good round many
  times longer, a whole batch's send, and run past the deadline by that round: the join expires,
  `shutdown()` returns at its timeout with `stopped_reason` `"ShutdownTimeout"`, and the sink is
  left open. It is invariant 3's "plus the sink's one in-flight call", and the shape of §13's
  *The exit drain predicts an attempt…*, a prediction from an attempt that failed at once;
  SPEC-120 builds no guard for it. **Closed by** the per-call bound that §12 *Resolved*'s *The exit
  drain sizes a batch…* names as its candidate, or by recording this
  case in §13 with that item when it moves there.
- ~~**A `NATSSink` whose abandoned-publish latch is armed refuses every round of the worker's at once, so a stall a little longer than one `publish_timeout` loses every batch the drain makes during it, and at the stop the whole backlog**~~ → **closed by SPEC-104**; struck and moved under *Resolved*.
- ~~**An owned core `NATSSink` whose abandoned publish leaves its buffer undrained refuses at once, through the PING latch, every caller that arrives after the abandoning round returned**~~ → **closed by SPEC-114**; struck and moved under *Resolved*.
- ~~**A `NATSSink` under `MultiSink`, or under any wrapper that calls its `emit`, gets no resend of the tail a stalled round left unattempted**~~ → **closed by SPEC-114**; struck and moved under *Resolved*.
- ~~**A round whose wait for an abandoned publish ends in the last milliseconds of its deadline publishes into the sliver left, so its next healthy publish is abandoned too**~~ → **closed by SPEC-114**; struck and moved under *Resolved*.
- ~~**A destination that refuses at once during the stop loses the whole exit backlog in milliseconds, even when it would be back long before the deadline**~~ → **closed by SPEC-120**; struck and moved under *Resolved*.
- ~~**`shutdown()` called from a signal handler deadlocks for good when the signal interrupts a library lock section**~~ → **closed by SPEC-097**; struck and moved under *Resolved*.
- ~~**`shutdown()` called from a sink's own `close()` waits out the closer grace on that same close**~~ → **closed by SPEC-097**; struck and moved under *Resolved*.
- ~~**One stable stop signal per sink changes a documented public protocol, and with the one-owner command path it deletes mechanisms that settled decisions fence; neither is specified yet**~~ → **closed by SPEC-098** for the stable signal; struck and moved under *Resolved*.
- ~~**Five sink modules' docstrings still describe a sink's stop signal as the worker's own event**~~ → **closed by SPEC-111**; struck and moved under *Resolved*.
- ~~**A reinstall's clear can cut the interruption of a close still running from an expired stop**~~ → **recorded by SPEC-121** in §13 (a sink a `sink_factory` hands back while the library closes it); struck and moved under *Resolved*.
- **A `sink_factory` that returns a sink the library is closing has it accepted as the live sink**
  (SPEC-121's measurement; invariants 3 and 5). SPEC-112's refusal of a released sink covers
  `configure(sink=…)` and a sink beneath a caller's wrapper, not the factory's build: with a
  `shutdown()` expired and its close of S still running on a closer thread, `configure(sink=S)`
  and `configure(sink=W(S))` were refused in 40 of 40 runs, while `configure(sink_factory=f)` with
  `f` returning S accepted it in 23 of 23, and `reinstall_built_signals` cleared S's event, so the
  close waited its whole 3.0 s backoff (Python 3.13.1 at `68129652`; the probes
  `spec-121-item32-*.py` are in the shared side-session notes folder). A wrapped hand-back
  differs by wrapper (five runs each at `1c391e0e`, `spec-121-item32-run-wrapped.py`):
  `configure(sink=MultiSink(S))` is refused, while `sink_factory=lambda: MultiSink(S)` is accepted,
  clears S's event and waits the 3.0 s, and `sink_factory=lambda: W(S)`, with `W` a caller's
  wrapper, is accepted with no clear. The closer is tested against all three. That cost is recorded in
  §13 (*A sink a `sink_factory` returns while the library is still closing it…*) and as invariant
  3's exception beside the clear; this item is the one route that remains to it. **Closed by** the
  factory's build refusing such a sink as `configure(sink=…)` does, with what the build then does
  decided by the spec that takes it; that spec also strikes the §13 entry and invariant 3's
  exception as unreachable.
- ~~**A child forked while a different parent thread is inside a sink's first setter call can run that setter in its fork repair**~~ → **recorded by SPEC-121** in §13 (a child forked while another thread makes a first setter call); struck and moved under *Resolved*.
- ~~**A sink a `sink_factory` returns again, configured after a `shutdown()`, keeps the set event**~~ → **closed by SPEC-117**; struck and moved under *Resolved*.
- ~~**Two comprehensions in `_swap_sink` iterate the live owed record**~~ → **recorded by SPEC-121** in `docs/decisions/sink-lifecycle/the-swaps-two-keep-comprehensions-read-the-live-owed-record-until-a-call-enters-them.md`; struck and moved under *Resolved*.
- ~~**The command path's deletion half**~~ → **recorded by SPEC-121** in `docs/decisions/sink-lifecycle/the-command-paths-deletion-half-waits-for-a-spec-that-needs-it.md`; struck and moved under *Resolved*.
- ~~**A sink change a shutdown withheld still arms the sink it installs where the marking take did
  not see the worker retired or its section cedes a kept sink, so that sink can be closed a second
  time at the same write count**~~ → **closed by SPEC-119**; struck and moved under *Resolved*.
- ~~**A written member beneath a caller's wrapper that does not forward its close, armed after a swap
  read the graph, is never closed**~~ → **closed by SPEC-119**; struck and moved under *Resolved*.
- ~~**`shutdown()`'s not-decided line says the sink a change installs may be left open where that change, withheld, armed nothing and the sink is already closed**~~ → **closed by SPEC-111**; struck and moved under *Resolved*.
- **`shutdown()`'s two not-decided lines can each still overstate** (found while SPEC-111 was
  specified, the cede order by SPEC-111's first diff review and the put-back and never-started
  close routes by its third; invariant 11; the cede order measured, the interrupt put-back
  reproduced by a probe, the rest reasoned from the code). SPEC-111 gave a withheld swap whose
  take saw the worker retired, and whose installed sink the record no longer owes, a line saying,
  with no actor named, that the sink was taken for closing, and kept the old line, that the sink
  may be left open, for every other swap. Five orders remain. The new line, in the cede order,
  **measured**: `tests/test_shutdown_mid_swap.py::test_a_withheld_change_whose_take_saw_the_worker_retired_arms_when_it_cedes`,
  run with `-n 0 -rP`, prints the new line in both parametrisations; the change, released after
  `shutdown()` returns, finds K kept and owed, cedes it into R and arms R, the sink it installs,
  which the line said was taken for closing; ~~R is then left for a later `shutdown()` or the
  exit, which closes it a second time, in sequence~~ (struck by SPEC-119: the arm is withheld, so
  a later take settles R and closes K in its place, and R is not closed again). The line's "a sink the change keeps … may be
  left open until exit" clause, a hedge the condition does not read, warns of K, but nothing in
  the line says the installed sink is armed again. The old line, for a
  withheld swap whose `withheld_saw` is `None`: the take saw no worker, or saw it unretired, and
  if the change's first section then reads no live worker it arms nothing unless it cedes, so the
  sink stays closed; that needs the stop's grace to expire while the change sits between
  `open_command_swap` and `_swap_sink`'s first section, which SPEC-108's tests force with
  `_ParkAtSwapEntry`. The old line, for a swap whose `installing` is `None`: the change decided
  after the call's last take, armed nothing, and ended before the announce. The new line, where
  another stop's take entry is put back: between that take and its put-back the sink reads as not
  owed, so an announce in that window says a sink was taken for closing that is then returned to
  the record. `_close_owed`'s `finally` puts back what its take did not hand off, by pass-over or
  by an interrupt before the hand-off (the third diff review reproduced the interrupt with a
  probe: the parked stop raised `KeyboardInterrupt`, `owes(S)` read true and S was left for the
  exit), and a detached release puts back the ordered members it had not closed after a
  `BaseException` (`_release_ordered`, `_release_after`); each needs a concurrent stop. The new
  line, where a `GRACED` close's thread never starts: `_start_closer` finishes the entry without
  closing the sink and writes its own "left open" line. A take by an earlier or concurrent stop that did
  take the sink is not an overstatement, since the line names no actor; SPEC-111's second diff
  review made the "was taken for closing" clause passive for that reason, after measuring a second sequential
  `shutdown()` that took nothing write "it took". **Closed by** a measurement of each
  reasoned order, and, where one reproduces, a condition that reads what decided it: the change's
  own outcome once it has ended, and the take that marked it rather than the owed record alone. The
  cede order cannot be read at the announce, because the change has not yet decided; it needs the
  new line to say the installed sink may be armed again when the change keeps a sink, or a line
  written by the change itself once it cedes.
- ~~**A signal handler that interrupts `_FactorySink`'s claim read inside `yielding()` and calls `shutdown()` still deadlocks**~~ → **recorded by SPEC-121** in §13 (the interrupt entry, case 2); struck and moved under *Resolved*.
- ~~**`ConsoleWriter._lock` stays a plain lock, so a handler that echoes into a failing stream while inside that section still deadlocks**~~ → **recorded by SPEC-121** in §13 (the interrupt entry, case 3); struck and moved under *Resolved*.
- ~~**A handler landing inside an `Event`'s own lock and setting that `Event` waits on its own thread**~~ → **recorded by SPEC-121** in §13 (the interrupt entry, case 4); struck and moved under *Resolved*.
- ~~**An interrupt between `_swap_sink`'s `took` of a displaced sink and the `release` that starts its closer loses that sink's close**~~ → **recorded by SPEC-121** in §13 (the interrupt entry, case 5); struck and moved under *Resolved*.
- ~~**An interrupt on the statements that release `config._sink_lock` or clear `_sink_holder` can leave one of them set**~~ → **recorded by SPEC-121** in §13 (the interrupt entry's case 1, folded with the skipped-`__exit__` item); struck and moved under *Resolved*.
- ~~**An interrupt can skip a `with` statement's `__exit__` and leave a library lock owned**~~ → **recorded by SPEC-121** in §13 (the interrupt entry, case 1); struck and moved under *Resolved*.
- ~~**An audit hook that refuses `sys._getframe` makes `configure(sink=...)` raise outside its documented `Raises:`**~~ → **closed by SPEC-112**; struck and moved under *Resolved*.
- ~~**A stop on a library thread deferred to a blocked first taker runs with timeout 0, its own timeout discarded**~~ → **recorded by SPEC-121** in §13 (a `shutdown()` deferred on a library thread during a sink change); struck and moved under *Resolved*.
- ~~**A child forked while a sink change is in flight sends its spans to the old sink and its orphan logs to the new one**~~ → **recorded by SPEC-121** in §13 (a child forked mid-change splits its two paths across two sinks); struck and moved under *Resolved*.
- ~~**A fork from inside a sink's `close()` during a no-worker `shutdown()` leaves the child's `_shutdown_running` at −1**~~ → **recorded by SPEC-121** in §13 (a fork from inside a sink's `close()` under a no-worker stop); struck and moved under *Resolved*.
- ~~**A second `shutdown()` made from a stop-signal setter during a forked child's fork repair waits on a drain thread the repair has not started**~~ → **closed by SPEC-098**; struck and moved under *Resolved*.
- ~~**A child forked while another thread of the parent is writing to `sys.stderr` hangs on its first diagnostic**~~ → **recorded by SPEC-121** in §13 (a child forked while another thread writes to `sys.stderr`); struck and moved under *Resolved*.
- ~~**A TCP `SyslogSink` or `LogstashSink` counts a frame as accepted when `sendall` returns, so frames written after the peer closed vanish uncounted**~~ → **closed by SPEC-093**; struck and moved under *Resolved*.
- ~~**A send whose reply is lost is sent again, and the resend is neither counted nor keyed**~~ → **closed by SPEC-095**; struck and moved under *Resolved*.
- ~~**An event a send may have landed is counted as lost when no later send lands it**~~ → **closed by SPEC-121** as already ruled, in `docs/decisions/sink-delivery/a-resend-after-a-send-that-may-have-landed-is-counted-and-its-key-is-the-events-log-id.md`; struck and moved under *Resolved*.
- ~~**`SNSSink` cannot write an SNS FIFO topic**~~ → **closed by SPEC-100** (2026-11-24); struck and moved under *Resolved*.
- ~~**When the engine's own commit raises, a run's resends are neither counted nor announced**~~ → **closed by SPEC-095**; struck and moved under *Resolved*.
- ~~**An AWS batch reply that names no failure is read as full delivery**~~ → **closed by SPEC-093**; struck and moved under *Resolved*.
- ~~**`SentrySink`'s SDK backend counts an event the SDK discarded as sent**~~ → **closed by SPEC-093**; struck and moved under *Resolved*.
- ~~**`KafkaSink` and `GooglePubSubSink` give their verdict when the client queues a message, not when the broker answers**~~ → **closed by SPEC-094**; struck and moved under *Resolved*.
- ~~**Whether a full client queue is retried**~~ → **closed by SPEC-113**; struck and moved under *Resolved*.
- ~~**An injected autocommit connection breaks the database sinks' all-or-nothing write**~~ → **closed by SPEC-113**; struck and moved under *Resolved*.
- ~~**`RabbitMQSink` publishes without confirms, so an unroutable message or one written to a dead socket reads as accepted**~~ → **closed by SPEC-093**; struck and moved under *Resolved*.
- ~~**The one generative test cannot find the lifecycle defects it is cited as guarding**~~ → **recorded by SPEC-121** in `docs/decisions/working-rules/the-model-gates-its-close-count-only-where-one-caller-makes-it-exact-and-soaks-it-under-concurrency-on-request.md`; struck and moved under *Resolved*.
- ~~**`NATSSink` leaves the events past a round's deadline unattempted and counts them in no per-event term**~~ → **closed by SPEC-088**; struck and moved under *Resolved*.
- ~~**The model test's lost-line oracle does not read the two lines the exit drain has written since SPEC-090, so a run whose exit drain abandons more than one batch fails a gating assertion**~~ → **closed by #393**; struck and moved under *Resolved*.
- ~~**No single fault script exists that every sink must pass**~~ → **closed by SPEC-092**; struck and
  moved under *Resolved*.
- ~~**CI cannot see a hang, a platform difference or an untested line**~~ → **closed by SPEC-115**; struck and moved under *Resolved*.
- ~~**Four delivery docs still carry an "Owed until the PR's CI is green" line that nobody struck**~~ → **closed by SPEC-111**; struck and moved under *Resolved*.
- **SPEC-092's owed conformance run never ran on the PR's head commit** (SPEC-111's build, FR-005;
  no invariant: it concerns the delivery record). `docs/spec-delivery/SPEC-092-sink-conformance-corpus.md`
  owes the corpus's verdicts in `integration.yml`'s unit-suite step with every extra, by
  `workflow_dispatch` on the PR's branch, and `CI / test` on 3.12 and 3.13. On PR #411's head
  commit, `b47154d2`, `CI / test` run 44389922256 concluded success, but no `integration.yml` run of
  any event exists; the one `workflow_dispatch` run, 44387432616, ran on `3e3836b8`, the PR's first
  commit, and so does not settle a criterion of the tree that landed. The line stays unstruck with a
  pointer here. **Closed by** an `integration.yml` run whose unit-suite step carries every extra on
  a commit whose corpus is SPEC-092's, read for its conclusion and the corpus's skip conditions,
  and then striking the line with that run; or by recording here that no such run will be made.
- ~~**Three comments give a suite time that CI may no longer show**~~ → **closed by SPEC-111**; struck and moved under *Resolved*.
- ~~**Tagging the pending release `v1.3.0` without renaming its notes file silently ships generated notes**~~ → **closed by the 1.3.0 release preparation** (no spec); struck and moved under *Resolved*.
- ~~**Reply shapes beside decision A's still read as full delivery**~~ → **closed by SPEC-113**; struck and moved under *Resolved*.
- **A short per-record array, or `items` of one empty entry, still reads as full delivery** (found
  while SPEC-113 was authored, re-measuring the item above; measured at `b52cd38e`; invariants 2
  and 7). Ruling Q14 extended decision A to an empty per-record array, and SPEC-113 built only
  that. A reply whose array is shorter than the chunk but not empty is outside its wording, and
  still reads every record `ACCEPTED`. On the positional reader, a Kinesis reply of
  `{"FailedRecordCount": 0, "Records": [{}]}` for three records, the Firehose reply of the same
  shape, or either with the count absent, is delivered: with a `0` or absent count and nothing
  coded, `_batch._adjudicate_counted` delivers the chunk without comparing the array's length to
  it. On the `_bulk` reader, `{"items": [{}]}` for three events, with no truthy `errors`, passes
  the `errors` test and reads all `ACCEPTED`, as any object with a non-empty `items` and no truthy
  `errors` does. Measured with three events each: `accepted=3`, nothing counted. Both readings are
  pinned as they read today, by
  `tests/test_reply_names_no_event.py::test_a_short_array_with_a_zero_count_reads_as_today` and by
  the `short-items` row of `tests/test_sinks_elasticsearch.py`'s
  `test_an_object_without_truthy_errors_is_read_as_success_unverified`, so the spec that takes this
  sees those tests move. As with decision A's shapes, only a proxy, an emulator or a broken
  stand-in returns one. **Closed by** a ruling on whether an array shorter than its chunk, beside
  a `0` or absent count or no truthy `errors`, adjudicates none of the chunk, applied to both
  readers. The `_bulk` half belongs with the open `ElasticsearchSink` item on `items` with no
  truthy `errors`, since routing a non-empty `items` to unadjudicated for want of `errors` is what
  that item leaves to the Astra `_bulk` profile.

- ~~**`DEFAULT_CLOSER_GRACE` does not bound the live sink's close**~~ → **closed by SPEC-112**; struck and moved under *Resolved*.

- ~~**A `RabbitMQSink` publish whose channel never opened is counted as a resend that may have landed**~~ → **closed by SPEC-113**; struck and moved under *Resolved*.
- ~~**The overlap SPEC-101's FR-002 removes returns in the swap's unlocked graph-read window**~~ → **closed by SPEC-119**; struck and moved under *Resolved*.
- ~~**`_CloseRegistry._written` and `_after` hold a sink strongly when its type cannot be weakly referenced**~~ → **recorded by SPEC-121** in §13 (the ownership record's residual 1, extended to `_written` and `_after`); struck and moved under *Resolved*.
- ~~**A `KeyboardInterrupt` in `release()`'s preamble leaves a taken entry in flight for good**~~ → **recorded by SPEC-121** in §13 (the interrupt entry, case 6); struck and moved under *Resolved*.

- ~~**`SQSSink`'s class docstring lists none of its three FIFO attributes**~~ → **closed by SPEC-111**; struck and moved under *Resolved*.

- **`SQSSink` and `SNSSink` list none of their other public attributes** (found while SPEC-111 was
  specified; it serves no invariant, since the rule is CLAUDE.md's docstring convention). Neither class's
  `Attributes:` names `max_retries`, `client` or `log_foundry_stop_signal`, and `SQSSink`'s omits
  `queue_url` and `SNSSink`'s `topic_arn`, though each `__init__` stores them as public attributes.
  SPEC-111 FR-004 added only the three FIFO attributes its item named. `docstring-lint.py` does not
  check that half of the convention. **Closed by** adding each to its class's `Attributes:`, worded
  as the entries already there are.

- ~~**A FIFO group waits behind a message that will never be resent**~~ → **closed by SPEC-113**; struck and moved under *Resolved*.

- **The nightly soak's own load can starve a call past invariant 3's bound, a little in a soak
  item and outright in a wiring item** (split from the timing item by SPEC-121, as SPEC-109 FR-002
  designed; invariant 3). `model-soak.yml` runs the soak at `-n 12` on a 4-CPU runner every
  night, so its own load can starve a call given no timeout past the 1.0 s bound. In a soak item a
  small overrun is the known shape `starved-instant-call` (SPEC-109): its row in
  `tests/soak_known.py` names this item and `explain_overrun` in `tests/soak_verdict.py` is its
  test. A call given no timeout may return at most `OVERRUN_LIMIT`, 0.5 s, past the bound, a call
  with a budget fails at any size, and the ceiling is 2 such items a night
  (`tests/soak_ceilings.py`). The three `test_the_soak_is_wired` items run `_interleaving` with no
  soak verdict and hold the bound strictly, so a night that fails a wiring item on load is red, and
  the pull request that files it names this item. The measurements behind the limit and the
  ceiling are in the timing item's *Resolved* entry; its gating half is a Known Constraint in §13.
  **Closed by** a soak that does not starve its own calls, measured over a week of nights.

- ~~**Two timing tests fail `test (py3.12)` on a loaded 4-CPU runner**~~ → **recorded by SPEC-121** in §13 (the gating model items' strict bound on a loaded runner), its soak half filed above as an item of its own; struck and moved under *Resolved*.

- ~~**The soak's ceiling check reads any run of 8 to 40 hex digits as the commit a ceiling was measured at, so a run id alone passes as one**~~ → **recorded by SPEC-121** in `docs/decisions/working-rules/the-soaks-ceiling-check-reads-any-hex-run-as-a-commit-and-its-reviewer-checks-that-it-is-one.md`; struck and moved under *Resolved*.

- ~~**Seventeen tests assert a falsy `flush()` over a drain nothing holds back, the race the fast-return test had**~~ → **recorded by SPEC-121** in `docs/decisions/working-rules/a-test-failure-seen-only-locally-or-only-when-forced-is-recorded-and-one-seen-on-ci-stays-open-until-fixed.md`; struck and moved under *Resolved*.

- ~~**Nothing ties a `FILED_NIGHTS` value to a §12 lead**~~ → **recorded by SPEC-121** in `docs/decisions/working-rules/a-filed-night-is-history-and-no-test-ties-its-value-to-a-section-12-lead.md`; struck and moved under *Resolved*.

- ~~**zizmor's `self-repository` finding is open on five workflows**~~ → **closed by SPEC-115**; struck and moved under *Resolved*.

- ~~**No run here has shown what GitHub reports for a night its job timeout kills**~~ → **recorded by SPEC-121** in `docs/decisions/working-rules/what-github-reports-for-a-night-its-job-timeout-kills-stays-unmeasured-until-a-night-ends-that-way.md`; struck and moved under *Resolved*.

- ~~**`AzureEventHubsSink` and `NATSSink` each close a client the caller passed in, against the README's *Ownership* sentence**~~ → **closed by SPEC-118**; struck and moved under *Resolved*.

- **The exit treats every shipped sink over an injected client as the caller's own, though only four
  of the sixteen call into that client at `close()`** (invariant 5; filed by SPEC-118 on
  2026-12-01, which left it Out of Scope). Since SPEC-112 the exit's closes of handed sinks treat a
  shipped sink over a client, producer or connection the caller injected as the caller's own
  (`_fork._holds_an_injected_client`, read by `_lifecycle._the_packages_own`), because its close
  called into the caller's object; `_the_packages_own`'s docstring gives that reason ("whose
  `close` or `flush` its own runs", `_lifecycle.py:5250-5251` at `a92095fc`). The set it flags is
  the sixteen sinks that set `_owns_client`, `_owns_producer` or `_owns_connection`
  (`tests/test_injected_client_roster.py`'s `EXPECTED_CLASSES`). Of those, exactly four call into
  an injected client at `close()`, as `tests/test_injected_ownership_roster.py`'s allowed table
  records and its recording doubles show: `KafkaSink` and `SentrySink` flush it, and `PostgresSink`
  and `SQLiteSink` commit on it. The other twelve make no call on it, and since SPEC-118 FR-001
  that includes `AzureEventHubsSink` and `NATSSink`, so for those twelve the reason does not hold.
  SPEC-118 kept the classification because changing it is a change to the exit in
  `_lifecycle.py`, which two other specs of the triage arc were changing at the same time, and it
  qualified `_fork._holds_an_injected_client`'s docstring to point here. Two rows of
  `tests/test_handed_sink_exit_close.py`, `injected-producer-written` and
  `injected-producer-collected`, now expect `{}`: the sink never closes the producer, and the exit,
  classing the sink as the caller's, closes no handed sink, so the caller's object stays open.
  **Closed by** a decision on which of the sixteen sinks `_holds_an_injected_client` flags the exit
  classes as the package's own, given that only four of them call into the caller's object at
  `close()`, the `_lifecycle.py` change and docstring that decision asks for, and the rows of
  `tests/test_handed_sink_exit_close.py` it moves, those two among them.

- **A caller's direct `close()` in a forked child of a guarded sink with no pid comparison**
  (invariant 12; filed by SPEC-118 on 2026-12-01, which left it Out of Scope; read from the code,
  not run). The library never closes an inherited sink in a child, so this is the call a caller
  makes directly. `ClickHouseSink`, the socket sinks through `SocketTransport`, the file sinks,
  `AzureEventHubsSink`, `KafkaSink`, `MongoDBSink`, `PostgresSink` and the Redis pair compare no
  pid in `close()`, so in a child the closed guard adopts the inherited state and runs the
  release as in the parent. Whether any of those releases ends a transport the parent still uses
  was not measured. `RabbitMQSink` had the same shape and, on Linux against a real broker, its
  child's close lost the parent's next publish or hung its next `emit` (SPEC-118 M4); SPEC-118
  changed that sink alone, as its item asked. `NATSSink` and `SQLiteSink` compare the pid first.
  **Closed by** measuring each against a real service, on Linux, under a real `os.fork`, and for
  any that harms the parent, a pid comparison before the guard as the three siblings have, held by
  a test under a real `os.fork`.

- ~~**`RabbitMQSink.close()` in a forked child closes the channel and the owned connection it inherited**~~ → **closed by SPEC-118**; struck and moved under *Resolved*.

- ~~**The integration harness probes RabbitMQ with a bare TCP connect, which a broker that has not begun serving answers**~~ → **recorded by SPEC-121** in `docs/process/operational-traps.md`; struck and moved under *Resolved*.

- ~~**`MODULE_FLOORS`' docstring says its numbers are what each module ships, and four are below that**~~ → **closed by SPEC-115**; struck and moved under *Resolved*.

- **Nine tests have each failed under a loaded run, at least three of them on CI, and seven are
  still unfixed**
  (no invariant is claimed, since no failure was examined; reported to SPEC-107's
  orchestrating session on 2026-11-27, the first by SPEC-107's plan reviewer and the second by
  the session that landed SPEC-106's Draft, and measured by neither SPEC-107's session nor the
  one that wrote this item). `tests/test_sinks_nats.py::test_a_transient_stall_at_the_stop_loses_no_batch` failed with
  its ledger reading 198 of 200 delivered, on SPEC-107's branch while it differed from its
  `main` base only in documents. `tests/test_sinks_nats_matrix.py::test_matrix_cell[injected-js-emit3-ack-starved]`
  failed with 2 where it expects 3, on a branch that changed only documents. Neither was
  reproduced when run alone. Two more were seen by SPEC-107's implementer in consecutive runs of
  the whole suite on that branch before its merge, with the machine's load average between 17
  and 34:
  `tests/test_reentrant_flush.py::test_a_child_forked_on_the_drain_thread_is_not_refused_for_the_threads_name`
  failed with "never forked", and
  `tests/test_lock_reentry.py::test_the_recording_run_sees_a_re_entry_only_where_one_is_made[clean]`
  failed because its child pytest run failed `test_the_fast_return_reports_an_abandoned_drain_as_failure`;
  each file passed alone, and a third run of the suite passed. None is in
  `tests/soak_known.py`, which holds close-record signatures and not these tests. These are
  observations, not findings: nothing here says whether any is a test that cannot hold under
  load or a defect in the library. **Closed by** reproducing any of them under a recorded load,
  and then by a change to the test or the library as that shows. ~~The item below gives a
  mechanism for the `test_reentrant_flush` sighting.~~ The item *A fork test that runs in the
  test worker that ran the OTel mapping tests…*, now under *Resolved*, gave a mechanism for the
  `test_reentrant_flush` sighting and records the margin its closure leaves. The
  `test_the_fast_return…` test behind the `test_lock_reentry` sighting was fixed on 2026-11-27
  (§13, *The gating model items hold invariant 3's 1.0 s bound…*). So two of the first four are
  answered.
  **Two more sightings, from SPEC-115's runs of the CI step's coverage command** (`poetry run
  pytest` with coverage flags, statements through the `sys.monitoring` core). The `NATSSink`
  stall test above failed again, with its ledger reading 198 of 200 delivered (`sink_lost=2`),
  once in the build's first coverage run at load averages about 102, 66 and 52, at `e2c5f731`;
  it passed in the plain run before it and in two more pairs of plain and coverage runs. And
  `tests/test_socket_ack_check.py::test_both_sinks_wait_at_the_end_check_by_default_and_when_told[true-logstash]`
  failed with `assert 3 == 4` on `unacked.calls`, once in SPEC-115's first diff review's run of
  the same command at load averages between 45 and 57; it passed in the plain run after it and in
  32 of 32 runs alone under coverage. That review noted that `_end_state` in
  `src/log_foundry/sinks/_socket.py` polls `_unacked` until a deadline of `_RESET_WAIT` (0.25 s),
  so the number of calls a run makes depends on how fast each poll returns; this records the
  sighting and claims no cause. So the two `NATSSink` tests and the socket ack test are what this
  item is still open for.
  **One more sighting, added by SPEC-118's session on 2026-12-01.**
  `tests/test_socket_close_corpus.py::test_frames_a_closed_peer_discarded_are_every_one_counted_on_one_line[rst-before-end-unread-ack-wait]`
  failed once in a full run for SPEC-114 and passed three isolated reruns. SPEC-118's session did
  not reproduce it at `a92095fc` on macOS: four full parallel suites, at one-minute load averages
  of 5.27, 88.81 and 23.59 when the first three started, the fourth running in the background
  while the corpus file ran 15 times under `-n 6` at load averages from 176.68 down to 91.59, and
  every run exited 0. The raw note is `spec-118-socket-corpus-flake.md` in the shared side-session
  notes folder. The sighting changes nothing in the socket transport, and the item is now open for
  this test as well.
  **And one more, reported to SPEC-118's session on 2026-12-01.**
  `tests/test_sink_ownership.py::test_a_runaway_container_trips_the_ceiling_and_refuses_everything`
  failed once on CI under Python 3.13, in run 46688760238 on Dependabot PR #446, which bumps only
  `zizmor-action`, with `AssertionError: the *parent's* stamp walk is bounded too` at
  `tests/test_sink_ownership.py:550`; the other 14185 tests passed. The orchestrating session
  reported it; SPEC-118's session neither reproduced nor examined it, and made no fix. The item is
  now open for this test as well.
  **A sighting from SPEC-118's pull request, recorded by SPEC-119** as an observation with its
  mechanism, not fixed here. `tests/test_invariants_model.py::test_the_sequential_driver_holds_the_state_table[seed3]`
  failed in CI run 46719938352, attempt 2, on SPEC-118's PR #451, py3.13, with "a cell through
  SWAPPING sampled only ['RUNNING']" and history
  `['span@UNCONFIGURED', 'fork@RUNNING', 'info@RUNNING', 'configure@RUNNING']`; measured on
  Python 3.13.1. The configure bracket's only sample is the worker thread's emit of the span's
  batch, which waits for the worker's 1.0 s flush interval, and the cell fails when that timer
  emit lands between the bracket opening and `_swaps_running.add(op)` in `_swap_sink`, a window
  of about 0.4 ms median. That needs the fork step to take about 1 s, a loaded runner, and a GIL
  hand-over. It is not caused by SPEC-116 or SPEC-117: forced (the configure start pinned
  990–1012 ms after the span, `sys.setswitchinterval(1e-5)`, `-n 16`), `7974ffa3` failed 36 of
  1,800 and `11508cdd` 46 of 1,800 (z = 1.1, not significant), every failure carrying CI's exact
  message; unforced, 0 of 1,500 on each tree, and all 24 seeds × 100 gave 0 of 2,400 on each; and
  `_swap_sink` up to the token's add differs between the two trees only in its docstring.
  **Closed by** a test change that keeps a timer emit from sampling inside a configure bracket
  before its token, or that excludes worker emits of batches queued before the step.
  **A ninth sighting, on CI, recorded by SPEC-121.** CI run 46746564511, `test (py3.12)` at
  `-n 4`, failed
  `tests/test_fork_heap_marking.py::test_a_tripped_childs_heap_write_replaces_a_dead_entry` once
  with "no object landed on the dead entry's id within 10,000 builds", an allocator-placement miss
  in the setup of the `dead_entry_and_lander` fixture (`tests/test_ownership_record.py`), which
  `pyproject.toml`'s `addopts` comment records without the run id. So nine tests have failed under
  load: the two `NATSSink` tests, the `test_reentrant_flush` and `test_lock_reentry` tests, both
  answered, the socket ack and close-corpus tests, the runaway-container test, the sequential
  driver's `seed3` cell and this one; at least three of them on CI, since three sightings do not
  say where they ran. **This item stays open** under *A test failure seen only locally or only when forced is recorded, and one seen on CI stays open until fixed* (`docs/decisions/working-rules/`,
  SPEC-121), the rule the triage recorded it under, since CI has shown three of its tests.

- ~~**A sink that never receives an event is closed in some orders of calls and left unclosed in others**~~ → **closed by SPEC-112**; struck and moved under *Resolved*.

- ~~**A `shutdown()` made before anything is logged is not terminal**~~ → **closed by SPEC-112**; struck and moved under *Resolved*.

- **`_retry.usable_timeout` lets a non-builtin number through, so a `Decimal` timeout is accepted
  and every emit then fails** (invariant 13; filed by SPEC-118 on 2026-12-01 from its second diff
  review's system frame, outside that spec's criteria, and not fixed). `usable_timeout` reads its
  value through `_exact_number`, which converts only an `int` or `float` and returns anything else
  unchanged, and a `Decimal` passes `0 < exact <= threading.TIMEOUT_MAX`, so the floor side keeps
  it (`usable_timeout(Decimal(5), 1.0)` returns `Decimal('5')`). The constructors then accept it,
  and the waits it reaches refuse it later: `NATSSink(publish_timeout=Decimal(5))` counts its
  `emit` as raised, `SinkDeliveryError` with `failed` at 1, and its `flush()` and `close()` raise
  `TypeError`; every `emit` of `KafkaSink(flush_timeout=Decimal(5))` fails; and
  `GooglePubSubSink(overflow_timeout=Decimal(5))` fails its `emit` and raises `TypeError` from
  `close()`. Identical at `a92095fc`, so SPEC-118's bound did not cause it. `usable_timeout`'s
  docstring, "A non-number is passed to the comparison unchanged and raises its own `TypeError`",
  and its `Raises: None.` are false for a `Decimal`. **Closed by** an `exact_seconds` type
  judgement before the floor at `usable_timeout`'s three callers (`kafka.py`, `nats.py`,
  `pubsub.py`), with the docstring corrected.

- **`tests/test_multi_engine_children.py::test_a_natssink_child_delivers_a_young_stalls_batch_whole[exit]`
  is flaky under load, and its ledger and its arrivals disagree** (invariant 2; reproduced by
  SPEC-118's system-frame diff reviewer on 2026-12-01, not investigated). In a Linux `python:3.12`
  container, 193 of 200 events reached the sink while the ledger read `delivered=200,
  sink_lost=0`, an uncounted shape. Looped 80 times under 8-way parallel load it failed 3 times at
  `46252042` and 3 times at `a92095fc`, so it predates SPEC-118. Run alone and serially in the
  same container by SPEC-118's execution-frame reviewer, it failed 19 times in 20 ("198 of 200")
  at `558af8b1`, at `main` `c4f5d6ab` and at `a92095fc` alike, while CI on ubuntu stays green; so
  it is not load alone, and the container is the reproduction. **Closed by** finding why the
  ledger's count and the sink's arrivals disagree, and fixing whichever is wrong.

- **A borrowed `RabbitMQSink`'s forked child can still lose an event, uncounted, before its first
  failed publish, and take the caller's connection with it** (invariants 2 and 12; filed by
  SPEC-118 on 2026-12-01 from its execution-frame review, not fixed; a ruling for Andrew). Andrew's
  ruling of 2026-12-01 keeps a borrowed child publishing on its inherited channel until its first
  failed publish. In that window, if the parent closes or resets the sink's channel while the
  child still holds its copy, the child's next publish succeeds in the child, and the broker,
  which no longer holds that channel number, answers `504 CHANNEL_ERROR - expected
  'channel.open'` and closes the caller's connection; the child's event is lost with nothing
  counted. Measured on Linux with pika 1.4.4 against a real broker, by the reviewer's fork
  scenario that closes the sink's channel in the parent and then publishes in the child. Pika's
  stream abort also calls `shutdown(SHUT_RDWR)` on the shared socket, so any stream termination in
  a child would take the parent's connection down too; that path was not triggered. **Closed by**
  a ruling on whether a borrowed child refuses from its first publish, not only after a failure,
  and the code and test that ruling asks for.

- **`shutdown()` in an owned `RabbitMQSink`'s forked child that reconnected never closes the
  child's own connection** (invariant 5; filed by SPEC-118 on 2026-12-01 from its
  execution-frame review, not fixed). After a failed publish the child reconnects with a
  connection of its own (`_conn_pid` is the child's), but the exit's closes treat the configured
  sink as one the child inherited (`inherited_sink=True`) and close nothing, so that connection is
  dropped when the child exits and the broker logs "client unexpectedly closed TCP connection".
  Nothing was lost. Reproduced by the reviewer's worker fork script, which configures an owned
  sink, forks, fails one publish in the child and shuts down. **Closed by** the exit's
  classification learning that a child opened this connection itself, which is a change to
  `_lifecycle.py`, outside SPEC-118.

- **A failed run's dropped event is invisible** (invariant 2; filed by SPEC-118 on 2026-12-01 from
  its execution-frame review, not fixed). With `[unencodable, rejected]` in one direct `emit`,
  `RabbitMQSink.emit` raises "delivered none of 2 event(s): rejected 1, unresolved 0, raised 0",
  `losses()` reads `dropped=0, failed=1`, and SPEC-069's encoding line is never written:
  `_engine.py` zeroes `dropped` when the run failed (about `:2009`), and registers the encoding
  line `SETTLED`, so `_committed(settled=False)` skips it (about `:2012`). Invariant 2 assigns a
  failed run's drops to its catcher, but the raise's terms carry no dropped term for it to count.
  Only a direct `emit` with a hand-built batch reaches it, since assembly coerces every value.
  Other sinks differ: `RedisListSink` counts both events in `failed`, and `SQSSink` with a
  `SenderFault` counts `dropped=1, failed=1`. Real at `a92095fc` and at `main` `c4f5d6ab`,
  reproduced by the reviewer's drop scripts for `RabbitMQSink`, `RedisListSink` and `SQSSink`.
  **Closed by** a dropped term on a failed run's raise, or a recorded decision that it stays.

- ~~**`tests/test_sanitize.py::test_the_finite_path_is_not_measurably_more_expensive` failed once under load and was not investigated**~~ → **recorded by SPEC-121** in `docs/decisions/working-rules/a-test-failure-seen-only-locally-or-only-when-forced-is-recorded-and-one-seen-on-ci-stays-open-until-fixed.md`; struck and moved under *Resolved*.

- ~~**A sink configured and logged to from an `atexit` handler that runs after the library's exit drain is never closed**~~ → **recorded by SPEC-121** in §13 (a sink configured and written from a late `atexit` handler); struck and moved under *Resolved*.

- ~~**`tests/test_http_rounds.py`'s `_unadjudicated_writers` recognises a count of `dropped_unadjudicated` only when the counter's name is a positional argument**~~ → **closed by SPEC-115**; struck and moved under *Resolved*.

- ~~**`tests/test_numeric_door_roster.py` puts a source line number in its parametrised test ids**~~ → **recorded by SPEC-121** in `docs/decisions/working-rules/a-roster-tests-id-may-carry-a-source-line-number-and-a-name-diff-reads-its-renames-by-hand.md`; struck and moved under *Resolved*.

- **A member a caller's wrapper closed itself is not marked released, so handing it back is
  accepted** (SPEC-112 FR-001's stated gap; invariants 2 and 13; recorded and not fixed).
  `configure(sink=…)` refuses a sink the ownership record marks released, and the record marks
  only closes the library performed through `release()`. A caller's wrapper whose `close()` calls
  `member.close()` directly closes the member outside the record, so `configure(sink=member)`
  afterwards is accepted, and a member that released its transport then refuses every later event,
  each counted and announced (invariant 2), as the item *A sink the library has released loses
  every later event…*, under *Resolved*, did. A member added to a wrapper after `configure()`
  walked it is the same unless `_repin`'s capture recorded it; a sink the caller closed directly is
  outside the record by design (`releasable`'s docstring, §13). **Closed by** the library learning
  of a close it did not perform — for example `release()` marking, when it closes a caller's
  wrapper, every member it finds closed after — or by moving the gap to §13 as a constraint with
  invariant 13's recorded exception, with Andrew's answer on which.
- **A forked child accepts a sink its parent closed, and every event it then refuses is counted
  and announced** (SPEC-112 FR-001's stated gap; invariants 2 and 12; recorded and not fixed). A
  child judges only closes it performed: an inherited entry names the parent's pid or `_FOREIGN`,
  and `_clear_after_fork` empties the inherited in-flight half, so `_released_at` reads nothing
  released and `configure(sink=X)` for an X the parent closed before the fork is accepted.
  `tests/test_released_sink_refused.py` pins the acceptance, and that the child never closes X
  (`releasable` refuses). A shipped X that released its transport then refuses every event the
  child writes to it. **Closed by** a child reading an inherited entry's `closed` mark as released
  when the parent's close finished before the fork, with a test of both halves, or by recording it
  in §13 beside invariant 12's inherited-sink rule.
- **A sink change published with no frame and interrupted before it bound its operation stays
  published** (SPEC-112 FR-004's residual; invariant 3; read from the code, not reproduced).
  With an audit hook refusing `sys._getframe`, `config._change_sink` publishes its operation with
  no frame. `end_command_swap` finds an operation the change never bound — an interrupt between
  publication and the binding of `command` — only by the frame, so with no frame it finds neither,
  and the operation stays in `_swaps_running` with `decided` never set: each later `shutdown()`
  waits out its closer grace on it. It needs a hook refusing the read and an interrupt in a window
  of a few bytecodes (`end_command_swap`'s docstring). **Closed by** the change binding its
  operation before any statement an interrupt can split from the publication, or by
  `end_command_swap` finding the thread's own published operation by thread rather than frame,
  held by an interrupt-corpus row run under the refusing hook; or by recording it in §13.
- **A `KeyboardInterrupt` from an audit hook on the change's second frame read drops a stop
  deferred to that change** (SPEC-112 FR-004; invariant 5; measured by SPEC-112's build, not
  fixed). `caller_frame` absorbs only `Exception`, so a hook raising `KeyboardInterrupt` on the
  `sys._getframe` read in `_change_sink`'s `finally` makes `configure()` raise it. Measured: the
  token and `config._sink_lock`'s slot end clean, but the change stays registered as the taker
  with one deferred deadline, which `_live_taker` drops once the change's frame is gone, so the
  `shutdown()` deferred to that change never runs; a later explicit `shutdown()` works. **Closed
  by** the second read moving ahead of the `finally`'s end section, or the end section running
  the deferred stops when the read raises, with a corpus row for it; or by recording it in §13 as
  a case of interrupting the library from an audit hook.
- **SPEC-098's paths for a sink re-installed while its own close is in flight are no longer
  reachable through `configure()`** (SPEC-112 FR-001; invariant 5; found by SPEC-112's measured
  set). SPEC-098 pinned what a sink's stop signal does when `configure(sink=S)` installs S again
  while a stop is closing it, a swap's detached close of it is parked, or a build runs inside that
  close. Since SPEC-112 that hand-back is refused, so nine items of
  `tests/test_reentrant_stop_signal.py` (`test_a_late_hand_after_a_fresh_worker_leaves_the_sink_its_own_set_event`,
  `test_a_worker_built_in_a_stops_tail_delivers_on_the_set_event_until_a_configure`,
  `test_a_build_inside_a_stops_second_pass_close_keeps_that_close_short`,
  `test_an_orphan_log_after_the_last_take_finds_the_sinks_own_set_event`, both ids of
  `test_a_retarget_onto_a_sink_a_shutdown_is_closing_leaves_that_close_the_shutdowns_signal`,
  `test_a_retarget_onto_a_sink_a_shutdown_is_closing_hands_it_nothing_again`,
  `test_a_retarget_with_no_stop_running_hands_at_once_during_a_close` and
  `test_a_retarget_inside_a_stops_second_pass_close_keeps_that_close_short`) now assert the
  refusal, and what they pinned after the hand-back runs in none of them. The code those paths
  exercise remains, and a sink can still be re-armed while its close is in flight by routes other
  than `configure()` — a stop-signal setter's write to a sink it released (`rearm_if_released`) —
  which no test drives into those paths. **Closed by** a test that reaches each path through a
  route still open, or by removing the handling a route can no longer reach, with the roster that
  names it.
- **A caller closing its own never-handed wrapper during the exit can race the exit's close of a
  member it shares with a handed sink** (SPEC-112 FR-002; invariant 5; found by SPEC-112's third
  diff-review round and narrowed by its fourth). The exit closes a handed, never-written sink of
  the package's own through its shipped forward. A shipped wrapper the caller built and never
  handed to `configure()`, closed by the caller's own code while the exit runs, forwards to the
  same member, and a close of a sink the record never held leaves no trace the exit can read: a
  `_Close` holds no sink (SPEC-079), so the exit sees only a member whose close has already
  started. Measured on SPEC-112's build: three of three runs closed the shared member once,
  because the process ended before the caller's forward reached it; the window is not closed.
  Recorded as an exception under invariant 5. **Closed by** `release()` recording a closed entry
  for every sink it closes that the record does not hold, and a wrapper marking its whole forward
  set as closing when its close begins, with a test that parks the caller's forward inside the
  exit.
- **On a borrowed connection the caller left inside its own transaction, a failed batch's
  rollback discards the caller's rows too** (no invariant: the rows are the caller's, not events
  the library accepted; no spec; found by SPEC-113's second diff review, present on
  `b52cd38e`). The sink's rollback ends the whole transaction, not the batch. `SQLiteSink` on
  a legacy or `isolation_level=None` connection writes through `with conn`, whose rollback
  discards everything since the caller's `BEGIN`. `PostgresSink` does the same on both
  connection kinds: measured against PostgreSQL 17 at SPEC-113's build, a caller's row inserted
  after its own `BEGIN` on an autocommit connection, and inside the implicit transaction of a
  non-autocommit one, is gone after a batch whose `CHECK` refuses a row, and the connection is
  left `IDLE`. On the autocommit connection psycopg's `transaction()` opens a savepoint, but the
  sink's `_rollback()` after the block then rolls back the caller's transaction. A Python 3.12
  `autocommit=True` `sqlite3` connection is not affected: since SPEC-113 its batch runs in
  `SAVEPOINT log_foundry` and only the savepoint is rolled back. **Closed by** a savepoint around
  the batch whenever the connection is already inside a transaction the sink did not open, on
  both sinks, with the rollback reaching only that savepoint, and a test per mode that asserts
  the caller's own row and open transaction survive a failed batch.

- **A killed borrowed `PostgresSink` connection writes one `absorbed ... PostgresSink.rollback`
  line per round, unthrottled** (invariant 11; no spec; found by SPEC-113's second diff review,
  present on `b52cd38e`). A borrowed connection is never reopened, so once its backend is gone
  every round's statement raises and every round's `_rollback()` raises too: one batch through the
  worker, at three rounds per attempt and four attempts, wrote twelve identical lines, on an
  autocommit connection and a non-autocommit one alike. The batch's own `lost` line already says
  what was lost; the repeated rollback line says nothing new after the first. **Closed by** one
  rollback line per outage, as `_reconnect_if_broken` already writes one reconnect line per
  outage (`_reconnect_announced`), with a test that counts the lines for a batch on a killed
  borrowed connection.

- **The comment above `_CI_CALLER_JOB` says `release.yml` has a comment between the job key and
  its `uses:`, and it does not** (no invariant: a comment in a test; found by SPEC-115's build,
  2026-11-30; filed unfixed under that spec's scope fence). In `tests/test_python_version_roster.py`
  the comment above `_CI_CALLER_JOB` says comment lines between the job key and its `uses:` are
  skipped, and that "`release.yml` has one today". It has none: `release.yml`'s one comment there,
  `# Gate: reuse the existing CI so a publish can never run on a red build.`, sits above the `test:`
  key, not between it and `uses:`, at `b52cd38e` and at `04e1555a`, and the corpus's `release.yml`
  text in the same file places it the same way. So the sentence is false, and the pattern's branch
  that skips such comment lines, `(?:[ \t]*#[^\n]*\n)*`, is not exercised by the live file, nor by
  any corpus text in that file. **Closed by** correcting the sentence, and by deciding whether that
  branch needs a corpus case with a comment between the key and its `uses:`.

- **`tests/test_engine_sinks_roster.py`'s `_stores` misses a count spelt with keywords, an
  `async def` method, an annotated store and a tuple target** (invariant 2, which
  `docs/invariants.md` names this roster as guarding; found by SPEC-115's second diff review,
  2026-11-30; filed unfixed under that spec's scope fence). `_stores` names every place in an
  engine sink, outside the construction and setter functions in `WRITERS`, that stores one of the
  `COUNTERS` or registers a count against `failed`. It walks only the `ast.FunctionDef` nodes
  directly in the class body, so an `async def` is not read; it sees a store only through an
  `Assign` or `AugAssign` whose target is the attribute itself, so an annotated store (`AnnAssign`)
  and an attribute inside a tuple target are not read; and it reads the counter's name in a
  `count` call only as `node.args[1]`, so a keyword is not read. It is called per class, so a
  module-level function that stores a counter on a sink is not read either. Checked at
  `4e417e53` with a probe class run through `_stores`: of `context.count(self, name="failed",
  n=1)`, `context.count(self, "failed", 1)`, an `async def` doing `self.dropped_events += 1`,
  `self.dropped_events: int = 0` and `self.failed, x = 1, 2`, only the positional count was
  reported. This is the shape SPEC-115 closed for `_unadjudicated_writers`. **Closed by** the
  predicate reading the counter's name by keyword, `async def` methods, annotated stores, tuple
  targets and module-level functions, each with a planted case that fails against today's walk,
  as SPEC-115 FR-006 did.

- **`tests/test_ownership_record.py::test_a_fresh_sink_on_a_dead_entrys_id_is_recorded_and_closed_by_its_owner`
  survives every library mutant planted against it so far** (invariant 5, which
  `docs/invariants.md` names this file as guarding: a sink on a reused `id` is closed once by its
  owner; found by the review of SPEC-115's second fix round, 2026-11-30; the test predates SPEC-115
  and was not changed by it, beyond the warm-up its fixture gained). That review planted five
  mutants in `src/log_foundry/_lifecycle.py`: `_entry_for` without its `entry.referent() is not
  sink` check; the fork heap writer reading the raw `_state._owned.get(id(inherited))`;
  `_settle_close`'s read made raw; `stamp`'s `_entry_for` read made raw; and that one again with
  `_repin`'s dead-entry prune removed. Each reddened other tests in the file and left this one
  green. The first was re-run on Python 3.12 under coverage at `4e417e53` and agreed: five tests
  failed on their assertions, this one passed. The review suspected that the unconditional record
  write at about `_lifecycle.py:2778-2780` satisfies the test's assertions whatever the mutated
  reads return; that is a suspicion, not a measurement. This is an observation, not a finding:
  nothing here says the test guards nothing. **Closed by** a mutant that this test alone kills, or
  by recording what it guards that the file's other tests do not.
- **A late put inside the bound, made after an expired join's line, is announced by nothing if
  the process exits first** (SPEC-117, Out of Scope; invariant 2). FR-002 writes the after-shutdown
  line only for a put past the final drain's bound. When `shutdown()`'s join expires while the drain
  is wedged before it fixed that bound, the expiry line's "still queued" clause counts what is
  queued then; a late put that lands after that line and before the wedged drain fixes its bound is
  inside the bound, writes no line, and is counted only by the ledger's `stranded` if the process
  exits before the drain returns. Read from the code, not reproduced. **Closed by** an expiry that
  fixes the bound itself, or a line written for such a put at exit.
- **The terminal and expiry lines' queued figures recount a late put the after-shutdown line
  already announced** (SPEC-117, Out of Scope; invariant 2). The terminal-failure line's
  "N queued item(s) undelivered" and the expiry line's "N submission(s) still queued" count every
  entry in the queue. A drain that dies inside `_final_drain`, after fixing its bound, has already
  set `past_bound` there, so late puts past it wrote their own line and are in the terminal figure
  too; an expiry's figure likewise counts late puts past an already fixed bound. SPEC-117 FR-002
  narrows the overlap, which before it covered every late put, and does not remove it. **Closed by**
  each figure leaving out the entries past the bound, or the late line leaving out what a later
  figure will count.
- **A wrapper configured after a `shutdown()` over an unbuilt factory wrapper leaves its rebuilt
  sink with a set event** (SPEC-117, Out of Scope; invariant 3). A
  `configure(sink=MultiSink(get_config().sink))` after a `shutdown()` wraps a factory wrapper
  configured before that stop which has not built yet. The factory wrapper's install record is from
  before the stop, so its first build keeps the set event, although a configure after the stop
  installed the graph that holds it. Read from the code, not reproduced. **Closed by** the install
  record moving with any configure that installs a graph holding the wrapper.
- **`configure(sink_factory=f)` with the factory already configured clears nothing** (SPEC-117, Out
  of Scope; invariant 3). `configure()` treats the same factory as no change, so it builds no
  wrapper, records no install, and a sink that factory built and a `shutdown()` set keeps the set
  event, where `configure(sink=S)` with the same `S` clears it. Read from the code, not reproduced.
  **Closed by** a re-configured identical factory counting as an install, or by recording on the
  wrapper already installed.
- **A finalizer that logs while its thread holds the worker queue's mutex can deadlock a
  `shutdown()`** (SPEC-117 FR-001's new nesting; invariant 3; read from the code, not reproduced).
  The claim that wins a stop now queues the sentinel inside `Worker._lock`, and on the `shutdown()`
  route under `_state._lock` too, so the queue's mutex is taken under both nestings, `_state._lock`
  then the mutex and `Worker._lock` then the mutex. Thread B can hold either lock and wait on the
  queue's mutex while thread A holds that mutex and a finalizer run there by an allocation logs
  outside a span, reaching `_lifecycle._note_orphan_emit`, which takes `_state._lock` on a sink not
  yet armed, or a stop that takes `Worker._lock`.
  `in_section()` holds a lifecycle call made there, not an orphan log. It belongs to the §13
  interrupt family, which a later spec records; SPEC-117's census covers the code that holds the
  mutex and does not enumerate what a finalizer or signal handler could run there. **Closed by**
  an orphan log made inside the queue's section being held as a lifecycle call is, or the claim's
  put moving outside both locks by some other means of keeping a losing claim from returning before
  it lands.

- **A shipped engine sink built by `sink_factory=` or placed under `MultiSink` keeps the 1.x exit,
  where the same sink configured bare retries to the deadline** (SPEC-120, Andrew's ruling of
  2026-12-01, "Keep the split", which asked for this gap to be filed for a later spec; invariants 2
  and 6). `_FactorySink` and `MultiSink` offer no `deliver`, so the worker reaches both through the
  1.x `emit` loop, which ruling Q17 leaves untouched: their exit batches make the budget's rounds
  with zero waits, and a destination that refuses at once loses the exit backlog in milliseconds,
  the item SPEC-120 closed for the bare sink. The README's simplest advice under gunicorn, uWSGI
  and Celery is `sink_factory=`, so every deployment that follows it keeps the 1.x exit; one that
  configures the sink bare from gunicorn's `post_fork` hook gets the retry. Invariant 6 records the
  difference. **Closed by** a later spec giving the two shapes the bare sink's exit, or a decision
  recording the split as final.
- **A child forked from inside a round on the drain thread retries, idly, until the parent's
  deadline, and a destination that recovers takes the batch from both processes** (SPEC-120 FR-004,
  an accepted trade; invariants 2, 3 and 12). A caller's opener, hook or callback that forks inside
  a round of an exit run to the deadline leaves the child a copy of the drain thread that returns
  into the engine run. That copy holds the parent's `ToDeadline`, whose `wake` is the pre-fork event
  nothing in the child sets, and a retired child keeps the parent's `_exit_deadline`
  (`Worker._reinit_after_fork`). So the child goes on retrying, idle, until the room against the
  parent's deadline is spent, and then ends declined; a sink that refuses in a forked child with its
  final refusal ends it at the next round instead. Measured in the system-frame diff review
  (`fork_in_round.py`, a fork inside an `HTTPSink` round of the exit run): against a dead
  destination the child retried until the parent's deadline (its last call at 2.67 s, reaped at 2.9
  s against `timeout=3`), ended declined, and wrote the loss lines a second time on the shared
  stderr; against a destination recovering at 1.0 s the child delivered the parent's batch too, so
  its 50 events landed twice. Before SPEC-120 the same copy finished the budget's zero-wait rounds
  at once, so the window in which both processes could deliver the batch was about 0 s; the trade
  widens it to the whole timeout. Accepted rather than guarded: the wait is bounded by the parent
  caller's deadline and idle, and only caller code forking inside a library round reaches it. The
  guard rejected: a pid recorded by `claim_stop` and checked by `Worker._exit_room`, which adds
  state to the claim for a shape no shipped sink produces. **Closed by** that guard, if a shipped
  sink or a caller's report produces the shape, or by moving it to §13 as a stated constraint.
- **An interrupt in `_close_owed`'s take section after its takes loses every sink it took**
  (found while planning SPEC-119, by reading; not measured; invariant 5). The section takes each
  sink through `_CloseRegistry.take`, which removes it from the owed record and records its close
  in flight, but the set the call's `finally` puts back, `undischarged`, is built only after the
  `with _state._lock:` block ends. A `KeyboardInterrupt` that lands after the takes and before
  that line, in the second read of the marks, the marking loop, the keep's construction or
  `bystanders()`, therefore leaves each taken sink out of the owed record, with its entry in
  flight and no closer. `Runtime.held` then answers true for the sink for good, so no later take
  closes it, and every later bystander waits out the whole grace on an event nobody sets.
  SPEC-119 added a handler around its own settle block only and left the rest of the window as it
  found it. **Closed by** the section putting back every taken entry on an interrupt from its
  first take to its end, as the swap's stale take does in its `try`.

### Resolved

- ~~**Whether the predicate roster still earns its weight**~~ (SPEC-040 FR-005 AC-1).
  `tests/test_worker_predicate_roster.py` polices what is now **three** methods, and roughly half
  of it is the seam lint guarding the prose in its own data table rather than the rule. The case
  for retiring it got *weaker* during SPEC-040: widening its scope immediately filed two sites
  that had gone unfiled for two specs. It got weaker again in SPEC-054, which is what narrows this
  item rather than closing it: the merge would have dropped `_worker_health`'s only retirement
  guard out of the roster silently — `"retired"` is not a substring of `"retirements"`, and a
  keyword argument is not a position the walker files — leaving the re-derived floor to bless the
  shrink. So it caught, in one refactor, exactly the class of defect it exists for. What is still
  open is the *cost*, not the value. **Closed by** evidence a year of maintenance provides —
  whether any further defect is caught by it, or by nothing.
  → **recorded by SPEC-121** (2026-12-01) in
  `docs/decisions/pipeline/a-worker-guard-asks-one-of-three-questions-and-the-set-is-enforced-rather-than-remembered.md`.
  The roster is kept on SPEC-054's catch, and its cost is no longer an open question. It serves no
  invariant.
- ~~**`worker.py` and `_lifecycle.py` are unsplit and unscheduled**~~ (SPEC-040 FR-005 AC-2).
  They are the two largest modules in `src/log_foundry/`, and both still grow with the specs
  that settle lifecycle questions. This entry deliberately carries no line counts:
  `wc -l src/log_foundry/worker.py src/log_foundry/_lifecycle.py` is the answer. The pair this
  entry used to carry were written by `dcb07c3` and were already one line stale in the commit
  that carried them; `a58dfff`, the very next commit, moved one of the two outright, and by
  `3c973b9` both were wrong. `Worker` owns the drain thread, the queue, the retry, the counters, the
  swap and the shutdown; the questions *inside* it are one object's own state, which is why
  SPEC-035 FR-002 drew the roster's module boundary where it did. Neither is a defect; both are
  recorded so the next reader knows the split was considered. **Closed by** a spec that does it,
  or by a decision that the shape is right.
  → **recorded by SPEC-121** (2026-12-01) in
  `docs/decisions/pipeline/worker-py-and-lifecycle-py-stay-unsplit-until-a-spec-needs-the-split.md`.
  The split waits for a spec that needs it, and no line count is written down. It serves no
  invariant.
- ~~**A forked child's `NATSSink` refuses rather than reconnects**~~ (SPEC-061 FR-001; invariant 12).
  The sink runs its loop on a thread the child does not inherit, and it acquired no connection of
  its own, so in a child `emit` and `flush` raise `SinkDeliveryError` and `close()` returns without
  touching the inherited client, loop or thread. A `reacquire_after_fork` hook would connect during
  the fork handler, where a connect blocks for up to the driver's whole reconnect budget on the
  child's first instruction. **Closed by** a hook that connects lazily on the child's first call,
  under a bound of its own, and a decision on what the child does while that connect is pending.
  → **recorded by SPEC-121** (2026-12-01) in §13, as the entry on a forked child's `NATSSink`, with
  its remedy: a child that needs NATS builds its own sink with `sink_factory=`. Invariant 12's
  existing exception for it now points at that entry.
- ~~**A forked child's `SQLiteSink` refuses rather than reopens**~~ (invariant 12; no spec — a defect
  fix). A SQLite connection cannot cross a fork, so the child refuses every `emit` with
  `SinkDeliveryError` before taking any lock, `close()` returns having touched nothing, and the
  inherited connection is stranded at the fork, never freed (§13). Unlike `NATSSink`'s `REJECTED`
  verdict, the refusal reaches the worker as a raised `SinkDeliveryError` from an emit-only sink,
  which it retries like any other failure before abandoning the batch, so a busy child's `flush()`
  is slow — the same retry a closed emit-only sink's refusal gets. Reopening the database in the
  child is what SQLite asks for and what Linux allows, and it was built and measured rather than
  assumed: on macOS a fresh connection in the child faulted in `os_log` too, once the parent had
  used SQLite, in anything from none to every child of a run depending on timing, because the
  hazard is Apple's `libsqlite3` logging after a fork rather than the connection. Refusing is the
  one answer that holds on both platforms. A child that wants a database of its own builds a sink
  of its own with `configure(sink_factory=...)` — on Linux; on macOS that sink's fresh connection
  carries the same `os_log` hazard, which no sink can remove. **Closed by** a way to tell, before the first
  statement, that the `libsqlite3` in use does not log through `os_log`, and a decision that a
  child on such a build reopens.
  → **recorded by SPEC-121** (2026-12-01) in §13, as a paragraph of the entry on a forked child's
  `SIGSEGV` on macOS: a child's `SQLiteSink` refuses; on Linux a child builds its own with
  `sink_factory=`, and on macOS a child uses no SQLite, since a fresh connection there faulted too,
  as measured above. Invariant 12's existing exception for it now points at that entry.
- ~~**A driver reader that dies while the status stays CONNECTED is invisible to the probe**~~
  (SPEC-061 FR-002, the residual; invariant 7). The driver still cancels PONG futures of its own
  (`drain()`, `Subscription._drain`, and after a reconnect), and a reader task that ends while
  `is_connected` stays true makes `flush()` return without a round trip. The sink's answer rule
  cannot see that from the public API, and nothing it may call can. A `client.close()` cancelled
  at the close deadline (FR-004 step 2) leaves the same shape from the other side: the driver's
  transport may still be open, so the socket can outlive `close()` until the process exits.
  **Closed by** the driver exposing whether its reader is alive, or a last-heard-from timestamp,
  as public API.
  → **recorded by SPEC-121** (2026-12-01) in §13, as the entry on a `NATSSink` that cannot see its
  driver's dead reader. Nothing a caller does avoids it until nats-py exposes its reader's liveness
  as public API. Invariant 7 records the exception: `flush()` can return truthy over a failing
  destination with no round trip.
- ~~**A `NATSSink` whose driver has spent its reconnect budget is closed for good**~~ (SPEC-061, Out of
  Scope; invariant 7). Once `max_reconnect_attempts` is exhausted the driver closes the client and
  the sink refuses every call, reported rather than silent, until the process restarts. **Closed
  by** a sink that rebuilds its client after the budget is spent, under a bound, which is its own
  spec because a rebuild during an outage is a reconnect loop of the sink's own.
  → **recorded by SPEC-121** (2026-12-01) in §13, as the entry on a `NATSSink` whose driver has
  spent its reconnect budget, with its remedy: size `max_reconnect_attempts` to the longest outage
  the process must ride out. No invariant exception is owed: the refusal is counted and announced.
- ~~**A `RotatingFileSink` whose rotation keeps failing retries it once per event**~~ (SPEC-048
  FR-006). The absorbed failure re-seeds `_size` from a file already over `max_bytes`, so the size
  trigger stays true and every later event attempts a close, a rename, a reopen and a `getsize` on
  the drain thread — measured 598 attempts over 600 events. Nothing is lost or duplicated, and the
  *diagnostic* is damped to one line per outage on `PostgresSink._reconnect_if_broken`'s rule, so
  what remains is I/O rather than noise. The time trigger is already damped by its re-arm.
  **Closed by** deferring the next attempt until the file has grown by another `max_bytes`, which
  trades a rotation the caller asked for against the retry cost.
  → **recorded by SPEC-121** (2026-12-01) in
  `docs/decisions/sink-delivery/a-failing-rotation-is-retried-once-per-event-trading-io-for-the-rotation-the-caller-asked-for.md`.
  The rotation is retried once per event by decision, and the closer above is that decision's
  rejected alternative. No invariant exception is owed: nothing is lost or duplicated.
- ~~**`MongoDBSink` bounds `pymongo`'s socket wait at 30 s; the server-selection wait stays the
  driver's**~~ (SPEC-049 FR-005). `pymongo`'s `socketTimeoutMS` default is `None` — a read that
  never returns holds the drain thread for good; SPEC-049's authoring measured `emit` at 60.66 s
  for two attempts against a peer that accepts TCP and never replies, 3.12 s with a bound. The
  library forwards `socketTimeoutMS=30000` (`DEFAULT_SOCKET_TIMEOUT`) only when neither
  `socket_timeout=` nor the URI's query names one — the default never overrides a value the caller
  wrote, an explicit keyword does (pika's precedence, not psycopg's, because the URI lets the two be
  told apart). `serverSelectionTimeoutMS` (driver default 30 s, finite) is exposed as
  `server_selection_timeout` and not overridden. **Closed by** a deployment measurement showing 30 s
  is the wrong side of the line, which supersedes the number in place.
  → **recorded by SPEC-121** (2026-12-01) in
  `docs/decisions/sink-lifecycle/a-driver-wait-with-no-bound-gets-a-library-default-and-a-finite-driver-default-is-exposed-not-overridden.md`,
  with SPEC-049 FR-005's rule; the closer above is the decision's trigger for revisiting the 30 s
  default. No invariant exception is owed.
- ~~**`RabbitMQSink` bounds `pika`'s blocked-connection wait at 30 s; `socket_timeout` and
  `stack_timeout` stay the driver's**~~ (SPEC-049 FR-005). `pika`'s `blocked_connection_timeout`
  default is `None`: a broker under a memory or disk alarm sends `Connection.Blocked` and every
  publish then waits indefinitely on the drain thread. `DEFAULT_BLOCKED_CONNECTION_TIMEOUT` is set
  on the parameters `_connect` builds — the URL and the no-URL constructor alike, and on every
  reconnect — only when the URL's query named no `blocked_connection_timeout`; an explicit keyword
  overrides the URL. **Recorded from the driver's documented default and not executed by
  SPEC-049:** neither the blocking behaviour nor pika's parsing of `?blocked_connection_timeout=`
  from the URL query into the attribute was measured against a broker here — both were re-read from
  the installed package (pika 1.4.4), and the unit tests encode that premise through a stand-in.
  `socket_timeout` (10 s) and `stack_timeout` (15 s) are finite and exposed on the same terms.
  **Closed by** an integration run against a broker under a memory alarm, which supersedes this
  entry in place rather than leaving it read as settled.
  → **recorded by SPEC-121** (2026-12-01) in
  `docs/decisions/sink-lifecycle/a-driver-wait-with-no-bound-gets-a-library-default-and-a-finite-driver-default-is-exposed-not-overridden.md`,
  with SPEC-049 FR-005's rule, recorded from pika 1.4.4's documented default and not run against a
  broker; the closer above is the decision's trigger for revisiting it. No invariant exception is
  owed.
- ~~**`ClickHouseSink` exposes `clickhouse-connect`'s 300 s `send_receive_timeout` rather than
  overriding it**~~ (SPEC-049 FR-005). The driver's default is finite, so FR-001's rule leaves it with
  the driver — SPEC-049's authoring measured one call at 300.01 s against a non-replying peer versus
  3.00 s with an explicit bound, and `_insert` makes `max_retries + 1` such attempts per chunk on the
  drain thread. `send_receive_timeout=` is forwarded to `get_client` only when given. **Closed by** a
  library default, if a deployment shows 300 s per attempt is the wrong side of the line — the
  decision `psycopg`'s `connect_timeout` took in SPEC-041.
  → **recorded by SPEC-121** (2026-12-01) in
  `docs/decisions/sink-lifecycle/a-driver-wait-with-no-bound-gets-a-library-default-and-a-finite-driver-default-is-exposed-not-overridden.md`,
  with SPEC-049 FR-005's rule; the closer above is the decision's trigger for giving the timeout a
  library default. No invariant exception is owed.
- ~~**A `flush()` made inside the event ledger's registration lock waits on a drain that waits on
  that lock, when the sink logs through the library**~~ (SPEC-089's execution-frame review;
  invariant 3). A thread's first credit registers its ledger cell under the registration lock
  (`_ledger._register`), and the drain thread's first credit comes from inside `sink.emit` when
  the sink logs through the library. A `flush()` made while the calling thread holds that lock, as
  a collector callback or a `__del__` run by the section's own allocations does, waits on the
  drain to answer its marker while the drain waits on the lock. SPEC-089 made the drain's reading
  when it answers a counted marker only *try* the lock, which closed the shape where that reading
  was the waiter, but not this one, where the drain is still inside `emit`. The repro: a sink
  whose `emit` calls a traced function, and a thread that takes `_ledger._registry.lock`, logs one
  span and calls `flush()`. Measured at `96cd0480` and at `251a9321` (SPEC-089's In Progress
  commit, before any of its code): `flush(2)` returns `timed-out` after 2.00 s, and `flush(None)`
  does not return, with the drain thread's stack in `_ledger._register` under `Worker._emit`. It
  predates SPEC-089. **Closed by** the drain's first credit not waiting on the lock, either by
  taking it without blocking, with what a credit does when the lock is held decided by the spec
  that closes this, or by a cell registered for the drain thread when its drain starts, before it
  can reach a sink.
  → **recorded by SPEC-121** (2026-12-01) in §13, as the entry on a `flush()` made while its thread
  holds the ledger's registration lock, with its remedy: never call `flush()` from `__del__` or a
  garbage-collector callback, and where one must, give it a timeout. No invariant exception is owed:
  `flush(2)` returns timed out at its bound, `flush(None)` has no bound by contract, and an expired
  `shutdown()` after it is already invariant 5's exception.
- ~~**A `BaseException` raised while a span closes leaves that span current in the caller's
  context**~~ (found while authoring SPEC-088, 2026-11-15; invariant 9; no spec yet). `_end` pops
  the span and the baggage scope after a guard that catches `Exception` only
  (`decorator.py:683-692`), so an interrupt in `_close_span` skips both. Measured at `ae0b7674` by forcing a
  `KeyboardInterrupt` from `end_event`, with the caller catching it and carrying on in the same
  context: the function's span was still current, a later traced call recorded it as its parent,
  a later level call was appended to its buffer, and a `flush()` delivered that buffer with no
  `span.end`. ~~The open half~~ — struck the same day: as first filed, this item also said an
  interrupt while a span *opens* leaves a baggage scope pushed, from reading `_begin`. A spec
  review measured it false: after an interrupted open the baggage variable held the same object
  and the span stack was empty. Unlikely to matter where an interrupt ends the process. SPEC-088
  counts the interrupted close's buffer as lost and marks the span closed and abandoned, so a later
  level call there goes to the orphan path on the span's own trace and span ids, but the span stays
  current. **Closed by** popping the span and
  the scope whatever the guard lets through, in a spec of its own; that this closes it is
  unmeasured.
  → **recorded by SPEC-121** (2026-12-01) in §13, as the entry on a span whose close is interrupted,
  with its remedy: after catching such an exception, run later work in a fresh context, since the
  span is not popped. Invariant 9 gains its first recorded exception for it.
- ~~**The exit drain sizes a batch from a rate it measured earlier, and predicts its next attempt
  from the longest one it has seen, so an attempt the exit budget never saw can outrun the
  `shutdown()` deadline and leave the sink open**~~ (SPEC-090 FR-001 rule 4 and FR-003, SPEC-062;
  found by SPEC-103's spec review, SPEC-105's, and the review of this item, 2026-11-17;
  invariants 3 and 5). `_set_target` (`src/log_foundry/worker.py:2868`; every line cited in this
  item is at `6b9d50f6`) sizes each batch at `min(1000, events / elapsed * flush_interval / 2)`,
  on the exit drain as in the steady one; `_retry_declined` (`:3192`) starts a later exit batch
  when `now + _exit_longest + _JOIN_MARGIN` falls inside the deadline, and a retry when `now +` the
  batch's own longest attempt `+ _JOIN_MARGIN` does (`:3435`); and the first exit batch is never
  declined (SPEC-090 FR-003). The prediction is the longest attempt
  *seen*, so a batch the rate rule has just grown, one that meets a sink that has just slowed, or
  a retry predicted from a failure that came back fast, starts although its attempt is many times
  that. Measured with `docs/audits/2026-11-14-probes/core-pipeline/spec105_exit_slowdown.py` at
  `6b9d50f6`, at least two runs a cell across 3.13.1 and 3.12.12, 2,000 two-event spans queued at
  the stop. The probe calls `Worker.stop(timeout)`, the join `shutdown()` makes, with no lifecycle
  owner, so "the sink left open" here is the expiry line's own words rather than a counted close.
  Three shapes:
  - **A sink that recovers by exit** (`unmeasured healthy 2000 <t> 1 0.002`: nothing is measured
    before the stop, so the target is zero; the steady batch in flight at the stop fails 0.2 s into
    the budget, which keeps it zero and leaves the exit drain the timeout less about 0.2 s; then
    every event costs 2 ms). The first exit batch is 20 events in 0.04 s, the rate rule grows the
    next to about 250 events (220 to 248 observed), about 0.5 s, and at timeouts of 0.45 and 0.6 s,
    exit budgets of about 0.25 and 0.4 s, the join expired in every run; the first review of this
    item also saw it expire at 0.65 and complete at 0.8 (0.71 to 0.72 s, with 16 exit batches
    declined). At 30 s it completes in 8.19 to 8.24 s with 3,982 events handed.
    → **This shape is closed by SPEC-105**: once an exit batch is delivered, its rate is recorded,
    and after every emitted exit batch that did not straddle a sink change the next is held to what
    that rate fits in the time left less `_JOIN_MARGIN`, when the prediction would let it start
    (`Worker._fit_exit_target`; *The exit drain declines a retry, or a later batch, predicted to
    end past the shutdown deadline*, `docs/decisions/sink-lifecycle/`). Measured with
    `docs/audits/2026-11-14-probes/core-pipeline/spec103_recovered_slow_exit.py 2 2000 <t>`, the
    same shape from SPEC-103's probe (the pre-stop batch released 0.2 s into the budget, then 2 ms
    an event), two runs a cell, before on 3.13.1 and after on 3.12.12 and 3.13.1 (figures are
    observed ranges; the after runs shared the machine with other sessions, load average 27 to 61):

    | `shutdown` timeout | Before, at `d9f2f097` | After, at `e46c367c` |
    |---|---|---|
    | 0.45 s | join expired; second exit batch 222 to 236 events | completes in 0.34 to 0.35 s; second batch 36 to 44 |
    | 0.5 s | join expired; 224 to 248 | completes in 0.38 to 0.39 s; 56 to 62 |
    | 0.6 s | join expired; 224 to 232 | completes in 0.47 to 0.51 s; 100 to 120 |
    | 0.65 s | join expired; 228 to 240 | completes in 0.50 to 0.53 s; 116 to 128 |
    | 2.0 s | 1.69 to 1.72 s; 738 to 750 events handed | 1.67 to 1.71 s; 708 to 734 |
    | 30 s | 8.23 s; 3,982 handed | 8.30 to 8.32 s; 3,982 |

    **A remainder of this shape stays open: an exit batch whose emit the clock cannot see**
    (found by SPEC-105's second diff review, 2026-11-24; read from the code at `901b6690`, not
    measured). A delivered exit batch records its rate only when `elapsed` is above zero; one
    whose `elapsed` reads zero or below records none, and `_set_target` reads that as the cap.
    On a monotonic clock coarser than a fast small exit batch's emit, that batch reads zero
    elapsed, records no rate, and the next batch goes out at the cap with no bound, which is
    this shape again for a fast sink. How coarse the clock is depends on the platform; a reader
    can see it with `time.get_clock_info('monotonic').resolution`. A candidate closure is to keep
    the previous rate when `elapsed <= 0`, which closes it for every exit batch but the first,
    which stays unmeasured. No closer is named.

  - **A sink that slows during the exit** (`<start> slowdown 2000 <t>`: ten events a request, each
    request 0.5 ms for the first two exit calls and 0.3 s after). Fast requests grow the batches
    to the 1,000-event cap, so the first slow one is 100 requests, about 30 s. With the target
    measured before the stop (`measured`) the join expired at 0.5, 2 and 5 s in every run, the
    first exit batch already 1,000 events; from a zero target (`unmeasured`) it expired at 2 and
    5 s.
  - **A retry predicted from a fast failure** (`<start> failslow 2000 <t>`: the first exit call
    raises at once, every later call costs 0.3 s a request). The batch does not grow, but its
    retry is predicted from a near-instant failure. From a measured target the retry carries 1,000
    events and the join expired at 0.5, 2 and 5 s in every run; from a zero target it carries one
    count-trigger batch of 20 events, about 0.6 s, and expired at 0.5 and 0.7 s and completed at
    2 s (1.41 to 1.43 s). So the failing path shows it from either start. SPEC-103's probes for a
    sink whose requests fail fast and then slowly make no retry at all, since both build the sink
    and the worker with `max_retries=0`, and so do not show it: `spec103_sqs_slowdown_exit.py` and `spec103_http_slowdown_exit.py`
    beside this one (copied unchanged from SPEC-103's branch), at `6b9d50f6` on both interpreters,
    the SQS probe at `slow_at` 0.004, 0.01 and 0.02 with a 0.5 s budget ended 0.18 to 0.20 s inside
    the deadline and closed the sink once, and the HTTP probe at a 1.0 s budget (`1.0 0.005`)
    completed its join in 0.61 to 0.62 s and closed `HTTPSink` once.
  Every event is counted and announced either way; what an expired join costs is the sink left
  open and the events inside the attempt. The JetStream backlog-tail item, closed by SPEC-102 and
  now under *Resolved*, had the same root, a batch sized at a rate measured earlier and sent
  against a deadline, inside one sink's call, and its successor, "A JetStream `NATSSink`
  backlog batch whose delivery outlasts the worker's rounds still loses its tail", was a live
  instance of it until SPEC-114 closed it, for a sink that declares a per-call budget, by capping
  the size target at half of what the sink delivers in one call (now under *Resolved*).
  Two closures are measured, both as prototypes on `6b9d50f6`. **A fit bound** (after each exit
  batch, cap the next target at the last delivered exit batch's rate times `deadline - now -
  _JOIN_MARGIN`, applied when that room is at least `_exit_longest`) closes the first shape
  (completes in 0.34 to 0.35 s at 0.45 and 0.48 to 0.50 s at 0.6, 3,982 handed at 30 s) and
  leaves the second and third as they are, since it trusts a rate the slowdown falsifies and does
  not touch the retry. **No growth at exit** (no exit batch above the target in force at the stop)
  closes the first shape and, from a zero target, the second (completes in 1.40 to 1.42 s at 2 and
  4.41 to 4.43 s at 5), but not from a measured target, where no growth inherits the 1,000 in force
  at the stop, nor the third; and it slows a healthy exit that starts from a zero target, most for
  a sink that sends one request a batch (`unmeasured healthy 2000 <t> 100000 0.02`: 4.36 to 5.03 s
  against about 0.35 s at 30 s, and about 1,300 to 1,600 events handed by the return against
  3,982 at 2 s). It also keeps the zero target the dead-sink item above would read as the cap, and
  that item's cap closure is this item's first shape made worse: the first exit batch, never
  declined, becomes 1,000 events. What this item shows false, for the closing spec to qualify: the
  ~~`Worker` class docstring's~~ `Worker.__init__` docstring's (corrected by SPEC-105's build) "The
  exit drain fits the caller's budget" (`worker.py:787`; every line number in this sentence is
  at `6b9d50f6`, as the item's are), the
  `_JOIN_MARGIN` docstring (`:82-85`), `_set_target`'s "an emit stays shorter than the time
  trigger's interval" (`:2879-2881`), `_emit`'s "a retry fits the caller's budget or is not made"
  (`:3288`), the headline of `NATSSink`'s module docstring, "The exit drain fits the join"
  (`src/log_foundry/sinks/nats.py:47`), though not the arithmetic under it, which holds because
  `NATSSink` already bounds a whole call by one `publish_timeout`, the bound this item lacks,
  invariant 3's *Guarded* clause that the exit drain's retries fit the budget, the pipeline
  decision *A backlog drains in larger batches, and capacity is not a setting*, whose emit stays
  inside the interval, and the sink-lifecycle decision on the exit decline, whose trade names only
  a prediction that runs long. The README and the release notes (`docs/release-notes/v1.3.0.md`,
  pending as `v1.2.1.md` at the time) are qualified in the same
  change that files this item. SPEC-105 added a qualification at each of these sites, since
  none carried one, naming what can still overrun (a sink that slows during the exit, a retry
  after a call that failed at once, a first exit batch longer than the budget) and pointing
  here, and narrowed the README's and those notes' caveat to those, dropping "a batch the
  exit has grown since". **Closed by**, for the first shape, SPEC-105 (landed: the fit bound,
  marked closed above, except its remainder, and recorded under *Resolved*). The item stays open
  for the first shape's remainder, the second and third shapes, and a sink slow from its very
  first exit call, which have no closer yet; for the last three the candidate is a bound on the
  whole call, a per-call deadline handed to the sink, not a per-request timeout,
  since each request here is well inside any. ~~SPEC-105's text still names this item by the
  title SPEC-103's growth branch gave it~~ — SPEC-105 was revised on 2026-11-24 and names this
  item by this title.
  → **recorded by SPEC-121** (2026-12-01) in §13, as the entry on the exit drain's prediction from
  the longest attempt it has seen: nothing a caller does guarantees the close inside the deadline,
  every event is still counted and announced, and a caller who needs the close inside it gives
  `shutdown()` room for the sink's slowest attempt. Invariant 3's *Guarded* clause on
  `tests/test_worker_exit_budget.py` now names that entry; no new exception is owed, since the
  observable's "plus the sink's one in-flight call" and invariant 5's expired-`shutdown()` exception
  cover it. The fourth shape, a destination's first good round after instant refusals near the
  deadline, stays open in §12 beside this item's struck line.
- ~~**A reinstall's clear can cut the interruption of a close still running from an expired stop**~~
  (SPEC-098's plan review, Minor 3; invariant 3; reasoned from the code, not measured). SPEC-044
  FR-003 refused to replace a signal while a close of the sink was in flight, so the close kept the
  event its stop set. A `configure()` that installs a sink again clears that sink's own event in
  place whenever no stop is running, and a stop that expired with its close of that sink still
  running on a closer thread is no longer running, so the clear can unset the event that close is
  waiting on, and the close then waits out its backoff. **Closed by** a measurement of the shape
  (an expired `shutdown()` whose close backs off on its signal, then `configure()` of that sink),
  and, if it reproduces, a clear that skips a sink whose close is in flight
  (`_CloseRegistry.in_flight`) as the refresh did.
  → **recorded by SPEC-121** (2026-12-01) in §13, as the entry on a sink a `sink_factory` returns
  while the library is still closing it, after measuring the item. Python 3.13.1 at `68129652`, 84
  runs, with the probes `spec-121-item32-*.py` kept outside the repository in the shared
  side-session notes folder: the route the item names, `configure(sink=S)` while S's close is in
  flight on a closer thread after an expired `shutdown()`, is refused since SPEC-112 FR-001, as is
  the same sink behind a caller's wrapper (40 of 40 refused, 20 each); through
  `configure(sink_factory=f)` with `f` returning S, `reinstall_built_signals` clears S's event, and
  S's close waited its whole 3.0 s backoff in 23 of 23 runs, at swap budgets of 0.4 s (20) and 5.0 s
  (3), where the control's close returned at once (21 of 21). The cost is a close that waits out its
  own bounded backoff; nothing is lost. Invariant 3 records the exception beside the clear it
  qualifies, and the route that remains is filed under *Open* after this item's struck line.
- ~~**A child forked while a different parent thread is inside a sink's first setter call can run
  that setter in its fork repair**~~ (SPEC-098's plan review, Minor 4; invariants 3 and 12; reasoned,
  not measured). The seed marks handed only the offers on the forking thread's own record. A sink
  another parent thread was offering for the first time at the fork is unhanded in the child, so
  `Worker._reinit_after_fork`'s `offer_once` runs its setter inside the fork repair, which is sink
  code there; a setter whose lock that parent thread held hangs the child. **A second window opens
  the same way** (SPEC-098's first diff review, m-3; measured): a fork between a `configure()`'s
  `reinstall_signals`, which clears and unhands the sink it installs again, and the offer the same
  `configure()` then makes. The child inherits that sink unhanded, and the resume's `offer_once`
  runs its setter inside the fork repair. The reviewer's `fork_after_reinstall.py`, which calls
  `reinstall_signals` on the worker's sink and forks, reads `child: setter ran inside the fork
  repair` and `setter calls in child=1` on SPEC-098's branch. **Closed by** the seed
  marking every table entry whose sink is being offered on any thread at the fork, which needs a
  process-wide record of offers in flight, or by the resume not offering a sink at all; for the
  second window, by the resume treating an entry unhanded by a reinstall as handed in the child.
  → **recorded by SPEC-121** (2026-12-01) in §13, as the entry on a child forked while another
  parent thread is inside a sink's first setter, both windows, with its remedy: do not fork while
  another thread may be making a newly installed sink's first delivery. `sink_factory=` is not
  offered, since nothing measured shows it avoids either window. Invariant 12 records the hang on a
  parent's lock and invariant 3 its lack of a bound.
- ~~**Two comprehensions in `_swap_sink` iterate the live owed record**~~ (SPEC-098's first diff
  review, m-7; invariant 5; read from the code, not reproduced). `_lifecycle.py:5945` (the first
  section's `_Keep` remaining list) and `:6007` (the second `_Keep`'s, on the fenced branch) read
  `_state._closes.owed.values()` directly rather than a snapshot. Neither calls `held()` or any other
  function that enters a lock section, so no signal handler can land inside the comprehension and
  arm a sink, which is what made the three `held()` comprehensions SPEC-098 fixed raise; the shape
  predates SPEC-098. **Closed by** reading a snapshot there too, as the other reads now do, if a
  later change puts a call inside either.
  → **recorded by SPEC-121** (2026-12-01) in
  `docs/decisions/sink-lifecycle/the-swaps-two-keep-comprehensions-read-the-live-owed-record-until-a-call-enters-them.md`.
  A snapshot is read there only if a change puts a call inside either comprehension. Invariant 5's
  observable is false nowhere: the comprehensions call nothing a handler can land in.
- ~~**The command path's deletion half**~~ (SPEC-097, Out of Scope; invariant 5). SPEC-097 built the
  lifecycle command path beside the mechanisms the 2026-11-14 audit's lifecycle frame expected it
  to retire, `_await_swap_decisions`, `_take_declines`, `_shutdown_running`, `_late_worker`, and
  `config._sink_lock` with `_sink_holder`, and deleted none of them: its prototype added the path
  and did not delete them, so their deletion is unmeasured. SPEC-098 deletes the hand machinery,
  which is a different set. It also removed `_take_declines`' stated reason: no hand delivers the
  worker's unset event to a sink a stop's take is about to close, since each sink holds its own
  event, which the stop set. What remains is the stop of a worker built since the stop's entry
  before the take, so deleting it is now a simplification for that spec to measure, not a
  correctness question. **Closed by** a lifecycle spec of this arc written after the
  child-rebuild spec, which deletes them against the adversarial cells and rewrites in place, and
  dated, every decision that `grep -l "_await_swap_decisions\|_take_declines\|_shutdown_running\|_late_worker\|_sink_holder" docs/decisions/*/*.md`
  returns over what it deletes.
  → **recorded by SPEC-121** (2026-12-01) in
  `docs/decisions/sink-lifecycle/the-command-paths-deletion-half-waits-for-a-spec-that-needs-it.md`,
  naming the five mechanisms and the `grep -l` for the decisions a deletion would rewrite. Invariant
  5's observable is false nowhere: the mechanisms still run.
- ~~**A signal handler that interrupts `_FactorySink`'s claim read inside `yielding()` and calls
  `shutdown()` still deadlocks**~~ (SPEC-097's build; invariants 1 and 3; read from the code, not
  reproduced). `flush()`, `shutdown()` and a sink-changing `configure()` wrap their wait in
  `_lifecycle.yielding()`, which, on a thread running a `sink_factory`, takes that wrapper's
  `_build_lock`, a plain `threading.Lock`, for one claim read as the block starts and one as it ends
  (`_FactorySink._yield_start`, `_yield_end`). `shutdown()` enters `yielding()` before
  `_shutdown_worker`'s ownership test, so a handler that interrupts the thread inside either read
  and calls `shutdown()` waits on a lock its own thread holds. The lock is outside the ownership
  oracle, and `tests/test_lock_oracle.py` records it with this residual as its reason. **Closed by**
  `_build_lock` joining the oracle as an `RLock` with the ownership test made before `yielding()`,
  or by `yielding()` not taking it on a thread that already holds it.
  → **recorded by SPEC-121** (2026-12-01) in §13, as case 2 of the entry on an exception raised into
  library code from a signal handler, a finalizer or an audit hook. Invariant 3 records the
  exception: the handler's `shutdown()` waits on `_build_lock` for good. Invariant 1 owes none,
  since a deadlock raises nothing to the caller.
- ~~**`ConsoleWriter._lock` stays a plain lock, so a handler that echoes into a failing stream while
  inside that section still deadlocks**~~ (SPEC-097's build; invariants 1 and 3; read from the code,
  not reproduced). The console echo counts a failed write under `ConsoleWriter._lock`, a plain
  `threading.Lock` (`console.py`). No lifecycle call takes it, so SPEC-097 left it out of the
  ownership oracle with that reason, recorded in `tests/test_lock_oracle.py`: its section is one
  counter increment on the echo stream's failure path, and only an echoing level call made inside
  it waits on it. A signal handler or finalizer that interrupts a thread inside that section and
  makes a level call whose echo also fails waits on the lock its own thread holds, for good.
  **Closed by** the lock becoming an `RLock`, re-entered for the one increment, or the count taking
  no lock.
  → **recorded by SPEC-121** (2026-12-01) in §13, as case 3 of the entry on an exception raised into
  library code from a signal handler, a finalizer or an audit hook. Invariant 3 records the
  exception: the handler's level call waits on `ConsoleWriter._lock` for good. Invariant 1 owes
  none.
- ~~**A handler landing inside an `Event`'s own lock and setting that `Event` waits on its own
  thread**~~ (SPEC-097's frame-2 diff review, m2; invariants 1 and 3; read from the code, not
  reproduced). A `threading.Event` holds its internal lock, a plain `Lock`, for the few bytecodes
  of its own `wait()`, `set()` or `clear()`, never across the wait itself. A signal handler or
  finalizer that lands in those bytecodes and makes a lifecycle call that sets the same `Event`
  waits on a lock its own thread holds, for good. The one site enumerated is a `flush()` inside a
  flush marker's wait, which `_calls_here.flushing` holds (FR-004); no other `Event` is. Since
  SPEC-098 a stop's entry sets every sink's own event, so a handler landing inside a sink's backoff
  wait on its event and calling `shutdown()` has the same shape; it had it before too, on
  `_state._stop`, which was then the sink's signal, so this is not a new class. The
  ownership oracle exempts `Event` as a category rather than giving each a row, and
  `EVENT_REASON` in `tests/test_lock_oracle.py` records why and points here. **Closed by** a roster
  of the `Event`s a lifecycle call sets or waits on, each with the threads that can be inside its
  lock, and a held call for each one a handler can reach, as the flush marker's is.
  → **recorded by SPEC-121** (2026-12-01) in §13, as case 4 of the entry on an exception raised into
  library code from a signal handler, a finalizer or an audit hook. Invariant 3 records the
  exception: the handler waits on the `Event`'s own lock for good. Invariant 1 owes none.
- ~~**An interrupt between `_swap_sink`'s `took` of a displaced sink and the `release` that starts
  its closer loses that sink's close**~~ (found by SPEC-097's interrupt corpus; invariant 5). The
  swap marks the sink it displaced as taken (`_Keep.took`) and takes it off the owed record in the
  arguments of that `release`; a `KeyboardInterrupt` in that span once the take has run leaves the
  sink off the record with no closer, so the exit never closes it, though it was given events. The code
  predates SPEC-097, unchanged from `c9068a46`, whose run never reached the window because its
  stop ran inline first. `tests/test_change_interrupts.py` excuses those rows by a span it derives
  from `_swap_sink`'s AST, requiring each to fail that one check alone. **Closed by** the take and
  the closer's start becoming one step an interrupt cannot split, or a take that puts the sink
  back when its closer never started.
  → **recorded by SPEC-121** (2026-12-01) in §13, as case 5 of the entry on an exception raised into
  library code from a signal handler, a finalizer or an audit hook. Invariant 5 records the
  exception: the displaced sink was given events and is never closed.
- ~~**An interrupt on the statements that release `config._sink_lock` or clear `_sink_holder` can
  leave one of them set**~~ (SPEC-097's final execution review; invariant 5). `_change_sink` releases
  each in a `finally` of its own, outside the end section, so nothing else leaves either set, and
  the corpus excuses only rows on those statements, read from the AST. An interrupt on the release
  itself still leaves the lock held, so every later `configure(sink=...)` waits out its swap
  budget and runs unserialized with a `pending` line; one on the holder's clear leaves the holder
  set, so every later `configure(sink=...)` on that thread is read as re-entrant and leaves the
  sink it displaced open for the exit. A real signal between `acquire` returning and its store
  into `serialized`, on the same line, would leak the lock too, and no trace event lands there, so
  the corpus cannot reach it. **Closed by** nothing a Python statement order offers; likely by the
  lock and the holder being released by a context manager implemented in C, or by the deletion of
  `_sink_lock` and `_sink_holder` that *The command path's deletion half* above owes.
  → **recorded by SPEC-121** (2026-12-01) in §13, folded into case 1 of the entry on an exception
  raised into library code from a signal handler, a finalizer or an audit hook, beside the skipped
  `__exit__` it is a statement-level instance of. Its text supports invariant 5, not invariant 3
  (the census corrected the triage): a lock left held makes later changes wait their budget, which
  invariant 3 records with case 1, and a holder left set leaves the sinks later changes displace
  open for the exit, which invariant 5 records.
- ~~**An interrupt can skip a `with` statement's `__exit__` and leave a library lock owned**~~ (found
  by SPEC-097's interrupt corpus; invariants 1 and 3). An exception raised on a `with` line as its
  exit runs, before `__exit__` is called, leaves the lock owned (CPython gh-74174, the reason the
  corpus cites), and CPython leaves some instructions inside a `with` body in no exception-table
  range, an inlined comprehension's filter jump on 3.13, so an exception raised there leaves the
  frame without running `__exit__`. Either way the interrupted thread owns a library lock it will
  never release: every other thread that takes it waits, and every lifecycle call on that thread
  reads itself in a section and is held with no section end to run it. The corpus excuses both
  shapes by reasons it derives, the `with` lines from the AST and the uncovered lines from
  `dis.Bytecode(...).exception_entries`. **Closed by** a CPython fix for the class, or by stating
  it in §13 as a constraint of interrupting Python code that holds a lock; no statement order
  inside the library reaches it.
  → **recorded by SPEC-121** (2026-12-01) in §13, as case 1 of the entry on an exception raised into
  library code from a signal handler, a finalizer or an audit hook, the item's own closer: no
  statement order inside the library reaches it. Invariant 3 records the exception: every later
  taker of the owned lock waits for good. Invariant 1 owes none, since a deadlock raises nothing to
  the caller.
- ~~**A stop on a library thread deferred to a blocked first taker runs with timeout 0, its own
  timeout discarded**~~ (read from `run_deferred_stops` against FR-002's Deferred clause, not
  reproduced; invariant 3). A `shutdown()` made on a `log-foundry-` thread defers to the
  registered taker, the first change running, which need not be the change that thread's work
  belongs to. FR-002 cuts a deferred stop's timeout at the end of the taker's swap budget, so when
  that change was blocked until past its budget the stop runs with timeout 0 as it ends: its drain
  and its closes get no wait, as a `shutdown(timeout=0)`'s would. **Closed by** a deferred stop
  keeping its own deadline once the taker's budget is spent, still with every close detached so
  `configure()` keeps its bound, or by a stop deferring only to the change its thread serves.
  → **recorded by SPEC-121** (2026-12-01) in §13, as the entry on a `shutdown()` made on a library
  thread during a sink change, with its remedy: call `shutdown()` from the application's own thread.
  No invariant exception is owed: the stop returns within any bound and does the work a
  `shutdown(timeout=0)` does.
- ~~**A child forked while a sink change is in flight sends its spans to the old sink and its orphan
  logs to the new one**~~ (2026-11-14 audit, finding 6; invariants 12 and 6). `_clear_after_fork`
  clears the swap token and re-arms the worker's sink (`_lifecycle.py:1749`, `:1764-1766`), and
  nothing reconciles the worker's sink with the configuration.
  `docs/audits/2026-11-14-probes/lifecycle/p6_fork_mid_swap.py`, with nothing patched: the child
  reports `config.sink=B worker.sink=A state=RUNNING swaps_running=0`, its span landed in A and its
  orphan log in B, and the parent ended with both on B. Nothing was lost in the probe; the events
  went to a sink the configuration no longer names, and by the frame's reading they do for as long
  as the child lives. The window is the whole of the swap's first drain, up to 5 s by the lifecycle
  frame's reading. **Closed by** a forked child rebuilding its worker's sink from its configuration
  rather than from the state it inherited mid-operation.
  → **recorded by SPEC-121** (2026-12-01) in §13, as the entry on a child forked during a sink
  change, with its remedy: do not fork while another thread's `configure()` is changing the sink.
  Invariant 12 records the exception (such a child's two events land in two sinks) and invariant 6
  the difference between its two paths. The model cell `forker-swap-emit-worker-fork` stays a strict
  expected failure at `ChildBroken:two-sinks`, now as the departure `fork-mid-swap` in
  `tests/model_pins.py` whose record is that §13 entry, on Andrew's ruling of 2026-12-01, "Add a
  departure form (Recommended)".
- ~~**A fork from inside a sink's `close()` during a no-worker `shutdown()` leaves the child's
  `_shutdown_running` at −1**~~ (2026-11-14 audit, finding 19; invariant 5's observable).
  `_clear_after_fork` zeroes the count (`_lifecycle.py:1752`) on the premise that no such call
  survived the fork (`:1680-1682`), and the forking thread's `shutdown()` then decrements it in the
  child (`:5301`). `docs/audits/2026-11-14-probes/lifecycle/p7_fork_inside_close.py`: a later
  `shutdown()` in that child returned with `state=RUNNING`, the worker and its drain thread alive
  and the span undelivered, one event at the sink against three in the control row. The lifecycle
  frame rates it unlikely; what it shows is that the premise is checked only for the setter case
  SPEC-083 closed. **Closed by** the child rebuilding from its configuration, as in the item above,
  or by the fork handler recording that the forking thread is inside a `shutdown()`.
  → **recorded by SPEC-121** (2026-12-01) in §13, as the entry on a fork from inside a sink's
  `close()` during a `shutdown()` that found no worker, with its remedy: do not fork from inside a
  sink's `close()`. Invariant 5 records the exception (the child's later `shutdown()` returns
  `RUNNING` and closes nothing), and invariant 12 too, since the probe's span was undelivered when
  that `shutdown()` returned, one event at the sink against the control's three.
- ~~**A child forked while another thread of the parent is writing to `sys.stderr` hangs on its
  first diagnostic**~~ (found while authoring SPEC-086, 2026-11-15; invariant 12's observable, "never
  hangs on a parent's lock"). The library announces a loss by writing to `sys.stderr`
  (`_diag.py`), and a buffered stream's lock that another thread held at the fork stays held in
  the child. `docs/audits/2026-11-14-probes/lifecycle/p10_fork_with_stderr_lock_held.py`, with
  nothing patched, at `5447d26a`, with a second thread writing to `sys.stderr` without pause and
  the stream a `TextIOWrapper` over a `BufferedWriter`: 100 of 100 children that shut down and
  then log, which the library announces with `_diag.lost`, hung until their alarm; with no writer
  thread, 0 of 100. The probe's control matters as much: a child that runs no library code and
  writes one line to `sys.stderr` itself also hung 100 of 100, so the lock is the interpreter's
  stream's, not the library's, and this is the generic fork hazard §13 records for a lock the
  caller's code owns, reached through the library's own diagnostic. The writer thread makes the
  rate an upper bound; a spec review saw 4 to 10 of 200 forked children hang this way in a
  concurrent prototype, and none once the run replaced `sys.stderr`. **Closed by** a recorded
  constraint beside that hazard in §13, or by a diagnostic write in a forked child that does not
  wait on the stream lock it inherited; the probe's `library` row reading 0 is the second.
  → **recorded by SPEC-121** (2026-12-01) in §13, as the entry on a child forked while another
  parent thread is writing to `sys.stderr`, beside the generic fork hazard, with its remedy: fork
  from a parent no other thread of which writes to `sys.stderr`, or use the `spawn` start method.
  Invariant 12 records the hang on a parent's lock, the stream's, and invariant 3 its lack of a
  bound.
- ~~**An event a send may have landed is counted as lost when no later send lands it**~~ (SPEC-095;
  invariants 2 and 7). A round that marks an event as possibly landed leaves it `RETRYABLE`, so
  when no later round lands it the event keeps that last round's fate: the run fails, `flush()`
  is falsy and the event is counted lost although the destination may hold it. SPEC-095 counts
  the resends in `losses().resent`, which says how many copies may exist, and leaves the fate as
  it is. The every-reply-lost case, `docs/audits/2026-11-14-probes/sinks/probe_aws_more.py` case 1
  re-run at `3da245a9`: an `SQSSink` through the real worker whose every call stores its messages
  and then raises `TimeoutError` holds each of its 10 events 16 times, and reads
  `SinkLosses(dropped=0, failed=10, resent=150)`, `flush()` falsy with reason `"abandoned"` and
  `failed_batches=1`, with one resend line and two loss lines. 150 is the extra copies exactly.
  The two rows `PostgresSink[borrowed]-reply-lost` and
  `RabbitMQSink[borrowed]-taken-then-raised`, whose borrowed connection the sink may not reopen,
  are the same shape in the conformance corpus and are held at `lost-but-held` by the
  `reply-counted-lost` pin of `tests/test_conformance.py`. **The decision that keeps it open:**
  asked on 2026-11-16 whether such an event should keep its fate or be read `UNKNOWN`, Andrew
  answered "Lost, flush falsy (Recommended)". **Closed by** the engine reading such an event
  `UNKNOWN`, at the cost that a destination which times out every reply no longer fails its
  batches.
  → **closed by SPEC-121** (2026-12-01) as already ruled: Andrew's answer of 2026-11-16, "Lost,
  flush falsy (Recommended)", is the settled behaviour, and the resend decision
  (`docs/decisions/sink-delivery/a-resend-after-a-send-that-may-have-landed-is-counted-and-its-key-is-the-events-log-id.md`)
  now states it as settled rather than as open here. The two borrowed rows are held at
  `lost-but-held` as the departure `reply-counted-lost` in `tests/conformance_pins.py`, whose record
  is that decision's quoted answer. No invariant exception is owed: invariant 2 already states that
  a sink's `failed` is an upper bound.
- ~~**The one generative test cannot find the lifecycle defects it is cited as guarding**~~ (2026-11-14
  audit, finding 21; it breaks no invariant, and invariants 1, 2, 5, 6 and 12 name it under
  *Guarded*). `tests/test_invariants_model.py` drives a passive sink: `Recorder` holds its
  stop signal as a plain class attribute and never waits on it, calls back or forks. Its
  concurrent half is scheduled by the operating system, ~~its time bound carries `BOUND_SLACK = 10.0`
  (`:103`), and its close oracle sees a sink never closed and two closes that overlap (`:579-580`)
  but not two closes with no write between them~~ — SPEC-086 holds every call in both halves to its
  own timeout plus one second, and its sequential half to no close at the write count of the close
  before it and no write after a sink's last close returned; under four callers that count is a
  soak that reads the library's arms and takes, which SPEC-099 runs every night on `main` and
  which stops the PR queue on a failed night until it is filed. The sink is still
  passive, which is what this item is about. By the verification frame's calibration, none of
  the twelve lifecycle and sink fixes from `95945c0f` to `717d0c68` was found by it, eight of the
  twelve needed a sink that waits on its signal or calls back, and those fixes added no line to it.
  **Closed by** sink personalities that wait on the stop signal, call back and fork, a bound of the
  timeout plus a small epsilon, and a close-once-per-write oracle
  (`tests/test_lifecycle_races.py:60` holds the idea), followed by a derived matrix of every
  callback against every public call, with a fork and a signal handler as calls.
  → **recorded by SPEC-121** (2026-12-01) in
  `docs/decisions/working-rules/the-model-gates-its-close-count-only-where-one-caller-makes-it-exact-and-soaks-it-under-concurrency-on-request.md`.
  The generative test keeps a passive sink by decision; the sinks that wait on their stop signal,
  call back and fork are SPEC-085's cell table's, and signal handlers SPEC-097's. It breaks no
  invariant.
- ~~**`_CloseRegistry._written` and `_after` hold a sink strongly when its type cannot be weakly
  referenced**~~ (found by SPEC-101's build; invariant 5; measured at `e9cc6cac`; unfixed under the
  audit scope freeze). Both of SPEC-101's records keep a sink by `id`, as a `weakref.ref` where the
  sink's type allows one and as the sink itself where it does not (`_weak_or_strong`): `_written`
  each sink the library armed, and `_after` each caller's wrapper with its attached members.
  `_written` prunes only an entry whose weak reference has died, and `_after` only an entry whose
  holder has died or whose persistent members all have, so a strong entry stays until the process
  forks and `_clear_after_fork` clears both records, as the ownership record's `_Entry` holds such
  a sink. A process that keeps configuring fresh written sinks of such a type, a `__slots__` class
  with no `__weakref__` slot, grows both records without bound, and a displaced caller's wrapper of
  that type over a live member stays pinned in `_after`. Reproduced with a scratch probe, not
  committed: 200 rounds of `configure(A)`, a log, `configure(W(A))` with `W` such a wrapper, a log,
  then `shutdown()`, print `after=200 written=201 A.closes=1`, each round's displaced `W` held
  strongly by both records. No event is lost and A is closed once; the cost is memory. **Closed
  by** no spec yet.
  → **recorded by SPEC-121** (2026-12-01) in §13, as an extension of residual 1 of the entry on the
  bounded ownership record: `_CloseRegistry._written` and `_after` hold such a sink strongly too,
  and a displaced caller's wrapper of that type stays pinned in `_after`, with its remedy: give a
  sink class used with the library a `__weakref__` slot if it declares `__slots__`. No invariant
  exception is owed: invariant 5 already says such a sink is held for life.
- ~~**A `KeyboardInterrupt` in `release()`'s preamble leaves a taken entry in flight for good**~~
  (found by SPEC-101's last diff review; invariant 5; measured at `03a6e6b5` and at `8b509f97`,
  identically, so not introduced by SPEC-101; unfixed under the audit scope freeze). A caller that
  hands `release()` an entry it took has given up its own put-back before `release()` opens the
  `try` that discharges that entry: `_close_owed` drops the sink from `undischarged` and then
  calls `_close_taken`, or `release(..., detached=True)` for a `GRACED` entry, and
  `_release_ordered` pops the member off its list. Between the hand-off and that `try`,
  `release()` runs calls and a contended lock: `releasable()`, `_close_clock()` (which takes
  `_state._owned_lock`), `_release_depth()` and `_active_keep()`. Measured with a real SIGINT: a
  caller's wrapper whose `close()` has a helper thread hold `_owned_lock` for 1 s, and a timer
  that sends SIGINT. In 3 of 3 runs the interrupt landed in `releasable()` under an ordered
  member's `release()`, and the member ended neither owed nor closed, its entry in flight, so the
  next `shutdown(timeout=1.0)` took 1.01 s. The holder's own release from `_close_owed` has the
  same shape, so `_close_owed`'s docstring, which says its residual window "contains no call", is
  wrong; it is left as is under the freeze. Two narrower windows are of the same class. On the
  inline path with no taken entry, `release()` registers the `INLINE` entry before
  `prior = _active_keep()`, a call, so an interrupt there leaves that entry in flight. And on the
  refused and no-thread branches, from `release()`'s `finish` of the holder's entry through
  `_release_ordered_alone`'s `take_ordered` to `_release_ordered`'s `try`, an interrupt leaves an
  ordered member attached behind a holder that is neither owed nor in flight; that is reachable
  only when a closer thread will not start or a forked child refuses the release. No event is
  lost; the cost is a close never performed and a later exit that waits out its grace. **Closed
  by** no spec yet: the structural closure makes the hand-off the first statement inside the
  `try` that owns the discharge, with `release()` taking its pair off the caller's list once its
  preamble is done and its `try` is open, for `_close_owed`'s `undischarged` too; the inline
  path swaps the `register` and `_active_keep()` lines; and both refused and no-thread branches
  put back `take_ordered(sink)` in an `except BaseException`.
  → **recorded by SPEC-121** (2026-12-01) in §13, as case 6 of the entry on an exception raised into
  library code from a signal handler, a finalizer or an audit hook. Invariant 5 records the
  exception: the member is neither owed nor closed, and a later exit waits out its grace.
  `_close_owed`'s docstring no longer says its residual window contains no call.
- ~~**Two timing tests fail `test (py3.12)` on a loaded 4-CPU runner**~~ (invariants 3 and 2, as below;
  found by SPEC-100's session on 2026-11-24, watching `main` after Dependabot PR #419, whose diff
  `git diff 5d0e7f68 96252937` touches only `poetry.lock`; unfixed under the audit scope freeze
  until it was narrowed on 2026-11-27, as its last paragraphs say).
  Release run 45469796270 at `96252937` failed `test (py3.12)` twice and passed on the third
  attempt, with a different failure each time; `test (py3.13)` passed on every attempt, and the
  previous Release run, at `5d0e7f68`, passed first time. `main` also had a failed Release at
  `5170b023`, not examined here. Neither failure was reproduced locally. Line numbers are at
  `96252937`.
  The first attempt failed `tests/test_invariants_model.py::test_the_soak_is_wired[http]`
  (invariant 3) at `:985`: `invariant 3 (within its timeout plus 1.0 s): Stalled:info, info: own
  time 1.067 s against a budget of 0.000 s; load average 12.0 / 4.2 / 1.5 on 4 CPUs seed=2`. Its
  assumption is that an `info()` given no timeout returns within `model_oracles.EPSILON`, one
  second, of wall-clock own time whatever the runner's load (`check_call`,
  `tests/model_oracles.py:320`), and `_machine`'s docstring records that the bound is deliberately
  neither skipped nor widened under load, so that a real stall cannot pass as starvation; the
  starvation that docstring measured failed at loads of 81 to 112 on 10 cores and passed at 50 to
  55, and this run failed at 12.0 on 4.
  The second attempt failed
  `tests/test_lock_reentry.py::test_the_recording_run_sees_a_re_entry_only_where_one_is_made[clean]`
  at its `returncode == 0` assertion (`:113`), because its nested `pytest -n 4` over
  `tests/test_runtime_state.py` and `tests/test_worker.py`, started inside the outer `-n 12` run,
  failed `tests/test_worker.py::test_the_fast_return_reports_an_abandoned_drain_as_failure` with
  `answered is not delivered — the batch it carried was abandoned`. That test (SPEC-021's flush
  verdict, the announced loss of invariant 2) assumes span `a` is still queued when `flush()`
  stamps its marker with `failed_batches` (`src/log_foundry/worker.py:1726`), but the worker
  runs at `flush_interval=0.01` (`tests/test_worker.py:2328`) and nothing holds its drain back,
  so a drain that emits and abandons `a` before that stamp leaves a marker that
  `_nothing_lost_since` answers delivered while `failed_batches == 1` still holds. The code
  admits that interleaving and the failure matches it, the premise assertion having passed, but
  it was not reproduced. The outer test fails on any red test in the two child modules, so it
  inherits every timing assumption they make.
  Since SPEC-099, `test_the_soak_is_wired[http]` is also one of the nine wiring items that
  `model-soak.yml` runs every night on `main` (`WIRING` in `scripts/model-soak-report.py`), and
  no known-shape row explains a wiring item. A night on a loaded runner can therefore go red on
  this bound, and a red scheduled night stops the PR queue until a pull request files it in
  `FILED_NIGHTS` (`scripts/pr-queue/PROTOCOL.md`). Filing such a night is the existing clearing
  path, and this item is what the filing names.
  **The scheduled night of 2026-11-27 failed on this bound, and not in a wiring item** (run
  45975518690, attempt 1, at `35b2f55d`; filed as `45975518690-1` in `FILED_NIGHTS` on Andrew's
  answer of that day, as the orchestrating session relayed it). Its one new finding was
  `test_soak_the_close_count_under_concurrency[emit-seed32163]`, which failed in `_bounded` with
  `invariant 3 (within its timeout plus 1.0 s): Stalled:span, span: own time 1.029 s against a
  budget of 0.000 s; load average 21.7 / 9.5 / 3.6 on 4 CPUs`. The report read 15,000 of 15,000
  soak items run, 14,700 clean, 299 known and 1 new, with 8 of 8 wiring items passed, and pytest
  took 768.50 s where the night before, run 45793914793 at `eee6737d`, took 415.05 s with 62
  known and none new. Re-run alone at `35b2f55d` on an idle ten-core macOS machine, that item
  passed 6 of 6 times in 0.43 to 0.45 s. So every soak item is exposed to this bound on a loaded
  runner, 15,000 a night. Of the nine wiring items the paragraph above names, only the three
  `test_the_soak_is_wired` items make bounded calls; they run `_interleaving` with no soak
  verdict, and the other six make none. Since SPEC-109 a soak item's small overrun is a known
  shape, as the last paragraph of this item says; until then no row could excuse the gating
  bound inside a soak item.
  ~~**Closed by** two test changes. The soak's bound needs to hold on a loaded 4-CPU runner
  without letting a real stall through, for instance by subtracting the time the calling thread
  was not scheduled rather than widening `EPSILON`, which `_machine` rules out. The fast-return
  test needs to hold span `a` in the queue until the marker is stamped, for instance with a sink
  or a drain gated on an event the test sets after `flush()` has read `failed_batches`, in place
  of the 0.01 s window.~~
  **Narrowed on 2026-11-27, no spec: the fast-return test is fixed; the timing bound is
  unchanged, because every remedy measured for it either does not bind or lets a real stall
  pass.**
  *The fast-return test.* Its sink now holds span `a` inside `emit` until the marker is on the
  queue, which is after the stamp. With the race forced by a 0.3 s pause before `flush()` the old
  test fails with the message above and the new one passes, and it still fails when the fast
  return drops `and marker.delivered`; both diff reviews of the rejected change below re-ran that.
  *The timing bound.* Three ways of excusing starvation from the kernel's per-thread count of
  time spent runnable and waiting for a CPU (`schedstat`) were measured by the session that
  wrote this, with `src` and the tests at `35b2f55d`, in a Linux container (kernel 6.12.54,
  Python 3.12.16) held to two CPUs with twelve workers and 48 busy-loops, 908 soak items a run,
  each beside `main`'s tests on the same seeds. None landed.
  (1) *The calling thread's own wait*, the remedy named above, was read around the calls of
  `main`'s tests and not built, because it does not bind: a reproduced failure of 1.263 s spent
  0.8 ms of it waiting for a CPU on its own thread, since under the interpreter lock a caller
  waits blocked behind a thread that is runnable and not running.
  (2) *The longest any one thread of the process waited*, which is the kept patch below with its
  excuse reduced to that wait and no ceiling, binds, failing 1 item over nine runs where `main`
  failed 26 over seven, and excuses a real stall: its diff review passed a call that only sleeps
  1.2 to 1.8 s while two sibling threads shared one CPU.
  (3) *The lesser of (2) and the caller's own wait plus one switch interval for each time it was
  given a CPU, capped at one `EPSILON`*, failed 69 items over 17 runs where `main` failed 110
  over 14, about half, and its diff review found the count itself cannot be trusted: on that
  kernel a thread that only sleeps sometimes has its whole sleep counted as waiting for a CPU,
  between 7 and 33 of 360 sleeps of 1.3 s in five runs of the review's standalone probe, by two
  reviews and this session
  (`docs/audits/2026-11-14-probes/verification/timing_bound_schedstat_sleep.py`). By the
  review's measurements a plain stall was then excused the full second, 14 of 5,400 planted
  1.5 s sleeps passing, and two of the change's own tests failed 3 to 8 times in 300 under load;
  and stalls that wake often or burn CPU passed up to the ceiling wherever the workers starve
  each other, a planted 1.5 s busy spin 300 times of 300 at twelve workers on four CPUs. The
  change is kept beside the probe as `timing_bound_own_time_rejected.patch`.
  *Fewer workers for the soak* was measured once by the same session and says nothing either
  way: on four CPUs under
  96 busy-loops `main`'s tests failed 1 item in four runs at twelve workers and none in four at
  six or eight, which took 102 to 119 s against 76 to 90 s.
  ~~**Closed by** a decision about what this bound means on a loaded runner, which is a spec's to
  make and Andrew asked for on 2026-11-27: no use of `schedstat`'s wait count measured here
  separates a caller starved of a CPU from one that is stalled, and that count was not truthful
  on the kernel measured. Until then a night that fails this bound on load is filed under this
  item.~~
  **Narrowed on 2026-11-29 by SPEC-109: the soak half is answered, and the gating half stays
  open.** Andrew decided what the bound means in the soak on 2026-11-27: a small overrun is a
  known shape under a nightly ceiling, so an isolated one no longer stops the PR queue and many
  still do, and the 1.0 s bound stays as it is everywhere.
  *The soak half.* A soak item whose only gating failure is calls given no timeout, each
  returning at most `OVERRUN_LIMIT`, 0.5 s, past the bound (1.5 s in all, inclusive), with a
  clean or wholly known close count, ends as the known shape `starved-instant-call`, whose row in
  `tests/soak_known.py` names this item; the test itself is `explain_overrun` in
  `tests/soak_verdict.py`. A call with a budget fails at any size, and so does a call given no
  timeout past 1.5 s. The limit: the one overrun measured on an unburned runner went 0.029 s past
  the bound (night 45975518690), two dispatches with artificial busy loops beyond any real night
  went at most 0.439 s and 0.880 s past it, and the shortest stall the library can add to such a
  call, the 2.0 s closer grace, lands at least 1.0 s past it, so 0.5 s leaves a gap of 0.5 s
  below that. The ceiling is 2 items a night (`tests/soak_ceilings.py`): twelve unburned
  15,000-item runs of the real runner, six nights and dispatches on `main` and six measurement
  dispatches of the library at `72c5001f`, the slow-mode run 46279947238 among them, had at most
  1 such item a night. Both burned runs would fail the night: in 46278694154 all 14 items were
  within the limit, over the ceiling, and in 46279952211 15 of 28 were past it.
  *The gating half.* `test (py3.12)` and `test (py3.13)` run the gating model items, and the
  three `test_the_soak_is_wired` items run `_interleaving` in the soak's job with no soak
  verdict. All of them still hold the 1.0 s bound strictly, by Andrew's choice, and can still
  fail on a loaded runner; a night that fails a wiring item on load is still filed under this
  item.
  **A sighting on 2026-12-01, recorded by SPEC-120.** On PR #451, run 46719938352 attempt 1,
  py3.13,
  `tests/test_invariants_model.py::test_the_accounting_identity_holds_under_every_interleaving[emit-seed15]`
  failed with `Stalled:span, own time 1.952 s` at load 10.2 / 4.3 / 1.6 on 4 CPUs. Measured on
  2026-12-01 against `7974ffa3` (before SPEC-116 and SPEC-117) and `11508cdd`, on py3.13.1, the two
  trees run together: alone, a maximum own time of 0.005 s against 0.011 s; under `-n 12` at load
  17 to 23, 0.26 s against 0.34 s; at load up to 49, 0.40 s against 0.35 s. No run went over 1.0 s
  and none came from a closer grace (seed 15 runs no shutdown during the mix, and the 2.0 s grace
  predates both commits). So neither SPEC-116 nor SPEC-117 raised it; it was a starved run.
  **CI runs these at four workers.** The two `test` legs, and the integration job's run
  of the unit suite, now run at `-n 4`, one worker per CPU, where they ran at twelve, so their
  gating items usually see a load near the runner's CPU count rather than two to three times it,
  though a peak can still pass twice it (pyproject.toml's `addopts` comment carries the
  measurement). That should make a failure rarer, but it neither keeps a real stall visible nor
  records a decision, so the gating half stays open.
  **Closed by** a remedy for those items that keeps a real stall visible, or a decision recorded
  as a Known Constraint that the gating job may flake under load. Either way, the change that
  closes it files the soak half as an item of its own under `### Open` and moves the
  `starved-instant-call` row's `item` to that item's lead in the same change, because the soak's
  own `-n 12` keeps the runner loaded every night, so a starved call stays possible whatever is
  done about the gating half (SPEC-109 FR-002; `test_splitting_the_timing_item_keeps_the_row_open`
  in `tests/test_soak_future_edits.py` applies that closure to a copy of the tree).
  → **recorded by SPEC-121** (2026-12-01), split as SPEC-109 FR-002 designed. The gating half is a
  Known Constraint in §13, the entry on the gating model items' strict bound: no caller of the
  library is affected, and a maintainer re-runs a job that fails it. The soak half is filed under
  *Open* as *The nightly soak's own load can starve a call past invariant 3's bound…*, and the
  `starved-instant-call` row's item moved to it in the same change, its ceiling kept. `FILED_NIGHTS`
  keeps `45975518690-1` filed against this lead, as history.
  `test_splitting_the_timing_item_keeps_the_row_open`, which rehearsed this split on a copy of the
  tree, was retired with it.
- ~~**The soak's ceiling check reads any run of 8 to 40 hex digits as the commit a ceiling was
  measured at, so a run id alone passes as one**~~ (no invariant: the soak's own record; found by
  SPEC-109's plan on 2026-11-29, and not fixed with it). `ceiling_findings` in
  `tests/test_soak_known.py` requires each entry of `tests/soak_ceilings.py` to name "the commit
  it was measured at" by matching `\b[0-9a-f]{8,40}\b` in the entry's comment. A GitHub Actions
  run id is 11 decimal digits, and every decimal digit is a hex digit, so a comment citing only
  run ids, such as `run 45975518690`, passes the check with no commit at all. That matters
  because the commit is what lets a later reader re-measure a ceiling: a ceiling anchored to
  nothing reads as derived while no one can repeat its measurement, and a measurement-branch sha
  that is never merged is as unreachable. Both comments in the file today do cite a real commit,
  so nothing is wrong yet; the check just cannot tell. **Closed by** a commit pattern the check
  can tell from a run id, for instance one that requires at least one letter `a` to `f`, or a
  short sha resolved with `git cat-file -e` against the repository, with a row in the check's
  corpus whose comment cites only a run id and must be refused.
  → **recorded by SPEC-121** (2026-12-01) in
  `docs/decisions/working-rules/the-soaks-ceiling-check-reads-any-hex-run-as-a-commit-and-its-reviewer-checks-that-it-is-one.md`.
  A ceiling change's reviewer checks that the cited hex is a commit; the closer above is the
  decision's rejected alternative. It serves no invariant.
- ~~**Seventeen tests assert a falsy `flush()` over a drain nothing holds back, the race the
  fast-return test had**~~ (invariant 2, the announced loss; no spec; found on 2026-11-27 by the
  second diff review of the change that fixed that test, and not fixed with it). Each submits to
  a live worker whose batch completes on arrival and then asserts `not worker.flush(...)`. If the
  drain emits and abandons the batch before `flush()` stamps its marker, `flush()` answers true,
  correctly, and the assertion fails with `assert not FlushResult(ok=True, ...)`. With a 1 ms
  pause before the stamp ten fail:
  `test_a_total_failure_reaches_failed_batches_and_flush` and
  `test_a_dead_syslog_destination_now_reports_loss` in `tests/test_sink_losses.py`,
  `test_a_callable_failing_for_every_event_reraises_its_own_exception` (both parameters) in
  `tests/test_wrapper_failures.py`,
  `test_the_worker_and_the_orphan_path_each_make_one_call_per_attempt` in
  `tests/test_classify.py`, `test_a_retried_unrenderable_event_is_counted_once_or_never[down]`
  in `tests/test_sinks_http_render.py`, and four reached through `_through_the_worker` in
  `tests/test_http_rounds.py`. Seven more fail at a 0.15 s pause, once their retry backoff has
  run: in `tests/test_multi_absorbed.py`, `tests/test_wrapper_failures.py`,
  `tests/test_http_rounds.py` and `tests/test_sink_losses.py`. Unforced, in a Linux container on
  two CPUs with twelve workers, the review saw 1 failure in 6,000 runs of four of them under 8
  busy-loops and 1 in 6,000 under 24, where the old fast-return test failed 21 to 49 times in
  500. The first was re-planted by the session that recorded this: a 5 ms pause before the
  `flush()` of `test_a_total_failure_reaches_failed_batches_and_flush` fails it. No other test
  in `tests/test_worker.py` has the shape, because those hold the batch with a large
  `batch_size` and `flush_interval`. **Closed by** giving each call site a held batch, as
  `tests/test_worker.py` does, with a test that derives the sites rather than listing them.
  → **recorded by SPEC-121** (2026-12-01) in
  `docs/decisions/working-rules/a-test-failure-seen-only-locally-or-only-when-forced-is-recorded-and-one-seen-on-ci-stays-open-until-fixed.md`.
  None of the seventeen has failed on CI, so they are recorded with their forced and unforced rates
  and not fixed; the closer above is what the first one CI shows will get. It serves no invariant.
- ~~**Nothing ties a `FILED_NIGHTS` value to a §12 lead**~~ (no invariant: it concerns the queue's
  record, not the library; found on 2026-11-27 by the second diff review of #425, the pull
  request that filed that day's night). `tests/test_soak_known.py` holds a filing's one-line form
  and the count of filings, and `scripts/pr-queue/queue.sh` reads only a filing's key, so a lead
  reworded or misspelt leaves the filing naming nothing with every gate green and the night still
  read as filed; the review ran both. **Closed by** a test that requires each value to be the
  lead of a §12 bullet, open or struck under *Resolved*, because an item's closing change must
  leave its filing in place: removing the line puts the night back to blocking while it is inside
  the queue's window of 30 scheduled runs.
  → **recorded by SPEC-121** (2026-12-01) in
  `docs/decisions/working-rules/a-filed-night-is-history-and-no-test-ties-its-value-to-a-section-12-lead.md`.
  A filing's value is history, and a filing stays when its item closes; the closer above is the
  decision's rejected alternative. It serves no invariant.
- ~~**No run here has shown what GitHub reports for a night its job timeout kills**~~ (no invariant:
  it concerns the PR queue; found by SPEC-099's follow-up review on 2026-11-26). `soak_verdict` in
  `scripts/pr-queue/queue.sh` blocks the queue on a scheduled night whose conclusion is `failure`
  or `timed_out` and passes over a `cancelled` one. `model-soak.yml` keys a night's concurrency
  group on its own `run_id`, so nothing but the job's `timeout-minutes: 30` or a person cancels a
  night, and no run in this repository has yet ended on that timeout. If GitHub reports such a
  night `cancelled`, a night that met a hung item and ran slow enough to be killed is skipped by
  the queue unseen. It takes a night more than a third slower than the slowest measured *and* a
  hung item (FR-003's dispatch bound in SPEC-099). **Closed by** measuring the conclusion once,
  with a throwaway workflow whose job sleeps past a one-minute `timeout-minutes`, and, if it reads
  `cancelled`, a queue change, decided for the queue, that treats a cancelled scheduled night of
  `model-soak.yml` as failed, with a plant in `scripts/pr-queue-soak-test.sh`.
  → **recorded by SPEC-121** (2026-12-01) in
  `docs/decisions/working-rules/what-github-reports-for-a-night-its-job-timeout-kills-stays-unmeasured-until-a-night-ends-that-way.md`.
  The conclusion is read from the first night that ends on the job's timeout; the closer above is
  the decision's rejected alternative. It serves no invariant.
- ~~**The integration harness probes RabbitMQ with a bare TCP connect, which a broker that has not
  begun serving answers**~~ (no invariant: it concerns the integration harness; seen once, by
  SPEC-107's implementer on 2026-11-27). `tests/integration/conftest.py`
  gives only Kafka and Logstash a probe that asks a real question (`_PROBES`, `:228` at
  `71fb3b9c`); every other service, RabbitMQ among them, gets `_tcp_ready` (`:123`, chosen at
  `:311`), and `_PROBES`' docstring says "Everything else answers a connect honestly enough"
  (`:234`). In that one run, started right after `docker compose up`, every RabbitMQ test failed
  with `ConnectionResetError`; they passed unchanged once
  `rabbitmq-diagnostics check_port_connectivity` succeeded.
  `docs/process/operational-traps.md` states the rule ("A service that has bound its port has not
  necessarily begun serving") and records it for Logstash; it does not name RabbitMQ. **Closed by**
  a RabbitMQ probe that opens an AMQP connection, the question the client asks, in place of the
  connect, and a correction to that docstring sentence.
  → **recorded by SPEC-121** (2026-12-01) in `docs/process/operational-traps.md`, beside Logstash in
  the trap *A service that has bound its port has not necessarily begun serving*, with the symptom
  and the readiness command. `_PROBES`' docstring in `tests/integration/conftest.py` was corrected
  to name RabbitMQ and point at the trap; the probe itself is unchanged. No invariant exception is
  owed.
- ~~**`tests/test_sanitize.py::test_the_finite_path_is_not_measurably_more_expensive` failed
  once under load and was not investigated**~~ (no invariant is claimed, since the failure was
  not examined; seen in the third diff review of the 1.3.0 release preparation on 2026-11-29,
  on a branch that changed only documents): in a full parallel run made while that review's
  probes were running, the float path took 0.0805 s against the integer path's 0.0028 s, and
  the test passed alone with `-n 0`. `docs/spec-delivery/SPEC-104-nats-abandoned-publish-latch-ages.md`
  records one earlier failure of the same test in a full run. **Closed by** reproducing it
  under a recorded load, and then by a change to the test or the library as that shows.
  → **recorded by SPEC-121** (2026-12-01) in
  `docs/decisions/working-rules/a-test-failure-seen-only-locally-or-only-when-forced-is-recorded-and-one-seen-on-ci-stays-open-until-fixed.md`.
  Both sightings were local, so it is recorded with its load and not fixed. It serves no invariant.
- ~~**A sink configured and logged to from an `atexit` handler that runs after the library's
  exit drain is never closed**~~ (invariant 5: a sink that received an event and has no
  close; one row of the third diff review's corpus for the 1.3.0 release preparation,
  2026-11-29, re-run for the preparation on `src/` at `a03c1fa9` and on a `git archive` of
  `v1.2.0` with the same result; recorded and not fixed). An `atexit` handler registered
  before the library registers its own runs after it. With such a handler calling
  `configure(sink=b)` and then logging once, after `configure(a)` and a traced call: `a`
  receives its three events and is closed once by the exit drain, and `b` then receives one
  event and is closed zero times. With the handler logging to `a` instead, `a` receives
  that fourth event after its one close and is not closed again. The README's paragraph
  under *`configure(...)`* names the first of these as an exception, since no other section
  described it. **Closed by** a decision on whether anything is owed to a sink written
  after the library's exit drain, and then the code or that paragraph saying so.
  → **recorded by SPEC-121** (2026-12-01) in §13, as the entry on a sink configured and written from
  an `atexit` handler that runs after the library's exit drain, with its remedy: close such a sink
  yourself, as the README's paragraph already says, which stays by ruling Q15. Invariant 5 records
  the exception.
- ~~**`tests/test_numeric_door_roster.py` puts a source line number in its parametrised test
  ids**~~ (no invariant: test naming, with no behaviour behind it; no spec; found while SPEC-106
  was built). `test_removing_a_helper_call_is_reported` is parametrised with
  `ids=lambda call: f"{call.site or call.file}@{call.lineno}"`, so an edit above a
  `floor_count` or `exact_int` call renames the collected test, and a comparison of test names
  collected from the runner on two refs reports it as one test removed and another added. Between
  `a03c1fa9` and `0af1a70a`, SPEC-106's base and its last code commit, four ids changed with no test touched,
  because import lines moved in `sinks/clickhouse.py`, `sinks/eventhubs.py` and `sinks/http.py`:
  `ClickHouseSink.max_retries@146` became `@140`, `AzureEventHubsSink.max_retries@91` became
  `@85`, and `HTTPSink.max_retries@2319` and `HTTPSink.max_batch_count@2324` became `@2320` and
  `@2325`. That is the noise the runner-level name diff exists to see through, and each such
  rename has to be checked by hand to tell it from a deleted test. **Closed by** ids that name
  the file, the function and the argument without a line number; at `0af1a70a` no two
  calls share those three, so the line number disambiguates nothing.
  → **recorded by SPEC-121** (2026-12-01) in
  `docs/decisions/working-rules/a-roster-tests-id-may-carry-a-source-line-number-and-a-name-diff-reads-its-renames-by-hand.md`.
  A rename between two refs is read by hand; the closer above is the decision's rejected
  alternative. It serves no invariant.
- ~~**A destination that refuses at once during the stop loses the whole exit backlog in
  milliseconds, even when it would be back long before the deadline**~~ (found while measuring the
  item above, 2026-11-17; invariants 2 and 3). The exit drain's waits between rounds are zero for
  every sink, as the item above describes for the delivery engine and as the 1.x `emit` loop's
  `self._stop.wait` makes them too (`src/log_foundry/worker.py:3099`), so a refusal that costs nothing, such as a
  `NATSSink` client that reports itself disconnected (`src/log_foundry/sinks/nats.py:1113`),
  spends a batch's rounds at once, and every later exit batch does the same. Nothing is in flight
  for the sink to wait on, which is why SPEC-104 leaves this case alone. `spec104_nats_exit_latch.py
  reconnect exit 1000 2 10`, where the client reports itself disconnected from the first round
  after the stop until 1 s after the stop, at `03dbf502`, two runs each on 3.13.1 and 3.12.12:
  the rounds begun after the stop acked nothing, `batch_lost` read 1,980 and the call returned in
  0.02 s, long before the client came back. `dead`, where it never comes back, measured the same,
  as it should. Every event is counted and announced. A prototype that kept the engine's backoff
  on the exit drain, ending each wait at the deadline rather than at the stop, returned in 0.47 to
  0.67 s on `reconnect` in the same four runs and still lost 1,980. It too was over before the
  client came back, so keeping the backoff does not close this item on its own.
  **Closed by** a decision, not yet made, on whether the exit drain should wait for a destination
  to come back within the caller's budget: what it would wait on, how many rounds it would spend,
  and how long a destination that is dead rather than recovering would then hold the process,
  which is what `shutdown(timeout)` at interpreter exit would pay. A wait there reverses part of
  *A sink's wait is bounded, interruptible, and never taken on a destination's word*
  (`docs/decisions/sink-lifecycle/`) and invariant 3's sentence that a shutdown cuts every backoff
  short. The alternative is to record it as a trade beside *A shutdown shortens a wait; it must
  never skip work*. It shares the exit drain with the dead-sink item above.
  → **closed by SPEC-120 FR-001 and FR-002** (2026-12-01), on Andrew's rulings Q5 and Q17 of
  2026-11-30 and his ruling of 2026-12-01, "Keep the split". The decision went to waiting: an exit
  batch of a shipped engine sink configured bare makes its `(s + 1) × (w + 1)` budget rounds exactly
  as before and then keeps retrying, each wait the continued backoff capped to `Worker._exit_room`
  and taken on the worker's private `_exit_wake`, until a round is declined. A dead destination
  ends declined by the deadline and the latch declines every later exit batch, so it costs the
  timeout once. Measured at `2d379c5f` with a copy of `spec104_nats_exit_latch.py` whose two fake
  `publish` methods take `**kwargs` (the audit file itself fails at base and head alike, since its
  fake rejects the keyword arguments `NATSSink` now passes, and stays frozen), on 3.13.1 and
  3.12.12, two runs each: `reconnect exit 1000 2 10` delivered all 2,000 with `batch_lost=0` in 3.5
  to 3.7 s, where the same copy at the base lost 1,980 in 0.02 s; `dead exit 1000 2 10` returned in
  9.90 to 9.91 s with every event acked or in `batch_lost` and `lines=2`, as `dead exit 1000 2 3`
  did in 2.90 to 2.91 s. The cost, stated to callers in the README and the release notes: a dead
  destination holds `shutdown()` and the exit for the whole timeout. What it leaves open is under
  *Open*: the `sink_factory=` and `MultiSink` shapes, which keep the 1.x exit by the ruling, the
  late recovery that can outrun the deadline by one round, and a child forked inside a round.

- ~~**A shutdown sentinel can still strand behind the final drain on the ordinary path**~~ (SPEC-068
  diff review; invariant 2). The first caller queues `_SHUTDOWN` and then sets the stop event, but
  a drain thread that wakes on the stop event first — at the end of an emit, or from a backoff —
  can run `_final_drain` and make its last read before the put lands, so the sentinel is never
  consumed and `health().queued` reads 1 for good with `submitted_after_shutdown` at 0. Measured
  by SPEC-068's second diff review in roughly 1 to 8 of 300 races against the worker as it stood
  before SPEC-068; it predates that spec, which closed the same shape
  for the caller that takes over a drain-thread join (that one no longer queues a second sentinel).
  Since SPEC-090 FR-002 `_final_drain` takes at most the entries the queue held when it began, so
  the window now closes when the exit drain starts rather than where its one pull loop used to
  end: it is wider by that loop's duration, sub-millisecond to a few milliseconds, argued from the
  code and not measured. **Closed by** putting the sentinel before the stop event can wake the
  drain~~, or by `_final_drain` re-reading the queue after the stop until it has taken a
  sentinel~~ — struck by SPEC-090, whose FR-002 bounds the exit drain to what was queued when it
  began, so that a caller logging after `shutdown()` cannot keep it running.
  → **closed by SPEC-117 FR-001** (2026-12-01), by the first closer. `Worker.claim_stop` queues
  `_SHUTDOWN` when it wins the gate fresh, inside its `_lock` section, so no losing claim can return
  and set a stop event before the put lands (diff review, frame 2), unless the drain has finished,
  and swallows `queue.Full`; `stop()` no longer queues it, and
  `_join_taken_over`, whose only reader was that put, is deleted. Every route that sets a stop event
  a worker holds claims first, and no final drain begins before some claim has won, so the sentinel
  is inside every final bound. Forced from the end of an emit and from a retry backoff, `shutdown()`
  now leaves `health().queued` at 0, where `a92095fc` read 1, and so does a direct `stop()` racing
  a losing `shutdown()`. The claim now takes the queue's mutex under `Worker._lock`, and under
  `_state._lock` too on the `shutdown()` route; the mutex is a leaf under both (`Runtime`'s lock
  order), and a finalizer that logs while its thread holds it is recorded under *Open*.
- ~~**The after-shutdown submission line announces a loss the final drain can still deliver**~~
  (SPEC-068; invariant 2). `Worker._count_undeliverable` writes `lost N submission(s)` ("nothing
  will drain these") for a submission made after the retirement count moved, but one made before
  ~~`_final_drain`'s last read~~ the bound `_final_drain` fixes when it starts (the entries queued
  then, since SPEC-090 FR-002) is still taken by that drain and delivered, or announced again by
  `_emit` if it fails. `Worker.submit`'s docstring already calls the line over-strong.
  **Closed by** writing that `lost` line only once the final drain has taken the last entry its
  bound admits, or the drain thread is dead.
  → **closed by SPEC-117 FR-002** (2026-12-01). The worker's queue records, in the critical
  section where `_final_drain` fixes its bound (`_CountingQueue.fix_bound`), that no later put will
  be taken, `past_bound`; the terminal-failure line's queued figure and the drain thread's end set it
  the same way, and so do a forked child's retired branch and a failed start. Each submit and sweep
  put reads it in its own put's critical section (`put_reading_bound`, `_offer`), and only a late
  put past it moves `Worker._late_untaken` and writes the line, at once and from the submitting
  thread, with that running total on the same throttle. So the line is written for exactly the
  population the closer named, decided at the put rather than delayed to the drain's end, and its
  wording, kept word for word, is true of every submission it counts. `submitted_after_shutdown`
  keeps its generous count, every late submission. What it leaves announced elsewhere, and what it
  leaves announced by nothing, is in the two SPEC-117 items under *Open*.
- ~~**A sink a `sink_factory` returns again, configured after a `shutdown()`, keeps the set event**~~
  (SPEC-098's second diff review, MINOR-4; invariant 3; a change from `c67931cd`, measured). A
  `configure(sink_factory=f)` installs a new `_FactorySink`, and `reinstall_signals` runs on that
  wrapper before the factory has built anything, so its graph does not reach the sink `f` will
  return. When `f` returns a sink it built before, one a `shutdown()` set the event of, the
  wrapper's `_hand` finds that sink already handed and assigns nothing, so it keeps the set event:
  its backoffs collapse though a `configure()` installed it again. The reviewer's
  `p_factory_singleton.py factory` reads `set=True waited=[0.0]` on SPEC-098's branch, against
  `set=False waited=[1.01]` at `c67931cd`; the `direct` and `multi` routes, where the sink itself or a
  `MultiSink` holding it is configured, read as at `c67931cd`. **Closed by** the factory's build
  clearing the event of the sink it built when no stop is running, as `reinstall_signals` does for
  a sink `configure()` names.
  → **closed by SPEC-117 FR-003** (2026-12-01). `configure()` records on a factory wrapper it
  builds the retirement count it installed it at, or `None` while a stop runs or when one began
  since the count `configure()` read before its own clear (`_lifecycle.record_factory_install`,
  the count read before the stop tokens and compared with that earlier read), and the wrapper's
  first hand calls `_lifecycle.reinstall_built_signals` before its offer: when the record is not
  `None`, the count has not moved and no stop is running, it clears in place the events of the
  built sink and of its graph, and leaves each handed mark as it is (the spec's adjudication beside
  SPEC-083 FR-004). The decision is made once per wrapper, inside `_owned_lock`. A forked child's
  adopted wrapper takes the parent's record. The reviewer's `p_factory_singleton.py factory` shape
  now reads the event clear and a 1 s wait running out. Two neighbouring routes that keep a set
  event are recorded under *Open*.
- ~~**A sink first written by an orphan log made inside a `shutdown()`'s close is not closed by that
  `shutdown()`**~~ (SPEC-085; invariant 5, first observable). Measured at `a0f44b5f`, 2 cells red:
  `configure(sink=B)` then `info()` from inside the close: B has one write and no close when
  `shutdown()` returns, is in the owed record, and nothing is written to stderr; the exit drain
  closes it. A `span` from the same place is closed by the same `shutdown()` (each closed once,
  entered at count 1). **Closed by** the shutdown's final pass taking what was armed during its own
  closes, as it does for a worker built there.
  → **closed by SPEC-116** (2026-12-01), as proposed. **Closed by** the shutdown's final pass:
  each stop records every sink an orphan log reaches after its first take (`_Operation.reached`,
  written by `_note_orphan_emit` on both of its branches with no new lock) and every sink its takes
  handed off (`took`), and `_shutdown_worker` runs its final pass when a sink in the first is not
  in the second, for those sinks alone when nothing else asks for the pass. B now has one write and
  one close, entered at count 1, on both paths, and the cells
  `reentrant-close-orphan-configure+info` and `reentrant-close-worker-configure+info` pass with no
  pin. A sink the call took that an orphan log then re-armed stays owed, a sink a sink change armed
  that nothing wrote stays the exit's (Q16), and the pass runs once, so a sink reached inside its
  own closes is left for a later call (§13).
- ~~**A `shutdown()` called inside an orphan-path sink's `emit` closes that sink from inside its own
  emit**~~ (SPEC-068 diff review; invariant 5). With no span active, `log_foundry.info()` emits on
  the caller's own thread (`api.py`), and `Runtime.held` asks only about the worker's thread, so the
  closer takes and closes the sink under the emit that called it. A sink whose `emit` and `close`
  share a non-reentrant lock never returns from `info()`. The same before SPEC-068. **Closed by** a
  per-thread inside-emit marker set around the orphan path's `sink.emit`, which `held()` consults. →
  **closed by SPEC-116** (2026-12-01), on Andrew's ruling Q4 of 2026-11-30: a per-thread marker
  around the orphan path's delivery, as proposed, which every take reads. **Closed by** the
  inside-emit mark (`_lifecycle._enter_orphan`, written before the owed check and cleared in a
  `finally`): `Runtime.held` reads it, and a take that finds a sink marked by the thread making the
  call passes it over and leaves it owed, never waiting for a mark that cannot clear while the call
  runs. So a `shutdown()` or `configure(sink=…)` made from the sink's own `emit` or stop-signal
  setter on the orphan path, or from its own `flush()` under `log_foundry.flush()` (the twin
  measured by the spec review), returns without closing it, and the next `shutdown()` or the exit
  closes it once, after that call returned; a sink whose `emit` and `close` share a lock no longer
  hangs `info()`. The worker path already left such a sink to a later call through
  `Worker.may_be_inside`, so the two paths agree (invariant 6).
- ~~**An orphan log that passed its owed check before a `shutdown()` took its sink writes after the
  close, and the sink is owed nothing**~~ (SPEC-085; invariant 5). Measured at `a0f44b5f` by the
  reproduction in `tests/test_model_cells.py`: `writes=2`, one close entered and returned at count
  1, nothing owed, `orphan_lost=0`, on 7 of 7 runs and on 3 of 3 by an independent reviewer; the
  unparked control closes at count 2. Unforced: 3 of 900 runs of the concurrent model with
  `shutdown()` in its mix. The measurement used a recorder that keeps accepting after `close()`; a
  shipped sink behind the closed guard was not measured. A sink change takes the sink the same way
  (SPEC-086): with the log parked after its owed check, a displacing `configure(sink=…)` made and
  returned, and the log then released, the first sink has `writes=2` and one close entered and
  returned at count 1, and nothing is owed after a later `shutdown()` and the exit drain, on 7 of 7
  forced runs at `acf5196e`, the unparked control closing at count 2 on 7 of 7. Unforced, it is
  SPEC-086's soak failing the late-write rule at `519-http`, `1335-http` and `1695-http`, measured
  at `5447d26a` while that spec was authored.
  **The scheduled night of 2026-11-29 met it in a record order the known row refuses** (run
  46248424269, attempt 1, at `a03c1fa9`; filed as `46248424269-1` in `FILED_NIGHTS` on Andrew's
  answer of that day). Its one new finding was
  `test_soak_the_close_count_under_concurrency[http-seed61370]`: `CloseBroken:late-write@1` on
  one of 29 sinks, `writes=2`, one close entered and returned at count 1, with
  `note(A) arm(writer:_note_orphan_emit) write(A) take(_close_owed) note(B)` recorded before that
  close and `write(B)` after it, A and B being two caller threads. The report read 15,000 of
  15,000 soak items run, 14,678 clean, 321 known and 1 new, with 8 of 8 wiring items passed. The
  library did what this item records: B's owed check passed before the take, so it armed nothing
  and wrote after the close. What differed was the record. At `a03c1fa9` the soak's `take` wrapper
  (`_install` in `tests/test_invariants_model.py`) appended its `Take` before it called
  `_CloseRegistry.take`, whose first statement removes the sink from the owed record, and
  `_note_orphan_emit` reads that record without `_state._lock`. B's `Note` and its read fell
  between the wrapper's record and that removal, and `orphan_late_write` (`tests/soak_known.py`)
  asks for the late writer's last `Note` before the sink's last `Take`, so the known row did not
  explain it. The record admits no
  other reading: a log whose read follows the removal finds the sink not owed, takes the lock
  behind the stop and arms the sink, which records an `Arm` after the `Take` and owes a second
  close, and the record has neither. The one route back into the owed record that records no
  `Arm`, `_CloseRegistry.put_back`, leaves the sink owed until a second take, and the record has
  one `Take` and one close. Forced on an unmodified tree at `a03c1fa9`, by a script kept
  outside the repository, with the wrapper's order copied: a stop held between the wrapper's
  record and the library's take, while B passes its owed check, gives the night's record and the
  predicate answers `False`; with B's check passed before the stop starts, the library's result
  is the same and the predicate answers `True`, each on 10 of 10 runs on macOS with Python
  3.13.1, the unparked control closing at count 2 on 10 of 10. That order had a quieter twin in
  the repeat rule, read from the oracle and not forced: `owed_between`
  (`tests/model_oracles.py`) takes a `Note` after the first `Take`, followed by a `Write` on that
  thread, for a log that entered after the take, so a log recorded that way would have excused a
  second close it did not owe. No `KNOWN` row is added, because the shape is this item's and a row
  accepting a `Note` after the `Take` would also explain a log that entered after the take and
  armed nothing, which would be a different defect. The remedy for the record landed after the
  filing, as a pull request of its own, because `tests/test_invariants_model.py` is not a
  clearing file. The soak's `take` wrapper now appends its `Take` once the library's take has
  returned, after the removal and still under `_state._lock`, so a log that passed its owed check
  before the removal is recorded before the `Take` and the known row explains it.
  `test_the_soak_records_a_take_once_the_sink_has_left_the_owed_record`
  (`tests/test_invariants_model.py`) holds the order, and
  `test_a_log_that_passed_its_owed_check_inside_the_take_is_recorded_before_it`
  (`tests/test_soak_known.py`) forces this night's interleaving. The repeat rule's twin described
  just above is ended by the same change, and what remains there fails closed (`_install` says
  how). Measured with the race widened, in a Linux container on four CPUs with Python 3.12, by a
  1 ms sleep inside the library's take ahead of the removal and a 5 ms hold on every orphan log,
  over 1,500 soak items (seeds 61000 to 61499): the order before the change gave 446 failed items
  no row explained, on a tree of `da282e8b`, whose `src/` and model test are `a03c1fa9`'s, and
  the order after it none (283 passed, 1,217 known). This item stays open: the library's
  behaviour is unchanged, and the filing stays in place.
  **Closed by** a mark around the orphan
  path's delivery call that a closer waits for or that re-arms the sink once the call returns~~, or
  by one lifecycle command path~~. SPEC-097 built the command path and it does not close this: the
  orphan path is not a command, and gating it as one would put a wait on the caller's thread for a
  lifecycle call on another, which invariant 4's outside-a-span half and the ledger's fence
  (*never add a lock to the accept path*) refuse. Re-arming the sink once the delivery returns was
  prototyped for SPEC-097 and turned 34 cells red (`CloseBroken:repeat@1` on 26, `repeat@2` on 8),
  because the re-arm cannot tell a write after the close from one before it, so what closes it is
  a mark a closer's take consults, which is the inside-emit item's mark. The reproduction stays
  red at its pin. **SPEC-108 widens where this reaches**: where the keyed withhold drops a
  change's arm, an orphan log on a fourth thread that passed its owed check before the stop's take
  writes after the close and is owed nothing, where that change's arm used to close the sink again
  after the write by accident. Andrew accepted it on 2026-11-29 ("Accept, record it"), and it is
  still the only interleaving known to lose such a close. The nightly soak now meets it a few times
  per ten thousand items as the known row `orphan-write-after-close`. SPEC-108's second diff
  review measured this over seeds 300-2999 (8,100 items): `0e96628a` met 0 known items there, and
  the branch met 2 in one run and 4 in another, all that row, against its nightly ceiling of 800.
  Forced, the review's `sliver.py` closes the sink after the write on `0e96628a` (closes at
  `[2, 3]`) and leaves it written after its last close on the branch, 3 of 3 each.
  → **closed by SPEC-116** (2026-12-01), on Andrew's ruling Q4 of 2026-11-30: a mark the take
  consults. **Closed by** the inside-emit mark: `api._log`'s orphan branch marks the sink on its
  own thread before its owed check (`_lifecycle._enter_orphan`, cleared by `_leave_orphan` in a
  `finally`), `Runtime.held` reads the marks, and every take that hands a sink to a closer —
  `_close_owed`'s, the swap's stale loop and its fenced branch — reads them again after it has
  withdrawn the sink and puts a marked one back in the same critical section. Either the take's
  second read sees the log's mark and puts the sink back, or the log's owed check follows the
  withdrawal, misses, and arms the sink again, which is a write after a close owed a second close.
  The reproduction passes unpinned (two writes, one close at count 2), the swap variant closes
  the first sink once at count 2 on 7 of 7 forced runs, and the soak's `orphan-write-after-close`
  row, its predicate, its ceiling and the model pin are retired; `FILED_NIGHTS` keeps
  `46248424269-1`, whose filing the queue still reads. SPEC-108's widening, accepted on
  2026-11-29, lapses with the item.
- ~~**A sink the library has released loses every later event when it is handed back, and two
  documents disagree about whether handing it back is allowed**~~ (invariants 2, 5 and 13, each as
  below; no spec yet; found while SPEC-087 was authored, which leaves it Out of Scope). `configure(F)`, an event,
  `configure(M)`, then `configure(F)` again shares no sink between the two graphs at either swap,
  so it is not the item above: the first swap releases F rightly, because nothing installed holds
  it. A sink that released its transport refuses from then on (invariant 7, SPEC-032), so every
  event written after the hand-back is lost. The probe is
  `docs/audits/2026-11-14-probes/lifecycle/released_sink_handed_back.py`, written while SPEC-087
  was authored and not one of the audit's own. Its output at `5cb0f449`, with a shipped
  `FileSink` as F:

  ```
  orphan exit=0 events written by the caller=3 lines in the file=1 | orphan_lost=2 failed_batches=0 queued=0 sink=None
         stderr: log-foundry: absorbed a failure while emitting an orphan log (SinkDeliveryError); the event was lost | log-foundry: absorbed a failure while emitting an orphan log (SinkDeliveryError); the event was lost
  worker exit=0 events written by the caller=6 lines in the file=2 | orphan_lost=0 failed_batches=1 queued=0 sink=None
         stderr: log-foundry: lost 4 event(s); batch abandoned after 1 emit attempts
  ```

  The same probe against the tree at `v1.0.0` (`git archive v1.0.0 src`, which is `a85b6f08`)
  leaves the same lines in the file and differs only in the attempts before the abandon:

  ```
  orphan exit=0 events written by the caller=3 lines in the file=1 | orphan_lost=2 failed_batches=0 queued=0 sink=None
         stderr: log-foundry: absorbed a failure while emitting an orphan log (SinkDeliveryError); the event was lost | log-foundry: absorbed a failure while emitting an orphan log (SinkDeliveryError); the event was lost
  worker exit=0 events written by the caller=6 lines in the file=2 | orphan_lost=0 failed_batches=1 queued=0 sink=None
         stderr: log-foundry: lost 4 event(s); batch abandoned after 4 emit attempts
  ```

  **Invariant 2 holds**: every lost event is counted and announced, so this is a loss a caller
  can see. **Invariant 5 holds only by its recorded exception**, and the exception's reason does
  not: F is closed twice, by the first swap and at `shutdown()`, which the page records as "a
  sink written to after its close is owed a second close" (SPEC-045), but a shipped F took
  nothing after its close, so the second close flushes nothing. **Invariant 13's observable
  fails**, and no recorded exception names the case: `configure(sink=F)` accepts an argument that
  then raises from every `emit`. The nearest exception accepts a `sink=` that `configure()`
  "cannot prove unpatchable" (SPEC-079 FR-005), and this one it can judge, because the ownership
  record marks a sink this process closed (`_Entry.closed`, read true after the first swap) and
  `stamp` clears that mark when the sink is handed over again.
  **The two documents.** `configure()`'s docstring, `src/log_foundry/config.py:301-303` at
  `5cb0f449`: "Handing the previous sink back to a later call is therefore supported rather than
  forbidden: it is closed again, because it took events again, and what it took after the
  hand-back is flushed by that second close." `README.md:299-300` at the same commit: "The
  previous sink **is** closed, so do not hand it back to a later call." The docstring's claim is
  SPEC-045 FR-002's first two criteria, pinned by
  `tests/test_owed_closes.py::test_a_sink_written_to_after_its_close_is_owed_another` with
  `BufferingSink`, the double whose `emit` never refuses, so the pin holds for a sink that keeps
  accepting after `close()` and for no sink that releases a transport. **Closed by** one of two
  things, and neither is chosen here. Either the handed-back sink is refused at `configure()`,
  where it is written (invariant 13's rule), which narrows SPEC-045's "supported" and widens the
  fence *A sink factory builds each process's own sink lazily, and sink= refuses only what can
  never work* (`docs/decisions/sink-lifecycle/`), and has to say what becomes of a sink that does
  keep accepting. Or the hand-back is made to work, which means a released sink re-acquires its
  transport when it is handed over again, against SPEC-032's rule that it refuses. Either way
  the docstring and the README are brought into agreement, and the pin gains a shipped sink that
  refuses after `close()`.
  → **closed by SPEC-112** (2026-11-30), by the first of the two closers, on Andrew's ruling Q1
  of that day and his sub-ruling the same day that a released sink which keeps accepting after
  `close()` is refused too. `configure(sink=X)` now raises `ValueError` when this process's
  ownership record marks X, or a sink the graph read beneath X reaches (`_walk_beneath`),
  released: an own-pid entry `closed`, a release under way (`_Entry.closing`, set where the
  release reads its epoch and dropped where it settles), or a close in flight
  (`_lifecycle.released`, `refuse_released`, and the same check inside `stamp`'s write section).
  Nothing changes before the refusal. `configure()`'s docstring no longer says "supported rather
  than forbidden", the README says the call is refused and names both remedies, the pin became
  FR-001's first criterion with a `BufferingSink` and a shipped `FileSink`, and invariants 10 and
  13 and the sink-lifecycle decision *A sink factory builds each process's own sink lazily, and
  sink= refuses only what can never work or the library has closed* carry the widening. Two gaps
  the refusal leaves are open items below: a member a caller's wrapper closed itself, and a forked
  child handed a sink its parent closed.

- ~~**A sink that never receives an event is closed in some orders of calls and left unclosed in
  others**~~ (invariant 5, whose promise is for a sink the library wrote to; found in the first
  diff review of the 1.3.0 release preparation on 2026-11-29 and widened by the second and the
  third the same day; present on `v1.2.0`, apart from the one order marked below; recorded and
  not fixed, and not ruled on). Measured in the second
  diff review with a recording sink, on `src/` at `a03c1fa9` and on a `git archive` of `v1.2.0`,
  and re-run for the preparation with the same result on both trees; the corpus is in neither
  tree. `work()` is a traced call that logs once, and each count is `close()` calls by the end
  of the process:
  - `configure(s)`, `shutdown()`: `s` zero. The same with `flush()` before the `shutdown()`,
    and with no `shutdown()` at all, only the exit.
  - `configure(a)`, `configure(b)`, `work()`, `shutdown()`: `a` zero, and `b`, which took the
    events, one.
  - `configure(a)`, `work()`, `flush()`, `configure(b)`, `shutdown()`: `b`, which took no
    event, one, made by the `shutdown()`. Without the `shutdown()`: one, made at exit.
  - `configure(a)`, a log outside any span, `configure(b)`, `shutdown()`: `b` one, made by the
    `shutdown()`.
  - `configure(a)`, `work()`, `flush()`, `configure(b)`, `configure(c)`: `b` one, made by the
    swap to `c`.
  - A `FileSink` and a `SQLiteSink`, each built, configured and shut down with nothing
    logged: no `close()` call, and the descriptor each opened at construction still open after
    the `shutdown()`. With one log between, each was closed once and its descriptor released.

  Three more orders, measured in the third diff review on 2026-11-29 on the same two trees and
  re-run for the preparation with the same results:
  - `configure(a)`, `work()`, `shutdown()`, `configure(b)`: `b`, configured after the
    `shutdown()` and never logged to, zero, on both trees. With `configure(c)` after it, `b`
    and `c` both zero. With a log outside any span between those two, `b`, which took it,
    one, made by the swap, and `c`, which took nothing, one, made at exit.
  - `configure(a)`, then, inside the process's first traced call while it is still open, a
    log and `configure(b)`: `a`, which took no event, one on this tree, made by the swap, and
    zero on `v1.2.0`. The same with that span held open on another thread while the main
    thread swaps. This is the one order in which the trees differ.
  - `configure(FilteringSink(a, predicate=lambda e: False))`, `work()`, `shutdown()`: the
    member `a`, which received nothing, one, on both trees.

  No rule is read from these rows. An earlier revision of this item read the first six as
  leaving unclosed only a sink installed before the process's first log or traced call, and
  as always closing one installed after it. The third review's orders contradict both: in
  the first of them a sink installed after logging began is left unclosed, and in the
  second, on this tree, a sink installed before the first log is closed.
  Invariant 5 promises a close to "a sink the library wrote to", and its observable to
  "every sink that received an event", so the invariants page does not say otherwise, and the
  item *A sink a swap installs is closed twice… when an orphan log armed it…*, under
  *Resolved*, already records a sink closed once at count 0. Two sites did say otherwise. The
  README, under *`configure(...)`*, said "Every sink you pass here is closed, once"; the
  preparation rewrote that paragraph to what every row above bears, a close for a sink that
  receives events, save for an expired timeout and a forked child's inherited sink, which the
  README documents elsewhere, and no promise for one that never does, and reworded *Ownership*
  to speak only of what a sink's own `close()` does. **`configure()`'s docstring still states the
  unqualified claim** (`src/log_foundry/config.py:306-307` at `a03c1fa9`: "Every sink this has
  been given is closed (SPEC-045), whatever races the call and however many are
  outstanding"), which the first two rows falsify; the preparation changed nothing under
  `src/`, so it stands until this item is ruled on. Whether the library should close a sink it
  was handed and never wrote to is a product call that has not been made. **Closed by** that
  ruling; then either a close owed from the `configure()` that hands a sink over or the
  behaviour kept as it is, held in either case by a test of the rows above; and with it
  `configure()`'s docstring corrected to what the code then does, and invariant 5's observable
  saying of a sink that received no event only what every one of those rows bears.
  → **closed by SPEC-112** (2026-11-30), on Andrew's rulings Q2 and Q16 of that day: a sink
  passed as `sink=` that this process never armed, that is still alive, not released, releasable,
  and beneath no other live sink handed to the library or held by it, is closed once at exit,
  after the drain's own closes and within its one closer grace (`_close_handed`), never by
  `shutdown()` and never by a swap that displaces it. The drain handler keeps its five sites and
  binds `_exit_drain`; `configure(sink=…)` registers a close-only handler (`_exit_closes`) only
  while no library handler exists, and the closes run once per process under a latch. Every row
  above is a row of `tests/test_handed_sink_exit_close.py`, with condition 5's and the keep's
  rows beside them. `configure()`'s docstring now says what the code does, and invariant 5's title,
  observable and recorded exceptions were rewritten. A frozen serverless process never runs
  `atexit`, so it never makes this close; the README and the pipeline decision *Two drains,
  deliberately distinct* say so.

- ~~**A `shutdown()` made before anything is logged is not terminal**~~ (no invariant is named,
  since none was read for this item; found in the third diff review of the 1.3.0 release
  preparation on 2026-11-29; measured on `src/` at `a03c1fa9` and on a `git archive` of
  `v1.2.0`, and re-run for the preparation with the same result on both; recorded and not
  fixed). `shutdown()`,
  `configure(a)`, then a traced call that logs: a worker is built, `a` receives the span's
  three events, and the exit closes `a` once. `configure(a)`, `shutdown()`, then the traced
  call: the same. The corpus is in neither tree. Two rows of the README's `flush()` and
  `shutdown()` table, under *Flushing and shutdown*, say otherwise of `shutdown()` and are the
  sites to correct: "Worker survives", which reads "**no** — it never comes back", and
  "Repeatable", which reads "idempotent, but only the first call does anything". The
  preparation did not edit them. **Closed by** a decision on whether a `shutdown()` that
  found no worker should be terminal, and then those two rows, and any other site that calls
  `shutdown()` terminal without that condition, saying what the code does.
  → **closed by SPEC-112** (2026-11-30), on Andrew's ruling Q3 of that day that a `shutdown()`
  that found no worker stays non-terminal. FR-003 changed no code: the README's comment, both
  table rows and the serverless bullet, `log_foundry.shutdown`'s and `_shutdown_worker`'s
  docstrings, `Runtime`'s, §9, §13 and two decision files (*Two drains, deliberately distinct*;
  *A `shutdown()` that stopped a worker, and a captured sink, are both reported, not prevented*,
  its file name kept) now say `shutdown()` is terminal once it has stopped a worker. The docstring
  gate in `tests/test_lifecycle_transitions.py` was widened to the README and every decision
  fence, with a corpus of firing and silent rows.

- ~~**An audit hook that refuses `sys._getframe` makes `configure(sink=...)` raise outside its
  documented `Raises:`**~~ (SPEC-097's final execution review; invariant 1). A change identifies
  itself by its own frame, which `_change_sink` reads with `sys._getframe()`. With a hook raising
  `RuntimeError` on that event, `configure(sink=...)` raised `RuntimeError` (a probe at
  `d00bc13c`), leaving the config on the old sink, `_sink_lock` free and no taker registered; a
  hook refusing `sys._current_frames` would reach `_on_stack` from a `shutdown()` made on another
  thread while a change is the registered taker (read from the code, not reproduced). **Closed
  by** the change treating a refused frame read as no frame, so nothing registers and a stop made
  inside it runs as it did before SPEC-097, or by `configure()`'s and `shutdown()`'s `Raises:`
  naming the hook's exception.
  → **closed by SPEC-112** (2026-11-30), by the first closer. `_change_sink` reads its frame
  through `_lifecycle.caller_frame`, which reads a refused read (`Exception` only) as no frame:
  the change is still published, so a `shutdown()` on another thread still waits for it, but is
  never registered as the taker, so a `shutdown()` made inside it runs at once. A refused second
  read still ends the change and runs its deferred stops, matched by the operation it bound; a
  `None` frame never matches an ended operation; `_on_stack` reads a refused read as not on the
  stack. `configure()`'s and `shutdown()`'s `Raises:` are unchanged and true. Two residuals are
  open items below: an operation published with no frame and never bound, and a
  `KeyboardInterrupt` from the hook on the second read.

- ~~**`DEFAULT_CLOSER_GRACE` does not bound the live sink's close**~~ (found by SPEC-094's execution
  review, 2026-11-22; present before it, unfixed under the audit scope freeze; invariant 3).
  Invariant 3's recorded exceptions say what bounds the exit is `DEFAULT_CLOSER_GRACE`, carved
  from the shutdown budget. The grace bounds only a swapped-out sink's close, which runs on a
  daemon closer thread; the live sink's close runs inline on the thread that called
  `shutdown()`, so a slow one holds `shutdown(timeout=t)` past `t` for as long as it takes.
  Measured: a `MemorySink` subclass sleeping 5 s in `close()` made `shutdown(timeout=1.0)` take
  5.01 s, and a `GooglePubSubSink` at `overflow_timeout=6` against futures that never resolve
  took 6.06 s. **Closed by** a spec that either bounds the live sink's close by the shutdown
  budget, at the cost of a close that may outlive `shutdown()` on a thread, or corrects
  invariant 3's sentence to name only the swapped-out close, with Andrew's answer on which.
  → **closed by SPEC-112** (2026-11-30), by the second closer, on Andrew's ruling Q13 of that
  day: the live sink's close stays inline. Invariant 3's recorded exception now says
  `DEFAULT_CLOSER_GRACE` bounds only the wait for a swapped-out sink's detached close, and that
  the live sink's close is unbounded, and points at §13's *`shutdown()`'s timeout bounds the
  drain, not the sink's `close()`*; the closing-sink decision says the same. The sentence quoted
  above is the old one, kept as history.

- ~~**One value `ClickHouseSink`'s typed columns refuse costs its whole insert chunk**~~ (invariant 8;
  no spec — deferred past 1.2.0 by Andrew, 2026-11-13). A non-`str`, non-`None` value or a lone
  surrogate in a `Nullable(String)` column, or a `str`, `list` or `dict` in `duration_ms`'s
  `Nullable(Float64)`, fails the chunk's one `insert`; every event in it is counted in `failed`
  and announced. Only a direct `emit`, or a `TransformSink` rewriting a projected key, brings one.
  The measurement and the kinds: the *Out* sentence of
  `docs/decisions/event-assembly/a-destinations-refusal-is-repaired-at-the-sink-and-marked-as-assembly-marks.md`.
  **Closed by** a `column_value`-style rule in `ClickHouseSink._row` that binds or drops the one
  value as the SQLite and PostgreSQL sinks do, plus a hostile-value corpus that runs one bad event
  through every column-projecting sink against the real services, since the same defect has now
  been found in three sinks.
  → **closed by SPEC-113** (2026-11-30): FR-007 binds each projected value by its column's type,
  through two helpers in `sinks/_encode.py` that `ClickHouseSink._row` reads by `_COLUMN_TYPES`
  after building the event column. A `Nullable(String)` column takes `text_column_value`: `None`
  as `None`, a `str` as an exact `str`, anything else as its JSON text, and a string that does not
  encode as UTF-8 raises, so the encode step drops that event alone, counted and announced.
  `duration_ms` takes `float_column_value`: a `float` as itself, NaN and the infinities included,
  an `int` as its `float` or `None` on overflow, and anything else as `None`, a numeric `str` too.
  The event column keeps the original value, so nothing is marked or counted. The hostile-value
  corpus is `tests/column_corpus.py`: thirteen kinds, each one bad event between two good ones
  through a direct `emit`, over every module under `sinks/` that binds `_COLUMNS`, a roster
  derived by AST and held against a floor of `clickhouse`, `postgres` and `sqlite`. It runs
  against real ClickHouse and PostgreSQL in `tests/integration/` and in process for SQLite, and
  asked no change of the two SQL sinks. Invariant 8's exception is struck, and the event-assembly
  decision *A destination's refusal is repaired at the sink* states the rule.

- ~~**`KinesisSink`'s limits predate Kinesis's 10 MiB records**~~ (found while authoring SPEC-096,
  2026-11-16, from the live AWS pages and not measured against a stream; invariant 2's
  `dropped_oversized`). The class caps a record at 1 MiB and a `PutRecords` request at 5 MiB
  (`sinks/kinesis.py:65-66`). `PutRecords` now reads "Each record in the request can be as large as
  10 MiB, up to a limit of 10 MiB for the entire request, including partition keys", and a stream's
  record limit is its own setting, `MaxRecordSizeInKiB`, "between 1024 and 10240 KiB"
  (`UpdateMaxRecordSize`), with "The default maximum record size for existing, and newly created
  streams is set to 1 MiB" (*Handle large records*). So the 1 MiB record cap is still right for a
  stream left at its default, but every record above it is dropped and counted for a stream raised
  past it, and the 5 MiB request cap costs extra calls and loses nothing. `FirehoseSink`'s 1,000 KiB
  and 4 MiB caps (`sinks/firehose.py:65-66`) were read the same day and still match its
  `PutRecordBatch` page, which says "These limits cannot be changed". **Closed by** a spec that gives
  `KinesisSink` a record limit argument as SPEC-096 gives the SQS and SNS sinks a message limit,
  defaulting to 1 MiB, with the request cap raised to 10 MiB or kept with its reason, and the record
  limit held at or below the request cap so that no record that passes the one can fail the other.
  → **closed by SPEC-113** (2026-11-30): FR-006 gives `KinesisSink` `max_record_bytes`,
  keyword-only after `max_retries`, judged through `exact_int` and refused outside 1,048,576 to
  10,485,760 before any client is built. Each run reads its record limit (the argument, else
  `MAX_RECORD_BYTES`, capped at 10 MiB) and its request budget (the larger of `MAX_REQUEST_BYTES`
  and the record limit, capped at 10 MiB) once, so every record the limit admits fits one request.
  The request cap was **kept with its reason**: the default budget stays 5 MiB because the 10 MiB
  request figure is unmeasured, and a service still refusing a larger request would fail whole
  chunks for every default caller, so only a caller who raised the record limit past 5 MiB takes
  that risk. The oversize line names the run's limit. `FirehoseSink` is unchanged. The decision
  is *A destination limit the caller can configure is a constructor argument* in
  `docs/decisions/sink-delivery/`.

- ~~**Whether a full client queue is retried**~~ (2026-11-14 audit, finding 12's remaining clause;
  invariants 2 and 6). `KafkaSink` keeps 1.x's reading of a `produce()` that raises, a full local
  queue's `BufferError` among them: in a round where another message was produced, the refused one is
  `DROPPED`, counted in `rejected` and named when the run settles, and never retried; in a round
  where nothing was produced, the engine resends it. `docs/audits/2026-11-14-probes/sinks/probe_misc.py`,
  case 4, at `a44aa37c`: with the client's queue full after 10 of 25, 10 landed and the other 15
  were counted `dropped` with 15 lines and never retried, although a full queue is the transient
  case. A full Pub/Sub queue is not that case: the client returns a future carrying
  `FlowControlLimitError`, which `GooglePubSubSink` reads as `REJECTED` in its round (SPEC-094), so
  a batch of nothing else fails and the worker counts it. The two sinks therefore read a full client
  queue differently, because their clients report it differently, which invariant 6 records.
  **Closed by** a decision on whether a full client queue is retried, applied to both sinks.
  → **closed by SPEC-113** (2026-11-30), on Andrew's ruling Q6 of that day, that a full client
  queue is transient: FR-001 reads Kafka's `BufferError` and Pub/Sub's `FlowControlLimitError`,
  on a future or raised by `publish()`, as `RETRYABLE` in every round, so the engine resends a
  refused message after its backoff. The resend counts nothing in `resent`, since the client never
  sent the message, and one still refused when the rounds run out is counted once in `failed`
  with one line. Any other Kafka `produce()` raise and any other Pub/Sub error keep their reading.
  The two sinks now read a full queue alike, so invariant 6's known difference is struck. The
  cost, stated in the decision: a Kafka message resent after a full queue lands after later
  messages of its key that its first round produced. Decision: `docs/decisions/sink-delivery/`
  (*A delivery report is `REJECTED` only when no attempt could have written the event*).

- ~~**An injected autocommit connection breaks the database sinks' all-or-nothing write**~~ (2026-11-14
  audit, finding 15; invariants 2 and 7). `PostgresSink` commits once after every chunk of a batch
  (`sinks/postgres.py:457-468`) and `SQLiteSink` relies on `with self._conn`
  (`sinks/sqlite.py:409-412`); neither checks or documents autocommit on a connection it is handed.
  `docs/audits/2026-11-14-probes/sinks/probe_misc.py`, cases 2 and 7: on PostgreSQL, chunk 2 of 3
  failing once left 35 rows for 25 events with nothing counted; on SQLite, one row refused by the
  caller's `CHECK` left 17 distinct rows written four times each over four attempts while `failed`
  read 100. An unlikely configuration. **Closed by** refusing a connection in autocommit mode where
  it is handed over (invariant 13), or by a recorded exception that says the sinks do not support
  one.
  → **closed by SPEC-113** (2026-11-30), by Andrew's ruling Q7 of that day, which **superseded the
  item's own Closed by**: the item asked to refuse an autocommit connection where it is handed
  over, or to record an exception, and Q7 instead makes each write all-or-nothing on one, with the
  caller changing nothing. FR-003: an autocommit `PostgresSink` connection runs a round's chunks
  inside one `transaction()` block, whose exit is the `COMMIT`, and calls `_rollback()` after it
  as the other path does; for each of six failures of chunk 2 of 3 it now ends with the rows,
  `losses()` and lines of a non-autocommit connection, where it left 35 rows for 25 events.
  `SQLiteSink` runs `BEGIN`, the insert and `COMMIT` itself when `in_transaction` is exactly
  `False`, since `with conn` and `rollback()` do nothing under `isolation_level=None` and
  `autocommit=True`, and absorbs a failed `ROLLBACK` with a line; all four connection modes write
  0 rows for a batch the caller's `CHECK` refuses. The conformance pins `autocommit-postgres` and
  `autocommit-sqlite` are gone: `PostgresSink[autocommit]` reads green, and
  `SQLiteSink[autocommit]` reads `lost-but-held` and joins the `sqlite-failed-before-raise`
  departure, invariant 2's *`SQLiteSink` adds to `failed` before it raises*. Decision:
  `docs/decisions/sink-delivery/` (*A resend after a send that may have landed is counted*).

- ~~**Reply shapes beside decision A's still read as full delivery**~~ (found by SPEC-093's second diff
  review, 2026-11-22; unfixed under the audit scope freeze). SPEC-093 FR-003 made a reply that
  names no event adjudicate none of it, and kept "every other combination" as before. Two of those
  name no event either. A Kinesis or Firehose reply of `{"Records": []}` with no failed count, for
  a chunk that is not empty, reads every record `ACCEPTED`: `absent` is only `raw is None`, so the
  empty array falls through to `_batch.py:226-227`, where an absent count with nothing coded is
  delivered (measured: three records, all `ACCEPTED`, nothing counted). A `_bulk` `2xx` of
  `{"items": []}` passes `elasticsearch.py:193`'s neither-key test and reads all `ACCEPTED` at
  `:195`. Both are what only a proxy, an emulator or a broken stand-in returns, as decision A's
  shapes are. **Closed by** a spec that extends decision A's reading to an empty per-record array
  for a non-empty chunk, on both readers, with Andrew's answer on whether it is in scope.
  → **closed by SPEC-113** (2026-11-30), on Andrew's ruling Q14 of that day, which extends
  decision A to an empty per-record array: FR-004 gives `adjudicate_positional` an `empty`
  keyword, passed by `settle_positional`, so a Kinesis or Firehose chunk answered with an empty
  array is unadjudicated whatever count stands beside it, and `ElasticsearchSink._outcomes` sends
  an empty `items` to `_unadjudicated` before the `errors` test. Each is counted on
  `dropped_unadjudicated` with one line and never resent. A short array is outside Q14 and reads
  as before; it is the open item *A short per-record array, or `items` of one empty entry, still
  reads as full delivery*. Decision: *A batch reply that names no event adjudicates none of it*.

- ~~**A `RabbitMQSink` publish whose channel never opened is counted as a resend that may have
  landed**~~ (found by SPEC-093/094's rebase review, 2026-11-22; present on `295ba803`, SPEC-095;
  unfixed under the audit scope freeze; invariants 2 and 7). `_publish` reads a raise from getting
  the channel (`sinks/rabbitmq.py:504-512` at `cfa42af1`) with `reached=self._may_have_landed(err)`,
  as SPEC-095's single guard read every raise, so a `StreamLostError` from `connection.channel()`
  or `confirm_delivery()` marks the event as possibly landed although nothing was published, and
  its resend is counted in `resent` with a line. The TCP twin never marks a frame whose connection
  did not open (`SocketTransport._send_one`'s `sending` flag). Measured on a borrowed connection
  whose first `channel()` raises `StreamLostError`: one publish in all, and
  `SinkLosses(dropped=0, failed=0, resent=1)` with one resend line, with `confirm` off and on.
  `resent` is an upper bound by SPEC-095's own record, so this over-counts and loses nothing.
  **Closed by** reading a raise from getting the channel as not landed (`reached=False`), held by
  a test whose channel open raises.
  → **closed by SPEC-113** (2026-11-30): FR-005 reads any raise from `_active_channel()`, which
  covers connecting, `connection.channel()` and `confirm_delivery()`, as `reached=False`, so the
  event's resend counts nothing in `resent` and writes no line; a raise from `basic_publish` is
  read by class as before. Tests whose first `channel()` or first `confirm_delivery()` raises
  `StreamLostError` hold it, with `confirm` off and on. The resend decision's `RabbitMQSink` row
  puts the channel in its *Not marked* column.

- ~~**A FIFO group waits behind a message that will never be resent**~~ (invariant 2; found by
  SPEC-100's second diff review, 2026-11-24; present on `5d0e7f68` for `SQSSink`, before SPEC-100;
  not fixed, because the fix is a reading change to a settled decision). `_fifo.block` blocks a
  group whenever a sent entry is `not ACCEPTED and count < limit`, which includes an entry
  refused as final (`REJECTED`, a sender fault) and one left unadjudicated (`UNKNOWN`), neither of
  which is ever resent. The group's later messages then wait behind a message that will not come
  again: under `run_delivery(decline=...)`, events 10 and 11 of a twelve-event group whose first
  entry was a sender fault are counted `failed` with `0 attempt(s), held behind an earlier message
  of its FIFO group`, and without a decline they cost an extra backoff round
  (`p7_hold_final.py`, the review's probe). Identical on `SQSSink` and `SNSSink`, which share
  `block`, and consistent with the hold decision's literal wording ("neither landed nor used its
  sends"). **Closed by** the orchestrator's call to block only on a `RETRYABLE` fate, written into
  *A sink round resends only what failed, and an SQS FIFO group keeps its order*, with a test of
  the decline case on both sinks.
  → **closed by SPEC-113** (2026-11-30), on Andrew's ruling Q8 of that day, the call this item
  left to the orchestrator: FR-002 makes `_fifo.block` block a group only behind a sent entry whose
  fate is `RETRYABLE` with sends left. With a sender fault or an unreadable reply on the first
  call of a twelve-event group, both calls now go out in round one, only the final entries are
  counted, and no `held behind` line is written, on `SQSSink` and `SNSSink` alike, with or
  without a decline. Both FIFO decisions are rewritten.

- ~~**CI cannot see a hang, a platform difference or an untested line**~~ (2026-11-14 audit, finding 23;
  no invariant). At `a0f44b5f` the behavioural job runs on `ubuntu-latest` only
  (`.github/workflows/ci.yml:73`), on Python 3.12 and 3.13 (`:95`), with no `timeout-minutes`, no
  `faulthandler_timeout` or `pytest-timeout`, no repeated or soak run of the model test, no
  `ResourceWarning` raised as an error and no coverage measured although `pytest-cov` is installed;
  and the `main` ruleset requires no status check (`ci.yml:15-17`). **Decided by Andrew on
  2026-11-14:** a hang timeout with a stack dump and a nightly soak of the model test are taken. A
  macOS leg is declined, which is settled and recorded as *CI runs on Linux only: a macOS leg was
  offered and declined* (`docs/decisions/working-rules/`), so the two macOS-only defects in the
  record (`2ff9de9e`, `01fd73cd`) remain something only a developer's machine shows and that part of
  this item is not open. **Closed by** those two in the workflows and `pyproject.toml`, for the hang
  and the soak: the soak half by SPEC-099 (`.github/workflows/model-soak.yml`, every night on
  `main`) and the hang half by PR #370; the rest of this item stays open until it is decided or
  built. Coverage measurement,
  a job timeout, `ResourceWarning` as an error and a property-based sink-graph generator, whose
  `hypothesis` dependency is noted in `CLAUDE.md` before it is added, are the orchestrating
  session's plan for the arc's CI track and not his decision: that coverage is unmeasured was stated
  to him as an observation. A required status check and free-threaded builds were named by the audit
  and not decided.
  → **closed by SPEC-115** (2026-11-30), on Andrew's ruling Q11 of that day. FR-001 measures
  statement coverage of `log_foundry` on both legs of `ci.yml`'s `test` job, and so on the release
  gate, through coverage.py's `sys.monitoring` core, and reports the total in the job log and the
  step summary with no floor; the `test` job's timeout went from 20 to 30 minutes for the coverage
  run. FR-002 gives every workflow job that can carry one a job-level `timeout-minutes`, held by
  `tests/test_workflow_hygiene.py`. A required status check and free-threaded builds were declined
  by Andrew, and `ResourceWarning` as an error and a property-based sink-graph generator were not
  taken, all recorded in the working-rules decision *CI measures coverage and bounds every job; a
  required status check and free-threaded builds were declined*, which also records that a
  coverage floor awaits his ruling.
  The CI evidence is in a comment on this spec's PR, which its squash commit on `main` names.

- ~~**zizmor's `self-repository` finding is open on five workflows**~~ (no invariant: it concerns the
  workflows, not the library; recorded by SPEC-099's session on 2026-11-25, when the alert on its
  new workflow appeared on PR #423). Code scanning holds open alerts 23 to 26, opened on
  2026-09-08, and alert 29, opened on 2026-11-25 with `model-soak.yml`, one for each
  `uses: ./.github/actions/install-poetry` or `uses: ./.github/workflows/ci.yml` reference, at
  `ci.yml:131`, `integration.yml:87`, `pip-audit.yml:61`, `release.yml:14` and
  `model-soak.yml:75`. The comment above *Audit the workflows* in `.github/workflows/zizmor.yml`
  declined the finding while the action's `latest` zizmor (1.29.0) did not ship the rule, and
  called it a one-line fix once the alert appeared; the alerts have been open since 2026-09-08,
  so that comment's claim that code scanning holds zero zizmor alerts has been false since then.
  Code scanning rates the finding severity `note`, and the job does not fail on it, because
  `advanced-security` reports to code scanning and exits zero. **Closed by** a pull request that
  rewrites each of the five references to the form zizmor accepts (`uses: $/...` in zizmor
  1.32.0), or dismisses the alerts in code scanning with a written reason, and in either case
  rewrites that comment in `zizmor.yml` to say which was done. The rewrite turns two
  default-suite tests red until they accept the new form: `check_pins` in
  `tests/test_model_soak_workflow.py`, which allows only `./` or a SHA-pinned remote, and
  `_CI_CALLER_JOB` in `tests/test_python_version_roster.py`, whose pattern requires
  `./.github/workflows/ci.yml`.
  → **closed by SPEC-115** (2026-11-30), by rewriting the references rather than dismissing the
  alerts. FR-003 rewrote the five to `uses: $/.github/actions/install-poetry` (four) and
  `uses: $/.github/workflows/ci.yml` (one), and rewrote the comment in `zizmor.yml` to say so.
  `check_pins` now accepts `$/` and reports `./` as not pinned, `_CI_CALLER_JOB` matches only the
  `$/` call, and `tests/test_workflow_hygiene.py` refuses a new `./` reference in a workflow or a
  composite action. A local zizmor 1.32.0 reports `self-repository` five times at `b52cd38e` and
  none on the branch.
  The CI evidence is in a comment on this spec's PR, which its squash commit on `main` names.

- ~~**`MODULE_FLOORS`' docstring says its numbers are what each module ships, and four are below
  that**~~ (no invariant: it concerns the integration harness; found during SPEC-107, 2026-11-27;
  present on `71fb3b9c`). `tests/integration/conftest.py:375` at `71fb3b9c` reads "The numbers are
  what each module ships today, not a target." Counting `def test_` lines as SPEC-107's merge left the modules, which is
  a lower bound on what the runner collects from a module: `test_rabbitmq` is floored at 1 and
  defines four test functions (three before SPEC-107), `test_postgres` at 4 and defines nine,
  `test_kafka` at 2 and defines four, and `test_mongo` at 1 and defines three. The runner's own
  count was not taken, since the checkout this was read in lacks the extras those modules import.
  A floor below what a module ships lets that module lose tests, or have them stop being
  collected, without the floor firing. **Closed by** raising each floor to what a full run of its
  module passes, read from the runner, or rewording the sentence to say a floor may sit below it.
  → **closed by SPEC-115** (2026-11-30), by raising the floors. FR-005 set each to its module's
  passed count read from the runner's progress output, continuation lines included:
  `test_kafka` 4, `test_mongo` 3 and `test_rabbitmq` 5 from integration run 46373485816 on `main`
  (`ca654edf`), with `test_postgres` 89 and `test_clickhouse` 107 as SPEC-113 had raised them, and
  every value equal to run 46544080719 on the tree that landed as SPEC-113. The docstring now says each number is what its module passed in a full
  run when the floor was last raised, which a new test does not make false, and two default-suite
  tests in `tests/test_sink_integration_roster.py` show the check firing one test short of each
  floor and silent at it.
  The CI evidence is in a comment on this spec's PR, which its squash commit on `main` names.

- ~~**`tests/test_http_rounds.py`'s `_unadjudicated_writers` recognises a count of
  `dropped_unadjudicated` only when the counter's name is a positional argument**~~ (no
  invariant: a structural roster over where code sits; no spec; found while SPEC-106 was
  completed). Its docstring says it names every place in the HTTP family's modules that counts
  or stores `dropped_unadjudicated`, but its `count` predicate reads `node.args` alone, so a
  call spelt `count(self, name="dropped_unadjudicated", ...)` is not named: planting
  `run_context().count(self, name="dropped_unadjudicated", n=1)` in
  `HoneycombSink._outcomes` at `0af1a70a`, SPEC-106's last code commit, leaves that function out of
  the derived list, where the positional spelling planted at the same place is named. The
  keyword spelling is covered today by `tests/test_settlement_shape_roster.py`, whose
  `counts_unadjudicated` reads positional arguments and keywords over every module under
  `sinks/` and refuses a count outside `lose_unadjudicated`. **Closed by** the older predicate
  reading the keyword spelling too, with a planted case for it in
  `test_the_unadjudicated_roster_names_a_planted_writer`.
  → **closed by SPEC-115** (2026-11-30): FR-006 made `_unadjudicated_writers` take its predicate
  and its walk from `tests/test_settlement_shape_roster.py`, `counts_unadjudicated` and
  `functions`, so it reads the counter's name by position or keyword and walks every function at
  module level or in a class body, `async def` included. Three planted cases, the keyword
  spelling, an `async def` method and a module-level function, each failed against the old walk
  and pass now.
  The CI evidence is in a comment on this spec's PR, which its squash commit on `main` names.

- ~~**`NATSSink`'s float timeouts are forwarded to the driver unchecked**~~ (SPEC-066, found while
  closing the int doors; invariant 13). `connect_timeout`, `reconnect_time_wait` and
  `drain_timeout` go into `nats.connect(**supplied)` exactly as given whenever they are not
  `None` — no type check and no value check — so a `nan`, `inf` or a negative reaches `nats-py`
  from the constructor. SPEC-061 also reads `drain_timeout` for the sink's own close deadline,
  through `usable_timeout`, so a non-number there now raises that comparison's unnamed `TypeError`
  at construction, while the driver still receives it unjudged. They are float doors, not the int
  doors SPEC-066 closed, and `nats.py` was being rewritten by SPEC-061 while SPEC-066 was built,
  so SPEC-066 changed only `max_reconnect_attempts` there. **Closed by** judging each by the
  sink-delivery rule — refused if no value of that kind has a working configuration to protect,
  floored through `usable_timeout` if one does.
  → **closed by SPEC-118** (2026-12-01): FR-004 judges each where it is written, by what the
  driver did with each value against a real server, a refused port and a silent listener (M1 in
  `spec-118-measurements.md`). A non-number for any of the three is a `TypeError` through
  `exact_seconds`. A `connect_timeout` of `0`, a negative or `nan` is refused with `ValueError`,
  since none connected and a `nan` killed the loop thread on macOS; `inf` or a value above
  `threading.TIMEOUT_MAX` is floored and not forwarded. A negative or `nan` `reconnect_time_wait`
  is floored to the `0` it already behaved as, and forwarded; an unbounded one is floored. A
  `drain_timeout` that `usable_timeout` replaces is no longer forwarded. Each is judged before
  `refuse_with_injected` and before any loop, thread or client exists. Recorded in the
  sink-delivery decision *A bad argument is floored if it works and refused if it is already
  broken; a new one is refused*; `tests/test_sinks_nats.py` holds each judgement.

- ~~**A `float` timeout too large for a socket constructs and fails every `emit`**~~ (SPEC-066
  second diff review, found while closing the int doors; invariant 13). `_retry.require_timeout`
  accepts any positive finite number, and `socket.settimeout` raises `OverflowError` above about
  `9.2e9` seconds (the platform's `PyTime_t`), so `HTTPSink(timeout=1e10)` constructs and no
  `emit` can deliver. ~~Its `emit` raises that `OverflowError` uncounted — not an `OSError`, so the
  retry guard never sees it.~~ Since SPEC-070 FR-001 the HTTP family catches it — since SPEC-073
  in `HTTPSink._exchange`, the one classification the round and `_send` share — counts the
  request in `failed` at its one attempt with a `connection error, OverflowError` line and raises
  `SinkDeliveryError`, every `emit` (*A sink declares what it retries, and anything else fails at
  once*); the value still never delivers, so the item stays open. It is a `float` door of SPEC-049's, not an `int` door, so SPEC-066 did not change it.
  **Closed by** an upper bound in `require_timeout` at what the socket accepts, refused rather
  than floored if no value above it delivers — once the bound and its message are settled.
  → **closed by SPEC-118** (2026-12-01), under Andrew's ruling of that day: FR-005 bounds
  `require_timeout` at `threading.TIMEOUT_MAX` on every caller, with no exemption, refusing a
  value above it with `ValueError` (`<owner> <name> must be at most threading.TIMEOUT_MAX
  (9223372036.0) seconds, not <value>`) before any client, socket or connection is built, and
  FR-006 floors such a value to the caller's default through `usable_timeout`, as `inf` is, and
  caps `NATSSink._run`'s thread wait at the bound. The "about `9.2e9`" above was measured as
  `PyTime_t`'s range, 9223372036.854775807 s (M2); the bound is Python's published
  `threading.TIMEOUT_MAX`, 0.85 s below it. Four arguments that delivered with `1e10`,
  `RabbitMQSink`'s three timeouts and the UDP `SocketTransport.timeout`, are now refused, an
  approved exception to invariant 10. Recorded in the same decision;
  `tests/test_sink_retry.py`'s census derives every `require_timeout` caller from the AST.

- ~~**`AzureEventHubsSink` and `NATSSink` each close a client the caller passed in, against the
  README's *Ownership* sentence**~~ (found while SPEC-107 was authored and built, 2026-11-27; present
  on `71fb3b9c`, before SPEC-107, which changed neither sink; recorded and not fixed; no invariant:
  invariant 5 is about the library closing a sink, not about what a sink's own release does to a
  client inside it). `README.md:645` says of every sink that "an injected one is left open for you
  to manage". Line numbers are at `71fb3b9c`. `AzureEventHubsSink._release`
  (`sinks/eventhubs.py:439`) calls `self.producer.close()` (`:454`) under no ownership test, the
  class keeps no ownership flag, and `tests/test_sinks_eventhubs.py::test_close_closes_producer`
  builds the sink with `producer=` and asserts the producer closed, as SPEC-010 FR-009's "`close()`
  closes the producer" has it. `NATSSink` closes an injected client by design:
  `_close_on_loop` reads the client's `close` (`sinks/nats.py:1735`) whoever built the client,
  `_owns_client` being read only for the probe (`:1370`); `close`'s docstring says an injected
  client's "subscriptions are closed rather than drained"; SPEC-061 FR-004 AC-10 asks for it; and
  `tests/test_sinks_nats_liveness.py::test_an_injected_client_is_closed_under_the_deadline_and_never_flushed_or_drained`
  pins it. The Redis pair, `ClickHouseSink`, `MongoDBSink`, `PostgresSink` and `SQLiteSink` leave
  an injected client or connection open, and since SPEC-107 `RabbitMQSink` does
  (`docs/decisions/sink-lifecycle/rabbitmqsink-closes-the-channel-it-opened-and-never-a-connection-it-was-handed.md`,
  which speaks for that sink alone). The other sinks that take an injected `client=`, `producer=`,
  `stream=` or `opener=` were not read for this item. ~~Whether these two sinks change or the
  README's universal wording does is a product call that has not been made.~~ **Closed by** a
  ruling on whether these two sinks go on closing a client they were handed, the sink or README
  change that ruling asks for, and then a roster derived from the sinks that asserts what the
  ruling says of every injected client, which SPEC-107 deliberately did not build
  because it would have ruled on sinks that spec did not change.
  **The README names the two since the 1.3.0 release preparation** (2026-11-29, Andrew's
  decision; no sink changed). Its *Ownership* rule for an injected resource now reads "It
  leaves an injected one open for you to manage, except that `AzureEventHubsSink` closes a
  `producer=` you passed in, and `NATSSink` closes a `client=` you passed in, without flushing
  or draining it first", "It" being a sink's own `close()`, and the 1.3.0 notes say the same
  under *Known gaps* and in SPEC-107's entry. So the README no longer contradicts the code, and
  this item's lead describes it as it was filed. For that sentence the other sinks were read, at
  `a03c1fa9`, from each sink's `close`
  and release bodies and a search of `src/log_foundry/sinks/` for a call that closes, stops,
  disconnects or releases what the sink was handed, and not run: `ClickHouseSink`,
  `MongoDBSink`, `PostgresSink`, `SQLiteSink`, the Redis pair and `RabbitMQSink` close it only
  under an ownership flag, the two SQL sinks committing on it first; the AWS sinks,
  `GooglePubSubSink`, `HTTPSink` with the sinks built on it, and `LoggingSink` close nothing
  they were handed; and `KafkaSink`, `SentrySink` and the stream sinks flush what they were
  handed and do not close it. **The sentence's first half was too broad as well, and the same
  preparation qualified it.** It said a resource the sink opens itself is closed on
  `shutdown()`, and six sinks build a client they never close; it now excepts them: "except
  that the four AWS sinks and `GooglePubSubSink` never close the client they build, and
  `KafkaSink` flushes the producer it builds without closing it". The bullet now speaks only
  of what a sink's own `close()` does, and leaves when the library calls it to the
  *`configure(...)`* paragraph, since a sink that never receives an event may not be closed at
  all (the item *A sink that never receives an event is closed in some orders of calls and left unclosed in
  others*, now under *Resolved*: since SPEC-112 such a sink is closed at exit). Read at `a03c1fa9`, and run in the first diff review with a
  recording client for each sink, owned and injected, which agreed:
  each builds its client in `__init__` when none is passed (`sinks/sqs.py:211`, `sns.py:200`,
  `kinesis.py:96`, `firehose.py:93`, `pubsub.py:173`, `kafka.py:332`); the four AWS `close`
  methods have no body but a docstring, `GooglePubSubSink.close` waits for its unconfirmed
  publishes and `KafkaSink.close` flushes the producer; none of the six has a base class or a
  finalizer, and none of the six modules holds a `.close()`, `.stop()` or `.shutdown(` call.
  `SentrySink` is not named there because it builds no client: it imports `sentry_sdk` and
  flushes it, and `HTTPSink` holds no connection between requests. **The
  ruling is still open**: whether these two sinks should
  leave an injected client open, as `RabbitMQSink` now does, has not been decided, and this
  item stays open for it and for the roster.
  → **closed by SPEC-118** (2026-12-01), on Andrew's ruling Q10 of 2026-11-30 that both sinks
  leave an injected client open. FR-001: `AzureEventHubsSink._release` closes the producer only
  under `_owns_producer`, and `NATSSink._close_on_loop` runs `client.close()` only for a client
  it connected, so the sink makes no call on an injected client at close while it still settles
  its tasks, stops its loop and joins its thread. With a real client connected on the caller's
  loop, the old close lost a core event still in the client's buffer, uncounted (M5);
  `tests/integration/test_nats.py`'s injected-client test holds that against a real server.
  FR-002 built the roster: `tests/test_injected_ownership_roster.py` derives every constructor
  argument that hands a sink an object and checks each injected resource by behaviour, failing
  closed on one it cannot classify. The README's *Ownership* sentence lost its two exceptions.
  Decision: *A sink's own `close()` leaves an injected client open, and a roster derived from the
  constructors holds every sink to it* (`docs/decisions/sink-lifecycle/`). What the library's
  exit does with such a sink is a new item under *Open*, "The exit still treats
  `AzureEventHubsSink` and `NATSSink` over an injected client as the caller's own…".

- ~~**`RabbitMQSink.close()` in a forked child closes the channel and the owned connection it
  inherited**~~ (invariant 12; SPEC-107, Out of Scope, 2026-11-27; present before SPEC-107, which
  left it as it was for the channel and an owned connection; read from the code as SPEC-107's merge left it,
  not run). The library never closes an inherited sink in a child, because `_lifecycle.releasable`
  refuses it, so this is the call a caller makes directly. `sinks/rabbitmq.py` reads no pid:
  `close` (`:444`) hands `_release` to the guard (`:463`), and `ClosedGuard.close` in a child
  adopts its state, turns an inherited `CLOSING` back to `OPEN` and runs the release unless the
  parent had already closed the sink. The release then closes the channel and, when the sink
  opened it, the connection, both over a socket the parent still uses. `NATSSink.close`
  (`sinks/nats.py:1662`) and `SQLiteSink.close` (`sinks/sqlite.py:436`) compare the pid first and
  return having touched nothing. Since SPEC-107 a borrowed connection is left open in a child as
  in the parent. SPEC-107's second diff reviewer ran it once on macOS against a real broker with
  `pika` 1.4.4, on a borrowed connection with `confirm` off and on, and after a child's direct
  `close()` the parent kept publishing and reading, before SPEC-107 and after it; an owned
  connection and Linux were not measured. **Closed by** a
  decision on what a caller's `close()` of this sink does in a child, and if it is to touch
  nothing, a pid comparison before the guard as the two siblings have, held by a test under a
  real `os.fork`.
  → **closed by SPEC-118** (2026-12-01): FR-003, on the coordinator's ruling in its plan review
  that a process sends close frames only on a connection it opened itself. `RabbitMQSink` records
  `_conn_pid` at construction and whenever `_active_channel` opens a connection; `close()` returns
  before the guard in any other process, and `_reset`, which a child also ran after a failed
  publish or probe, drops its references there without closing. A child that reconnected closes
  its own connection normally. Measured on Linux against a real broker (M4), where macOS showed no
  harm: on a borrowed connection the parent's next unconfirmed publish was lost uncounted, and on
  an owned one the parent's next `emit` hung. `tests/test_sinks_rabbitmq_fork.py` holds it under a
  real `os.fork`, and `tests/integration/test_rabbitmq.py`'s forked-child test against a real
  broker, whose criterion reddens only on Linux and so settles on the spec's PR integration run.
  Recorded in the RabbitMQ ownership decision (`docs/decisions/sink-lifecycle/`), whose *What this
  does not settle* paragraph is retired.

- ~~**A timed-out JetStream publish is not retried, and cannot safely be**~~ (SPEC-047, Out of Scope).
  A lost ack is indistinguishable from a lost publish, so re-sending duplicates whatever landed
  (SPEC-018's rule). **Closed by** setting a `Nats-Msg-Id` header per event so the server
  deduplicates, which makes a retry safe and is its own spec. Since SPEC-061 the same "no ack"
  is treated two ways depending on how the wait ended: an ack wait that expires (every one the
  budget caps does, inside the sink's own wait) raises and its batch can be retried by the
  worker when nothing else in it landed, while a publish the driver never returns from is
  abandoned and counted, never retried (`docs/invariants.md`, invariant 2's recorded
  exception). The same header closes both. Since SPEC-102 the resend of a raised publish reaches
  further: a round that resends a batch's unattempted tail and publishes nothing is answered whole,
  like any round that publishes nothing, so a publish that raised in it, in either mode, is resent
  by the next round and counted in `failed` once per round it raised in. Before SPEC-102 that could
  happen only in a batch's first round. For a JetStream ack wait that expired it is the duplicating
  half of this item, since the server may have persisted the event; for any other raise, a
  deterministic one such as nats-py's `MaxPayloadError` or `OutboundBufferLimitError` included, it
  is an over-count of `failed` only, which the event ledger counts once (invariant 2's NATS
  exception). The header closes the first; the second is 1.x's own per-call count.
  → **closed by SPEC-114 FR-001 and FR-002**: every JetStream publish of an event whose `log_id`
  is an exact, non-empty `str` carries `Nats-Msg-Id` `<subject>:<log_id>` (the subject since
  Andrew's amendment of 2026-11-30, as JetStream de-duplicates per stream), so the server discards a
  second copy inside its stream's `duplicate_window` (120 s by default, SPEC-114's M2). In a round
  that published something, such a publish whose ack wait expired or that was abandoned is
  answered `RETRYABLE`, marked with `RunContext.may_have_landed` and resent by the run's later
  rounds, each resend counted in `resent` and announced; in a round that published nothing, a
  keyed publish that raised from the driver is marked too, unless `_classify.may_have_landed`
  clears its exception. The asymmetry is gone for a keyed event and stays for a core publish and
  for an event with no usable `log_id`. The sink stays undeclared idempotent, because at an
  uncapped `publish_timeout` the default window does not cover every resend. A keyed batch whose
  only publish was abandoned, under a stall that outlasts its rounds, now fails where it settled,
  a 1.x change. The conformance pin `jetstream-ack-lost` is retired, and
  `tests/integration/test_nats.py` finds one message in the stream after a resend. Decisions:
  `docs/decisions/sink-delivery/` (*A resend after a send that may have landed is counted…*, *No
  shipped sink declares itself idempotent* and *An event a NATS round never handed to the driver is
  resendable*).

- ~~**A JetStream `NATSSink` backlog batch whose delivery outlasts the worker's rounds still loses
  its tail**~~ (SPEC-102 FR-005; invariant 2). Since SPEC-102 an event a round's deadline left
  unattempted beside a published one is resent by the worker's later rounds, so a backlog batch is
  delivered as long as its delivery fits in `max_retries + 1` rounds, four at the default, of one
  `publish_timeout` each. SPEC-090 sizes such a batch to about half a flush interval at the rate it
  measured, 0.5 s at the default, so at a 0.2 s budget the rounds give 0.8 s against 0.5 s; a run
  whose delivery slows by more than that margin between measuring and sending, as under CPU
  starvation, loses the tail past its last round, counted in `failed` and named by that round's
  `NATSSink publish_timeout` line, never silent.
  `docs/audits/2026-11-14-probes/core-pipeline/spec090_nats_ack_backlog.py 0.002 200 0.2` (a 2 ms
  ack, 200 spans, a 0.2 s budget), on 3.13.1: 19 of 20 runs at `b35ad63a` and `06b7ff41` acked 400
  of 400, with `sink.failed` 2 to 4, equal in each to its `JetStream publish abandoned` lines, and no
  `publish_timeout` line; the twentieth acked 361 in 10 `deliver` calls, with `sink.failed` 42,
  three abandoned lines and one `lost 39 event(s); NATSSink publish_timeout 0.2s` line. The diff
  review ran an instrumented copy 60 times at `1823bbe1` at load averages of 24 to 38: 58 acked 400.
  One acked 382, with `sink.failed` 19, one abandoned line and `lost 13` and `lost 5`
  `publish_timeout` lines, its rounds taking 0.237 to 0.394 s against the 0.2 s budget. The other
  acked 399 with `sink.failed` 3, three abandoned lines and no `publish_timeout` line: its last
  batch's abandoned publish was still pending when the process exited, counted and named as
  unconfirmed. On 3.12.12 at `b35ad63a`, 3 of 3 acked 400, `failed` 2 or 3. At the default 10 s
  budget the rounds give 40 s against 0.5 s, and the probe acked 400 of 400 with `failed` 0 on both
  interpreters. **Closed by** the batch-size target, for a sink that bounds a whole call by one
  budget, also respecting `(max_retries + 1) × publish_timeout`, or by the worker sizing a batch
  from the sink's declared per-call budget; that either closes it is unmeasured.
  → **closed by SPEC-114 FR-006**: the worker caps a batch's size target at `rate × budget / 2`
  for a sink that declares a per-call budget under the private `_log_foundry_call_budget`, which
  `NATSSink` declares as its `publish_timeout` and `FilteringSink` and `TransformSink` forward, so
  a batch fits half of one round at the rate just measured. SPEC-114's P3
  (`spec114_p3_backlog.py`, a 2 ms ack, 200 spans, a 0.15 s budget, 20 runs a cell under 20 to 40
  busy loops on 10 cores): SPEC-090's rule lost a tail in 4, 0 and 10 of 20 runs across three
  sets, and the cap in 0 of 20, at no cost in total time. At the defaults the cap never binds.
  `MultiSink` and `configure(sink_factory=)` are not capped; through them the worker calls `emit`,
  whose further round (FR-005) resends the tail instead. Decision: `docs/decisions/pipeline/` (*A
  backlog drains in larger batches, and capacity is not a setting*).

- ~~**An owned core `NATSSink` whose abandoned publish leaves its buffer undrained refuses at once,
  through the PING latch, every caller that arrives after the abandoning round returned**~~ (found
  while drafting SPEC-104, 2026-11-17; invariants 2 and 6; read from the code at `61b942c0`, not
  measured). For a core client the sink connected itself, a round that abandoned a publish goes on
  to confirm the batch (`_round_on_loop`, `src/log_foundry/sinks/nats.py:1127-1128`). In the common
  shape, a pending buffer above 2 MiB behind an earlier blocked drain, the buffer cannot have
  drained by the deadline, and `_confirm` (`:1369`) leaves a probe behind dated from the start of
  that round, `deadline - publish_timeout`, which makes `_latched` hold for the very next caller.
  When the driver's flusher is itself blocked writing the forced batch, nats-py has already zeroed
  `_pending_data_size` before `transport.drain()`, so `_drained` can read zero and no such probe is
  left. SPEC-061's diff review chose that dating so a silent server costs one caller one budget. A
  caller queued on the lock behind the abandoning round does wait for the abandoned publish under
  SPEC-104, since the PING latch is read before the lock only; one arriving after that round
  returned is refused at once, so in the common shape an owned core client keeps most of today's
  loss under the same transient stall, where an owned JetStream client and every injected client do
  not: the twin path does not keep the same promise. **Closed by** a spec that measures, against a
  real server whose peer stops reading for a little longer than one budget, whether a left-behind
  probe should age from when it was sent rather than from the start of the round, which reverses
  that review's finding, or records the asymmetry here and in invariant 6 as a trade.
  → **closed by SPEC-114 FR-004**: the probe `_confirm` leaves behind is dated from when it is
  sent, so a caller within one `publish_timeout` of that send reuses it, waits for at most the rest
  of the window, and publishes if the server answers; one after the window is refused at once, as
  before. That reverses SPEC-061's diff-review dating for this probe, as SPEC-104 reversed it for
  the abandoned-publish latch, so every latch ages from the instant its evidence was left.
  SPEC-114's M1, against a real server whose peer stopped reading (`docker pause`), on 3.12.12, an
  owned core sink at a 1.0 s budget and 900 events: a 1.2 s stall lost 163 to 173 events under the
  old dating and none under send-time dating, three runs each; a 5.0 s stall cost the next caller
  one extra wait of about 0.99 s. The shape does not reproduce on 3.13.1. On the orphan path the
  caller that meets such a probe now waits on the application's thread, invariant 4's recorded
  exception. Decision: `docs/decisions/sink-lifecycle/` (*A driver's liveness flag is not
  evidence*).

- ~~**A `NATSSink` under `MultiSink`, or under any wrapper that calls its `emit`, gets no resend of
  the tail a stalled round left unattempted**~~ (found by SPEC-104's second diff review, 2026-11-18;
  invariants 2 and 6; read at `1dc174fb`). `NATSSink` takes no `max_retries`, so its `emit` runs
  one round (`emit_via_deliver`, `src/log_foundry/sinks/nats.py:773`; every line cited in this
  item is at `1dc174fb`), and `MultiSink` never offers `deliver` and calls each child's `emit`
  (`src/log_foundry/sinks/multi.py:150`). SPEC-102's resend of an event a round's deadline left
  unattempted runs in the worker's later rounds, so it never reaches this path: the tail behind a
  publish that outlasted the budget is counted in `failed` and announced on a `NATSSink
  publish_timeout` line, never resent. SPEC-102 recorded the path as unchanged, in its twin-path
  paragraph, and no item tracked the loss. Before SPEC-104 the latch hid it, refusing every later
  round as well. `docs/audits/2026-11-14-probes/core-pipeline/spec104_nats_twin_paths.py multi
  steady young` and `multi exit young` (an injected JetStream double, a 0.4 s budget, one publish
  taking 0.6 s, 200 events in 100 spans, `batch_size` 50): at `1dc174fb` the `NATSSink` received 0
  of 200 in the steady drain and 1 at the stop; on SPEC-104's tree 151 and 102, with `lost 49
  event(s); NATSSink publish_timeout 0.4s` and `lost 98 event(s); NATSSink publish_timeout 0.4s`,
  each beside the abandoned publish's own unconfirmed line. The `bare`, `filter` and `transform`
  runs lost only that publish's own event in both phases. `MultiSink` already runs an engine
  child's rounds inside its one `emit` (SPEC-075 FR-004); a `NATSSink` child makes one only because
  it takes no `max_retries`. **Closed by** `NATSSink.emit` running a further round for a tail its
  round left unattempted, which changes 1.x's one-round `emit` and its one-`publish_timeout` cost,
  so the closing spec weighs it against the exit drain's prediction; not designed.
  → **closed by SPEC-114 FR-005**: `NATSSink.emit` runs at most one further round, with no wait,
  when its first round published something and left events `RETRYABLE`, through a private flag
  the round sets on the run context that only `emit_via_deliver`'s run reads; the worker's and the
  orphan path's runs are unchanged. SPEC-114's P2 (`spec114_p2_tail.py`, this item's shape, three
  runs a cell): under `MultiSink` the `NATSSink` received 200 of 200 in every run, where it had
  received 151 in the steady drain and 102 at the stop, and `emit`'s longest call rose from 0.40 s
  to 0.66 to 0.80 s. So `emit` can take two `publish_timeout`s, about three when it queues on the
  lock, which invariant 4 records, and under `MultiSink` an exit can overrun the `shutdown()`
  budget by up to four, which invariant 3 records. `tests/test_multi_engine_children.py` ports
  `multi steady young` and `multi exit young`. Decision: `docs/decisions/sink-delivery/` (*An event
  a NATS round never handed to the driver is resendable*).

- ~~**A round whose wait for an abandoned publish ends in the last milliseconds of its deadline
  publishes into the sliver left, so its next healthy publish is abandoned too**~~ (found by
  SPEC-104's second diff review, 2026-11-18; invariants 2 and 3). Cited by symbol, because
  SPEC-104's code is not yet on `main` as this is written. `_await_stuck` waits until the abandoned
  publish finishes or its window ends, and that end falls inside the waiting call's own deadline;
  SPEC-104 FR-002 accepted that the call then goes on with what remains of that deadline, which
  may be nothing. So when the publish finishes a few milliseconds before the deadline,
  `_round_on_loop` calls `_publish_all` with that much left, and its first publish, healthy, is
  abandoned at the deadline: counted unconfirmed in `sink_lost`, announced on a `lost 1 event(s);
  NATSSink unconfirmed, JetStream publish abandoned` line, and arming a new latch for the next
  caller. In the review's emulation (an injected JetStream double, a 0.4 s budget, the first
  publish taking 1.995 budgets; `docs/audits/2026-11-14-probes/core-pipeline/`
  `spec104_nats_twin_paths.py bare steady 1.995`), `sink_lost` read 2 and two such lines
  were written, yet the double received 200 of 200; it happened at 1.98 and 2.0 budgets too.
  Against a real `nats-py` the sliver costs more: `_driver_timeout` hands the driver about half of
  a remainder that small, so the ack wait expires and raises inside it, and the event is resent,
  which a server that persisted the first publish stores twice. That is the duplicating half of
  *A timed-out JetStream publish is not retried, and cannot safely be*, reachable in this shape.
  **Closed by** a floor before `_publish_all`: a round left with less than a minimum after the wait
  is refused whole, `RETRYABLE` and nothing published, so the worker resends the batch in its next
  round rather than publishing into the sliver; the floor's value, and whether `_flush_on_loop`
  takes it too, are the closing spec's to measure. SPEC-104 did not build it because FR-002
  accepted the remainder as it is and its scope sends new work here.
  → **closed by SPEC-114 FR-003**: `RESUME_FLOOR = 0.25`. When the wait for an abandoned publish
  ends with it finished and less than a quarter of the call's `publish_timeout` left, a round is
  refused whole, `RETRYABLE`, nothing published and no counter moved, and the worker's next round
  resends the batch with a fresh budget; `_flush_on_loop` takes the same floor and raises without
  calling the client's flush or `_confirm`, so it leaves no probe and arms no latch. SPEC-114's P1
  (`spec114_p1_grid.sh`, a 0.4 s budget, the first publish taking 1.9 to 2.0 budgets, three runs a
  cell): a second, false abandoned line in 14 of 15 runs with no floor, 6 at 0.05 of the budget, 2
  at 0.1 and 0 at 0.25; M3, against a real server, a healthy round after the wait cost about 1 ms
  at the median and 108 ms at worst. The resend this item names as duplicating is, since FR-002,
  marked and counted, and the server discards the copy inside its window. Decision:
  `docs/decisions/sink-lifecycle/` (*A driver's liveness flag is not evidence*).

- ~~**Five sink modules' docstrings still describe a sink's stop signal as the worker's own event**~~
  (SPEC-098's build; invariant 10's text, not its behaviour). `logstash.py`, `filtering.py`,
  `multi.py`, `transform.py` and `sentry.py` say in their forwarding docstrings and `Args:` that
  the signal is the worker's own shutdown event; since SPEC-098 it is the wrapper's own event, which
  every stop sets. The sites are `logstash.py:109,368`, `filtering.py:73,381`, `multi.py:169,195`,
  `transform.py:165,497` and `sentry.py:338,361`. SPEC-098 rewrote the helpers' docstrings
  (`sinks/_wrapper.py`, `sinks/_retry.py`, `sinks/base.py`) and left these five alone because two
  sessions of the sinks lane were editing those modules (scope freeze, plan ruling on §2.6). Two
  more sites outside the files SPEC-098 touches say the same of the fork repair:
  `_fork.py:632-633` (`_fresh_primitive`) and `_fork.py:793-794` (`_Repair`), which say a sink's
  `log_foundry_stop_signal` *is* the worker's `_stop`; since SPEC-098 it is the sink's own event,
  kept in the walk's memo by the stop-signal seed. **Closed by** a one-line rewrite of each, in
  the sinks lane or after it.
  → **closed by SPEC-111** (2026-11-30): FR-001 rewrote every docstring in `src/` that called a
  sink's stop signal the worker's event, twelve sites at `dfda73c4` by a whitespace-normalised
  phrase sweep and none after it: the `Attributes:` line, the forwarding docstring and the
  `signal:` argument of `LogstashSink`, `FilteringSink` and `TransformSink`, the
  `log_foundry_stop_signal` property and the `signal:` argument of `MultiSink` and `SentrySink`,
  and `_fork.py`'s `_fresh_primitive` and `_Repair`. Each now names the sink's or the wrapper's
  own event, which every stop sets and a reinstall clears, and the two `_fork.py` docstrings say
  why the memo is load-bearing without the false identity. A wider `ast` population, every
  docstring naming both a stop signal and the worker, was read in full; the delivery doc says what
  was left and why.

- ~~**`shutdown()`'s not-decided line says the sink a change installs may be left open where that
  change, withheld, armed nothing and the sink is already closed**~~ (found by SPEC-108's second diff
  review; invariant 11; on `main` before SPEC-108 too). `_announce_unsettled` writes "shutdown()
  could not wait for a sink change in flight to take effect; the sink it installs may be left open
  until the process exits" for any change the call gave up waiting on that had not decided by its
  last take. Where that take took the installed sink and saw the worker the change retargets
  retired, SPEC-108's keyed withhold arms nothing and the sink is already closed, so the line says
  what did not happen. The review saw the line by running
  `test_a_retarget_answering_fenced_after_an_expired_wait_closes_the_sink_once` with `-s`. It is
  printed on SPEC-108's branch, where B is closed once, and on `0e96628a`, where B is closed twice.
  **Closed by** a line that reads `_Operation.withheld_saw` at the last take and is suppressed or
  reworded there. That changes a caller-visible diagnostic, so it is a spec of its own, not
  SPEC-108's.
  → **closed by SPEC-111** (2026-11-30), by rewording rather than suppressing, on Andrew's ruling
  of that day. `_announce_unsettled` now reads each unsettled swap under `_state._lock`, after an
  early return when there is none, and a swap that a take withheld, whose marking take saw the
  worker retired and whose installed sink the record no longer owes gets a second line: "shutdown()
  could not wait for a sink change in flight to take effect; the sink that change installs was
  taken for closing; a sink the change keeps from the one it replaces may be left open until
  exit", 199 characters, within `_diag._MAX_DETAIL`. Every other swap keeps the old line byte for
  byte; one call writes at most one of each, old first. It says "taken for closing" because the
  announce runs before the graced wait, so the close may still be running, and names no actor
  because the marks outlive the take that made them. Suppression was rejected because
  its spec review reproduced a true line it hid: a take marks the change before it passes the sink
  over, so a put-back sink is still owed. The narrower orders in which either line can still
  overstate are the open item *`shutdown()`'s two not-decided lines can each still overstate*. The
  pipeline decision states both lines, and
  `docs/release-notes/v1.3.2.md` records the change.

- ~~**Four delivery docs still carry an "Owed until the PR's CI is green" line that nobody struck**~~
  (2026-11-14 audit, raised by the history frame and unverified; no invariant).
  `docs/spec-delivery/SPEC-067-total-inbound-trace-context.md:73`,
  `SPEC-069-encoding-and-driver-errors.md:71`, `SPEC-070-retry-classification.md:69` and
  `SPEC-080-trace-intake-by-real-type.md:57` each name acceptance criteria that could not settle
  before their push. Neither the frame nor the audit checked whether any of them settled on the
  green run, so each line is either a stale sentence or a criterion nobody ever confirmed, and which
  it is has not been established. **Closed by** reading the CI and Integration runs of the pull
  request that landed each spec (#294, #307, #308 and #299 in that order), and for each line
  striking it with the run that settled it, or filing here what did not settle.
  → **closed by SPEC-111** (2026-11-30): FR-005 read every "Owed until the PR's CI" line in
  `docs/spec-delivery/`, these four and three more (SPEC-092, SPEC-093 and SPEC-095), against
  the runs on each landing PR's head commit and the skip conditions in that commit's tree. Six
  are struck, each with its run id and head SHA: SPEC-067, SPEC-069, SPEC-070, SPEC-080, SPEC-093
  and SPEC-095. SPEC-092's could not settle, because no `integration.yml` run exists on its PR's
  head commit, and it is filed as the open item *SPEC-092's owed conformance run never ran on the
  PR's head commit*.

- ~~**Three comments give a suite time that CI may no longer show**~~ (2026-11-14 audit, raised by the
  verification frame and unverified here; no invariant). `.github/workflows/ci.yml:131` says the
  pytest step fell to about 49 s, `:108` reasons from that figure, and `pyproject.toml`'s comments
  give 34.8 s at 1,899 tests (`:137`, `:208-211`). The frame read 141 to 143 s for that step on both
  legs of one run at `a0f44b5f`, through `gh`, and nobody repeated the reading. Those numbers are
  the stated reasoning for the worker count, so a stale one misleads whoever tunes it next. **Closed
  by** the arc's CI track timing the step when it edits those files, which is what verifying it
  takes, and then anchoring each number to a commit or deleting it, as
  `docs/process/completion-ritual.md` asks of a volatile number.
  → **closed by SPEC-111** (2026-11-30), by anchoring or deleting each figure rather than by
  timing the step again: an anchor a reader can re-measure from is what
  `docs/process/completion-ritual.md` asks of a volatile number, and it replaces this item's
  original close. FR-006 anchored every measured time in the comments of `.github/workflows/ci.yml`
  and `pyproject.toml` to `e565e221`, to `76db0f17` (PR #190) or to run 33558952018 (PR #187's
  CI), each to the record that states the figure, and deleted the two that none states: "~155 s a
  leg" and the derived "98 s". The `e565e22` anchor that stood beside "34.8 s at `-n 12 --dist
  worksteal`" was wrong for that half of the pair; the pair is now "133.4 s -> 34.8 s" at
  `76db0f17`, and the worker-count table names that commit. Only comment lines changed.

- ~~**`SQSSink`'s class docstring lists none of its three FIFO attributes**~~ (found by SPEC-100's
  completion ritual, 2026-11-24; present on `5d0e7f68`, before SPEC-100; unfixed under the audit
  scope freeze; it serves no invariant, since the rule is CLAUDE.md's docstring convention). `SQSSink.__init__` stores `fifo`, `message_group_id` and
  `message_deduplication_id` as public attributes, and the class docstring's `Attributes:` names
  `MAX_BYTES`, `max_message_bytes`, `log_foundry_counters`, `dropped_oversized` and
  `dropped_unadjudicated` only, while `SNSSink`'s, written by SPEC-100, lists the three. CLAUDE.md
  asks a class for `Attributes:` naming its public attributes, and `docstring-lint.py` does not
  check that half. **Closed by** adding the three to `SQSSink`'s `Attributes:`, worded as
  `SNSSink`'s are, with "queue" for "topic".
  → **closed by SPEC-111** (2026-11-30): FR-004 added the three to `SQSSink`'s `Attributes:`,
  worded as `SNSSink`'s with "queue" for "topic", after `max_message_bytes` and before
  `log_foundry_counters`. The other public attributes neither class lists are the open item
  *`SQSSink` and `SNSSink` list none of their other public attributes*.

- ~~**The soak records nothing when the library puts a taken sink back, so a take that closed nothing
  reads as one that closed**~~ (SPEC-099; invariant 5; found on 2026-11-29 by the first diff review
  of the change that moved the soak's `Take` record after the library's take, and not fixed with
  it). `_CloseRegistry.put_back` returns a taken sink to the owed record with `setdefault`, arming
  nothing, and it is not among the four names the soak wraps (`_WRAPPED` in
  `tests/test_invariants_model.py`: `arm`, `take`, `_note_orphan_emit` and `_get_worker`). Its
  one caller is `_put_back_ordered`, which `_close_owed` reaches in its `finally` for each taken
  sink it handed to no closer, and which `_put_back_rest` reaches for the ordered members a
  release took and did not hand on. So the soak's record keeps a `Take` whose close never ran,
  and nothing in it says so. Two consequences, each shown by a forced probe of that review on
  the change's tree, with a `KeyboardInterrupt` raised from `_inline_close_choice` between a
  `shutdown()`'s take and its close, and neither met unforced. A log whose owed read follows a
  put-back take finds the sink owed and arms nothing, so no `Arm` follows that `Take`: the record
  reads `note arm write take`, then `note write` for the second log, and a second `shutdown()`
  takes the sink and closes it at count 2 with no finding. And when a sink's last take is one
  that was put back, `orphan_late_write` (`tests/soak_known.py`) answers `True`, so the known row
  explains a record whose sink the library still owes a close, which that row's item says it is
  not: after one close at count 1, a second log that arms and writes, and a second `shutdown()`
  interrupted that way, the record carries `late-write@1`, the row explains it, and
  `_CloseRegistry.owes` answers `True` for the sink. The review's counter on `put_back` counted
  none over 1,500 soak items (seeds 0 to 499, in the three forms), and its self-check counted the
  one an interrupted stop makes. A third consequence is read from the oracle on a constructed
  record and was not forced through the library: a put-back `Take` stays the earliest take no
  close has discharged, so `take_of_each_close` (`tests/model_oracles.py`) gives it the next
  close, and a Shape A pair that follows a log's `Note` and `Write` after the put-back take then
  reads as owed. It predates that change: the take is recorded under either order. **Closed by**
  an event for the put-back in the soak's record, wrapped by name like the other four, which the
  known row and the repeat rule read as that take's undoing. → **closed by
  SPEC-110** (2026-11-29). The soak wraps `_CloseRegistry.put_back` as a fifth name and records a
  `PutBack` once the library's put-back has returned, under `_state._lock`, naming by `id()` the
  in-flight entry its take returned, which every `Take` now records as `entry` and the record
  keeps alive for the test. `pair_takes` (`tests/model_oracles.py`), the one walk the repeat rule
  and the late-write row both read, removes the take a put-back names; a put-back that names no
  pending take, or more than one, is `unpaired-put-back`, which no row may explain: a wiring
  failure of the soak, or a close the take's owner did not make, such as a caller's wrapper
  closing its own member, which no night meets because the concurrent forms use no such wrapper. `orphan_late_write` reads the last take no put-back undid and refuses once a
  put-back follows it. So the second consequence now stays red, `late-write@1` with no known
  shape; the third reads `repeat@2`, as the same steps do with no put-back; and the first reads
  clean against the take that did close the sink. Three forced runs in
  `tests/test_soak_known.py` hold each through the library.

- ~~**Tagging the pending release `v1.3.0` without renaming its notes file silently ships generated
  notes**~~ (found by SPEC-093's completion ritual, 2026-11-20; unfixed under the audit scope
  freeze). `release.yml` reads curated notes from `docs/release-notes/${GITHUB_REF_NAME}.md`, by the
  exact tag name, and falls back to `--generate-notes` with only a workflow warning when that file
  is missing. The pending notes are `docs/release-notes/v1.2.1.md`, and since SPEC-093 and SPEC-094
  add keyword arguments their opener says the release may be numbered 1.2.1 or 1.3.0. Tagged
  `v1.3.0` with the file unrenamed, the release gets a changelog built from commit subjects and a
  green job. **Closed by** renaming the file to the chosen tag in the commit that is tagged, or by
  `release.yml` refusing a tag whose curated notes are missing when a pending notes file exists.
  → **closed by the 1.3.0 release preparation** (2026-11-29, no spec, on Andrew's decision that
  the release is 1.3.0 because it adds public API), by the first of those two closures. The
  preparation renamed the file to `docs/release-notes/v1.3.0.md` with `git mv` and rewrote its
  title and opener, which no longer leave the number open, in the commit that also wrote the
  `CHANGELOG.md` section and the `docs/spec-delivery/RELEASES.md` row, so a `v1.3.0` tag cut from
  that commit or a later one finds its notes by name. The second closure was not built:
  `release.yml` still falls back to generated notes, with only a warning, when a tag has no
  file of its name, so the next release whose pending notes carry a provisional number is
  exposed the same way. `RELEASES.md`'s paragraph *The notes file is coupled to the tag by
  NAME* is where that warning lives.

- ~~**A fork test that runs in the test worker that ran the OTel mapping tests takes about a hundred
  times longer, and two such tests then miss their 5 s windows on CI**~~ (no invariant: it concerns
  the test suite; found by SPEC-107's session on 2026-11-27 while its pull request's CI was red;
  recorded and not fixed; present on `71fb3b9c`, whose copies of every test file named here are
  the ones measured). Five tests leave their objects alive in the process that ran them:
  `tests/test_otel_envelope.py::test_every_record_the_mapping_criteria_build_round_trips` and, in
  `tests/test_otel_mapping.py`, `test_the_node_budget_and_placeholder_equal_sanitizes`,
  `test_a_shared_subtree_spends_the_node_budget_exactly_once`,
  `test_the_walk_charges_library_attributes_before_the_body` and
  `test_the_mark_is_exactly_the_listed_set`. Reading `len(gc.get_objects())` after every test of a
  whole parallel run, these five were the only tests that moved a worker's count by more than
  150,000, and the worker that ran them ended the run holding about 2.5 million objects where the
  other eleven held between 0.32 and 0.36 million. ~~What keeps those objects alive was not
  examined.~~
  Two tests fork from, or collect inside, whichever process they land in:
  `tests/test_http_rounds.py::test_a_forked_child_commits_a_family_round_past_a_held_lock`, whose
  parent holds a lock for 5 s across a `gc.collect()` and the fork, and
  `tests/test_reentrant_flush.py::test_a_child_forked_on_the_drain_thread_is_not_refused_for_the_threads_name`,
  whose child must collect and fork inside a `flush(timeout=5.0)`. On `71fb3b9c` in a Linux
  container held to one core that three busy loops also wanted, the three test ids took 0.03 s to
  0.07 s run alone, and 3.5 s, 3.9 s and 9.0 s run in one process after the two OTel files; all
  passed. On CI, at the head of SPEC-107's pull request, four of six job runs failed on one of
  these two tests ("the parent's hold lapsed before the child returned" twice, "never forked"
  twice), and a re-run in the same hour of the last CI run of `main`'s own tests passed both of
  its jobs. That difference is not explained: four whole-suite runs of each tree in a container
  pinned to four cores all passed, and under `src/` SPEC-107 changes only `sinks/rabbitmq.py`,
  which neither test uses. Which worker a
  test lands in is decided by `--dist worksteal` as the run goes, so a change in the number of
  tests can move a fork test into the worker that holds the heap; that is a reading, not a
  measurement. **Closed by** finding what holds the five tests' objects and releasing it, or by
  running those tests where what they leave cannot reach a later fork, held by a check that fails
  when a worker's live objects grow past a stated bound across those files.
  → **closed by a test-only change** (2026-11-28, no spec, asked for by Andrew after the Release
  run on `da282e8b` failed three of the four test jobs of its two attempts on these tests and
  turned `main` red).
  What held the objects was `CORPUS`, a module-level list in `tests/test_otel_mapping.py` that
  every record the file built was appended to, for `tests/test_otel_envelope.py`'s round trip,
  and that nothing emptied: at `da282e8b`, after the mapping file and then the envelope file
  ran in one process, the list held 150 records and 1,170,819 objects were alive, 53,720 once
  it was cleared. In the other order, which is the order pytest collects them in, the round
  trip refilled the list and pytest's own run of the mapping tests then added a second copy:
  300 records and 2,278,754 objects alive by the second diff review's reading, which is the
  "about 2.5 million" above. Counted as the collector counts them, five of the records hold
  between 196,619 and 262,152 objects each and the sixth largest 782. The list is gone: the
  mapping file offers each record to `collecting()`, a block only the round-trip test opens and
  which empties its list as it closes, so nothing is kept outside it, and that test holds what
  it leaves alive to `CORPUS_LEFT_ALIVE`, 10,000
  objects, where 2 or fewer were measured on macOS and Linux under Python 3.12 and 3.13 and a
  kept corpus leaves 1,117,102; it calls the mapping tests once more with no collection open,
  which is the path pytest itself takes, before it counts; and it holds the open corpus to ten
  times the bound, so the bound cannot outlive the corpus it was derived from. In a Linux
  container held to one core that three busy-loops also wanted, the tests run in one process
  after the two OTel files took 11.25 s
  (`test_a_child_forked_on_the_drain_thread_is_not_refused_for_the_threads_name`), 3.04 s and
  2.81 s (`test_a_forked_child_commits_a_family_round_past_a_held_lock`) and 8.18 s
  (`test_the_walk_charges_library_attributes_before_the_body`, which is held to 10 s) at
  `da282e8b`, and 0.16 s, 0.10 s, 0.08 s and 3.14 s with the change. A whole parallel run with
  it ended with its twelve workers holding between 0.33 and 0.35 million objects each. Its
  first diff review measured the same things itself: in its container the fork tests failed on
  `da282e8b` in three of seven runs, with CI's own messages, and passed in every run with the
  change. Why the fork tests landed in that worker on some branches and not others was never
  measured. **What is left is a margin, not this fault.** Every worker still holds what
  collecting the suite costs, and a second session that built the same fix measured the fork
  tests in a process holding 319,353 objects, one core, three busy-loops, a heavily loaded host,
  at 1.46 s, 0.64 s and 0.74 s against 0.43 s, 0.10 s and 0.14 s alone, all inside their 5 s
  windows. And the round-trip test still calls the walk-cost test once while its collection
  holds about 950,000 objects, where the review measured it at 2.0 to 3.2 s against its 10 s
  bound in that container. Not shown here: a CI run, which the change's own pull request and
  the runs of `main` after it are the evidence for.

- ~~**The exit drain sizes a batch from a rate it measured earlier…: a sink that recovers by exit**~~
  (the first of that open item's three shapes, above; found by SPEC-103's spec review, 2026-11-17;
  invariants 3 and 5). A sink whose last steady batch failed, so the size target read zero at the
  stop, and which was healthy at exit, delivered a 20-event first exit batch quickly; the size
  rule then grew the second to 220 to 250 events, about 0.5 s at 2 ms an event, which the exit
  budget's prediction, allowing for the first batch's 0.04 s, let start; with the failing
  steady batch returning about 0.2 s into the budget, which left the exit drain the timeout less
  about 0.2 s, at a `shutdown()` budget of 0.45 to 0.65 s the join expired with the sink left
  open.
  → **closed by SPEC-105** (2026-11-24): a delivered exit batch records its rate in `_exit_rate`,
  and after every emitted exit batch that did not straddle a sink change, delivered or failed,
  `Worker._fit_exit_target` lowers the target to what that rate fits in the time left less
  `_JOIN_MARGIN`, when the prediction would let the next batch start. Before and after are the
  table under the open item's first shape: the join expired at 0.45 to 0.65 s at `d9f2f097` and
  completes at all four at `e46c367c`, on 3.12.12 and 3.13.1, with the 2 s and 30 s drains as
  they were. The item itself stays open for its second and third shapes, and for this shape's
  remainder, an exit batch whose emit the clock cannot see.

- ~~**`SNSSink` cannot write an SNS FIFO topic**~~ (SPEC-095, Out of Scope; invariant 7). `SNSSink`
  sends no `MessageGroupId`: each entry is an `Id` and a `Message` alone (`sinks/sns.py:495-501`
  at `3da245a9`), and SNS refuses a FIFO publish without one:
  "You must associate a non-empty MessageGroupId with a message. If you do not provide a
  MessageGroupId, the action fails" (SNS `PublishBatchRequestEntry`, read on 2026-11-16). So every
  batch to a FIFO topic is refused, and the topic's de-duplication on `MessageDeduplicationId`
  is out of reach. Asked whether SPEC-095 should add it, Andrew answered "Follow-up spec
  (Recommended)" on 2026-11-16. **Closed by** the follow-up spec of the 2026-11-14 audit arc that
  adds the topic's group and de-duplication ids, drafted as SPEC-100.
  → **closed by SPEC-100** (2026-11-24): `SNSSink` takes `fifo`, `message_group_id` and
  `message_deduplication_id`, and a `.fifo` topic ARN selects FIFO behaviour. Each entry then
  carries a `MessageGroupId`, the event's `trace_id` by default, and a `MessageDeduplicationId`,
  its `log_id` by default, both resolved once per run and resent unchanged, costed against the
  message limit, and a later message of a group is held behind an earlier one as `SQSSink` holds
  it, all through `sinks/_fifo.py`, the one module both FIFO sinks use. Re-run at `b145f9a2` with
  moto (`spec100_moto_shapes.py` case A), both `emit`s to a FIFO topic returned with nothing
  lost. **The spec found and closed a silent loss on `SQSSink` too** (FR-003): a
  de-duplication id longer than 128 characters was cut to its first 128, so two events whose ids
  shared that prefix went out under one id and the queue did not deliver the second. Case F, two
  events whose callable answered 200 characters sharing the first 128, read on `03dbf502`: the
  FIFO queue held 1 of 2, the sink counted `SinkLosses(dropped=0, failed=0)` and wrote no line. On
  `b145f9a2` the over-long id is sent as the SHA-256 hex digest of the stripped answer, and the
  queue held 2 of 2 with `SinkLosses(dropped=0, failed=0, resent=0)`. A FIFO `SNSSink` still
  declares no idempotency (*No shipped sink declares itself idempotent*).
- ~~**A sink the library wrote to and never closes, behind a wrapper that leaves its member alone**~~
  (invariant 5; SPEC-087 FR-004's fourth shape, held open here as well as stated in §13). A kept sink is closed by the graph that holds it, and for a caller's wrapper that is the
  wrapper's own `close()`. A wrapper `Leaves(A)` whose `close()` does not close its member, as the
  holder on whose account the library does not close A, leaves A closed by nobody. It is that
  holder when it is installed over a kept sink — `configure(A)` then `configure(Leaves(A))`, or
  `configure(MultiSink(A, B))` then `configure(Leaves(A))` — and when it is still in the record
  with a retired worker's drain thread inside it while a later `configure(MultiSink(A, B))` is
  shut down, where SPEC-087's keep skips the shipped wrapper's forward of A because a sink the
  record still holds lies over it. No event is lost in any of the three; the close is the
  caller's to make. For the last sequence, on SPEC-087's prototype:

  | Remaining holder | `5cb0f449` | SPEC-087 | With the member kept owed | SPEC-101 |
  |---|---|---|---|---|
  | `Leaves(A)` | 1 close, under the drain thread | 0 closes, no event lost | 1 close | 1 close, after the wrapper |
  | A wrapper that closes its member | 1 close, under the drain thread | 1 close | 2 closes, overlapping | 2 closes, in sequence |

  For the two installed sequences, 0 closes, where `5cb0f449` closed A once at the swap and lost
  the events after it; measured again at the commit that merged SPEC-087, each delivered 3 of 3 events with no loss
  term moved and `A.close()` never called. The reproduction is
  `docs/audits/2026-11-14-probes/lifecycle/leaves_remaining_holder.py`, written for SPEC-087 and
  not one of the audit's own: `configure(Leaves(A))`, a span; a second span parks the drain thread
  inside `A.emit`; `shutdown(timeout=0.2)`; `configure(MultiSink(A, B))`, a log with no span;
  `shutdown(timeout=0.3)`; the emit released; `shutdown()`. Its output at the commit that merged SPEC-087:

  ```
  log-foundry: shutdown timed out after 0.2s; the sink is left open because the worker thread is still using it; 2 event(s) in flight, counted when the emit returns
  A.closes=0 A.closed_while_inside=0 A.closes_while_parked=0 A.refused=0 A.events=5 B.closes=1
  ```

  and at `5cb0f449`, run from a worktree of that commit with `PYTHONPATH=src`:

  ```
  A.closes=1 A.closed_while_inside=1 A.closes_while_parked=1 A.refused=0 A.events=5 B.closes=1
  ```

  That close was made under the drain thread. In this short probe the parked emits had already
  been counted, so A refused nothing; the spec's own run of the sequence, with events written
  after the close, had A refuse two. Keeping the member owed when a forward is skipped was built
  for SPEC-087 and is the table's last column: it closes A once behind `Leaves`, and twice,
  overlapping, behind a wrapper that closes its member, and the library cannot tell the two
  wrappers apart. **Closed by** the closer ordering a member after its holder: the member is kept
  owed when a forward is skipped on a holder's account, and closed after that holder's own close
  has returned, so that a wrapper which closes its member gives a second close in sequence, which
  a sink tolerates, and never two at once. That restructures `_close_owed`'s take and its fan-out,
  so it is not a further patch to the closer. It was first assigned to this arc's lifecycle
  command-path spec; on 2026-11-16 Andrew placed it in a spec of its own, written later in this
  arc, which SPEC-097, the command-path spec, records as Out of Scope and leaves open: that spec
  is SPEC-101.
  → **closed by SPEC-101** (2026-11-24): the library attaches each sink it wrote to that lies
  beneath a caller's wrapper to the closest such wrapper, for as long as that wrapper lives, and
  closes it after each close of the wrapper the library makes, on every path that closes a
  holder; one decision that takes both a caller's wrapper and a sink beneath it closes the sink
  after the wrapper. The table's last column was read at `60afdb03`: the probe above prints
  `A.closes=1 A.closed_while_inside=0 A.closes_while_parked=0 A.refused=0 A.events=5 B.closes=1`,
  and a scratch variant of it whose wrapper closes its member, not committed, read `A.closes=2`
  with no two closes overlapping. The two installed sequences close A once behind `Leaves` and
  twice in sequence behind a wrapper that closes its member (`tests/test_after_holder_close.py`).
  The decision is `docs/decisions/pipeline/`, *A swap keeps the sinks the graph it installs
  holds, and one decision closes a sink once*, Part 4; §13 carries what the rule costs a caller's
  wrapper.
- ~~**When the engine's own commit raises, a run's resends are neither counted nor announced**~~
  (found during SPEC-095's build; invariants 2 and 11). `_engine._run` commits a run's
  `resent_events` and its resend line in the same `Deferral` as its `failed_events` and
  `dropped_events` (`sinks/_engine.py:1877-1900` at `3da245a9`). If that commit raises, none of
  them is counted, and the one `absorbed` line `_uncounted` writes names the unconfirmed and
  dropped events only, so the resends are neither counted nor named. That is how the run's other
  counts already behave, and SPEC-095 did not change it. Tests plant a raising commit
  (`tests/test_delivery_engine.py`, `tests/test_run_context.py`), but none in a run that counted
  a resend, so what such a run announces is unguarded. The separate commit `resent_into` takes for
  `HTTPSink._send` does name its resends (`:1901-1908`). **Closed by** a test that makes the
  engine's commit raise in a run that resent, holding what its `absorbed` line names.
  → **closed by SPEC-095** (2026-11-20, in its diff review): when the run's own commit
  raises, `_run` now writes a second `absorbed` line naming the resends it could not count,
  `N resend(s) not counted`, beside the events' line, as the `resent_into` route already did.
  The same review moved `_send`'s resends into the commit of its own counts (`HTTPSink` now
  shares its counters' lock), so that route reports them with the rest of the commit.
  `tests/test_resend_count.py::test_a_commit_that_raises_reports_the_resends_it_could_not_count`
  plants a raising commit in a run that resent and holds both lines.
- ~~**A send whose reply is lost is sent again, and the resend is neither counted nor keyed**~~
  (2026-11-14 audit, finding 5; invariant 7's "no event landed twice"). Every engine adapter maps a
  raised retryable exception to `RETRYABLE` (`sinks/sqs.py:796-797`, `sinks/http.py:3301-3305`,
  `sinks/postgres.py:466-468`). With one reply lost after the destination accepted: 35 messages for
  25 events on an SQS standard queue (`docs/audits/2026-11-14-probes/sinks/probe_sqs.py`, case D),
  50 stored for 25 through `HTTPSink` and 50 rows for 25 through `PostgresSink`
  (`sinks/probe_misc.py`, cases 6 and 1), each with `failed=0` and no line. With every reply lost,
  through the real worker, each of 10 events landed 16 times while the ledger read `failed=10`
  (`sinks/probe_aws_more.py`). An SQS FIFO queue with de-duplication took no duplicate. **The
  duplication is the accepted cost of settled decisions, and none of them is open.** *A client
  exception costs its chunk, and is provable non-delivery for it* (`docs/decisions/sink-delivery/`)
  records in its own entry that a read timeout means the reply was lost and a re-send may duplicate,
  "taken on expected cost" because an unreachable endpoint is the common client exception. That
  decision was written for finding R2 of `docs/audits/2026-09-02-pre-1.0-audit.md`, a client raising
  mid-batch, and it is its entry, not either earlier audit, that records the lost-reply cost. For
  `HTTPSink` and the other engine sinks the resend is the predicate rule of *A sink declares what it
  retries, and anything else fails at once* (`docs/decisions/sink-delivery/`). Sixteen sends is the
  1.x total retry budget the engine keeps, by Andrew's decision of 2026-11-04 (`docs/specs/ARCS.md`,
  *1.2.0 stability redesign*). So what this audit adds is narrow: the resend is uncounted, with
  `failed=0` and no line when one reply is lost, and it carries no key a destination could
  de-duplicate on. `README.md:629-632` says of a sink that delivered none that "there is nothing
  downstream to duplicate", without the cost that decision records. **Closed by** a count of the
  sends that may have duplicated, and an idempotency key derived from `log_id` wherever the
  destination can honour one. That direction is the orchestrating session's, made under Andrew's
  authority of 2026-11-14 and to be confirmed in the spec's review, and it changes neither settled
  rule: an `UNKNOWN` outcome or an exception escaping `deliver` is never resent (*No shipped sink
  declares itself idempotent*, `docs/decisions/sink-delivery/`), and what stays resendable, at the
  accepted cost, is a client exception the sink's retry predicate accepts, caught inside `deliver`
  and answered `RETRYABLE`. The JetStream `Nats-Msg-Id` item, *A timed-out JetStream publish is not
  retried, and cannot safely be*, is this item for one sink; SPEC-114 closed it, and it is under
  *Resolved*.
  `MongoDBSink`'s form of it is a resend that the unique `_id` refuses and that is counted as a
  rejection although the document landed, as *No shipped sink declares itself idempotent*
  records; and a borrowed `PostgresSink` or `RabbitMQSink` connection, which the sink may not
  reopen, leaves the events the backend took counted as lost when the reply was lost with the
  connection. Both are held by the `reply-counted-lost` pin of `tests/test_conformance.py`
  (SPEC-092).
  **Closed by SPEC-095** (2026-11-20). The engine counts each offer of an event again after a
  round that marked it as one a send may have landed, in `SinkCounters.resent_events`,
  `losses().resent` (so `health().sink.resent`) and `Delivery.resent`, and writes one line per run,
  `log-foundry: resent <n> event(s) a lost reply may have landed; they may be duplicated; <Sink>`.
  Each shipped engine sink marks the calls that may have reached its destination, every raise of a
  client that retries inside the call included, and `MongoDBSink` reads a duplicate driver-stamped
  `_id` on its own resend as delivery. The resend itself is unchanged. The audit's probes, before
  (on the prototype's `main` export at `97a03f45`) and after, from SPEC-095's *Evidence*:

  | Probe | Before | After |
  |---|---|---|
  | `probe_sqs.py` case D (standard queue, one reply lost) | 35 messages for 25 events, `failed=0`, no line | the same 35, and `resent 10` with one line, which is the 10 extra copies exactly |
  | `probe_sqs.py` case D' (FIFO, the fake de-duplicating) | 25 held | 25 held, and `resent 10`: an upper bound |
  | `probe_aws_more.py` case 1 (every reply lost) | each of 10 events held 16 times, `failed=10`, `flush()` falsy | the same, with `SinkLosses(dropped=0, failed=10, resent=150)` and one resend line; 150 is the extra copies exactly |
  | `probe_misc.py` cases 1 and 6 (PostgreSQL commit reply lost; HTTP connection closed with no status line) | 50 rows or bodies for 25, no line | the same 50, and one resend line each |

  Re-run at `3da245a9`, the four one-reply-lost runs hold the same copies and each now writes one
  line where it wrote none, and case 1 prints `resent=150` beside one resend line. **The bound, exactly.** `resent` counts the engine's own resends of
  events whose previous send may have landed.

  - **It over-counts** a resend that adds no copy:
    - on a FIFO queue inside its 5-minute interval;
    - on a replicated ClickHouse table;
    - on a `MongoDBSink`-style destination that refuses the copy, which no counted sink is;
    - wherever a client that retries internally raised for a call none of whose attempts landed.
      That is every failed AWS, Event Hubs, Redis and ClickHouse call the sink cannot tell apart;
    - a re-offer the sink refuses unsent, because it was closed during the backoff. The count is
      taken when the engine offers the event again, so the closed sink's refusal still counts it.
  - **It under-counts** in three ways:
    - **A cleared class that did leave.** It misses a copy only if an exception FR-002 clears did in
      fact leave a request on the wire: a `urllib` `URLError`, a socket that could not connect or was
      refused, a pika channel or connection that could not open, or a PostgreSQL error before
      `COMMIT` or outside classes `08`, `57` and `XX` at it.
    - **An entry a reply names as failed.** Some resends follow a reply naming an entry as failed
      after an internal attempt in the same call had landed it. An SQS or SNS `Failed` entry and a
      Kinesis coded record are not marked, because the reply is the service's word on the attempt it
      answers, and the sink cannot see an earlier attempt.
    - **Copies the engine did not make**, listed in *Out of Scope*. The main one is a client's
      internal retry inside a call that then returned.

  (*Out of Scope* and FR-002 are SPEC-095's.) **The key was narrowed.** This item's direction
  promised "an idempotency key derived from `log_id` wherever the destination can honour one".
  SPEC-095 settled that the key is the event's own `log_id`, already carried in every body and, on
  an SQS FIFO queue, already the `MessageDeduplicationId`, and that no new key goes on the wire: it
  is not sent as an Elasticsearch or OpenSearch `_id`. That was decided in session on 2026-11-16 by
  the orchestrating session, because an `_id` would change every document's `_id` from one
  Elasticsearch generates, add about 44 bytes to each action line, and cost the existing-id check
  Elastic calls "a costly operation", while the count already accounts for the copy. JetStream's
  `Nats-Msg-Id` stays with its own item, *A timed-out JetStream publish is not retried, and cannot
  safely be*, which SPEC-114 closed by sending `<subject>:<log_id>` as `Nats-Msg-Id`.
  What SPEC-095 left open moved to two items under *Open*: *An event a send may have
  landed is counted as lost when no later send lands it*, which now owns the borrowed
  `PostgresSink` and `RabbitMQSink` rows of the `reply-counted-lost` pin, and *`SNSSink` cannot
  write an SNS FIFO topic*. The 50 rows of the `reply-resent` pin and `MongoDBSink`'s two
  `reply-counted-lost` rows read green, and the pin `reply-resent` is gone. The decision is *A
  resend after a send that may have landed is counted, and its key is the event's `log_id`*
  (`docs/decisions/sink-delivery/`).
  *Added 2026-11-20 by SPEC-093, kept on the rebase onto SPEC-095:* a `confirm=True`
  `RabbitMQSink` publish whose confirm was lost is `UNKNOWN` and is not resent, so the confirmed
  variants' rows of this shape are green; the default `RabbitMQSink` keeps the resend, which
  SPEC-095 counts.
- ~~**One stable stop signal per sink changes a documented public protocol, and with the one-owner
  command path it deletes mechanisms that settled decisions fence; neither is specified yet**~~
  (2026-11-14 audit, the lifecycle frame's structural changes 1 and 2; invariant 10). Andrew took
  both directions on 2026-11-14, and the protocol change was stated to him when he did. Today the
  library assigns `log_foundry_stop_signal` onto a sink, and `README.md` documents that to a sink's
  author: the 1.0.0 upgrade note at `:80`, and the protocol at `:1116-1156`, which says the
  attribute "may be assigned more than once, from more than one thread at the same moment" and gives
  a wrapper the forwarding property that relies on it. Invariant 10 promises that a consumer written
  against the frozen surface runs against every later release of the same major, and a signal handed
  once is a different protocol for a 1.x sink written to that text. The decisions the two directions
  meet are found by searching the register for the mechanisms the lifecycle frame says they delete,
  not by listing them here:
  `grep -l "_await_swap_decisions\|_take_declines\|_shutdown_running\|_sink_lock\|_hand_out\|_settle_signal\|_hand_retargeted\|_fork_offers" docs/decisions/*/*.md`
  returns nine files at `f78693fc`, in `pipeline/`, `public-api/` and `sink-lifecycle/`. As examples
  only: *Concurrent sink changes are serialized by one lock whose wait is spent from the swap
  budget* (`docs/decisions/public-api/`) is one of the nine; and *Lifecycle state has one holder,
  Runtime, and the stored State decides the transitions* (`docs/decisions/pipeline/`), whose fence
  says "Three locks remain, not one", is met too and is not among them, which is why the search has
  to be run over what the spec actually deletes. **Closed by** a spec that settles which of two
  things the stable signal is, and says so: a form that keeps every 1.x sink working unchanged, or a
  break recorded as Andrew's accepted exception to invariant 10. The same spec derives the full list
  of decisions it rewrites by that search, over the mechanisms it deletes, and rewrites each in
  place, dated.

  > SPEC-097 built the one-owner command path without deleting the mechanisms named here; their
  > deletion is *The command path's deletion half*, below. The stable signal is SPEC-098's.
  → **closed by SPEC-098** for its first half: the stable signal keeps the README's protocol,
  its name, its type and "set when a shutdown starts", so a 1.x sink works unchanged and
  invariant 10 takes no recorded exception; the README now says the event is the sink's own, stays
  set for a delivery after a stop and is cleared when `configure()` installs the sink again. The
  decisions the hand machinery's deletion met were found by SPEC-098 FR-005's search and each
  rewritten, superseded or listed with why it stays. The one-owner command path's half is
  SPEC-097's, and its deletion half stays open as *The command path's deletion half*.
- ~~**A kept sink a straddling orphan log put back in the record can be handed a stop signal on its
  own**~~ (SPEC-087 FR-004's fifth shape; read from the code and not reproduced). A log with no span
  reads the configured sink and arms it a moment later (`api.py`, `_ensure_sink()` then
  `_note_orphan_emit`); a swap that keeps that sink and runs between the two leaves it a root in
  the record again. `rearm_if_released` is a second route back, arming the sink an emit is about
  to write to when a stop-signal setter released it. SPEC-087's guard covers the two places a sink is taken to be closed, the
  closer's take and the swap's stale take. `Runtime.in_flight`, which decides whether a sink is
  handed a refreshed stop signal, still decides by identity, so such a sink can be handed one
  directly while the worker drains into it through its wrapper. Nothing is closed in this shape;
  it is about which object holds the signal. The sequence that would reproduce it: the straddle,
  then a `shutdown()`, then a further log with no span while a worker built since is draining.
  **Closed by** one stable stop signal per sink (the item *One stable stop signal per sink changes
  a documented public protocol*, below), which retires the refreshed hands this shape rides on.
  That closure is by construction: the shape was never reproduced and names no observable, so no
  measurement shows it closed (SPEC-098; the spec reviewer's `straddle.py` read
  `shutdown_took=0.00s` both at `ead40798` and on SPEC-098's prototype).
  → **closed by SPEC-098**, by construction and never reproduced: no hand of a refreshed signal
  exists any more, so a sink put back in the record holds the one event it was handed, and a later
  hand assigns it nothing. The shape named no observable, so no measurement shows it closed.
- ~~**A second `shutdown()` made from a stop-signal setter during a forked child's fork repair
  waits on a drain thread the repair has not started**~~ (found while authoring SPEC-086,
  2026-11-15; invariants 3 and 12). In the child, `Worker._reinit_after_fork` clears the worker's
  drain events and hands the inherited sink its stop signal (`worker.py:602-605`) before it starts
  the child's drain thread (`:606`), and a setter is the sink's own code.
  `docs/audits/2026-11-14-probes/lifecycle/p9_second_stop_in_fork_repair.py`, with nothing patched,
  at `5447d26a`: a setter that calls `shutdown()` once there returns at once; one that calls
  `shutdown(timeout=3.0)` and then `shutdown(timeout=None)` never leaves the repair, and the stack
  the child wrote when asked is `stop < _shutdown_worker < shutdown <` the setter `<
  offer_stop_signal < _reinit_after_fork < _rebuild_worker_after_fork < _reinit_after_fork`, the
  wait being `Worker.stop`'s on `_drain_settled` (`:1424`); with a finite second timeout the child
  leaves the repair after 3.0 s, its whole budget; and the same two calls from a setter in a
  process that never forked take 0.0 s. A spec review confirmed all four rows on its own build.
  **Closed by** the probe's two-stop rows returning as its `outside` row does.
  → **closed by SPEC-098**: no setter runs in the repair, since the child's seed keeps every
  event the library made and the sink is already handed, so `Worker._reinit_after_fork`'s offer
  assigns nothing. `p9_second_stop_in_fork_repair.py`'s three child rows read `repair returned`
  with the setter's calls empty (`[]`), and `tests/test_stable_stop_signal.py` ports them.
- ~~**A TCP `SyslogSink` or `LogstashSink` counts a frame as accepted when `sendall` returns, so
  frames written after the peer closed vanish uncounted**~~ (2026-11-14 audit, finding 1; invariants 2
  and 7). `SocketTransport._send_one` calls `sendall` (`sinks/_socket.py:517`) and the round marks
  the frame `ACCEPTED` (`:406-407`); the class documents `failed` as "Messages not confirmed" and
  nothing is ever confirmed. `docs/audits/2026-11-14-probes/sinks/probe_socket.py`: a first batch
  lands, the listener closes the accepted connection, and of a second batch of 50 the collector
  received 38 from `SyslogSink` and 36 from `LogstashSink` in the sinks frame's run, with
  `failed=0`, no raise and no stderr line. The size of the loss depends on timing and was never
  zero, between 2 and 25 of 50 across the runs the audit records, and the silence was the same in
  every one; a peer that reset instead lost nothing. The default UDP transport to a port with no
  listener lost 100 of 100 uncounted, which is inherent to UDP and is not this item. **Closed by**
  the transport noticing that its peer has closed before it writes a batch into the connection, and
  counting what it wrote into a closed one, held by a test double that closes between batches.
  **Closed by SPEC-093** (2026-11-20): a TCP round replaces a held connection that is not open
  before its first frame, makes every frame written since the last open check `UNKNOWN` when a
  later write raises or the end check reads a reset, and ends waiting up to 0.25 s for the peer to
  acknowledge what it wrote (`ack_wait=False` keeps the checks without the wait). Each such group is
  counted once in `failed` and announced on one line, `SocketTransport, written to a connection its
  peer closed; may have landed, not retried`, never resent. `probe_socket.py`: before, the counts
  above, and 49 of 50 received with `failed=0` in Docker `python:3.12-slim` at `97a03f45`; after,
  at `a44aa37c`, `batch2 received=50/50`, `failed=0` and no line for both sinks under FIN and RST,
  on macOS and in that image (`docs/audits/2026-11-14-probes/sinks/spec093_094_build_results.txt`). The residual windows, a reset that reaches the sink after the
  end check and a round trip longer than the bound, and the wait's cost are in §13. Decision:
  `docs/decisions/sink-delivery/` (*A TCP socket round counts what it wrote to a connection its
  peer closed, and waits for the peer's acknowledgement unless told not to*).

- ~~**An AWS batch reply that names no failure is read as full delivery**~~ (2026-11-14 audit, finding
  14; invariant 2). `_rounds.read_keyed` reads an entry that `Failed` does not name as `ACCEPTED`
  and never reads `Successful` (`sinks/_rounds.py:262-271`), and `_batch._adjudicate_counted` reads
  a Kinesis or Firehose reply with no failed count and no coded record as delivered
  (`sinks/_batch.py:216-217`). `docs/audits/2026-11-14-probes/sinks/probe_sqs.py`, cases G1 and G2,
  and `sinks/probe_aws_more.py`: a reply listing 7 of each 10 in `Successful` left 6 of 25 SQS
  messages and 6 of 25 SNS messages missing, and a reply of `{}` left 25 of 25 SQS messages and 25
  of 25 Kinesis records missing, with nothing counted or written in any of the four. **Bounded by a
  settled decision:** *A positional response adjudicates all of a chunk or none of it*
  (`docs/decisions/sink-delivery/`) reads a keyed reply by what `Failed` names, real AWS names every
  entry, and so this needs a proxy, an emulator or a broken mock. What is open is that a reply which
  is not reply-shaped at all is told apart from success by nothing; the `ElasticsearchSink` item
  above is the same shape for `_bulk`. ~~**Closed by** deciding whether a reply that carries
  neither `Failed` nor `Successful`, or neither a count nor records, is unadjudicated, and holding
  the answer in the conformance corpus.~~ **Decided by Andrew on 2026-11-15.** Asked whether a
  reply that names no failure should read as delivered, he answered 'Unadjudicated (Recommended)':
  every event the reply does not name is `UNKNOWN`, counted in `failed` and
  `dropped_unadjudicated`, announced once as one that may have landed, and never resent. **Closed
  by** SPEC-093 building that reading, which turns the `reply-without-verdict` rows of
  `tests/test_conformance.py` green.
  **Closed by SPEC-093** (2026-11-20): an SQS or SNS reply with neither `Failed` nor `Successful`,
  and a Kinesis or Firehose reply with no failed count and no record array, adjudicate none of
  their chunk, and in a keyed reply that lists `Successful` an entry named in neither list is
  `UNKNOWN`; each such entry is counted in `failed` and on `dropped_unadjudicated` (a sub-count of
  `failed` on `SQSSink` and `SNSSink`, outside it on `KinesisSink` and `FirehoseSink`) and announced
  as one that may have landed, never resent. A `Failed`-only reply reads as before. The `_bulk`
  object with neither `errors` nor `items` takes the same reading. Before, the counts above; after,
  at `a44aa37c`, `probe_sqs.py` G1 read `failed=6`, `uncounted_missing=0` and G2 `failed=25`,
  `uncounted_missing=0`, its lines ending `may have landed, not retried`, and `probe_aws_more.py`
  read `failed=25` with one line for the Kinesis `{}` and `failed=6` for SNS (`docs/audits/2026-11-14-probes/sinks/spec093_094_build_results.txt`). The
  `no-verdict-shape` rows of the seven sinks read green and the `reply-without-verdict` and
  `bulk-without-errors` pins are gone. Decision: `docs/decisions/sink-delivery/` (*A batch reply
  that names no event adjudicates none of it*).

- ~~**`SentrySink`'s SDK backend counts an event the SDK discarded as sent**~~ (2026-11-14 audit,
  finding 11; invariant 2). `SentrySink._capture` ignores what `capture_event` returns
  (`sinks/sentry.py:448-458`), so by the sinks frame's reading sampling, `before_send`, a rate limit
  and the SDK's bounded queue all read as delivery.
  `docs/audits/2026-11-14-probes/sinks/probe_misc.py`, case 5: with a stand-in SDK keeping 1 event
  in 5, `sent` read 25 and `losses()` read nothing lost while 5 were kept. The class documents
  `sent` as "Events captured or sent to Sentry" (`:84`). The audit used a stand-in and did not read
  what the real SDK returns for an event it discards. **Closed by** reading the installed SDK for
  what it reports about a discarded event and counting on that, or, if it reports nothing, by
  `sent`'s docstring saying what the count does not prove.
  **Closed by SPEC-093** (2026-11-20), on Andrew's answer of 2026-11-15, "Dropped, with a line
  (Recommended)": the SDK documents `capture_event` as returning `None` for an event it discarded,
  and the sink now counts such an event in `discarded`, reported as `losses().dropped`, with one
  line per `emit`, `SentrySink, discarded by the Sentry SDK at capture`. Sampling and `before_send`
  drops count too, since both return `None`. A batch with a discard returns. What the SDK loses
  after returning an id stays the `sdk-transport-drop` departure. `probe_misc.py` case 5: before,
  `sent` 25 and nothing lost while 5 were kept; after, at `a44aa37c`, `sink.sent=5`,
  `losses: failed=0 dropped=20` and one line (`docs/audits/2026-11-14-probes/sinks/spec093_094_build_results.txt`). Decision: `docs/decisions/sink-delivery/`
  (*An event the Sentry SDK discards at capture is counted as dropped, with a line*).

- ~~**`RabbitMQSink` publishes without confirms, so an unroutable message or one written to a dead
  socket reads as accepted**~~ (2026-11-14 audit, the sinks frame's unranked item, read and not run;
  invariant 2). `basic_publish` returning is the verdict (`sinks/rabbitmq.py:429`), with neither
  publisher confirms nor `mandatory`, and the class docstring says that "written" is not
  "acknowledged" (`:60-62`). There is no probe, because no driver extra was installed for the audit.
  **Closed by** publisher confirms, measured against a real broker by the integration suite, with a
  decision on whether they are the default.
  **Closed by SPEC-093** (2026-11-20), on Andrew's answer of 2026-11-15, "Off, opt in":
  `RabbitMQSink(confirm=True)` puts each channel it opens in confirm mode and passes `mandatory`, so
  a returned publish is `ACCEPTED`, `UnroutableError` and `NackError` are `REJECTED`, and a
  connection lost before the confirm is `UNKNOWN`, counted and never resent; an owned connection is
  probed before each round. The default, `confirm=False`, still publishes unconfirmed, and its
  `peer-closed` rows are the corpus's `publish-unconfirmed` departure; a borrowed confirmed
  connection is not probed, the `confirm-borrowed-unprobed` departure. Before, there was no probe;
  after, `tests/integration/test_rabbitmq.py` against the compose broker, run by hand at
  `1b562822`, passed `test_a_confirmed_sink_delivers_a_batch` and
  `test_an_unroutable_confirmed_publish_is_rejected_and_counted`, and the second went red ("DID NOT
  RAISE SinkDeliveryError") with `mandatory` removed from the publish (`docs/audits/2026-11-14-probes/sinks/spec093_094_build_results.txt`). **Owed:** the same
  tests green on the pull request's own `integration.yml` run. Decision:
  `docs/decisions/sink-delivery/` (*`RabbitMQSink` asks the broker to confirm only when told to,
  and a lost confirm is unknown*).

- ~~**`KafkaSink` and `GooglePubSubSink` give their verdict when the client queues a message, not when
  the broker answers**~~ (2026-11-14 audit, finding 12; invariant 7's observable). `KafkaSink.emit`
  returns once `produce()` has queued each message (`sinks/kafka.py:312-318`), and its `flush`
  raises only for messages still queued (`:431-436`).
  `docs/audits/2026-11-14-probes/sinks/probe_misc.py`, case 3: with every delivery report an error,
  0 of 25 landed and `health().sink.failed` read 25 with 25 lines, so the loss is counted, yet
  `flush()` returned `ok=True` and `failed_batches` stayed 0. Case 4: with the client's queue full
  after 10 of 25, the other 15 were counted `dropped` and never retried, although a full queue is
  the transient case. `GooglePubSubSink` has the same shape by reading (`sinks/pubsub.py:268-275`)
  and was not run. A truthy `flush()` over a counted loss stands here on the same divided record as
  for the engine sinks, and on the same answer: on 2026-11-15 Andrew chose "Keep truthy, add
  counts", closure (b) of the `flush()` item above, so `flush()` stays truthy here as well.
  ~~**Closed by** the choice the `flush()` item above puts to Andrew, which covers this case with
  the engine's and names what each option reverses, and by a decision on whether a full client
  queue is retried.~~ ~~**Closed by** the spec that adds the loss counts to `FlushResult`, once it
  states whether a loss a sink counts after `emit` has returned, as a failed delivery report is
  here, is among those counts, and by a decision on whether a full client queue is retried.~~
  SPEC-089 added those counts (2026-11-16) and states that such a loss is **in none of them**:
  the event ledger ends where `emit` returns, so a failed delivery report counted afterwards
  shows in `health().sink` and nowhere on a `flush()` result, whose counts read zero over it.
  ~~**Closed by** the acknowledgement fix for these two sinks (SPEC-094), which has a round wait
  for the client's report, and by a decision on whether a full client queue is retried.~~
  **Decided by Andrew on 2026-11-15 and 2026-11-16.** Asked whether the verdict may come before
  the client's report, he answered 'Wait for the report (Recommended)': each batch's `emit` waits
  for the client's delivery reports within the sink's existing timeout, as core NATS confirms.
  Asked what a truthy `flush()` then means, he answered 'Truthy, counted (Recommended)': every
  event was acknowledged or counted. **Closed by** SPEC-094 building that, which turns the
  `verdict-before-refusal` and `verdict-before-indefinite-report` rows of
  `tests/test_conformance.py` green, and by a decision on whether a full client queue is retried.
  **Its verdict half is closed by SPEC-094** (2026-11-20): `KafkaSink` and `GooglePubSubSink` are
  delivery-engine sinks whose round hands every message to the client and then waits, within
  `flush_timeout` or `overflow_timeout` and until the stop signal, for the reports on that round's
  messages; a definitive refusal is `REJECTED` and fails a batch of nothing else, every other report
  and no report is `UNKNOWN`, counted and announced once by the round, and nothing is counted after
  the verdict. `probe_misc.py` case 3, through the worker: before, `flush()=True`,
  `failed_batches=0` and `failed=25` with 25 lines, counted after the verdict; after, at
  `a44aa37c`, `flush()=True`, `failed_batches=0`, `failed=25` and one line, counted by the round
  (`docs/audits/2026-11-14-probes/sinks/spec093_094_build_results.txt`). The `verdict-before-refusal` and `verdict-before-indefinite-report` pins are gone. Its
  remaining clause, whether a full client queue is retried, ~~is the open item *Whether a full
  client queue is retried*~~ was closed by SPEC-113 on Andrew's ruling Q6; its entry is under
  *Resolved*, *Whether a full client queue is retried*. Decision: `docs/decisions/sink-delivery/` (*A client-buffered sink's
  round waits for its delivery reports, and a truthy `flush()` means every event was acknowledged or
  counted*).

- ~~**`GooglePubSubSink.close()`'s bound does not cover an unboundable future**~~ (SPEC-048 FR-004).
  A future whose `result()` takes no `timeout` is resolved unbounded, because that is the only wait
  it accepts and SPEC-036 measured that counting it instead invents loss on publishes that were
  going to succeed. A client handing out futures that are both unboundable *and* slow therefore
  holds `close()` for its own deadline, once per future: measured 27.0 s for nine against a 3 s
  stand-in, where the bounded path took 2.0 s for sixty. Strictly better than before SPEC-048,
  where **every** future took that path, and unreachable through `google-cloud-pubsub`'s own
  future, which accepts a timeout — but `client=` is a frozen public parameter. **Closed by**
  resolving them on a joinable thread, which bounds the close at the cost of a thread that may
  outlive it; waiting on a future is a read and causes no delivery, so SPEC-036's rule forbids
  *counting* them, not abandoning the wait.
  **Closed by SPEC-094** (2026-11-20): `GooglePubSubSink` is a delivery-engine sink whose round
  waits on its own futures under `overflow_timeout`, so ~~nothing is outstanding for `close()` to
  resolve, and `close()` now only marks the sink closed~~ nothing awaits a verdict at `close()`,
  which marks the sink closed and waits, up to `overflow_timeout` and counting nothing, on the
  futures its rounds left `UNKNOWN` (*corrected 2026-11-22*, Andrew's "Wait at close
  (Recommended)"). A future whose `result()` takes no `timeout` is `UNKNOWN` in its round at
  once, counted in `failed` and announced as one that may have landed, and never waited on at
  all, at `close()` included. Decision: `docs/decisions/sink-delivery/` (*A
  client-buffered sink's round waits for its delivery reports*).

- ~~**A `NATSSink` whose abandoned-publish latch is armed refuses every round of the worker's at
  once, so a stall a little longer than one `publish_timeout` loses every batch the drain makes
  during it, and at the stop the whole backlog**~~ (found by SPEC-102's spec reviewer, 2026-11-17,
  and present before it; invariants 2 and 3). A publish the driver does not return from within
  the round's deadline is abandoned and arms the abandoned-publish latch (`_publish_bounded`,
  `src/log_foundry/sinks/nats.py:1680`; every line cited in this item is at `03dbf502`, and
  so were those of the open item that followed it); while it is pending, every round is refused `RETRYABLE`
  before it takes the lock (`_refusal_outside_the_lock`, `:914`) and again under it. `NATSSink`
  takes no `max_retries`, so the worker gives a batch four rounds whose waits are
  `cycle_backoff`'s 0.01, 0.02 and 0.04 s (`src/log_foundry/sinks/_engine.py:139`): a latch that
  holds longer than that abandons each batch in turn, about one every 70 ms. On the exit drain
  the worker hands the engine its `_stop` (`src/log_foundry/worker.py:3034`), which is set, so
  those waits are zero (`_engine.py:1703`) and the whole backlog goes through the latch in
  microseconds. `close()` then cancels the abandoned publish, so it never lands either. Every
  event is counted and announced, never silent. The probe,
  `docs/audits/2026-11-14-probes/core-pipeline/spec104_nats_exit_latch.py`, injects a JetStream
  client whose misbehaviour is armed by the first round that begins after a trigger, and credits
  each ack to the kind of round that made it. `transient` makes that round's first publish take
  3 s against a 2 s `publish_timeout`, ignoring the driver timeout it is handed, while every other
  publish acks in 1 ms; 2,000 events; two runs each on 3.13.1 and 3.12.12 at `03dbf502`. With the
  stop as the trigger and `shutdown(timeout=10)`, the rounds begun after the stop acked nothing,
  `batch_lost` read 1,516 to 1,720 and the call returned in 2.00 to 2.13 s: the stall would have
  ended at 3 s, 7 s before the deadline. With a trigger in the steady drain, 6 s later `batch_lost`
  read 242 over 13 abandoned batches in all four runs. A prototype in which every round of the
  worker's own delivery run waited for the abandoned publish made `batch_lost` 0 in both cases,
  the exit call returning in 5.2 to 5.3 s; the events it did not ack are the stalled batch's
  unattempted tail, which is SPEC-102's to resend. With every publish taking 3 s, its exit
  returned in 8.02 to 8.03 s of the 10 s budget and lost what today loses. The injected client is not probed, so the PING latch (`_latched`, `:1235`), whose
  refusal has the same shape, is unmeasured here. A real `nats-py` honours its JetStream timeout,
  so reaching the latch needs a publish the driver does not return from within the round's
  deadline: the driver's force-flush past 2 MiB into a peer that stopped reading (SPEC-061
  FR-001), on either path, or a tail publish handed a remainder below twice
  `DRIVER_DEADLINE_MARGIN`, where `_driver_timeout` says the driver's expiry only probably lands
  first. **Closed by** SPEC-104, which settles the trade below by aging this latch as the
  PING latch already ages: a call waits for an abandoned publish less than one `publish_timeout`
  old, inside its own deadline, and is refused at once after that; the trade as it was filed: the
  candidate is that a round of the worker's own delivery run (keyed to that run, not to the
  thread, so an orphan log made on the drain thread is still refused at once) waits for its
  abandoned publish inside its one `publish_timeout`, without cancelling it, and never publishes
  while one is still pending, since SPEC-102's resend of an unattempted tail relies on the latch
  for its order. The wait is work, as the ack wait it continues is, so it reads no stop signal,
  and invariant 3's note that no sink module but the engine waits would name it beside
  `pubsub`'s. Its cost is in the steady drain: `flush()`, `shutdown()` and `configure(sink=…)`
  wait on the drain thread, so during a stall that outlasts the budget each round now spends up to
  a `publish_timeout` and those calls take it on. In the second review frame's emulation, with a
  60 s stall, `flush(timeout=5)` went from 0.37 s to timing out at 5.01 s and `shutdown(timeout=10)`
  from 0.00 s to 9.12 s, one run each on 3.13.1, losing 100 events either way. The options are a
  wait on exit rounds only, which avoids that cost and leaves the steady drain's loss as it is, or
  a wait bounded by the stall's age, so a long stall costs the drain one budget in all. Either one
  refines *A driver's liveness flag is not evidence* (`docs/decisions/sink-lifecycle/`), whose
  latch is there so that "a stall costs one caller one budget"; invariant 2's sentence that every later call
  is refused while the publish is pending; and the `NATSSink` docstrings that state the same
  (`_stuck_refusal`, `_refusal_under_the_lock`, `_latched` and the class docstring). The PING
  latch has the same shape and is unmeasured, and its headline case is a paused server, which the
  driver can take minutes to notice. SPEC-104 either measures it against one or leaves it out.
  → **closed by SPEC-104 FR-001 and FR-002**: the latch ages from the abandonment, as the PING
  latch ages. A call made within one `publish_timeout` of it waits for the abandoned publish on the
  loop until that window ends (`_await_stuck`), never cancelling it, reading no stop signal and
  never publishing while it is pending, and goes on with what remains of its own deadline if it
  finished; only a call after the window, or one whose wait ended with the publish still pending,
  is refused, before the lock and again under it. The steady drain's cost is bounded by the age:
  a stall that outlives the window costs its callers that one window in all. On SPEC-104's final
  tree, FR-003's library-level tests over the probe's shape (one publish taking 1.5 budgets) read
  `batch_lost` 0 both at the stop, returning in about 1.8 s with `sink_lost` 1, and in the steady
  drain; with every publish after the stop stalled (`publish_timeout` 0.5 s, `shutdown(timeout=2)`)
  the exit returned in 1.50 s, inside the stated bound. The PING latch was left as it is, and its
  owned-core residual was the open item *An owned core `NATSSink` whose abandoned publish leaves its
  buffer undrained…*, closed by SPEC-114. In the window an orphan-path level call, and `log_foundry.flush()`'s step that
  runs the live sink's own `flush()` outside its timeout, can now block the application's thread
  for up to one `publish_timeout`, about two queued behind the abandoning round, and
  `configure(sink=…)` for its whole swap budget, invariant 4's recorded exception. Decision:
  `docs/decisions/sink-lifecycle/` (*A driver's liveness flag is not evidence*).

- ~~**The model test's lost-line oracle does not read the two lines the exit drain has written
  since SPEC-090, so a run whose exit drain abandons more than one batch fails a gating assertion**~~
  (found while authoring SPEC-099, 2026-11-16; a defect in the test, against invariant 2's oracle).
  `_WORKER_LOST` (`tests/test_invariants_model.py:1956-1960`) matches `batch abandoned after <n>
  emit attempts` and `retry declined after ... the next was predicted`. The exit drain also writes
  `lost <n> event(s); <k> more exit batch(es) abandoned` (`src/log_foundry/worker.py:2667`) and
  `lost <n> event(s); <k> exit batch(es) declined unattempted; ...` (`:2668-2673`), each one line
  for several batches, and the pattern matches neither. The first is measured: in two runs whose
  whole stderr was printed, `deliver-seed790` and `deliver-seed450` at `eda19f32`, the worker had
  two failed runs and stderr held one `batch abandoned` line and one `1 more exit batch(es)
  abandoned`, so `invariant 2 (a failed run's events are in its lost line)` failed. Over every run
  SPEC-099's authoring made, on macOS and in a 4-CPU Linux container, that assertion failed 28 of
  56,000 `deliver` and `http` runs, and a pull request's `CI` runs 32 of them on each of two legs.
  The second line is read from the code and not measured: a declined exit batch is counted in
  `failed_batches` (`worker.py:2638-2641`) without a run, so it can also break `invariant 6 (one
  failed batch per run)`. It was to be closed by the oracle reading both lines with their batch and event
  counts, and holding a declined batch apart from a failed run. SPEC-099's build starts only once
  this item is closed on `main`, because until then its nightly run is red on it every night.
  **Closed by** #393 (`4b7e4b86`): `_WORKER_LOST` is now built by `_worker_lost_shapes()`
  (`tests/test_invariants_model.py:2556` at SPEC-099's merge) from every `_diag.lost("event", …)`
  in `worker.py`, `_TALLY_WRITER` (`:2525`) names the writer of both exit lines, and
  `test_an_exit_drain_tally_balances_the_worker_ledger` (`:2788`) holds a declined batch apart from
  a failed run. Found still listed as open by the 2026-11-18 sweep of §12 and moved here then;
  SPEC-099's start condition is met.

- ~~**No single fault script exists that every sink must pass**~~ (2026-11-14 audit, finding 22; it
  breaks no invariant, and it is why invariants 2 and 7 are guarded sink by sink). The `RIGS` table
  of `tests/sink_rigs.py` (`:700`) is the closest thing. By the sinks frame's reading its doubles
  fail whole calls only, it covers the record-building sinks and leaves out the HTTP family, NATS,
  Sentry and the wrappers, and no double anywhere models "accepted, then the call raised", "peer
  closed between batches" or "client buffer never acknowledged", or compares what the backend holds
  with the ledger. The frame judges that findings 1, 5, 11, 12, 14 and 15 would have been caught by
  one. **Closed by** each sink declaring its acknowledgement class as data, one stateful fake and
  one fault script per class, and one assertion, that what landed once and what was counted once add
  up to the batch with a line for each loss, each sink's permitted departures being rows of the
  table.
  **Closed by SPEC-092** (2026-11-18): `tests/test_conformance.py` runs every shipped sink, per
  constructor variant, under the fault scripts of its acknowledgement class (declared in
  `tests/conformance_classes.py`) against a stateful fake backend, and judges each row by one
  assertion of seven checks. It drives the worker path only, and judges 41 of the 53 variants
  event by event and the 12 whose judged sink offers no `deliver` per batch. Of its 256 rows, 74
  are pinned to the open items that own their defects, 12 are permitted departures quoting their
  records, and 170 pass. Its `unannounced`
  check asks for a loss line per batch rather than for the counts the lines name to add up to the
  events, since the HTTP family names its losses in requests.
- ~~**A sink a swap installs is closed twice with nothing written between when an orphan log armed it
  and a re-entrant `shutdown()` closed it before the swap decided**~~ (SPEC-085; invariant 5).
  Measured at `a0f44b5f`, 2 cells red: the installed sink has one write and closes entered at
  counts 1 and 1. With `shutdown` alone, no `info` first, it is closed once at count 0. **Closed
  by** the one lifecycle command path, or by the swap not arming a sink a shutdown has closed since
  the config named it (the item below says why the config write, not the swap's entry, and which
  takes count). Its two pinned cells retarget a worker that then declines, which SPEC-054 records
  as an accepted trade; the item below says what closing it reverses.
  → **closed by SPEC-097 FR-002**: a `shutdown()` made on a `log-foundry-` thread, or on the
  changing thread, while the sink change registered as the taker of deferred stops is still
  running (its frame on its thread's stack) is deferred to it, and the change runs one stop for it
  once it has released `config._sink_lock`, so the stop no longer takes the installed sink before
  the change decides. Both cells, `reentrant-swap-emit-worker-info+shutdown` and
  `...+shutdown-none`, pass with each sink closed once at write count 1, and the
  `installed-closed-twice` pin is gone.
- ~~**A sink a swap installs is closed twice with nothing written between when a concurrent
  `shutdown()` took it before the swap decided**~~ (SPEC-086's soak; invariant 5). This is the item
  above with the `shutdown()` on another thread instead of inside a sink's code.
  `configure(sink=S)` writes S to the config before its swap decides (`config._change_sink` calls
  `_rebind`, then `_swap_live_sink`). In that window an orphan log arms S and writes to it, and a
  `shutdown()` takes S and closes it. The swap then arms S as the sink it installs, and a later
  take closes S again at the same write count.

  On the no-worker branch, the swap's config write precedes the shutdown's take of S, and its
  swap's critical section follows the drain's last take (before it, the swap declines at entry). None of invariant 5's recorded exceptions
  covers that window. `docs/audits/2026-11-14-probes/lifecycle/p11_swap_arms_a_sink_a_shutdown_closed.py`
  forces it:
  - At `9d70f782`, 7 of 7 forced runs closed S at counts 1 and 1. Both controls closed S once in 7
    of 7: one drops the first `shutdown()`, and the other drops the stale log that keeps the
    swap from returning early.
  - It closed S twice on 5 of 5 runs at each of `31dda162`, `624d817f` (#339), `a0f44b5f`
    (v1.2.0), `5447d26a` and `6bd0b66e`. It is present at every tree measured, so it shipped in
    1.2.0 and is not a regression. #339's serialized `configure()` does not reach it, because the
    `shutdown()` does not take that lock.
  - Unforced, it is the soak's `repeat@<n>` with nothing written between the first close's take
    and the second close's take. The soak was run over its even seeds alternately at `5447d26a`
    and `9d70f782`, at loads of 28 to 82. It found 1 such report in 9,000 runs at `5447d26a` and 3
    in 9,000 at `9d70f782`. In each, the only arm between the two takes was the swap's arm of the
    sink it installs, traced by caller. At `9d70f782` all 3 arms were on the no-worker branch. At
    `5447d26a` the one arm, `emit-seed1238`, was after `Worker.retarget`. Of 14 more found at
    higher load at `9d70f782`, 9 were on the no-worker branch and 5 were after `Worker.retarget`.
    In every one, the first take was a `shutdown()`'s.
  - The one other `repeat@<n>` at each commit is not counted here: `emit-seed1582` and
    `deliver-seed600` each had a write after the first take. At `emit-seed1582` that write made no
    arm because the swap's arm had already made the sink owed, so the soak's rule, which looks for
    a writer's arm, reads a close the write owes as unowed. At `deliver-seed600` the writer armed
    before the take, which is the race of the orphan-log item, still open. Whether its second close is
    owed depends on how that item closes. The higher-load set had 4 more like `emit-seed1582`.
  - SPEC-086's `deliver-seed962` has the same record. It is not #339's double close, as SPEC-086
    and `check_unowed_repeat`'s docstring call such an arm, because the take ahead of the swap's
    arm is a `shutdown()`'s, which #339's lock does not cover. The take after it is often a
    later `configure()`'s stale take, as at `deliver-seed1366` and `http-seed1106`.

  After `Worker.retarget` the same arm is reached only through two windows invariant 5 already
  records: a `shutdown()` that gave up waiting for the swap's decision, and a swap that retargets a
  worker built during the shutdown. There the recorded consequence is a sink left open; this is a
  second consequence, a sink closed twice. It is unforced. Where the retarget declined, it is the
  redundant close SPEC-054 accepted as a trade. That trade is recorded in
  `docs/decisions/pipeline/one-lifecycle-owner-the-bookkeeping-around-the-two-emit-paths-exists-once.md`,
  in SPEC-054 and its delivery doc, in `_swap_sink`'s docstring, and in
  `tests/test_shutdown_lifecycle.py::test_a_declined_swap_re_arms_a_sink_already_closed_and_that_is_the_trade`.
  Its text names a declined swap only, so the no-worker half of this item reverses no recorded
  decision.

  Three docstrings state as correct or complete what this item disproves:
  - `_shutdown_worker`'s "the one not covered";
  - `_swaps_to_await`'s claim that its snapshot holds every swap whose decision may still be ahead;
  - `_swap_sink`'s no-worker paragraph, which arms the new sink after the drain's last take.

  **Closed by** one of two routes:
  - **The one lifecycle command path.**
  - **The swap withholding its arm of the sink it installs** where a `shutdown()` or the exit drain
    (a `_close_owed` take) has taken that sink since the config named it. This applies on the
    no-worker branch, and on the branch after `Worker.retarget` only for a `declined` verdict.

  The withhold has three bounds:
  - **The take must be a `_close_owed` take, not any take.** Through an unserialized pair of
    `configure()` calls, a second swap's stale loop can take S before the first swap's retarget
    adopts it, and the worker then writes S. At `027b39a5`, S's closes were `[1, 2]`, which is
    correct. A withhold keyed on any take left `[1]` with two writes: written after its last close
    and owed by nobody. A third diff reviewer measured this, 3 of 3.
  - ~~**On `fenced` and `unfenced`, the swap's arm stays.** It is the only arm the worker's new sink
    gets.~~
    > Narrowed by SPEC-108: on `fenced` and `unfenced` the arm stays only where the marking take
    > saw no worker or saw it unretired, or the section cedes a kept sink. Where the take saw the
    > worker retired, that worker cannot write the sink again and the change arms nothing. See
    > `docs/decisions/pipeline/a-shutdown-waits-for-a-swap-in-flight-to-decide-and-a-swap-releases-only-what-the-record-owes.md`.
  - **The mark is per sink change.** It is published lock-free before `_rebind`, as
    `_swaps_running` is, because taking `_state._lock` there would add an acquisition to counts
    that tests pin. One global slot is overwritten by an unserialized or re-entrant `configure()`.
    It is cleared in `_change_sink`'s `finally`, or it holds a superseded sink strongly, which four
    SPEC-081 tests in `tests/test_ownership_record.py` refuse. It needs a home in the lifecycle
    inventory and the fork roster.

  A withhold keyed on the config write was measured on both branches at `4cda14ba` and
  `027b39a5`, and then removed:
  - p11 closed S once in 3 of 3 runs.
  - The whole suite failed only the trade test and the two `installed-closed-twice` pins of the
    item above, which are `declined`, plus tests that inventory or bound the mutant's own scratch
    globals. The SPEC-035 FR-003 tests stayed green, because the next orphan log re-arms S.
  - A mark taken at the swap's entry instead left p11 at 3 of 3 double closes.

  The no-worker half can land alone. The `declined` half reverses SPEC-054's recorded trade: it is
  a rewrite of that decision file in place, and Andrew's call.
  → **closed by SPEC-097 FR-001**, by the second route with its three bounds as written: a
  non-re-entrant change publishes its operation before `_rebind`, a `_close_owed` take of the sink
  it installs marks it withheld, and a withheld change does not arm that sink on the no-worker
  branch or after a `declined` retarget; ~~on `fenced` and `unfenced` it keeps its arm~~ (narrowed
  by SPEC-108 to a take that saw no worker or saw it unretired, or a cede). On the build,
  `p11_swap_arms_a_sink_a_shutdown_closed.py`'s `forced` variant closes S twice in 0 of 7 runs,
  every run's closes entering at `[1]`. The `declined` half reverses SPEC-054's trade, by Andrew's
  answer of 2026-11-16, and the trade test is rewritten as
  `test_a_declined_swap_does_not_re_arm_a_sink_a_stop_closed_so_the_trade_is_reversed`.
  ~~A `fenced` retarget reached through an expired wait still closes the installed sink twice; that
  is the open item *A `fenced` retarget whose stop's wait ran out…*.~~ → SPEC-108 closed that
  window. What remains of that item is the narrowed open item *A sink change a shutdown withheld
  still arms the sink it installs where the marking take did not see the worker retired or its
  section cedes a kept sink…*.
- ~~**`flush()` called on the drain thread waits on itself**~~ (SPEC-068 spec review; invariant 3;
  corrected in place by SPEC-085). A sink's `emit` that calls `flush()` waits on the thread it
  runs on: measured at `a0f44b5f`, `flush(timeout=2.0)` takes 2.00 s, `flush(timeout=None)` does
  not return, and a later `shutdown(timeout=5.0)` expires. ~~`configure(sink=…)` called there
  waits on itself too: a 5.007 s stranded swap.~~ At `a0f44b5f` a `configure(sink=…)` made from
  `emit` on the drain thread returns in 0.00 s with two announced lines. SPEC-068 FR-006 closed
  this shape for `shutdown()` only. **Closed by** a decided answer for a flush made on the drain
  thread, which needs a new `FlushResult.reason` on a frozen public surface (SPEC-034)~~, and a
  swap that does not wait on the thread it runs on~~.
  → **closed by SPEC-097 FR-003**, the decided answer (Andrew, 2026-11-16): a `flush()` made on
  the live worker's drain thread, compared by identity with its `_thread` rather than by name,
  returns at once with `ok` false and the new reason `"re-entrant"`, before it sweeps a span,
  opens its window, queues a marker or flushes a sink's client. `tests/test_reentrant_flush.py`
  holds `flush(timeout=None)` from a sink's `emit` to returning within 0.5 s with nothing queued
  and no ledger term moved; the three `drain-flush` cells and the 33 they withheld pass, and the
  pin is gone.
- ~~**`shutdown()` called from a signal handler deadlocks for good when the signal interrupts a
  library lock section**~~ (2026-11-14 audit, finding 3; invariants 1 and 3). `Runtime._lock` is a
  plain `threading.Lock` (`_lifecycle.py:1018`) and `_shutdown_worker` takes it at `:5273`, so a
  handler that runs on a thread already inside one of the library's lock sections waits on its own
  thread. `docs/audits/2026-11-14-probes/lifecycle/p1a_signal_shutdown_injected.py` raises `SIGTERM`
  at the first line inside `_flush_live_sink`'s section (`:5688`), patching no library code, and the
  handler's `shutdown(timeout=2)` never returns. `lifecycle/p1b_run.py`, with a one-shot timer at a
  random instant and nothing injected, hung 6, 19 and 40 of 200 fresh processes in its three loops
  in the lifecycle frame's run; those loops spend nearly all their time inside lock sections, so the
  rate is an upper bound for a real program, and the mechanism does not depend on the rate. The
  frame found the handler blocked on `Runtime._lock`, the close registry's lock, `Worker._lock` and,
  by inference, the queue's mutex. SPEC-088 adds the event ledger's registration lock, taken by a
  thread's first credit, once per pass of every `health()` and `shutdown()` reading, and around
  `shutdown()`'s once-per-count check, and never with a lifecycle lock held: a worker's build,
  which runs under `Runtime._lock`, reads the hand-over count without it (`_ledger.handed_unlocked`,
  SPEC-088's diff review), so the two are never nested in either order. It is an `RLock`,
  so a handler or a `__del__` that logs or reads on the thread already inside it re-enters rather
  than waiting on itself, which with a plain `Lock` it did (the plan review's `premise_3b`).
  SPEC-089 adds `flush()`'s two window reads, taken on the caller's thread as `health()`'s is, so
  a `flush()` started while another thread is inside the lock's section waits for it, and the
  drain's reading when it answers a counted marker, which **only tries** the lock: a `flush()` or
  `shutdown()` made inside the section waits on the drain, so a drain waiting on the lock waited
  on its own waiter, and `flush(None)` from a collector callback never returned (SPEC-089's second
  diff review). SPEC-091 adds `decorator._sweep_lock`, which the drain thread now takes every
interval, and which every close and `flush()` takes. It is an `RLock` entered only through
`_sweep_hold`, and every site first asks whether its own thread already holds it, so a handler
that calls `flush()` or closes a span on a thread inside a sweep does not wait on its own thread:
its sweep takes nothing and its close is deferred to the holder. The drain waits for it at most
`worker._SWEEP_WAIT`, so a thread holding it that then waits on the drain is not waited on in
turn, and a sweep takes the queue's mutex for at most the same bound and takes no other lock while
it holds the hold (SPEC-091's diff review, frame 2), so a handler inside the queue's section on
another thread that then takes the hold is not waited on either. A handler on a thread inside any of
the other locks still waits, and a handler inside the queue's own section that closes a span waits
on that section from its own thread: the close's submit takes the queue's mutex, a plain `Lock`.
That last hang is the standard library's and predates SPEC-091: on the base `33a44e99` a traced
close made while its thread holds the worker queue's mutex does not return either. One nesting remains, and it is
  the caller's code that makes it: `_ensure_sink()` runs under `Runtime._lock`, so a
  `sink_factory` that logs on a thread with no cell yet takes the registration lock while holding
  `Runtime._lock`; the reverse order needs a `__del__` that makes a lifecycle call, or logs,
  while the registration lock is held (SPEC-088's second diff review). **The documents promise this caller, and the code breaks the
  promise.** `docs/invariants.md`, in invariant 5's recorded exceptions, describes what a re-entrant
  `shutdown()` made from "a signal handler" leaves behind, and
  `docs/decisions/pipeline/a-shutdown-waits-for-a-swap-in-flight-to-decide-and-a-swap-releases-only-what-the-record-owes.md`
  does the same at lines 71 and 111. Both treat the handler as a caller that returns, and neither
  says the call can deadlock; §13 records only the finalizer form of this hazard. **Closed by**
  lifecycle commands serialized through one owner, where a re-entrant caller is queued or refused
  rather than taking a lock, which Andrew took on 2026-11-14, to be prototyped against the
  adversarial model test before it is committed to; and by the emit path's queue mutex being covered
  too; the item *One stable stop signal per sink changes a documented public protocol* names the
  decisions that path meets. The spec that fixes it makes those two documents true; it does not
  reword them to match the defect.
  → **closed by SPEC-097 FR-004 and FR-005**: the locks a lifecycle call takes on its own thread
  are `RLock`s read for ownership (`Runtime._lock`, the close registry's, `Worker._lock`, the
  worker queue's mutex with its conditions rebuilt on it, `config._config_lock`,
  `decorator._sweep_lock` and `decorator._loss_lock`), and a `shutdown()` or `configure()` made on
  a thread that owns one, or that is inside its own `flush()`'s wait on its marker, is held there
  and runs at the end of the public call the thread was in, before any later stop; a `flush()`
  returns `"re-entrant"`. `p1b_run.py` reads 0 of 200 hung in every mode in three runs, and all
  eleven rows of `spec097_signal_in_section.py` return, ported as
  `tests/test_signal_handler_calls.py`. A level or traced call made there re-enters the lock,
  which `spec097_reentry_sweep.py` runs in every section its three workloads reach, with none
  failing, and prints the sections it does not reach, each fork-repair or drain-thread only; a
  run of the suite under the re-entry recorder (`tests/_reentry.py`) records no other re-entry.
  The queue's mutex is covered: a traced close made while its thread holds it now returns (the
  probe's `submit/span` row). The two documents this item names are made true: invariant 5's
  re-entrant exception is struck, and the pipeline decision's re-entrant paragraph rewritten, both
  dated. A handler that calls `shutdown()` and then `os._exit()` exits before the held stop runs,
  so nothing is drained, where it hung; the README says so. Three residuals stay open:
  *A signal handler that interrupts `_FactorySink`'s claim read…*, *`ConsoleWriter._lock`
  stays a plain lock…* and *A handler landing inside an `Event`'s own lock…*.
- ~~**`shutdown()` called from a sink's own `close()` waits out the closer grace on that same close**~~
  (2026-11-14 audit, finding 20; invariant 3, whose bound still holds).
  `docs/audits/2026-11-14-probes/lifecycle/p3_reentry_from_close.py`: the nested call returned after
  2.00 s, which is `DEFAULT_CLOSER_GRACE`, on the orphan path and the worker path and with
  `timeout=None`, with nothing on stderr, while a `flush()`, a `configure()`, a log and a span made
  from the same place returned at once. The wait is `_close_owed`'s bystander wait
  (`_lifecycle.py:4915`, `:4967`) on the close the caller is itself inside. It is a sibling of the
  drain-thread self-wait item above. **Closed by** the one lifecycle command path of the item above,
  or by `_close_owed` not treating a close running on the calling thread as one to wait for.
  → **closed by SPEC-097 FR-002**: a `shutdown()` made on a running stop's own thread, or on a
  `log-foundry-` thread while a stop runs, is merged into that stop and returns at once, the
  running stop being its effect. `p3_reentry_from_close.py` reads `outer=0.00s` on all six
  `shutdown` rows, each sink closed once and the state `CLOSED`; the four `nested-shutdown` cells
  and the 52 they withheld pass, and the pin is gone.
- ~~**A dead sink whose target is already zero at the stop is handed the exit backlog in
  `batch_size` submissions, and its own per-batch lines are not aggregated**~~ (SPEC-090 FR-001
  rule 4 and FR-003; invariants 2 and 11). FR-003 aggregates the worker's abandon and decline
  lines at exit, but not the lines a sink or the delivery engine writes per batch: `HTTPSink`'s
  `lost 1 request(s)`, the engine's `absorbed a failure while delivering a batch`, and its line
  for a run that settles with loss. Those follow the number of exit batches. An abandoned exit
  batch leaves the size target as it was, so with a target at the cap the exit sends the backlog
  in about one batch per 1,000 events; but when the target is already zero at the stop, because
  the last steady batch failed or nothing was measured, every exit batch is `batch_size`
  submissions. `docs/audits/2026-11-14-probes/core-pipeline/spec090_dead_http_exit.py` (a
  refusing `HTTPSink`, 10,000 spans at exit, `max_retries=3`), on 3.13.1 and 3.12.12 alike: in
  `zero` mode the build made 16,016 opener calls and wrote 1,004 `log-foundry:` lines with
  `failed_batches` 1,001, where the tree before SPEC-090 (`75e7bf1e`) made 336 calls and 23 lines
  with 2; in `cap` mode the build made 321 calls and 22 lines with 20, against 321 and 21. Every
  event is still counted and announced; what grows is the sink's work and stderr. **Closed by**
  one of: the exit drain reading a target of zero as the cap, since at exit nothing waits for a
  failing sink to recover; or, after the first abandoned exit batch, declining every later one
  unattempted, as FR-003 already does once a retry is declined, which changes what a dead sink
  at exit is sent; or a channel through which a sink's per-batch loss line is tallied by the
  worker at exit, which is new sink-contract surface. ~~None is measured yet.~~ The zero-target case
  is the shape of a sink that died during the run rather than at `shutdown()`, since its last
  steady batch failed before the stop, so it is probably the commoner way a sink is dead at
  exit. The closure that reads a zero target as the cap pulls the opposite way from the next
  item's (*The exit drain sizes a batch from a rate it measured earlier…*): it makes the first
  exit batch, which is never declined, 1,000 events.
  → **closed by SPEC-103 FR-001**, which folds the lines and keeps the batches. From the first
  abandoned exit batch on, the lines a sink or the delivery engine writes inside each later exit
  batch's sink call are folded into one line per distinct text. Each folded line carries its
  summed count and ends `; <k> line(s) folded at exit`, and is written with the exit tallies, or
  by `stop()` before its expiry line. The worker's own lines and every count that is not an
  increment, a running total or a snapshot, are never folded. The calls are unchanged, and Andrew accepted that on 2026-11-17 ("Fold lines, keep
  batches"). `spec090_dead_http_exit.py zero 10000 3`, before at `4599a0c5` and after at
  `f28f17d4`, on 3.13.1 and 3.12.12 alike: 16,016 opener calls, 1,004 lines and `failed_batches`
  1,001 before; 16,016, 6 and 1,001 after. `cap` mode: 321, 22 and 20 before; 321, 4 and 20 after.
  The closures named above were each measured and rejected, as were the growth designs tried after
  them:
  - reading a zero target as the cap expired the join of a sink that recovers by exit;
  - declining every later exit batch delivered 68 of 4,002 events behind one poisoned batch,
    against 3,002;
  - the channel, in the crude form that hushed every later line into one count, lost each line's
    detail. The fold is that channel refined, with one line per distinct text;
  - setting the target from a failed batch's rate, and four ways of growing exit batches behind a
    zero target, each broke the `shutdown()` budget for some cost shape.

  The last of the growth designs, at `7f400f51`, ran the drain 1.60 to 6.42 s past a 0.5 s
  deadline for a black-holed `SQSSink` that turned slow mid-exit (`spec103_sqs_slowdown_exit.py`).
  Decisions: `docs/decisions/pipeline/` (*A backlog drains in larger batches, and capacity is not
  a setting*) and `docs/decisions/failure-paths/` (*One module writes every diagnostic…*).

- ~~**A JetStream `NATSSink` whose `publish_timeout` is shorter than half the flush interval loses
  the tail of a backlog batch**~~ (SPEC-090 FR-004; invariant 2). Since SPEC-090 a batch under a
  backlog grows to what the sink delivers in half a flush interval, 0.5 s at the default, and
  `NATSSink` bounds a whole call by one `publish_timeout` with one JetStream ack per event, so a
  budget shorter than that, or an ack time that grows more than twentyfold between one batch and
  the next, is handed a batch it cannot finish: the events past the deadline are left unattempted
  and counted lost and announced, never silent; with a steady ack and the default 10 s budget it
  did not arise in the runs below. Before SPEC-090 the same loss needed ten spans' acks to outlast
  the budget, so the window is wider now, not new.
  `docs/audits/2026-11-14-probes/core-pipeline/spec090_nats_ack_backlog.py 0.002 200 0.2` (a 2 ms
  ack, 200 spans, a 0.2 s budget), at `be686953` on 3.13.1 and 3.12.12: 193 of 400 acked,
  `health().sink.failed` 208, four `deliver` calls, the largest 210 and 206 events, two of them
  cut at the 0.2 s budget, and `flush()` returned `reason='sink-flush'`; `failed` also counts one
  event per cut batch as `unconfirmed`, whose ack may have landed, so the two can add past 400.
  At `75e7bf1e`, before
  SPEC-090, the same run acked all 400 in 20 calls of 20 events, the longest 0.049 to 0.076 s.
  At the default budget, `spec090_nats_ack_backlog.py 0.002 200 10` at `be686953`: all 400 acked,
  `failed` 0, the longest call 0.505 to 0.510 s. **Closed by** `NATSSink` answering an event its
  deadline left unattempted as `RETRYABLE`, since it never reached the driver and a resend cannot
  duplicate it, so the worker resends the tail rather than losing it. That is a change to a sink's
  verdict, which SPEC-090 left to the sinks track.
  → **closed by SPEC-102 FR-001 and FR-002**: an event a round's deadline left unattempted beside a
  published one is `RETRYABLE` and not sink-counted, and its `publish_timeout` line is `LAST`, so
  the worker's existing rounds resend the tail and count and name only what is still unresolved
  when the run ends. `spec090_nats_ack_backlog.py 0.002 200 0.2` at `b35ad63a`, `00ec9029` and
  `06b7ff41`: on 3.13.1, 19 of 20 runs acked 400 of 400, `sink.failed` 2 to 4, equal in each to
  its `JetStream publish abandoned` lines, the unconfirmed publish invariant 2 records, and no `publish_timeout`
  line; the twentieth acked 361, counted and named, and the diff review's 60 runs acked 400 in
  58, each miss counted and named, which was the open item *A JetStream `NATSSink`
  backlog batch whose delivery outlasts the worker's rounds still loses its tail*, closed by
  SPEC-114. On 3.12.12, 3 of
  3 acked 400. At 10 s, 400 of 400 with `failed` 0 on both. A tail behind an abandoned publish that
  is still pending when the rounds run out is still lost, counted once and named by `refused by
  NATSSink after others landed`; on the exit drain the waits between rounds are zero, so such a
  tail is lost there unless that publish finishes between two rounds. Decision:
  `docs/decisions/sink-delivery/` (*An event a NATS round never handed to the driver is
  resendable*).
  > **Superseded in part by SPEC-104.** A round made within one `publish_timeout` of the
  > abandonment now waits for that publish until its window ends, on the exit drain too, so a tail
  > behind a publish that finishes inside its window is delivered there; only a longer stall still
  > costs it, counted once and named. The resolved item *A `NATSSink` whose abandoned-publish
  > latch is armed…* carries it.
- ~~**`SQSSink.MAX_BYTES` is below what the service now accepts, and neither SQS nor SNS sink lets
  a caller match a destination's own limit**~~ (2026-11-14 audit, raised by the sinks frame from
  memory; read against the live AWS pages on 2026-11-15 and 2026-11-16 while SPEC-096 was authored;
  invariant 2's `dropped_oversized`). The class holds 256 KiB (`sinks/sqs.py:186`), and an event
  whose message exceeds it is dropped and counted (`:690`). AWS raised the limit on 2025-08-04
  ("Amazon Simple Queue Service (Amazon SQS) has increased the maximum message payload size from
  256 KiB to 1 MiB", *What's New*, posted Aug 4, 2025), and a queue's `MaximumMessageSize` is now
  "An integer from 1,024 bytes (1 KiB) to 1,048,576 bytes (1 MiB). Default: 1,048,576 bytes (1
  MiB)" (`CreateQueue`). So the sink
  drops an event between 256 KiB and 1 MiB that a queue at the service default would take, and
  sends one that a queue configured below 256 KiB refuses; when that refusal is the whole call, the
  call's other events are lost with it, counted in `failed`
  (`docs/audits/2026-11-14-probes/sinks/spec096_destination_below_limit.py`, case S4). `SNSSink`
  has the second half: a topic's `MaximumMessageSize` defaults to 262,144 bytes and may be raised to
  1,048,576, and `SNSSink.MAX_BYTES` (`sinks/sns.py:70`) cannot follow it. **Closed by** SPEC-096,
  which gives both sinks a `max_message_bytes=` argument. → **closed by SPEC-096 FR-001 to
  FR-004.** Both sinks take `max_message_bytes`, keyword-only and appended, refused at
  construction outside 1,024 to 1,048,576, the range a queue's or topic's `MaximumMessageSize`
  takes. `None`, the default, keeps `MAX_BYTES`, 262,144, as the limit, read through `self` as in
  1.x, so a caller who passes nothing sends, entry for entry and byte for byte
  apart from each `Id`, the requests recorded at `10ba21ee`
  (`tests/data/spec096_requests_10ba21ee.json`). Each run of `emit` applies one effective limit, read once, to every
  message and to each request's sum, capped at 1,048,576, so a `MAX_BYTES` raised past 1 MiB now
  drops each message over 1 MiB alone, counted in `dropped_oversized`, rather than sending a
  request the service refuses whole, and `SNSSink` costs a request in UTF-8 bytes, as the topic
  does. The default stays 256 KiB by Andrew's choice of 2026-11-16. Decision:
  `docs/decisions/sink-delivery/` (*A destination limit the caller can configure is a constructor
  argument, defaulting to the 1.x value, under the service's ceiling*). The `KinesisSink` item
  filed with this one stays under *Open*.
- ~~**A span's events stay on the span until it closes, so a process killed mid-handler loses the
  whole root span**~~ (2026-11-14 audit, finding 8; invariant 2 cannot count this loss, and no
  document states it). By the core frame's reading, only the close, or a `flush()` called on the
  same thread or task from inside the traced code, moves a span's buffer to the worker: the worker's
  time and count triggers read the queue only, and `shutdown()` does not sweep.
  `docs/audits/2026-11-14-probes/core-pipeline/p12_kill.py`: a `SIGKILL` 3.5 s into an open root
  span delivered 0 of its 51 events and 9 of 9 from its closed child spans, and a `SIGTERM` straight
  after five spans closed delivered 0 of 15 with nothing on stderr. `README.md:1455-1512` covers a
  Lambda freeze and not a timeout or out-of-memory kill, and neither the README nor this document
  says that a `SIGKILL`, a `SIGTERM` or `os._exit` loses what is buffered. **Closed by** Andrew's
  decision on whether an open span's events leave before the span closes, and then by whatever that
  decision needs. Shipping them on the worker's interval is the orchestrating session's proposed
  direction; it was put to him as his call, with no recommendation attached, and was unanswered when
  this was written. Whichever way he answers, the documents still owe the sentence that a kill loses
  what is buffered.
  → **closed by SPEC-091.** Andrew answered on 2026-11-15, "Ship every ~1s (Recommended)": every
  open span is registered, the worker is built when the first span opens, and about once a flush
  interval the drain thread takes what each open span holds past its `span.start`; `flush()`
  reaches every open span and the exit drain sweeps before it drains. `p12_kill.py`, before, in the
  core frame's run at `a2cd4b36`: the `SIGKILL` root span delivered 0 of 51. After, on SPEC-091's build over
  `33a44e99`, on 3.13.1 and 3.12.12: 50 of 51, the missing one its held `span.start`, and 9 of 9 from the
  closed children. The `SIGTERM` case still delivers 0 of 15 on both: those five spans had closed
  and were queued, so no sweep of open spans reaches them, and the default disposition skips
  `atexit`. What a kill still loses is stated in §13 and the README. Decision:
  *An open span's events ship on the worker's interval* (`docs/decisions/pipeline/`).
- ~~**An empty batch submitted after a `shutdown()` is counted as queued, counted as submitted after
  shutdown and announced as a lost submission**~~ (SPEC-085; invariant 2). Measured at `a0f44b5f`,
  8 cells red: `flush` then `shutdown` from the setter during the worker's build: the span is
  delivered once, yet `queued=1` with an empty list on the retired queue,
  `submitted_after_shutdown=1` and one "lost 1 submission(s)" line. `shutdown` then `flush`:
  `queued=2`, `submitted_after_shutdown=2` for one span. **Closed by** not submitting, or not
  counting, a batch with no events.
  → **closed by SPEC-091 FR-004.** `decorator._flush` submits nothing when the list it detached is
  empty. The worker is now built when a span opens, so the setter's `flush` and `shutdown` run
  before the span exists and the eight pinned cells passed even before the guard; the guard closes
  the shape for a close whose open-time build failed. The `empty-submission` pin is removed from
  `tests/model_pins.py` and its eight cells pass.
- ~~**The exit drain sends the whole backlog as one batch, and a budget that expires inside it loses
  that batch behind a promise of a count that never comes**~~ (2026-11-14 audit, finding 9; invariants
  2 and 3). `Worker._final_drain` gathers everything queued into one list and emits it once
  (`worker.py:1804-1817`), and when `shutdown()` expires the line says the events in flight are
  "counted when the emit returns" (`:1449-1450`), which at interpreter exit they never are.
  `docs/audits/2026-11-14-probes/core-pipeline/p04_exit.py 0.02 10000`, in the core frame's run: the
  exit took 30.3 s, the sink was handed 19,980 events in one call and had taken 11,630 of the 20,000
  when the process ended, `close()` never ran, and that one stderr line was the only trace of the
  8,370 lost. **Closed by** draining the backlog at exit in batches of the worker's own size, so
  that an expiry costs one batch, ~~and by an expiry line that counts the batch in flight or stops
  promising to~~ — narrowed by SPEC-088 FR-002 item 4 to its capacity half: the batch in flight is
  in `health().events.in_flight` at the expiry and the line names that gauge in place of the
  promise (`p04` on the branch: `19980 event(s) in flight (health().events.in_flight)`).
  → **capacity half closed by SPEC-090 FR-002 and FR-003.** The exit drain continues the steady
  drain's batch and sends the backlog by the same rule, taking at most the entries queued when it
  began, and declines unattempted a later exit batch predicted to end past the deadline, counted
  in `failed_batches` and `batch_lost` and announced in one line. `p04_exit.py 0.02 10000` at
  `75e7bf1e`, before: the process took 30.3 s on 3.13.1 and 3.12.12, the sink received 11,220 and
  11,710 of 20,000 events in 2 calls, the largest 19,980 events, `close()` never ran, and the one
  line named `19980 event(s) in flight`. At `be686953`, after: the process exited in 29.9 s and
  29.8 s, the sink received 11,082 and 10,740 events in 60 and 61 calls, the largest 234 and 200
  events, `close()` ran, and one line counted the rest, `lost 8918 event(s); 49 exit batch(es)
  declined unattempted` on 3.13.1 and `lost 9260 event(s); 53 exit batch(es) declined
  unattempted` on 3.12.12, each adding to 20,000 with what the sink received. Decision:
  `docs/decisions/sink-lifecycle/` (*The exit drain declines a retry, or a later batch, predicted
  to end past the shutdown deadline*).
- ~~**The queue holds 10,000 submissions and a batch is 10 submissions, and neither can be changed**~~
  (2026-11-14 audit, finding 10; invariant 2's `dropped` term). `Worker.__init__` sets both defaults
  (`worker.py:361-363`), `_lifecycle.py:3796` builds the worker with them, and `configure()` exposes
  neither (`config.py:272-284`). `docs/audits/2026-11-14-probes/core-pipeline/p13_burst.py`, in the
  core frame's run: 30,000 spans in 0.42 s against a sink taking 20 ms a call lost 19,820
  submissions to `dropped`, counted and announced, and the backlog then left in 1,018 calls of
  exactly 20 events over 23.5 s. **Bounded by a settled decision, which nothing has reopened:** the
  worker's tunables are unreachable from `configure()` by *A frozen surface is keyword-first, and
  says what it will not grow* (`docs/decisions/public-api/`; invariant 10). The arc plans capacity
  beside the exit drain, and Andrew's decisions of 2026-11-14 name neither. **Answered
  2026-11-15.** Asked "For burst capacity, should the worker send larger batches under backlog, or
  expose settings?", Andrew answered "Larger batches, no setting". So that decision stands, the
  worker's tunables stay unreachable from `configure()`, and the remedy for the burst loss is that
  the worker sends larger batches when a backlog exists. ~~The item stays open because that is not
  built.~~ ~~**Closed by** a spec that sizes the queue and the batch without a new public argument and
  leaves that decision standing, or by Andrew rewriting the decision to admit a capacity setting;
  which of the two is his to say.~~ **Closed by** a later spec of arc `audit-2026-11-14` that has
  the worker drain a backlog in larger batches without adding a setting, measured against
  `docs/audits/2026-11-14-probes/core-pipeline/p13_burst.py`. → **closed by SPEC-090 FR-001**,
  with no setting added and the queue unchanged: while a backlog waits, a batch grows by whole
  submissions up to what the sink delivers in half a flush interval, never past 1,000 events unless
  it holds at most `batch_size` submissions, and with nothing waiting it is the count trigger's
  batch. `p13_burst.py` at `75e7bf1e`, before: a 0.39 s burst on 3.13.1 dropped 19,850
  submissions and drained the rest in 1,015 calls of 20 events over 27.1 s, and a 0.94 s burst on
  3.12.12 dropped 19,620 and took 1,038 calls over 25.8 s. At `be686953`, after: a 0.47 s burst on
  3.13.1 dropped 10,269 and drained in 41 calls, the largest 1,000 events, in 0.5 s, and a 0.39 s
  burst on 3.12.12 dropped 13,660 and drained in 35 calls, the largest 1,000, in 0.6 s. The drops
  move with the burst's speed, so `spec090_burst_gated.py` holds the first emit until the queue is
  full: it dropped 19,990 on both trees, and the released backlog then took 1,000 calls of 20
  events over 26.91 s and 26.63 s before, and 22 calls, the largest 1,000, in 0.52 s and 0.69 s
  after. Decision: `docs/decisions/pipeline/` (*A backlog drains in larger batches, and capacity is
  not a setting*).

- ~~**A driver exception class can still stop `delivery_error` building the dual type, or raise
  from it.**~~ (invariant 1; no spec — found by the stored-name sweep's third diff review,
  2026-11-15) → **closed by the driver-error rework** (no spec, 2026-11-15).
  `sinks/_driver_error.py` copies a driver's class into one derived from `SinkDeliveryError`, and
  the stored-name sweep had moved its name, qualname, module, doc and bases reads onto stored
  values. Five ways in remained, each reproduced at `0ecb77b3`: `built.__cause__ = err` ran a
  raising `__setattr__` or `__cause__` setter outside `delivery_error`'s guard, so it raised despite
  `Raises: None`; an `args` property that raised at pickle time raised out of `_reduce`; the cache
  key (`_CLASSES.get(original)`) ran a metaclass `__hash__`, and an unhashable class could not be
  keyed at all; a stored `__module__` carrying `__set_name__` was run by `type()`; and a raising
  attribute property made `_set_attributes` cost the whole dual type. Each left a file sink raising
  the bare original, which `except SinkDeliveryError` misses, or the engine reporting its round as
  unconfirmed. The same class of defect had recurred in three review rounds, so the fix replaced
  the mechanism rather than the sites. `_driver_error` now reads a driver's class and instance only
  through `BaseException`'s, `OSError`'s and `type`'s own descriptors, or by walking a stored
  `dict`'s entries and comparing only exact `str` keys; it keys its cache by `id` with the original
  held in the entry, copies onto the derived class only an exact `str` or `None`, writes the cause
  and the copied attributes through the same descriptors, checks by identity that the class it
  built stores both bases in its MRO, and closes the derived class's `__reduce__` over the original
  rather than reading it back. What remains able to refuse the dual type is what Python's own
  subclassing and instantiation run — a metaclass, `__init_subclass__`, the constructor, and the
  lookups subclassing makes in the original's namespace — inside the one guard, after which the
  original is raised unchanged. `tests/test_driver_error_corpus.py` holds every way in, and its neighbours, as a
  hostile fixture run against `delivery_error`, the derived class's `__reduce__`, `pickle`, a
  traceback line and both file-sink rigs, each fixture asserting the failure it names. Run against
  `6bd0b66e`'s `_driver_error.py`, 22 of its fixtures fail, and every guard in the new module was
  mutation-tested against it. Two readers stay outside the library's reach: `pickle` and
  `traceback` look the class up themselves, so a hostile class hook reached that way fails them on
  the driver's own exception too. Decision: `docs/decisions/failure-paths/` (*The dual type reads
  only what the driver stores, and only Python's own subclassing can refuse it*).

- ~~**`NATSSink` leaves the events past a round's deadline unattempted and counts them in no
  per-event term**~~ (found on SPEC-082's PR, 2026-11-15; invariant 2). `NATSSink._publish_all` stops at the round's
  wall-clock deadline, and an event it has not reached gets no per-event line and no `failed`
  count; the batch's loss then shows only in `failed_batches` and the worker's abandon line. The
  harness sets that deadline to 0.2 s of real time, so on a loaded runner
  `tests/test_sinks_nats_engine_matrix.py::test_the_engine_matches_1x[every-event-unencodable-js-injected-worker]`
  reads `failed` 7 where it pins 9. It failed so in CI run 43726021314 on a branch that changes
  neither `sinks/nats.py` nor the harness, and passes 50 of 50 on a quiet machine on both that
  branch and `ae0b7674`.
  `docs/audits/2026-11-14-probes/core-pipeline/p18_nats_deadline_leaves_events_unattempted.py`
  (the `nats` extra installed) slows the first encode by 0.25 s and prints, at `ae0b7674`,
  `{'failed': 7, 'failed_batches': 1, 'calls': 3, 'publishes': 0}` and
  `log-foundry: lost 3 event(s); batch abandoned after 3 emit attempts`. The test's half is closed:
  `tests/nats_engine_matrix_harness.py`'s `Clock` now drives the round deadline instead of real
  time, so the pinned count no longer depends on runner load, and the same 0.25 s stall now reads
  the pinned 9. **Closed by** SPEC-088's ledger, which places every event of such a run in exactly
  one term, with this probe as the case its build checks, so whether the per-event count and the
  abandon line together count each event once is decided by the identity rather than by reading.
  → **closed by SPEC-088's ledger.** At the commit that merged SPEC-088, run with the `nats` extra, `p18` prints the
  same `{'failed': 9, 'failed_batches': 1, 'calls': 3, 'publishes': 0}` and `lost 3 event(s);
  batch abandoned after 3 emit attempts`, and the worker it drives reads `batch_lost=3` with every
  other exit term zero: each of the batch's 3 events is in one term, once. The sink's `failed` of 9
  is its own per-attempt count in `health().sink`, an upper bound the ledger does not add, as
  `Health.sink`'s docstring and invariant 2 record. The harness hands `Worker._emit` a batch no
  queue took in, so that worker's `in_flight` reads minus 3; the suite's balance fixture checks
  only the workers a test still holds at teardown, and the harness drops its own.
- ~~**`health()` has no event unit, so invariant 2's ledger closes only by adding up stderr lines**~~
  (2026-11-14 audit, finding 18; invariant 2, whose recorded exception at `docs/invariants.md:62`
  stands). `dropped` counts submissions, `failed_batches` counts batches, the sink, orphan and
  in-span terms count events, and nothing counts what was accepted.
  `docs/audits/2026-11-14-probes/core-pipeline/p01_overflow.py`: 36,000 events accepted and 30,030
  delivered, with `dropped=1990` standing for 5,970 missing events.
  `core-pipeline/p05_raise_nth.py`: 300 events lost to ten abandoned batches read as
  `failed_batches=10` in `health()` and as an event count only on stderr. **Closed by** one
  event-unit ledger on the runtime, which Andrew took on 2026-11-14: every accept site credits an
  accepted count and every exit debits delivered, exactly one named loss term or a pending gauge,
  with the balance asserted at `shutdown()` and by a test fixture. The ledger appends event-unit
  terms to `Health` (invariant 10). The existing counters keep their units and the recorded
  exception stands; nothing is reopened. Nor is this the in-library metrics that `CLAUDE.md` rules
  out, ~~which are measurements of the application, to be derived downstream from its logs~~
  (corrected 2026-11-15 while SPEC-088 was authored: the non-goal's words are "derive them
  downstream" and name no subject, so the argument rests on that test). A count of events that
  never reached the sink cannot be derived downstream of the sink, the terms are returned by
  `health()` and shipped nowhere, and they extend the library's account of its own delivery, which
  `Health` already carries.
  → **closed by SPEC-088 FR-001 and FR-004.** `health().events` is an `EventLedger` in events: every
  accept site credits `accepted` before the build and every event leaves through one term, and
  `shutdown()` and the suite's autouse fixture check the balance. At the commit that merged SPEC-088, `p01`'s scenario
  reads `accepted=36000 delivered=30030 overflow_lost=5970` and `p05`'s `delivered=600
  batch_lost=300` (`tests/test_event_ledger.py`).
- ~~**A submission that overflows the queue after `shutdown()` is counted in two loss terms**~~
  (2026-11-14 audit, finding 16; invariant 2). `Worker.submit` counts `submitted_after_shutdown`
  before the put (`worker.py:669-671`) and `dropped` again when the put raises `queue.Full`
  (`:674-680`), although its own docstring says counting a dropped submission in both fields "would
  double-report one loss" (`:657-658`).
  `docs/audits/2026-11-14-probes/core-pipeline/p03_shutdown_race.py 2000`, in the core frame's run:
  `dropped=1994` sat inside `submitted_after_shutdown=11994`, and each of the 1,994 was announced on
  both lines. This is not the item *The after-shutdown submission line announces a loss the final
  drain can still deliver*, which is the 11 submissions the final drain delivered in the frame's run
  of the same probe at 400. (That item is under *Resolved* now, closed by SPEC-117 FR-002.) **Closed by** counting a retired submission only once its put has
  succeeded, or by the event ledger debiting each event to one term.
  → **closed by SPEC-088 FR-002 item 1.** `Worker.submit` reads the retirement count once, after a
  put that succeeded, so an overflowed submission is in `dropped` alone, and every late submission
  is in exactly one of the two: after the drain has ended, eight threads' 2,400 traced calls into a
  queue of 500 read `submitted_after_shutdown=500 dropped=1900`
  (`tests/test_event_ledger_defects.py`). ~~`p03_shutdown_race.py 2000` printed
  `submitted_after_shutdown` below `queued` plus `dropped`~~ — struck by SPEC-088's diff review:
  that comparison is a race, since `submitted_after_shutdown` also counts the late submissions the
  final drain carries, and under load it read `queued=6006 dropped=0
  submitted_after_shutdown=6561`; the probe's readings are recorded in SPEC-088's delivery doc.
- ~~**A drain thread that dies leaves the batch it was holding in no counter**~~ (2026-11-14 audit,
  finding 7; invariant 2). `Worker._terminal_failure` sets `stopped_reason` and announces the held
  work in event-lists, not events, and moves no loss term (`worker.py:1679-1690`).
  `docs/audits/2026-11-14-probes/core-pipeline/p08_worker_death.py`: of 50 spans accepted, 10 were
  delivered, 10 were held by the dead thread and are in no counter, and 30 stayed queued. **Bounded
  by a settled decision:** a dead worker is reported, not restarted
  (`docs/decisions/failure-paths/a-dead-worker-is-reported-not-restarted--and-as-a-reason-not-a-liveness-flag.md`),
  so the 30 later spans that are never delivered are that decision working and are not open here.
  **Closed by** counting the held events in a loss term at the moment the thread dies.
  → **closed by SPEC-088 FR-002 item 3.** `_terminal_failure` debits what the thread held to
  `drain_lost` and its line names that count. At the commit that merged SPEC-088, `p08`'s scenario reads `accepted=100
  delivered=20 drain_lost=20 stranded=60`, and its line says `lost 20 event(s) in 10 undrained
  event-list(s) it held`.
- ~~**A span that fails to open loses its two boundary events uncounted, and a failed close
  undercounts by one**~~ (2026-11-14 audit, finding 17; invariant 2, whose observable puts an event
  that could not be built in `in_span_lost`). The open guard in `decorator._begin` announces and
  counts nothing (`decorator.py:630-635`); the close guard counts `len(span.events)` (`:687`), which
  omits the `span.end` that `:721` failed to build.
  `docs/audits/2026-11-14-probes/core-pipeline/p11_assembly.py`: an injected fault at the open left
  `in_span_lost` at 0 with neither boundary event built, the in-span log being delivered as an
  orphan on a fresh trace; an injected fault at the close lost 3 events and moved `in_span_lost` by
  2; and a traced recursion into `RecursionError`, with nothing injected, left 6 of 398 events
  unaccounted, a split the core frame did not determine. **Closed by** a count at the open guard for
  the two events that call will never build, and one more at the close guard.
  → **closed by SPEC-088 FR-002 item 2.** The open guard counts both boundary events when no span
  was built, and the close guard takes the buffer under `_sweep_lock`, marks the span closed and
  abandoned, and counts what it took plus `span.end` when `Span.ended` is false. At the commit that merged SPEC-088,
  `p11` prints `in_span_lost=2` for (a), moved by 3 for (b), and `unaccounted=0` for (c).
- ~~**A `span.end` built while another thread sweeps the span lands on a buffer already handed over,
  and is lost uncounted once the drain has taken it**~~ (found while authoring SPEC-088, 2026-11-15;
  invariant 2). `decorator._close_span` runs `span.events.append(end_event(span, status, exc))`
  (`decorator.py:721`), which reads `span.events` before it calls `end_event`, so a `flush()` on a
  thread or task sharing the span can detach the buffer during that call (`:459-462`) and the
  append then lands on a list already submitted. This is not the append window §13 records, which
  is `api._log`'s and stays open: that one builds first and appends after, so its event lands on the
  new buffer. `docs/audits/2026-11-14-probes/core-pipeline/p14_end_races_sweep.py`, at `ae0b7674`,
  forcing the interleaving from inside `end_event`: with a sweep only, the sink still received
  `span.end`, because the list was still queued; with a `flush()`, it received `span.start` and the
  in-span log and never `span.end`, with `flush()` truthy, every counter zero and nothing on stderr.
  Unforced, at a switch interval of 1e-6, the ledger prototype saw the late append in 18 of 30
  trials of `tests/test_span_sweep.py`'s sweep-against-close race, which asserts only that nothing
  is delivered twice. **Closed by** SPEC-088 FR-002: the close builds the event before it reads the
  buffer.
  → **closed by SPEC-088 FR-002 item 5.** At the commit that merged SPEC-088, `p14` delivers `span.end` on both rows.
- ~~**A forked child's `health()` reports the parent's `orphan_lost` and `in_span_lost` as its own**~~
  (found while authoring SPEC-088, 2026-11-15; invariants 2 and 12). `Worker._reinit_after_fork`
  zeroes the worker's counters in the child (`worker.py:584-592`), and nothing resets the two
  counters `decorator.py` holds (`:51-52`).
  `docs/audits/2026-11-14-probes/core-pipeline/p15_fork_child_counters.py`, at `ae0b7674`: a parent
  that had lost one orphan log forked a child that read `orphan_lost=1` at the fork and after its
  own work, having lost nothing. **Closed by** SPEC-088 FR-005: the child's ledger starts as what
  its open spans hold, with every loss term zero.
  → **closed by SPEC-088 FR-005.** At the commit that merged SPEC-088, `p15`'s child reads `accepted=2 open_spans=2
  orphan_lost=0` at the fork and `accepted=3 delivered=3` after its span closes, and the parent
  keeps `orphan_lost=1`.
- ~~**The events of a call a `BaseException` cuts short are in no counter**~~ (found while authoring
  SPEC-088, 2026-11-15; invariant 2, whose promise is made for a call that returned). The guards
  catch `Exception` and let a `KeyboardInterrupt` through, by invariant 1, and count nothing on the
  way. `docs/audits/2026-11-14-probes/core-pipeline/p16_interrupt_through_a_guard.py`, at
  `ae0b7674`: an interrupt raised by the sink during an orphan log, and one raised while a span
  opened, each reached the caller with the event gone and `orphan_lost` and `in_span_lost` at 0.
  An in-span log whose build is interrupted is the same case at the fourth guard (`api.py:138`),
  found by SPEC-088's spec review. **Closed by** SPEC-088 FR-002: each guard counts what its call
  can no longer deliver and re-raises the exception unchanged.
  → **closed by SPEC-088 FR-002 item 6.** At the commit that merged SPEC-088, `p16` ends with `accepted=5 orphan_lost=1
  in_span_lost=4 delivered=0` and nothing on stderr, and `p17` ships a log made after an interrupted
  close on the span's own trace and span ids.
- ~~**`flush()` is truthy when the sink lost some or all of the events it flushed, and the settled
  record is divided on whether it should be**~~ (2026-11-14 audit, finding 2; invariants 2 and 7).
  *Measured.* An engine run settles unless nothing was accepted and nothing ended unknown
  (`sinks/_engine.py:1873`), and `flush()` is judged on `failed_batches` alone (`worker.py:910`,
  `:1784`). So a verdict sink that takes 1 of 30 events, drops all 30 or answers `UNKNOWN` for all
  30 leaves `flush()` at `ok=True`, with the loss in `health().sink` and one stderr line
  (`docs/audits/2026-11-14-probes/core-pipeline/p09_flush_barrier.py`, four of its five cases).
  *What a truthy result over a counted loss rests on.* §13's first constraint, *`flush()` reports
  success over events `NATSSink`'s publish deadline absorbed*, calls it "SPEC-026's routing working
  as designed" and says `flush()`'s verdict "is built on `failed_batches`". *An event a sink cannot
  encode costs only itself, and a batch of nothing encodable settles, counted*
  (`docs/decisions/sink-delivery/`) is Andrew's decision of 2026-11-04, recorded under *1.2.0
  stability redesign* in `docs/specs/ARCS.md` and shipped in `docs/release-notes/v1.2.0.md`
  ("`flush()` is truthy and `failed_batches` stays 0 for it", `:126`, and again at `:982`).
  Invariant 7's recorded exceptions restate both, and carry the all-dropped and all-unknown cases.
  *A sink that delivered nothing raises; one that delivered something reports*
  (`docs/decisions/sink-delivery/`) is the routing §13 cites and supports the partial cases only:
  its own fence counts a `flush()` that "returns `True` while everything is lost" as the defect it
  exists to prevent. *What it contradicts.* *`flush()` reports delivery, and answers from the drain
  that carried the events* (`docs/decisions/pipeline/`) says in its entry that "`True` means the
  sink took them" and that "no added path can produce `ok=True` over lost events". `results.py:61`
  says the same ("the sink took them"), and so do `README.md:1374` and `:1414-1417` ("evidence of
  delivery"), while `README.md:767-769` says what the code does. The Lambda handler idiom at
  `README.md:1501-1502` omits the `h.sink` term the general idiom carries at `:1258`, so a handler
  written from it sees none of these losses. *Two closures were weighed, neither the
  default, and the choice was Andrew's.* On 2026-11-14 he accepted the recommendation that `flush()`
  be judged on the ledger's loss total; by the orchestrating session's account he was not told that
  the settled record is divided, ~~so it is not yet a decision, and it was unanswered when this was
  written~~ (answered on 2026-11-15, below). Under (a),
  `flush()`'s truthiness reflects any loss in its window. That fulfils the `flush()` decision, the
  docstring and the README's wording, and it reverses §13's constraint, the shipped consequence of
  the 2026-11-04 decision and invariant 7's recorded exceptions. It costs a behaviour change inside
  1.x for every caller that branches on `flush()`, and a falsy result for losses no retry cures, an
  oversized or unencodable event among them. Under (b), truthiness stays and `FlushResult` gains
  event counts of what was lost in its window, which is additive under invariant 10. That keeps
  §13's constraint, the 2026-11-04 decision and the release notes, and it reverses the `flush()`
  decision's "`True` means the sink took them", `results.py:61` and the README's "evidence of
  delivery". It costs a truthy `flush()` that goes on covering lost events, and every caller having
  to read the new fields to see a loss, the README's handler idioms first. **Answered 2026-11-15.**
  Asked "Should flush() stay truthy over a counted loss and gain loss counts, or turn falsy?",
  Andrew answered "Keep truthy, add counts", which is closure (b). So `flush()`'s truthiness does
  not change, and `FlushResult` gains event counts of what was lost; that they are counts of what
  was lost in the call's window is closure (b)'s wording, the record's reading of "add counts",
  not his. The item stays
  open because none of that is built: SPEC-088 specifies the event ledger those counts are read
  from and leaves `FlushResult` alone. ~~**Closed by** his choice, and then by the side it reverses
  being rewritten in place, dated, with the release notes carrying whatever a caller can see.~~
  **Closed by** the spec of arc `audit-2026-11-14` that adds those counts to `FlushResult` and
  rewrites, in place and dated, the statements closure (b) reverses: "`True` means the sink took
  them" and "no added path can produce `ok=True` over lost events" in the `flush()` decision
  (`docs/decisions/pipeline/`), `results.py:61`, and the README's "evidence of delivery"
  (`README.md:1374`, `:1414-1417`), with the Lambda handler idiom at `README.md:1501-1502` reading
  the loss and the release notes carrying what a caller can see. A staleness risk, not a change:
  SPEC-084 holds a settled run that lost events to `failed_batches == 0`
  (`test_a_capped_stream_never_writes_an_event_twice` in
  `tests/test_stream_sink_partial_write.py`), which is what closure (b) keeps, so the answer
  leaves that assertion as written.
  → **closed by SPEC-089** (closure (b)). `FlushResult` gains `overflow_lost`, `batch_lost`,
  `sink_lost`, `drain_lost` and `stranded`, with `lost` their total, each the change in its
  `health().events` term over the call's window, from before the sweep to the drain's answer;
  `bool()` still reads `ok` alone. A drain dying under the call is waited for until it has debited
  what it held (`Worker._drain_accounted`), which is before its stderr line, so the queue behind it
  reads as `stranded` from then rather than only once its thread has ended. On a worker whose triggers no submission of the case reaches,
  p09's four lossy plans now return a truthy result whose `sink_lost` is 29, 29, 30 and 30, and "all 30 REJECTED" returns `abandoned` with
  `batch_lost == 30` (`tests/test_flush_loss_counts.py`). The `flush()` decision was rewritten in
  place and dated, reversed in part, the result-type decision and invariant 10 refined, the
  docstrings and the README's wording rewritten, the Lambda handler idiom reads `drained.lost` and
  the `h.sink` term, and `docs/release-notes/v1.0.0.md` carries a superseded marker. The counts are
  process-wide and over-count, and a loss a sink counts after its `emit` returned is in none of
  them: the `KafkaSink` and `GooglePubSubSink` item stays open for that.
- ~~**A sink can be released while it is still live inside the graph that replaced it.**~~
  (2026-11-14 audit, finding 4; invariants 5 and 2) → **closed by SPEC-087.** `configure(A)` then
  `configure(MultiSink(A, B))`, or the reverse, closed A at the swap while A was a member of the
  new graph. SPEC-045 had pinned only that it "must not become a loss", with a double that keeps
  accepting after `close()`; a sink that released its transport refuses from then on, so every
  later event it was offered was lost, counted and announced. Both directions were probed with a
  shipped `FileSink` under `docs/audits/2026-11-14-probes/lifecycle/`, and at `a0f44b5f`, as at
  `v1.0.0` and `v1.1.0`, each left 1 of 4 orphan events and 2 of 8 span events in the file;
  `p4_shared_child_swap.py` showed the shared sink closed at the swap and again at `shutdown()`.
  Since SPEC-087 the swap reads the graph it installs once and cedes an owed sink in it rather
  than releasing it, so the sink joins that graph and is closed once, by its holder's forward;
  every release one decision starts carries a keep, so a shipped wrapper's forwarded release
  skips a sink that is kept, lies beneath a sink still owed, or that the decision already closed;
  and the closer's take and the swap's stale take pass over a sink lying beneath one still in
  use. At the commit that merged SPEC-087 both `p4b` probes print 4 lines of 4 and 8 lines of 8 with every loss term
  0, and `p4_shared_child_swap.py` prints `X.closes=1` and `X.events_after_its_close=0` on all
  four rows. `tests/test_shared_sink_swap.py` holds every shipped wrapper in each direction, with
  and without spans, against a double that refuses after `close()` and against a `FileSink`; run
  against `5cb0f449`, every one of its 28 table rows failed. Decision:
  `docs/decisions/pipeline/` (*A swap keeps the sinks the graph it installs holds, and one
  decision closes a sink once*); what the read cannot reach is §13's.

  **Two corrections to this item's own Closed by sentence**, which read: "not releasing a sink
  reachable from the graph just handed over, which is decidable only against a live config
  read". **First, that rule closes one direction only.** In the reverse direction the sink
  released is the outgoing wrapper, which the new graph does not reach, and it was the wrapper's
  forwarded release that closed the live sink; so the closure is the kept read and the keep on
  every forwarded release together (SPEC-087 FR-001 and FR-002). Evidence: at the commit that merged SPEC-087, with
  the keep's skip in `release` replaced by `False` and the read left in place, all 16 reverse
  rows of `tests/test_shared_sink_swap.py`'s table fail and all 12 forward rows pass.
  **Second, "decidable only against a live config read" is wrong as a requirement.** The swap is
  handed the sink it installs and reads nothing else. A rule that does read the configuration at
  each forwarded release was built for SPEC-087 and delivers the same events, on 26 of the 32
  matrix cases as the chosen rule does, and it costs two things: `_swap_sink` then answers from
  module state rather than its argument, which five existing tests that call it directly fail
  on; and a later sink change answers for an earlier one, so with no worker,
  `configure(MultiSink(B, A))`, then `configure(A)` returning at its budget while B's close was
  still running, then `configure(C)`, the first swap's closer reached A after the second swap had
  displaced and closed it, read a configuration that no longer held A, and closed it again: 2
  closes against 1 (SPEC-087 *Evidence*).

- ~~**`configure(sink=object())` is accepted, and every batch is then lost on the drain
  thread**~~ (SPEC-080 frame-2 review; invariant 13) → **closed by SPEC-079 for what `configure()`
  can decide.** Reproduced at `4f0c5741`: a traced call's three events ended in `lost 3 event(s);
  batch abandoned after 4 emit attempts`. `configure(sink=…)`, and the inner sinks of
  `FilteringSink`, `TransformSink` and `MultiSink`, now refuse a value that can never be a sink —
  exactly one of a closed list of builtin types, `_sink_arg._UNPATCHABLE` — with a `TypeError`
  naming the argument and the type. A missing `close` is never refused, and a value that could
  still gain an `emit` is accepted (Andrew's decisions of 2026-11-05); the user-class case that
  never gains one is §13's constraint.

- ~~**`_fork._reinit_primitives` can exhaust memory, not merely hang.**~~ → **closed by SPEC-079.**
  Its container read was `list(container)`, so a `list` subclass with a non-terminating
  `__iter__` reachable from any sink never returned — measured 5.7 GB RSS in nine minutes, with
  the parent unable to kill the child because it was being starved. The module-wide walk is
  deleted; the one walk from the runtime's roots reads every container through its builtin
  base's own iteration, so a subclass's `__iter__` never runs, and bounds every read by
  `_MARKING_CEILING`. A graph genuinely larger than the ceiling trips the marking frontier, which
  degrades to a leaked handle; the repair frontier reads one level and has no visit cap.
  `tests/test_sink_ownership.py::test_a_runaway_container_trips_the_ceiling_and_refuses_everything`
  runs it in a real child.

  > **Superseded in part by SPEC-081.** A trip no longer degrades to a leaked handle by refusing
  > every unrecorded sink: the child marks the sink-shaped objects on its inherited heap instead
  > and carries on as a normal child, and only a heap scan that raises or meets a frozen heap, or a
  > walk that raises, leaves it refusing every unrecorded sink and every `sink=` the library did not
  > build. The same test now reads the flag clear and the unrecorded sink still refused. Decision:
  > `docs/decisions/sink-lifecycle/` (*A process releases only a transport it acquired here*).

- ~~**An empty `auth` token or pair is accepted, and sends an empty credential**~~ (HTTP auth fix's
  frame-2 review; invariant 13) → **closed by the 1.2.0 follow-up fix (no spec)**, by refusal, at
  Andrew's direction. `HTTPSink(url, auth="")` sent `Authorization: Bearer ` and
  `auth=("", "")` sent `Basic Og==` (reproduced at `a8d87119`), so against an endpoint requiring
  credentials every request was refused for the life of the process. Both are now a `ValueError`
  at construction from `HTTPSink` and every sink forwarding `auth`, naming `auth` and never a
  value, judged on the exact-`str` copy after the `Authorization` conflict, so an empty `auth`
  beside that header gets the conflict's message and `SplunkHECSink` keeps its own refusal of any
  `auth`. A pair with one empty half, `("key", "")` or `("", "token")`, still constructs: RFC 7617
  allows it and real services take a key as the user with no password, so it was not already
  broken. `tests/test_sinks_http_auth.py` guards both across every forwarder. The reasoning:
  *`auth` beside an `Authorization` header is refused, never resolved by precedence*, in
  `docs/decisions/sink-delivery/`.
- ~~**A caller's `headers=` silently replaces a platform sink's own credential header**~~ (HTTP auth
  fix's build; invariant 13) → **closed by the HTTP auth fix (no spec)**, by refusal. A caller
  name folding to Splunk's `Authorization`, Datadog's `DD-API-KEY`, New Relic's `Api-Key` or
  Honeycomb's `X-Honeycomb-Team`, in any case, used to be sent instead of the required `token` or
  `api_key`; `merge_headers`, called by each with `argument=`, now refuses it at construction,
  naming the argument it would replace and no value, the set being every key of the base each sink
  hands it. Without `argument=` it lets the caller win as in 1.x, so a third-party sink's override
  of its own default still sends what it sent. So `SplunkHECSink`'s `auth=` refusal, which says the
  sink sends its token as `Authorization`, is true in every case. Its twin, two caller names
  folding to one wire name (`{"x-a": "1", "X-A": "2"}`), used to send only the last and is refused
  by `_valid_headers`. Guards: `tests/test_sinks_http_header_roster.py`, a run-time roster that
  replays as a caller header each header one default first-attempt emit per HTTP sink sends, and
  requires a refusal; and, for what that one request never exercises (a header written only under
  `gzip=True`, on a retry or 413 split, or for a non-default option), the AST route scan in
  `tests/test_sinks_http_header_collisions.py`, which names a subscript write or an `.update` or
  `.setdefault` call on any `headers` attribute, in any method, and a write of a `"headers"` key.
  The reasoning: *A caller header that would silently replace another is refused*, in
  `docs/decisions/sink-delivery/`.
- ~~**An `auth` that unpacks only once is accepted at construction, and every `emit` then
  fails**~~ (SPEC-071 frame-2 review; invariant 13) → **closed by the HTTP auth fix (no spec)**.
  Credentials are copied once, at construction, as exact `str` (`_diag._STR_STR`; a pair unpacked
  once by `http._copied_pair`), and the `Authorization` value is built and checked from the copy
  then, once; every request writes that stored value, so no caller code runs per request and
  `HTTPSink(url, auth=iter(("u", "p")))` sends Basic auth on every one. A pair outside
  `tuple[str, str]` used to construct and send whatever its unpack gave (a set's hash order, a
  mapping's keys, a `bytes` half's `repr`). A `set`, `frozenset` or mapping is now refused by real
  type before it is unpacked, and a half that is not a `str` after, each a `ValueError` naming only
  the real types; every other value the unpack refused keeps its message.
- ~~**`auth=` beside a caller's `Authorization` header is silently ignored**~~ (SPEC-071 frame-2
  review; invariant 13) → **closed by the HTTP auth fix (no spec)**, by refusal. Only the
  exact-case spelling won; under any other case `auth` won and the header was dropped, since
  `urllib` folds the names. `auth` beside an `Authorization` header in any case, matched by the
  name `urllib` sends, is now a `ValueError` at construction from `HTTPSink` and every sink
  forwarding `auth`, and `SplunkHECSink`, which sends its token as that header, refuses any `auth`.
  `tests/test_sinks_http_auth.py` guards both entries across every shipped subclass. The
  reasoning: *`auth` beside an `Authorization` header is refused, never resolved by precedence*,
  in `docs/decisions/sink-delivery/`.
- ~~**`configure()`'s stamps, its numeric ceilings, the `_retry` doors and `OTLPSink`'s endpoint
  test their arguments with `isinstance` and name them with `type(value).__name__`**~~ (SPEC-080
  frame-2 review; invariant 13, the "argument named" half) → **closed by SPEC-071 FR-005**. The
  seven doors (`config._require_text` and `_require_positive`, `_retry.exact_seconds`,
  `require_positive`, `exact_int` and `wait_budget`, and `OTLPSink`'s endpoint) now test
  `issubclass(type(v), T)` and name the type through `_diag._STR_STR(_diag._STORED_NAME(type(v)))`,
  so a value whose `__class__` property claims or raises, or whose metaclass `__name__` property
  renames its type, gets the door's own `TypeError` naming the argument and the real class, and
  none of its getters runs. An honest wrong type's message is byte-identical. `_retry._exact_number`
  routes the same way, so a real `float` subclass whose `__class__` claims `int` is read as the
  float it holds where it used to raise `int.__index__`'s descriptor error. The spec also closed
  sites the entry did not list: the HTTP sinks' `auth`, which a value claiming `str` sent down the
  token route into its own `__contains__`. It is now judged by its real type, so such a value takes
  the `(user, password)` route without its `__class__` or `__contains__` running, and gets the
  existing `ValueError` naming `auth` when it cannot be unpacked as a pair; one that unpacks into
  two items is accepted and sent as Basic auth, its `__iter__` run. And seven callable constructor
  arguments that accepted a non-callable and then failed in `emit` or `close()`, now refused at
  construction through `_args.require_callable`.
  > **Superseded in part by the HTTP auth fix (no spec).** A value that unpacks into two items is
  > accepted only when both are real `str` and it is not a `set`, `frozenset` or mapping; anything
  > else is refused naming its real types. Its `__iter__` runs once, at construction, and every
  > request sends the value built then. The decision: *`auth` beside an `Authorization` header is
  > refused, never resolved by precedence*, in `docs/decisions/sink-delivery/`.
  `tests/test_type_door_roster.py` holds the ten doors by name and reports any `isinstance` on a
  door's parameter outside `decorator._refuse_unusable`'s kept proxy test. The reasoning: *An
  argument door asks the type, never the value*, in `docs/decisions/sink-delivery/`.
- ~~**Queued items are announced twice on an expired exit drain**~~ (SPEC-062 frame-2 review;
  invariant 2) → **closed by SPEC-068**. The `ShutdownTimeout` line called the queue lost, and the
  decline or abandon line announced the same items again once `_final_drain` took them; its count
  was `qsize()`, so it also called the sentinel `stop()` had just queued a lost item. The line is
  now written by `_diag.pending`, which claims no loss, and its queued clause counts submissions
  only (`Worker._queued_submissions`), so each event queued or in flight at the expiry is announced
  lost at most once. The unconfirmed-swap line, its twin, was rewritten the same way and now fits
  `_diag`'s detail bound instead of shipping cut off mid-word.
- ~~**A second `shutdown()` after an expired one returns at once, whatever its budget, with the
  sink still open**~~ (SPEC-062 frame-2 review; invariants 3 and 5) → **decided final by
  SPEC-068**. An expired `shutdown()` is final: a later caller waits only for a stop still in
  progress, and the sink an expired call left open is closed by the first call that finds the
  drain thread ended. **The cost:** in an `atexit` exit after an expired `shutdown()`, a buffering
  sink whose drain thread is still inside an emit is neither flushed nor closed. **The reason:** an
  exit that has already spent the caller's budget does not spend a second one — a waiting `atexit`
  would add `DEFAULT_SHUTDOWN_TIMEOUT` (30 s) to every exit over a wedged sink. Reasoning in
  `docs/decisions/pipeline/`.
- ~~**`_reinit_after_fork(resume=True)` does not reset `_stopped`**~~ (SPEC-062 frame-2 review;
  invariant 12) → **closed by SPEC-068**. Resetting `_stopped` alone was measured and is not
  enough: the child also inherits the stop event **set**, and its resumed drain loop exited at
  once. The resume branch now resets `_stopped` and the owed join and takes its event from
  `refresh_stop_signal()`, as a new worker does; a resumed child delivers and declines retries
  against its own deadline. The route is internal: only a direct `Worker.stop()` leaves a live
  worker stopped.

- ~~**A mapping key built from a shared sub-structure is rendered whole before any budget applies**~~
  (SPEC-057, Accepted Limits; invariants 1 and 8) → **closed by SPEC-063 FR-001**. A key whose real
  type subclasses `tuple`, `list`, `dict`, `set` or `frozenset` (and not `Enum`) is no longer
  rendered by `str(key)`. It is coerced by the pass as a value at the entry's value depth, so it
  spends a node for itself and one per member per path, its members are charged to the byte budget,
  and `max_depth`, `max_keys` and the cycle check apply; its text is the JSON of the coerced form,
  clipped to `max_value_bytes`. Measured at `71e42dd`, `f = frozenset({f, (f, i)})` applied 14, 16,
  18 and 20 times cost 0.008, 0.034, 0.142 and 0.572 s of CPU as one key, doubling per level, and a
  tuple key of 64 references to one 1 MiB string rendered 64 MiB before it became `<size limit>`;
  forty levels now return in milliseconds with `truncated` set. A container key is walked by
  `members()` or `mapping()` and never through `_dispatch`, whose `isinstance(value, UUID)` branch
  would hand a real tuple that claims `UUID` through `__class__` to the builtin `repr`. A `bytes` or
  `bytearray` key is priced at `4 * len + 3` before it is rendered (a 64 MiB `b"\x00"` key peaked
  at 256 MiB). The remaining cost is stated, not open: an object that is itself the key keeps
  `str()`, and `_coerce_unbounded` extends its accepted DAG cost to a DAG key. An `Enum` member
  whose real type is a builtin container or bytes is written as `Type.NAME`, computed, never
  `str()`, so a `(tuple, ReprEnum)` member holding the DAG, or a real tuple an `mro()` forges into
  `Enum`, no longer hangs or writes a member's `repr`. Decision:
  `docs/decisions/event-assembly/a-route-that-trusts-the-callers-object-admits-it-by-exact-type-or-an-unbound-accessor.md`.

- ~~**An object that only claims a scalar type is routed as that type and reaches the event as
  itself**~~ (SPEC-057 sweep; invariant 8) → **closed by SPEC-063 FR-002**. Every route that returns
  the caller's object, or lets its method decide a measurement, admits it by exact type or after an
  unbound `int.__int__` or `float.__float__`, which return an exact number for a genuine subclass and
  raise `TypeError` for an impostor, now a `<unserializable: T>` placeholder naming its real type.
  `kind in _PLAIN_SCALARS` is `kind is bool` and the `isinstance(value, bool)` branch is gone; the
  Enum member routes and the float key branch follow the same rules; a real `str`, `bytes`,
  `dict`, `tuple`, `list`, `set` or `frozenset` subclass is routed by `issubclass(type(value), ...)`
  ahead of the render-through `isinstance` branches, and the `Enum` branch, whose fallback is
  `str()`, is entered only by a real `Enum` or by a non-builtin such as a proxy (a real `tuple`
  claiming `Enum` wrote `(SECRET,)` before that test); a container key is tested ahead of `_key`'s
  claim-based `str`, `int` and `float` tests; and `_key` admits an `int` key by
  `type(key) is not bool`.
  Measured at `71e42dd`, the three routes the entry named each put the object itself in the event, as
  did an `Enum` member whose `.value` was a `float` impostor, a route it had not named. `isinstance`
  stays only on the render-through routes, so a transparent proxy of a `dict` or `datetime` still
  renders. The same edit made `_type_name` read the stored name through `str.__str__`, and read it
  in `model` and `_diag` too, where a metaclass `__name__` property had cost a span its events and
  silenced the announcement of a counted loss.
- ~~**`_diag.rejected` echoes an inbound value through a `repr()` of the whole value**~~ (SPEC-064
  system-frame review; invariants 1 and 11) → **closed by SPEC-067**. `rejected` called
  `repr(value)` and only then cut the result to `_MAX_REJECTED_ECHO`, so a shared-sublist DAG passed
  to `continue_trace` never returned, and a value whose `__repr__` raised gave
  `reason="rejected"` with no line written, because the guard swallowed the whole write
  (measured at `7501e5e`). The echo now runs no code of the value: a `str`, exact or a subclass, is
  its first 64 characters read through `str`'s own slots, quoted, escaped and cut; anything else is
  `<TypeName>`, read through `type`'s own descriptor; and `<?>` stands in when even that fails, so
  the line is always written. The spec also closed the parser half, which the entry did not list:
  `continue_trace` raised into the caller on a `str` subclass with an overridden method or on a
  value whose `__class__` is a property, because the parsers called `isinstance` and then the
  value's own methods; and a valid `str` subclass was adopted as itself, so a later
  `current_traceparent()` raised that subclass's own exception. The parsers now accept only an
  exact `str`, and `continue_trace` turns a subclass into the exact `str` it holds once, on entry.
  The reasoning and its rejected alternatives: *An inbound value runs no code of its own anywhere
  on the inbound path*.
- ~~**`@trace(name=...)` tests its argument with `isinstance(name, str)`**~~ (SPEC-067 frame-2
  review; invariant 13) → **closed by SPEC-080**. `isinstance` reads the value's own `__class__`,
  so a `name=` whose `__class__` property returned `str` decorated cleanly and every call then
  wrote "absorbed a failure while opening a span (TypeError); this call runs untraced" and ran
  untraced, and a raising one raised its own exception at decoration (reproduced at `97436c7`).
  `name=` is now routed on its real type, `issubclass(type(name), str)`, in `trace`'s own body: a
  `str` subclass is kept as the exact `str` it holds (`str.__str__`), so its `__bool__` no longer
  runs at decoration, and anything else not `None` raises the `TypeError` at the
  `trace(name=...)` call itself, before any decorator is applied, naming its type's stored name.
  The spec also closed the decorator's sibling sites, which the entry did not list. `_span_name`'s
  fallback read `type(fn).__name__`, so a metaclass `__name__` property returning `1` decorated and
  then absorbed every call, and one that raised raised at decoration; it now keeps a `__qualname__`
  only by real type, as an exact `str`, and otherwise reads the type's stored name through
  `type`'s own descriptor. The `str` slip was tested with `isinstance` behind the descriptor test
  and echoed with an unbounded `repr` (a 10,000-character `str` gave a 10,069-character message,
  measured at `253432f`); it is now tested first, by real type, and echoed through `_diag._echo`,
  cut at 64 characters, and a callable that merely claims `str` is traced. The misordered-descriptor
  message read `fn.__func__` unguarded and named the type through `type(fn).__name__`, and the
  non-callable message read the type name the same way; both now read only what they have checked,
  through `_misordered` and `_stored_name`. The descriptor test for a proxy keeps `isinstance`, last
  and reached only by a callable, on purpose. The reasoning, the check order and its trade-off:
  *`@trace` routes what it is handed on its real type, and only a callable runs its own code at
  decoration*.
- ~~**A float passes the `max(x, 0)` floor on `max_retries` and `backup_count`, and breaks every
  `emit`**~~ (SPEC-065 system-frame review; invariant 13) → **closed by SPEC-066**. Every `int`
  floor in a sink constructor and the worker — `max_retries` on twelve sink constructors and
  `Worker.__init__`, `RotatingFileSink`'s `max_bytes` and `backup_count`, `HTTPSink`'s
  `max_batch_count`, `PostgresSink`'s `connect_timeout` and `GooglePubSubSink`'s `max_pending` —
  goes through `_retry.floor_count`, which refuses a non-`int` with a `TypeError` naming the class,
  the argument and the type, and floors the exact `int` the value holds (`int.__index__`), so a
  negative still floors and a subclass whose comparison lies can no longer keep one. Each judgement
  precedes any client, connection or file the constructor builds. `GooglePubSubSink(max_pending=inf)`,
  which meant no bound, is refused with the rest. `tests/test_numeric_door_roster.py` derives the
  sites from the AST and fails naming any new `int` floor or range check left unjudged.
- ~~**`flush(timeout=)` and `shutdown(timeout=)` take `inf` and `nan` unchecked**~~ (SPEC-065
  system-frame review; invariants 1 and 13) → **closed by SPEC-066**. Both pass `timeout` through
  `_retry.wait_budget` at entry, before anything is claimed or counted: `inf`, or any value above
  `threading.TIMEOUT_MAX`, is the unbounded wait `None` is; `nan` is refused with `ValueError` and a
  value that is not an `int`, a `float` or `None` with `TypeError`, both naming `timeout`; a value
  below `-threading.TIMEOUT_MAX` becomes `0.0`, so no negative overflows the deadline sum. Zero and
  negatives keep their meaning, and a refused `shutdown()` leaves the process unretired, so a retry
  with a good value drains and closes.
- ~~**`SocketTransport(port=2.5)` is accepted and raises out of every `emit`**~~ (SPEC-065
  system-frame review; invariant 13) → **closed by SPEC-066**. The port goes through
  `_retry.exact_int`, rebound to the parameter, and the `0`–`65535` range check runs on the exact
  `int` it returns, so a float, `nan`, `inf` or `str` is refused with a `TypeError` naming `port`,
  and an `int` subclass is judged by the number it holds. `SyslogSink` and `LogstashSink` refuse it
  through the transport they build. `NATSSink.max_reconnect_attempts` was closed the same way.

- ~~**`configure()` accepts a ceiling that is not an `int`**~~ (SPEC-057 system-frame review;
  invariant 13) → **closed by SPEC-065**. `config._require_positive` tested only `value < 1`, so a
  `float`, `nan` or `inf` was stored as given and `sanitize` then did integer arithmetic on it on
  every event. It now refuses a value that is neither `None` nor an `int` instance with a
  `TypeError` naming the ceiling and the type, never flooring it, and stores an accepted `bool` or
  `int` subclass as the exact `int` it holds (`int.__index__`), so a subclass whose comparison lied
  about a zero can no longer reach `sanitize`. The sink-side twins, `_retry.require_positive`,
  `require_timeout` and `usable_timeout`, were closed with it: they test and return the exact
  builtin, and the two callers that discarded the return now use it.
- ~~**`format_baggage_header` renders every baggage value with `str()`, so it is neither bounded
  nor total**~~ (SPEC-057 system-frame review; invariants 1 and 6) → **closed by SPEC-064**.
  `current_baggage_header()` now renders through `sanitize_fields`, one pass over the whole baggage
  under assembly's ceilings and budgets, so a shared-sublist DAG returns and a value whose
  `__str__` raises becomes `<unserializable: T>`; the guard wraps the whole per-member render and
  names the type through `sanitize._type_name`. Two further failures the entry did not list are
  closed with it: a lone surrogate, reachable from `set_baggage` and from an inbound header through
  `continue_trace`, made `quote` raise `UnicodeEncodeError`, and an integer past CPython's
  4,300-digit limit made `str` raise `ValueError`. The header is also capped at
  `BAGGAGE_MAX_BYTES` by whole members, as a prefix, because a value at the default ceiling alone
  exceeded the size the next process's `parse_baggage_header` accepts and had it refuse the whole
  header; a member with an empty key is skipped for the same reason, and a drop is announced on
  stderr as a count. The spoofed-scalar route this entry left open was closed by SPEC-063: no
  object survives coercion as itself any more, so the guard is a backstop for any coercer. The reasoning and its rejected alternatives: *The outbound baggage
  header renders through assembly's coercion and is capped by whole members*.
- ~~**`HoneycombSink` never reads its per-event verdict**~~ (found by the system-frame review of
  #283; invariant 2) → **closed by the fix that overrides `HoneycombSink._handle_response`**.
  `/1/batch/<dataset>` answers `200` with one `{"status": ...}` per event, and the sink inherited
  the default hook, which ignores the body, so an event rejected inside the `200` was counted
  nowhere. The array is now read positionally and all of the chunk or none of it: a status outside
  `2xx` is counted on `rejected_events`, and a body that is empty, unreadable (`b""`), not an array
  of objects, the wrong length or holding a non-integer status is counted whole on
  `dropped_unadjudicated` — both feed `losses().failed`, and neither is re-sent. A chunk whose every
  event was rejected is undelivered, so it raises (invariant 7). The reading and its rejected
  alternatives: *A Honeycomb batch response is a per-event verdict, read all of a chunk or none of
  it*.
- ~~**`NATSSink`'s exit drain can still exceed `shutdown()`'s join** (SPEC-047 FR-001).
  `publish_timeout` bounds one `emit`, but `Worker._emit` retries a failing batch
  `max_retries + 1` times — four at the default — and its inter-attempt wait returns immediately
  once the stop event is set, which it is for the whole of `_final_drain`. So the exit drain's
  worst case is `(max_retries + 1) x publish_timeout`: 40 s at the defaults against a 30 s join,
  measured at **8.01 s against an 8.00 s prediction** with `publish_timeout=2.0`. An expired join
  leaves the sink open (SPEC-027 FR-004). It is recorded rather than fixed because closing it
  means bounding the worker's retry of an *already-bounded* batch, which is every sink's question
  and not this sink's. **Closed by** a spec that gives `Worker._emit` a total budget, or by the
  caller lowering `publish_timeout` to 7.0 or below.~~ → **closed by SPEC-062 FR-001**. It was
  every sink's question, and it is answered at the worker: `Worker._emit` times each attempt and
  declines a retry predicted to end after the `shutdown()` deadline — the batch's longest attempt
  so far plus a 0.1 s join margin past it. The first attempt is always made and no knob is added,
  the budget being the caller's `timeout`. At NATS's defaults the third attempt is declined at
  20 s and the close runs; the exit drain's worst case is the join plus up to two emits — the
  one in flight when the budget runs out, and the first attempt of a tail batch, which is never
  declined (SPEC-062 FR-004's residual). Measured at `71e42dd` with a 0.5 s failing
  sink under `shutdown(timeout=1.2)`: 3 attempts, the join expired and `close()` ran 0 times;
  after, 2 attempts and one close, pinned by `tests/test_worker_exit_budget.py`. **Refined by
  SPEC-090 FR-003:** the exit drain now sends several batches, and only its first batch's first
  attempt is never declined, so "a tail batch" above is that first batch; a later exit batch is
  declined unattempted once the longest attempt seen predicts it would overrun, and the two-emit
  bound stands (*The exit drain declines a retry, or a later batch, predicted to end past the
  shutdown deadline*).

- ~~**`health().inherited_sink` reads the owed record's last entry**~~ (SPEC-045; invariant 12) →
  **closed by SPEC-054 FR-005**. Arming order does not make a sink the installed one: `_swap_sink`
  seeds the record with the new sink and a preempted emit then appends the superseded one, so the
  order could be `[live, superseded]` and the field could name a sink this process had stopped
  delivering to. It answers from the **config** now, which is what this section already named as
  the authority for "installed", and `_worker_health`'s `sink` field takes the same authority in
  the same edit — answering the two from different places is what let them disagree. Pinned on
  both delivery paths and in a forked child, by
  `tests/test_sink_ownership.py::test_health_reports_an_inherited_sink_on_the_worker_path_too` and
  its orphan-path sibling.

- ~~**`NATSSink(max_reconnect_attempts=0)` makes the connect loop unbounded**~~ (SPEC-047 FR-002;
  invariant 13) → **closed by SPEC-049 FR-004**. `nats-py` retires a server from its pool only
  under `if max_reconnect_attempts > 0`, so a non-positive value never retires one and the
  constructor never returned — measured by SPEC-047, both `0` and `-1` still blocking at 30 s, one
  probe past 400 s, where `1` raises in 2.02 s. SPEC-047 documented rather than corrected it,
  because overriding a driver's documented behaviour surprises a caller who knows it, and named a
  `ValueError` as the closure. 1.0 is the major version that could take the small breaking change:
  a non-positive value is now refused at construction, and refusing is not the overriding that
  sentence rejected — the caller is told rather than quietly given different behaviour.
- ~~**`NATSSink(client=X, servers=…)` ignores `servers` silently**~~ (SPEC-047, Out of Scope;
  invariant 13) → **closed by SPEC-049 FR-004**. The same shape SPEC-047 FR-002 made a
  `ValueError` for the four connect timeouts, in the same constructor, left alone because
  changing it would break a caller passing both. `servers` now joins that conflict message,
  checked from a structure separate from the forwarded options so `nats.connect(servers or …,
  **supplied)` never receives it twice.
- ~~**A lone surrogate leaves `build_event` intact and costs the whole batch in every sink that
  encodes a string strictly**~~ (2026-09-04 audit, N1; invariant 8) → **fixed in SPEC-055
  FR-001**. `sanitize._measured` encoded with `errors="replace"` only to *measure*, so
  `os.fsdecode(b"file-\xff.txt")` left assembly intact; the JSON sinks escaped it and every sink
  binding `function` as a raw column raised on it, measured on `SQLiteSink` at `98c7e78` as
  `lost 3 event(s); batch abandoned after 4 emit attempts` with `failed_batches=1`. The clip
  helpers now return the replaced string — one U+FFFD per surrogate, `truncated` set — as an
  exact `str` measured through `str.__str__`, which reaches `function`, `message`, `fields`
  (keys and values), baggage, `defaults` and the `error` sub-document on both paths, and so
  every sink the entry listed. The four prose sites that asserted the pass-through were
  reworded with the fix. Full reasoning: `docs/decisions/event-assembly/` ("An event is safe by construction").
- ~~**`service`, `version` and `env` reach the event without passing through `sanitize`**~~
  (invariant 8) → **half fixed in SPEC-055 FR-001, half recorded**. `configure()` now refuses a
  stamp that is not a `str` (`TypeError`) or does not encode as UTF-8 (`ValueError`), naming the
  argument, before the sink is stamped into the ownership record, and stores `str.__str__` of
  it (invariant 13's shape); the surrogate route to the column sinks is closed. What stays is
  the ceiling: an over-long stamp is copied unbounded, recorded on `invariants.md` §8 as an
  exception rather than clipped, because it is a value the caller wrote once and can see.
- ~~**A mapping key whose `__str__` raises replaces the whole sibling mapping, unmarked**~~
  (2026-09-04 audit, N4; invariant 8) → **fixed in SPEC-055 FR-004**. `key()` is total: a key
  whose rendering raises becomes `<unserializable key: T>` and sets `truncated`, so the siblings
  keep their values, nested and at the top level of `fields`. The collision the entry asked the
  spec to settle is accepted rather than numbered — two hostile keys of one type collapse onto
  one placeholder, the later wins, and the collision is marked because each replaced key sets
  `truncated` — since a numbered placeholder is the first step toward one that carries the key's
  identity. Both placeholders now go through `text()`, so a type named longer than
  `max_value_bytes` honours the ceiling too.
- ~~**`NATSSink.close()`'s real bound is the driver's, and it is not reachable**~~ (SPEC-047
  FR-002; invariant 3) → **closed by SPEC-061 FR-004**. The sink no longer calls the driver's
  `drain()`, which swallows a cancellation and runs its `finally` flush to the driver's own 10 s —
  measured at `71e42dd` as 12.00 s under a 2 s `wait_for` once a JetStream client holds its
  response-inbox subscription. `close()` drives its own sequence under one deadline, `drain_timeout`
  or 1.0 s by default: a server round trip, then `client.close()` as a task cancelled on expiry,
  then the loop stopped and its thread joined; the stated worst case is the deadline plus 2 s.
- ~~**`NATSSink`'s `is_connected` guard has a wide, unmeasured window**~~ (SPEC-047 FR-004;
  invariant 7) → **closed by SPEC-061 FR-002**. Measured at `71e42dd`, the window was 75 of 75
  emits accepted over 148 s under `docker pause`, because the driver's ping task only ran while a
  call was in progress. The loop now runs on a sink-owned thread for the sink's life, and for a
  client the sink connected itself `emit` publishes only after the server answers a PING inside
  `publish_timeout`; the flag stays in front of the round trip as the cheap refusal. A core batch
  is confirmed by a second round trip or counted (FR-003).
- **The exit close ran the owed sinks in sequence** — introduced by SPEC-045, which made the
  owed-close record a set without changing how the set is drained → **fixed in SPEC-046**: the
  closes run concurrently and every one is joined, so the cost is the slowest rather than their
  sum, measured 8.02 s → under 4 s for four 2-second closes. Reusing SPEC-030's detached closer
  was tried and reverted — its grace caps at `DEFAULT_CLOSER_GRACE`, which abandoned 3 of 4. What
  remains is not this item but §13's: a *single* `Sink.close` is still unbounded, so one stuck
  sink still holds the exit.

- **Orphan logs** (emit standalone with a fresh `trace_id` vs warn-and-drop) → **emit standalone**,
  shipped in **SPEC-002**. A level call with no active span builds a complete event with a fresh
  `trace_id` and emits it synchronously on the caller's thread. Dropping it would make the emitters
  silently conditional on decorator placement, which is the opposite of what a logging call should
  promise. That synchronous path is also why `sanitize` must be total (SPEC-017), and why it needs
  a loss counter of its own: `Health` describes a worker and this path has none, so until
  **SPEC-036 FR-003** a process logging only this way reported all zeros over total, permanent
  loss. `orphan_lost` covers everything inside that guard — a sink that fails to construct as well
  as one that raises — and `in_span_lost` is its counterpart for an event that could not be *built*
  inside a span. Two fields, because one can mean the destination or the data and the other
  never the destination — the data, or no drain thread at all (SPEC-050 FR-003).
- **Console echo defaults** (destination, line format, an `echo_level` threshold) → **shipped in
  SPEC-002**: ~~`console.py` echoes to **stdout**~~ — **corrected by SPEC-031 FR-003**, which
  found the claim false against the code: `ConsoleWriter` has defaulted to **stderr** since it
  shipped, per the twelve-factor convention `StderrSink` cites (logs on stderr, the application's
  own output on stdout). Echo is opt-in per call with no automatic `echo_level`
  threshold. Auto-echo was declined rather than deferred — it would double every event's cost by
  default for a development convenience. The stream is bound at construction, so a later
  `redirect_stderr` is not honoured and an explicit `stream=` is how a test captures the output.
- **Backpressure** (make drop-vs-block configurable) → **not built; a constraint, not a wart.**
  Overflow is drop-newest with a counter and a throttled stderr warning (§9, SPEC-017 FR-005), and
  blocking would put sink latency back on the caller's thread — the one thing arch §9 exists to
  prevent. Making it configurable is a *feature* with its own design surface, deliberately out of
  scope in SPEC-021. Stated in §13.
- **Decorator name** → `@log_foundry.trace`.
- **Auto-capture** → function name only; no args/return capture.
- **Cross-service trace continuation** (adopting an inbound `trace_id` from a
  `traceparent` request header, plus cross-process baggage — the full "Correlation ID
  Journey") → **shipped in SPEC-014**. `continue_trace()` adopts, `current_traceparent()` /
  `current_trace_context()` / `current_baggage_header()` publish. The bet in §3.1 paid off: the
  W3C-compatible ID formats meant this really was a header parse. Propagation stays manual —
  the caller moves the header; no client patching or middleware (that would drag in the
  dependencies the core deliberately does not have).
- **"Follows-from" span relationships** for fire-and-forget / async work → deferred;
  the ID model already accommodates it (§3.2).
- ~~**A sink change a shutdown withheld still arms the sink it installs where the marking take did
  not see the worker retired or its section cedes a kept sink, so that sink can be closed a second
  time at the same write count**~~ (narrowed by SPEC-108; invariant 5, inside its two recorded
  exceptions for this).
  SPEC-108 keys the withhold. A change a stop's `_close_owed` take marked arms nothing where that
  take saw the worker the change retargets already retired (`_Operation.withheld_saw`), or where the
  retarget declined. It still arms in two cases, and each can close the sink a second time, in
  sequence and losing nothing:
  - **The residual.** The marking take saw no worker (a no-worker stop's first take made before any
    worker existed) or saw the worker unretired (a stop continuing in a forked child). Then the
    change keeps its arm, because that worker may still write the sink. Where the worker writes
    nothing to it afterwards, the sink is closed a second time at the same write count. This is
    unchanged from 1.3.0. `docs/audits/2026-11-14-probes/verification/spec108_residual_no_write.py`
    forces it, exit 1 on both trees.
  - **The cede cost.** The section cedes a kept sink into the graph it installs, which needs an owed
    holder. Then the change arms that graph, though a stop already closed its root, and the root is
    closed a second time at the same write count, as in 1.3.0. `spec108_cede.py` and
    `spec108_joins.py`'s forwarding forms force it, with a caller's wrapper as the root.

  The record of either is Shape A's exactly, so a scheduled night that meets one goes red, and no
  `KNOWN` row may explain it (`tests/soak_known.py`). **Closed by**, not designed: for the residual,
  a mark that can tell whether the worker wrote the sink after the take; for the cede cost, a cede
  that does not depend on an owed holder.
  **Closed by SPEC-108, recorded here as this item's history:** ~~**A `fenced` retarget whose stop's
  wait ran out re-arms the sink the stop closed, so it is closed a second time at the same write
  count**~~, the lead until SPEC-108. Both of its windows are closed: the expired wait, and the
  soak's late-worker order whose last take saw the worker retired. So are two cede gaps of 1.3.0, in
  which a withheld change ceded a kept member and armed nothing, leaving the member written after
  its last close and owed by nothing:
  - on the no-worker branch (`spec108_cede.py no-worker`, exit 3 becoming 1);
  - on the worker branch after a `declined` retarget (`spec108_joins.py declined`, exit 3 becoming
    1).

  What follows is the item as it stood (SPEC-097's build; invariant 5, inside its recorded
  exception for a `shutdown()` that a sink change in flight does not let take its decision). A
  `shutdown()` on another thread waits within its closer grace for a change in flight to decide.
  When that wait runs out after the change's retarget answered `fenced`, the stop takes the
  installed sink, closes it and marks the change withheld, and the change arms it anyway, because
  on `fenced` that arm is the only one the worker's new sink gets (SPEC-097 FR-001). The exit then
  closes it again at the same write count. The recorded consequence of that window was a sink left
  open; this is a second one. `tests/test_shutdown_mid_swap.py`'s
  `test_a_retarget_answering_fenced_keeps_its_arm_and_closes_the_sink_once_after_its_write` forces
  it and asserts what holds: the sink is owed when `configure()` returns, and its last close comes
  after its last write. ~~**Closed by** a `fenced` arm that can tell a sink the worker wrote to after
  the stop's take, which must be owed again, from one it did not write to, which must not be; a
  withhold without that test leaves a sink written after its last close owed by nobody, which is
  why FR-001 keeps the arm.~~ → closed by SPEC-108 by another route: the withhold is keyed on whether
  the marking take saw the worker retired. A retired worker was claimed in the section that retired
  it, so it cannot write the sink again. The test named above is renamed
  `test_a_retarget_answering_fenced_after_an_expired_wait_closes_the_sink_once`, and asserts that
  the sink is closed once, after its last write, and not owed when `configure()` returns.
  **Met by the soak, unforced** (2026-11-27, by the session that narrowed the loaded-runner
  timing item, in a Linux container, src at `35b2f55d`). Ten soak items carried an unexplained
  `CloseBroken:repeat` in about 165,000 run: 3 in about 52,000 with `main`'s tests and 7 in about
  113,000 with that session's rejected changes to the model test, so about as often either way.
  Seven had an `arm(change:_swap_sink)` before the second take and the second close one to forty
  seconds after the first, on starved runs, which is this item's shape. Three came with no load
  at all: `[deliver-seed386]` and `[emit-seed386]`, a take by `_close_owed`, an
  `arm(change:_swap_sink)` and the first close, then a second take by `_close_owed` and a second
  close at the same count about 4 ms later, and `[emit-seed598]`, the same but with the second
  take `_swap_sink`'s, on a closer thread. A diff review then met a 4 ms record once in 9,000
  items with `main`'s tests, at `[emit-seed76]`. A first take by `_close_owed` with only
  `_swap_sink` arms before the second is the record no known row may explain, and
  `tests/soak_known.py` says it is either this item or a regression of the swap item SPEC-097
  closed, which the record cannot tell apart; it was not diagnosed further, and 600 repeats of
  seed 386 alone met it on neither tree. The runner's first two scheduled nights and one
  dispatch, 45,000 items, did not meet it. A scheduled night that does goes red, as designed.
  **Met on the runner since** (the record read from the run's log for the 1.3.0 release
  preparation): run 46081483295, a dispatch of `Model soak` on `main` at `da282e8b` on
  2026-11-27, failed one item, `[http-seed53526]`, of the 15,008 tests its pytest summary counts,
  with `CloseBroken:repeat@4` on one sink. Before the first close the record lists a writer's
  arm (`arm(writer:_note_orphan_emit)`), four writes, a take by `_close_owed` and then an
  `arm(change:_swap_sink)`; before the second, a take by `_close_owed` and nothing else. The
  second close is at the same count, 2.2 ms after the first, on another runner thread, and
  nothing follows the last close. That is the no-load records' shape, a first take by
  `_close_owed` with only a `_swap_sink` arm between the two takes, at their size of gap. It
  was a dispatch, and the queue reads only scheduled nights, so no filing was owed.
  **What the no-load record is owed** is a diagnosis that tells the two apart: 4 ms between the
  closes does not look like a stop's wait running out, so the closure above may not be the one
  it needs.
  **That diagnosis was made on 2026-11-28: the no-load record is a second window of this
  item's record, with a different cause, and it is not a regression of the swap item SPEC-097
  closed.** No stop's wait runs out. In the one order measured, four things coincide while a
  single `shutdown()` is still running. That `shutdown()` enters while no worker is live and
  no sink change is in flight, so it waits on none. A span on another thread builds a worker
  during it. A `configure(sink=S)` that starts after that shutdown entered retargets that
  worker. And a log made outside any span, after that `configure()`, writes S on its own
  thread and arms it as its writer, which is what leaves S owed for the shutdown to take; the
  runner's record above has that arm, `arm(writer:_note_orphan_emit)`, before its first take.
  The shutdown's last `_close_owed` take then takes S, marks the change withheld
  (`_lifecycle.py:5274`; this line and the next are at `a03c1fa9`) and closes S. The change
  then arms S anyway, since its retarget answered `fenced` and the withhold applies only to a
  `declined` retarget (`_lifecycle.py:6740`,
  `if not (op.withheld and outcome.verdict == "declined")`). The next `shutdown()`, or the
  exit, closes S again at the same write count. The two closes are in sequence, with nothing
  written between them. **Measured** by the coordinating session on 2026-11-28 with a probe
  that holds those calls at those points, `forced_shape_a_retarget.py`, against `src/` at
  `da282e8b` and against a `git archive` of `v1.2.0`: forced, the newly configured sink is
  closed twice at one write count on both trees, and with the probe's `control` order, in
  which the change decides before the shutdown's last take, once on both. Re-run for the 1.3.0
  release preparation on macOS under Python 3.13.1, five times in each order against `src/`
  at `a03c1fa9`, which is `da282e8b`'s unchanged, and against `v1.2.0`'s: every forced run
  closed that sink twice, at write counts `[2, 2]`, with the retarget answering `fenced` and
  no stderr line written, and every control run closed it once. So the window is in 1.2.0.
  **The log made outside any span is necessary in that order** (measured in the first diff
  review of the release preparation on 2026-11-29, with that one call removed from the probe
  and nothing else changed, three runs in each order on each tree, and re-run for the
  preparation with the same result): every run closed S once, the stopping shutdown of the
  forced order closed the old sink where it had closed S, and on this tree the change was not
  marked withheld. **The exit makes the second close as a second `shutdown()` does** (measured
  for the preparation with a copy of the probe that makes no second `shutdown()` and reports
  from an `atexit` handler registered before the library's, three runs in each order on each
  tree): forced, S's second close came on the main thread after the probe's `main()` had
  returned, at the same write count as the first, and control, S was closed once. **Not
  measured:** the probe's order also has a second span whose events the worker is writing to
  S while the change's fence flush is in flight, and it was not removed separately; no other
  order of calls was forced, and the diagnosis describes a sub-path with no log made outside
  a span, which was not run here; and how long a `shutdown()` leaves the window open was not
  timed. ~~**The probe and the diagnosis are not in the repository yet**: they arrive
  with the spec that fixes this, which also says whether the closure named above, written for
  the first window, serves both.~~ → SPEC-108 brought them in, as six probes in
  `docs/audits/2026-11-14-probes/verification/`: `spec108_forced_retarget.py`,
  `spec108_forced_same_sink.py`, `spec108_residual_no_write.py`, `spec108_cede.py`,
  `spec108_joins.py` and `spec108_fork.py`. It closed both windows by the keyed withhold, not by
  the closure named above. ~~Two passages are stale until that spec corrects them, and
  neither is rewritten here. `tests/soak_known.py` still says the two cannot be told apart.
  And invariant 5's recorded exceptions (`docs/invariants.md`, from "a `shutdown()` that a
  sink change in flight does not let take its decision") say that a sink change which starts
  after a `shutdown()` and retargets a worker built during it "may leave the sink that change
  installs open" until a later `shutdown()` or the exit closes it, and tie the second close
  to a `shutdown()` that "gave up waiting": in this window no wait runs out, and the sink is
  closed twice rather than left open.~~ → both corrected by SPEC-108: `tests/soak_known.py` now
  names what a Shape A record can be, and invariant 5 carries the two narrower exceptions above in
  place of the "gave up waiting" one. A scheduled night that meets this record still goes red.
  **Two more runner sightings since**, on `Model soak` measurement dispatches of SPEC-109's branch,
  on trees based on `72c5001f`:
  - run 46278679236, `[deliver-seed73900]`, `CloseBroken:repeat@3`; its second close followed a
    later swap's stale take 12.3 ms after the first;
  - run 46279936615, `[emit-seed91476]`, `CloseBroken:repeat@2`; the worker wrote nothing to that
    sink, and the second close came 4.3 ms after the first.

  Both have a `take(_close_owed)` then an `arm(change:_swap_sink)` before the first close, which is
  Shape A's record. The record does not carry whether the marking take saw the worker retired, so
  it cannot tell the window SPEC-108 closed from the residual it records.
  → **closed by SPEC-119 FR-001 to FR-003** (2026-12-01), by Andrew's ruling Q12 of 2026-11-30, which asked for a fix that makes the second close go away. Wherever a withheld change used to arm the sink it installs it now records a *withheld arm* (`_CloseRegistry.arm_withheld`): the sink stays owed, so every reader of "in use" keeps its answer, but owes no close of its own until something writes it, and the kept sinks the change cedes are recorded with it. A writer, the worker on each attempt or a log with no span, arms it ordinarily before it writes, and a take that takes it while the arm stands settles it, closing the recorded members in its place and not the sink (`_CloseRegistry.settle`), at `_close_owed`'s take, the swap's stale loop and its fenced branch. The arm stands only while the marking take's close of the sink ran or is in flight: a put-back of that take's entry, a refused or spared release and a closer thread that never starts turn it ordinary (`_CloseRegistry.unclosed`). The obvious fix, leaving the sink unowed, was built and failed `test_no_close_of_a_sink_beneath_a_withheld_changes_sink_overlaps_the_workers_write` rows 3a and 3c. The SPEC-108 probes, their wrappers passing SPEC-116's `only=` keyword through, now exit 0 in every form, 5 of 5 runs each.
- ~~**A written member beneath a caller's wrapper that does not forward its close, armed after a swap
  read the graph, is never closed**~~ (found by SPEC-108's execution review; invariant 5; it predates
  SPEC-108, which neither introduces nor fixes it). A caller's wrapper R holds a member K, and R's
  `close()` does not close K. A sink change installs R, and K is armed and written after the swap
  read R's graph (`_attach_written` runs at the swap's start), so the swap cedes K into R's graph
  without recording K as written beneath R. The SPEC-101 after-holder close then never reaches K:
  K is written and never closed. `docs/audits/2026-11-14-probes/verification/spec108_joins.py`'s
  `noforward` forms force it. K was never closed in 5 of 5 runs each on SPEC-108's tree, on that
  tree without its `joins or` term, and on `6430b618`, by the execution review. The probe exits 3
  in those forms on both trees, 10 of 10 each, in SPEC-108's build. With a wrapper that forwards
  its close, K is closed after its last write. **Closed by**, not designed: a member armed after
  the swap's read recorded as written beneath the holder it is ceded into, so the after-holder close
  reaches it.
  → **closed by SPEC-119 FR-004** (2026-12-01). Every cede the swap makes attaches the member it cedes to the closest caller's wrapper above it in the installed graph, where the written record shows the library wrote it (`_attach_ceded`), from the wrappers' graphs read once before the first section (`_cede_holders`), so a member armed after the swap's read is attached all the same. `spec108_joins.py`'s `noforward` forms exit 0, 5 of 5 runs each, and `tests/test_swap_residual.py::test_a_member_armed_after_the_graph_read_is_attached_at_the_cede` holds the non-withheld form.
- ~~**The overlap SPEC-101's FR-002 removes returns in the swap's unlocked graph-read window**~~
  (found by SPEC-101's build; invariant 5; measured at `60afdb03`; unfixed under the audit scope
  freeze). FR-002 orders a member after a caller's wrapper that one take takes with it. The swap's
  stale take decides under `_state._lock`, so it orders only by the graphs `_swap_sink` read before
  its first critical section, and it reads those only when two or more sinks are owed; a sink with
  no pre-read graph is neither ordered nor ordered behind (`_order_after`). A sink armed into the
  record after that read therefore escapes the order. Reproduced with a scratch probe, not
  committed: two orphan logs read A and then `Mine(A)` as the configured sink and park before they
  arm; an unconfirmed swap leaves X and Y owed; a swap to Z reads the owed X's graph, and the two
  logs are then let go to arm A and `Mine(A)`. The stale take holds both with no pre-read graph,
  so A is not ordered behind `Mine(A)`, and `Mine`'s close of A overlaps the library's:
  `A.at_entry=[2, 2] by_wrapper=[True, False] overlaps=1`. No event is lost; the two closes run at
  once, which is the shape SPEC-101 closed everywhere else. **Closed by** no spec yet.
  → **closed by SPEC-119 FR-005** (2026-12-01). The stale take takes only the sinks in its pre-section snapshot of the record, by identity, and leaves a sink armed after the graph read owed for a later `shutdown()` or swap, which reads its graph and orders it. `tests/test_swap_residual.py::test_a_sink_armed_in_the_graph_read_window_is_left_for_a_later_call` is this item's order, forced in 10 of 10 runs with no overlap.
- ~~**`test_concurrent_callers_over_seeds` does not assert its last caller's outcome**~~ (SPEC-116's
  system-frame diff review; invariant 5). The test's `last` thread
  (`tests/test_shared_sink_swap.py`) makes a `configure(sink=graph())` that races `shutdown()`, and
  every `graph()` holds `A`, so when it lands after the shutdown's take closed `A`, SPEC-112's
  refusal is the right outcome. CI run 46701857531, attempt 1, job "test (py3.12)", logged two
  `Exception in thread` tracebacks through `config.py` to `refuse_released` (`ValueError: sink
  holds a sink the library has already closed, or is closing`), reported only as
  `PytestUnhandledThreadExceptionWarning`, and the test passed; seed 3 ran 30 of 30 clean locally
  at `a92095fc`. Its other assertions hold on a refused run, so it is not vacuous, but this one
  outcome is unasserted, because `last`'s exceptions never reach `errors`. **Closed by** capturing
  `last`'s outcome and asserting it is either installed or exactly that refusal; the swap's
  residual spec (Spec C) inherits it.
  → **closed by SPEC-119 FR-006** (2026-12-01). The `last` thread records its outcome and the test asserts it is either installed or refused at the call with SPEC-112's `_RELEASED_ROOT` or `_RELEASED_MEMBER`, and `test_the_last_caller_racing_a_shutdown_is_refused_at_the_call` forces the refusal.

---

## 13. Non-goals (for now)

- ~~Emitting metrics or OpenTelemetry-native traces (we stay logs-only, but ID-compatible).~~ —
  **superseded in part, 2026-10-05.** In-library metrics stay a non-goal: they are derived
  downstream. OpenTelemetry-native traces are no longer one — OTLP spans built from `span.end`
  are a planned arc item, not yet built. Full entry: `docs/decisions/public-api/`.
- Querying, dashboards, or alerting — that's ELK / downstream.
- Log *routing* logic beyond a single configured sink per process.

### Known constraints

**What this section is.** A limit the design accepts and will keep accepting — usually because the
alternative was built and measured worse, or because fixing it would change a published contract.
It is **not** a backlog: something genuinely unfinished belongs in §12, which names what would
close it. A closed item is struck in place with the spec that closed it (SPEC-021's rule) and its
reasoning is *not* repeated here — that lives in `docs/decisions/` (the generated index lists its fence, and CLAUDE.md's Key
Decisions table names the area) and the delivery doc,
and a third copy is a fork with no merge.

- **`flush()` reports success over events `NATSSink`'s publish deadline absorbed.** Measured with
  a slow-but-healthy JetStream and `publish_timeout=0.2`: `flush()` returned `True` with 4 of 42
  events delivered and `health().sink` reading `failed=38`. This is SPEC-026's routing working as
  designed — absorbed partial loss is reported through `Health.sink`, and `flush()`'s verdict is
  built on `failed_batches`, which a returning `emit` does not move (SPEC-021). What SPEC-047 FR-001
  adds is that `NATSSink` can now absorb loss for a **timing** reason against a destination that is
  not failing, which it could not before. The alternative — raising when the deadline drops
  anything — would send a partially delivered batch back to `Worker._emit`'s retry and duplicate
  whatever landed, which is SPEC-018's rule and the reason partial failure must not raise.

- **`NATSSink` cannot drive a client it did not connect, so an injected client's liveness is the
  caller's.** A `nats-py` client is bound to the loop it connected on, and a flush driven from a
  second loop returned only at its own timeout — 3.001 s in three of three runs at `71e42dd`
  (SPEC-061, M10). So the server round trip before a publish, the confirmation after a core batch
  and the round trip at close apply only to a client the sink built from `servers=`; an injected
  `client=` keeps the driver's `is_connected` flag as its only guard, is never probed, and is
  ~~closed rather than drained~~ left open (SPEC-118 FR-001, Andrew's ruling Q10 of 2026-11-30:
  the sink's `close()` makes no call on it). A caller who injects a client owns its liveness, and
  closes it.

- **An event logged from a task that outlives its span leaves its trace.** `contextvars` copies the
  same `Span` object into every task created inside a span, so a fire-and-forget `create_task` can
  log after its parent returned. Since **SPEC-036 FR-004** the span's buffer is detached at submit
  and the span carries a `closed` flag, so that append is routed to the orphan path at append time
  rather than landing in a buffer nothing will emit — it is delivered, and counted in `orphan_lost`
  if it is not. **One window is narrower but not closed:** `api._log` reads the flag, then builds
  the event, then appends, and that sequence is not atomic against the close. A thread sharing the
  span (via `copy_context().run`, since a bare thread starts with a fresh context) can be inside
  `build_event` when the span closes, and its append then lands in the post-swap list — lost, with
  neither counter moving. Two asyncio *tasks* cannot reach it, because they cannot interleave
  inside a synchronous `_log`. It is recorded rather than closed because the fix is a per-span lock
  on the hottest path in the library, and the exposure is a shared-span thread logging at the exact
  instant of the detach.

  **SPEC-036 FR-001 widens this from the close to any flush.** The sweep performs the same detach
  on an **open** span, so `span.closed` is `False` and the orphan route the paragraph above relies
  on never engages — a racing append lands in the post-swap buffer and is delivered only if that
  span is swept or closed again. The character of the exposure changes with it: a close happens
  once per span, while FR-001 exists precisely so a long-lived span can be flushed in a loop. The
  window is still load-then-store on one attribute.

  **Two windows are involved and they take different fixes, which an earlier note conflated.** The
  *detach-vs-detach* race — a sweep and a close both rebinding `span.events` — is closed:
  `_sweep_lock` is taken by both `_sweep_open_spans` and `_flush`. One statement made that gap
  narrow rather than closed (no `CALL` between the load and the store, so today's GIL cannot switch
  inside it: 0 of 500 unforced trials, 10 of 10 with an opcode-level preemption), and
  `requires-python` has no upper bound, so a free-threaded build removes the accident. The lock
  costs +0.4% single-threaded and +0.9% across eight threads on the traced path, which is noise.
  The *append* race above — `api._log` reading the flag, building, then appending — is the one that
  stays open: closing it needs a **per-span** lock on the hottest path in the library, which is a
  different instrument and a real cost, and it is declined here rather than in passing. SPEC-091's
  worker sweep adds no instance of it: it deletes a slice **in place** and never rebinds
  `span.events`, so an append that read the attribute before the take lands on the same list and
  ships with the next sweep or the close. The owner's `flush()` sweep and the close still detach
  by swap, as before.

  **What the event ledger makes of these windows** (SPEC-088). An event the append window strands
  is credited when it is asked for and never handed over, so it stays in
  `health().events.open_spans`: visible for the first time, and not announced, since the shutdown
  check cannot tell it from an event on a span that is still open. Under the GIL the stranded
  append lands on the span's new list, because loading `span.events` and calling its `append` have
  no switch point between them; the close's own `span.end` is built before the buffer is read
  for the same reason (SPEC-088 FR-002 item 5). On a free-threaded build, which the library does
  not support, the counters stay exact, since none of them depends on the GIL, but both of those
  orderings do: a late append onto a list already handed over would reach `delivered` without the
  queue's count, and the ledger would report it in `unaccounted` where the library was silent.
  **A forked child over-reads `open_spans`**: its ledger starts with the events buffered on every
  span the parent had open, and those on other threads of the parent are in the child's memory
  with nothing in the child to close them, so they stay in its `open_spans` for life.

  ~~`Span.swept` is not a synchronization primitive either, and the guarantee it carries is
  single-threaded. `continue_trace` reads it and then re-parents across an ordinary function call,
  so a sweep landing in that gap still splits one span across two trace ids — reproduced 10 of 10
  when forced, 0 of 400 unforced, and reachable only with a shared span plus a concurrent
  `continue_trace` and `flush()`. The flag is now set *before* the detach, which narrows the
  reader's window and errs toward refusing, but only a lock held across the guard and the re-parent
  would close it.~~ — **closed by SPEC-091 FR-001**: every sweep sets the flag inside the sweep
  hold, and `continue_trace` holds the same hold across its check and its re-parent
  (`decorator._adopt_unswept`). With a 50 ms pause forced inside the re-parent and a 1 ms interval,
  19 of 20 root spans reached the sink with two trace ids without the hold and none with it;
  `spec091_continue_trace.py` on SPEC-091's build over `33a44e99` reads `split_spans=0`. What it cannot keep is its correlation: it becomes a standalone one-event span with
  a **fresh `trace_id`**, so it leaves the trace it was logically part of, not merely the span.
  `contextvars` offers no way to recover the parent once the span is gone, and the choice is
  against losing the event outright. Ordering is not promised either. A task whose logs must stay
  in the trace should be awaited inside the span.
- **A process killed without a drain loses what is buffered, and no counter survives to show it**
  (SPEC-091). `SIGKILL`, `SIGTERM` without a `shutdown()`, and `os._exit` still lose up to about
  one flush interval of an open span's events, every still-open span's `span.start`, and whatever
  is queued or in a batch the sink has not yet accepted. Because the sweep runs on the drain thread
  between emits, a kill that lands while the drain is inside an emit or a retry backoff loses
  everything logged on open spans since the last sweep, for as long as that emit has run. The
  default `SIGTERM` disposition does not run `atexit`, and ~~a handler that calls `shutdown()` is
  §12's finding-3 deadlock, so no signal handler sweeps~~ — superseded by SPEC-097: a handler's
  `shutdown()` runs, sweep included, at once, or, made inside a library lock section, when the
  interrupted call returns, and at the latest at the start of the exit drain; a handler that calls
  `os._exit()` after it exits before a held stop runs. Decision: *An open span's events ship on
  the worker's interval* (`docs/decisions/pipeline/`).

- **The open-span sweep accepts ~~four~~ three residuals** (SPEC-091; one struck by SPEC-097). **A `KeyboardInterrupt` landing
  just after a successful put** in `flush()`'s registry sweep, or any other asynchronous
  `BaseException` between the put and `Worker._offer`'s return, counts that take twice: once
  queued and once in `in_span_lost`, since the sweep debits a take whose hand-in did not return.
  Nothing after a put that succeeded can raise an `Exception`, so no ordinary fault reaches it.
  **A collector callback or finalizer that runs inside a sweep hold** runs there, so its own
  stderr lines and orphan emits are written while the hold lasts and other closes wait on it: the
  one exception to "nothing is written to stderr under the lock", accepted because the callback's
  own runtime already extends the hold. ~~**A traced close made while its own thread holds the worker
  queue's mutex**, as a collector callback inside `put_nowait`'s section could make, waits on that
  mutex in its own submit and never returns, since `queue.Queue`'s mutex is a plain `Lock`; this
  predates SPEC-091 (it hangs on the base `33a44e99`), and SPEC-091's sweeps do not join it: they
  take the mutex for at most `worker._SWEEP_WAIT` and no other lock under the hold (diff review,
  frame 2).~~ — superseded by SPEC-097 FR-004: the worker queue's mutex is an `RLock`, so that
  close's submit re-enters it and returns (`spec097_signal_in_section.py`'s `submit/span` row).
  The take's exactly-once argument rests on the GIL (each `list` and `dict` operation it uses is
  one C call with no switch point); on a free-threaded
  build it is unproven, and no free-threaded run was made.

- **An orphan log can wait on the sink lock.** A sink holding mutable transport state serializes
  `emit` for the whole operation (§9, SPEC-028), so a level call made with no active span — which
  emits on the caller's own thread — can block behind an in-flight emit, including its retry
  backoff. This is a deliberate trade and the alternative is worse: unserialized, those same two
  callers corrupt the sink's state, which for `SQLiteSink` was measured crashing the interpreter
  outright rather than merely losing rows. It does not touch the traced path, where events go to
  the worker queue and the decorated function returns without waiting on anything. A caller who
  wants the orphan path off the critical path should open a span; that is what the
  buffer-then-flush pipeline is for.

  **Since SPEC-074 and SPEC-076 the wait is one round, never a backoff, and the lock is the
  closed guard's.** An engine sink holds its transport lock for one round inside `deliver` and
  waits between rounds with no lock held, so an orphan caller waits for at most the round the
  drain thread is inside. A `SERIAL` guard (the seven engine sinks that cannot share their
  transport, `FileSink` and `RotatingFileSink` among them since SPEC-082, and `SQLiteSink`,
  which locks in `emit`) holds its lock across each
  section; a `CLOSE_ONLY` guard (`MongoDBSink`, the Redis sinks, `KafkaSink`) takes none, so on
  those an orphan call does not wait at all.

- ~~**A process that only ever used the orphan path never closes its sink**, and a sink
  adopted after `shutdown()` is closed by nothing.~~ — **fixed by SPEC-031 FR-006 and
  SPEC-033.** The reasoning is in `docs/decisions/pipeline/` ("The close is once-only across
  both delivery paths"), `docs/decisions/sink-lifecycle/` ("A sink handoff is owned by whoever is delivering") and in
  [SPEC-031](spec-delivery/SPEC-031-audit-small-corrections.md) and
  [SPEC-033](spec-delivery/SPEC-033-orphan-path-sink-handoff.md); it is not repeated here.

- ~~**A sink handed back after being swapped out is closed twice, on both paths**, and two
  concurrent `configure(sink=…)` calls double-close a sink.~~ — superseded: since SPEC-112 that
  hand-back is refused at `configure()` (`docs/decisions/sink-lifecycle/`, *A sink factory builds
  each process's own sink lazily, and sink= refuses only what can never work or the library has
  closed*). **The entry was wrong in both
  halves, and SPEC-045 corrects it rather than deleting it, because it was believed and acted
  on.** A sink that takes an event *after* its close has something new to flush, so a second
  close is owed rather than spurious: refusing it was built and measured stranding 2 of 3
  events on a wrapper graph and losing on 31 of 80 lifecycle-fuzz seeds against 0 before.

  The real defect was the opposite one — **the live sink closed by nobody**. The record of
  which sinks the orphan path owed a close for was a single slot, so arming a second discarded
  the first: measured with every `configure()` call sequential on one thread and only an
  ordinary `info()` racing, `C.closes == 0` on the sink every event was going to. No lock
  around `configure()` reaches that, which is why its documented "not thread-safe" was not the
  explanation. `_orphan_owed` now holds every owed sink and needs no record of *closed* ones,
  so the pinning objection this entry used to carry never applied.
  Full reasoning in [SPEC-045](spec-delivery/SPEC-045-every-owed-close-is-performed.md).
  **The concurrent half was real after all** (2026-11-11): SPEC-078's review measured two
  concurrent `configure(sink=…)` calls closing one sink twice with nothing written in between,
  which `config._sink_lock` now prevents (§7).

- **A sink a log outside a span is inside is not closed under it, so five shapes leave a sink
  owed or close it under a write** (SPEC-116). The orphan path and the sink flush `flush()`
  makes mark the sink on the caller's thread, every take reads the marks after it withdraws a
  sink, a `shutdown()` or the exit waits within its one closer grace for another thread's mark,
  and a call's own thread's mark is passed over. A late writer whose log marks after a take's
  second read misses the owed record and arms the sink again, so its write may overlap the close
  that take handed off (the SPEC-030/045 race) and is owed a second close after it. That costs:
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
- **A sink a swap keeps is closed by the graph that holds it, so some shapes are the caller's
  wrapper's or the read's, not the library's** (SPEC-087 FR-004, SPEC-101). Since SPEC-087 a
  `configure()` reads the graph it installs and keeps every sink in it open (§7, step 4); the kept
  sink is closed when its holder is released. For a shipped wrapper that is the library's own
  forwarded release, which skips what the decision keeps. For a wrapper the package does not ship
  it is the wrapper's own `close()`, which no rule in `release` can reach, and since SPEC-101 the
  library's close of each member it wrote to, made after that `close()` returns; the read itself
  stops at a bound. The counts below were measured at the commit that merged SPEC-087 with the refusing double of
  `tests/test_shared_sink_swap.py` (a sink that refuses after `close()` and counts its closes),
  one write before the swap and two after, then `shutdown()`; "spans" is a span per write, two
  events each, and every refused event is counted and announced, so invariant 2 holds and the
  loss is visible.

  - **A `sink_factory` that has not built.** `configure(A)` then
    `configure(sink_factory=lambda: A)`: the factory wrapper holds nothing when the swap reads it,
    so A is released, and the factory later returns a closed sink. With no span A took 1 of 3
    events, refused 2 (`orphan_lost=2`) and was closed twice, at the swap and at `shutdown()`;
    with spans it took 2 of 6 and the batch of 4 was abandoned (`failed_batches=1`). A factory
    is meant to build a sink of its own (`docs/decisions/sink-lifecycle/`, *A sink factory builds
    each process's own sink lazily*), which this one does not.
  - **A sink past the read's bound**: more than one plain container below a holder the package
    does not ship, or past `_MARKING_CEILING` objects entered. A caller's holder keeping A as
    `self.boxes = [[A]]`, installed over A: the same counts as the unbuilt factory, on both paths.
    A read that trips or raises writes one line saying a shared sink may be closed while still
    in use.
  - **A wrapper the package does not ship, which closes its member itself** — `Mine.close()`
    calling `A.close()`, or a subclass of a shipped wrapper overriding `close()` to do so.
    Displaced while A is kept, `configure(Mine(A))` then `configure(A)`, it closes the live sink
    as before SPEC-087: the same counts as above, for a `Mine` that subclasses a sink and for one
    that subclasses nothing. Where the record also owes A — after an unconfirmed `configure(A)`
    then `configure(Mine(A))`, and after a straddling orphan log with `Mine(A)` — `shutdown()`
    closes A twice, **two closes in sequence**: `Mine`'s own, then the library's once it has
    returned (SPEC-101 FR-002), with no event refused. At `60afdb03` both sequences read 2 closes,
    0 overlapping and 0 refused. On SPEC-087's tree the two closes overlapped; at `5cb0f449` the
    unconfirmed sequence did the same, and the straddle closed A three times and lost events
    (SPEC-087 *Evidence*). Forward on a fenced swap or with no worker the read reaches into such a
    wrapper and A joins it: A is closed twice in sequence, by `Mine.close()` and then by the
    library, where SPEC-087 read one close. Each second close is one the sink protocol's
    idempotent `close()` absorbs.
  - **A wrapper that leaves its member alone.** Installed over a kept sink —
    `configure(A)` then `configure(Leaves(A))`, or `configure(MultiSink(A, B))` then
    `configure(Leaves(A))` — A takes 3 of 3 events, no loss term moves and **A is closed once**,
    by the library after the wrapper's close (SPEC-101); SPEC-087 closed it 0 times, and
    `5cb0f449` once at the swap, losing the events after. As a remaining holder with a retired
    drain thread inside it, the same one close, never under that thread, where `5cb0f449`'s one
    close was made under it. A wrapper written to and closed again has A closed again after it,
    as `MultiSink(A)` does. §12's *Resolved* carries the probe.
  - **A member behind a slow or hung caller's wrapper.** One decision that takes both a caller's
    wrapper and a sink beneath it closes the sink only once the wrapper's `close()` returns
    (SPEC-101 FR-002), so the member waits for it. After an unconfirmed `configure(A)` then a
    holder over A and `shutdown(timeout=0.5)`, `spec101_slow_holder.py` read at `60afdb03` A's
    close 3.0 s after the `shutdown()` call behind a wrapper whose `close()` takes 3 s, 20.0 s
    behind one that waits 20 s, and 0.0 s behind a shipped `MultiSink(A, Z)` whose Z takes 3 s,
    because a shipped holder is never ordered. The `shutdown()` call itself returned only when the
    holder's inline close did, before SPEC-101 as after, so a wrapper whose `close()` never
    returns leaves its member unclosed.
  - **A sink the library first writes through a caller's wrapper.** In `configure(Leaves(X))`, or
    `configure(X)` with nothing written and then `configure(Leaves(X))`, the library has
    delivered only to the wrapper, so X is not attached and its close is the wrapper's: at
    `60afdb03` both read `X.closes=0` with every event delivered. Invariant 5 promises a close
    to a sink the library wrote to, and since SPEC-112 at exit to a sink it was handed and never
    wrote to that no other live sink handed to it or held by it reaches; X lies beneath the
    wrapper, so it is still the wrapper's.

  Deferring the displaced wrapper's release was built and is rejected: under 200 rounds of
  `configure(Mine(A))` and `configure(A)` it left 201 sinks owed and called `A.close()` 201
  times at shutdown, 199 of them overlapping, which is the unbounded record SPEC-081 removed. A
  caller who writes a wrapper has two routes, measured in both directions and on both delivery
  paths with no event lost, and `README.md` (*Writing your own sink*) gives them: build the
  wrapper on a shipped one and inherit its `close()`, so its member sits in a declared slot and
  is closed once through `release`; or leave the member's close out of the wrapper's `close()`,
  and the library closes a member it delivered to directly after each close of the wrapper that
  the library makes, while a member it never delivered to directly is the caller's to close
  (SPEC-101). There is no third,
  because a wrapper has no public means to declare its members. The fifth shape, a stop-signal
  hand to a sink a straddling log put back in the record, was §12's and is closed by SPEC-098.

- **`Worker._release_waiters` reads `queue.Queue`'s internals, and there is no public
  alternative.** It takes `self._queue.mutex` and iterates `self._queue.queue` — both private —
  to find the `flush()` markers still queued when nothing will ever read them again, so no
  caller sits out its full timeout. **It is one of three things that carry that guarantee, not
  the whole of it** (SPEC-050 FR-001): this sweep answers what is queued *at the moment it runs*,
  `flush()`'s own re-check answers a marker that arrived after it, and `flush()`'s sliced put
  answers a caller that could not enqueue one at all. "No caller who passed `timeout=None` waits
  forever" is the three together; each alone leaves a hole the others cover. The
  audit that produced SPEC-024..031 flagged it; **SPEC-031 FR-005 records it rather than
  changing it**, per SPEC-021's rule that an open item is closed by being fixed, settled, or
  recorded. It is called on the terminal-failure path, on the clean shutdown path since the
  shutdown-sentinel fix, and on the expiry path since SPEC-050 FR-001 — the same
  enqueue-after-the-drain race reaches all three.

  **The private read now covers only half of what the method answers** (SPEC-050 FR-001). A
  marker the drain thread has already dequeued is held in that thread's local, where no queue
  read can reach it, so those are tracked separately and answered **before** this read and
  outside its `try`. The blast radius below is therefore unchanged rather than widened: a CPython
  change still costs waiters whose markers were queued, and never one whose marker was in flight.

  It stays a **read**. A write was built and reverted: the first fix for a stranded `_SHUTDOWN`
  sentinel rebuilt the deque without it, and rested on the claim that "nothing in this module
  ever blocks on `put`" — which is false, `flush()` uses a blocking `put` by design, so freeing
  capacity without notifying `not_full` would leave that caller parked with space available.
  Fixing the sentinel by **ordering** instead (queue it before setting `_stop`, and break the
  drain loop on it) makes stranding impossible while the drain loop is running, rather than
  repairable, and needs no write at all. The put is skipped for a thread that is already gone,
  since a terminally dead drain will never read a wake-up and one queued for it would strand
  permanently — the one path the ordering cannot reach, and not a silent one, because
  `stopped_reason` is non-`None` there. The gate is `_drain_finished` rather than `is_alive()`,
  because the thread stays alive throughout `_terminal_failure`, which writes to stderr and can
  block on a slow reader; the flag is set before that call.

  The residual is that a marker stranded by the sibling race is answered but left queued,
  so `health().queued` counts it; removing it would mean deleting a *specific* item, which
  `Queue` cannot do, and draining to reach it is not available either — post-shutdown
  submissions must stay queued, since that is exactly what `submitted_after_shutdown` reports
  (SPEC-030).

  Why no alternative: the markers must be *read* and not *consumed*, and **every public method
  `Queue` has either removes an item or reports only a count** — none of them inspects without
  removing. That property is stated rather than enumerated on purpose: a list here rots. It was
  written once as `get`/`put`/`qsize`, corrected in review to add `empty`/`full`/`task_done`/
  `join`, and was *still* incomplete, because Python 3.13 added `Queue.shutdown()` — which CI
  gates on. The property has held across every version; the roster has not. The draining
  alternative
  (get everything, answer the markers, put the rest back) would destroy the queued event-lists
  that `health().queued` and SPEC-019's terminal-failure line report as the evidence of what was
  lost. Snapshotting under the queue's own mutex is also what makes it impossible to miss a
  marker mid-iteration.

  What would break: a future CPython that renames or removes `Queue.mutex` or `Queue.queue`, or
  changes `queue` to a non-iterable container. The failure would be an `AttributeError` or
  `TypeError` inside `_release_waiters`, which swallows it — so the visible symptom would be
  flush waiters silently timing out after a terminal worker failure, not a crash. A test
  exercises the method against a queue holding a mix of markers and event-lists, so the change
  surfaces as a test failure on a new interpreter rather than as that silence.

  **`Worker._queued_submissions` is the second reader** (SPEC-068 FR-001). It takes the same
  `Queue.mutex` and iterates the same `Queue.queue` to count the submissions still queued —
  every entry that is neither the `_SHUTDOWN` sentinel nor a flush marker, `_final_drain`'s own
  classification — for the expiry line and the unconfirmed-swap line, which `qsize()` cannot
  serve because it counts the sentinel and the markers too. Its blast radius is smaller than
  `_release_waiters`': the same CPython change would make it return 0, so both lines would lose
  their queued clause and say nothing false. A test replaces the mutex with one that cannot be
  entered and asserts exactly that.

- **A borrowed client outlives the sink that used it, and the sink refuses regardless.** Closing a
  sink built on an injected client (`SQSSink(client=…)`, `RedisListSink(client=…)`,
  `MongoDBSink(client=…)`) does **not** close that client: it is the caller's to release, and
  reaping a connection pool an application still uses elsewhere would be the library reaching
  outside its own lifetime. The consequence is that a closed sink's client will happily take a
  write, which is why the post-close refusal is keyed on the *sink* being released rather than on
  ownership (SPEC-032 FR-001). A guard keyed on ownership would leave every injected-client sink
  accepting after `shutdown()` — the majority configuration in tests and in any application that
  manages its own pool.

- **`shutdown()`'s timeout bounds the drain, not the sink's `close()`.** This narrows SPEC-027
  FR-004, and the narrowing is SPEC-028's doing: `close()` now takes the sink's emit lock, so an
  application thread parked on the orphan path inside a driver call with no timeout of its own
  delays the close with no ceiling. `shutdown(timeout=...)` bounds `thread.join()` and, since
  SPEC-030, the grace it grants a swapped-out sink's close — **one grace per call** since
  SPEC-078, whose close registry ends every graced wait of a `shutdown()` at one instant, where two
  waits each computing their own had measured 4.00 s against a 2.0 s grace — but not this close,
  the live sink's, which stays inline and unbounded, nor a shutdown's own fan-out closes, which are
  joined in full (SPEC-046). **The cost does not multiply by the number of sinks owed a
  close** (SPEC-046): they run concurrently and are all joined, so this limit is one close, not
  their sum. **It reaches the orphan path as well as the worker's**
  (SPEC-044 FR-006): a process that only ever logged outside a span closes through
  `_close_orphan_sink`, which calls `release(owed)` inline before `_shutdown_worker` consults its
  deadline at all. Measured 6.01 s against `shutdown(timeout=2.0)` on both paths, with a
  6-second `close()`, and 30.01 s against the same timeout with a 30-second one — the
  elapsed time tracks the close, never the timeout. A test now pins both paths, so a later change
  that bounds this close fails until the documentation moves with it. Running *this* close on a
  joinable daemon thread was built and
  **reverted**: at
  interpreter exit that daemon is killed wherever it has reached — and for `SQLiteSink` that can
  be *inside* `commit()`, which is the partial write FR-004 exists to avoid rather than the
  leaked handle it knowingly accepts — and it could not tell a slow-but-successful close from a
  stuck one, so it reported `ShutdownTimeout` and "left open" for closes that had completed.
  A wrong signal is worse than a slow one. Bounding this properly needs the sink's `close()` to
  be interruptible, which is a change to the sink contract rather than to the worker.

  **SPEC-076 narrows what the close waits for, not the release.** A close on a sink's closed
  guard refuses every later caller from the moment it begins, so it waits behind at most one
  section: for a `SERIAL` guard the one holding the lock when the close began — one round of an
  engine sink, bounded by the driver call's own timeout where it has one, or one batch's write —
  rather than any number of callers queued on a lock that is not FIFO; for a `CLOSE_ONLY` guard at
  most `CLOSE_OVERLAP_WAIT` (0.5 s), after which it releases and a call still inside is counted or
  meets the closed client. The release itself — `client.close()`, `producer.flush()`, a file's
  `close()` — stays as unbounded as above, and what bounds the exit is still
  `DEFAULT_CLOSER_GRACE` for a detached close.

  ~~**The same gap reaches `configure(sink=...)`**~~ — **closed by SPEC-030's follow-up.** It did:
  a late sink swap closed the previous sink inline on the caller's thread, so a `KafkaSink` whose
  broker was unreachable blocked `configure()` inside `producer.flush()` (measured at 8.0 s against
  a 5 s budget), and any SPEC-028 locking sink blocked behind an orphan-path writer holding the
  emit lock. The swap's deadline now covers that close too (§7).

  **What made the fix available here** is that the wrong-signal objection is dissolved rather than
  argued with: **nothing is derived from an expired join.** No counter moves and no line is
  written, so a slow close can never latch a loss on a healthy swap — `incomplete_swaps` keeps its
  narrower meaning, a *drain* that could not be confirmed. The operator is not left blind, though:
  `health().closing_sinks` reports the closes running at the instant it is read, a live fact rather
  than an inference from a timeout.

  **The closer is a daemon, and neither thread flag is sufficient on its own** — both were built
  and measured. Non-daemon: CPython joins non-daemon threads *before* running `atexit`, so a single
  hung close stopped the exit drain from ever running — the **live** sink never drained or closed,
  its buffered events lost, the application's own exit handlers never run, and the process hung
  until killed. Daemon alone loses the opposite case: a close that is slow but *succeeding* is
  killed at exit, and for a sink whose `close()` **is** its delivery (`KafkaSink.close()` flushes
  the producer) that is its whole buffer — measured, the same swap kept those events under a
  non-daemon thread and lost them under a daemon. *Corrected 2026-11-20 (SPEC-094):* a
  `KafkaSink` round now waits for its own delivery reports before its verdict, so what its close
  still flushes is only the messages a round left `UNKNOWN` when its wait ended, already counted
  as may-have-landed; a close killed at exit loses their remaining chance to land, not uncounted
  events.

  So the flag is not the mechanism; **the capped grace is.** `shutdown()` drains and closes the
  live sink, then joins any outstanding closer for `DEFAULT_CLOSER_GRACE`, carved from its own
  budget. A slow close finishes and a hung one costs only the grace. The cap is what does the
  work: without it a stuck close would hold a process at exit for the whole 30 s shutdown budget,
  and a close still running here already had the swap's entire budget, so it is far more likely
  stuck than slow. Running *after* the live sink's close is defence in depth rather than the
  guarantee — measured, both orders deliver the live sink identically, because the cap returns
  control long before anything is at risk. It is still the right order, and pinned by a test: it
  is what holds if an external deadline kills the process during the grace.

  Two residual costs, recorded rather than hidden. First, a `close()` still running after the grace
  is abandoned, losing that sink's own tail, with `closing_sinks` as the only warning. Second — and
  this is `_close_if_owed`'s objection genuinely reaching a swap, where it did not while the close
  ran inline — an abandoned close is killed *wherever it has reached*, which for `SQLiteSink` can
  be inside `commit()`. That is the partial write SPEC-027 FR-004 ranks worse than a leaked handle,
  now reachable here, and the grace is what makes it unlikely rather than impossible: the sink must
  still be stuck after the swap's budget *and* the grace, which for a swapped-out SQLite connection
  means an orphan-path writer has held its emit lock across both. Neither weakens `shutdown()`,
  whose close stays inline. Configure the sink before the first log where you can — that path has
  no worker and nothing to close.

- **Trace context crosses a process boundary only when the caller carries it.** ~~A trace is
  per-process~~ — **closed by SPEC-014.** `@trace` still mints a fresh `trace_id` whenever no
  span is open, so *by default* N processes produce N unrelated traces; the difference is that
  this is now fixable rather than inherent. `continue_trace(traceparent=...)` (or explicit
  `trace_id` / `parent_span_id`) adopts an inbound context and re-parents the already-open root
  span, and `current_traceparent()` / `current_baggage_header()` publish it on the way out.

  What remains a constraint is that **propagation is manual**: the library reads and writes the
  header, the caller moves it through whatever payload already crosses the boundary. There is no
  HTTP client patching, framework middleware, or boto3 hook, and there will not be — that is
  auto-instrumentation, a different product, and it needs the dependencies the core deliberately
  does not have.

- **A context released at a root span is released in *that span's* context.** Baggage and the
  adopted trace context are taken back out when the root span closes (SPEC-024), but the write
  lands in whichever `contextvars` context the span's `finally` runs in. Adopt *outside* a span
  and then dispatch it into a child context — any `asyncio.Task`, including the one
  `asyncio.run` creates — and the clear lands in the copy while the parent keeps the adoption.
  `contextvars` offers no way to write to a parent context, so this cannot be fixed in the
  library; it is closed by documentation and a test that pins it. The documented placement —
  `continue_trace()` on the entry point's first line, inside the span — is unaffected, and
  `reset_context()` is the remedy for a caller who adopts before dispatching.

- **Nested-span memory is O(depth²).** The span stack is a copied tuple and each
  `contextvars.Token` pins its predecessor, so a call nested N deep holds N tuples of up to N
  entries until it unwinds. Irrelevant at real depths — 100 deep is about 50 KB and the stack is
  clean afterwards — and measured so the shape is on record (2026-09-04 audit, N10, at `456e9b7`):
  `tracemalloc` peak 5.3 MB at depth 1,000, 69.2 MB at 4,000, 266.5 MB at 8,000. A depth that makes
  this matter has recursed past anything a trace should describe.
- **The payload ceilings bound each *value*, and the pass budgets of 131,072 values and 16 MiB
  of text bound the work, not the event's size at a destination.** `max_value_bytes`,
  `max_stack_bytes`, `max_keys` and `max_depth` (SPEC-017) each bound one value, so a legal event
  can still be large: 256 keys × 8192 bytes is roughly 2 MB, past `SQSSink`'s default 256 KiB,
  and SQS's own 1 MiB — measured at
  `456e9b7` as a 2,060,506-byte event, serializable and marked `truncated` (2026-09-04 audit,
  N11). Acceptable because
  it is *visible* — a sink with a hard limit drops the event and counts `dropped_oversized`, so
  the loss is signalled where it happens rather than passed downstream silently. SPEC-057 bounds
  each coercion pass as a whole: at most 131,072 values visited and 16 MiB of text charged, and
  the value that crosses either budget becomes a marked `<node limit>` or `<size limit>` after
  which nothing is visited. A transform's types-only coercion runs outside both. That is a *work* budget on the caller's thread, not a limit tuned to
  any destination: `json.dumps` escapes a control character as six bytes, so the serialised worst
  case is about six times the byte budget per pass (96 MiB), and a boundary event takes two
  passes, `build_event`'s and `backfill_baggage`'s, so about twice that. ~~A per-event byte
  ceiling was deferred by SPEC-017, again by SPEC-020, and deliberately again by SPEC-021: it is a
  feature with real design surface (what happens on breach, which fields are sacrificed first) and
  belongs in its own spec.~~ Reversed by SPEC-057: a breach is a placeholder and a stop, and walk
  order decides what is sacrificed. Lower `max_value_bytes` / `max_keys` if your destination's
  limit is tight; that, not the budgets, is what meets it. Note `max_value_bytes` carries two
  units — UTF-8 bytes for a string, rendered decimal length for an integer (SPEC-020, SPEC-021).

- **Backpressure is drop-newest, and is not configurable.** When the worker's bounded queue is
  full a submission is discarded rather than blocking the caller (§9): `health().dropped` counts
  it and stderr warns on the first drop and every thousandth (SPEC-017 FR-005). Blocking instead
  would push sink latency back onto the decorated function, which is the failure §9 exists to
  prevent, so the default is not merely a default — it is the behaviour the design commits to.
  A configurable drop-vs-block policy remains unbuilt (see §12).

- **A `BaseException` from a sink ends the worker — recorded, not silent.** `MultiSink.emit` and
  `Worker._emit` both catch `Exception` on purpose; widening either to `BaseException` would
  swallow a `KeyboardInterrupt` raised inside a child sink and carry on to the next one, which is
  worse than the failure it would prevent. Since SPEC-019 the escape is caught by the drain
  thread's terminal guard, which records the exception *type* in `health().stopped_reason` and
  writes one stderr line stating what was held and what was still queued (SPEC-021 FR-002). The
  worker is not restarted: a thread that resurrects itself fights a process trying to exit.

- **A diagnostic can be written while the lifecycle lock is held (SPEC-035 FR-006).** The
  process-wide lock in `_lifecycle.py` is released before anything that blocks on a destination —
  `_lifecycle.release(owed)` runs outside it, and a detached release only starts a thread — with one exception:
  three sites can reach `_diag` while still holding it, so a wedged stderr stalls every orphan
  emit and every first `@trace` in the process behind it.

  - `_note_orphan_emit` → `_offer_orphan_signal` → `_lifecycle.offer_stop_signal` → `_diag.absorbed`
  - `_adopt_declined_swap` → the same path (this site arrived with SPEC-035 FR-003)
  - `_swap_sink` → that path, **and** `_lifecycle.release(..., detached=True)`, which writes on a thread-start
    failure, also under the lock

  `_close_orphan_sink` is deliberately not one — its `_diag` write sits outside the `with`.
  It is an **error path only**: `offer_stop_signal` writes just when a sink's `log_foundry_stop_signal`
  setter objects, and a detached release just when the interpreter refuses a thread. The fix —
  returning a flag and writing after the release — spreads one diagnostic decision across two
  functions at all three sites to save a write that happens only then, so it is **recorded rather
  than taken**. `Worker.submit` is the counter-example and is deliberately inconsistent with
  these: it writes its queue-full line *outside* its own lock for exactly this reason, which is
  the shape to copy if a fourth site ever sits on a hot path. Found as C5 by the 2026-08-07
  audit; the AC that recorded it named two sites, and re-auditing the rule rather than the line
  (`docs/process/reviewer-contract.md`) found the third.

  **Narrowed when the stop-signal hand left the lock** (fix after SPEC-079): `offer_stop_signal`
  now runs with no lifecycle lock held on every path, so its `_diag.absorbed` no longer writes
  under it. Of the paths above, only `_swap_sink`'s detached release, which writes on a
  thread-start failure, still writes while holding it.

- **A fork's repair stops at the library's own objects, and the things below sit outside it**
  (SPEC-039 FR-005, SPEC-079). The child's one walk starts from the runtime's roots — the
  configured sink, the worker and the late worker — and replaces locks only on what this package
  defines; it reaches a package object behind a third-party holder, or two containers down, from
  what its repair frontier forwards to its marking frontier, which repairs and re-acquires it
  **within that frontier's ceiling** (§9). What follows is reachable only by reaching into
  somebody else's state, which would be a fork fix that breaks a driver, or lies beyond that
  reach.

  - **A third-party client that buffers across `emit`.** `KafkaSink`'s producer holds a local
    batch and ~~`GooglePubSubSink` holds unresolved futures~~ the publisher client behind
    `GooglePubSubSink` holds its own batches, so a fork mid-batch there can still
    duplicate what the parent had queued or strand it in a child that never resolves it.
    *Corrected 2026-11-20 (SPEC-094):* the sink itself holds no future awaiting a verdict between
    emits, since each round waits on its own (*corrected 2026-11-22:* it keeps the ones a round
    left `UNKNOWN` for `close()` to wait on, and a child never waits on the parent's: the library
    never closes an inherited sink that has no `reacquire_after_fork()`, and a caller's own
    `close()` in the child drops a list kept under another pid, so it returns at once); what the client still holds is publishes a round handed over and
    stopped waiting on, already counted as may-have-landed, or a round in flight at the fork. This is
    a *different* hazard from the shared handle below — that one is the caller's object, this is
    a buffer nobody in this process can address — and the `reacquire_after_fork()` hook
    cannot help, because there is no descriptor to redirect.
  - **`StdoutSink` carries a fork duplication hazard and is deliberately not fixed.**
    It writes a batch into a buffered stream and flushes once at the end, so a fork landing
    between the two leaves both processes holding the same pending bytes — but `sys.stdout`
    is a **process**-owned buffer, and discarding the application's pending output to protect
    the library's own is not a trade a logging library may make. This occupant was not expected
    when the hook was designed and is the reason it is per-sink rather than global.
    > Superseded in part by SPEC-082: this said `StdoutSink` "carries the file sinks'
    > duplication hazard". The file sinks no longer have one: they write through an unbuffered
    > handle, so a child inherits no buffer, and their hook drops the parent's pending tail
    > (*A value the child inherits is stranded, never merely detached*,
    > `docs/decisions/pipeline/`).
  - **A third-party sink's own locks are not repaired, and its hook is never called.** A sink
    satisfying `Sink` *structurally* — which is how every shipped sink satisfies it — is outside
    the ownership test, so a lock it holds stays held by a thread that does not exist and a
    buffer it owns stays inherited, even when a wrapper this library owns is holding it.
    Inheriting from `Sink` or from a shipped sink is what brings it inside. The one consequence
    that would otherwise break an earlier guarantee is closed separately: the worker rebuild
    **re-offers** its fresh stop signal, so SPEC-027's interruptible backoff still holds for a
    sink the walk cannot enter. The one exception is a sink the forking thread was being offered
    (SPEC-083). The child runs nested inside that sink's setter call, so the rebuild skips it, and
    the child's `shutdown()` sets the event that sink holds instead. §13 has the entry *A child
    forked inside a stop-signal setter keeps the event it was being offered*. A **shipped** sink
    held inside a third-party wrapper is repaired and re-acquired since SPEC-079, from the
    forwarded seeds, within the marking ceiling; past a tripped ceiling it is neither. Its
    `SinkCounters`, and every engine sink's, are repaired
    whatever holds them, from a registry of the live ones.
  - **A package object reachable only through a callable is neither repaired nor marked**
    (SPEC-079). A third-party wrapper that keeps `self._emit = file_sink.emit`, a closure cell or
    a `functools.partial` holds the sink where no reading walk follows: descending into callables
    routinely escapes into application state through a callback's closure or a bound method's
    `self`, which would trip the ceiling in every child and make each one pay for a scan of its
    whole heap, and refuse every inherited sink it finds there (the bounded record's residual 6,
    below). Hand the library the sink itself, or build it in the worker process with
    `sink_factory=`.
  - **The converse costs a mixed-base class its foreign attributes.** Ownership is keyed on the
    whole MRO, because subclassing a shipped sink is a documented extension point and a
    defining-module test walked straight past a `_lock` that `FileSink.__init__` built — measured,
    the child hung. So `class MySink(FileSink, ThirdPartyBase)` has its *foreign* primitives
    replaced too, measured. A separately **held** client is still untouched; the two cannot be
    told apart from the instance, and refusing the mixed case would mean refusing the sink's own
    lock with it.
  - **A sink the application holds but never gave the library is not reached at all** — the walk
    starts from the runtime's roots, and such a sink is reachable from none of them. Same accepted
    boundary the locks already carry; `sink_factory=` is the library's way to build the sink in
    the worker process instead.

- **A sink `configure()` cannot prove unpatchable is accepted, and if it never gains an `emit`
  its batches are lost counted and announced** (SPEC-079 FR-005). Of the values themselves, only
  exactly one of a closed list of builtin types is refused at `configure(sink=…)` and in the
  wrappers; a graph that contains itself is refused as well, under the next item. A user-defined class
  with no `emit` is a heap type, which can always gain one, so it is accepted: on the worker path
  its batches are counted in `failed_batches`, on the orphan path in `orphan_lost`, and both are
  announced. Another unpatchable C type — `memoryview`, an extension type — is accepted the same
  way. The rejected predicate, "not a heap type and no instance `__dict__`", refused
  `weakref.proxy(sink)` and `super(Sub, inst)`, which deliver.

- **A sink loop is refused only where the library can see it** (the sink-loop fix, 2026-11-11).
  `_sink_arg.loop_in` follows the package wrappers' forwarding positions and `super` objects,
  statically, at a wrapper's constructor, at `configure(sink=…)` and at a factory build; a `super`
  is followed only when its `emit` resolves to a package wrapper's or a subclass's, and a `weakref.proxy` is caught
  only when it points back at a node already on the walk's path. Four loops are not found and still
  recurse until `RecursionError`, duplicating an `emit`'s batch on the way: one through a
  third-party sink's own code, since a sink that merely keeps a reference to its parent must not be
  refused; one that closes only beneath a `weakref.proxy` to a node off the path, whose referent no
  static read reaches; one formed after the last check ran — a slot assigned later, or two factory
  wrappers whose factories each wrap the other, building at the same moment on two threads; and one
  deeper than `_LOOP_CEILING` visits. The rejected runtime re-entry guard would catch them at a cost on every
  wrapper call (`docs/decisions/sink-lifecycle/`).

- ~~**After a tripped marking ceiling, a child that re-configures an unrecorded inherited sink
  owns it and closes it** (SPEC-042, SPEC-079). A marking that trips `_MARKING_CEILING` sets
  `_marking_failed`, which refuses the close of every sink that stays unrecorded. But a child
  that hands such a sink to `configure()` again — a bare re-hand, with the parent having held it
  only inside a third-party wrapper the tripped marking never reached — has `stamp` record it as
  the child's own, and the child's `shutdown()` then closes the parent's transport. Measured
  identically at `9b238733` and at SPEC-079's head; the fix is work of its own.~~ → **closed by
  SPEC-081.** A tripped child gives every sink-shaped object on its inherited heap that has no
  live entry a `_FOREIGN` one, and refuses the parent's sink re-handed bare, in a `MultiSink` or in
  a `FilteringSink`. Where that scan raises or meets a frozen heap, or the walk itself raises,
  `stamp` records as `_FOREIGN` every sink that it is handed with no live entry, unless the
  library built it (the bounded record's residuals 3 and 4, below).

- **A sink behind a `weakref.proxy` configured as the sink is not repaired in a forked child**
  (SPEC-079). FR-005 accepts a `weakref.proxy` as `sink=`, and the child records it, so it is
  never claimed; but its referent is reachable only by calling into the proxy, which the repair
  never does, so a lock the referent holds stays held by a thread that does not exist, and with
  a parent thread inside it at the fork the child's first emit blocks. A `super(Sub, inst)` is
  repaired: its `__self__` is read in C and the walk passes through it. Configure the sink
  itself, or build it in the worker process with `sink_factory=`.

- **A caller-wrapped, unbuilt factory sink builds in a child a sink nothing closes** (SPEC-079).
  If a caller wraps `get_config().sink` — the private `_FactorySink` — in a wrapper of its own
  and configures that, the config carries no factory, so a forked child inherits the parent's
  wrapper rather than adopting its own. Its first emit builds and stamps a sink of the child's,
  which the inherited, parent-owned wrapper chain never releases: a leaked handle per child.
  Configure `sink_factory=` itself rather than wrapping what it installs.

- ~~**The ownership record grows for the life of the process, and a forked child walks all of it**
  (SPEC-079). `_state._owned` holds a strong reference to every sink the process ever stamped
  (SPEC-042 FR-001), and a child's marking frontier seeds from every one of those references,
  bounded by `_MARKING_CEILING`. A long-lived process that reconfigures with buffering sinks and
  then forks therefore grows the walk until every child trips the ceiling, announces it, and
  refuses to close an inherited sink it has no record of — a leaked handle — with one exception
  that is a destructive close: a sink the child hands to `configure()` again itself, which the
  next item states. Measured in the suite at `44db79a6`: one xdist worker's record had grown to 92,940
  marking visits by the end of a run, which is how
  `test_a_child_of_a_process_that_built_no_worker_is_silent` failed; the suite's own reset now
  clears the record between tests. The remedy — the record seeds not descending into a
  superseded sink's caller data, or released sinks pruned from the record — changes SPEC-042's
  settled strong-reference record and is work of its own.~~ → **closed by SPEC-081.** An entry
  holds its sink strongly only while the library holds it, and weakly once it is closed or
  superseded, so a superseded sink is collected when the application drops it and its dead entry
  is pruned. A child's record seeds leave out a closed sink of a shipped class exactly, which is
  what the closed, superseded `MemorySink`s were. The suite's reset stays, as test isolation.

- **A forked child releases only a transport it acquired in *this* process, and what that
  cannot decide is listed here** (SPEC-042). The record is stamped when the library is handed a
  sink — `configure(sink=…)` and `_ensure_sink()`'s lazy default, over the whole reachable sink
  graph — and every close the library performs consults it. A child marks what its walk reaches
  that the parent never recorded, before any *other* fork handler runs, so "no record" is
  unclaimable for everything that walk reached. Eight things it does **not** settle:

  1. **A sink the parent held only in application state.** Build a connection sink at import in
     a gunicorn master, never hand it to the library, and let the child's `post_fork` call
     `configure(sink=that_object)`: the child is the *first* process to hand it over, so it
     acquires it legitimately and closes the parent's transport at exit. Measured. Undecidable
     inside the rule — FR-001 releases what it was handed, and FR-001 AC-3 requires a child's
     configured sink to be releasable — and nothing distinguishes the two without marking the
     whole heap. **This is the only route where the library was never told** — a 17-shape
     claiming matrix refuses everywhere else. It is not the only remaining destructive close:
     #2 below is the other, and there the library was told something *untrue*. Both end with the
     record answering `True` through its recorded branch; what differs is the input, and that is
     what picks the remedy — deployment discipline here, a subclass honouring its contract there.
     §9's advice covers both.
  2. **A sink that returns from `reacquire_after_fork()` without having re-acquired everything
     it holds.** Returning normally *is* the claim and the library cannot check it. The reachable
     case is inheritance: `class MySink(FileSink)` that also holds a socket inherits a hook which
     re-opens only the file, returns, and thereby claims the whole object — measured, the child
     then closes the parent's connection. `sinks/base.py` states the obligation; a subclass that
     cannot honour it should define the member to raise, which is refused and therefore safe.
     It must be the sink the library holds **directly**: inside a `MultiSink` the wrapper is
     refused first, so the over-claiming child is never reached and the transport survives
     (measured). Listed here rather than with the leaks below because it is the opposite
     polarity — an over-claim, not a refusal.
  3. **A sink the library was never handed at all** — a wrapper mutated after `configure()`
     walked it. Refused through that wrapper, so it leaks a handle rather than being closed on a
     guess. No shipped sink mutates itself after `__init__` (AST-scanned).
  4. **A re-acquired child under a refused wrapper.** Only the children implement the hook, so a
     child inheriting `MultiSink(FileSink, FileSink)` re-stamps the two files while the wrapper
     keeps the parent's mark and stays refused — leaving them reachable only through something
     nothing will release. A leak; nothing is lost, since a file sink holds no buffer and every
     write call hands its bytes to the operating system (SPEC-082; before it, since `emit`
     flushed per batch).
  5. **A third-party wrapper's own `close()`.** A user's wrapper closes its children directly and
     the library never sees the call, so the refusal cannot reach it. Same boundary SPEC-039
     FR-005 draws; the remedy is the one §9 gives.
  6. **The stamp walk's container bound.** It scans a container one level and does not recurse,
     which is what keeps `configure()` at ~2 ms against a measured 1,109 ms unbounded on a
     `MemorySink` holding 100k events. A sink two container hops below an owned holder is
     therefore unrecorded — refused, so leaked rather than closed. Its sibling trade: the walk
     tests sink-shaped before container-shaped, so an owned *non-sink* container subclass, and a
     container-subclass sink's own members, lose reach there. Neither is a destructive close, and
     the child's marking walk compensates.
  7. **`_state._marking_failed` catches an escaping fault and a failed heap scan, not a partial
     walk.** It is set when the walk itself raises, or when the heap scan that a tripped visit
     ceiling falls back to raises or meets a frozen heap (SPEC-081); a trip whose scan succeeds
     leaves it clear. Every read inside the walk is absorbed a level down in `_fork`, so a walk
     that quietly reached less than everything raises nothing and leaves the flag clear, and runs
     no heap scan; the sinks it missed are unrecorded rather than marked.
  8. **The record is bounded by what is alive, not by what was handed over.** An entry pins its
     sink only while the library holds it (SPEC-081), and a dead entry answers for nothing and is
     pruned, so the record follows the sinks still alive. What that leaves — a sink that cannot be
     weakly referenced, a sink the capture did not reach once its holder is gone, and the rest —
     is the bounded record's nine residuals, the next item.

  What a refused close costs, measured from the shipped `close()` bodies: `KafkaSink` and
  `GooglePubSubSink` do not deliver their buffer, `NATSSink` does not drain its loop, and
  `SQLiteSink` and `PostgresSink` do not **commit** — for those two the child's inserts are left
  uncommitted on a connection the parent also holds, which is nonetheless the safer outcome,
  since committing there writes into a transaction the parent may be mid-way through. A child's
  `SQLiteSink` no longer inserts anything to leave uncommitted: it refuses every `emit` (below,
  *On macOS a forked child dies of `SIGSEGV`…*). A
  flush-without-release hook **shipped in SPEC-036 FR-002**, which was handed this roster of five
  rather than the two its own FR named. Of the five, three implement it — `KafkaSink`,
  `GooglePubSubSink` and `NATSSink` — while `SQLiteSink` and `PostgresSink` do not, because both
  commit inside `emit`, so nothing is outstanding once one returns and the commit in their `close`
  is belt and braces rather than a buffer. That qualifies what this roster measured from the close
  bodies alone. *Corrected 2026-11-20 (SPEC-094):* both sinks now wait, each round, for the
  client's reports on that round's messages, so a refused `KafkaSink` close leaves undelivered only
  messages a round already counted as may-have-landed, and ~~`GooglePubSubSink.close()` only marks
  the sink closed, so refusing it costs nothing~~ `GooglePubSubSink.close()` marks the sink closed
  and waits, up to `overflow_timeout`, on the publishes its rounds left unconfirmed, so refusing it
  costs only sends a round already counted as may-have-landed (*corrected 2026-11-22*, Andrew's
  "Wait at close (Recommended)"). Of their flush-without-release hooks, `KafkaSink`'s
  serves pending reports with `flush(0)` and returns, and `GooglePubSubSink`'s has no verdict outstanding
  to wait for and only refuses when the sink is closed. Its own population sweep then found three more: `SentrySink`, `LoggingSink`, and
  the three wrapper sinks, which forwarded no flush at all.

- **The bounded ownership record leaves nine residuals** (SPEC-081). The record pins a sink
  only while the library holds it, captures the sinks beneath one before it goes weak, reads a
  dead entry as absent, is pinned first in a child, and falls back to the heap when a child's
  marking trips. What that does not settle:

  1. **A sink that cannot be weakly referenced keeps a strong entry.** The record grows by one
     entry per such sink handed over or captured, as every entry grew before SPEC-081. A
     `weakref.proxy` is one, whether configured or captured, but it pins only the proxy. No
     shipped sink is one. SPEC-101's two records do the same (SPEC-121): `_CloseRegistry._written`
     keeps each such sink the library armed, and `_after` each such caller's wrapper with its
     members, strongly until a fork clears them, so a process that keeps configuring fresh written
     sinks of such a type grows both without bound, and a displaced caller's wrapper of that type
     over a live member stays pinned in `_after`. No event is lost; the cost is memory. *Remedy:*
     give a sink class used with the library a `__weakref__` slot if it declares `__slots__`.
     Measurements: §12 *Resolved*, *`_CloseRegistry._written` and `_after` hold a sink strongly…*.
  2. **What the capture does not reach stays unrecorded once its holder is gone.** A holder the
     application keeps is a seed, so this applies only after the holder is collected: the rest of
     a capture that tripped `_MARKING_CEILING` or raised, which its line names; a sink more than
     one container level below a third-party holder; a sink reachable only through a bound
     method, a closure cell or a `functools.partial`; a sink placed beneath a superseded sink
     after that sink was demoted; and, beneath a holder whose class subclasses `Sink` or a shipped
     sink, anything past the package reach, since `_fork._is_owned` accepts such a holder and the
     capture enters it as it enters a package holder, never with the third-party reach. While the
     application keeps such a holder it is still a seed, since only an exact shipped class is left
     out of the seeds. If the application keeps such a sink and drops the holder, a child that
     hands the sink over again claims it, as it would a sink never handed over at all (item 1 of
     the list above).
  3. **The last resort leaves library-built graphs half-owned and fresh `sink=` sinks unclosed.**
     In a child whose heap scan failed or whose walk raised, a fresh `sink=` is never closed, with
     the costs the refused-close paragraph above lists. A factory that returns a wrapper has only
     the root recorded as the child's, so the wrapper's members are refused their close. Such a
     child also keeps every `sink=` that it is handed strongly, as a `_FOREIGN` entry, so its record
     grows by one entry per such sink for its life; that is the safe direction, since a strong
     entry is never answered for another object.
  4. **A frozen heap sends a tripped child to the last resort.** A gunicorn-style prefork server
     that calls `gc.freeze()` and whose children trip the marking gets the last resort in every
     such child, so a fresh `sink=` there is not closed. Use `sink_factory=`, which the last
     resort still closes. On CPython 3.12 "frozen" is read against a floor taken when the package
     is imported, because 3.12 keeps a few hundred immortal tuples in the permanent generation with
     no `gc.freeze()` (measured 375); a `gc.freeze()` made **before** the package is imported is
     then absorbed by the floor, so a tripped child of such a process scans a heap that hides the
     frozen objects, and a frozen sink it hands over again is unrecorded and claimable. On 3.13
     and later the floor is zero and every freeze is seen.
  5. **A C-extension sink type without GC support** is not in `gc.get_objects()`. It stays
     unrecorded in a scanning child, as in a normal child whose walk did not reach it.
  6. **A scanning child pays in refusals and in memory.** An inherited sink the parent never
     handed over is refused rather than closed. Garbage sinks not yet collected at the fork are
     pinned. Every page holding an inherited GC-tracked object is copied, because taking a
     reference writes its count — reasoned from how CPython stores reference counts, not
     measured.
  7. **A finalizer that runs under another library lock can still hang.** A collection that fires
     while the thread holds `_state._lock`, `_config_lock` or the close registry's lock can run a
     finalizer that forwards into a library wrapper's `close()`, and that can block on the lock
     the thread holds. This was already possible for a sink never handed over; SPEC-081 widens it
     to superseded ones. It is narrow: no shipped sink defines `__del__`, and a plain third-party
     sink's `close()` takes no library lock. The library's own reference drops inside those
     sections are not audited for the same effect. ~~A finalizer under `_owned_lock` itself can
     still deadlock two threads: one that forwards a close whose entry carries a stop-signal hand
     a worker build declined reaches `_hand_after_close`, which takes `_state._lock` with
     `_owned_lock` held, the reverse of the `_state._lock` then `_owned_lock` that `_swap_sink`'s
     first section takes through `releasable`. It needs that declined-hand mark on the very sink
     being finalized.~~ — struck by SPEC-098, which deleted the declined-hand mark and
     `_hand_after_close`, so no close's discharge takes `_state._lock` with `_owned_lock` held.
  8. **Another library's at-fork handlers run before the pin.** An
     `os.register_at_fork(after_in_child=…)` handler registered before log-foundry's runs first.
     If it drops the child's last reference to an inherited sink whose entry was weak, that sink
     is collected before the pin runs. A collection the child's own first allocations trigger can
     do the same to an inherited sink that was already unreachable cyclic garbage in the parent,
     before the pin reaches it. The repair is never wrapped in `gc.disable()` (the order-of-work
     decision), so this is stated, not closed.
  9. **A re-pin costs a stamp walk of the live graph, and a wrapper the caller closes directly
     re-pins once per child.** Only the outermost performed release on a thread re-pins, so a
     wrapper the library closes re-pins once. Measured with a configured `MemorySink` holding
     100k events: one re-pin about 5 ms, a 20-member `MultiSink` shutdown 5.5 ms (0.05 ms before
     SPEC-081), and the same wrapper closed by the caller about 99 ms.

- **A sink shared across a fork is shared, and both processes act on it** (SPEC-039 FR-005
  AC-1). Beyond the buffer discard the library neither clones nor re-opens the inherited sink,
  so one socket or one file is now written by two processes — see §9 for the caller's remedy.
  A SQLite handle is the exception: a child's `SQLiteSink` refuses every `emit` rather than
  write through it (below, *On macOS a forked child dies of `SIGSEGV`…*). Two consequences are
  worth naming because they are not obvious from that
  sentence. `RotatingFileSink` lets **both** processes rotate: a child can rename the file the
  parent is writing to, and each keeps its own `_size`, which is why the fork hook (it
  discarded a buffer until SPEC-082, and drops a pending tail now) leaves
  that counter alone rather than claiming a precision a shared file cannot support. And both
  processes hold an orphan-path close record for the same sink object, so ~~**each closes its own
  copy at exit** — deliberately left rather than fixed, since neither side can tell whether the
  other still needs it~~ — **fixed by SPEC-042**: the child refuses, because the record now says
  which process acquired the sink, and neither side has to guess.

  ~~**And a `configure(sink=…)` in the child closes the inherited sink immediately.** Measured
  with a socket sink whose `close()` writes a goodbye the server acts on: the child's
  `configure()` sent it and the parent's next write failed with `ECONNRESET`.~~ — **fixed by
  SPEC-042 FR-001/FR-002.** The record is stamped when the library is *handed* a sink and
  consulted at the one place it closes one, so a child refuses the object it inherited. Both
  swap paths, `shutdown()`, the exit close and the five wrapper sinks all go through it; a
  re-run of that same socket probe across eight route combinations produced no goodbye at all.

  Both halves of the mechanism are worth stating exactly, because this paragraph is what a later
  spec will be scoped from. **The trigger is not "the parent logged"** — it is that an emit has
  reached the inherited sink object in *this process's* record before the `configure()` runs,
  which the parent arms by logging before the fork (usual under preload) and **the child arms
  for itself** by logging before it reconfigures. Measured in all four combinations. **And both
  swap paths close it**, not just the worker's: `Worker.swap_sink` drains, installs, *fences with
  a second drain* and then closes — the fence being what makes the close safe within one process
  and, provably, does nothing across two — while `_lifecycle._swap_sink`'s no-worker branch hands
  the old sink to `_lifecycle.release(..., detached=True)` with neither drain. A process that only ever logged
  outside a span takes the second, so "there is no worker here" is not an escape.

  §9's remedy stayed "build a connection-holding sink in the worker process" rather than "rebuild
  it in the child" *because* the obvious phrasing of the advice performed the damage sooner and
  more completely than the hazard it avoided. **That is no longer true of a sink the library was
  handed here** — SPEC-042 has the child either refuse it or close a copy it re-acquired for
  itself — so the advice survives as the better
  deployment rather than as an "or else". It is still an "or else" for the two cases above: a
  sink the parent built and never configured (#1), and a subclass that inherits the
  re-acquisition hook while holding a transport the hook does not re-acquire (#2).
  Whether the library should **disown** an inherited sink in the child was **SPEC-042**, which
  settled it on the
  distinction this record could not draw: a child may release only a transport it acquired **in
  this process** — by being handed the sink here, or by re-acquiring it through FR-004's hook,
  which after the reopen is exactly what the file sinks did and what a connection sink did not
  (measured: the child's `FileSink` holds a different descriptor from the parent's, while a
  socket-holding sink holds the same one).
  It is not SPEC-040's: that one is a pure refactor whose Out of Scope forbids behaviour change
  and directs this kind of finding elsewhere, so it records the defect as evidence for its own
  motivation and nothing more. What stays true either way is the residual SPEC-042 accepts — a
  shared sink whose `close()` performs delivery loses whatever the child had buffered in it. Those
  sinks now have a flush that delivers without releasing (SPEC-036 FR-002), so a child can push its
  own buffer before it exits; what the residual costs is unchanged for a sink that has none.

- **`Worker._reinit_after_fork` installs `self._thread` only after `start()` succeeds**
  (SPEC-039 FR-002), so for an instant a live drain thread coexists with the inherited dead one
  in that attribute. ~~Safe only because the drain thread never reads it~~ — struck (SPEC-068
  FR-006): `Worker.claim_stop` and `Worker.stop` ask whether the caller is the drain thread by
  comparing against `self._thread`, and they run on it when a sink's `emit` calls `shutdown()`.
  Inside the window that comparison would read false, the call would join the dead thread and the
  closer could free the sink under an emit in flight. It is safe because the window is
  unreachable: the new thread reaches `sink.emit` only through the queue, which the repair has
  just replaced empty, and nothing can fill it before the assignment, since the fork handler runs
  on the child's only thread. Nothing enforces that. The alternative was measured and is worse:
  assigning first leaves a worker whose `start()` raised reading `draining` forever and handing the
  next `shutdown()` a `RuntimeError` from `join`, out of a public call documented to raise nothing.

- **`atexit` does not run when a serverless environment is reaped.** The graceful drain (§9) is
  registered via `atexit`, which covers a process that *exits*. A Lambda execution environment
  is frozen when the handler returns and killed later without running exit handlers, so there is
  no point at which that drain is guaranteed to run. `flush()` (SPEC-013) is the only guaranteed
  drain there, and is the first thing to check when tail events go missing in a serverless
  deployment. `shutdown()` is the wrong tool per-invocation: once it has stopped the worker a
  traced handler builds, it is terminal, so only the first invocation on a warm container would
  log. That mistake is no longer silent — `health().retired`
  with a non-zero `submitted_after_shutdown` is its signature (§9, SPEC-030).

- **A forked child closing a transport it never opened is fixed by ownership records, not by
  this refactor** (SPEC-040 FR-005 AC-3). It was handed here by SPEC-039, is this spec's shape
  exactly — ownership asked ad hoc, with no path able to ask "is this even mine?" — and is a
  **behaviour** change, which SPEC-040 forbids itself. **SPEC-042 shipped the fix**, and its
  release helper is now one of the functions that moved onto the owner's module. The two stayed
  independent, as intended: 042 did not wait on this refactor, and this refactor absorbed none
  of it.

- ~~**Six lifecycle races found by SPEC-040's execution frame over its own diff.**~~ —
  **five closed by SPEC-044**, each now pinned by a committed reproduction in
  `tests/test_lifecycle_races.py` rather than by the scratch harness that found it. Every one
  reproduced byte-identically on the pre-SPEC-040 tree, so the refactor caused none of them.
  The sixth is the `shutdown(timeout=…)` limit stated above and is not repeated here. What each
  race was, and the depth counter, close registry and latch that closed them, is in
  [SPEC-044](spec-delivery/SPEC-044-lifecycle-races.md) and `docs/decisions/pipeline/` →
  "A worker guard asks one of three questions". It is not in CLAUDE.md: the fence for that
  entry names none of the three.

- **On macOS a forked child dies of `SIGSEGV` if it finalizes an inherited, unclosed
  `sqlite3.Connection`** — and the library is neither the cause nor able to fix it. The chain is
  entirely below Python: `connection_close` reaches `sqlite3_log`, which reaches Apple's `os_log`,
  which is not fork-safe, and the child faults inside `_os_log_preferences_refresh`. macOS records
  that native stack for every occurrence in `~/Library/Logs/DiagnosticReports/python3.*.ips` (read
  the `EXC_BAD_ACCESS` ones — an `EXC_CRASH` entry is the abort *after* faulthandler re-raised),
  and a script that imports nothing from this package reproduces it on both 3.12 and 3.13: build a
  `sqlite3.Connection` into a reference cycle, `fork`, and `gc.collect()` in the child.
  **It is macOS-only in practice** — CI is `ubuntu-latest`, so this never gated a build; it cost
  three local sessions instead.

  **It needs a connection that was already garbage before the fork**, which is narrower than it
  first looks. A connection reachable only from a *non-surviving thread's* frame is safe: CPython
  does not clear those frames in the child, so the reference leaks rather than becoming
  collectable (measured 0/20, against 13/20 for the same connection made garbage on the main
  thread). A sink the library was handed is safe for a second, independent reason — a forked
  child pins every entry of `_state._owned` whose sink was alive at the fork before anything else
  runs (SPEC-081; until then the record held every sink strongly for the process's life) — so a
  live `SQLiteSink` is never finalized in a child while it *runs*. One that was already cyclic
  garbage in the parent can be collected before the pin reaches it (the bounded record's residual
  8, above). ~~That held at
  the child's exit too~~ — it did not: interpreter finalization clears module globals and runs the
  cyclic collector, which finalized the inherited connection there, and a child of a process that
  had configured a `SQLiteSink` and logged died of `SIGSEGV` on a plain `sys.exit`, with no call
  into the sink at all. **Closed** by a fork handler in `sinks/sqlite.py` that leaks one reference
  to every live sink's inherited connection the moment the child exists, so it is never
  unreachable and never finalized; a `__del__` cannot do it, since the collector runs every
  finalizer in an unreachable set before it looks for resurrection. The same fix makes the child
  refuse every `emit`, because the connection's *use* faulted in `os_log` as well (the last
  paragraph of this entry). A
  connection the application itself leaked before the fork is still the caller's, as above.

  What the library **does** supply is the moment. `_reinit_after_fork` is the first *substantial*
  allocating work in the child — `threading._after_fork` is registered earlier and allocates a
  little — so it is usually the pass that trips the collector, and the crash therefore presents
  inside this package under a rotating set of frames. **A crash whose frame rotates is not located
  at any of those frames**, which is the trap that cost the three sessions.

  `gc.disable()` around the repair was built and measured, and is **rejected**: it greened the
  reproducing suite command outright while a child that *keeps running* still died, because the
  harness's children `os._exit` before collecting anything — and it silently re-enabled the
  collector in a child whose parent had disabled it. Consumers that fork should close their
  connections first. The suite does two things rather than one: `tests/test_sinks_sqlite.py` no
  longer leaks, and **every fork site in the suite collects in the parent before forking**, which
  is the part that generalises — it leaves the child nothing to finalize whatever leaks later, and
  is neither sqlite-specific nor version-specific. That rule is derived rather than listed, by a
  lint over the test modules, because a hand-written roster of fork sites is one that goes stale
  silently. Detecting the leak instead was built and
  rejected: the `unclosed database` `ResourceWarning` postdates 3.12, so it covered one leg of a
  two-leg CI matrix, and under `-n 12` an unraisable raised in a worker's teardown never reaches
  the session exit code. The rates behind all of this are in the commit that closed it, measured
  against its parent, rather than restated here where nobody can re-run them.
  (No spec — a defect fix.)

  **A child's `SQLiteSink` refuses rather than reopens** (SPEC-121, from §12). It refuses every
  `emit` with `SinkDeliveryError` before taking any lock, and its `close()` returns having touched
  nothing; the worker retries that refusal as it does any failure of an emit-only sink before
  abandoning the batch, so a busy child's `flush()` is slow. Reopening the database in the child
  was built and measured: on macOS a fresh connection in a child faulted in `os_log` too, once the
  parent had used SQLite, because the hazard is the platform's `libsqlite3` logging after a fork
  rather than the connection. *Remedy:* on Linux, a child that wants a database of its own builds
  a sink of its own with `configure(sink_factory=...)`; on macOS, a child uses no SQLite, since no
  sink can remove that hazard. Measurements: §12 *Resolved*, *A forked child's `SQLiteSink`
  refuses rather than reopens*.

- **A transform output nested deeper than the C stack allows can crash the process.** Measured
  by the SPEC-058 implementation planner on macOS at `7042810`: `json.dumps` on a 20,000-deep
  nest killed the interpreter with `SIGBUS` on a thread with a 1 MiB stack under CPython 3.13.1,
  raised `RecursionError` at 2 MiB and 4 MiB, and raised `RecursionError` even at 256 KiB under
  3.12.12; Linux frame sizes are unmeasured. SPEC-058 FR-001's check adds that `json.dumps` in
  front of inner sinks that never serialized (`MemorySink`, `CallbackSink`, `LoggingSink`), but
  the same output already crashes every JSON sink's own `json.dumps`, and assembly bounds
  library-built events at `max_depth`, so only a transform can produce one. It is a limit of
  invariant 1's reach: a process-killing signal is not an exception any guard catches. (SPEC-058)

  > **Superseded in part by SPEC-069.** Every record-building sink's `json.dumps` now runs under
  > the encode guard (`sinks/_encode.py`), so where such a nest raises `RecursionError` the sink
  > drops that one event, counted, instead of losing the batch. The crash itself is unchanged: a
  > `SIGBUS` on a small thread stack is still beyond any guard. The decision lives in
  > `docs/decisions/sink-delivery/` (*An event a sink cannot encode costs only itself*).

- **A child forked inside a stop-signal setter keeps the event it was being offered.** A sink's
  `log_foundry_stop_signal` setter can start a process, for example a fork-context
  `multiprocessing.Process`, whose child leaves through `os._exit`. That child stays inside the
  setter call for its whole life. It is never handed its own signal for that sink, because handing
  it runs the setter inside itself: measured at `53b68203`, a setter holding its own lock hung such
  a child. The library records every event it is offering on the offering thread. A child shares
  the forking thread's record with all of its own threads, so none of them hands that sink again.
  That holds within the child only: a grandchild forked by another thread of the child does not
  carry the view (the third limit below). Leaving an inherited offer re-owes the child's signal
  debt, so another thread paying that debt early does not leave the sink on the parent's event. The child keeps the forking thread's events, re-initialised, and its `shutdown()` sets
  them, so a backoff on the event the sink holds is still cut short (SPEC-083). Three limits remain:
  - **A setter that forks before it stores the event** leaves the sink holding what it held before
    the call. The child's `shutdown()` does not set that event unless the fork repair replaced it,
    which it does for a sink that subclasses `Sink`. Closing this would need a per-sink record of
    earlier hands, which means a reference to every sink ever handed a signal, and that is what
    SPEC-081 bounded the ownership record to avoid.
  - **After the child's `shutdown()`, the sink keeps the event that shutdown set** for the rest of
    the child's life. Its later backoffs on that event do not wait, which is the tight-retry shape
    SPEC-033 FR-004 removed elsewhere, bounded by the sink's own retry count. A sink that subclasses
    `Sink` already behaved this way in such a child at `53b68203`. Handing it a fresh signal means
    running its setter inside the call that forked.
  - **A grandchild forked by another thread of a child that is still inside a lock-holding setter
    hangs on its first log.** `_clear_after_fork` replaces the shared record with the new forking
    thread's, so the child's view does not carry into that grandchild. It is not closed, because
    the control hangs too: with no fork inside a hand at all, one thread inside a locked setter and
    another thread forking also hangs the child. That is the generic hazard of forking while
    another thread holds a lock the caller's code owns, which no record can close.

  > **Superseded in part by SPEC-098.** The offer record stays, but the child now keeps every
  > event the library made, re-initialised in place before the walk, not only the forking thread's
  > offered ones, and the seed marks handed each sink the forking thread was being offered. The
  > signal debt, the inherited record (`_fork_offers`, `_fork_inherited`) and `_stale_signals` are
  > deleted, so the sentences above naming them describe the mechanism before SPEC-098. The three
  > limits were measured against that mechanism and have not been re-measured. A different parent thread
  > inside a sink's first setter when the process forks is recorded below (*A child forked while
  > another parent thread is inside a sink's first stop-signal setter…*).

  The decision lives in `docs/decisions/sink-lifecycle/` (*A child forked inside a stop-signal
  setter keeps its mark and the event it was offered, and its shutdown sets that event*).
  (SPEC-083)
- **A UDP datagram is fire-and-forget: a `sendto` that returned is all `SyslogSink` and
  `LogstashSink` can know.** With no listener, every datagram is lost and nothing is counted,
  which §12's finding-1 item, resolved by SPEC-093 for TCP only, calls inherent to UDP. (SPEC-092)
- **A caller's callable that keeps events and then raises has them resent.** `CallbackSink` (and a
  wrapper over it) cannot see what the callable kept; its raise tells the worker that nothing
  landed (invariant 7), and the worker resends the batch whole. (SPEC-092)
- **A TCP peer that acknowledges a round's frames and then resets, after the end-of-round check,
  leaves them reported delivered.** The peer's kernel acknowledged the frames and the peer then
  closed with them unread, so the end check read the acknowledgement and the round settled them
  `ACCEPTED`; under delay this includes a reset sent just before the check and still in flight. In
  SPEC-093's close corpus (`docs/audits/2026-11-14-probes/sinks/spec093_close_corpus.py`, on its
  prototype at `97a03f45`) the reset-after-the-end-check row's first round went uncounted in every
  run, on macOS and on Linux, on loopback and under 1 ms and 10 ms of delay. A round trip longer than
  `_RESET_WAIT` opens the same window, since the check returns before the answer. Its size is what
  the peer's kernel acknowledged and its reader had not taken, at most the peer's receive buffer:
  on an idle loopback connection at default sizes, 817 frames of 157 bytes on Linux and 1,220 to
  1,227 on macOS, and up to about 6 MB on Linux and 4 MB on macOS under receive autotuning. The next
  round's check reads the reset and replaces the connection, and does not count the previous round's
  frames: that run already settled them, and SPEC-088's ledger has every event leave through one term
  only, so a later count would put them in `delivered` and in `sink_lost` both. Decision:
  `docs/decisions/sink-delivery/` (*A TCP socket round counts what it wrote to a connection its peer
  closed, and waits for the peer's acknowledgement unless told not to*). (SPEC-093)
- **Every TCP round waits for the peer to acknowledge its last frame, up to 0.25 s.** A peer that
  closed before the frames reached it answers with a reset and never an acknowledgement, so the end
  check waits for one or the other. A Logstash or syslog collector never writes back, so it
  acknowledges on its delayed-acknowledgement timer, which Linux starts at 40 ms and lets grow to
  200 ms. The close corpus's clean round took a median of 0.5 ms on macOS and 0.6 ms on Linux
  loopback, 7.9 ms with 1 ms of delay each way and 44.2 ms with 10 ms, the rest over the round trip
  being that timer (on SPEC-093's prototype at `97a03f45`). A peer that neither acknowledges nor
  resets, such as one whose host vanished, costs every round the whole 0.25 s. Where `_unacked`
  cannot read the send queue, Windows among them, the check does not wait, and a reset still in
  flight at the check goes uncounted; `ack_wait=False` makes every platform behave so, and the
  corpus measured what that gives up: the FIN-after-the-pre-check rows, the reset-before-the-end-check
  row and the reset-after-the-end-check row's second round silent under 10 ms of delay, and the
  FIN-after-the-pre-check and reset-before-the-end-check rows silent in some runs on macOS loopback,
  and the mid-round rows silent in some runs on a loaded Linux runner, which the wait gives up
  there too, since a reset of frames the peer's kernel acknowledged can land after the end check.
  The 0.25 s bound was decided in session, not by Andrew:
  it covers a 50 ms round trip under Linux's longest delayed acknowledgement, and a longer one would
  close more of the window above at that much more cost a round against a silent peer. (SPEC-093)
- **A FIN alone is not read as a loss, because it is also a legal half-close.** A peer that shuts
  down its write side and goes on reading receives every frame, so a check that counted a FIN would
  report delivered frames as may-have-landed: under such a check `halfclose.py` read `failed=60` for
  60 frames that all arrived (SPEC-093's authoring measurement; the script is not in the tree, so
  it cannot be re-run here, and the `half-close-3-rounds` row of `tests/test_socket_close_corpus.py`
  holds the behaviour in CI). The close corpus's half-close and FIN-after-reading rows, in which
  every frame arrived after a FIN, read silent under the specified rule in every run. A false count
  is the safe direction for a may-have-landed line, but a half-closing collector would draw one on
  every batch. A reset, read through `SO_ERROR` or a peek that raises, is what shows the peer
  discarded data; a held connection that reads as a FIN is replaced before the next round instead.
  (SPEC-093)
- **A confirmed `RabbitMQSink` publish costs a broker round trip.** A blocking channel cannot
  pipeline confirms, so `confirm=True` waits for each message's confirm before the next. With a
  fake channel that sleeps one round trip per confirmed publish,
  `docs/audits/2026-11-14-probes/sinks/spec093_rabbitmq_confirm_cost.py` measured one `emit` of 1,000
  events at 0.25 s with a 0.2 ms round trip, 1.12 s with 1 ms and 5.42 s with 5 ms, against 2 to
  14 ms unconfirmed, about 4,000, 900 and 180 events a second. At 5 ms one 1,000-event batch outlasts
  `log_foundry.flush()`'s 5 s default. That is why confirms are opt-in, Andrew's "Off, opt in" of
  2026-11-15. (SPEC-093)
- **A confirm wait is bounded only by the connection.** pika's confirm wait has no timeout of its
  own: it ends with the confirm, or when the connection closes, on its heartbeat, on
  `blocked_connection_timeout` (30 s by default for an owned connection) or on a socket error. A
  connection lost there makes the publish `UNKNOWN`. It is an instance of invariant 3's sink blocked
  inside a network call. (SPEC-093)
- **A client-buffered sink's batch costs a broker round trip.** `KafkaSink` and `GooglePubSubSink`
  wait for their round's reports before the verdict. With a fake client that acknowledges each
  message a set time after the hand-off, `docs/audits/2026-11-14-probes/sinks/spec094_report_wait_cost.py`
  measured the median `emit` on SPEC-094's prototype: at a 5 ms acknowledgement, 5.17 ms for 10
  events and 8.05 ms for 1,000 to Kafka, and 6.30 ms and 8.02 ms to Pub/Sub, against about 0.02 ms
  and 1.2 to 1.4 ms without the wait at `97a03f45`. Against the Kafka 3.9.1 image the integration
  suite pins, with confluent-kafka's bundled librdkafka 2.16.0, a `deliver` of ten messages took
  0.4 to 4.5 ms whatever `linger.ms` was, at 5, 100, 1,000 and 3,000 ms, because each pass of the
  wait holds librdkafka's flushing mark, under which queued messages go at once. Under a backlog
  SPEC-090's batching raises the batch size toward its cap of 1,000, where the round trip costs
  least per event. (SPEC-094)
- **With one Kafka partition stuck, each later `KafkaSink` round pays one 50 ms slice.** The round
  asks in slices of `flush(0.05)`, which returns early only once the producer's queue is empty, so
  with one message stuck every later round's last pass runs its full slice. `spec094_stuck_partition.py`,
  one message never reported and `flush_timeout=0.5`, at `a44aa37c`: the first `emit` 0.51 s and the
  next three 0.06, 0.05 and 0.06 s, the stuck message counted once; with the round making one
  blocking `flush(flush_timeout)` instead, every `emit` took 0.50 to 0.51 s (`docs/audits/2026-11-14-probes/sinks/spec093_094_build_results.txt`). Only the stuck partition's
  own messages wait the timeout. (SPEC-094)
- **Against a broker that never answers, a `KafkaSink` or `GooglePubSubSink` batch holds the drain
  thread for the sink's timeout, and an orphan log holds the caller's thread for it.** Each round
  waits up to `flush_timeout` (10 s by default) or `overflow_timeout` (30 s by default) for its
  reports and then counts its messages `UNKNOWN`. On SPEC-094's prototype, with a 0.5 s timeout and
  a client that never reports, one `emit` took 500.3 ms for `KafkaSink` and 502.9 ms for
  `GooglePubSubSink`, against 0.02 ms before, and an `info()` outside any span held the caller's
  thread for 0.50 s, invariant 4's recorded exception. A shutdown's stop signal cuts the wait after
  its first 50 ms slice. (SPEC-094)
- **A `KafkaSink` with `delivery.report.only.error` and a stuck partition reads its unreported
  successes as `UNKNOWN`.** Such a producer sends no report for a success, so a round reads an
  unreported message as `ACCEPTED` only once the producer's queue reads empty. With another message
  stuck the queue never reads empty, so the round waits its timeout and counts its unreported
  messages as may-have-landed, although they landed. (SPEC-094)
- **On the exit drain a round waits one slice for its reports.** The stop signal is set for the whole
  exit drain, so each `KafkaSink` or `GooglePubSubSink` round takes every report that arrives in its
  first 50 ms and reads the rest `UNKNOWN`; against a slower broker the exit batches are counted as
  may-have-landed, and `close()`'s own bounded flush still gives Kafka's a chance to land, as
  `GooglePubSubSink.close()`'s wait of up to `overflow_timeout` on them, not cut short by the stop,
  gives Pub/Sub's (*corrected 2026-11-22*, Andrew's "Wait at close (Recommended)"). The stop
  is set before `shutdown()` joins the drain thread, so a round already waiting ends within one
  slice; a join that expires while a round waits, which needs a round started before the stop and a
  join budget under one slice, leaves the sink open with the worker's `shutdown timed out … the sink
  is left open because the worker thread is still using it` line, as for any sink still in use.
  Since SPEC-098 the signal is the sink's own and stays set after the `shutdown()` until a
  `configure()` installs the sink again, so a round delivered in that window waits one slice as
  well (*added 2026-11-22*, on the rebase onto SPEC-098). (SPEC-094)
- **A child forked during a sink change can send its spans and its orphan logs to different sinks.**
  `_clear_after_fork` clears the swap token and re-arms the worker's sink, and nothing reconciles
  the worker's sink with the configuration. So a child forked while another thread's `configure()`
  is inside the swap's first drain, up to 5 s, sends its spans to the sink it inherited and its
  orphan logs to the newly configured one, for as long as it lives. Nothing is lost: the events
  reach a sink the configuration no longer names. *Remedy:* do not fork while another thread's
  `configure()` is changing the sink; a child forked once `configure()` has returned sees one sink.
  The model cell that shows it is held at its exact verdict as the departure `fork-mid-swap`
  (`tests/model_pins.py`, SPEC-121). Measurements: §12 *Resolved*, *A child forked while a sink
  change is in flight…*.
- **The gating model items hold invariant 3's 1.0 s bound strictly, so a loaded CI runner can fail
  them.** The gating items of `tests/test_invariants_model.py` and the cells of
  `tests/test_model_cells.py` hold every call given no timeout to its budget plus `EPSILON`, 1.0 s,
  of its own time, whatever the runner's load, so a call starved of a CPU on a busy runner can read
  as a stall and fail the `test (py3.12)` or `test (py3.13)` leg. By Andrew's choice (SPEC-109) the
  bound is neither skipped nor widened under load, so that a real stall stays visible. No caller
  of the library is affected: the bound is the test's, not a promise a caller's call breaks. A
  maintainer re-runs a job that fails it, and a failure that repeats on a re-run is a finding. The
  nightly soak's own exposure is still open in §12. Measurements: §12 *Resolved*, *Two timing tests
  fail…*.
- **An exception raised into library code from a signal handler, a finalizer or an audit hook can
  leave a library lock held or a close never made.** Such an exception lands between two
  bytecodes of whatever the interrupted thread was running, and when that is a library section,
  no order of Python statements inside it makes it safe: CPython can raise on a `with` line before
  `__exit__` is called, and some instructions inside a `with` body are covered by no
  exception-table range. Six cases are recorded, each found by SPEC-097's interrupt corpus or
  build, or by a later review:

  1. **A lock left owned.** An exception raised as a `with` statement's exit runs (CPython
     gh-74174), or on an instruction no exception-table range covers, such as an inlined
     comprehension's filter jump on 3.13, leaves a library lock owned: every other thread that
     takes it waits for good, and every lifecycle call on that thread reads itself in a section.
     The same class, at the statement level: an interrupt on `_change_sink`'s release of
     `config._sink_lock` leaves it held, so every later `configure(sink=...)` waits out its swap
     budget and runs unserialized; one on the clear of `_sink_holder` leaves every later change on
     that thread read as re-entrant, so the sink it displaces is left open for the exit rather
     than closed by `shutdown()`.
  2. **A factory's claim read.** A handler that interrupts `_FactorySink`'s claim read inside
     `yielding()` and calls `shutdown()` waits for good on `_build_lock`, which its own thread
     holds.
  3. **The console echo's count.** A handler or finalizer that interrupts a thread inside
     `ConsoleWriter._lock`'s one increment and makes a level call whose echo also fails waits for
     good on that lock.
  4. **An `Event`'s own lock.** A handler landing in the few bytecodes of an `Event`'s `wait()`,
     `set()` or `clear()` that makes a lifecycle call setting that same `Event`, such as a
     `shutdown()` from inside a sink's backoff wait, waits for good on the `Event`'s internal lock.
  5. **A displaced sink's close.** An interrupt between `_swap_sink`'s `took` of a displaced sink
     and the `release` that starts its closer takes the sink off the owed record with no closer,
     so the exit never closes it, though it was given events.
  6. **A taken entry in flight.** A `KeyboardInterrupt` in `release()`'s preamble, which runs calls
     and can wait on a contended lock before the `try` that discharges the entry, leaves that entry
     in flight for good: the member is neither owed nor closed, and a later exit waits out its
     grace on it. `_close_owed`'s hand-off has the same shape.

  Where the exception ends the process, as an unhandled Ctrl-C does, nothing is lost that the exit
  would not lose. *Remedy:* a program that catches such an exception and carries on installs a
  handler that records the signal and returns, and acts on it outside the library's calls; the
  library's own held calls cover a `shutdown()` made from a handler, but not these windows.
  `tests/test_change_interrupts.py` excuses cases 1 and 5 by reasons it derives from the code, and
  `tests/test_lock_oracle.py` records cases 2 to 4 as the reasons its locks are outside the
  ownership oracle. Measurements: §12 *Resolved*, under each case's item.
- **A span whose close is interrupted by a `BaseException` stays current in the caller's context.** `_end` pops the span and its baggage scope after a guard that catches `Exception`
  only, so a `BaseException` raised in `_close_span`, a `KeyboardInterrupt` for one, skips both.
  A caller that catches it and carries on in the same context finds the span still current: a
  later traced call records it as its parent, and a later level call takes the orphan path on the
  span's own trace and span ids, since SPEC-088 marks the span closed and abandoned and counts its
  buffer as lost. A new asyncio task does not escape it, since `create_task` copies the current
  context, span included. *Remedy:* before a traced call whose interruption the caller means to
  catch, capture `contextvars.copy_context()`; after catching the exception, run later work in a
  copy of that context, with `ctx.run(...)` or `asyncio.create_task(..., context=ctx)`. Measured
  at `1c391e0e` on Python 3.13.1: a traced call there starts a fresh trace and keeps the baggage set
  before the call. A new thread or `contextvars.Context().run` escapes the span too, but drops that
  baggage. Where the exception ends the process, nothing depends on it. Measurements: §12
  *Resolved*, *A `BaseException` raised while a span closes…*.
- **A forked child's `NATSSink` refuses every call; a child that needs NATS builds its own sink with `sink_factory=`.** The sink runs its loop on a thread the child does not inherit and acquired no
  connection of its own, so in a child `emit` and `flush` raise `SinkDeliveryError`, counted and
  announced, and `close()` returns without touching the inherited client, loop or thread.
  `reacquire_after_fork` is not implemented: a hook that connects during the fork handler blocks
  for up to the driver's whole reconnect budget on the child's first instruction. *Remedy:* a
  child that needs NATS builds its own sink with `configure(sink_factory=...)`, which builds it on
  the child's first call. Measurements: §12 *Resolved*, *A forked child's `NATSSink` refuses rather
  than reconnects*.
- **A child forked while another parent thread is inside a sink's first stop-signal setter can run that setter in its fork repair.** The fork seed marks handed only the offers on the forking thread's own record. A sink
  another parent thread was offering for the first time at the fork is unhanded in the child, so
  the resume's `offer_once` runs its setter inside the fork repair, which is sink code there; a
  setter whose lock that parent thread held hangs the child, with no bound. A second window opens
  the same way: a fork between a `configure()`'s `reinstall_signals`, which clears and unhands the
  sink it installs again, and the offer that `configure()` then makes. *Remedy:* do not fork while
  another thread may be making a newly installed sink's first delivery, or its first delivery
  after a `configure()` that installs it again. Measurements: §12 *Resolved*, *A child forked while
  a different parent thread is inside a sink's first setter call…*.
- **A fork from inside a sink's `close()` during a `shutdown()` that found no worker leaves the child unable to stop.** `_clear_after_fork` zeroes the count of `shutdown()` calls running on the premise that
  none survived the fork, and the forking thread's own `shutdown()` then decrements it in the
  child, so the child's count stands at −1. A later `shutdown()` there returns with the state
  `RUNNING`, the worker and its drain thread alive, nothing closed and the child's span still
  undelivered. *Remedy:* do not fork from inside a sink's `close()`. Measurements: §12 *Resolved*,
  *A fork from inside a sink's `close()` during a no-worker `shutdown()`…*.
- **A child forked while another parent thread is writing to `sys.stderr` hangs on its first diagnostic.** The library announces a loss by writing to `sys.stderr`, and a buffered stream's lock
  that another thread of the parent held at the fork stays held in the child, so the child's first
  diagnostic hangs, with no bound. The lock is the interpreter's stream's, not the library's: a
  child that writes one line itself hangs the same way. It is the generic hazard of forking while
  another thread holds a lock (the stop-signal setter entry above), reached through the library's
  own diagnostic. *Remedy:* fork from a parent no other thread of which writes to `sys.stderr`, or
  use the `spawn` start method. Measurements: §12 *Resolved*, *A child forked while another thread
  of the parent is writing to `sys.stderr`…*.
- **A `flush()` made while its thread holds the event ledger's registration lock waits on a drain that waits on that lock, when the sink logs through the library.** A thread's first credit registers its ledger cell under the registration lock, and
  the drain thread's first credit comes from inside `sink.emit` when the sink logs through the
  library. A `flush()` made while the calling thread holds that lock, as a garbage-collector
  callback or a `__del__` run by the section's own allocations does, waits on the drain to answer
  its marker while the drain waits on the lock: `flush(2)` returns timed out at its bound, and
  `flush(None)` never returns, which leaves the drain wedged and every later `shutdown()` expired.
  *Remedy:* never call `flush()` from `__del__` or a garbage-collector callback; where one must,
  give it a timeout, so the lock is released when it returns. Measurements: §12 *Resolved*, *A
  `flush()` made inside the event ledger's registration lock…*.
- **The exit drain predicts an attempt from the longest it has seen, so a longer one can outrun the `shutdown()` deadline and leave the sink open.** The exit drain sizes each batch from the rate it last measured and starts a retry, or
  a later exit batch, only when the longest attempt it has seen, plus `_JOIN_MARGIN`, ends inside
  the deadline. SPEC-105 holds a later exit batch to what that rate fits in the time left, so a
  batch the exit has grown no longer outruns it, but an attempt the prediction never saw still
  can: a sink that slows during the exit, a retry after a call that failed at once, a first exit
  batch longer than the budget, and a sink slow from its very first exit call. The join then
  expires, `shutdown()` returns at its timeout with `stopped_reason` `"ShutdownTimeout"`, and the
  sink is left open, as invariant 5's expired-`shutdown()` exception says; every event is still
  counted and announced. *Remedy:* nothing a caller does guarantees the close inside the deadline;
  a caller who needs it there gives `shutdown()` room for the sink's slowest attempt. A further
  shape, a destination's first good round after instant refusals near the deadline, is still open
  in §12. Measurements: §12 *Resolved*, *The exit drain sizes a batch…*.
- **A sink a `sink_factory` returns while the library is still closing it has that close's stop signal cleared, so the close waits out its backoff.** Since SPEC-112 `configure(sink=…)` refuses a sink whose close is finished or under
  way, directly or beneath a caller's wrapper, so the route that once cleared a closing sink's
  signal is closed. A `sink_factory` that returns such a sink is accepted, and
  `reinstall_built_signals` clears that sink's event at the build, so the close still running on
  a closer thread after an expired `shutdown()` waits out its whole backoff (3.0 s, measured).
  Nothing is lost. *Remedy:* have a `sink_factory` build a new sink rather than return one the
  library is closing. Its one remaining route is the §12 item on a `sink_factory` that returns a
  sink the library is closing; if that item's closer refuses such a hand-back, this entry is struck
  as unreachable. Measurements: §12 *Resolved*, *A reinstall's clear can cut the interruption…*.
- **A `shutdown()` made on a library thread during a sink change can run with no time to drain or close.** A `shutdown()` made on a `log-foundry-` thread during a `configure()`, from a sink's
  or a factory's code, defers to the change running first, which need not be the change that
  thread's work belongs to, and its timeout is cut at the end of that change's swap budget. When
  that change was blocked until past its budget, the stop runs with timeout 0: it returns at once
  and does what a `shutdown(timeout=0)` does, its drain and closes given no wait. *Remedy:* call
  `shutdown()` from the application's own thread, not from a sink's or a factory's code during a
  `configure()`. Measurements: §12 *Resolved*, *A stop on a library thread deferred to a blocked
  first taker…*.
- **A sink configured and written from an `atexit` handler that runs after the library's exit drain is not closed at exit.** An `atexit` handler registered before the library's own runs after it, so a sink it
  configures and logs to after the library's exit drain receives its events and is not closed at
  exit: the drain that closes sinks has already run. A `shutdown()` the handler makes closes it.
  *Remedy:* close a sink you configure in such a handler yourself, or call `shutdown()` there, as the README's paragraph under *`configure(...)`* says (Andrew's
  ruling Q15 of 2026-11-30 keeps it). Measurements: §12 *Resolved*, *A sink configured and logged
  to from an `atexit` handler…*.
- **A `NATSSink` cannot see a driver reader that died while the client reads CONNECTED.** The driver still cancels PONG futures of its own (`drain()`, `Subscription._drain`,
  and after a reconnect), and a reader task that ends while `is_connected` stays true makes
  `flush()` return without a round trip, so a `flush()` over a destination that has stopped
  answering can read truthy and a batch reads delivered: what the destination never received is
  neither counted nor announced. The sink's answer rule cannot see that from the public API, and
  nothing it may call can. A `client.close()` cancelled at the close deadline leaves the same shape
  from the other side: the driver's transport may still be open, so the socket can outlive
  `close()` until the process exits. *Remedy:* nothing a caller does avoids it until nats-py
  exposes its reader's liveness, or a last-heard-from time, as public API. Measurements: §12
  *Resolved*, *A driver reader that dies while the status stays CONNECTED…*.
- **A `NATSSink` whose driver has spent its reconnect budget refuses every call until the process restarts.** Once `max_reconnect_attempts` is spent the driver closes the client, and the sink
  refuses every call, counted and announced, never silent. A sink that rebuilt its client after the
  budget would be a reconnect loop of its own during an outage, which no spec has taken.
  *Remedy:* size `max_reconnect_attempts` to the longest outage the process must ride out.
  Measurements: §12 *Resolved*, *A `NATSSink` whose driver has spent its reconnect budget is
  closed for good*.

---

## 14. Alignment with observability concepts

| Concept (design brief) | How log-foundry addresses it |
|------------------------|----------------------------|
| Structured vs unstructured | JSON with named fields, always (§6). |
| Correlation ID journey | Two-tier IDs + parent/child hierarchy across nested calls (§3), continued across processes via W3C `traceparent` + `baggage` (SPEC-014). |
| Head vs tail sampling | Neither is built. Span-outcome sampling has a natural call site; true tail sampling needs a trace-scoped buffer we don't have (§10). |
| Cardinality explosion | High-cardinality fields allowed in logs; never auto-promoted to metric labels (§6). |
| One event, three views | Logs first; `trace_id`/`span_id` make traces derivable, and OTLP traces from `span.end` are a planned arc item, not built (§13; superseded 2026-10-05 — `docs/decisions/public-api/`). |
| Symptom vs cause alerting | We stamp `duration_ms` / `status` / `error.type` — the fields alerts key off (§6). |
