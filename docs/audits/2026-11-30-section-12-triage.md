# Section 12 triage — 2026-11-30

> **What this is.** On 2026-11-30 every open item in `docs/architecture.md` §12 was sorted into
> work that needs building and work that only needs recording, against `main` at `dfda73c4`.
> Andrew ruled on the sixteen questions that waited on a product or design call: twelve items, three
more whose own text reserves the call for him, and one collision between two of the rulings. This page is the
> record of those rulings and of each item's disposition. It does not close anything: an item
> leaves §12 only when a spec resolves it or a change moves it to §13 (§12's own rule), and each
> spec named below carries its items' rulings into the decision register when it completes.

**How the items are named.** §12's open items carry no numbers, so the `#` column below is the
item's position under `### Open` at `dfda73c4` and is a label for this page only. Find an item by
its headline; positions shift as items leave.

**How it was done.** A read-only agent read all 82 items in full and proposed a disposition for
each, leaning towards recording anything exotic (interrupt, signal or audit-hook timing,
interpreter-level hazards, anything needing a driver API that does not exist) and anything in test
hygiene with no observed CI failure, and towards building only where a caller in ordinary or
plausible use loses events, gets a wrong count or line, hangs, or is told something false. The
orchestrating session spot-checked the claims a recording rests on (that §13 already holds the
`shutdown()` close-bound entry and the bounded ownership record's residuals, that the predicate
roster's decision and the "Lost, flush falsy" answer exist, and that a `KNOWN` soak row must name
an open §12 item, which `tests/test_model_soak_workflow.py::test_every_known_shape_names_an_open_item`
checks for every row and `tests/test_soak_known.py` for the overrun row). Andrew answered twelve
questions; a fresh-context review of the first draft then found three items whose text reserves
the call for him (#58, #59, #80) and a collision between two rulings, and he answered those four
too. All sixteen are in §2.

## 1. Dispositions

- **BUILD** — a defect to fix; the spec it belongs to is named in §3.
- **RECORD** — write it down and do not build it: a §13 Known Constraint (a limit callers live
  with, stating what a caller must do), a decision file (a deliberate default or trade), or a close
  as already ruled. "Already at …" means only the §12 item needs moving.
- **FOLD** — a sub-case of another item, which carries it.
- **DEFER** — left open for a spec already planned elsewhere, which it names.

A RECORD to §13 for an item that breaks an invariant's observable also owes a recorded exception
in `docs/invariants.md`, or that page goes on promising what §13 says the design will not do; §4
lists them.
- **SPEC-111** — owned by SPEC-111, in flight when this was written.

| # | Item (short) | Disposition | Where it goes |
|---|---|---|---|
| 1 | One value `ClickHouseSink`'s typed columns refuse costs its chunk | BUILD | Spec G; its fence says "after 1.3.1" |
| 2 | A released sink handed back loses every later event | BUILD (ruled, Q1) | Spec A |
| 3 | Whether the predicate roster earns its weight | RECORD | Close as kept; already at the pipeline decision on worker guards |
| 4 | `worker.py` and `_lifecycle.py` are unsplit | RECORD | Decision file: split when a spec needs it |
| 5 | A forked child's `NATSSink` refuses rather than reconnects | RECORD | §13: build a child's NATS sink with `sink_factory=` |
| 6 | A forked child's `SQLiteSink` refuses rather than reopens | RECORD | §13, extending the macOS entry: `sink_factory=` on Linux, no SQLite in a macOS child |
| 7 | A dead driver reader is invisible while the status reads CONNECTED | RECORD | §13: needs a nats-py liveness API that does not exist |
| 8 | A `NATSSink` past its reconnect budget is closed for good | RECORD | §13: size `max_reconnect_attempts` to the longest outage |
| 9 | A timed-out JetStream publish is not retried | BUILD (ruled, Q9) | Spec H |
| 10 | A failing rotation is retried once per event | RECORD | Decision file (sink-delivery): I/O traded for rotation, nothing lost |
| 11 | `MongoDBSink`'s 30 s socket bound | RECORD | Decision file: infinite driver waits bounded, finite ones exposed |
| 12 | `RabbitMQSink`'s 30 s blocked-connection bound | RECORD | The same decision file; read from pika, not run |
| 13 | `ClickHouseSink` keeps the driver's 300 s timeout | RECORD | The same decision file |
| 14 | `ElasticsearchSink` reads `items` with no `errors` as success | DEFER | The Astra `_bulk` profile spec (`docs/specs/ARCS.md`), which the sink-delivery decision on replies that name no event fences it for; not a sub-case of #58, since a real endpoint may omit only `errors` |
| 15 | `NATSSink`'s float timeouts are forwarded unchecked | BUILD | Spec F |
| 16 | A float timeout too large for a socket fails every `emit` | BUILD | Spec F |
| 17 | The after-shutdown line announces a loss the final drain can deliver | BUILD | Spec D |
| 18 | A `flush()` inside the ledger lock deadlocks a self-logging sink | RECORD | §13: never flush from `__del__` or a gc callback without a timeout |
| 19 | A shutdown sentinel can strand behind the final drain | BUILD | Spec D |
| 20 | A `shutdown()` inside an orphan-path sink's `emit` closes it mid-emit | BUILD | Spec B, which shares the mechanism ruled in Q4 |
| 21 | A sink first written by an orphan log inside a close is not closed by it | BUILD | Spec B, by its own closer (the shutdown's final pass takes what was armed during its own closes), not the inside-emit mark |
| 22 | An orphan log that passed its owed check writes after the close | BUILD (ruled, Q4) | Spec B |
| 23 | `KinesisSink`'s limits predate 10 MiB records | BUILD | Spec G |
| 24 | A `BaseException` at span close leaves the span current | RECORD | §13: start a fresh context after catching such an interrupt |
| 25 | A JetStream backlog batch outlasting the rounds loses its tail | BUILD | Spec H |
| 26 | The exit drain's prediction can outrun the deadline | RECORD | §13; SPEC-105 already qualified the README and docstrings |
| 27 | An owned core `NATSSink` refuses later callers through the PING latch | BUILD | Spec H; measure first |
| 28 | A `NATSSink` under `MultiSink` gets no resend of the tail | BUILD | Spec H |
| 29 | A publish into the last-milliseconds sliver is abandoned too | BUILD | Spec H: Q9's header removes the duplicate, and the item's own closer (a floor before `_publish_all`) removes the false loss and the re-armed latch |
| 30 | An instant refusal at the stop loses the whole exit backlog | BUILD (ruled, Q5) | Spec E |
| 31 | Five sink modules' stop-signal docstrings | SPEC-111 | |
| 32 | A reinstall's clear can cut an expired stop's close | RECORD | §13 |
| 33 | A child forked during another thread's first setter runs it | RECORD | §13: do not fork while another thread may be making its first delivery to a newly installed sink; build a child's sink with `sink_factory=` |
| 34 | A factory sink configured again after `shutdown()` keeps the set event | BUILD | Spec D |
| 35 | Two `_swap_sink` comprehensions read the live owed record | RECORD | Decision file (sink-lifecycle): snapshot if a call ever enters there |
| 36 | The command path's deletion half | RECORD | Decision file (sink-lifecycle): when a spec needs it |
| 37 | A withheld sink change's residual and cede cost close twice | BUILD (ruled, Q12) | Spec C |
| 38 | A member under a non-forwarding wrapper, armed after the read, is never closed | BUILD if Spec C's design reaches it, otherwise RECORD | Spec C; else §13: your wrapper should forward `close()` |
| 39 | `shutdown()`'s not-decided line | SPEC-111 | |
| 40 | A handler interrupting `_FactorySink`'s claim read deadlocks | RECORD | §13 (interrupt) |
| 41 | `ConsoleWriter._lock` deadlocks a handler that echoes | RECORD | §13 (interrupt) |
| 42 | A handler inside an `Event`'s own lock waits on itself | RECORD | §13 (interrupt) |
| 43 | An interrupt between `_swap_sink`'s take and release loses a close | RECORD | §13 (interrupt) |
| 44 | An interrupt on `_sink_lock`'s release or the holder clear | FOLD | Into #45 |
| 45 | An interrupt can skip a `with` statement's `__exit__` | RECORD | §13: a handler raising into library code can leave a library lock held (gh-74174) |
| 46 | An audit hook refusing `sys._getframe` makes `configure()` raise | BUILD | Spec A, by the item's cheap closer (a refused frame read is read as no frame), which keeps `configure()`'s `Raises:` true |
| 47 | A deferred stop on a library thread runs with timeout 0 | RECORD | §13: do not call `shutdown()` from a sink or factory during `configure()` |
| 48 | A child forked mid-swap misroutes spans and orphan logs | RECORD | §13: do not fork during `configure()`, or use `sink_factory=` |
| 49 | A fork inside `close()` in a no-worker `shutdown()` leaves the count at −1 | RECORD | §13 |
| 50 | A child forked while a thread writes stderr hangs | RECORD | §13: fork from a quiet parent or use the spawn start method |
| 51 | An event that may have landed is counted lost | RECORD | Already ruled ("Lost, flush falsy") in the sink-delivery decision on resends |
| 52 | Whether a full client queue is retried | BUILD (ruled, Q6) | Spec G |
| 53 | An injected autocommit connection breaks all-or-nothing writes | BUILD (ruled, Q7) | Spec G; the Postgres half is partly stale (see §4) |
| 54 | The one generative test cannot find the lifecycle defects | RECORD | Decision file, extending the model-test decision |
| 55 | CI cannot see a hang, a platform difference or an untested line | BUILD in part (ruled, Q11) | Spec I |
| 56 | Four delivery docs carry unstruck "Owed until CI" lines | SPEC-111 | |
| 57 | Three comments give stale suite times | SPEC-111 | |
| 58 | Reply shapes beside decision A's read as full delivery | BUILD (ruled, Q14) | Spec G |
| 59 | `DEFAULT_CLOSER_GRACE` does not bound the live sink's close | RECORD (ruled, Q13) | Already at §13 ("`shutdown()`'s timeout bounds the drain, not the sink's `close()`"); Spec A corrects invariant 3's sentence |
| 60 | A RabbitMQ publish whose channel never opened counts as a resend | BUILD | Spec G |
| 61 | SPEC-101's overlap returns in the swap's unlocked read window | BUILD if Spec C's design reaches it, otherwise RECORD | Spec C; else §13 |
| 62 | `_CloseRegistry` holds sinks strongly when it cannot weakly reference them | RECORD | Already at §13 (the bounded ownership record's residual 1); extend it to `_written` and `_after` |
| 63 | A `KeyboardInterrupt` in `release()`'s preamble leaves an entry in flight | RECORD | §13 (interrupt) |
| 64 | `SQSSink`'s docstring omits its FIFO attributes | SPEC-111 | |
| 65 | A FIFO group waits behind a message never resent | BUILD (ruled, Q8) | Spec G |
| 66 | Two timing tests fail on a loaded runner | RECORD | §13, as SPEC-109 ruled; split the soak half out first (SPEC-109 FR-002), since a `KNOWN` row names it |
| 67 | The soak's ceiling check reads any hex run as a commit | RECORD | Decision file (working-rules) |
| 68 | Seventeen tests assert a falsy `flush()` over an unheld drain | RECORD | Decision file (working-rules): fix any that fails on CI |
| 69 | Nothing ties a `FILED_NIGHTS` value to a §12 lead | RECORD | Decision file (working-rules) |
| 70 | zizmor's `self-repository` finding is open on five workflows | BUILD | Spec I |
| 71 | No run has shown what GitHub reports for a timeout-killed night | RECORD | Decision file (working-rules) |
| 72 | `AzureEventHubsSink` and `NATSSink` close an injected client | BUILD (ruled, Q10) | Spec F |
| 73 | `RabbitMQSink.close()` in a forked child closes what it inherited | BUILD | Spec F; what a caller's `close()` does in a child follows the pid check its two siblings already have, so no ruling is needed |
| 74 | The harness probes RabbitMQ with a bare TCP connect | RECORD | Already at `docs/process/operational-traps.md`; add RabbitMQ to that trap |
| 75 | `MODULE_FLOORS` sit below what the modules ship | BUILD | Spec I |
| 76 | Four tests failed once under a loaded local run | RECORD | Decision file (working-rules): local-only flakes are recorded, reopened if seen on CI |
| 77 | A sink that never receives an event is closed in some orders only | BUILD (ruled, Q2) | Spec A |
| 78 | A `shutdown()` before anything is logged is not terminal | BUILD, docs only (ruled, Q3) | Spec A |
| 79 | The sanitize performance test failed once under load | RECORD | The same working-rules decision as #76 |
| 80 | A sink written from `atexit` after the exit drain is never closed | RECORD (ruled, Q15) | §13, with an exception in invariant 5; the README already names it |
| 81 | `_unadjudicated_writers` misses the keyword spelling | RECORD | Close: `tests/test_settlement_shape_roster.py` covers it; qualify the helper's "Every place" docstring (`tests/test_http_rounds.py`) |
| 82 | The numeric-door roster puts line numbers in test ids | RECORD | Decision file (working-rules) |

## 2. Andrew's rulings, 2026-11-30

Each ruling changes a promise a caller can see or a settled decision, so the spec that builds it
rewrites the decision it names, dated, and owes release notes where a caller can see the change.

- **Q1 (#2) — a released sink handed back to `configure()` is refused with a named error.** It
  narrows SPEC-045's "handing the previous sink back is supported" (`configure()`'s docstring and
  the README then agree) and widens the sink-lifecycle decision *A sink factory builds each
  process's own sink lazily, and sink= refuses only what can never work*. Spec A still decides
  whether a released sink that keeps accepting after `close()` (as `BufferingSink` does in
  `tests/test_owed_closes.py`) is refused too.
- **Q2 (#77) — the library closes a sink it was handed and never wrote to.** An unused
  `FileSink`'s descriptor is freed. This was chosen over correcting the docs to say an unused sink
  may stay open. It reverses part of the pipeline decision *The close is once-only across both
  delivery paths*, whose body warns that keying the close on a configured sink is wrong because
  `configure()` runs `_ensure_sink()` unconditionally (so a `StdoutSink` nothing wrote to would be
  closed), and it rewrites invariant 5's title and observable ("a sink the library wrote to").
  Q16 says when the close happens.
- **Q3 (#78) — a `shutdown()` that found no worker stays non-terminal; the README is corrected.**
  The README's "Worker survives" and "Repeatable" rows are rewritten to today's behaviour, and the
  pipeline decision *A terminal `shutdown()` and a captured sink are both reported, not prevented*
  is checked against it.
- **Q4 (#22) — build the inside-emit mark that a closer's take consults.** The 2026-11-29
  acceptance of SPEC-108's widening stands until that spec lands; the mark rules out the late
  write and carries #20 with it; Spec B takes #21 by #21's own closer. The soak's `orphan-write-after-close` row is retired by
  that spec, following SPEC-109 FR-002.
- **Q5 (#30) — the exit drain keeps retrying a destination that refuses at once, with spaced
  retries until the `shutdown()` deadline.** This reverses part of the sink-lifecycle decision
  that a sink's wait is never taken on a destination's word, and the recommendation against it
  (a dead destination then holds every `shutdown()` for its whole timeout, Lambda included) was
  heard and set aside; the spec must state that cost to callers. It also rewrites invariant 3's
  sentence that a shutdown cuts every backoff short.
- **Q6 (#52) — a full client queue is transient in both `KafkaSink` and `GooglePubSubSink`, and
  is resent after a backoff.** It revises the sink-delivery decision *A delivery report is
  `REJECTED` only when no attempt could have written the event* (its fence lists
  `FlowControlLimitError` as `REJECTED`, and its body has the paragraph on a full client queue),
  invariant 2's sentence that Kafka's refused hand-off is dropped, and invariant 6's recorded
  difference.
- **Q7 (#53) — the database sinks wrap each round in an explicit transaction even on an injected
  autocommit connection** (psycopg's `conn.transaction()`, `BEGIN` on SQLite), so the write is
  all-or-nothing again with no change on the caller's side. The sink-delivery decision on resends
  changes its `PostgresSink` autocommit row.
- **Q8 (#65) — an SQS or SNS FIFO group is blocked only behind a message whose fate is
  `RETRYABLE`.** Both decisions carrying the hold are rewritten to match: *A sink round resends
  only what failed, and an SQS FIFO group keeps its order* and *A FIFO message group is a trace*.
- **Q9 (#9) — JetStream publishes carry `Nats-Msg-Id` set to the event's `log_id`, and a
  timed-out publish is retried.** This revises the fence that no new key goes on the wire (the
  value is the existing `log_id`) and, since the same header makes an abandoned publish safe to
  resend, the decision *An event a NATS round never handed to the driver is resendable* ("an
  abandoned publish is never resent") and invariant 2's NATS exception.
- **Q10 (#72) — `AzureEventHubsSink` and `NATSSink` leave an injected client open,** as
  `RabbitMQSink` has since 1.3.0, so one ownership rule covers every sink and the README's
  exception list goes. A caller who relied on the close must close the client; that is a 1.x
  behaviour change the release notes must name. The RabbitMQ ownership decision's "What this does
  not settle" paragraph is retired with it.
- **Q11 (#55) — CI gains coverage measurement and job-level `timeout-minutes`;** a required
  status check and free-threaded builds are declined in a decision file. `ResourceWarning` as an
  error and a property-based sink-graph generator are not taken.
- **Q12 (#37) — design the fix for the residual and the cede cost,** so the second close goes
  away, rather than allowing a `KNOWN` soak row or filing red nights by hand. Spec C may take #38
  and #61, which share the swap's unlocked read window; any it does not reach is recorded in §13.
- **Q13 (#59) — invariant 3's sentence is corrected, and the live sink's close stays inline.**
  `DEFAULT_CLOSER_GRACE` bounds only a swapped-out sink's close; §13 already records why bounding
  the live close was reverted. Spec A makes the correction.
- **Q14 (#58) — an empty per-record array for a non-empty chunk is read as unadjudicated,** on
  both readers, extending the sink-delivery decision *A batch reply that names no event
  adjudicates none of it*. Nothing is lost silently behind a proxy or emulator.
- **Q15 (#80) — nothing is owed to a sink written after the library's exit drain.** §13 records
  it, invariant 5 records the exception, and the README's paragraph stays.
- **Q16 (#77 with #78) — a sink that was never written to is closed at exit, not by
  `shutdown()`.** Under Q2 and Q3 together, a `shutdown()` that closed it would leave the sink
  closed when a later log, after that non-terminal `shutdown()`, delivers to it, and a closed
  `FileSink` refuses. Closing it in the exit drain frees the descriptor without that loss.

## 3. Proposed specs

Specs are written just in time, one at a time, by the orchestrating session's arc; independent
ones may build in parallel. Every one starts from this page and §12 as they stand on `main` then.

| Spec | Items | Size | Notes |
|---|---|---|---|
| A — what `configure()` and `shutdown()` promise about closes | #2, #77, #78, #46, #59's invariant-3 sentence | M | Rulings Q1–Q3, Q13 and Q16 |
| B — the orphan path's inside-emit mark | #22, #20, #21 | L | Ruling Q4; retires a soak `KNOWN` row |
| C — the swap's residual and cede cost | #37, possibly #38 and #61 | L | Ruling Q12; not yet designed |
| D — shutdown accounting | #17, #19, #34 | S–M | |
| E — the exit drain waits out an instant refusal | #30 | M–L | Ruling Q5; reverses part of a sink-lifecycle decision |
| F — ownership and argument doors | #72, #73, #15, #16 | S–M | Ruling Q10 |
| G — sink-side delivery fixes | #52, #65, #53, #58, #60, #23, #1 | M; may split | Rulings Q6–Q8 and Q14 |
| H — `NATSSink` under a stall and on retry | #9, #25, #27, #28, #29 | M–L | Ruling Q9 |
| I — CI and gate hygiene | #55's part, #70, #75 | S | Ruling Q11 |
| R — record what §12 will not build | every RECORD and FOLD row | M, docs only | Moves items to §13 and decision files, and adds the invariant exceptions §4 lists; best run after SPEC-111 |

## 4. Notes the specs inherit

- **#53's Postgres half is partly stale.** `PostgresSink` has read autocommit since SPEC-095
  (`_in_autocommit`), and the audit's probe, re-run against `dfda73c4`'s tree, now reports
  `resent=25` with a "may be duplicated" line rather than nothing. The duplicate rows remain, a
  non-psycopg error over-counts `failed`, and, read from the code but not run, a retryable error in
  SQLSTATE class 40 or 53 sets `reached=False`, so earlier chunks would be resent uncounted. The
  SQLite half is unchanged. Spec G's transaction ruling covers all of it.
- **#56 is wider than its text.** The delivery docs of SPEC-092, SPEC-093 and SPEC-095 also carry
  "Owed until the PR's CI" lines; SPEC-111 was told.
- **#22 and #66 are wired into the soak.** `tests/soak_known.py` names both in `KNOWN` rows and
  `FILED_NIGHTS`, and `tests/test_model_soak_workflow.py::test_every_known_shape_names_an_open_item`
  fails once an item a row names leaves `### Open` (`tests/test_soak_known.py` checks the overrun
  row, #66's, too). Moving either follows SPEC-109 FR-002.
- **Spec R owes invariant exceptions.** Recording these in §13 leaves an observable in
  `docs/invariants.md` false unless the invariant records an exception: #24 (invariant 9); #40,
  #41, #42, #44 and #45 (invariant 3, which has no interrupt exception); #43, #49, #63 and #80
  (invariant 5's "every sink that received an event has `close()` called"); #50 (invariant 12's
  "never hangs on a parent's lock"); and #7 (invariant 7). Invariant 12's existing exceptions for
  #5 and #6 point at §12 for their closer, and are re-pointed at §13 when those items move.
- **#1 is fenced.** The event-assembly decision on a destination's refusal holds `ClickHouseSink`'s
  typed columns out until after 1.3.1, which was tagged on 2026-11-30.
