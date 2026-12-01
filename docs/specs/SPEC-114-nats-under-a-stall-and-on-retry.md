---
type: Spec
id: SPEC-114
title: "NATSSink under a stall and on retry"
description: "Gives every JetStream publish a Nats-Msg-Id of the sink's subject and the event's log_id so a timed-out or abandoned publish is resent and counted rather than lost or silently duplicated, and closes four ways a NATSSink stall still costs a caller events: a round that publishes into the last milliseconds of its budget, a left-behind probe dated from the start of its call, an emit that never resends its tail, and a backlog batch longer than the worker's rounds."
spec_status: Completed
depends_on: [SPEC-047, SPEC-061, SPEC-074, SPEC-075, SPEC-090, SPEC-095, SPEC-102, SPEC-104, SPEC-105]
arc: section-12-triage
arc_order: 3
---

## Overview

`NATSSink` publishes log events to a NATS server, optionally through JetStream, which stores each
message and acknowledges it. Every call the sink makes is bounded by one `publish_timeout`. When a
server stalls, that bound decides what happens to the events in flight, and today five shapes of
stall still cost a caller something: each is an open item in `docs/architecture.md` §12, and the
section 12 triage of 2026-11-30 (`docs/audits/2026-11-30-section-12-triage.md`) grouped them as this
spec.

The largest is the oldest. A JetStream publish whose acknowledgement never arrives may or may not
have been stored, so the sink cannot tell a lost publish from a lost acknowledgement. Today it
treats the two ways the wait can end differently: an acknowledgement wait that expires raises and
can be resent, which stores a second copy if the first landed, while a publish the driver never
returns from is abandoned, counted and never resent, which loses the event if it did not land.
Andrew ruled on 2026-11-30 (ruling Q9) that every JetStream publish carries a `Nats-Msg-Id` header
set to the event's own `log_id`, so the server discards a second copy it has already stored, and
that a timed-out publish is resent. He amended the value the same day, after the diff review: it
is `<subject>:<log_id>`, the sink's own subject, a colon, then the event's `log_id`, because
JetStream de-duplicates per stream and a bare `log_id` dropped a fan-out to two subjects of one
stream. With the header, both endings take the same safe route: resend,
let the server de-duplicate, and count the resend where a caller can see it.

The other four are residuals of the stall handling SPEC-061, SPEC-102 and SPEC-104 built. A round
that waited for an abandoned publish can be left with a few milliseconds of budget and abandon its
next healthy publish too. A probe the sink leaves behind when its buffer did not drain is dated from
the start of the call, so the very next caller is refused at once and a stall a little longer than
one budget loses a batch on an owned core client where every other client keeps it. A `NATSSink`
under `MultiSink`, or under any wrapper that calls its `emit`, never gets the resend of the tail a
stalled round left unattempted. And a backlog batch can be larger than the worker's rounds can
deliver at a small `publish_timeout`. Each loss today is counted and announced; none is silent. This
spec makes each one a delivery, at a stated cost in time, and records every promise it changes.

## Scope

### In Scope

- A `Nats-Msg-Id` header, `<subject>:<log_id>`, on every JetStream publish whose event carries a
  `log_id` (FR-001).
- A keyed JetStream publish that timed out or was abandoned is resent by the engine's later rounds,
  marked as possibly landed, and counted in `losses().resent`; a keyed publish that raised in a round
  that published nothing is marked too. The conformance pin and the resend-marks exemption that
  recorded the absence are retired (FR-002).
- A floor on what a round or `flush()` needs left after waiting for an abandoned publish (FR-003).
- The probe `_confirm` leaves behind is dated from when it is sent (FR-004).
- `NATSSink.emit` runs at most one further round, with no wait, after a first round that published
  something and left events `RETRYABLE` (FR-005).
- The worker caps a batch's size target by a per-call budget the sink declares, which `NATSSink`
  declares privately as its `publish_timeout` (FR-006).
- The record: decisions, invariants, README, docstrings, the five §12 items, the pending release
  notes, and the test doubles the header reaches (FR-007).

**Seven FRs, under the ceiling of eight.** The five items share one module, one set of doubles and
one record, and the triage made them one spec; FR-001 and FR-002 are the ruling and its proof, and
each of FR-003 to FR-006 closes one item.

**The twin paths** (invariant 6). Every path into the sink meets FR-001 to FR-004, because each runs
`NATSSink._round` or `NATSSink.flush`: the worker's steady drain and its exit drain (`_drain` and
`_final_drain`, both through `run_delivery`), the orphan path on the caller's thread (also
`run_delivery`), `deliver` called directly, `emit` through `emit_via_deliver`, a `FilteringSink` or
`TransformSink` forwarding `deliver` or calling `emit`, and `MultiSink` calling `emit`. FR-005
changes `emit` only, so it reaches the paths that call `emit` (a `MultiSink`, a wrapper's 1.x
`emit`, a caller's own code) and leaves the paths that call `deliver` as they are. FR-006 changes
the worker's batch boundary, which `_drain` and `_final_drain` decide through one method, and
reaches a `NATSSink` the worker holds bare or under `FilteringSink` or `TransformSink`, not one
under `MultiSink`. A `NATSSink` built by `configure(sink_factory=)` is reached through
`_FactorySink`, which has an `emit` and no `deliver`, so FR-005's two-round `emit` reaches it, as
it reaches one under `MultiSink`, and FR-006's cap does not: `_FactorySink` learns its sink only
after building it, so a static read of the budget cannot reach it, and it is excluded as
`MultiSink` is. `flush()` is the twin of a round and takes FR-003's floor; `close()` keeps its own
rules.

**Two words used throughout.** An event is **keyed** when its `"log_id"` is an exact, non-empty
`str`, so its JetStream publish carries FR-001's header. A round **published something** when the
fates `_publish_all` returned include an `ok` or an `abandoned` publish; this is read from the fates,
never from the verdict's outcomes, because under FR-002 a keyed abandoned publish's outcome is
`RETRYABLE`, like an unattempted event's. It is the test `_verdict_of` and `_register` already make,
and the one FR-005 makes too.

### Out of Scope

- **Spec F's items on `NATSSink`**: #72 (an injected client left open, ruling Q10), #15 and #16. The
  injected-client ownership rule is not touched here.
- **Every other sink.** No other sink gains a header, a floor, a further `emit` round or a declared
  call budget; FR-006's worker read applies to any sink that declares the private name, and only
  `NATSSink` does.
- **Declaring `NATSSink` idempotent.** `log_foundry_idempotent` stays undeclared (FR-002 says why),
  so the engine still resends no `UNKNOWN` outcome and no exception escaping `deliver`.
- **De-duplication and marks in core NATS mode.** Core NATS de-duplicates nothing, so a core publish
  carries no header, marks nothing, and keeps every fate it has today.
- **A minted key for an event with no usable `log_id`.** Such an event is published without the
  header and keeps today's fates.
- **A sink-side rebuild after the driver's reconnect budget is spent** (§12, "A `NATSSink` whose
  driver has spent its reconnect budget is closed for good").
- **The stream's configuration.** The sink does not create, read or change a stream, so it cannot
  see or set the stream's `duplicate_window`.
- **The PING latch's rules other than the left-behind probe's date**: reuse of an outstanding probe,
  the read before the lock, and the probe a caller sends and waits on itself are unchanged.
- **`close()`**: its round trip, its skip while an abandoned publish is pending, and its
  cancellation of pending tasks are unchanged.
- **Changing the historic probes.** `spec104_nats_twin_paths.py` and `spec090_nats_ack_backlog.py`,
  and the `spec114_p*` wrappers that run them, stay as records of the commits they ran against. Their
  JetStream doubles take no `headers`, so once FR-001 lands they no longer run unmodified; the
  criteria below run test-suite ports of their shapes instead.
- **Any public name, setting, counter, `Health` field or diagnostic function.** The release stays
  under the 1.x freeze: nothing is added, removed or renamed.

---

## Functional Requirements

### FR-001: Every keyed JetStream publish carries `Nats-Msg-Id`, `<subject>:<log_id>`

#### Description:

`_publish_bounded` passes `headers={"Nats-Msg-Id": f"{subject}:{log_id}"}` to the JetStream
context's `publish`,
the driver's own argument (nats-py 2.16: `JetStreamContext.publish(subject, payload, timeout,
stream, headers, msg_ttl)`), for an owned and an injected client alike. `log_id` is the event's
`"log_id"` value, used only when its type is exactly `str` and it is non-empty, read without running
any of the event's code. That is the UUID4 hex string assembly mints for every event and every sink
already carries in its body, and `subject` is the sink's own subject.

**Why the subject is in the key** (Andrew, 2026-11-30, amending ruling Q9's "set to the event's
`log_id`"). JetStream de-duplicates per stream, not per subject. With the bare `log_id`, one event
sent by two `NATSSink`s to two subjects of one stream, as `MultiSink(NATSSink("logs.all"),
FilteringSink(NATSSink("logs.errors"), min_level="ERROR"))` over a stream on `logs.>` does, was
stored once: the second sink's copy was acknowledged as a duplicate and counted delivered. The
diff review measured `logs.errors` holding 0 at that head and 5 at `b52cd38e`. Prefixed by the
subject, the key still names one event and stays identical on every resend by one sink.

An event that is not keyed (a direct `emit` of a hand-built dict, or a `TransformSink` that removed
or replaced its `log_id`) is published with no `headers` argument at all, and FR-002 does not apply
to it. No key is minted for it: a key minted per round would differ on the resend, which is the one
thing a de-duplication key must not do. A core publish never carries a header, because core NATS
de-duplicates nothing.

**A caller's injected client whose JetStream `publish` refuses `headers=`** now raises `TypeError`
on every keyed publish, at the call that builds the publish, before anything reaches the driver.
Each is a raised publish, counted in `failed` and named on a `NATSSink publish, TypeError` line, so
nothing is silent, but the client delivers no keyed event until it accepts the argument. Every
nats-py client does. It is a 1.x behaviour change, accepted by ruling Q9: the release notes name it,
and invariant 13 records it as an exception (FR-007), because the refusal surfaces on the drain
thread rather than at the constructor that accepted the client.

#### Acceptance Criteria:

- [ ] With an injected JetStream double, and with an owned client built over a patched
      `nats.connect`, each publish of a keyed event is called with
      `headers == {"Nats-Msg-Id": "<subject>:<that log_id>"}`, and the `log_id` in it equals the
      one in the published JSON body.
- [ ] Two JetStream `NATSSink`s on two subjects of one stream, under `MultiSink`, over one double
      that de-duplicates per stream on `Nats-Msg-Id`, each hold every event, with nothing lost and
      nothing resent; so do two subjects of one stream on a real server in
      `tests/integration/test_nats.py`.
- [ ] An event whose `log_id` is missing, empty, not a `str`, or a `str` subclass is published with
      no `headers` keyword, and an object whose `__eq__`, `__hash__` or `__str__` raises, stored as
      its `log_id`, runs none of that code.
- [ ] A core publish, owned or injected, is called with no `headers` keyword.
- [ ] With an injected JetStream double whose `publish(subject, payload, *, timeout=None)` takes no
      `headers`, a keyed batch publishes nothing, `losses().failed` moves by one per publish per
      round as for any raised publish, stderr carries a `NATSSink publish, TypeError` line, and
      nothing is marked (the publish was never built).
- [ ] Serves invariants 2, 7 and 13.

### FR-002: A keyed JetStream publish that may have landed is resent, marked and counted

#### Description:

**In a round that published something**, a keyed JetStream publish that either raised from the
awaited publish an exception whose type is a subclass of the builtin `TimeoutError` (nats-py raises
`nats.errors.TimeoutError`, whose MRO includes `builtins.TimeoutError`, M2), or was abandoned at the
round's deadline, is answered `RETRYABLE` and marked with `RunContext.may_have_landed`. It is not
sink-counted. Its line (`NATSSink publish, <Type>` for the timeout, `NATSSink unconfirmed, JetStream
publish abandoned` for the abandoned publish) is registered `When.SETTLED_LAST`, so it is written
only if the run settles on that round, and so is SPEC-102's unattempted-remainder line, which was
`When.LAST`. A round whose only publish is a keyed abandoned one answers every event `RETRYABLE`,
so it can now end a failed run, whose catcher names its events; with `LAST` its lines named the
batch a second time. `test_a_failed_run_ending_on_a_round_that_published_names_its_batch_once`
holds it: each of the three lines planted back to `LAST` reddens it. (The build first met it in
`test_a_slow_exit_stays_inside_the_stated_bound`, 400 announced for 200 lost, before FR-003's
floor existed; with the floor in place that test passes under each `LAST` mutant.) Before this
spec no round that published
something could end a failed run, so the two rules wrote the same lines for every round. When the run ends on a later round, that round's own rule names the event:
a round that published nothing counts and names it as 1.x did (below), and a round the sink refused
leaves it to the engine's `refused by NATSSink after others landed` line on a settled run, or to the
catcher on a failed one. Every other raise in such a round (`MaxPayloadError`, `NoRespondersError`,
`OutboundBufferLimitError` and the rest) stays `REJECTED` and unmarked, as today.

**In a round that published nothing**, every event is already `RETRYABLE` and sink-counted, and 1.x's
per-round count stays: each raised publish is counted in `failed` with its `NATSSink publish, <Type>`
line, `When.ALWAYS`, once per such round it raised in. What changes is the mark: a keyed JetStream
publish that raised from the awaited publish is now also marked with `may_have_landed`, unless
`_classify.may_have_landed` clears its exception. That follows *A resend after a send that may have
landed is counted…*, whose rule is that a sink marks every call that may have reached its
destination, and like the sinks it lists that mark every failed call, it over-counts `resent` on a
deterministic raise such as `MaxPayloadError`, which the decision already accepts. A raise from
encoding the payload or from building the publish call (FR-001's `TypeError`) never reached the
driver and is not marked. Each later offer of a marked event is counted in `losses().resent` and
announced on the run's one `_diag.resent` line; the server discards a copy that landed (M2: a second
publish with the same id is acknowledged with `duplicate=True` and the stream still holds one
message). Types are read with `issubclass(type(err), …)`, so a hostile exception class runs none of
its own code. `tests/test_driver_error_corpus.py` does not cover `NATSSink`;
`test_a_hostile_driver_exception_runs_none_of_its_code` in `tests/test_sinks_nats_keyed.py` holds
it.

**A worked example**, the worker path at its default of four rounds: a keyed batch `[A, B]`, where A
lands in round 1 and B's publish times out in rounds 1, 2, 3 and 4. Round 1 published something, so B
is `RETRYABLE`, marked and not sink-counted, and its `SETTLED_LAST` line is never written, since the
run does not end there. Rounds 2, 3 and 4 each carry B alone and publish nothing, so each counts B in `failed`
and writes `lost 1 event(s); NATSSink publish, TimeoutError`, and each offer of B after round 1 is a
resend. The run settles, because A was accepted. Totals: `losses().failed` 3, three such lines,
`losses().resent` 3 with one `resent 3 event(s) a lost reply may have landed; they may be duplicated;
NATSSink` line, `failed_batches` 0. Today the same batch ends after round 1, with B `REJECTED`,
`failed` 1, one `NATSSink publish, TimeoutError` line and no resend.

**A batch whose only publish was abandoned now fails where 1.x returned** (a 1.x change). A round
whose fates are `[abandoned, unattempted…]` published something, so it registers as such a round and
FR-005 follows it with a further round; but under this FR every outcome in it is `RETRYABLE`, and a
run that ends with no event accepted and an event still `RETRYABLE` fails. Three shapes, a keyed
batch `[X]` whose publish never returns while the stall lasts longer than the rounds:

| Path | Today | With this spec |
|---|---|---|
| Worker, steady drain, four rounds | one round; X `UNKNOWN`; the run settles; `failed` 1; line `lost 1 event(s); NATSSink unconfirmed, JetStream publish abandoned`; `sink_lost` 1; `failed_batches` 0; `flush()` truthy | round 1 abandons X; round 2 waits for it until its window ends and is refused with the latch's error; rounds 3 and 4 are refused at once. The run fails: `failed` 0 (a refused event of a failed run is its catcher's), `resent` 1 (round 2's offer, refused unsent, the resend decision's accepted over-count) with its `resent 1 event(s)` line, `failed_batches` 1, `batch_lost` 1, the worker's line `lost 1 event(s); batch abandoned after 4 emit attempts`, and `flush()` falsy |
| Bare `emit([X])` | one round; returns; `failed` 1; the `JetStream publish abandoned` line | two rounds (FR-005), the second refused at the window's end; `emit` raises the latch's `SinkDeliveryError` (`NATSSink published none of 1 event(s): a publish abandoned at an earlier <P>s deadline is still blocked in the driver`) after about two budgets; `failed` 0; `resent` 1 with its line |
| Orphan path, one level call whose keyed publish is abandoned | one round; the run settles; the sink counts it in `failed` | one round (FR-005 leaves the orphan path's run alone); nothing is accepted, so the run fails and the call counts in `orphan_lost`: SPEC-104's orphan test, `test_matrix_an_orphan_level_call_waits_out_a_young_window_and_is_refused_at_once_after_it`, sees 3 `orphan_lost` where it saw 2 |

The event is counted either way, by the worker or by whoever caught the raise, so invariant 2 holds;
what changes is which term counts it, that `flush()` turns falsy, and that `emit` raises. Where the
publish finishes inside its window with at least FR-003's floor left, the next round resends it and
the batch is delivered.

**The ordering rule stays.** No later round publishes while an abandoned publish is pending: SPEC-104's
wait and latch hold every round until it finishes or its window ends, so a resend never overtakes
the publish it repeats. Every core-mode fate, and every fate of an event that is not keyed, is
unchanged.

**Why the sink is not declared `log_foundry_idempotent`.** *No shipped sink declares itself
idempotent* asks three proofs. Proof 2, a key identical on every resend, is met: the key is the
event's own `log_id`. Proof 3, a test against the real service showing that a resend of an event
that landed leaves one copy, is met by a new test in `tests/integration/test_nats.py`. Proof 1, a
destination that absorbs a second copy for as long as the engine can resend, fails in general. The
default stream `duplicate_window` is 120 s (M2; a window of 0 at creation means the server default,
not off, and a 1 s window did not de-duplicate a copy sent 1.5 s later), and at the defaults the
span from a first send to the engine's last resend is under 40.07 s (four rounds of one 10 s
`publish_timeout` with 0.01, 0.02 and 0.04 s between them). Under `MultiSink`, where the worker
resends a failed batch whole through `emit`, it is under 80.07 s with FR-005. But `publish_timeout`
has no upper cap, so above about 30 s on the worker path, about 15 s under `MultiSink`, or on any
stream configured with a shorter window, a resend can store a second copy; and the sink cannot see
the stream's window. So the route is the one every other sink's possibly-landed resend takes,
`RETRYABLE` with the may-have-landed mark, counted and announced as possibly duplicated, not an
`UNKNOWN` resend under a declaration that would hide the copy.

**Why core mode marks nothing**, the reason the resend-marks roster test records. Ruling Q9 reaches
the JetStream path, and core NATS has no key to de-duplicate on, so a core resend stays the 1.x
whole-round resend of a round that published nothing, uncounted as before. nats-py refuses most core
publishes before buffering them (`ConnectionClosedError`, `ConnectionDrainingError`,
`OutboundBufferLimitError`, `MaxPayloadError`, `BadSubjectError`), but the forced flush inside its
`_send_command` can raise after the message is buffered (read from nats-py 2.16's source, not
measured), so such a resend can put a second copy on a core subject uncounted. The resend decision's
under-count list gains it (FR-007).

**The pins move.** The conformance pin `jetstream-ack-lost` (`tests/conformance_pins.py`), which
holds `NATSSink[jetstream]-reply-lost` and `NATSSink[jetstream-injected]-reply-lost` at
`lost-but-held`, is retired with its gate's counts; Andrew heard why through ruling Q9, which the
working-rules decision on moving a pin asks for. The conformance double `NATSJetStream` models the
server's de-duplication on `Nats-Msg-Id`. `NATSSink` leaves `tests/test_resend_marks.py`'s `EXEMPT`
roster. That roster keys on the class name and cannot hold a mode, so `NATSSink` joins the marking
side through a JetStream case in `_marking`, and a separate test in the same file holds its core
mode to registering no mark.

**The engine matrix and a keyed test.** `tests/nats_engine_matrix_harness.py` builds its events with
no `log_id`, so FR-002 moves no cell of `tests/test_sinks_nats_engine_matrix.py`. FR-002 is
witnessed across the matrix's fault shapes by a separate test, `tests/test_sinks_nats_keyed.py`. It
runs every JetStream case of `CASES` on the worker path with a distinct `log_id` on each event of
the main batch (a case's prelude stays unkeyed), through a harness JetStream double that accepts
and records `headers=`, and compares each record with the same case run unkeyed:

| Case (`js`, injected and owned) | Keyed against unkeyed |
|---|---|
| `every-ack-wait-expiring` | `resent` 6 and one `resent 6 event(s)` line added; every other field equal |
| `every-publish-raising` | `resent` 6 and one `resent 6 event(s)` line added (the accepted over-count on a deterministic raise); every other field equal |
| `raise-after-the-deadline` (injected only, as in the harness) | `resent` 2 and one `resent 2 event(s)` line added; every other field equal (each `deliver` restarts the harness script at step 0, so event 0's `RuntimeError` recurs in all three worker rounds, and `may_have_landed` does not clear a `RuntimeError`) |
| `an-abandoned-publish` | `failed` 2, `calls` 3 and `publishes` 2 equal; the two lines `lost 1 event(s); refused by NATSSink after others landed, SinkDeliveryError` and `lost 1 event(s); NATSSink unconfirmed, JetStream publish abandoned` become one `lost 2 event(s); refused by NATSSink after others landed, SinkDeliveryError`; `resent` 1 with its line |
| every other JetStream case | equal on every field |

#### Acceptance Criteria:

- [ ] In a worker run of a keyed JetStream batch where one publish raises a `TimeoutError` subclass
      beside publishes that landed, the next round resends that event, it is delivered,
      `losses().resent` is 1, `losses().failed` is 0, stderr has one `resent 1 event(s)` line and no
      `NATSSink publish` line.
- [ ] In a worker run where a keyed JetStream publish is abandoned beside one that landed, no publish
      starts while it is pending, a later round resends it after it finished, `losses().resent` is
      1, and no `JetStream publish abandoned` line is written.
- [ ] The worked example `[A, B]` on the worker path gives `losses().failed` 3, exactly three
      `lost 1 event(s); NATSSink publish, TimeoutError` lines, `losses().resent` 3 with exactly one
      `resent 3 event(s)` line, and `failed_batches` 0.
- [ ] The `[X]` shapes in the table above give exactly the counts, lines and raise the table's
      right-hand column states.
- [ ] In a round that published nothing, a keyed publish raising a `MaxPayloadError` stand-in is
      marked and its next offer counted in `resent`; one raising `ConnectionRefusedError` is not
      marked; an unencodable keyed event is not marked.
- [ ] A keyed publish raising a non-timeout exception in a round that published something is
      `REJECTED` and unmarked; a core publish and an event that is not keyed keep every fate they
      have today.
- [ ] `NATSSink` declares no `log_foundry_idempotent`, and `RunContext.resends_unknown` is False for
      it.
- [ ] `jetstream-ack-lost` is gone from `PINS`, both its rows pass, and
      `test_the_register_holds_the_totals_of_fr_004` asserts 1 pin over 2 rows, one item, 37
      departure rows and 236 rows that must pass, after SPEC-113 FR-003 also retired its two
      autocommit pins.
- [ ] `NATSSink` is absent from `EXEMPT`, `test_every_engine_sink_marks_or_is_exempt` passes with a
      JetStream marking case, and a core-mode test asserts no mark on an owned and an injected core
      client, its docstring giving the reason above.
- [ ] `tests/test_sinks_nats_keyed.py` asserts the table above for every JetStream case, and
      `tests/test_sinks_nats_engine_matrix.py` moves no cell for this FR.
- [ ] `tests/integration/test_nats.py` delivers an event through a JetStream `NATSSink`, delivers the
      same event again, and finds one message in the stream; a raw nats-py publish with
      `<subject>:<log_id>` as `Nats-Msg-Id` is acknowledged with `duplicate` True. It settles on the
      `integration.yml` run and is named owed in the PR until then.
- [ ] Serves invariants 2, 6 and 7.

### FR-003: A round or `flush()` left with less than a quarter of its budget after the wait does not publish

#### Description:

When `_await_stuck` actually waited (an abandoned publish was pending) and the publish finished, a
round left with less than `RESUME_FLOOR × publish_timeout` before its deadline is refused whole,
`RETRYABLE`, with nothing published and no counter moved. Its `SinkDeliveryError` reads, with `left`
the seconds remaining and `floor` the floor in seconds, each to three decimals:

`NATSSink published none of <n> event(s): <left>s of the <publish_timeout>s budget was left after waiting for a publish abandoned at an earlier deadline, below the resume floor of <floor>s`

The worker's next round resends the batch with a fresh budget. `_flush_on_loop` takes the same floor
and, instead of attempting the client's flush or `_confirm` with what is left, raises:

`NATSSink cannot flush: <left>s of the <publish_timeout>s budget was left after waiting for a publish abandoned at an earlier deadline, below the resume floor of <floor>s`

so a refused `flush()` leaves no probe behind and arms no latch. A round or flush that did not wait
is untouched.

`RESUME_FLOOR = 0.25` is a module constant whose docstring gives the measurement. In P1's grid (an
injected JetStream double, a 0.4 s budget, the first publish taking 1.9 to 2.0 budgets, three runs a
cell) a second, false `JetStream publish abandoned` line was written in 14 of 15 runs with no floor,
6 of 15 at 0.05 of the budget, 2 of 15 at 0.1, and 0 of 15 at 0.25, with no measurable cost in any
cell. The double received every event in every run. Against a real server, a healthy round after
`_await_stuck` costs about 1 ms at the median, 108 ms at worst, 135 ms end to end, at a load average
near 68 on 10 cores (M3). So at the 10 s default the floor is 2.5 s, far above a healthy round, and at
small budgets it is the quarter P1 measured. A round refused by the floor costs no time beyond the
wait SPEC-104 already makes, and it ends inside the call's own deadline.

**How an abandonment is counted in the criteria.** Under FR-002 a keyed abandoned publish's line is
`SETTLED_LAST` and is not written when a later round delivers the event, so stderr cannot count
abandonments. The test wraps `NATSSink._publish_bounded` and counts its `False` returns, which are
exactly the abandonments.

#### Acceptance Criteria:

- [ ] `nats.py` defines `RESUME_FLOOR = 0.25` with a docstring citing P1's grid and M3's costs.
- [ ] With an injected JetStream double whose first publish takes 1.995 budgets, the round after the
      wait returns every outcome `RETRYABLE`, the double logs no publish from it, no counter moves,
      and its error matches the round's text above.
- [ ] With the first publish taking 1.5 budgets, the round after the wait publishes its batch.
- [ ] `flush()` called right after such an abandonment, where the publish finishes with less than
      the floor left, raises `SinkDeliveryError` matching the flush text above, calls neither the
      client's `flush` nor `_confirm`, and leaves `_probe` as it was.
- [ ] A test-suite port, in `tests/test_sinks_nats.py`, of `spec104_nats_twin_paths.py bare steady
      <m>`, whose JetStream double accepts `headers=`, run at m = 1.9, 1.95, 1.98, 1.995 and 2.0:
      `_publish_bounded` returns `False` exactly once per run, `losses().resent` is 1, and
      `health()` reads `sink_lost` 0. The port runs at a 1.0 s budget, where the probe ran at 0.4 s,
      since every stall is stated in budgets and at 0.4 s a loaded runner abandoned a healthy
      publish by load alone.
- [ ] Mutating the floor check to never refuse makes the 1.995 case fail; it is
      mutation-tested. The 1.995 unit case, run at a 2 s budget, is the deterministic evidence; the
      port fails under the mutant only probabilistically, cell by cell.
- [ ] Serves invariants 2, 3 and 6.

### FR-004: The probe a confirmation leaves behind is aged from when it is sent

#### Description:

When an owned core round's buffer has not drained by the deadline, `_confirm` leaves a probe
outstanding for the PING latch to age. Today it is dated `deadline - publish_timeout`, the start of
the call whose budget the stall spent, so it is one window old the instant it is sent and the very
next caller is refused at once. It is now dated from the instant it is sent. A caller within that
window reuses the probe and waits on it, for at most the rest of the window, and publishes if the
server answers; one after the window is refused at once, as today. The probe a caller sends and
waits on itself is unchanged.

M1, against a real server whose peer stopped reading (`docker pause`), on 3.12.12: a stall of 1.2
budgets lost 163 to 173 of 900 events under today's dating and none under send-time dating, three
runs each. In a dead stall send-time dating costs the next caller one extra wait of about 0.99 s
(the trigger batch's four rounds took 2.07 s against 1.1 to 1.3 s), after which both datings refuse
at once. The shape does not reproduce on 3.13.1, whose selector transport's `writelines` never
pauses the protocol, so nats-py's flusher never blocks and no probe is left behind; it needs a batch
larger than the path's absorption plus the driver's 2 MiB force-flush threshold.

This reverses SPEC-061's diff-review frame 3 finding 2 ("a stall costs one caller one budget") for
this probe, as SPEC-104 FR-001 reversed it for the abandoned-publish latch: a stall now costs its
callers one window in all. With it, every latch ages from the instant its evidence was left, the
abandonment or the PING's send, and `DRIVER_DEADLINE_MARGIN`'s "second half of the rule" and the
sink-lifecycle liveness decision are rewritten to say so (FR-007). On the orphan path the caller
that meets such a probe within its window now waits on the application's thread, up to one
`publish_timeout`, where it was refused at once; invariant 4 records it.

#### Acceptance Criteria:

- [ ] When `_confirm(deadline, arm=True)` finds the buffer undrained, the probe it leaves is dated
      no earlier than the instant it was sent, not `deadline - publish_timeout`.
- [ ] With an owned core client double whose pending buffer stays non-zero until a set instant,
      the next round made within one `publish_timeout` of the probe's send is not refused before
      the lock, waits on that probe, and publishes once the double answers it.
- [ ] A round made one `publish_timeout` after the probe was sent, with it still unanswered, is
      refused at once with the PING latch's error, as today.
- [ ] `test_the_latch_holds_after_an_undrained_batch_however_late_the_drained_wait_began` is
      rewritten to assert the send-time anchor, and fails when `_confirm` dates the probe from
      `deadline - publish_timeout`.
- [ ] Serves invariants 2, 3, 4 and 6.

### FR-005: `NATSSink.emit` runs one further round after a first round that published something

#### Description:

`emit` runs at most one further round, with no wait before it, when its first round published
something (an `ok` or `abandoned` fate) and left events `RETRYABLE`: the unattempted tail, and under
FR-002 a keyed publish that timed out or was abandoned. A first round that published nothing (no
`ok` and no `abandoned` fate) is not followed by another, so against a server that refuses or raises
on every publish `emit` still raises after one round, as 1.x did.

**A first round whose publish was abandoned** is followed by the further round, which first waits
for that publish (SPEC-104's `_await_stuck`) and then either resends it with the tail, when it
finished with at least FR-003's floor left, or is refused, at the window's end if it is still
pending or by the floor if it finished too late. So a long stall costs `emit` two budgets (P2's
0.80 s at a 0.4 s budget), and a batch in which nothing else published, `[abandoned,
unattempted…]`, makes `emit` raise after those two rounds (FR-002's table).

The further round reads no stop signal, because it is work rather than a wait, so it runs on the
exit drain too. Each round keeps its own one-`publish_timeout` deadline, so on an uncontended sink
`emit` returns within two `publish_timeout`s plus `CALL_SLACK`. Each round takes the sink's lock on
its own, so a round that queues behind another caller's round also waits for that round, at most
one more `publish_timeout` plus `CALL_SLACK` each, and SPEC-104's queued caller waits about two
windows where one is young. One further round is chosen because P2 measured two and three buying
nothing more.

**What the engine sees.** The mechanism is the implementer's, inside these limits. The decision to
run the further round reads the first round's fates, not its verdict's outcomes. If it runs through
`_engine`, only `emit` gets the further round, and it is one run, so a resend in it is counted in
`resent` like any other. The worker's own run of `deliver` is unchanged (its rounds stay
`max_retries + 1`), the orphan path's run is unchanged (one round, since `NATSSink` declares no
`max_retries`), `NATSSink` gains no public `max_retries` and no attribute the engine's
`_static_value(sink, "max_retries")` reads, and `copy_budget` picks up nothing from it, so a
`FilteringSink` or `TransformSink` over a `NATSSink` gets the rounds it gets today. The wait the
engine would make before that round, `cycle_backoff(0)`, 0.01 s, is not applied before the further
round. `RunContext.last` still reports the round before a further round as the budget's last,
because whether a further round follows is decided only after it returns: so `SQSSink` and
`SNSSink` FIFO's hold release and the file sinks, which read `last`, are unaffected, and only
`NATSSink` asks for a further round, which never reads `last`.

**Its costs.** A bare `NATSSink` is reached through `emit` by the library only under `MultiSink` or
`configure(sink_factory=)`, whose `_FactorySink` offers no `deliver`: otherwise the worker and the
orphan path call `deliver`. The cost falls where `emit` is called: under `MultiSink`, under
`configure(sink_factory=)` and a wrapper's 1.x `emit`, and on the orphan path through any of them,
where a level call can hold the application's thread for up to two `publish_timeout`s, about three
when it queues on the sink's lock behind another round (invariant 4). On the exit drain, the worker
counts a `MultiSink` emit, or a `configure(sink_factory=)` sink's emit, as one attempt, and the
arithmetic in `nats.py`'s module docstring, the `shutdown()` budget plus up to two
`publish_timeout`s (the emit in flight when the budget runs out and the exit drain's first batch's
first attempt), counts one `publish_timeout` per attempt: for a `NATSSink` under `MultiSink`, or
built by `configure(sink_factory=)`, each of those two attempts can now take two, so that exit can
overrun the budget by up to four `publish_timeout`s, beside the other children's time (invariant 3).
P2 (an injected JetStream double, a 0.4 s budget, one publish taking 1.5 budgets, 200 events): under
`MultiSink` today the `NATSSink` received 151 of 200 in the steady drain and 102 at the stop, with
`lost 49` and `lost 98` `publish_timeout` lines; with one further round, 200 of 200 in every run,
and `emit`'s longest call rose from 0.40 s to 0.66 to 0.80 s. Against a long stall the further round
changed nothing delivered and doubled `emit`'s longest call to 0.80 s; the tail's line became
`refused by NATSSink after others landed, SinkDeliveryError`.

**The matrix.** `tests/test_sinks_nats_engine_matrix.py` runs every case through `emit` too, and the
cases whose first round published something and left events `RETRYABLE` change on that path:
`landed-beside-the-unattempted` and `an-abandoned-publish`, each in core and JetStream mode, injected
and owned, eight `emit` cells. Each is added to the named departures, as SPEC-102 added its worker
cells, pinned to the record the run gives once this FR is in place. As measured: in all four
`landed-beside-the-unattempted` cells `calls` goes from 1 to 2, `publishes` from 1 to 2, `failed`
from 4 to 3, and the line `lost 4 event(s); NATSSink publish_timeout 0.2s` becomes `lost 3 …`; in
all four `an-abandoned-publish` cells `calls` goes from 1 to 2 and the first line, `lost 1
event(s); NATSSink publish_timeout 0.2s`, becomes `lost 1 event(s); refused by NATSSink after
others landed, SinkDeliveryError`, with `failed` (2, or 1 on the owned core client) and
`publishes` (2) unchanged. Beyond these eight, the build moved twelve `emit3` cells of
`tests/test_sinks_nats_matrix.py` and four SPEC-061 liveness tests, whose tail is now named by the
refusal line after a further round; rewrote `test_an_undrained_buffer_leaves_a_probe_for_the_latch_to_age`
for FR-004; and moved two matrix cells' queued-caller bound to `STUCK_QUEUED_BOUND`.

#### Acceptance Criteria:

- [ ] A bare `NATSSink.emit` whose first round leaves an unattempted tail beside a published event
      runs a second round that delivers it, makes no engine wait before it, returns, and leaves
      `losses().failed` at 0.
- [ ] A bare `emit([A, B])` of keyed events, A `ok` and B raising `nats.errors.TimeoutError` (or,
      without the `nats` extra, a subclass of `TimeoutError`) in round 1 and delivered in round 2,
      gives `losses().resent == 1`, exactly one `resent 1 event(s)` line, and `losses().failed == 0`.
- [ ] A bare `emit([X, Y, Z])` of keyed events whose first publish never returns makes two rounds,
      returns control between two `publish_timeout`s and two plus `CALL_SLACK` after its start,
      and raises the latch's `SinkDeliveryError`, with `losses().failed` 0 and `losses().resent` 1.
- [ ] An `emit` whose first round published nothing runs one round and raises `SinkDeliveryError`.
- [ ] An `emit` whose second round leaves events unresolved runs no third round.
- [ ] With the sink's stop signal set, the second round still runs.
- [ ] On an uncontended sink, each `emit` returns within `2 * publish_timeout + CALL_SLACK` of its
      start.
- [ ] Under a worker, a bare `NATSSink` batch whose every round is `RETRYABLE` gets exactly
      `max_retries + 1` `deliver` calls, and `_static_value(sink, "max_retries")` and a wrapping
      `FilteringSink`'s and `TransformSink`'s `vars(wrapper)["max_retries"]` read as they do today.
- [ ] A test-suite port, in `tests/test_multi_engine_children.py`, of `spec104_nats_twin_paths.py
      multi steady young` and `multi exit young`, whose JetStream double accepts `headers=`,
      delivers every event to the `NATSSink` and writes no `NATSSink publish_timeout` line and no
      `JetStream publish abandoned` line.
- [ ] The eight `emit` cells named above are in the matrix's departures, and every other cell still
      equals the frozen fixture.
- [ ] Serves invariants 2, 3, 4 and 6.

### FR-006: The worker caps a batch's size target by the sink's declared per-call budget

#### Description:

After SPEC-090's rule sets the size target, the worker caps it at `rate × budget / 2` for a sink
that declares a per-call budget, `rate` being events over elapsed seconds as `_set_target` computes
it. A batch then fits half of one round at the rate just measured, so a round's deadline rarely falls
mid-batch. The cap applies wherever the worker computes the rate rule's target, including SPEC-105's
restore after a declined exit batch, which repeats `_set_target`'s expression. It only lowers a
target, and `_fit_exit_target` still lowers and never raises, so the exit drain's SPEC-105 fit is
unchanged.

`NATSSink` declares its `publish_timeout` as that budget through a **private** instance attribute,
`_log_foundry_call_budget`, set at construction from the floored `publish_timeout`. The worker reads
it with `_static_value`, as the engine reads the private `_retryable_error`, from the sink the batch
was emitted to, and accepts only an exact `int` or `float` that is finite and above zero; anything
else is undeclared. It is the first sink attribute the worker reads to size a batch. `FilteringSink`
and `TransformSink` forward it through `copy_budget` into the wrapper's own `__dict__` under the
same name, so a wrapped `NATSSink` is capped as a bare one is; `LogstashSink`'s backend declares
none, and `MultiSink`, which has no `deliver` and copies nothing, is not capped. No public name is
added, so the pending release notes' "nothing added, removed or renamed" stays true.

At the defaults, a 10 s `publish_timeout` and a 1.0 s `flush_interval`, the cap never binds, since
it binds only when `publish_timeout` is below `flush_interval`. P3 (`spec090_nats_ack_backlog.py`
with a 2 ms ack, 200 spans, 20 runs a cell under 20 to 40 busy loops on 10 cores): at a 0.15 s
budget today's rule lost a tail in 4, 0 and 10 of 20 runs across three sets; with this cap, 0 of 20,
with no abandoned line, batches of about 30, about 16 `deliver` calls against 10, and no cost in
total time. At 0.2 s today's rule lost none in 40.

#### Acceptance Criteria:

- [ ] With a sink declaring `_log_foundry_call_budget = b`, `_set_target(events, elapsed, ...)`
      sets the target to `min(cap, rate * flush_interval / 2, rate * b / 2)`.
- [ ] A declared value that is a `bool`, a `str`, zero, negative, `nan`, `inf` or a property leaves
      the target as SPEC-090's rule sets it, and a property's getter is never run.
- [ ] A `NATSSink` has `_log_foundry_call_budget == publish_timeout`; a `FilteringSink` and a
      `TransformSink` over it carry the same value in their own `__dict__` and are capped; a
      `MultiSink` over it is not.
- [ ] At `publish_timeout=10.0` and `flush_interval=1.0`, every target equals the one SPEC-090's
      rule gives.
- [ ] A declined exit batch's restored target takes the cap, and `_fit_exit_target`'s tests in
      `tests/test_exit_drain_batches.py` pass unchanged.
- [ ] A test-suite port, in `tests/test_backlog_batching.py`, of `spec090_nats_ack_backlog.py 0.002
      200 0.15`, whose JetStream double accepts `headers=`, acks 400 of 400 with no
      `publish_timeout` line, and no batch after the first measured one exceeds the larger of the
      cap the previous batch's rate gives plus one submission and the worker's floor of
      `batch_size` submissions, below which no batch goes; a case whose first ack takes 50 ms puts
      that cap below the floor.
- [ ] No new name appears in any `__all__`, `tests/test_public_surface.py` passes unchanged, and the
      README names no `_log_foundry_call_budget`.
- [ ] Serves invariants 2, 3 and 6.

### FR-007: The record states the new rules, and every double accepts the header

#### Description:

The completion ritual (`docs/process/completion-ritual.md`) rewrites in place every site that
states a rule this spec changes, each decision with a dated History entry, and every other site
still stating a reversed claim gets a superseded marker (`docs/process/knowledge-layout.md`). The
table is the full set of sites, anchored at `b52cd38e`; line numbers are a guide, the quoted text is
the anchor.

| Site | What it says today | What it says after |
|---|---|---|
| `docs/decisions/sink-delivery/a-resend-after-a-send-that-may-have-landed-is-counted-and-its-key-is-the-events-log-id.md` | fence "no new key goes on the wire"; "`NATSSink`'s resend is §12's `Nats-Msg-Id` item" (EXEMPT); key-table row "`NATSSink`, JetStream … which the sink does not send"; "`NATSSink`'s resend" among the copies not counted; Do-NOT "add a key to the wire" | JetStream carries `Nats-Msg-Id` = `log_id`, the one key on the wire, for a destination that de-duplicates on it; `NATSSink` JetStream marks per FR-002 (its rule added to the marking table), core exempt with FR-002's reason; the key row says the server de-duplicates within its window and the resend is counted; the under-count list gains a core publish that raised after nats-py buffered it |
| `docs/decisions/sink-delivery/an-event-a-nats-round-never-handed-to-the-driver-is-resendable.md` | fence "An abandoned publish is never resent"; "`emit` runs one round"; *The bound* and its residual item; *What stays as it was*; *Rejected* "a cap on the batch `NATSSink` is handed"; *Do NOT build* "a resend of an abandoned publish" | a keyed abandoned or timed-out JetStream publish is resent (FR-002); `emit` runs up to two rounds (FR-005); the bound is held by FR-006's cap; the cap's rejection is struck with SPEC-114's reason; the Do-NOT line keeps only "do not count an unattempted event a later round delivered" |
| `docs/decisions/sink-delivery/no-shipped-sink-declares-itself-idempotent.md` | "JetStream de-duplication needs a `Nats-Msg-Id` header `NATSSink` does not send" | JetStream `NATSSink` meets proofs 2 and 3 and fails proof 1, the 120 s default window quoted, so it stays undeclared and resends under the mark |
| `docs/decisions/sink-delivery/a-sink-that-delivered-nothing-raises-one-that-delivered-something-reports.md` | the unconfirmed core batch paragraph: "the next call is refused by the probe or its latch" | a call within the left-behind probe's window waits on it (FR-004); and a new paragraph: a keyed JetStream batch whose only publish was abandoned is no longer a may-have-landed `UNKNOWN` that returns; it is resent, and when nothing in the run is accepted the run fails and `emit` raises (FR-002's table), a 1.x change |
| `docs/decisions/sink-lifecycle/a-drivers-liveness-flag-is-not-evidence-…-still-answer.md` | "a stall costs one caller one budget"; "every latch ages from the start of the call whose budget the stall spent"; Do-NOT "date every latch but one from the start of the call" | every latch ages from the instant its evidence was left; the left-behind probe's M1 numbers; the floor after the wait (FR-003) |
| `docs/decisions/sink-lifecycle/a-sinks-wait-is-bounded-interruptible-and-never-taken-on-a-destinations-word.md` | "So is SPEC-104's wait … ends inside the call's own deadline" | adds that a call left below FR-003's floor after that wait refuses rather than publishing; the rest is unchanged, since the wait itself is unchanged |
| `docs/decisions/pipeline/a-backlog-drains-in-larger-batches-and-capacity-is-not-a-setting.md` | fence "no argument, setting or environment variable sizes the batch"; *The rule*'s `_set_target` | the fence names the one cap a sink's declared per-call budget sets, and that the budget is `NATSSink`'s `publish_timeout`; *The rule* gains FR-006's cap |
| `docs/invariants.md` invariant 2 | :87-115 the NATS exception ("abandoned, counted as unconfirmed, and never retried"; "the closure is §12's `Nats-Msg-Id` deduplication item"); :168-186 "`UNKNOWN` for … both NATS cases"; :227-230 the *Guarded* list | FR-002's resend and marks; the abandoned-only batch now failing; `tests/test_sinks_nats_keyed.py` guarded |
| invariant 3 | :276-277 `NATSSink`'s wait on its own abandoned publish | the floor; the `MultiSink` exit overrun of up to four `publish_timeout`s |
| invariant 4 | :393-409, and :398-403 "can each block it for up to one `publish_timeout` … about two when the call queues" | through `emit` (under `MultiSink` or a wrapper's 1.x `emit`) a level call can block for up to two `publish_timeout`s, about three when it queues on the lock; a call within the left-behind probe's window waits on it |
| invariant 7 | :666-671 the core batch whose "next call is refused by the probe or its latch"; :684-689 the `UNKNOWN`-settles exception | a call in the probe's window waits; the keyed JetStream abandoned publish is no longer an `UNKNOWN` that settles: a run of nothing else fails |
| invariant 13 | *Recorded exceptions* | an injected client whose JetStream `publish` refuses `headers=` is accepted and fails every keyed publish, counted and named (FR-001) |
| `README.md` | :703-704 "the shipped sinks, `NATSSink` excepted, count each such resend"; :1148-1155 "no retry at all" note; :1157 "bounds a whole `emit` with one `publish_timeout`"; :1186 constructor row "`publish_timeout` bounds one whole `emit`"; :1681-1686 `flush()`'s cost | `NATSSink`'s JetStream resend is counted; `emit` takes up to two rounds of one `publish_timeout` each; a round below the floor refuses; the probe's window |
| `src/log_foundry/sinks/nats.py` | `DEFAULT_PUBLISH_TIMEOUT` (the exit arithmetic), `DRIVER_DEADLINE_MARGIN` ("The second half of the rule is for latches"), `_verdict_of`, the class docstring (*Retry and the worst-case delay*; *A JetStream event with no ack is retried or not*), `__init__`'s `publish_timeout`, `emit`, `_round`, `_register`, `_stuck_refusal` ("one caller one budget"), `_round_on_loop`, `_latched`, `_send_probe`, `_confirm`, `_publish_all`, `_publish_bounded`, `_flush_on_loop` | each states the header, FR-002's fates and marks, the floor, the send-time date, the two-round `emit` and the declared budget |
| `src/log_foundry/sinks/_engine.py`, `_wrapper.py`, `worker.py` | `emit_via_deliver` ("one cycle of the sink's own `max_retries`"); `copy_budget`; `Worker._set_target` and `_emit_pending`'s restore | `NATSSink`'s further `emit` round; the forwarded budget; the cap |
| `docs/architecture.md` §12 | the five items (*A timed-out JetStream publish is not retried…*, *A JetStream `NATSSink` backlog batch…*, *An owned core `NATSSink` whose abandoned publish…*, *A `NATSSink` under `MultiSink`…*, *A round whose wait for an abandoned publish ends in the last milliseconds…*); #29's quote of #9's title; *The exit drain sizes a batch from a rate it measured earlier…*, which names the backlog-tail item; the *Resolved* items *A send whose reply is lost is sent again…* ("JetStream's `Nats-Msg-Id` stays with its own item") and *A JetStream `NATSSink` whose `publish_timeout` is shorter than half the flush interval…* | the five struck and moved to *Resolved*, closed by SPEC-114; each cross-reference names the closure |
| `docs/release-notes/v1.3.2.md` | nothing on NATS | FR-007's release criterion |
| tests | `tests/conformance_pins.py` `jetstream-ack-lost`; `tests/test_conformance_gate.py` totals; `tests/conformance_doubles.py` `NATSJetStream`; `tests/test_resend_marks.py` `EXEMPT`; `tests/test_sinks_nats_liveness.py` the anchor test; `tests/test_sinks_nats_matrix.py` the cells asserting the old probe date | FR-002 and FR-004 |

#### Acceptance Criteria:

- [ ] Each of the seven decisions in the table is rewritten in place as its row says, with a dated
      SPEC-114 History entry at the top; no decision still says a JetStream publish carries no
      `Nats-Msg-Id`, an abandoned publish is never resent, `emit` runs one round, or every latch but
      one ages from the start of its call.
- [ ] `docs/invariants.md` states each invariant row of the table, including invariant 4's two
      `publish_timeout`s (about three when queued) through `emit` and invariant 3's `MultiSink` exit
      overrun of up to four.
- [ ] The README sites, the `src/` docstrings and the §12 items in the table state the new rules,
      and every cross-reference names the closure.
- [ ] `docs/release-notes/v1.3.2.md` says: the header goes on the wire; a timed-out or abandoned
      JetStream publish is resent and counted in `resent`; a keyed JetStream batch whose only
      publish was abandoned now fails, so `emit` raises and `flush()` is falsy where it returned;
      an injected client must accept `headers=`; `emit` may take up to two `publish_timeout`s; a
      round refused by the floor; and the left-behind probe's dating.
- [ ] Every JetStream test double whose `publish` rejects `headers=` and that keyed events reach
      accepts it, in `tests/conformance_doubles.py`, `tests/nats_engine_matrix_harness.py`,
      `tests/test_batch_bound_roster.py`, `tests/test_sinks_broker_engine.py`,
      `tests/test_sinks_nats.py`, `tests/test_sinks_nats_liveness.py`,
      `tests/test_sinks_nats_matrix.py` and `tests/test_sinks_nats_unattempted.py`, except the one
      FR-001's refusal criterion builds on purpose.
- [ ] `sh scripts/docs-lint.sh`, `sh scripts/spec-lint.sh` and
      `poetry run python scripts/docstring-lint.py` exit 0.
- [ ] Serves invariants 2, 3, 4, 7 and 13, whose text it corrects.

---

## Data Model

```python
# src/log_foundry/sinks/nats.py
RESUME_FLOOR: float = 0.25
#   fraction of publish_timeout a round or flush needs left after _await_stuck waited (FR-003)

class _Published(NamedTuple):
    fates: list[tuple[str, str]]   # unchanged: "ok", "raised", "abandoned", "unattempted"
    abandoned_counted: bool        # unchanged
    kind: str                      # unchanged
    keyed: frozenset[int]          # FR-001: indices whose publish carried Nats-Msg-Id
    timed_out: frozenset[int]      # FR-002: keyed indices whose awaited publish raised a
                                   # TimeoutError subclass
    reached: frozenset[int]        # FR-002: keyed indices whose awaited publish raised an
                                   # exception _classify.may_have_landed does not clear
# "published something" is any("ok" or "abandoned" in fates), as today

# NATSSink instance
self._log_foundry_call_budget: float   # FR-006: the floored publish_timeout, set at construction
self._probe: tuple[asyncio.Task[Any], float, int] | None
#   FR-004: the float is when the PING was sent, for every probe
```

## API / Interface Contract

No public name changes. What a caller can observe:

```python
NATSSink(..., jetstream=True).emit(batch)
#   each keyed JetStream publish carries headers={"Nats-Msg-Id": f"{subject}:{event['log_id']}"}
#   up to two rounds; on an uncontended sink returns within 2 * publish_timeout + CALL_SLACK
#   raises after two rounds when its only publish was abandoned and the stall outlasts the window

sink.losses().resent   # counts the JetStream resends of FR-002
```

## Configuration / Environment

None. `publish_timeout` keeps its name and default, and now also caps a backlog batch's size
target when it is below `flush_interval` (FR-006).

## File & Folder Structure

```
src/log_foundry/sinks/nats.py            # FR-001 to FR-006 (the sink's side), FR-007 docstrings
src/log_foundry/sinks/_wrapper.py        # FR-006: copy_budget forwards _log_foundry_call_budget
src/log_foundry/sinks/_engine.py         # FR-005 only if the further round runs through it
src/log_foundry/worker.py                # FR-006: the cap in _set_target and the declined restore
tests/test_sinks_nats_keyed.py           # FR-002: the keyed run of the matrix's JetStream cases
tests/test_sinks_nats*.py, tests/test_resend_marks.py, tests/conformance_*.py,
tests/test_conformance_gate.py, tests/test_backlog_batching.py, tests/test_exit_drain_batches.py,
tests/test_multi_engine_children.py, tests/nats_engine_matrix_harness.py,
tests/integration/test_nats.py
docs/decisions/{sink-delivery,sink-lifecycle,pipeline}/…, docs/invariants.md, docs/architecture.md,
README.md, docs/release-notes/v1.3.2.md                                             # FR-007
```

## Implementation Phases

### Phase 1: The header and the resend (FR-001, FR-002)

- Pass the header in `_publish_bounded`; carry `keyed`, `timed_out` and `reached` through
  `_publish_all`, `_verdict_of` and `_register`; mark with `may_have_landed`.
- Make every JetStream double that keyed events reach accept `headers=`; have `NATSJetStream` model
  de-duplication.
- Retire `jetstream-ack-lost` and its counts; move `NATSSink` out of `EXEMPT` and add the core-mode
  test; write `tests/test_sinks_nats_keyed.py`, the worked example and the worker-path `[X]` shape;
  add the integration test.

### Phase 2: The floor and the probe's date (FR-003, FR-004)

- Add `RESUME_FLOOR` and its check in `_round_on_loop` and `_flush_on_loop`, with the 1.995 and 1.5
  cases, the flush case, the twin-paths port and the mutation run.
- Date the left-behind probe at its send, and rewrite the anchor test and the matrix cells that
  assert the old date.

### Phase 3: `emit`'s further round and the batch cap (FR-005, FR-006)

- Give `emit` its one further round without touching the worker's or the orphan path's run; write
  the `emit`, resend-count, abandoned-only, stop-signal, bound, worker-rounds and `MultiSink` port
  tests, and FR-002's bare-`emit` `[X]` row, which needs this FR's further round; name the eight
  `emit` matrix departures.
- Declare `_log_foundry_call_budget`, forward it in `copy_budget`, apply the cap in `_set_target`
  and the declined restore, and write the backlog port.

### Phase 4: The record (FR-007)

- Rewrite every site in FR-007's table, and top up the pending release notes.

## Evidence

Every script is in `docs/audits/2026-11-14-probes/core-pipeline/`, written or run on 2026-11-30
against `b52cd38e`. The real-server runs used the integration compose file's pinned nats 2.10-alpine
image with `-js` in its own container, paused with `docker pause`; the load average was 2.9 at the
start of M1 and 30 to 80 for the rest, from another measurement running alongside. P1, P2 and P3 run
`spec104_nats_twin_paths.py` and `spec090_nats_ack_backlog.py` beside them, whose JetStream doubles
take no `headers`, so they run against `b52cd38e`'s tree and not unmodified after FR-001.

- **M1, the left-behind probe's date** (`spec114_m1_ping_latch.py`, `spec114_m1_calibrate.py`,
  `spec114_m1_matrix.sh 150 6`). An owned core `NATSSink` at a 1.0 s budget, 100 KB events, 150 a
  batch, six batches run through `_engine.run_delivery(..., worker_retries=3)`; batch 2's first round
  pauses the server. On 3.12.12, three runs a cell:

  | Cell | Received of 900 | Trigger batch's four rounds |
  |---|---|---|
  | today, 1.2 s stall | 727 to 737 | 1.08 to 1.16 s; rounds 2 to 4 refused at once |
  | send-time, 1.2 s stall | 900 | 1.29 to 1.69 s; round 2 waited 0.28 to 0.68 s and published the tail |
  | today, 5.0 s stall | 389 to 423 | 1.07 to 1.29 s |
  | send-time, 5.0 s stall | 389 to 440 | 2.07 s; round 2 waited 0.99 s, then refused |

  On 3.13.1 the shape does not reproduce (no probe left behind; both datings identical).
- **M2, JetStream de-duplication** (`spec114_m2_js_dedup.py`, three runs each on 3.13.1 and
  3.12.12, identical): default `duplicate_window` 120 s; the same `Nats-Msg-Id` twice leaves one
  message, the second ack `duplicate=True`; an ack wait expiring on a paused server raises
  `nats.errors.TimeoutError` after 0.200 to 0.203 s, an instance of the builtin `TimeoutError`, and
  that publish was stored once the server resumed; re-publishing it with the same id was
  acknowledged `duplicate=True` and the count stayed; a window of 0 at creation reads back as 120 s
  and still de-duplicated after 4.5 s; a 1 s window did not de-duplicate after 1.5 s.
- **M3, a healthy round's cost after the wait** (`spec114_m3_round_floor.py`,
  `spec114_m3_matrix.sh`): 500 one-event `deliver` calls a run, three runs a cell, core and
  JetStream, 3.13.1 and 3.12.12; median 0.79 to 1.22 ms, worst 108 ms after `_await_stuck` and
  135 ms end to end, at load averages of 60 to 79 on 10 cores.
- **P1, the floor** (`spec114_p1_sliver.py`, `spec114_p1_grid.sh`, `spec114_p1_fates.py`,
  `spec114_p1_flush.py`; 3.13.1). Runs of three with a second `JetStream publish abandoned` line, by
  the first publish's stall in budgets:

  | Floor | 1.9 | 1.95 | 1.98 | 1.995 | 2.0 |
  |---|---|---|---|---|---|
  | none | 2 | 3 | 3 | 3 | 3 |
  | 0.05 | 3 | 1 | 2 | 0 | 0 |
  | 0.1 | 2 | 0 | 0 | 0 | 0 |
  | 0.25 | 0 | 0 | 0 | 0 | 0 |

  Seven rounds in every cell and `flush()` 1.02 to 1.08 s with or without a floor. At 1.995 the
  round after the wait had 0.015 s for a 49-event tail, published 11 and abandoned the 12th. With a
  5 ms injected client flush right after an abandonment at 1.995, `flush()` raised "the client's
  flush did not return within 0.4s" with about 3 ms left, a false refusal; on a probed client it
  would arm the PING latch (read from the code, not measured).
- **P2, the tail under `MultiSink`** (`spec114_p2_tail.py`, `spec114_p2_grid.sh`; three runs a
  cell). Today 151 of 200 (steady) and 102 (exit) under `MultiSink`, 200 bare. One, two or three
  further rounds: 200 of 200 in every run, only the abandoned publish's own line, `emit`'s
  longest 0.66 to 0.80 s against 0.40 s. Long stall: nothing more delivered (0 steady, 1 to 5 at
  exit), `emit`'s longest 0.80 s. The prototype decided the further round on the verdict's outcomes,
  which before FR-002 matched the fates; FR-005 reads the fates.
- **P3, the backlog cap** (`spec114_p3_backlog.py`, `spec114_p3_runs.sh`): as in FR-006. The other
  cap prototyped, `rate × (max_retries + 1) × publish_timeout / 2`, also lost 0 of 40 at 0.15 s.

P1 and P2 were measured before FR-002, so their abandoned publish was counted lost rather than
resent; FR-003's and FR-005's criteria assert the outcome with FR-002 in place.

## Revision history

- **2026-11-30, drafted** from the section 12 triage's Spec H, ruling Q9, and the orchestrating
  session's design, over a census of every site the change reaches and the measurements above.
  Rejected at drafting: declaring the JetStream path idempotent and resending an `UNKNOWN` (proof 1
  fails, and the copy would go uncounted); a key minted for an event with no `log_id` (it would
  differ on the resend); a floor of 0.05 or 0.1 of the budget (P1 still saw false losses); two or
  three further `emit` rounds (P2 measured no gain); and capping the batch by the worker's whole
  rounds, `(max_retries + 1) × publish_timeout`, which also closed P3 but leaves a round's deadline
  free to fall mid-batch, where half of one round does not.
- **2026-11-30, spec review, with the orchestrator's rulings.**
  - FR-002's criterion on an unresolved event contradicted its description; the description's 1.x
    per-round count stands, and the criterion now carries a worked example with its counts.
  - The abandoned-only round is a round that published something, decided on fates; its outcome is
    `RETRYABLE`, so a batch of nothing else now fails where 1.x returned, named as a 1.x change in
    FR-002's table, invariant 7, the raises decision and the release notes. FR-005 follows such a
    round with its further round and says so, with a criterion for the long-stall shape.
  - Criteria that ran the historic probes now run test-suite ports whose doubles accept `headers=`.
  - FR-005 gains a criterion that its further round's resend is counted in `resent`.
  - FR-003 states its refusal texts and how an abandonment is counted; FR-005's bound is scoped to an
    uncontended sink; FR-007's invariant rows cover invariant 4's orphan-path block and the
    `MultiSink` exit overrun.
  - "The worker's first read of a sink attribute" became "the first sink attribute the worker reads
    to size a batch".
  - FR-007 carries the full site table in place of a reference to the scratch census, and every
    decision row is definite.
  - FR-002 marks a keyed raise in a round that published nothing unless `_classify` clears it, and
    gives core mode's reason for marking nothing.
  - The engine matrix builds unkeyed events, so FR-002 is witnessed by `tests/test_sinks_nats_keyed.py`
    rather than by matrix cells; FR-005's `emit` departures are named in the matrix.
- **2026-11-30, at completion, to what the build measured.**
  - FR-002's keyed table: `raise-after-the-deadline` gains `resent` 2, not 1. Each `deliver`
    restarts the harness script at step 0, so event 0's `RuntimeError` recurs in all three worker
    rounds, and `may_have_landed` does not clear a `RuntimeError`.
  - FR-002 named `tests/test_driver_error_corpus.py` as requiring the hostile-exception rule of
    `NATSSink`; that corpus does not cover `NATSSink`, and
    `test_a_hostile_driver_exception_runs_none_of_its_code` in `tests/test_sinks_nats_keyed.py`
    does.
  - The twin-paths paragraph gains `configure(sink_factory=)`: `_FactorySink` has an `emit` and no
    `deliver`, so FR-005 reaches a factory-built `NATSSink` and FR-006's cap does not, since
    `_FactorySink` learns its sink only after building it; recorded as `MultiSink`'s exclusion is.
  - FR-003's mutation criterion: the port at a 0.4 s budget fails under the mutant only
    probabilistically; the deterministic evidence is the 1.995 unit case, run at a 2 s budget.
  - FR-002's bare-`emit` `[X]` row is tested in Phase 3, since it needs FR-005.
  - FR-005: the wait not applied before the further round is `cycle_backoff(0)`, 0.01 s, not
    `BACKOFF_BASE`'s 0.1 s; and `RunContext.last` still names the round before a further round as
    the budget's last, so SQS and SNS FIFO hold release and the file sinks are unaffected.
  - The lines of resent events (the keyed timed-out and abandoned publishes, and SPEC-102's
    unattempted remainder) are `SETTLED_LAST`, not `LAST`: a round whose only publish is a keyed
    abandoned one can now end a failed run, and with `LAST` its lines named 200 events the
    worker's `retry declined` line also named, 400 announced for 200 lost, caught by
    `test_a_slow_exit_stays_inside_the_stated_bound`. Corrected in FR-002, FR-003 and the decision
    *An event a NATS round never handed to the driver is resendable*. (Superseded by the diff
    review's entry below: that test no longer holds the rule.)
  - FR-002's table gains the orphan path: a keyed JetStream orphan call whose publish is abandoned
    now fails, since its one round leaves nothing accepted, and counts in `orphan_lost` where it
    settled; SPEC-104's orphan test sees 3 where it saw 2.
  - FR-005's eight `emit` departures are stated as measured, with the further tests the build
    moved.
- **2026-11-30, diff review, frame 1.**
  - FR-006's backlog-port criterion now states the worker's floor: a batch never holds fewer than
    `batch_size` submissions, so when a 20-event batch takes more than about 83 ms the cap the
    previous batch's rate gives sits below that floor, and the bound without it failed while the
    code was correct, in a full parallel run and in an extras run. The port bounds each batch by
    the larger of the two, derived from the worker's own `batch_size`, and adds a 50 ms first ack.
  - The `SETTLED_LAST` rule was held by no test: the remainder's line, and the keyed abandoned
    line, each planted back to `LAST`, survived the suite,
    `test_a_slow_exit_stays_inside_the_stated_bound` included.
    `test_a_failed_run_ending_on_a_round_that_published_names_its_batch_once` now holds it;
    re-planted, each of the three lines (remainder, abandoned, timed out) reddens it.
  - Ten parallel runs of the changed files at a load average near 50 failed once, in two ports:
    the twin-paths port at m = 2.0 saw a healthy publish abandoned by load at its 0.4 s budget, and
    the backlog port counted 404 acks for 400 events, a publish abandoned under load and resent,
    acked twice by a double that did not de-duplicate. The twin-paths port now runs at 1.0 s and the
    backlog double counts distinct `Nats-Msg-Id` values; the next ten runs all passed.
- **2026-11-30, diff review, frame 2, with Andrew's ruling.**
  - FR-001's key is `<subject>:<log_id>`, amending ruling Q9's "set to the event's `log_id`"
    (Andrew, 2026-11-30). JetStream de-duplicates per stream, so a bare `log_id` dropped a fan-out
    to two subjects of one stream while the library counted it delivered (invariants 2 and 6):
    the review's `p8_two_subjects.py` found `logs.errors` holding 0 of 5. FR-001 gains a criterion
    for the fan-out, unit and real-server; the integration criterion's raw publish takes the new
    key.
  - FR-005's costs name `configure(sink_factory=)` beside `MultiSink`: its `_FactorySink` offers
    no `deliver`, so the worker reaches the sink through `emit` there too (the review measured
    2.01 budgets in two rounds).
- **2026-11-30, revision review of the key change.** FR-005's exit-drain overrun names a sink built
  by `configure(sink_factory=)` beside `MultiSink`, since the worker reaches it through `emit` too.
- **2026-11-30, rebased onto SPEC-113 and SPEC-115.** SPEC-113 FR-003 retired the two autocommit
  pins while this spec was in review, so the conformance register's totals after both are 1 pin
  over 2 rows, one item, 37 departure rows and 236 rows that must pass, and the strict-mark count
  is 2; FR-002's criterion names those totals.
