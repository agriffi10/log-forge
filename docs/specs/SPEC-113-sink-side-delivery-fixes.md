---
type: Spec
id: SPEC-113
title: "Sink-Side Delivery Fixes from the Section 12 Triage"
description: "Closes seven open items in architecture.md §12 where a shipped sink loses, holds, duplicates or miscounts events: a full client queue is resent, a FIFO group waits only behind a message that will be resent, an autocommit database connection writes all-or-nothing, an empty per-record reply is unadjudicated, a RabbitMQ channel that never opened is not a resend, KinesisSink takes a record limit up to 10 MiB, and one bad ClickHouse column value costs only itself."
spec_status: Completed
depends_on: []
arc: section-12-triage
arc_order: 2
---

## Overview

Seven open items in `docs/architecture.md` §12 (`### Open`) each record a way a shipped sink
reports or handles events wrongly. A message refused only because the client's queue was full is
dropped or failed, never resent. A FIFO message group waits behind a message that will never be
sent again. A database sink handed an autocommit connection writes part of a round and then
writes it again. A reply that names no record is read as full delivery. A RabbitMQ publish that
never got a channel is counted as a resend that may have duplicated. `KinesisSink` drops every
record above 1 MiB even on a stream configured for 10 MiB. And one bad value in a `ClickHouseSink`
column costs every event in its insert chunk.

Andrew ruled on four of them on 2026-11-30 (`docs/audits/2026-11-30-section-12-triage.md` §2,
rulings Q6, Q7, Q8 and Q14), and the triage page groups all seven as its Spec G. The other three
(#60, #23 and #1) carry their own closers in §12. This spec builds each closer, rewrites every
decision, invariant sentence, README sentence, docstring and test pin each one reaches, and moves
each item under §12's *Resolved*.

The items, by their bold headlines in §12 (the `#` is the triage page's label, not a §12 number):

1. *Whether a full client queue is retried* (#52, ruling Q6) — FR-001.
2. *A FIFO group waits behind a message that will never be resent* (#65, ruling Q8) — FR-002.
3. *An injected autocommit connection breaks the database sinks' all-or-nothing write* (#53,
   ruling Q7) — FR-003.
4. *Reply shapes beside decision A's still read as full delivery* (#58, ruling Q14) — FR-004.
5. *A `RabbitMQSink` publish whose channel never opened is counted as a resend that may have
   landed* (#60) — FR-005.
6. *`KinesisSink`'s limits predate Kinesis's 10 MiB records* (#23) — FR-006.
7. *One value `ClickHouseSink`'s typed columns refuse costs its whole insert chunk* (#1) — FR-007.

## Scope

### In Scope

- FR-001: `KafkaSink`'s `BufferError` from `produce()` and `GooglePubSubSink`'s
  `FlowControlLimitError` read `RETRYABLE` in every round, so a full client queue is resent after
  the engine's backoff (Q6).
- FR-002: `_fifo.block` blocks a FIFO group only behind a sent entry whose fate is `RETRYABLE`, on
  `SQSSink` and `SNSSink` (Q8).
- FR-003: `PostgresSink` and `SQLiteSink` make each write all-or-nothing on an injected autocommit
  connection, by a per-mode mechanism this spec fixes (Q7).
- FR-004: an empty per-record array for a non-empty chunk is unadjudicated on the positional reader
  (`KinesisSink`, `FirehoseSink`) and the `_bulk` reader (`ElasticsearchSink`, `OpenSearchSink`)
  (Q14).
- FR-005: a raise while `RabbitMQSink` gets its channel reads as not landed.
- FR-006: `KinesisSink` gains `max_record_bytes`. Its default request budget stays 5 MiB, and only
  a record limit above 5 MiB raises the budget with it.
- FR-007: `ClickHouseSink` binds or repairs a value its typed columns refuse, and a hostile-value
  corpus runs one bad event per kind through every column-projecting sink, derived from the code.
- Every site the items reach — the list under *Sites each item reaches* — is rewritten or
  re-pointed in the FR that changes it, and each decision rewrite is a dated History entry.
- At completion, each of the seven items moves to §12's `### Resolved` by §12's own convention, as
  SPEC-111 moved its five: in `### Open` the headline is struck and followed by
  `→ **closed by SPEC-113**; struck and moved under *Resolved*`, and under `### Resolved` the full
  item appears with its headline struck and `→ **closed by SPEC-113** (<date>):` and what closed it.
- At completion, one new §12 item is filed for the short-array replies FR-004 leaves (Phase 5).
- Seven FRs, under the eight-FR line. The seven share no code path beyond `sinks/`, and Andrew's
  triage grouped them as one spec; each FR is one item, so a reviewer reads them independently.

### Out of Scope

- **A short per-record array and `{"items": [{}]}`.** A Kinesis or Firehose reply whose array has
  fewer entries than records sent, with a `0` or absent count (for example
  `{"FailedRecordCount": 0, "Records": [{}]}` for three records), and a `_bulk` object whose
  `items` holds fewer entries than events sent with no truthy `errors`, also read all `ACCEPTED`
  today (measured at `b52cd38e`). Ruling Q14 names only an empty array, so this spec leaves both
  readings unchanged and files them as one new §12 item (Phase 5).
- **Any Kafka `produce()` raise other than `BufferError`,** such as a serialization fault or a
  `KafkaException`. It keeps today's reading: `DROPPED` and counted in `rejected` beside a hand-off
  that worked, `RETRYABLE` in a round where nothing was produced. Any Pub/Sub error other than
  `FlowControlLimitError` also keeps today's reading.
- **`FirehoseSink`'s caps.** Its 1,000 KiB record and 4 MiB request limits still match its
  `PutRecordBatch` page, which says they cannot be changed. It gains no argument.
- **`NATSSink`.** Its §12 items belong to another spec of this arc (the triage page's Spec H).
- **The lifecycle modules** `src/log_foundry/_lifecycle.py`, `config.py`, `worker.py` and
  `__init__.py`, which another spec of this arc changes. No FR here needs them: every change is
  under `src/log_foundry/sinks/`.
- **A `PostgresSink` autocommit connection the caller left inside an explicit transaction.** On
  such a connection psycopg's `transaction()` opens a savepoint instead of `BEGIN`, so the round's
  rows commit only when the caller's transaction does. This spec takes psycopg's behaviour as it
  stands and builds nothing for it.
- **A connection that reports `autocommit` but has no psycopg 3 `transaction()`.** The `postgres`
  extra is `psycopg>=3.1`, which always has it. On any other object, the call raises
  `AttributeError` inside the round and is a final error, like any other non-psycopg raise.
- **A `ClickHouseSink` table the caller provisioned** (`create_table=False`) with column types
  other than the ones `create_table` writes. FR-007's rule is written for those types.
- **`ElasticsearchSink`'s §12 item on `items` with no truthy `errors`** (*`ElasticsearchSink`
  reads a `2xx` object with `items` and no truthy `errors` as success, unverified*). FR-004 takes
  the empty array out of that item's residue and leaves the item open, still deferred to the Astra
  `_bulk` profile spec.
- **The release's version number.** FR-006 adds a constructor argument, which is a minor-version
  addition under semantic versioning. The number is Andrew's call when the release is tagged.
- **Kafka's per-key order across a resend.** A message resent after a full queue lands after
  later messages of its key that were produced in its first round. The sink-delivery decision
  *A sink round resends only what failed* already forbids any sink but the FIFO ones from holding
  an event back for order, so this is the resend Q6 asks for, not a new trade. FR-001 states the
  cost in the decision it rewrites.

---

## Functional Requirements

### FR-001: A full client queue is resent after a backoff

#### Description:

Ruling Q6: a full client queue is transient. Today `KafkaSink` reads a `produce()` that raises
`BufferError`, in a round where another message was produced, as `DROPPED`: it is counted in
`rejected` and named once the run settles, and it is never retried. Measured with
`docs/audits/2026-11-14-probes/sinks/probe_misc.py` case 4: 10 of 25 landed, `dropped=15`, 15
lines. `GooglePubSubSink` reads `FlowControlLimitError`, set on a future the client never sent, as
`REJECTED`. Measured with a fake client whose flow controller fills after 10 of 25: `failed=15`
with 15 lines, and with no capacity at all `SinkDeliveryError` and `failed=25`.

After this FR both are `RETRYABLE` in every round, paired with a `When.LAST` line, so the engine
resends them after its backoff and the line appears only if no later round lands them. For Kafka,
this applies in a round where other messages were produced as well as in one where none were.
`GooglePubSubSink` reads `FlowControlLimitError` the same way whether it arrives on a future or is
raised by `publish()`, since both are the same full-queue signal (invariant 6). google-cloud-pubsub
itself never raises it from `publish()`: it returns a failed future
(`publisher/client.py:411-424`), so the raised form covers only a wrapper or a fake. Nothing else
changes: any other `produce()` raise and any other Pub/Sub error keep today's reading.

A resend of a message the client never sent did not reach the destination, so it counts nothing in
`resent`. A message still refused when the engine's rounds run out ends `RETRYABLE` and is counted
once in `failed`, as any other exhausted event is.

#### Acceptance Criteria:

- [ ] A `KafkaSink` round in which some messages are produced and others raise `BufferError`
      gives each refused message `RETRYABLE`. When the next round produces it, `losses()` and
      `rejected` stay at 0 and stderr has no line for it (invariants 2 and 6).
- [ ] A `GooglePubSubSink` future carrying `FlowControlLimitError`, and a `publish()` that raises
      one, give the message `RETRYABLE`. When the next round publishes it, `losses()` is all zeros
      and no `publish refused` line is written (invariants 2 and 6).
- [ ] On either sink, a message refused for a full queue in every round of the budget is counted
      once in `failed`, with one line naming the refusal's type, and nowhere in `rejected` or
      `dropped`. A batch of nothing else fails as a run, so `flush()` reads false (invariants 2
      and 7).
- [ ] On either sink, a full-queue resend leaves `resent` at 0 and writes no may-be-duplicated line
      (invariant 2).
- [ ] Unchanged: a Kafka `produce()` raising anything but `BufferError` beside a produced message
      is `DROPPED`, counted in `rejected` and named when the run settles. A Pub/Sub
      `InvalidArgument` is `REJECTED`. Existing tests hold both, run with a non-`BufferError`
      refusal where they used `BufferError` (invariant 2).
- [ ] The sites listed under *Sites of FR-001* say what this FR built. The
      sink-delivery decision *A delivery report is `REJECTED` only when no attempt could have
      written the event* has its fence and its full-client-queue paragraph rewritten, with a dated
      History entry. That paragraph names the per-key order cost. Invariant 6's *known difference*
      is struck, with a superseded marker naming SPEC-113 (invariant 6).

### FR-002: A FIFO group waits only behind a message that will be resent

#### Description:

Ruling Q8: an SQS or SNS FIFO group is blocked only behind a message whose fate is `RETRYABLE`.
`_fifo.block` (`sinks/_fifo.py:546` at `b52cd38e`) blocks a group whenever a sent entry is
`not ACCEPTED and count < limit`. That includes a sender fault (`REJECTED`) and an unadjudicated
entry (`UNKNOWN`), and neither is ever resent.

Measured with twelve events of one group, where the first call carries entries 0 to 9 and the
second carries 10 and 11. When entry 0 is a sender fault, `run_delivery(decline=lambda d: True)`
makes one call of 10 and counts `failed=3`, with the line
`SQSSink, 0 attempt(s), held behind an earlier message of its FIFO group` for 2. Without a decline,
it costs a second round after a backoff. An unreadable reply (`{"Failed": "not a list"}`) does the
same, and `SNSSink` is identical.

After this FR, `block` blocks a group only when the sent entry's fate `is Outcome.RETRYABLE` and its
sends are under the limit. `hold` is unchanged, because its own second clause already concerns an
entry that is being resent.

#### Acceptance Criteria:

- [ ] On `SQSSink` and `SNSSink` FIFO, under `run_delivery(decline=lambda d: True)`, with entry 0
      of a twelve-event group answered as a sender fault, both calls go out in the first round.
      Only entry 0 is counted in `failed`, and no `held behind` line is written (invariants 2
      and 6).
- [ ] The same, with the first call's reply unreadable: both calls go out in one round, and only
      the ten `UNKNOWN` entries are counted. No `held behind` line is written (invariants 2 and 6).
- [ ] With no decline, each of the two cases above makes exactly two calls, both in round one, and
      the engine waits no backoff (invariant 2).
- [ ] Unchanged: an entry whose fate is `RETRYABLE` still holds its group's later messages, and in
      the last round nothing is held. The existing FIFO hold tests in
      `tests/test_sinks_queue_engine.py` and `tests/test_sinks_sns_fifo.py` pass unchanged
      (invariant 2).
- [ ] The sites listed under *Sites of FR-002* say what this FR built. Both decisions,
      *A sink round resends only what failed, and an SQS FIFO group keeps its order* and *A FIFO
      message group is a trace, not the process*, are rewritten with dated History entries, and
      neither says "neither landed nor used" (invariant 6).

### FR-003: A database write is all-or-nothing on an autocommit connection too

#### Description:

Ruling Q7: the database sinks make each write all-or-nothing on an injected autocommit connection,
and the caller changes nothing. The test is an equality. For the same failure, an autocommit
connection's observable must equal a non-autocommit connection's, and a non-autocommit
connection's observable must equal today's. The observable is the rows written, `losses()` and the
stderr lines.

**Before (measured at `b52cd38e`).** The `PostgresSink` measurement used a psycopg-shaped fake,
25 events and `chunk_size=10`, with chunk 2 of 3 raising once:

| chunk 2 raises | non-autocommit (today) | autocommit (today) |
|---|---|---|
| `ConnectionError` | 25 rows | 35 rows, 10 duplicated, `resent=25`, one may-be-duplicated line |
| `SerializationFailure` 40001 | 25 rows | 35 rows, 10 duplicated, `resent=0`, no line |
| `TooManyConnections` 53300 | 25 rows | 35 rows, 10 duplicated, `resent=0`, no line |
| `AdminShutdown` 57P01 | 25 rows | 35 rows, 10 duplicated, `resent=25`, one line |
| `CheckViolation` 23514 (final) | 0 rows, `failed=25`, raised | 10 rows, `failed=25`, raised |
| `RuntimeError` (final) | 0 rows, `failed=25`, raised | 10 rows, `failed=25`, raised |

The SQLite measurement went through the real worker: 27 events in one batch, with the caller's
`CHECK` refusing one. A legacy-default connection wrote 0 rows. A connection with
`isolation_level=None`, or with Python 3.12's `autocommit=True`, wrote 72 rows, 18 distinct events
four times each. All three counted the same `failed`.

**The per-mode mechanism is fixed here; the Data Model section gives it in code.**

- `PostgresSink`, connection not in autocommit (`_in_autocommit` false): the code stays as it is,
  with its implicit transaction, one `commit()` after every chunk, `_rollback()` on a raise, and
  `reached` set only by a raise from `commit()`.
- `PostgresSink`, autocommit connection: the round's chunks run inside one
  `with self._conn.transaction():` block, and the sink never calls `commit()`. On an idle
  connection psycopg issues `BEGIN`, then `COMMIT` or `ROLLBACK` when the block exits. Psycopg
  refuses a `commit()` inside the block, so this replaces the explicit commit rather than wrapping
  it. `sending` becomes true after the last chunk, inside the block, so a raise from the block's
  exit, which is the `COMMIT`, is read as today's commit stage. A raise from a statement inside the
  block is read as a statement raise, `reached=False`. On any raise, the sink calls
  `self._rollback()` once the block has exited, as the non-autocommit path does. When the backend
  is gone, the block's exit writes nothing: psycopg 3.3.9's `Transaction.__exit__` runs no exit
  step while `pgconn.status` is not `OK` (`psycopg/transaction.py:281-286`), measured against real
  PostgreSQL 17 with the backend killed mid-round. Only a `ROLLBACK` that fails while the status is
  still `OK` reaches psycopg's own `logger.warning("error ignored in rollback ...")`. Then
  `_rollback()` (`postgres.py:735-738`) raises `OperationalError` on both paths and writes
  `absorbed a failure while PostgresSink.rollback (OperationalError)`. Calling it keeps that line
  on both paths. On an idle
  connection it does nothing, because psycopg's `_rollback_gen` returns early there. The result
  carries the statement's error, or the `COMMIT`'s, never the rollback's.
- `SQLiteSink`, `in_transaction` true (Python 3.12's `autocommit=False`, or a transaction the
  caller left open): the code stays `with self._conn: executemany(...)`, except on a connection
  whose `autocommit` is exactly `True` (Python 3.12's `autocommit=True` inside the caller's own
  `BEGIN`). There `with conn` neither commits nor rolls back, so the sink runs the insert inside
  `SAVEPOINT log_foundry` and `RELEASE log_foundry`; on a raise, while a transaction is still open,
  it runs `ROLLBACK TO log_foundry` and `RELEASE log_foundry`, absorbing an `sqlite3.Error` from
  them with the same line as the `ROLLBACK` below, and the original error propagates. The batch is
  undone alone, and the caller's transaction and rows are left as the caller had them.
- `SQLiteSink`, `in_transaction` false (the legacy default, `isolation_level=None`, or
  `autocommit=True`): the sink executes `BEGIN`, then `executemany`, then the SQL statement
  `COMMIT`. The `BEGIN` carries a legacy connection's `isolation_level` when it is `DEFERRED`,
  `IMMEDIATE` or `EXCLUSIVE`, the lock mode `with conn` honoured; any other value is a plain
  `BEGIN`. On a raise, if `in_transaction` is true it executes the SQL statement `ROLLBACK`; an
  `sqlite3.Error` from it is absorbed with the line `absorbed a failure while SQLiteSink.rollback
  (<Type>)`, as `PostgresSink._rollback` writes its own, and the original error propagates. Only an
  `in_transaction` that is exactly `False` takes this path: a connection whose attribute is
  missing, raises or holds anything else is written through `with self._conn`, as today. The sink
  never relies on
  `conn.rollback()` or `with conn` here, because both do nothing under `autocommit=True`, and
  `BEGIN` raises inside a transaction that is already open.

After this FR, `_in_autocommit` only chooses the Postgres path. The autocommit arm of `reached` is
gone, so `_state_may_have_landed` reads only a raise at the commit stage.

#### Acceptance Criteria:

- [ ] For each of the six `PostgresSink` failures in the table, an autocommit connection ends with
      the same rows, `losses()` and stderr lines as a non-autocommit connection. The fake applies
      rows only at `COMMIT`. Its `rollback()` raises once the connection is broken, so the
      `absorbed ... PostgresSink.rollback` line is part of the comparison (invariants 2, 6 and 7).
- [ ] A non-autocommit `PostgresSink` connection ends each of the six failures as the table's
      non-autocommit column says. The sink calls `commit()` on it and never `transaction()`
      (invariant 6).
- [ ] On an autocommit `PostgresSink` connection, a raise from the transaction block's exit with
      SQLSTATE `08006` counts the round in `resent`, and with `40001` it does not. A raise from a
      statement inside the block counts nothing in `resent`, whatever its SQLSTATE.
      `tests/test_resend_marks.py::test_postgres_marks_by_where_and_sqlstate` holds both
      (invariant 2).
- [ ] Against the integration suite's real PostgreSQL, an autocommit connection whose table's
      `CHECK` refuses a row in chunk 2 of 3 ends with 0 rows and `failed` equal to the batch size,
      as a non-autocommit connection does (invariants 2 and 7).
- [ ] For a real `sqlite3` connection in each of the four modes (legacy default,
      `isolation_level=None`, `autocommit=True`, `autocommit=False`), driven through the worker
      with one row refused by a `CHECK`, every mode writes 0 rows and ends with the same `losses()`
      and stderr lines as the legacy default. On a batch with no refusal, every mode writes every
      row and leaves `in_transaction` false, except `autocommit=False`, which is always in a
      transaction (invariants 2 and 6).
- [ ] A legacy-default `sqlite3` connection the caller left inside an open transaction is written
      through `with self._conn`, as today, and its insert succeeds (invariant 6).
- [ ] The conformance pins `autocommit-postgres` and `autocommit-sqlite` are removed from
      `tests/conformance_pins.py`, with `_FINDING_15` and the PINS docstring's count. Neither row
      reads `duplicate` any more: `PostgresSink[autocommit]-autocommit` is green, and
      `SQLiteSink[autocommit]-autocommit` reads `lost-but-held`, the verdict every `SQLiteSink`
      row with a raising driver reads, so it joins the departure `sqlite-failed-before-raise`
      (invariant 2's *`SQLiteSink` adds to `failed` before it raises*, which stays).
      `test_a_check_removed_from_judge_frees_the_row_it_holds`'s `duplicate` case is re-pointed
      at `CallbackSink-taken-then-raised`, a shipped row whose departure
      (*callable-raises-after-keeping*) still reads `duplicate`. The register's totals in
      `test_the_register_holds_the_totals_of_fr_004` move with the two pins (invariant 2).
- [ ] The sites listed under *Sites of FR-003* say what this FR built. The sink-delivery
      decision *A resend after a send that may have landed is counted* has its `PostgresSink` row
      rewritten, with a dated History entry. §12's *Resolved* entry says Q7 superseded the item's
      own closer, which was to refuse autocommit or record an exception (invariant 7).

### FR-004: A reply whose per-record array is empty adjudicates none of a non-empty chunk

#### Description:

Ruling Q14 extends decision A to an empty per-record array for a non-empty chunk, on both readers.
On the positional reader, `settle_positional` passes `absent=raw is None`
(`sinks/_rounds.py:589`), so an empty array falls through to `_batch._adjudicate_counted`. There an
absent or `0` count with nothing coded is delivered. On the `_bulk` reader, `{"items": []}` passes
`elasticsearch.py:193`'s test for neither key and reads all `ACCEPTED` at `:195-196`.

Measured at `b52cd38e` with a 3-event chunk: Kinesis `{"Records": []}` and
`{"FailedRecordCount": 0, "Records": []}` each gave `accepted=3` with nothing counted. Firehose's
`RequestResponses` and `FailedPutCount` gave the same. Elasticsearch `{"items": []}` and
`{"errors": false, "items": []}` gave `accepted=3`.

After this FR, an empty array for a non-empty chunk is unadjudicated, whatever the failed count or
`errors` beside it. `adjudicate_positional` gains a keyword `empty: bool = False`, which is true
when the reply's per-record value is a list with no entries. With `empty` true and records sent, the
chunk is unadjudicated before any count is read. `settle_positional` passes it. A direct caller that
leaves it out keeps SPEC-070's reading, as `absent` does. That is why the `(0, [])` and
`(ABSENT, [])` rows of `tests/test_sinks_batch.py` stand: they call `adjudicate_positional` without
the keyword. On the `_bulk` side, `_outcomes` sends an object whose `items` is a list with no
entries to `_unadjudicated` when events were sent. This check runs before the `errors` test.

#### Acceptance Criteria:

- [ ] For `KinesisSink` and `FirehoseSink`, a 3-record chunk answered `{"<array>": []}` or
      `{"<count>": 0, "<array>": []}` makes all three records `UNKNOWN`. They are counted on
      `dropped_unadjudicated`, written in one unadjudicated line and never resent (invariants 2, 6
      and 7).
- [ ] For `ElasticsearchSink` and `OpenSearchSink`, a 3-event chunk answered `{"items": []}` or
      `{"errors": false, "items": []}` is counted on `dropped_unadjudicated`, written in one line
      and never resent. `flush()` stays truthy, as for decision A's shapes (invariants 2, 6 and 7).
- [ ] Unchanged readings: `{"FailedRecordCount": 0}` with no array is delivered, `{"errors": false}`
      is success, `{"errors": true, "items": []}` is unadjudicated as before, and a short array is
      read as today (Out of Scope). `adjudicate_positional([], [], failed_count=ABSENT,
      empty=True)` leaves nothing unadjudicated (invariant 2).
- [ ] The `"empty-items"` row of `tests/test_sinks_elasticsearch.py`'s success-unverified table
      leaves it for a test of the unadjudicated reading, and the table gains a `short-items` row
      pinning the short array as it reads today. In `tests/test_http_rounds.py`,
      `("ElasticsearchSink", "ok")` keeps its success reading with a body that names every event,
      and the empty-`items` body moves to a new `("ElasticsearchSink", "empty-items")` row read
      as unadjudicated. `test_no_errors_flag_skips_item_parsing`, which sends `{"errors": False, "items":
      []}` today, is changed to a non-empty `items`, so it still tests what its name says
      (invariant 2).
- [ ] The sites listed under *Sites of FR-004* say what this FR built. Decision A's
      fence and body name the empty array, and its Astra **Do NOT** line forbids routing only a
      non-empty `items` to unadjudicated for want of `errors`, with a dated History entry. §12's
      `ElasticsearchSink` item stays open, and its residue no longer includes the empty array
      (invariant 7).

### FR-005: A RabbitMQ publish whose channel never opened is not a resend

#### Description:

`RabbitMQSink._publish` reads a raise from `_active_channel()` with
`reached=self._may_have_landed(err)` (`sinks/rabbitmq.py:536` at `b52cd38e`). `_active_channel()`
covers connecting (for an owned connection), `connection.channel()` and `confirm_delivery()`.
Nothing has been published when any of them raises. Today a `StreamLostError` there marks the event
as possibly landed, so its resend counts in `resent` with a line. Measured on a borrowed fake
connection, one event: the first `channel()` raising `StreamLostError` gives one publish in all and
`SinkLosses(resent=1)` with one line, with `confirm` off and on. The first `confirm_delivery()`
raising gives the same.

After this FR, any raise from `_active_channel()` reads `reached=False`, as `SocketTransport` reads a
frame whose connection never opened. Whether it is retryable is unchanged.

#### Acceptance Criteria:

- [ ] A borrowed connection whose first `channel()` raises `StreamLostError` delivers the event on
      the next round. The sink publishes once, `losses()` is all zeros and stderr has no resend
      line, with `confirm=False` and with `confirm=True` (invariants 2 and 6).
- [ ] The same holds when the first `confirm_delivery()` raises `StreamLostError` with
      `confirm=True` (invariant 2).
- [ ] Unchanged: a `basic_publish` raising `StreamLostError` is still marked and counted in
      `resent`, which `tests/test_resend_marks.py::test_rabbitmq_marks_an_unconfirmed_publish_by_class`
      holds (invariant 2).
- [ ] The sites listed under *Sites of FR-005* say what this FR built. The resend
      decision's `RabbitMQSink` row puts every raise while getting the channel in its *Not marked*
      column, with a dated History entry (invariant 6).

### FR-006: `KinesisSink` takes a record limit up to 10 MiB, and a request fits its largest record

#### Description:

`KinesisSink` caps a record at 1 MiB and a `PutRecords` request at 5 MiB, as class attributes
(`sinks/kinesis.py:65-66`), with no argument. The `PutRecords` page, read on 2026-11-30, says: "Each
record in the request can be as large as 10 MiB, up to a limit of 10 MiB for the entire request,
including partition keys". `UpdateMaxRecordSize` puts a stream's record limit "between 1024 and
10240 KiB", and *Handle large records* sets the default for a stream at 1 MiB. None of this has
been measured against a stream.

This FR copies SPEC-096's `max_message_bytes` on `SQSSink` and `SNSSink`:

- `max_record_bytes: int | None = None` is keyword-only and comes after `max_retries`, so every 1.x
  call binds as before. It is stored as `self.max_record_bytes`.
- In `__init__`, before any client is built, it is read through `exact_int` (`TypeError`) and
  refused with `ValueError` outside 1,048,576 to 10,485,760 bytes. The message is
  `"KinesisSink max_record_bytes must be from 1048576 to 10485760 bytes, got <n>"`, with `<n>`
  rendered by `sanitize._int_text`. The judgement is written in `__init__` itself, as SPEC-096's is.
- `MAX_REQUEST_BYTES` keeps 5,242,880, `MAX_RECORD_BYTES` keeps 1,048,576, and `MAX_RECORDS`
  keeps 500.
- Each run reads its limits once and keeps them in the run's notes for every round, as `SQSSink`
  does. The record limit is `max_record_bytes` when it is not `None`, else `MAX_RECORD_BYTES` read
  through `self`, capped at 10,485,760. The request budget is the larger of `MAX_REQUEST_BYTES`
  and that record limit, capped at 10,485,760. So every accepted record fits one request, a default
  caller's requests are what they are today, and a caller who raises the record limit past 5 MiB
  gets a request budget equal to it, within the 10 MiB `PutRecords` documents.

**Why the default request budget stays 5 MiB.** This is §12's "kept with its reason". The 10 MiB
request figure comes from a page nobody has measured against a stream. If the service still refused
a request over 5 MiB, `aws_retryable` (`kinesis.py:390`) would read the refusal as final, and a
whole chunk of up to 10 MiB would fail at once for every default caller. The decision this FR
rewrites asks that a whole-call refusal be weighed before a default moves. Raising the budget only
for a caller who has raised the record limit puts that risk on the caller who configured a
large-record stream, and no one else.
- A record is charged its data plus its partition key's UTF-8 bytes, as today, and one above the
  run's record limit is dropped and counted in `dropped_oversized`. Its line names the run's record
  limit, not the class attribute.

`FirehoseSink` is unchanged.

#### Acceptance Criteria:

- [ ] `KinesisSink("s", client=c)` behaves as today: requests are cut at 5,242,880 bytes, and a
      record of 1,048,576 bytes with its key is sent while one of 1,048,577 is dropped, with the
      line naming `1048576` (invariant 2).
- [ ] With `max_record_bytes=10_485_760`, a record of exactly 10,485,760 bytes with its key is sent,
      alone in its request, and one of 10,485,761 is dropped and counted in `dropped_oversized`,
      with a line naming `10485760` (invariant 2).
- [ ] `max_record_bytes` of 1,048,575, 10,485,761, `-1` or `0` raises `ValueError`, and
      `"1048576"` or `1.5e6` raises `TypeError`. In both cases the raise comes before the client
      is built, which `tests/test_numeric_doors.py` holds as it does for
      SPEC-096 (invariant 13).
- [ ] With `max_record_bytes=6 * 1024 * 1024`, requests are cut at 6,291,456 bytes, partition keys
      included. With `max_record_bytes=2 * 1024 * 1024`, they are cut at 5,242,880. No request the
      sink sends sums above 10,485,760, and an instance whose `MAX_REQUEST_BYTES` is set below its
      record limit cuts requests at the record limit, so every accepted record fits one request
      (invariant 2).
- [ ] The signature is `KinesisSink(stream_name, *, client=None, partition_key_field="trace_id",
      max_retries=3, max_record_bytes=None)`. `tests/typed_consumer/accepts.py`, the `PARAMETERS`
      and `NEUTRAL` rosters in `tests/conformance_classes.py`, and every derived roster that names
      the new parameter pass. No existing name is removed (invariant 10).
- [ ] The sites listed under *Sites of FR-006* say what this FR built. The sink-delivery
      decision *A destination limit the caller can configure is a constructor argument* names
      `KinesisSink` in its fence and body, with a dated History entry. The body gives the request
      rule and why the default stays 5 MiB, and its sentence that Kinesis's limits are open in §12
      is gone (invariant 10).

### FR-007: One value `ClickHouseSink`'s typed columns refuse costs only that value

#### Description:

`ClickHouseSink._row` (`sinks/clickhouse.py:416-431`) passes each projected value to the client as
the event holds it, with no rule for the column types `create_table` provisions: seven
`Nullable(String)` columns and `Nullable(Float64)` for `duration_ms`. Client-side, measured at
`b52cd38e` against clickhouse-connect 1.4.2:

- a `String` column refuses every value that is neither a `str` nor `None` (`AttributeError`), and
  a lone surrogate (`UnicodeEncodeError`);
- `Float64` refuses `'abc'` (`ValueError`), a `list` and a `dict` (`TypeError`), and accepts `'1.5'`.

At `1545113c` the event-assembly decision measured, against ClickHouse 24, a refusal failing the
chunk's one `insert`: every event in the chunk is counted in `failed`.

**The rule.** It goes in two new helpers in `sinks/_encode.py`, beside `column_value`, and `_row`
applies them by `_COLUMN_TYPES`. As in `SQLiteSink._row`, the event column (`json.dumps(event)`) is
built first, so an event that is not JSON is dropped before any column is read.

- A `Nullable(String)` column gets `text_column_value(value)`:
  - `None` binds as `None`.
  - A `str`, read by exact type through the unbound accessor, binds as an exact `str` if it
    encodes as UTF-8. If it does not (a lone surrogate, or a surrogate pair held as two code
    points), it raises `UnicodeEncodeError`, and the encode step drops that event alone, counted
    and announced, as `column_value` does for SQLite and PostgreSQL.
  - Anything else (`int`, `bool`, `float`, a container) binds as `json.dumps(value)`, the JSON text
    the event column already holds for it.
- `duration_ms`'s `Nullable(Float64)` gets `float_column_value(value)`:
  - `None` binds as `None`.
  - A `float` binds as `float.__float__(value)`, including NaN and the infinities, which `Float64`
    stores.
  - An `int`, `bool` included and read through `int.__int__`, binds as its `float`, or as `None`
    when that conversion overflows.
  - Anything else binds as `None`, `str` included. A numeric `str` also binds as `None`, so the rule
    does not depend on the driver's own parsing (the decision's *Andrew chose this on 2026-11-13
    over a rule predicting which lists psycopg adapts* applies here too).

**What marks a repair: nothing.** The event column still holds the original value, so the event is
unchanged and carries no `truncated`, and nothing is counted or announced. This is the shared rule
of *A projected column the driver cannot bind is bound as its JSON text* (the event-assembly
decision): the column is a filter beside the record, not the record.

**The hostile-value corpus.** One shared module, `tests/column_corpus.py`, holds the kinds, the
roster of column-projecting sinks and each sink's expected outcome per kind. Both the unit suite
and `tests/integration/` import it. The kinds are:

- a `dict` and a mixed `list`;
- a ragged `list` and a `list` holding a `dict`;
- an in-range `int`, an `int` outside signed 64-bit (`2**70`) and a `bool`;
- a finite `float` and NaN;
- a lone surrogate and a surrogate pair held as two code points;
- a non-numeric `str` and a numeric `str`.

For each sink, each kind and each of the sink's projected columns, the corpus delivers one chunk
holding a good event, the bad event and another good event, through a direct `emit`. It asserts
that both good events land as rows with nothing counted for them. The bad event either lands, or is
dropped alone with one count and one line, as the expected-outcome table says.

The table has two outcomes:

- **Dropped alone.** On every sink, a surrogate kind in a text column. On `PostgresSink`, NaN,
  which its JSONB refuses.
- **Lands.** Everything else, including a surrogate kind in `duration_ms`, which binds as `None`.

The spec review measured `PostgresSink` and `SQLiteSink` against every kind in every projected
column. Each kind either lands or is dropped alone, and on `PostgresSink` only NaN, the lone
surrogate and the pair held as two code points are dropped. So the corpus asks no change of either
sink. It holds their outcomes in place.

The roster is derived from the code. It is every module under `src/log_foundry/sinks/` that binds a
module-level `_COLUMNS`, read by AST. A unit test fails when the corpus's roster differs from the
derived set, or when the derived set lacks `clickhouse`, `postgres` and `sqlite`. That floor
assertion keeps a rename from shrinking the guard silently. `ClickHouseSink` and `PostgresSink` run
in `tests/integration/` against the real services (CI's `integration.yml` runs it on sink PRs),
and `SQLiteSink` runs in the unit suite.

#### Acceptance Criteria:

- [ ] `text_column_value` and `float_column_value` return what the rule above says for every corpus
      kind, `None` and a hostile `str` and `float` subclass, each returning an exact builtin
      (invariant 8).
- [ ] Against the integration suite's real ClickHouse, a chunk of four events, one carrying a
      `dict` in `function` and `'abc'` in `duration_ms`, lands four rows. The bad event's
      `function` reads its JSON text and its `duration_ms` reads `NULL`, and `losses()` is all
      zeros (invariants 2, 7 and 8).
- [ ] On ClickHouse, a lone surrogate in a `String` column drops that event alone: `dropped` is 1
      with one line, and the chunk's other events land (invariants 2 and 7).
- [ ] The corpus passes for every sink in the derived roster, against real ClickHouse and
      PostgreSQL and in-process `sqlite3`, with every outcome matching the expected-outcome table
      (invariants 2, 7 and 8).
- [ ] The roster test fails if a module under `src/log_foundry/sinks/` binds `_COLUMNS` and is not
      in the corpus, and fails if the derived set lacks any of the three sinks it holds today.
      Planting a fourth `_COLUMNS` module turns it red, and that mutation is run once (invariant 8).
- [ ] `MODULE_FLOORS` in `tests/integration/conftest.py` rises for `test_clickhouse` and
      `test_postgres` to the counts those modules then ship (invariant 2).
- [ ] The sites listed under *Sites of FR-007* say what this FR built. The event-assembly
      decision *A destination's refusal is repaired at the sink* names `ClickHouseSink`'s rule in
      its fence and body and drops "Out until after 1.3.1", with a dated History entry. Invariant
      8's `ClickHouseSink` exception is struck, with a superseded marker naming SPEC-113
      (invariant 8).

**Criteria that need the real services.** FR-003's real-PostgreSQL criterion, and FR-007's
criteria on real ClickHouse, on the corpus against real ClickHouse and PostgreSQL, and on
`MODULE_FLOORS`, run only in `tests/integration/`. `integration.yml` is not a required check, so
each one settles locally against the integration services (Docker is available) before the push.
Each is also named in the PR body as owed until the PR's integration run is green, and the PR does
not merge before then.

---

## Sites each item reaches

The triage page requires the full set, derived by sweep, to travel with the spec. Line numbers are
at `b52cd38e`. Each FR's last criterion holds its list. "Stays" marks a site the sweep found that
still reads true after the FR, so it is checked and left alone.

### Sites of FR-001 (#52, Q6)

- **Decisions:** `docs/decisions/sink-delivery/a-delivery-report-is-rejected-only-when-no-attempt-could-have-written-the-event.md`:
  its fence (`:4`, "`FlowControlLimitError`"), `:32-38` ("`FlowControlLimitError` is set on a
  future the client never sent") and the full-client-queue paragraph `:51-55`. Stays:
  `a-client-buffered-sinks-round-waits-...md:44` (a refusal no attempt could have written is still
  `REJECTED`) and `a-raised-call-and-an-unadjudicated-reply-...md:51`.
- **Invariants:** invariant 2 `docs/invariants.md:125-128` ("a refused hand-off beside one that
  worked is `DROPPED`"); invariant 6 `:568-575`, the known difference.
- **Architecture:** §9 `docs/architecture.md:725-728`, the *Corrected 2026-11-20* sentence, which
  gets a superseded marker; §12 item `:2122-2133`; and SPEC-094's *Resolved* entry `:3450-3453`,
  which points at the open item *Whether a full client queue is retried* and is re-pointed at its
  *Resolved* entry once FR-001 closes it.
- **README:** `README.md:1128-1131` (`FlowControlLimitError` counted in `.failed`); `:1513`, the
  `sink.dropped` row's "a saturated buffer" remedy.
- **Docstrings:** `sinks/kafka.py:256-259` (`rejected`, "a full local queue"); `:514-518`
  (`_round`); `sinks/pubsub.py:85-88` (class); `:656-670` (`_is_definitive`) and its code at `:677`.
- **Tests:** `tests/test_kafka_report_wait.py:586`
  `test_a_refusal_beside_a_hand_off_is_counted_in_rejected_once_the_run_settles`;
  `tests/test_sinks_kafka.py:520`
  `test_an_overtaken_round_settles_what_it_produced_and_counts_its_refusal`;
  `tests/test_sink_losses.py:1128` `test_kafka_raises_only_when_every_produce_was_refused`; and
  `tests/test_sinks_refusal_deferral.py:96-97` (`_refusal`, Kafka's `BufferError`), which feeds
  `:157` and `:173`. Each moves to a non-`BufferError` refusal or to the new reading. The module
  docstring of `tests/test_pubsub_round_wait.py:5` changes too. No test asserts a
  `FlowControlLimitError` reading today. The driver stand-in tree already names the class
  (`tests/driver_standins.py:75`), and FR-001's new tests raise it through that stand-in.
  Re-run: the conformance gate's `KafkaSink` row (its double raises `BufferError` on `refuse`, `tests/conformance_doubles.py:2233-2256`)
  and `tests/sink_rigs.py:322-326`.

### Sites of FR-002 (#65, Q8)

- **Decisions:** `docs/decisions/sink-delivery/a-sink-round-resends-only-what-failed-and-an-sqs-fifo-group-keeps-its-order.md:9`
  ("has neither landed nor used up its `max_retries + 1` sends"), with its fence `:4` checked;
  `a-fifo-message-group-is-a-trace-not-the-process.md:4` (fence, "while an earlier one of its group
  has sends left") and `:7`.
- **Invariants:** none (`grep -n -i -E 'held behind|message group' docs/invariants.md` is empty).
- **Architecture:** §12 item `:2302-2315`.
- **README:** stays: `:1058-1060` ("still being retried" is already true under Q8).
- **Docstrings:** `sinks/_fifo.py:493-497` (`hold`, "neither landed nor used its sends"); `:530`
  (`block`'s summary) and its code `:546`; `:606-611` (`send_round`); `sinks/sns.py:374-378`
  (`_round`).
- **Tests:** no test holds a group behind a `REJECTED` or `UNKNOWN` entry today, so FR-002's tests
  are new. Stays: the retryable-hold tests in `tests/test_sinks_queue_engine.py` and
  `tests/test_sinks_sns_fifo.py`. Re-run: the conformance rows `SQSSink[fifo]` and `SNSSink[fifo]`.

### Sites of FR-003 (#53, Q7)

- **Decisions:** `docs/decisions/sink-delivery/a-resend-after-a-send-that-may-have-landed-is-counted-and-its-key-is-the-events-log-id.md:48`
  (the `PostgresSink` row, "and the same from any statement on an `autocommit` connection").
  Stays: `:91`.
- **Invariants:** none names autocommit. Stays: invariant 2 `:134-136` (`SQLiteSink` adds to
  `failed` before it raises).
- **Architecture:** §12 item `:2134-2143`, whose *Closed by* Q7 supersedes.
- **README:** `README.md:1602-1604` (a `PostgresSink` on an autocommit connection leaves a copy
  `resent` does not count).
- **Docstrings:** `sinks/postgres.py:95-108` (`_in_autocommit`); `:114` (`_state_may_have_landed`,
  "or under autocommit"); `:491-499` (`_insert_round`) and its code `:510-532`;
  `sinks/sqlite.py:293-296` (`emit`, "`with connection` opens a transaction"); `:396` (`_insert`)
  and its code `:409-412`; `:200-203` (the `connection` argument) gains the autocommit sentence.
- **Tests:** `tests/conformance_pins.py:88` (`_FINDING_15`), `:106-117` (both pins), and the PINS
  docstring `:119-120`; `tests/test_conformance_gate.py:844`, whose `duplicate` case is re-pointed
  at `CallbackSink-taken-then-raised` (the departure *callable-raises-after-keeping* still reads
  `duplicate`), and `:1118-1126` (`test_the_register_holds_the_totals_of_fr_004`: pinned rows 6 to
  4, the row total 233 to 235, pinned items 3 to 2, `len(cp.PINS)` 4 to 2, and its docstring);
  `tests/test_resend_marks.py:446-447`;
  the conformance doubles `tests/conformance_doubles.py:1238-1262` and `:1283ff` (`PGConnection`,
  which gains `transaction()`); and `:1415-1430` and `:1466-1486` (the SQLite proxy). Stays: the
  autocommit variants in `tests/conformance_classes.py:205-278`, which keep running the
  `autocommit` fault and now read green.

### Sites of FR-004 (#58, Q14)

- **Decisions:** `docs/decisions/sink-delivery/a-batch-reply-that-names-no-event-adjudicates-none-of-it.md`:
  its fence `:4`, `:32-38` (positional), `:40-47` (`_bulk`) and the **Do NOT** `:49-52`;
  `a-2xx-bulk-response-with-no-readable-verdict-is-counted-never-retried.md:4` (fence, "`errors`
  absent or false beside `items`") and `:31-37`;
  `a-positional-response-adjudicates-all-of-a-chunk-or-none-of-it.md:9`.
- **Invariants:** invariant 7 `docs/invariants.md:652-654` ("an object carrying neither `errors`
  nor `items`"). Stays: invariant 2 `:203-207`.
- **Architecture:** §12 item `:2199-2209`, and the open `ElasticsearchSink` item `:1260-1272`,
  whose residue is narrowed.
- **README:** `README.md:851` ("an object with `items` and no truthy `errors` is read as
  success"); `:957-958` (positional).
- **Docstrings:** `sinks/_batch.py:176-183` (`absent`, plus the new `empty`) and its code
  `:193-194`; `sinks/_rounds.py:532-537` (`settle_positional`) and `:589`;
  `sinks/elasticsearch.py:159-164` (`_outcomes`) and its code `:193-196`.
- **Tests:** `tests/test_sinks_elasticsearch.py:204` (`"empty-items"`, driving `:211`);
  `tests/test_http_rounds.py:1050` (`("ElasticsearchSink", "ok")`, oracle `:1097`);
  `tests/test_sinks_elasticsearch.py:49`. Stays (direct calls without `empty`):
  `tests/test_sinks_batch.py:138-140` and `:204`, and `tests/test_reply_names_no_event.py:211-218`.
  Stays: `tests/test_sink_losses.py:1027`, `tests/test_settlement_differential.py:276`, `:280`,
  `tests/test_sinks_kinesis.py:185` and `tests/test_sinks_firehose.py:178`.

### Sites of FR-005 (#60)

- **Decisions:** the resend decision's `RabbitMQSink` row `:47`. Stays: `:91` (its under-count list
  already names a channel that could not open).
- **Invariants:** none (`grep -n -i channel docs/invariants.md` is empty).
- **Architecture:** §12 item `:2223-2237`.
- **README:** none states the channel-open reading.
- **Docstrings:** `sinks/rabbitmq.py:499-500` and `:509-515` (`_publish`); `:568-580`
  (`_may_have_landed`, now read only for a publish).
- **Tests:** none pins today's reading, so FR-005's tests are new. Stays:
  `tests/test_resend_marks.py::test_rabbitmq_marks_an_unconfirmed_publish_by_class` and
  `tests/test_rabbitmq_confirm.py:411-431`.

### Sites of FR-006 (#23)

- **Decisions:** `docs/decisions/sink-delivery/a-destination-limit-the-caller-can-configure-is-a-constructor-argument-defaulting-to-the-1x-value-under-the-services-ceiling.md`,
  its fence `:4` and the **Do NOT**'s last sentence `:17`. Stays:
  `a-destinations-limit-is-found-by-halving-the-budget-not-the-chunk.md:7`.
- **Invariants:** none Kinesis-specific.
- **Architecture:** §12 item `:1433-1447`.
- **README:** `README.md:944-950` ("For `KinesisSink` and `FirehoseSink` that limit is the
  service's"); `:981` (the signature row).
- **Docstrings:** `sinks/kinesis.py:64-66` (the constants), `:44-45` (`dropped_oversized`),
  `:68-99` (`__init__`), the line text at `:370`, `:492` (`_record_size`, "the 5 MiB request
  limit"), and the class `Attributes:` (adds `max_record_bytes`).
- **Tests:** `tests/test_sinks_kinesis.py:1` (module docstring "500/5MB"); `:210-243`
  `test_the_request_budget_charges_the_partition_key_it_sends`; `:348`, `:366`;
  `tests/conformance_classes.py:490` and `:646`, and `tests/test_conformance_gate.py:150` (the
  parameter total, 176 to 177); a limit test in `tests/test_numeric_doors.py` beside `:441` (its
  `max_retries` table at `:161-165` needs no change); `tests/typed_consumer/accepts.py`;
  `tests/test_sinks_encode.py:841` (`LIMIT_GAINED`; `BASE_PUBLIC` stays as SPEC-069 found it).

### Sites of FR-007 (#1)

- **Decisions:** `docs/decisions/event-assembly/a-destinations-refusal-is-repaired-at-the-sink-and-marked-as-assembly-marks.md`,
  its fence `:4` and the *Out* sentence `:22`.
- **Invariants:** invariant 8 `docs/invariants.md:830-843` (*`ClickHouseSink` neither repairs nor
  drops alone ... Nothing guards this yet.*).
- **Architecture:** §12 item `:1073-1083`.
- **README:** `README.md:1961-1964` ("`ClickHouseSink` does not yet ... planned after 1.3.1").
- **Docstrings:** `sinks/clickhouse.py:416-431` (`_row`); `sinks/_encode.py:289-297`
  (`column_value`, which names the sinks that project columns).
- **Tests:** none pins today's chunk loss. Stays: `tests/test_sinks_db_engine.py:188-197` (a
  scripted `DataError`, not a bad value) and `tests/test_sinks_column_binding.py`. Real-service
  homes: `tests/integration/test_clickhouse.py` and `tests/integration/test_postgres.py`.

### Release notes (every FR)

`docs/release-notes/v1.3.2.md` is the pending notes file. Its line 3 says the release adds, removes
and renames nothing, and FR-006's argument makes that false. The completion ritual corrects that
framing to name the new argument and adds a note for each FR, since each changes counts, lines or
a signature a caller sees. It does not rename the file. Released notes, such as `v1.3.0.md`'s
full-queue and ClickHouse passages, are history and stay.

---

## Data Model

```python
# src/log_foundry/sinks/_encode.py
def text_column_value(value: object) -> str | None: ...
    # None -> None; str (exact, UTF-8 or raise UnicodeEncodeError) -> str; else json.dumps(value)
def float_column_value(value: object) -> float | None: ...
    # None -> None; float -> float.__float__(value); int/bool -> float(int.__int__(value)),
    # None on OverflowError; anything else -> None

# src/log_foundry/sinks/_batch.py
def adjudicate_positional[T](
    records: list[T], results: list[dict[str, Any]], *, ...,
    absent: bool = False, empty: bool = False,   # empty: the reply's array is a list with no entries
) -> Adjudication[T]: ...

# src/log_foundry/sinks/kinesis.py
class KinesisSink:
    MAX_RECORDS = 500
    MAX_REQUEST_BYTES = 5 * 1024 * 1024           # unchanged
    MAX_RECORD_BYTES = 1024 * 1024                # unchanged
    max_record_bytes: int | None
_SERVICE_MAX_BYTES: Final = 10_485_760            # record and request ceiling (PutRecords)
_LIMIT_FLOOR: Final = 1_048_576                   # MaxRecordSizeInKiB's least, 1024 KiB
# per run:
record = min(self.MAX_RECORD_BYTES if self.max_record_bytes is None else self.max_record_bytes,
             _SERVICE_MAX_BYTES)
request = min(max(self.MAX_REQUEST_BYTES, record), _SERVICE_MAX_BYTES)

# src/log_foundry/sinks/postgres.py — PostgresSink._insert_round, per mode
if _in_autocommit(conn):
    try:
        with conn.cursor() as cur, conn.transaction():
            for chunk in chunks: cur.executemany(sql, chunk)
            sending = True        # the block's exit is COMMIT
    except Exception as err:
        self._rollback()          # after the block exits: a no-op when IDLE, the absorbed line when broken
        return Called(None, error=err, ..., reached=sending and _state_may_have_landed(err))
else:
    with conn.cursor() as cur:
        for chunk in chunks: cur.executemany(sql, chunk)
    sending = True; conn.commit() # unchanged; _rollback() on a raise

# src/log_foundry/sinks/sqlite.py — SQLiteSink._insert, per state
if _in_transaction(conn):        # True unless conn.in_transaction is exactly False
    if conn.autocommit is True:   # 3.12 autocommit=True inside the caller's BEGIN
        conn.execute("SAVEPOINT log_foundry")
        try: conn.executemany(sql, rows)
        except BaseException:
            if _in_transaction(conn):
                try: conn.execute("ROLLBACK TO log_foundry"); conn.execute("RELEASE log_foundry")
                except sqlite3.Error as err: _diag.absorbed("SQLiteSink.rollback", err)
            raise
        conn.execute("RELEASE log_foundry")
    else:
        with conn: conn.executemany(sql, rows)                  # unchanged
else:
    conn.execute(_begin(conn))    # BEGIN, or BEGIN IMMEDIATE / EXCLUSIVE / DEFERRED
    try: conn.executemany(sql, rows); conn.execute("COMMIT")
    except BaseException:
        if _in_transaction(conn):
            try: conn.execute("ROLLBACK")
            except sqlite3.Error as err: _diag.absorbed("SQLiteSink.rollback", err)
        raise
```

## API / Interface Contract

```python
KinesisSink(stream_name, *, client=None, partition_key_field="trace_id", max_retries=3,
            max_record_bytes=None)

KinesisSink("logs", max_record_bytes=4 * 1024 * 1024)   # 4 MiB records, 5 MiB requests
KinesisSink("logs", max_record_bytes=8 * 1024 * 1024)   # 8 MiB records, 8 MiB requests
KinesisSink("logs", max_record_bytes=512 * 1024)        # ValueError at construction
```

No other public signature changes. `KafkaSink.rejected`, `GooglePubSubSink`'s counters,
`dropped_unadjudicated` and `SinkLosses` keep their names. What moves is which events they count.

## File & Folder Structure

```
src/log_foundry/sinks/
├── kafka.py, pubsub.py          # FR-001
├── _fifo.py                     # FR-002
├── postgres.py, sqlite.py       # FR-003
├── _batch.py, _rounds.py, elasticsearch.py   # FR-004
├── rabbitmq.py                  # FR-005
├── kinesis.py                   # FR-006
└── _encode.py, clickhouse.py    # FR-007
tests/
├── column_corpus.py             # new: kinds, roster, expected outcomes (FR-007)
├── test_column_corpus.py        # new: roster derivation and the SQLite run (FR-007)
└── integration/test_clickhouse.py, test_postgres.py, conftest.py   # FR-003, FR-007
docs/decisions/sink-delivery/    # FR-001 to FR-006 rewrites
docs/decisions/event-assembly/   # FR-007 rewrite
docs/invariants.md, docs/architecture.md, README.md, docs/release-notes/v1.3.2.md
```

## Implementation Phases

### Phase 1: Verdict readings (FR-001, FR-002, FR-004, FR-005)

- Kafka and Pub/Sub full-queue readings, with their tests and the moved refusal-deferral tests.
- `_fifo.block`'s condition and the decline and no-decline tests on both FIFO sinks.
- The `empty` keyword in `_batch.adjudicate_positional` and `settle_positional`, the `_bulk`
  empty-`items` branch, and the moved Elasticsearch and HTTP-round pins.
- `RabbitMQSink`'s channel-open reading and its tests.
- Re-run the conformance gate. A row whose verdict moves here is green, and no new pin is added.

### Phase 2: Database transactions (FR-003)

- `PostgresSink._insert_round`'s autocommit path, the conformance double's `transaction()`, and
  `test_resend_marks.py`'s rows.
- `SQLiteSink._insert`'s branch on `in_transaction`, and the four-mode worker tests.
- The PostgreSQL integration test, and the conformance pins and gate fixture moved in the same
  commit, since the gate's lead check fails otherwise.

### Phase 3: Kinesis limit (FR-006)

- The argument, its judgement, the run's record limit and request budget, and the oversize line.
- The numeric-door, signature and typed-consumer rosters, and the Kinesis tests named above.

### Phase 4: ClickHouse rule and corpus (FR-007)

- `text_column_value` and `float_column_value`, and `ClickHouseSink._row`.
- `tests/column_corpus.py`, the roster test, the SQLite run, and the integration runs for
  ClickHouse and PostgreSQL, with `MODULE_FLOORS` raised.

### Phase 5: Docs and the record

- Every site under *Sites each item reaches*: the decision rewrites with dated History entries,
  invariants 2, 6, 7 and 8, `architecture.md` §9's superseded marker, README and docstrings.
- §12: the seven items moved under *Resolved*; the `ElasticsearchSink` item's residue narrowed;
  one new open item for the short-array replies FR-004 leaves (Kinesis/Firehose with a `0` or
  absent count, and `_bulk` with no truthy `errors`), naming the measurement in Revision history.
- `docs/release-notes/v1.3.2.md`: the framing corrected and one note per FR.
- The rest of the completion ritual.

---

## Revision history

- **2026-11-30, drafted** from the triage page's §2 rulings Q6, Q7, Q8 and Q14, its §4 notes on #53
  and #1, and its Spec G row. Every *before* figure was re-measured at `b52cd38e` with Python
  3.13.1, psycopg 3.3.9, confluent-kafka 2.16.0, pika, clickhouse-connect 1.4.2 and sqlite 3.54.0.
  No Docker daemon was running, so the measurements used fakes. Postgres used a psycopg-shaped
  connection, and ClickHouse used client-side serialization through clickhouse-connect's
  `InsertContext` and `NativeTransform.build_insert`.
- **#53's §12 text was partly stale on `b52cd38e`.** `PostgresSink` has read autocommit since
  SPEC-095, so a `ConnectionError` now gives `resent=25` with a line, not nothing counted. Classes
  40 and 53 still resend uncounted, and any final error after chunk 1 counts `failed=25` with 10
  rows landed, which is wider than the triage note's "a non-psycopg error". The §12 line cites
  (`postgres.py:457-468`, `rabbitmq.py:504-512`) predate the current code, and this spec cites
  `b52cd38e`'s lines.
- **#1's `duration_ms` text** says a `str` fails. Client-side, `'1.5'` serializes, and the
  exception types are `ValueError` and `TypeError`. The decision's `DataError` came from a real
  server at `1545113c` and was not re-measured. FR-007's rule binds every `str` there as `None`, so
  it does not depend on which of these is right.
- **Short arrays were found while re-measuring #58.** `{"FailedRecordCount": 0, "Records": [{}]}`
  and `{"items": [{}]}` for three events each read `accepted=3`. They are outside Q14's wording, so
  they are filed rather than fixed here.
- **2026-11-30, revised after the spec review.** FR-003's autocommit path calls `_rollback()` after
  the transaction block exits, because the block swallows a failed `ROLLBACK` that today's path
  announces. FR-006 keeps the 5 MiB default request budget instead of raising it to 10 MiB, for the
  reason its Description gives. The criteria that need the real services are named as owed until
  the PR's integration run. The sites list gained SPEC-094's *Resolved* entry, the Pub/Sub stand-in
  and the conformance autocommit variants. FR-007's open clause on PostgreSQL and SQLite became the
  review's measurement.
- **2026-11-30, corrected after the plan review.** FR-003's sentence on a failed `ROLLBACK` now
  says when psycopg writes nothing (a broken backend, `transaction.py:281-286`) and when it logs a
  warning (a failed `ROLLBACK` while the connection status is still `OK`). The SQLite mechanism
  names the inlined `ROLLBACK` and its absorbed line in place of a helper that does not exist, and
  reads only an exact `False` `in_transaction` as outside a transaction. The sites lists gained
  `test_conformance_gate.py:150` and `:1118-1126`, moved FR-006's encode site to `LIMIT_GAINED`,
  and re-pointed the `duplicate` gate case at `CallbackSink-taken-then-raised`.
- **2026-11-30, corrected at completion to what the build shipped.** FR-004's pin criterion named
  `("ElasticsearchSink", "ok")` as moving to the unadjudicated reading. The build kept that key's
  success reading with a body that names every event and moved the empty-`items` body to its own
  `"empty-items"` row, so no key claims a reading it does not have; the criterion now says so. The
  `SQLiteSink[autocommit]` row, which the build found still reads `lost-but-held` and moved into
  the `sqlite-failed-before-raise` departure, was corrected in FR-003's criterion by the Phase 2
  commit, `b91cf42c`: the register holds 37 departure rows and 234 that must pass.
- **2026-11-30, revised after the second diff review.** An `autocommit=True` `sqlite3` connection
  the caller left inside its own `BEGIN` reads `in_transaction` true and took `with conn`, which
  under `autocommit=True` neither commits nor rolls back: measured, a batch with one refused row
  left (52, 13) rows across the worker's retries, against (0, 0) for the legacy and
  `isolation_level=None` modes and the PostgreSQL twin. FR-003's SQLite mechanism and the Data
  Model now run that connection's batch in `SAVEPOINT log_foundry`, so the shipped claim that
  every mode writes all-or-nothing holds. The review's nit on the explicit `BEGIN` dropping a
  legacy connection's `IMMEDIATE` or `EXCLUSIVE` lock mode is fixed with it. Two older defects the
  review measured, present on `b52cd38e`, are filed in §12 rather than fixed here: a failed batch's
  rollback discarding the caller's own rows on a borrowed connection inside the caller's
  transaction, and one unthrottled `absorbed` rollback line per round on a killed borrowed
  `PostgresSink` connection.
