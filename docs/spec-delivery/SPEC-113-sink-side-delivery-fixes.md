# Completed Spec — SPEC-113: Sink-Side Delivery Fixes from the Section 12 Triage

## What was completed?

- **A full client queue is resent (FR-001, ruling Q6).** `KafkaSink._round` sorts a `produce()`
  raising `BufferError` into its own list, and `GooglePubSubSink` reads `FlowControlLimitError`
  through `_is_full`, on a future or raised by `publish()`; both are `RETRYABLE` with a `LAST`
  line in every round, uncounted in `resent`. `_is_definitive` is `InvalidArgument` alone. New
  tests: `tests/test_full_client_queue.py`.
- **A FIFO group waits only behind a resend (FR-002, Q8).** `_fifo.block` reads
  `is Outcome.RETRYABLE`; decline and no-decline tests on both FIFO sinks in
  `tests/test_sinks_queue_engine.py`.
- **All-or-nothing on autocommit (FR-003, Q7).** `PostgresSink._insert_round` runs an autocommit
  round in one `transaction()` block and calls `_rollback()` after it; `SQLiteSink._insert`
  issues `BEGIN`/`COMMIT`/`ROLLBACK` itself when `_in_transaction` (new) reads an exact `False`,
  absorbing a failed `ROLLBACK` as `SQLiteSink.rollback`. The conformance double `PGConnection`
  gained `transaction()`; both autocommit pins are gone.
- **An empty per-record array is unadjudicated (FR-004, Q14).** `adjudicate_positional(empty=)`,
  passed by `settle_positional`; `ElasticsearchSink._outcomes` checks an empty `items` before
  `errors`.
- **A RabbitMQ channel that never opened is not a resend (FR-005).** `_publish` passes
  `reached=False` for any raise from `_active_channel()`.
- **`KinesisSink(max_record_bytes=)` (FR-006).** Judged in `__init__` (1,048,576 to 10,485,760);
  `_limits()` reads the record limit and request budget once per run into the run's notes.
- **ClickHouse's typed columns (FR-007).** `_encode.text_column_value` and `float_column_value`,
  applied by `ClickHouseSink._row` through `_COLUMN_TYPES`; `tests/column_corpus.py` with
  `tests/test_column_corpus.py` (roster, floor, planted-module fixtures, the SQLite run) and the
  ClickHouse and PostgreSQL runs in `tests/integration/`, whose `MODULE_FLOORS` rose.
- **The record.** Nine decisions rewritten with 2026-11-30 History entries, eight in
  `sink-delivery/` and one in `event-assembly/`, every fence but the resend decision's
  rewritten; invariants 2, 6, 7 and 8; `architecture.md` §9's superseded marker, seven §12
  items under *Resolved*, the `ElasticsearchSink` item narrowed, SPEC-094's entry re-pointed and one
  new open item, *A short per-record array, or `items` of one empty entry, still reads as full
  delivery*; README; `docs/release-notes/v1.3.2.md`, whose framing now names the added argument.
- **Deviations.** `SQLiteSink[autocommit]-autocommit` reads `lost-but-held`, not green, and joined
  the `sqlite-failed-before-raise` departure (37 departure rows, 234 that must pass). The
  `("ElasticsearchSink", "ok")` shim row kept a real success body and an `"empty-items"` row was
  added. Both are recorded in the spec.

## What changed from earlier specs?

- SPEC-094's reading of a full client queue (Kafka `DROPPED` beside a hand-off, Pub/Sub
  `REJECTED`) and invariant 6's known difference are reversed.
- SPEC-074/SPEC-100's FIFO hold no longer blocks behind `REJECTED` or `UNKNOWN`.
- SPEC-095's Postgres autocommit marking and RabbitMQ channel marking are gone.
- SPEC-093's decision A covers an empty array; SPEC-096's limit decision covers `KinesisSink`.
- SPEC-069's ClickHouse *Out* clause is closed.

## Verification

Local: `ruff`, `mypy`, the full `pytest`, `spec-lint`, `docs-lint` and `docstring-lint`. FR-003's
real-PostgreSQL criterion and FR-007's real-service criteria were settled locally at `f0a7ccb4`:
`docker compose -f tests/integration/docker-compose.yml -p spec113 up -d`, then
`COMPOSE_PROJECT_NAME=spec113 LOG_FOUNDRY_INTEGRATION=1 poetry run pytest tests/integration -n 0`
exited 0 with 227 passed. That run covered FR-003's PostgreSQL `CHECK` test on both connection
kinds, FR-007's ClickHouse tests, and the corpus at 104 ClickHouse and 78 PostgreSQL cases.
`MODULE_FLOORS` reads `test_clickhouse=107` and `test_postgres=89`, and the floor was shown to
fire at 108. These criteria remain owed on the PR's `integration.yml` run, which must be green on
its head commit before merge.
