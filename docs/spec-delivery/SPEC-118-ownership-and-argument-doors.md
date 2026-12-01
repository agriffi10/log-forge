# Completed Spec — SPEC-118: Ownership and Argument Doors

## What was completed?

- **An injected client is left open** (FR-001, ruling Q10): `AzureEventHubsSink._release` closes
  the producer only under `_owns_producer`, and `NATSSink._close_on_loop` runs `client.close()`
  only for a client it connected, so neither makes any call on an injected client at close.
- **The ownership roster** (FR-002): `tests/test_injected_ownership_roster.py`, derived from the
  constructors, checks every injected client, producer, connection, stream and logger by behaviour,
  with a fixture corpus asserting each failure by its reason.
- **A forked `RabbitMQSink` child closes nothing it did not open** (FR-003): `_conn_pid`, set at
  construction and wherever `_active_channel` opens a connection; `close()` returns before the
  guard in any other process, and `_reset` drops its references there without closing. A
  borrowed sink's child opens no channel on the inherited connection (Andrew's ruling of
  2026-12-01, after the second diff review): after its first failed publish, `_active_channel`
  raises a final refusal (`_INHERITED`), so each later publish is `REJECTED`, counted in `failed`
  with the loss line and never resent; an owned child reconnects. A channel is thus only opened on
  the process's own connection. A child's `close()` marks the sink closed in that process
  (`_closed_in`), so later rounds there are refused, "a forked child closed it", before any I/O.
  One new
  trigger of a settled engine shape: a refused re-offer of an event that may have landed, a
  borrowed child's publish refused after a `StreamLostError`, reads as `resent=1` with the "may be
  duplicated" line, as the engine documents for a sink closed during the backoff. Tests:
  `tests/test_sinks_rabbitmq_fork.py` under a real `os.fork`, whose doubles number channels per
  process and close a connection on a second `channel.open` of one number, or on a publish on a
  number the broker closed, as the broker does, and two forked-child tests in
  `tests/integration/test_rabbitmq.py`, the second of which reddens on Linux with
  `504 CHANNEL_ERROR` on the replaced code.
- **`NATSSink`'s float doors** (FR-004): the module-level `_judge_connect_timeout`,
  `_judge_reconnect_time_wait` and `_judge_drain_timeout`, run after `max_reconnect_attempts` and
  before `refuse_with_injected`.
- **The `threading.TIMEOUT_MAX` bound** (FR-005, FR-006): `_retry.require_timeout` refuses a value
  above it on all six call sites (eight arguments), under Andrew's ruling of 2026-12-01;
  `_retry.usable_timeout` floors one to the default; `NATSSink._run` caps its thread wait at it.
  New private helper `_retry.seconds_text`, the one rendering of a refused value.
- **Tests renamed or replaced:** `test_close_closes_producer` became
  `test_close_leaves_an_injected_producer_open` and `test_close_closes_a_producer_it_built_once`;
  `test_close_closes_the_client_and_never_drains` became
  `test_close_leaves_an_injected_client_open_and_never_drains`;
  `test_an_injected_client_is_closed_under_the_deadline_and_never_flushed_or_drained` became
  `test_an_injected_client_is_never_closed_flushed_or_drained_at_close`; and
  `test_drain_timeout_sets_the_close_deadline_and_is_still_forwarded` became
  `test_drain_timeout_sets_the_close_deadline_and_is_forwarded_only_when_it_bounds_it`.
  `MODULE_FLOORS` rose to `test_nats` 17 and `test_rabbitmq` 7.
- **The record:** a new `sink-lifecycle` decision (*A sink's own `close()` leaves an injected
  client open…*); dated rewrites of the RabbitMQ ownership, driver-liveness, bad-argument and
  declared-exceptions decisions and a marker in the pipeline close-once decision; invariants 6, 10,
  12 and 13; four §12 items under *Resolved*, two new ones filed, a flake sighting added; §13's NATS
  constraint; the README; `docs/release-notes/v1.3.2.md`.
- **Deviations, recorded as spec corrections D1 to D11** in its revision history; the one that
  changes behaviour is D6, the coordinator's plan-review ruling that keys FR-003 on the process that
  opened the connection, so a child that reconnected closes its own normally.

## What changed from earlier specs?

- SPEC-010 FR-009 and SPEC-061 FR-004 AC-10: `AzureEventHubsSink` and `NATSSink` no longer close an
  injected producer or client. A 1.x behaviour change under ruling Q10.
- SPEC-107: the RabbitMQ ownership decision's *What this does not settle* is retired, and its
  rejected roster was built.
- SPEC-112: two `tests/test_handed_sink_exit_close.py` rows (`injected-producer-written`,
  `injected-producer-collected`) now expect `{}`. The exit's classification of such a sink is
  unchanged and is a new §12 item.
- SPEC-047 and SPEC-061: `NATSSink`'s `drain_timeout` that bounds nothing is no longer forwarded,
  and `connect_timeout` and `reconnect_time_wait` are judged.
- SPEC-049 and SPEC-066: `require_timeout` gains an upper refusal, which refuses four arguments that
  delivered with `1e10` (`RabbitMQSink`'s three timeouts, the UDP `SocketTransport.timeout`), an
  approved exception to invariant 10; SPEC-047's `usable_timeout` floors past the bound.

## Verification

- At completion, on the ritual's commit: `spec-lint`, `docs-lint` and `docstring-lint` exit 0, and
  the doc-reading tests pass.
- The build commits record mutation evidence: both reverted sinks fail their roster rows naming the
  call; six of the eight RabbitMQ fork tests redden on the previous code, the held-lock child by
  timeout; a sweep closed two gaps in the new tests (`19a1eee9`).
- The NATS integration test reddens on macOS against the old close. **Owed, not settled:** the
  RabbitMQ fork integration criterion reddens only on Linux (it failed both ways against
  `a92095fc`'s `rabbitmq.py` in a Linux `python:3.12` container and passed on this branch), so it
  settles on the PR's `integration.yml` run.
