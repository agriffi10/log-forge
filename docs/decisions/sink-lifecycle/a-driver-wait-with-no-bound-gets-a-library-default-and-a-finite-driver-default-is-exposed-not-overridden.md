---
type: Decision
title: "A driver wait with no bound gets a library default, and a finite driver default is exposed, not overridden"
description: "where a driver's own default leaves a wait on the drain thread unbounded, the sink sets a library default that never overrides a value the caller wrote (`MongoDBSink`'s `socketTimeoutMS` and `RabbitMQSink`'s `blocked_connection_timeout`, 30 s each); where the driver's default is finite, the sink exposes it as an argument and leaves it with the driver (`ClickHouseSink`'s 300 s `send_receive_timeout`). Each is revisited only on its stated trigger. (SPEC-049 FR-005, SPEC-121)"
---

**A driver wait with no bound gets a library default, and a finite driver default is exposed,
not overridden** (SPEC-049 FR-005). The drain thread must not wait for good on a destination,
and the caller's own settings must win. So the library bounds what the driver leaves unbounded,
exposes what the driver already bounds, and never overrides a value the caller wrote.

- **`MongoDBSink`.** `pymongo`'s `socketTimeoutMS` defaults to `None`, so a read that never
  returns holds the drain thread for good: SPEC-049's authoring measured `emit` at 60.66 s for two
  attempts against a peer that accepts TCP and never replies, 3.12 s with a bound. The library
  forwards `socketTimeoutMS=30000` (`DEFAULT_SOCKET_TIMEOUT`) only when neither `socket_timeout=`
  nor the URI's query names one; an explicit keyword overrides the URI (pika's precedence, not
  psycopg's, because the URI lets the two be told apart). `serverSelectionTimeoutMS`, finite at
  30 s in the driver, is exposed as `server_selection_timeout` and not overridden. *Revisit when* a
  deployment measurement shows 30 s is the wrong side of the line; it supersedes the number here
  in place.
- **`RabbitMQSink`.** `pika`'s `blocked_connection_timeout` defaults to `None`, so a broker under
  a memory or disk alarm that sends `Connection.Blocked` holds every publish on the drain thread.
  `DEFAULT_BLOCKED_CONNECTION_TIMEOUT`, 30 s, is set on the parameters `_connect` builds, for the
  URL and the no-URL constructor alike and on every reconnect, only when the URL's query named no
  `blocked_connection_timeout`; an explicit keyword overrides the URL. This is recorded from pika
  1.4.4's documented default and its parsing of the URL query, re-read from the installed package,
  and was not run against a broker: the unit tests encode that premise through a stand-in.
  `socket_timeout` (10 s) and `stack_timeout` (15 s) are finite and exposed on the same terms.
  *Revisit when* an integration run against a broker under a memory alarm has been made; it
  supersedes this paragraph in place rather than leaving it read as settled.
- **`ClickHouseSink`.** `clickhouse-connect`'s `send_receive_timeout` defaults to a finite 300 s,
  so the rule leaves it with the driver: SPEC-049's authoring measured one call at 300.01 s against
  a non-replying peer, against 3.00 s with an explicit bound, and `_insert` makes `max_retries + 1`
  such attempts per chunk. `send_receive_timeout=` is forwarded to `get_client` only when given.
  *Revisit when* a deployment shows 300 s per attempt is the wrong side of the line, which would
  give it a library default, as `psycopg`'s `connect_timeout` got one in SPEC-041.

**Rejected:** overriding a finite driver default with a library one, which would replace a
value the driver's authors chose with one nobody measured; and an override that beats a value
the caller wrote in a URI, which would make the URI lie.

**Do NOT** change one of these defaults without the measurement its paragraph names as the
trigger.

## History

### 2026-12-01

- **Recorded** by SPEC-121 from three `architecture.md` §12 items (*`MongoDBSink` bounds
  `pymongo`'s socket wait at 30 s…*, *`RabbitMQSink` bounds `pika`'s blocked-connection wait at
  30 s…* and *`ClickHouseSink` exposes `clickhouse-connect`'s 300 s `send_receive_timeout`…*),
  each item's closer becoming its trigger.
