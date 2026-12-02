---
type: Decision
title: "A bad argument is floored if it works and refused if it is already broken; a new one is refused"
description: "an unusable timeout, a CRLF header or token, a non-`http` URL, a chunk size or interval <= 0, a bad DSN, an argument the backend cannot use, `fifo=True` without `.fifo`, a build option beside an injected client and a NATS `connect_timeout<=0` or `nan` raise when built; `max_bytes<0`, `overflow_timeout=inf`, NATS's other waits and `usable_timeout`'s callers floor, as they deliver; past `threading.TIMEOUT_MAX` a timeout is `inf`. Outside its declared type, a floored or range-checked `int`, a stored callable or `fifo` is a named `TypeError` before any build, read or not; an `int` subclass, `bool` too, is floor-side as its builtin. `flush()`/`shutdown()`: `inf` is unbounded, `nan` refused. An HTTP URL with `@` is refused unquoted, others quoted to the host. (SPEC-049/065/066/071/100/118)"
---

**A bad argument is floored if it works and refused if it is already broken; a new one is refused** — one rule for every degenerate constructor argument in the sink family, stated once (SPEC-049 FR-001) and applied across four FRs. The library already *floored* `max_retries` at zero, `max_batch_count` at one, libpq's `connect_timeout` at two, and `KafkaSink`/`NATSSink`'s timeouts back to their module defaults through `_retry.usable_timeout`; every one of those lands on a configuration that delivers, so flooring is a no-op for a sane caller and a silent rescue for the rest. Every *refusal* SPEC-049 added is on a value that, measured at `212fd16`, either destroyed data silently or raised an uncounted exception on every batch for the life of the process: `HTTPSink(timeout=-1)` raised a raw `ValueError` out of every `emit`; `ClickHouseSink(chunk_size=-5)` returned normally having inserted nothing; `RotatingFileSink(interval=0)` left two of fifteen lines on disk; CR/LF in a header or bearer token, a `file://` URL, a Sentry DSN with no host, a whitespace `app_name` or index name, and an argument the selected backend cannot consume (`LogstashSink(url=…, host=…)` and the reverse, `NATSSink(client=X, servers=…)`, a non-positive `max_reconnect_attempts`) all fail later or never. Those raise `ValueError` at the constructor, naming the argument and — unless it may hold a credential, below — the value, through `_retry.require_timeout`/`require_positive` — raising siblings of `usable_timeout` sharing its `NaN`-safe ~~`not (0 < v < inf)`~~ test (since SPEC-118 the floor side keeps a value only in (0, `threading.TIMEOUT_MAX`] and `require_timeout` refuses one above that bound too; *Applied by SPEC-118*, below). **A value that may hold a credential is not quoted:** an HTTP sink URL carrying a user or password before its host is refused naming the argument alone, and refused although it delivered through an HTTP proxy, because `urllib` sends userinfo as part of the host name — in cleartext to the proxy — and never as an `Authorization` header, so through the default opener it authenticated nowhere and leaked everywhere it went (an injected `opener=` receives `full_url`, userinfo included, and does what it likes with it). A literal `@` anywhere else in an HTTP sink URL is refused too, in fixed text naming the argument and the `%40` remedy, although it delivered as written, because a password holding `#`, `?` or `/` ends the host before its `@` — `http://elastic:12#ss@es:9200/x` constructed and sent every request to host `elastic:12`; `SentrySink` is exempt, since an `@` in a DSN's path prefix is a path the SDK posts to. Every other refusal of an HTTP sink URL quotes only its scheme and host, because a path, query or fragment is where a credential sits (`?api_key=`, `#access_token=`): when anything follows the host it names the parser's error by its type alone and chains nothing, unless the URL holds an `@` in any form (`%40`, fullwidth), or its host a `/`, `?` or `#` in a form other than ASCII (fullwidth, as CJK input methods type them, or percent-encoded), when it is not quoted at all; when nothing follows it quotes the URL whole with the parser's reason chained; and a URL that does not start with `scheme://` is not quoted at all. `DatadogSink`'s `site` and `HoneycombSink`'s `dataset` are not quoted when they hold an `@`, `/`, `?` or `#`, in any of those forms. No `SentrySink` DSN refusal prints the DSN or chains an error that quotes it, because its userinfo is the public key, and a DSN on port `0` is refused, since the SDK posts to that port and no request there delivers. **The floor side is protected, not merely tolerated:** `RotatingFileSink(max_bytes=-1)` and `(backup_count=-1)` behave identically to the documented `0` and are floored to it, and `GooglePubSubSink(overflow_timeout=inf)` *delivers* against a healthy client, so it became the third `usable_timeout` caller rather than a refusal — refusing `inf` there while flooring it for Kafka would have been two rules for one value; the spec's first draft refused both and its reviews caught each. **A newly added argument is refused** (the FR-005 driver bounds: `MongoDBSink`'s `socket_timeout` and `server_selection_timeout`, `RabbitMQSink`'s `blocked_connection_timeout`, `socket_timeout` and `stack_timeout`, `ClickHouseSink`'s `send_receive_timeout`) because it has no working configuration to protect, and is refused beside an injected client, which cannot consume it (SPEC-043). **Precedence for a bound the caller may also have written into a URI:** the library default applies only when the URI names nothing; an explicit keyword overrides the URI; the default never does — pika's model, and deliberately not `PostgresSink`'s DSN override, because pika and pymongo let the two be told apart where libpq did not. **Found by sweeping, not by reading:** the system-frame diff review enumerated every numeric constructor argument in `sinks/` and ran each degenerate value, and the rule had been left unapplied on `PostgresSink`'s chunk loop, `SocketTransport`'s `port` and `max_datagram_bytes`, `HTTPSink`'s `max_batch_bytes` (a floor at `1` that delivered nothing — a floor must land on a value that *delivers*, or it is a refusal wearing a floor's clothes) and `body_format`, and three `maxlen`s; a spec that applies a rule to the sites it noticed owes a sweep of the sites it did not. **Refined by SPEC-065: the test is asked of values of the declared type.** "Does it work" decides floor-or-refuse only for a value the signature admits. A value outside it is refused at the door — by `configure()`, `require_positive` and `require_timeout` — with a `TypeError` naming the argument and the type, *even where it happened to work*, and is never floored: `configure(max_keys=2.5)` kept three of four list entries, `max_value_bytes=2.5` emptied `fields`, and `inf` left strings unbounded, measured at `71e42dd`, but a float ceiling is outside `int | None`, so it was already a `mypy` error and no type-checked caller breaks (invariant 10), and `math.ceil` would hide the mistake behind a ceiling the caller never chose. A `bool` or other `int` subclass *is* of the declared type, so it is floor-side — accepted and normalised to the exact builtin with `int.__index__` (`float.__float__` for a float duration), which ignores a subclass's comparisons and conversions, so one whose `__lt__` or `__le__` lies about a zero is judged by the number it holds and `get_config().max_keys` reports `1` for `True`. That holds at `configure()` (`config._require_positive`, the four payload ceilings) and in `_retry.require_positive`, `require_timeout` and `usable_timeout`, which now return the exact builtin and whose two discarding callers (`chunk_list`, the rotation interval) use the return — the same move `_require_text` makes with `str.__str__` (SPEC-055). **Do NOT** convert the floor-side callers into refusals for consistency's sake — that is a breaking change at 1.0 for a configuration that works (floor-side means a value *of the declared type*; a float ceiling was never one), and the pins in `tests/test_sink_retry.py` and `tests/test_sinks_pubsub.py` exist to fail such a change; do NOT floor a new argument, which would hide the caller's mistake behind a default they never chose; do NOT validate a value the selected backend never reads (`SentrySink(backend="sdk")` never parses the DSN) — refusing it would invent a failure rather than report one. **Applied by SPEC-066 to the doors SPEC-065 left.** Every `int`-annotated constructor argument that the constructor itself floors with `max` or range-checks — `max_retries` on twelve sink constructors and `Worker.__init__`, `RotatingFileSink`'s `max_bytes` and `backup_count`, `HTTPSink`'s `max_batch_count`, `PostgresSink`'s `connect_timeout`, `GooglePubSubSink`'s `max_pending`, `SocketTransport`'s `port` and `NATSSink`'s `max_reconnect_attempts` — goes through `_retry.exact_int` or `floor_count`, which refuse a non-`int` with a `TypeError` naming the class, argument and type and floor the exact `int`; a float there constructed and then raised out of `range()` on every batch (`HTTPSink(max_retries=2.5)`), killed a sink on its first rollover (`backup_count=2.5`), or passed a range check and raised from every send (`port=2.5`). The judgement precedes any client, connection or file the constructor builds, so a refusal leaves nothing behind. **The reach of a type refusal:** it is asked of every `int` argument the constructor's own body floors or range-checks, whether or not the selected branch reads it — `PostgresSink(connection=c, connect_timeout=2.5)` is refused — because the clause above is about *value* validation, such as parsing a DSN that `backend="sdk"` never uses, not about a type the signature already rules out. A delegating sink refuses through its delegate only, so `SentrySink(backend="sdk", max_retries=2.5)`, which builds no delegate, stays accepted. `GooglePubSubSink(max_pending=inf)`, which meant no bound, is refused with the other floats; a large `int` asks for that. The one `float` door its second diff review found unjudged for type, `HTTPSink.max_retry_after`, refuses a value that is not an `int` or `float` through `_retry.exact_seconds` — a `str` or `None` constructed and raised out of `emit` on the first `Retry-After` — while its value stays floor-side: `clamp_server_delay` answers a zero, negative or `nan` ceiling with exponential backoff, as it did. **The two public waits are the owner's call, not this rule's**, because `inf` and `nan` are of their declared `float | None`: `inf` or any value above `threading.TIMEOUT_MAX` is the unbounded wait `None` is, `nan` is a `ValueError`, a value outside `int | float | None` a `TypeError`, a `bool` or number subclass the exact builtin, and a value below `-threading.TIMEOUT_MAX` is `0.0`, all at entry through `_retry.wait_budget` before anything is claimed or counted. `tests/test_numeric_door_roster.py` derives the `int` doors from the AST and fails naming any left unjudged, since the defect was found three times by a sweep and never by a test. **Applied by SPEC-071 to the options a sink builds its client from.** "An argument the chosen backend cannot use" covered the bounds five constructors refused by hand beside an injected client, while the options the client is *built from* were ignored there silently — `RedisListSink(client=c, url=…)`, `AzureEventHubsSink(producer=p, connection_str=…)` and seven more constructed and never read the argument, which is invariant 13's "silently ignored because another was given". Every such option whose default is `None` is now refused through `sinks/_args.refuse_with_injected`, one copy of the check and one message (`<Sink> cannot apply <names, sorted> to an injected <kind>; pass them where the <kind> is built, or drop <kind>=`), tested with `is not None`, never truthiness, so `producer_config={}` is still refused. `PostgresSink.connect_timeout` defaults to `None`, meaning 5, so a value the caller gave can be told from one left out; the type only widens. Its type judgement (`floor_count`) still runs before the refusal, so `connect_timeout=2.5` beside `connection=` is SPEC-066's `TypeError`; `ClickHouseSink` and `RabbitMQSink` refuse the combination before judging `max_retries`, as their earlier bound refusals did. `tests/test_injected_client_roster.py` derives each constructor's build options from its AST rather than from the message, so a sink that *ignores* an option is reported, not only one that lost a copy of the check, and it fails closed on a build it cannot locate. **The one recorded exception is `SQLiteSink.database`:** it is required and positional and documented as ignored beside an injected connection, so refusing it would break every 1.x caller that injects one; it is pinned by name, so a second such argument is noticed, and invariant 13 records it. **The reach of a type refusal extends to every callable argument a constructor stores** (SPEC-071 FR-005), whether or not the selected branch reads it: `SQSSink`'s `message_group_id` and `message_deduplication_id`, `FilteringSink.predicate`, `HTTPSink.opener`, `CallbackSink`'s `fn` and `on_close`, and `TransformSink.fn` go through `_args.require_callable`, which refuses a non-callable with a `TypeError` naming the owner, the argument and the type. `SQSSink(message_group_id=5)` is refused on a standard queue too, which never reads either id and delivered — the clause against validating an unread value is about a *value*, and a non-callable where a callable is declared is outside the type, already a `mypy` error, so no type-checked caller breaks: SPEC-065's reasoning for the ceilings. A delegating sink still refuses through its delegate only: `SentrySink(dsn, opener=5)` is refused by the `HTTPSink` it builds and names it, and `SentrySink(backend="sdk", opener=…)`, which builds none, keeps its `ValueError`. (SPEC-049, SPEC-065, SPEC-066, SPEC-071)

**`GooglePubSubSink.max_pending` is still judged, and bounds nothing, since SPEC-094.** The sink's
rounds give every future its verdict before they return, so none awaits one between emits for it
to bound. It is
frozen surface, so it is still accepted, refused with SPEC-066's `TypeError` when it is not an `int`,
and floored at one through `floor_count`; invariant 13 records it as an argument accepted and inert.
**Applied by SPEC-093 to two new keywords:** `SyslogSink` and `LogstashSink`'s `ack_wait` and
`RabbitMQSink`'s `confirm` are refused with a `TypeError` when they are not a `bool` (or, for
`ack_wait`, `None`), never read for their truth, because a new argument has no working configuration
to protect and `"false"` would otherwise turn its behaviour on; `ack_wait` for the UDP transport, or
beside `LogstashSink`'s `url=`, is an argument the chosen backend cannot use, a `ValueError`.
**Applied by SPEC-100 to the FIFO arguments of `SQSSink` and `SNSSink`**, through one judgement both
call, `sinks/_fifo.judge`, after every refusal each constructor made before and before any client is
built, so a call refused there keeps its exact error. It asks the types first, then the values.
A queue URL or topic ARN that is not a `str` is a `TypeError` naming the argument and its type,
*already broken*: no send can reach it. `fifo` that is neither a `bool` nor `None` is a `TypeError`
naming its real type, for SPEC-065's
reason: it is outside the declared type, so no type-checked caller breaks, though `SQSSink` had read
it by truthiness since SPEC-016 and `fifo=1` constructed there. `fifo=True` on a queue URL or topic
ARN not ending in `.fifo` is a `ValueError`, *already broken*: AWS requires every FIFO queue and
topic name to end so, so that sink could never deliver. `message_group_id` or
`message_deduplication_id` passed to a sink that is not FIFO, by its name or by `fifo=False`, is a
`ValueError` naming each one, *an argument the chosen backend cannot use*: a standard destination
never reads either, so accepting it ignores an argument because another was given. On `SQSSink`
that refuses a call that delivered, with the ids ignored, and is one of three refusals the 1.3.0
release notes (`docs/release-notes/v1.3.0.md`) list as a compatibility change. It is the category `LogstashSink(url=…, host=…)`
already sat in, an argument the backend cannot consume, not the validation of an unread value that
the "do NOT" above forbids. **The recorded exception is `fifo=False` on a `.fifo` name**, accepted on
both sinks because AWS does not say a standard name cannot end so, and SPEC-016 FR-006 tests that
case on purpose; on a real FIFO destination its every send fails, counted and announced, and
invariant 13 records it.

**Applied by SPEC-118 to the upper bound, and to `NATSSink`'s three float doors.** Every socket
and thread wait measured refuses a value above the range of `PyTime_t`, 2**63 - 1 nanoseconds or
9223372036.854775807 s (M2, by bisection on macOS 3.13 and Linux 3.12 and 3.13, aarch64; the
measurements are in `spec-118-measurements.md`, cited by SPEC-118's revision history). The bound is
`threading.TIMEOUT_MAX`, 9223372036.0, rather than that ceiling: it is Python's published, portable
constant, 0.85 s below the socket ceiling on every platform measured, and the line `wait_budget`
already draws for the public waits. A value past it is the same kind of value as `inf`, an
effectively unbounded wait, so each side judges it as it judges `inf`. **The raising side:**
`require_timeout` refuses an exact value above the bound with `ValueError` (`<owner> <name> must be
at most threading.TIMEOUT_MAX (9223372036.0) seconds, not <value>`), after its lower refusal, whose
message is unchanged, and compares exactly, so `10**400` never overflows the check; the value is
rendered by `_retry.seconds_text`, which both refusals and `NATSSink`'s share. Its six call sites
judge eight arguments, and with `1e10` at `a92095fc` (M3): `HTTPSink.timeout`, and every class
built on it whose caller sets it, failed every `emit` (`connection error, OverflowError`), and a
TCP `SocketTransport` every send; `ClickHouseSink.send_receive_timeout` raised the driver's unnamed
`OverflowError` at construction; `MongoDBSink`'s `socket_timeout` and `server_selection_timeout`
raised pymongo's own `ValueError` at construction; and `RabbitMQSink`'s
`blocked_connection_timeout`, `socket_timeout` and `stack_timeout` and the UDP `SocketTransport`
delivered. **Andrew's ruling, 2026-12-01: the bound is refused on every caller, with no
exemption.** So those four arguments, which delivered, are refused now: a call 1.x accepted, an
approved exception to invariant 10 of that date, which `docs/release-notes/v1.4.0.md` names. It is this
rule's own reading, since `require_timeout`'s callers already refuse `inf` whatever the backend does
with it. **Rejected:** exempting the four, which would have kept two rules for one kind of value and
left `10**400` raising pika's unnamed `OverflowError` at construction for `socket_timeout` and
`stack_timeout`. `MongoDBSink` resolves `pymongo` before it judges its two, so without the extra a
too-large value raises the missing-extra `ImportError` first; no client is built before the
judgement either way. pymongo's own ceiling, one billion milliseconds, still refuses a value
between 1,000,000 s and the bound, naming its own option. **The floor side:** `usable_timeout`
returns the default for any value not in (0, `threading.TIMEOUT_MAX`], as it does for `inf`, which
SPEC-047 floors because it restores the unbounded wait the bound exists to remove. Measured with
`1e10` at `a92095fc`: `KafkaSink.flush_timeout` worked; `GooglePubSubSink.overflow_timeout` worked
for a round, but `close()`'s wait on an unconfirmed future raised past the bound, which it
suppresses, so the close did not wait at all; `NATSSink.publish_timeout` from 9223372036.0 up
counted every `emit` raised and raised from every `flush()`, because `_run` waits
`publish_timeout + CALL_SLACK` on a thread; and `NATSSink.drain_timeout` made `close()` raise and
leave the loop thread running and the sink unclosed. `10**400` failed every round and every close
on all four. **Rejected:** clamping to the bound, which would keep a `KafkaSink(flush_timeout=1e10)`
caller waiting effectively without end but treat `1e10` and `inf` by two rules, the outcome this
decision rejected for `overflow_timeout=inf`. `NATSSink._run` caps its own thread wait at the bound,
since each of its callers adds `CALL_SLACK` to a judged timeout that may be the bound itself. **The
NATS float doors.** `connect_timeout`, `reconnect_time_wait` and `drain_timeout` reached
`nats.connect` exactly as given; each is now judged in `nats.py` by a module-level judge, after
`max_reconnect_attempts` and in signature order, each type before its value, and before
`refuse_with_injected`, the loop, the thread or the client. A value that is not an `int` or `float`
is a `TypeError` through `exact_seconds`. Each value was judged by what the driver did with it
against a real `nats` 2.10 server, a refused port and a silent listener, on macOS 3.13.1 and Linux
3.12 (M1), not reasoned out. `connect_timeout` of `0`, a negative or `nan` is refused with
`ValueError` (`NATSSink connect_timeout must be a positive number of seconds, not <value>; no
connection attempt completes within it`): none connected to a healthy server (`NoServersError`
after about 4 s), and on macOS 3.13 a `nan` killed the sink's loop thread inside `kqueue`, after
which the constructor waited without end. `inf` or a value past the bound connected to a healthy
server and waited without end on a silent one, so it is floored. `reconnect_time_wait` of a negative
or `nan` behaved exactly as the documented `0` (0.05 s and 0.06 s against 0.06 s for `0`, with two
attempts against an unreachable server, since the driver's `now < last_attempt + wait` is false for
both), so it is floored **to `0`**, which is forwarded, as `max_bytes=-1` is floored to `0`;
flooring to the driver's 2 s default would change how a working configuration behaves. `inf` or a
value past the bound made the constructor wait without end against an unreachable server, so it is
floored. `drain_timeout` bounds nothing in the driver, which reads it only in `Client.drain()`, not
called since SPEC-061; a value `usable_timeout` replaces is floored, so the close deadline is
`DEFAULT_CLOSE_TIMEOUT` and the value is no longer forwarded, and any other is forwarded and is the
deadline. That test is identity, `judged is exact`, so a caller's `1.0`, equal to the default, is
still forwarded. **A floored value is not forwarded**, except `reconnect_time_wait`'s `0`, so the
driver applies its own default exactly as for `None`: the sink keeps no copy of a nats-py constant
that could drift. `refuse_with_injected` still tests the caller's raw values with `is not None`, so
`NATSSink(client=c, connect_timeout=inf)` is still refused. Not judged: a positive value too short
to work (`connect_timeout=1e-9` never connected, `NoServersError` after 4.27 s), which is of the
declared kind, and no rule here judges how short is too short. Only `_judge_drain_timeout` calls
`usable_timeout`, by name, so `tests/test_sink_retry.py`'s four-call pin and
`tests/test_declared_exceptions.py`'s row 1 keep their populations.

## History

### 2026-12-02

- **Pointer only**, by the 1.4.0 release preparation: the pending release notes this entry
  named are `docs/release-notes/v1.4.0.md`, renamed from `v1.3.2.md` once the release was
  numbered. The decision is unchanged.

### 2026-12-01

- **Refined** by SPEC-118 FR-004, FR-005 and FR-006, under **Andrew's ruling of 2026-12-01** that
  `require_timeout` is bounded at `threading.TIMEOUT_MAX` on every caller, with no exemption. A
  timeout above the bound is refused by `require_timeout` and floored by `usable_timeout`, as
  `inf` is on each side. The four arguments that delivered with `1e10` and are now refused,
  `RabbitMQSink`'s `blocked_connection_timeout`, `socket_timeout` and `stack_timeout` and the UDP
  `SocketTransport.timeout`, are an approved exception to invariant 10 of that date; the rejected
  alternative was to exempt them. Clamping the floor side to the bound was rejected. `NATSSink`'s
  `connect_timeout`, `reconnect_time_wait` and `drain_timeout` are judged where they are written,
  each value by M1's measurement. The fence names the bound and the NATS doors, and was reworded to
  fit under the fence cap without dropping a clause; the FIFO example in its parenthesis went.

### 2026-11-24

- **Refined** by SPEC-100 FR-001, Andrew's call of 2026-11-17 ("Refuse both in SPEC-100
  (Recommended)" and "Refuse at construction (Recommended)"): on `SQSSink` and `SNSSink`, a `fifo`
  that is not a `bool` or `None` is a `TypeError`, `fifo=True` on a name not ending in `.fifo` is
  refused as already broken, and an id argument on a sink that is not FIFO as an argument the
  chosen backend cannot use, which on `SQSSink` refuses a call that delivered; `fifo=False` on a
  `.fifo` name is the accepted exception. The fence names the `fifo` refusal, and was reworded
  to fit it under the fence cap without dropping a clause.

### 2026-11-20

- **Refined** by SPEC-094 FR-002: `GooglePubSubSink.max_pending` is still validated and floored and
  no longer bounds anything, an inert argument invariant 13 records. SPEC-093 applied the rule
  unchanged to `ack_wait` and `confirm`, refused when not a `bool`.

### 2026-11-07

- **Refined (HTTP auth fix, no spec).** An HTTP sink header name holding whitespace in any position (every character `str.isspace` is true for) is refused at construction, naming the header and never its value, Andrew's call. `http.client` refused only a leading space, tab, vertical tab or form feed and sent any other name verbatim (`Authorization : V`); a field name is a token, and RFC 9112 §5.1 has a server answer whitespace between a field name and its colon with `400`, so the name was already broken against any conforming server, though a lenient one may have trimmed it and delivered. A name refused before keeps its message. Any other character outside the token set was deliberately not refused. The fence's "a CRLF header" is the nearest clause; the fence has no room to name this one.
- **Refined (SPEC-071).** Two extensions, both recorded in the fence. An option a sink builds its client from, passed beside an injected client, producer or connection, is refused at construction (nine options across eight sinks that ignored it silently), through one helper whose guard derives the options from the build path; `SQLiteSink.database` is the recorded exception, because refusing a required argument would break every caller that injects a connection. And the reach of a type refusal extends from floored or range-checked `int`s to every callable argument a constructor stores, whether or not the selected branch reads it — so `SQSSink` refuses a non-callable id source on a standard queue — for SPEC-065's reason: the value is outside the declared type, so no type-checked caller breaks. The "do NOT validate a value the selected backend never reads" clause is unchanged; it is about a value, not a type.

### 2026-11-04

- **Refined (sink-URL gaps, no spec).** Three more departures from the rule as written, Andrew's call. "Floored if it works" would have kept a literal `@` outside an HTTP sink URL's host, which delivered as written (`http://h/a@b`, `HoneycombSink`'s dataset `d@x`); it is refused instead, with `%40` as the remedy, because the same shape is a password holding `#`, `?` or `/` that ended the host early and sent every request to a host the caller never named, and the two cannot be told apart. `SentrySink` is exempt, since the SDK posts to an `@` in a DSN's path prefix as written. A refusal named "the argument and the value"; a refused HTTP sink URL is now quoted only as far as its scheme and host, since its path, query and fragment are where a credential sits. And a Sentry DSN on port `0`, which under `backend="http"` delivered to the default port because `0` was dropped as falsy, and never delivered under the SDK, which keeps it, is refused rather than kept.
- **Refined (SPEC-066).** The `max(x, 0)` floors SPEC-065 left — `max_retries`, `backup_count` and the other `int` floors — and the two comparison-only `int` doors, `SocketTransport.port` and `NATSSink.max_reconnect_attempts`, now refuse a non-`int` through `_retry.exact_int`/`floor_count` before any client is built, and floor or range-check the exact `int`; the fence no longer says they are not yet held to the rule. The reach of a type refusal is written down, so the "do NOT validate a value the selected backend never reads" clause is not read as protecting `PostgresSink(connection=c, connect_timeout=2.5)`. The owner's verdict for `flush()`/`shutdown()` timeouts (2026-11-03) is recorded beside it: `inf` waits unbounded, `nan` and a non-number are refused at entry. Its second diff review added `HTTPSink.max_retry_after`'s type refusal, its value left floor-side.
- **Refined (userinfo fix, no spec).** Two departures from the rule as written, both deliberate. A refusal named "the argument and the value"; a URL carrying a user or password is refused naming the argument only, since its value is the credential, any other refusal of a URL or Datadog `site` holding an `@` stopped quoting it, and `SentrySink`'s DSN refusals stopped printing the DSN, for the same reason. And "floored if it works" would have kept such a URL, which delivered through an HTTP proxy that forwards by the absolute URI to an endpoint needing no auth — measured with a local fake proxy, which received the user and password in the request line and `Host` header; it is refused instead, because it never authenticated and it put the password in front of every proxy and resolver on the path. Andrew's call.

### 2026-11-03

- **Refined (SPEC-065).** The floor-or-refuse test is asked of values of the declared type. `configure()` accepted a float payload ceiling (`2.5`, `inf`, `nan`) and stored it as given, and the sink validators tested the caller's own object, so an `int` subclass whose comparison lied passed holding zero. A value outside the declared type is now refused at the door with a named `TypeError` and never floored (`usable_timeout`, a floor-side helper, still lets a non-number raise the comparison's own `TypeError`), which breaks no type-checked caller; an `int` subclass, `bool` included, is floor-side and stored or returned as the exact builtin. Written here because the earlier "do NOT convert the floor-side callers" clause could have been read to protect `max_keys=2.5`, which it does not.

### 2026-09-05

- **Settled.**
