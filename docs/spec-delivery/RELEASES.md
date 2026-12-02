# Releases — which specs shipped in which version

Moved here on 2026-09-02 from `CLAUDE.md`'s `## Specs` section, which was pruned to its live
contents. This pairing was recorded **nowhere else**: git tags carry the versions, the delivery docs
carry what each spec shipped, and nothing joined the two. It is history, so it belongs in the
delivery tier rather than in the file that loads every session.

Tags are the source of truth for what exists; this table is the source of truth for what each tag
carried. **`CHANGELOG.md` at the repository root is the user-facing half of the same act**: this
table maps a version to its SPECs, that file tells a caller what changed. Cutting a release owes
both, and nothing gates either. Add a row when a release is cut — **except when a row is
pre-written in the commit its tag will be cut from**, which is how a top row can arrive naming a
tag that does not exist yet. Eight rows here were written that way, for reasons of different
strength: `v1.0.0`'s because something in the tagged tree links this table and would otherwise
reach a copy missing its own row, `v1.0.1`'s, `v1.0.2`'s, `v1.1.0`'s, `v1.2.0`'s, `v1.3.0`'s,
`v1.3.1`'s and `v1.4.0`'s only because each release preparation was a single commit with no later
one to add the row in.

**`v1.0.0`'s row was written in the commit its tag was cut from, and that was deliberate.**
Everywhere else the rule is *add a row when a release is cut*, because the table's one job is
saying what each tag actually shipped. A row added *after* the tag, though, leaves the table a
release behind for as long as nobody notices, and that release is where it mattered most: its
notes file links this table at `blob/v1.0.0/…`, an absolute tagged URL, so the table a reader
arrives at through the release is the one in the tagged commit. (`release.yml` does check out the
tag, but its `sparse-checkout` is `docs/release-notes` and it never materialises this file — the
link is what pins it, so keep that link tag-absolute rather than relative.) A pre-written row
therefore describes a tag that does not exist yet, and stops being a claim about the future the
moment its tag is pushed.

**`v1.0.1`'s row is pre-written for a weaker reason**, and it is worth saying so rather than
letting it borrow the argument above. Nothing in that tag's tree links this table **tag-absolutely**
— `README.md` links it at `blob/main`, which follows the branch rather than reaching the tagged
copy — so nothing forced the row into the tag commit; the release was prepared in one commit and that commit is the
one the tag is cut from, so there was no later commit to add it in. Convenience, not mechanism.
**`v1.0.2`'s row is pre-written for the same weaker reason**: its notes link `CHANGELOG.md` and the
three delivery docs tag-absolutely, but not this table. **So is `v1.1.0`'s**: its notes link
only themselves tag-absolutely, since the lead's links must reach the entries from the release page,
which renders no heading anchors, and nothing in its tree links this table at `blob/v1.1.0`.
**So is `v1.2.0`'s**: its notes link nothing tag-absolutely, and nothing in its tree links this
table at `blob/v1.2.0`.
**So is `v1.3.0`'s**: its notes link nothing tag-absolutely, and nothing in its tree links this
table at `blob/v1.3.0`; the one link at that tag in its tree is `CHANGELOG.md`'s, to the notes.
Its notes were written as `docs/release-notes/v1.2.1.md` while the number was open, and the
same commit that wrote this row renamed them `v1.3.0.md` once Andrew numbered the release, which
is the rename the paragraph on the notes file's name, below, asks for.
**So is `v1.3.1`'s**: its notes link nothing, and nothing in its tree links this table at
`blob/v1.3.1`; the one link at that tag in its tree is `CHANGELOG.md`'s, to the notes. Its notes
were written as `docs/release-notes/v1.3.1.md` while the number was open, and that name held.
**So is `v1.4.0`'s**: its notes link nothing, and nothing in its tree links this table at
`blob/v1.4.0`; the one link at that tag in its tree is `CHANGELOG.md`'s, to the notes. Its notes
were written as `docs/release-notes/v1.3.2.md` while the number was open, and the same commit that
wrote this row renamed them `v1.4.0.md` once Andrew numbered the release, which is the rename the
paragraph on the notes file's name, below, asks for.

**Which makes any pre-written row a hostage to the tag actually being cut, so re-read it before
you cut.** Three ways it goes wrong. **A spec completes first:** on `v1.0.0`'s row the exposure
was the `SPEC-024 – SPEC-055` closing number going stale, and a slipping tag is exactly when that
happens; a row claiming **no** SPECs, as `v1.0.1`'s does, is falsified the same way and less
visibly, since nothing in the row itself looks like a number to re-check. `v1.0.2`'s row names
`SPEC-057 – SPEC-059` and says `SPEC-056` ships nothing because it is a Draft, so that spec
completing before the tag falsifies it. `v1.1.0`'s names SPEC-056, SPEC-061 – SPEC-068 and
SPEC-080 and five fixes by PR number, so a spec or a library fix landing before the tag falsifies
it the same way. `v1.2.0`'s names SPEC-069 – SPEC-079, SPEC-081 and SPEC-083 and nineteen fixes by
PR number, and is exposed the same way. `v1.3.0`'s names SPEC-082, SPEC-084 – SPEC-105 and
SPEC-107 and three fixes by PR number, and says SPEC-106 shipped nothing because it was still a
Draft at the tag, so it was exposed on both counts until the tag was cut. `v1.3.1`'s names
SPEC-106, SPEC-108, SPEC-109 and SPEC-110 and says no library fix shipped without a spec, so a
spec or a library fix with no spec landing before the tag falsifies it. `v1.4.0`'s names
SPEC-111 – SPEC-121 and says no library fix shipped without a spec, so it is exposed the same way. That is not hypothetical: `v1.0.2`'s row was written before #283 and #284 landed,
was tagged naming two no-spec fixes where the tag carried four, and was corrected after the tag. `docs/specs/index.yaml` (generated from each spec's
frontmatter; the old `INDEX.md`'s status table moved there, its arcs to `ARCS.md`) is where
the range actually ends, so re-derive from it either way. **The tag is cut under a different
number:** the row is wrong, and so is the notes file's name — correct both, and see the paragraph
below for why the name matters. **The tag is never cut:** the row describes nothing, and should be
reverted to a "not yet released" note rather than left standing. In every case re-check the
`CHANGELOG.md` heading too: its date is pre-written with the row, and a tag that slips makes it
wrong.

**The notes file is coupled to the tag by NAME.** `release.yml` looks for
`docs/release-notes/<tag>.md`, so cutting a tag with no matching file misses it silently, falls
back to `--generate-notes`, and puts a hundred spec-level commit subjects into a release body that
cannot afterwards be amended. If the tag actually cut differs from the one a pre-written notes file
names, rename the file to match and re-read its opening paragraph — each notes file is written for
the specific release it names, not as a template for the next one.

| Version | Carried |
|---|---|
| `v1.4.0` | SPEC-111 – SPEC-121 (SPEC-112 – SPEC-121 are the `section-12-triage` arc) — in the library: `shutdown()`'s not-decided line saying a sink was taken for closing where it was (SPEC-111), `configure(sink=…)` refusing a sink the library closed, an unused shipped sink closed at exit and `configure()` under an audit hook that refuses frame reads (SPEC-112), a full client queue resent, a FIFO group held only behind a message that will be resent, an autocommit database connection written all-or-nothing, an empty per-record reply counted as unadjudicated, a RabbitMQ channel that never opened not counted as a resend, `KinesisSink(max_record_bytes=)` and one bad ClickHouse value costing only itself (SPEC-113), a JetStream `NATSSink` keying each publish with `Nats-Msg-Id` and resending one that may have landed, and a `NATSSink` under a stall (SPEC-114), a sink a log outside a span is inside no longer closed under it by `shutdown()` or a sink change, and a sink such a log writes after its close owed a close after that write, though the write can still overlap the close (SPEC-116), `health().queued`, the after-shutdown line and a `sink_factory` sink's stop signal after a `shutdown()` (SPEC-117), `AzureEventHubsSink` and `NATSSink` leaving an injected client open, `NATSSink`'s connection timeouts judged when built, timeouts above `threading.TIMEOUT_MAX` refused or read as the default, and a forked child's `RabbitMQSink.close()` touching nothing it inherited (SPEC-118), a sink a racing `shutdown()` closed not closed again with nothing written between, and a member beneath a caller's wrapper closed after its last write (SPEC-119), and the exit retrying a bare built-in sink until the `shutdown()` deadline (SPEC-120). SPEC-121 (what §12 will not build) changed `src/` in docstrings only, with nothing a caller can observe. One changed nothing under `src/`: SPEC-115 (CI and gate hygiene), as did #438 (the §12 triage record), #453 (CI's worker count) and the Dependabot pull requests #444 – #448, four of which bump GitHub Actions and one, #448, the development lock, with every extra's constraint unchanged. No library fix with no spec. One argument added, `KinesisSink(max_record_bytes=)`; nothing removed or renamed. Notes: `docs/release-notes/v1.4.0.md` |
| `v1.3.1` | SPEC-106, SPEC-108, SPEC-109 and SPEC-110 — in the library: a sink a `configure()` installs during a concurrent `shutdown()` closed once, and a member such a race left unclosed now closed after its last write (SPEC-108). SPEC-106 (one home for the round settlement shapes) changed `src/` with nothing a caller can observe. Two changed nothing under `src/`: SPEC-109 (a small soak overrun read as a known shape under a nightly ceiling) and SPEC-110 (the soak records a put-back), as did #432, a soak fix with no spec. No library fix with no spec. No public name or signature changed. Notes: `docs/release-notes/v1.3.1.md` |
| `v1.3.0` | SPEC-082, SPEC-084 – SPEC-105 and SPEC-107 (SPEC-085 – SPEC-103 are the `audit-2026-11-14` arc; SPEC-083 shipped in `v1.2.0`) — in the library: the file and stream sinks on the delivery engine, resending only what did not land and never handing a stream a line twice (SPEC-082, SPEC-084), a sink the old and the new sink graph share kept open across a `configure()` (SPEC-087), the event ledger behind `health().events` (SPEC-088), loss counts on a `flush()` result (SPEC-089), larger batches under a backlog and an exit drain that sends its backlog in batches, each fitted to what is left of the `shutdown()` budget once one has been delivered (SPEC-090, SPEC-105), an open span's events shipped on the worker's interval (SPEC-091), sinks counting what their destination did not confirm, with `KafkaSink` and `GooglePubSubSink` waiting for each batch's delivery reports (SPEC-093, SPEC-094), a resend after a lost reply counted in `SinkLosses.resent` (SPEC-095), `max_message_bytes` on `SQSSink` and `SNSSink` (SPEC-096), a lifecycle call made from inside the library never waiting on the call it is inside (SPEC-097), one stop signal per sink (SPEC-098), `SNSSink` writing SNS FIFO topics (SPEC-100), a sink behind a caller's wrapper closed after that wrapper (SPEC-101), a `NATSSink` resending the tail its deadline left unattempted and waiting out a publish abandoned less than one `publish_timeout` ago (SPEC-102, SPEC-104), a dead sink's repeated lines folded at exit (SPEC-103), and `RabbitMQSink` leaving open a connection it was handed (SPEC-107). Four of those specs changed nothing under `src/`: SPEC-085 (adversarial sink cells for the model test), SPEC-086 (the model test's time bound, its close count and a soak on request), SPEC-092 (a sink conformance corpus keyed on acknowledgement class) and SPEC-099 (a nightly soak of the model test, whose failed night blocks the PR queue until it is filed). Plus three library fixes with no spec: #375 (a type is named by the name its class stores), #378 (the error raised as both the driver's type and `SinkDeliveryError` is built from what the driver's class stores) and #379 (a type test reads the real type, never the value's `__class__`); a fourth pull request with no spec touched `src/`, #392, a test-harness fix that reworded one docstring and changed no behaviour. SPEC-106 was still a Draft at the tag and shipped nothing in it. One name added to `log_foundry`: `EventLedger`; the sink-level arguments and the new fields are listed in the notes' *Added* and *Changed*; nothing removed or renamed. Notes: `docs/release-notes/v1.3.0.md` |
| `v1.2.0` | SPEC-069 – SPEC-079 and SPEC-081 (the `stability-redesign` arc) and SPEC-083 — one bad event costing only itself at encoding in every sink, per-exception retry classification, the shared sink kit, the `deliver(batch) -> Verdict` contract and its delivery engine with the HTTP, SDK and driver sinks and the wrappers on it, the closed-guard helper, the lifecycle state moved into `Runtime` with one owed-close registry and checked transitions, one at-fork walk with `configure(sink_factory=)`, a bounded ownership record, and a forked child's waits cut short at its shutdown; plus nineteen library fixes with no spec: #311, #312 and #315 (HTTP `auth` and header refusals, `emit_via_deliver` made public, a raising hook costing only its chunk), #318 (an SQS FIFO message held behind a failing one is sent after its final send), #319 and #322 (every engine loss announced once, naming its deciding round), #337 – #343, #345 and #346 (a forked child's backoff, a sink graph containing itself, concurrent and shutdown-crossed `configure(sink=...)`, stop-signal hands with no library lock held, a forked child's `SQLiteSink`, the unconfirmed-swap line's `0s` documented as legitimate with no behaviour change in #343, the sink factory under no lock), #347 (a refused batch abandoned at once), #349 and #353 (stop-signal hands into a close) and #350 (unbindable SQL columns and a lone surrogate in `PostgresSink`). Names added to `log_foundry`: `Outcome`, `Verdict`, `SinkCounters`, `read_deliver` and `emit_via_deliver`, and `configure(sink_factory=)`; the sink-level additions are listed in the notes' *What did not change*; nothing removed or renamed. Notes: `docs/release-notes/v1.2.0.md` |
| `v1.1.0` | SPEC-056, SPEC-061 – SPEC-068 and SPEC-080 — the OTLP sink, `NATSSink` liveness and a bounded close, the exit drain fitted to `shutdown()`'s budget, assembly keys and scalars, a bounded and total baggage header, `int`-only `configure()` ceilings and sink arguments with `flush()`/`shutdown()` timeouts judged at entry, a total `continue_trace`, shutdown-expiry bookkeeping, and `@trace` judging its arguments by their real type; plus five library fixes with no spec, #286 and #287 (`HoneycombSink` counts the events Honeycomb rejects, and refuses a dataset that is not one path segment), #291 (HTTP base URLs, `DatadogSink`'s `site` and `SentrySink`'s DSN path), #295 (an HTTP sink URL carrying a user or password, a `SentrySink` host holding `%40`, and `SentrySink` never echoing the key in a DSN it refuses) and #300 (an `@` outside an HTTP sink URL's host, and a `SentrySink` DSN on port `0`). One public import path added, `log_foundry.sinks.otlp.OTLPSink`; no existing public name or signature changed. Notes: `docs/release-notes/v1.1.0.md` |
| `v1.0.2` | SPEC-057 – SPEC-059 — assembly bounded in work, one bad event costing only itself, and retry-safe drop counts in every sink; plus four library fixes with no spec, #255 (`LokiSink` epoch nanoseconds exact), #276 (`ElasticsearchSink` and `OpenSearchSink` count a `2xx` `_bulk` body with no readable verdict instead of ignoring it or re-sending), #283 (an HTTP sink decides by the status once a status line arrived, and never re-sends a `2xx` whose body it could not read) and #284 (the HTTP family refuses at construction a URL, method, header or credential `http.client` cannot send). SPEC-056 (OTLP) is a Draft and shipped nothing. No public name or signature changed. Notes: `docs/release-notes/v1.0.2.md` |
| `v1.0.1` | No SPECs — no library code changed. It publishes the README work that landed after the `v1.0.0` tag: the page rewritten to read as a released `1.0.0` (#240, which carries the widened freeze wording), its links made absolute so they resolve on PyPI (#242), and a Changelog project URL. Notes: `docs/release-notes/v1.0.1.md` |
| `v1.0.0` | SPEC-024 – SPEC-055 — the three pre-1.0 audit arcs, the API freeze, and the first release under semantic versioning. Notes: `docs/release-notes/v1.0.0.md` |
| `v0.10.1` | SPEC-023 — the first release carrying an SBOM |
| `v0.10.0` | SPEC-023, shipped **without** its SBOM; the GitHub Release is unrepairable (see the SPEC-023 delivery doc) |
| `v0.9.0` | SPEC-022, plus the extras-floor raise |
| `v0.8.0` | SPEC-021 |
| `v0.7.1` | SPEC-020 |
| `v0.7.0` | SPEC-018 + SPEC-019 |
| `v0.6.0` | SPEC-017 |
| `v0.5.0` | SPEC-016 |
| `v0.4.0` | SPEC-015 |
| `v0.3.0` | SPEC-013 + SPEC-014 |
| `v0.2.0` | the `log_forge` → `log_foundry` rename (no spec — a mechanical change) |
| `v0.1.0` | the first stable release |
| `v0.0.1` | the first tag cut, before the package was published under this name |
