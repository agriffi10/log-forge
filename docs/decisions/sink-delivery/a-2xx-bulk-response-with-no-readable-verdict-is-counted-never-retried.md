---
type: Decision
title: "A 2xx _bulk response with no readable verdict is counted, never retried"
description: "an unreadable, undecodable or non-object 2xx `_bulk` body settles its chunk: no raise, no retry, but `sent` goes to `dropped_unadjudicated` with a may-have-landed line. An object with `errors` absent or false beside a non-empty `items` still reads as success, unverified; one with neither key, or with an empty `items` for a chunk that sent events, is counted (SPEC-093, SPEC-113)."
---

**A 2xx `_bulk` response with no readable verdict is counted, never retried** — when
`ElasticsearchSink` (and `OpenSearchSink` through it) gets a 2xx whose body cannot be decoded for
any reason — syntax, encoding, nesting past the decoder's recursion guard, memory — or decodes to
something other than an object, the chunk is settled: `emit` does not raise and the worker does not
re-send it, because a 2xx is not provable non-delivery and a re-send would duplicate whatever
landed. It is also **counted**: the chunk's `sent` goes to `dropped_unadjudicated`, with one
`_diag.lost` line saying the events may have landed. This extends *A positional response
adjudicates all of a chunk or none of it* from a misaligned array to a body with no array at all,
for the same reason: the per-item verdict lives in the body, so without one the server has not
confirmed these events, and invariant 2 forbids losing them silently. A body that could not be read
off the connection at all — cut short, stalled or reset after the status line — takes the same
route: `HTTPSink._attempt` hands it over as an `_UnreadBody`, equal to `b""`, which the sink asks
`_read_failed` about before it decodes anything (*After a status line the status decides; a 2xx
whose body cannot be read is never re-sent*); before SPEC-070 it arrived as plain `b""` and took
this route because `json.loads` refuses it.

**Rejected: settling silently.** Before this decision an undecodable body returned with every counter
at zero, and a too-deep one raised `RecursionError` out of `emit`, so the worker re-sent a batch the
server had indexed and never sent the chunks after it. The first fix settled the too-deep body
silently, and a system-frame review reproduced that as a clean `flush()` with zero losses while the
destination answered every POST with an unreadable 200. Counting changes no retry behaviour: the
counted branch returns the same `False` the silent one did, and `failed` is a documented upper
bound, so counting a body that did land is allowed.

**An object with neither `errors` nor `items` is counted** (SPEC-093 FR-003). It cannot have
adjudicated any item, so `_outcomes` gives it up through `HTTPSink._unadjudicated`, the route an
undecodable body takes: `{}` and an error document such as `{"error": {...}, "status": 500}` go to
`dropped_unadjudicated` with a may-have-landed line, never resent. This applies decision A's principle,
that a reply which names no verdict is never counted as delivered (*A batch reply that names no event
adjudicates none of it*), and was decided in session. **So is an object whose `items` is a list with
no entries**, for a chunk that sent events, whatever `errors` says beside it (SPEC-113 FR-004,
Andrew's ruling Q14): it names none of the events, so `_outcomes` sends it to `_unadjudicated`
before the `errors` test. ~~It is read as success, unverified, and the sink
does not check that it is `_bulk`-shaped, so `{"error": {...}, "status": 500}` and an `items` array of
errors with no `errors` flag both count nothing.~~

**Not decided here: an object with `errors` absent or false beside a non-empty `items`.** It still reads as
success, unverified, and so does `{"errors": false}`, so an `items` array of errors with no `errors`
flag counts nothing. Routing an absent key to unadjudicated would charge every success from an
endpoint that omits it, which Astra's OpenSearch-compatible `_bulk` appears to do by its source. It
belongs with the Astra profile; `docs/architecture.md` §12 records the exposure.

**OTLP reads the same shape differently, on purpose** — ~~SPEC-056 FR-004 settles an unreadable 2xx
OTLP body without a count~~, because a protobuf response is legal there. Do NOT copy either reading
into the other sink.

> **Superseded in part by SPEC-070 FR-004:** a `2xx` OTLP body that could not be read off the
> connection is now counted on `dropped_unadjudicated` like this sink's; what OTLP still settles
> without a count is an empty, undecodable or non-object body. The decision lives in *A 2xx this
> sink cannot read is counted, and the `_bulk` reading is argued, never inherited*, and the one
> difference left is row 4 of *The sinks keep four declared exceptions to their shared rules*.

## History

### 2026-11-30

- **Refined** by SPEC-113 FR-004, on Andrew's ruling Q14: a `2xx` object whose `items` is empty,
  for a chunk that sent events, is counted on `dropped_unadjudicated` and never resent, whatever
  `errors` says, where `{"items": []}` and `{"errors": false, "items": []}` read as success. The
  fence and the undecided case now name a non-empty `items`.

### 2026-11-20

- **Refined** by SPEC-093 FR-003: a `2xx` object carrying neither `errors` nor `items` is counted on
  `dropped_unadjudicated` and never resent, where it read as success. The fence's last sentence now
  reads that an object with `errors` absent or false beside `items` still reads as success,
  unverified, and one with neither key is counted.

### 2026-11-07

- **Marked.** SPEC-070 FR-004: the unreadable body arrives as an `_UnreadBody` the sink asks about
  first, and OTLP now counts an unreadable body too; the OTLP paragraph carries a superseded marker.

### 2026-11-03

- **Refined.** A body read that fails after a `2xx` status line now reaches this route as `b""`,
  where it used to raise `IncompleteRead` out of `emit` or be retried as a connection error.
- **Settled.** A too-deep body raised out of `emit` and was retried; the fix routes every unreadable
  or non-object 2xx body to the unadjudicated count.
