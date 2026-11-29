---
type: Decision
title: "A raised call and an unadjudicated reply are each settled through one helper in `_rounds`"
description: "a batch call that raised is settled through `_rounds.settle_raised`, a reply nobody could adjudicate through `_rounds.lose_unadjudicated`, and an entry still failing takes `still_failing_line`; `tests/test_settlement_shape_roster.py` refuses either shape written by hand under `sinks/` outside its home and two named exemptions, `_Writes.lose` and `StdoutSink._lose`. Do NOT format a line before the engine calls it, or pass the counter's name as a parameter. (SPEC-106)"
---

**Each settlement has one home** (SPEC-106). Nine sites settled a raised batch call by hand, in
their own order and spelling: each position `RETRYABLE` or `REJECTED` as the sink's predicate
answered, the positions marked as possibly landed, and the carried events added to the round's
`Lost` under `When.LAST` for a retryable raise and `When.ALWAYS` otherwise. Four sites chose
`When.LAST` or `When.ALWAYS` from `RunContext.resends_unknown`, counted `dropped_unadjudicated`
under it and announced one line under it. `settle_raised` and `lose_unadjudicated` now do those
steps and nothing else: `settle_raised` builds no `Lost`, calls no `register()` and counts
nothing, so a site that does any of those keeps doing it around the call. The sink's `except`
handler that asks `is_retryable(self._retryable_error, err)` stays in the sink, as
`tests/test_classify.py` requires. Nothing a caller can observe changed, which
`tests/test_settlement_differential.py` holds with literals recorded before any source moved.

**`reached` defaults to `None`**, the default of `mark_may_have_landed` and of `Called.reached`,
which asks the exception's class. A site added later that says nothing gets the answer
`mark_may_have_landed` would give and does not mark every raise by omission. The shipped sites all
pass it; the five that pass `True`, because their client retries inside the call, are told apart
from a default by a builtin `ConnectionRefusedError`, which that class says never left.

**`MongoDBSink` passes `mark=False`, never `reached=False`.** MongoDB never marks (*A resend after
a send that may have landed is counted, and its key is the event's `log_id`*). `mark=False` says
that; `reached=False` would make the same call while claiming something else, that the insert
never left.

**The grouping key is `raised <kind><suffix>` at every site.** A `Lost` groups by
`(when, key, attempts)`, and the prefix keeps an exception class named `entry` or `held` apart
from the `entry` and `held` groups that share a `Lost` with a raise in `settle_keyed`. At the
seven sites outside `_rounds` the raise is the only thing that adds to its `Lost`, so prefixing
every key merges no group, splits none and keeps the first-seen order. The key is never written;
what a caller reads is that two error types in one round are two lines.

**The unadjudicated line is handed over whole, as a zero-argument callable.** Each site keeps its
own `lambda` around `_diag.lost(...)`. The engine formats a line after the run's counts are
committed; formatting it in the round would move a fault in formatting into the round, which the
engine reads as a round that raised and counts differently. And `tests/test_diag.py` reads the
arguments of every `_diag` writer call, so a detail built outside one would leave that roster's
view. **No line text is formatted earlier than it was, and every detail stays inside a `_diag`
call.** The counter's name is the literal `"dropped_unadjudicated"` inside the helper, because
`tests/test_deferral.py` refuses a run-context count whose counter it cannot read.

**`HTTPSink._unadjudicated` is a site, not an exemption.** Its body was the same three statements,
and an identical copy behind an exemption row is what this decision removes. The method keeps its
name, signature and return, and the HTTP family still counts an unreadable `2xx` through it.

**Out, and why.** `HTTPSink._exchange` decides the same rule for a request that raised but adds
to no `Lost`. A refused hand-off in `KafkaSink._round` and `GooglePubSubSink._round` has no
exception to classify and makes no mark. `MongoDBSink._settle_bulk` and `NATSSink._register` ask
`resends_unknown` but count no `dropped_unadjudicated`. The file and stream sinks' lose tail
(`_Writes.lose`, `StdoutSink._lose`) writes the raised shape beside a second group sharing its
`Lost` and its `whole`, and is the roster's two exemptions. The roster reads one spelling of each
shape: a rule chosen by an `if` statement, or a raise settled with no `Lost`, is not found, and
behaviour is held by the differential test rather than by the roster.

**Do NOT** write either settlement by hand in a sink, format a line in the round, or take the
counter's name as an argument.

## History

### 2026-11-29

- **Settled** by SPEC-106: three helpers in `sinks/_rounds.py`, fifteen sites moved onto them, and
  a roster refusing the hand-written shapes outside their homes.
