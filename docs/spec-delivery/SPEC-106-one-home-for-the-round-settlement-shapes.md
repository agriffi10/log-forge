# Completed Spec — SPEC-106: One Home for the Round Settlement Shapes

## What was completed?

- **Three helpers in `sinks/_rounds.py`**, each in its `__all__`: `settle_raised` (a batch call
  that raised: the positions' outcomes, the possibly-landed mark and the `raised_line` line under
  `When.LAST` or `When.ALWAYS`), `lose_unadjudicated` (a reply nobody could adjudicate: the
  `dropped_unadjudicated` count and the line, under the rule the run's `resends_unknown` gives),
  and `still_failing_line` (the line for an entry still failing when the rounds run out).
- **Fifteen sites moved onto them.** Nine raised-call sites: `settle_keyed`, `settle_positional`,
  `AzureEventHubsSink._settle`, and `_round` in `ClickHouseSink`, `_RedisSink`, `PostgresSink`,
  `RabbitMQSink`, `SocketTransport` and `MongoDBSink`. Four unadjudicated sites: three in
  `_rounds.py` and the body of `HTTPSink._unadjudicated`, whose name, signature and return are
  unchanged. Two still-failing sites, in `settle_keyed` and `settle_positional`.
- **Three new test files.** `tests/test_settlement_differential.py`, committed alone and recorded
  at the build's base before any source moved, drives every site through the real sinks and
  compares with literals; `tests/test_settlement_helpers.py` calls the three helpers directly;
  `tests/test_settlement_shape_roster.py` refuses either shape written by hand outside its home,
  with `_Writes.lose` and `StdoutSink._lose` as its two named exemptions.
- **Nothing a caller can observe changed**: no line, order, counter, verdict, `resent` count or
  public name. The decision is *A raised call and an unadjudicated reply are each settled through
  one helper in `_rounds`* (`docs/decisions/sink-delivery/`).
- **Deviations**, one line each:
  - The baseline commit became `a03c1fa9`, the build branch's base (the spec's Revision history).
  - The roster carries six static findings functions beside FR-004's two rules, holding criteria
    the rules cannot see: FR-001's eighth, FR-002's second and sixth, FR-003's third and fourth.
  - The build ran mutants beyond the spec's eleven, and the corpus gained the cases they showed
    were missing.

## What changed from earlier specs?

- `tests/test_http_rounds.py`'s `_unadjudicated_writers` (SPEC-073) reads a call of
  `lose_unadjudicated`, bare or as an attribute, as a count; its expected list is unchanged.
- The grouping key of a raised call inside `Lost` is now `raised <kind><suffix>` at all nine
  sites. It is never written anywhere.

## Verification

The six gates green, and every mutant the build ran killed. The differential file is green under Linux Python
3.12 and 3.13 and on macOS, and the integration suite is green locally against the real services.

One mutant a reviewer ran survives the whole suite, and it is equivalent: replacing `When.ALWAYS`
with `When.SETTLED` in `lose_unadjudicated` changes nothing, because every event its callers settle
is `UNKNOWN`, and a run that does not resend an `UNKNOWN` can never fail (`_tally` in
`sinks/_engine.py` computes `failed = ... and not unknown`). So the "however the run ends" half of
FR-002's third criterion has one reachable ending, and nothing can hold its failed-run half.
