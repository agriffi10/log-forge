---
type: Decision
title: "What GitHub reports for a night its job timeout kills stays unmeasured until a night ends that way"
description: "the PR queue blocks on a scheduled soak night that ends `failure` or `timed_out` and passes over a `cancelled` one; whether GitHub reports a night its 30-minute job timeout kills as `timed_out` or `cancelled` is not measured, and the queue is not changed on a guess. (SPEC-099, SPEC-121)"
---

**What GitHub reports for a night its job timeout kills stays unmeasured until a night ends that
way.** `soak_verdict` in `scripts/pr-queue/queue.sh` blocks the queue on a scheduled night of
`model-soak.yml` whose conclusion is `failure` or `timed_out`, and passes over a `cancelled` one.
The workflow keys a night's concurrency group on its own `run_id`, so nothing but the job's
`timeout-minutes: 30` or a person cancels a night, and no run in this repository has ended on that
timeout. If GitHub reports such a night `cancelled`, a night that met a hung item and ran slow
enough to be killed would pass the queue unseen; that takes a night more than a third slower than
the slowest measured and a hung item at once (SPEC-099 FR-003's dispatch bound). The first night
that ends on the timeout settles it: its conclusion is read then, and the queue changed if it reads
`cancelled`.

**Rejected:** measuring the conclusion now with a throwaway workflow whose job sleeps past a
one-minute `timeout-minutes`, and treating a cancelled scheduled night as failed with a plant in
`scripts/pr-queue-soak-test.sh`, the item's closer. The case needs two rare events at once, and
the measurement is a workflow added to the repository to answer it.

**Do NOT** change how the queue reads a `cancelled` night without a run that shows what a killed
night reports.

## History

### 2026-12-01

- **Recorded** by SPEC-121 from `architecture.md` §12 (*No run here has shown what GitHub reports
  for a night its job timeout kills*), as a decision rather than an open item.
