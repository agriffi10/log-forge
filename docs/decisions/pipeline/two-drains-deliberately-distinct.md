---
type: Decision
title: "Two drains, deliberately distinct"
description: "`shutdown()` is terminal once it has stopped a worker, not before; `flush()` drains on demand and leaves everything running. A frozen-not-exited process needs the second, and `atexit` never runs there, so neither the exit drain nor the exit's close of a sink handed and never written happens. (SPEC-013, SPEC-112)"
---

**Two drains, deliberately distinct** — `shutdown()` is terminal once it has stopped a worker (stops the worker, closes the sink), and not before: after a `shutdown()` that found no worker, a later traced call starts one, which a later `shutdown()` stops (SPEC-044 FR-001, SPEC-078 FR-004); `flush()` drains on demand and leaves everything running. A frozen-not-exited process (serverless) needs the second, and `atexit` never runs there, so neither the exit drain nor the exit's close of a sink handed to `configure()` and never written to happens there (SPEC-112 FR-002). (SPEC-013)

## History

### 2026-11-30

- **Corrected** by SPEC-112 FR-003, under Andrew's ruling Q3 of 2026-11-30: the fence and body
  said `shutdown()` is terminal without qualification. It is terminal once it has stopped a
  worker; a `shutdown()` that found no worker stays non-terminal, the behaviour SPEC-044 FR-001 and
  SPEC-078 FR-004 already pin. The fence and body also say that, in a frozen process, the exit's
  close of a sink handed and never written never happens (SPEC-112 FR-002).

### 2026-07-22

- **Settled.**
