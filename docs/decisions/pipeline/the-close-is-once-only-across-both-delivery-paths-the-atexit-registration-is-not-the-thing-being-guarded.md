---
type: Decision
title: "The close is once-only across both delivery paths; the `atexit` *registration* is not the thing being guarded"
description: "the arming fires **before** the emit, because what must be recorded is that an event is about to *reach* the sink; keying on the lazy default sink is the phrasing that misses it, and since SPEC-112 a sink of the package's own handed as `sink=` and never written to is closed once at exit, by a close-only handler registered only while no library handler exists; the exit's close stops at shipped sinks (Andrew, 2026-11-30). **A close in flight is waited for, not returned through** — both paths empty their record before an unbounded `close()` runs, so `atexit` returned through a close still delivering; the wait takes the call's one closer grace, fixed once per `shutdown()` by the close registry and shared by every graced wait of that call. (SPEC-004, SPEC-030, SPEC-031, SPEC-050, SPEC-078)"
---

**The close is once-only across both delivery paths; the `atexit` *registration* is not the thing being guarded** — a process that only ever logs outside a span builds no worker, so nothing owned its sink's close and nothing performed it. The arming lives in `api._log`'s orphan branch and fires **before** the emit (`api.py`, `_note_orphan_emit` ahead of the delivery), because what has to be recorded is that an event is about to *reach* the sink: keying on a configured sink is the obvious phrasing and is wrong for the lazy default, since `configure()` runs `_ensure_sink()` unconditionally and would close a `StdoutSink` nothing was ever written to. ~~A sink handed as `sink=` and never written to is never closed~~ — reversed by SPEC-112 FR-002 (Andrew's rulings Q2 and Q16 of 2026-11-30): such a sink is closed once at exit, never by `shutdown()`. The drain's one registration stays where it is; `configure(sink=…)` registers a close-only handler beside it only while no library handler exists, so the drain, registered later, runs first, and the closes run once, whichever handler reaches them first, which is what keeps a second handler from closing twice. One `atexit` handler covers both paths — `_shutdown_worker` drains a worker if there is one and closes the orphan sink otherwise — which is what makes a single registration under the existing flag correct. Two handlers double-close (`atexit` runs LIFO) and reusing the flag for a worker-only handler costs a mixed process its exit drain (SPEC-004 FR-005); **both traps are green against every in-process test**, and trap A is caught by exactly one test in the suite — the orphan→span subprocess case. A live worker still owns the close, which is what makes a mixed process one `close()` in either order, and it inherits the worker's reasons for *not* closing (an expired shutdown leaves the sink open). No worker is created to answer any of this: `health().retired` is synthesized from a module flag, the same refusal `_swap_sink` and `_flush_worker` already make. `submitted_after_shutdown` is deliberately **not** incremented here — SPEC-030 defines it as a submission queued where nothing will drain it, and a later orphan log is refused at a closed sink and announced, which is not the same claim; `retired` alone is what stops being vacuous. (SPEC-031 FR-006, arch §13) **A close in flight is waited for, not returned through** (SPEC-050 FR-002). Both paths empty their record — `_sink_closed`, `_orphan_owed` — before an unbounded `close()` runs, so a second caller found nothing owed and returned instantly; where the first is a background thread and the second is `atexit`, the interpreter exits through a running close and kills it. Measured with a close-is-delivery sink: twelve events dead in its buffer at 0.31 s, nothing on stderr. The in-flight close is an `Event` in a **slot** and not a flag beside a permanent event — the orphan close is not once-only, so a second window would be unwaitable behind an event still set from the first, and a child inherits `None` rather than a set-or-clear question `_fork._fresh_primitive` would answer wrong. The wait is `min(DEFAULT_CLOSER_GRACE, remaining)` on **both** paths: taking the whole budget would make a *stuck* close cost thirty seconds at an exit where it costs none, and a flat cap on one path alone made the same `shutdown(timeout=0)` return in under half a second through the worker and take the whole two seconds through the orphan record. **It is one grace per call** (SPEC-078 FR-002). The bystander wait and `join_closers` each computed that bound independently, so a swapped-out close the shutdown did not take was waited on by both: `shutdown(timeout=30)` measured 4.00 s on the worker path and 4.01 s on the orphan path against a 2.0 s grace at `fda134a`. The close registry (`_lifecycle._CloseRegistry`) now fixes one end instant per `shutdown()` call, `_Operation.grace_end`, at the first graced wait the call makes — after the inline close, so SPEC-030's order holds — and every graced wait of that call ends at it: the bystander wait and the join of detached (`GRACED`) closes that replaced `join_closers`. A call with nothing graced to wait on fixes none. A shutdown's own fan-out closes (`JOINED`) are still joined in full, as SPEC-046 measured necessary; only detached closes get the grace.

## History

### 2026-12-01

- **Marked, rule unchanged.** SPEC-118 FR-001 (Andrew's ruling Q10 of 2026-11-30) made
  `AzureEventHubsSink` and `NATSSink` leave an injected client open, so the reason the 2026-11-30
  entry gives for treating such a sink as the caller's, that its close calls into the caller's
  object, no longer holds for those two. The exit still classifies them as the caller's own
  (`_fork._holds_an_injected_client`); SPEC-118 left that classification alone, because changing it
  is a change to the exit in `_lifecycle.py`, and filed it under `docs/architecture.md` §12. The
  marker sits in that entry.

### 2026-11-30

- **Narrowed** by Andrew's ruling of 2026-11-30, after SPEC-112's fourth diff review: the exit's
  close stops at shipped sinks. It closes a handed, never-written sink only when every sink its
  graph read finds is the package's own (a shipped class, or a subclass that inherits its
  `close`), with no `weakref.proxy` and no `CallbackSink` `on_close` among them; a caller's own
  sink class stays open as in 1.3.1, and the README tells callers to close it. He chose this over
  a wider reach because a static read cannot see everything a caller's code reaches: a proxy, a
  helper object, a nested container, a bound method or a closure each hid a member, and the exit
  closed it a second time. A shipped sink over a client, producer or connection the caller
  injected is the caller's too, since its close calls into the caller's object (*superseded in
  part by SPEC-118 FR-001: the close of an `AzureEventHubsSink` or `NATSSink` no longer calls into
  an injected client; the classification is unchanged for them, and whether it should change is
  open in `docs/architecture.md` §12, "The exit still treats `AzureEventHubsSink` and `NATSSink`
  over an injected client as the caller's own…"*). Once the library
  has closed such a sink in the process, alive or collected since, or while one it writes to is
  alive, the exit closes none of them, since that sink's
  `close()` reached a handed sink through a closure and closed it again (measured); and a shipped
  sink the caller closed itself is skipped where its closed guard shows it.
- **Partly reversed** by SPEC-112 FR-002, under Andrew's rulings Q2 and Q16 of 2026-11-30: a sink
  handed as `sink=` and never written to is now closed once at exit, never by `shutdown()`, by the
  drain handler's exit function or a close-only handler that `configure(sink=…)` registers only
  while no library handler exists. Keying on the lazy default stays wrong, and the drain's one
  registration stays where it is. The fence's "the arming fires after the emit returns" is
  corrected to "before", which the code does and `api.py` states.

### 2026-11-09

- **Refined** by SPEC-078 FR-002: the grace is spent once per call. `join_closers` is gone; the
  close registry's `wait_graced` ends every graced wait of a `shutdown()` at the call's one
  `grace_end`, which removed a second grace (4.00 s against 2.0 s at `fda134a`). The once-only
  close and the wait on a close in flight are unchanged.

### 2026-09-02

- **Settled.**
