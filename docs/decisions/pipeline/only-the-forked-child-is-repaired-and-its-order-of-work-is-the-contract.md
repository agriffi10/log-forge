---
type: Decision
title: "Only the forked *child* is repaired, and its order of work is the contract"
description: "`_diag`'s exit fold window withdrawn first, taking no lock, then the inherited ownership record pinned, then the global-lock roster, then one walk from the runtime's roots, whose first step re-initialises every stop signal the library made in place (SPEC-098), then inherited buffers, then the registered handlers — a lock re-initialised after a handler that takes it is a handler that hangs. `before` does not run for a C-level fork at all, and the repair is never wrapped in `gc.disable()`. (SPEC-039, SPEC-079, SPEC-081, SPEC-098; arch §9, §13)"
---

> **Refined by SPEC-098 (2026-11-20).** The walk now opens with the stop-signal seed
> (`_seed_signals_after_fork`): every event the library made is re-initialised in place and
> entered in the walk's memo as its own replacement, so the walk leaves each where it is, and a
> raise there is announced rather than skipping the walk. It runs before any handler, so no
> handler meets an event the parent held.

**Only the forked *child* is repaired, and its order of work is the contract** — `_diag`'s exit fold window withdrawn first, then the inherited ownership record pinned, then the package's global locks and events from one roster, then one walk from the runtime's roots, then inherited buffers, then the registered handlers, because a lock re-initialised after a handler that takes it is a handler that hangs on the child's only thread. `before` does not run for a C-level fork at all (uWSGI calls `PyOS_AfterFork_Child` only), so the child handler must be sufficient regardless.

**The pin comes first, before anything can drop a reference** (SPEC-081). The ownership record holds a sink the library no longer holds only weakly, so a child that let one be collected would run its finalizer, which can close the parent's transport. `_lifecycle._pin_inherited`, registered through `_fork.register_pin`, makes strong every inherited entry whose sink is alive before the rebind of `reacquired_in_child` (which drops a list that may hold one), before the roster and before the walk. It takes no lock, because the child is single-threaded while the at-fork handlers run and the record lock may still be a parent thread's; a fault in it is absorbed and announced, and the rest of the repair still runs. Another library's `after_in_child` handler registered before this package's runs before the pin, which is a residual in arch §13. The walk's marking frontier now seeds from the record's live entries other than a closed sink of a shipped class exactly, and a trip marks the inherited heap instead (`docs/decisions/sink-lifecycle/`).

**The package's global primitives are listed, in one roster held complete by a derived test; everything else is reached by one walk from the runtime's roots** (SPEC-079). `_fork._GLOBAL_PRIMITIVES` names the locks and events the package holds as module state; `tests/test_fork_roster.py` holds it complete from both sides, a live sweep of every module global and an AST scan of every class that assigns a primitive to `self`, so a global lock with no entry fails by name. The walk, registered by `_lifecycle` as `_walk_after_fork`, starts from the configured sink, the worker and the late worker: its repair frontier replaces the locks and events of every package holder it reaches and collects the re-acquisition hooks, and its marking frontier follows what the repair frontier forwarded and then the records, within a visit ceiling. One identity memo is shared by the roster and the walk, so the worker's `_stop` stays the roster's `_state._stop`, the one object `Runtime.refresh_stop_signal` gives both. A sink's `log_foundry_stop_signal` is its own event since SPEC-098, not the worker's; the walk's first step, the seed, enters each such event in the memo as its own replacement, so a sink and every wrapper forwarding to it keep one object. An AST lint still forbids a primitive built where the repair cannot write it back. The roster replaced a derived walk over every package module, which was unbounded, read every container with `list(container)` and ran hostile sink code; the walk's reads are static.

The worker is rebuilt **in place** with a replaced queue *object*; a retired parent forks a retired child. What the walk cannot reach is the caller's and is recorded, not half-fixed — including the shared sink, which both processes also *close*. **The repair is never wrapped in `gc.disable()`**, and that was built rather than assumed: it hides a macOS crash instead of fixing one — a forked child that finalizes an inherited, unclosed `sqlite3.Connection` faults inside Apple's `os_log`, and suppressing collection during the repair only greens a child that exits immediately, while re-enabling the collector in a child whose parent had disabled it. arch §13 carries the mechanism. (SPEC-039, SPEC-079, arch §9, §13)

**The fold window is withdrawn before the pin** (SPEC-103). A sink can fork from inside an exit
batch's folded call, which leaves the child's only thread with `_diag`'s fold window open on the
parent's table. Every line the repair writes would then be recorded there and erased, unwritten,
by the worker's reset. So `_fork._reinit_after_fork` calls `_diag.withdraw_fold_in_child()` before
anything that can write a line. It is a thread-local store and takes no lock, so it cannot hang on
a lock a parent thread held; the roster then replaces `_diag._FOLD_LOCK`. It is a step of the one
handler rather than a second `os.register_at_fork` registration, because the package holds to one.

## History

### 2026-11-30

- **Corrected** by SPEC-111: the memo paragraph no longer says a sink's `log_foundry_stop_signal`
  is the worker's `_stop`, which has been false since SPEC-098 made it the sink's own event. The
  memo keeps the worker's `_stop` and `_state._stop` one object, and the seed keeps each sink's
  own event; the order of work and the fence are unchanged.

### 2026-11-20

- **Refined** by SPEC-098: the stop-signal seed is the walk's first step, before any sink is
  reached.

### 2026-11-17

- **Refined by SPEC-103.** The withdrawal of `_diag`'s exit fold window joined the order of work as
  its first step, ahead of the pin, and `_diag._FOLD_LOCK` joined the roster. The entry's count of
  the roster, which still read nine, now names none: the roster is `_fork._GLOBAL_PRIMITIVES`,
  held complete by `tests/test_fork_roster.py`.

### 2026-11-13

- **Refined by SPEC-081.** The pin of the inherited ownership record joined the order of work as its first step, ahead of the roster, because the record now holds a superseded sink only weakly and a child must not let an inherited one be collected. The roster, the walk, the buffers and the handlers keep their order behind it.

### 2026-11-11

- **Roster grown to nine.** `config._sink_lock`, which serializes concurrent sink changes (`docs/decisions/public-api/`), joined beside `_config_lock`.

### 2026-11-10

- **Refined by SPEC-079.** "The repaired roster is derived, never listed — a walk over this package's own objects" became the global primitives **listed** in one roster held complete by a derived test, and everything else reached by one walk from the runtime's roots. The order of work is kept, with the roster as its first step and the walk as its second.

### 2026-08-10

- **Settled.**
