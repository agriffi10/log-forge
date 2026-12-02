---
type: Decision
title: "A worker guard asks one of three questions, and the set is enforced rather than remembered"
description: "existence, liveness, and the **moment**: `held` reads thread liveness, and since SPEC-116 the marks a call on a caller's thread leaves inside a sink (`marked_by` says whose), for the close, and `claim_stop` is the moment asked as a transition, not a second predicate; `in_flight`, which read `draining` for the signal refresh, went with the refresh (SPEC-098). Ownership stopped being a question when one record replaced four. **None of the three takes the lifecycle lock.** The entry also carries the owed-close record (one record, armed by delivery and discharged at the close), the per-module roster floor, and when joining beats detaching. (SPEC-035, SPEC-040, SPEC-044, SPEC-045, SPEC-046, SPEC-054, SPEC-098; arch §9.2)"
---

> **Refined by SPEC-116 (2026-12-01).** The moment's close predicate reads one more thing: a log
> outside a span, or a sink flush `flush()` makes, marks the sink on its own thread, and `held`
> answers true for a marked sink, with no lock. `marked_by(sink)` says which threads' calls are
> inside, because whose mark it is decides what the closer does (the call's own is passed over,
> another thread's waited for). The predicate roster files `marked_by` as a base sentinel beside
> `held`. *A call on the caller's thread marks the sink it is inside, and no take hands off a
> marked sink*, in this area, carries the mechanism.

> **Refined by SPEC-098 (2026-11-20).** The moment carried two predicates because an abandoned
> drain answers them oppositely: `in_flight` for the signal refresh, `held` for the close.
> SPEC-098 deleted the refresh, `Runtime.in_flight`'s one reader, and `in_flight` with it; a
> sink holds one event of its own, so no guard asks whether replacing it is safe. `held`
> remains the moment's predicate, and the reasoning below for why the two differ is kept.

> **Superseded by SPEC-054 FR-002/FR-004 (2026-09-06).** It read *four questions* — existence,
> liveness, ownership, and ownership ∧ moment — while the library kept **four** records of which
> sinks were owed a close. One record replaced them, and "who owns this sink's close" then had one
> answer and stopped being a question a call site could get wrong. What survives of the conjunction
> is the moment on its own, carrying **two** predicates. The reasoning below is kept in full: it is
> what the merge had to preserve, and the four-question set is why it could be preserved.

**A worker guard asks one of three questions, and the set is enforced rather than remembered** — existence, liveness, and the moment (`architecture.md` §9.2). **The predicate roster that enforces it is kept** (SPEC-121): `tests/test_worker_predicate_roster.py` caught, in SPEC-054's merge, exactly the defect it exists for, the only retirement guard of `_worker_health` dropping out of the roster silently, so its value is settled and its cost, about half of it a seam lint over its own data table, is no longer an open question. The reasoning below is the four-question set's, kept because the merge had to preserve every one of its answers; read *ownership ∧ moment* as *the moment* throughout, and *ownership* as a question the one record answers by construction. That fourth question was new when this entry was written, and is the one site where the arc's own "ownership, not liveness" slogan is wrong: bare ownership skips the stop-signal offer for a worker whose shutdown has *finished*, leaving a live sink holding a set event that can never clear, and liveness alone un-skips for the whole drain and hands the drain thread an event nobody will set. Both measured. Three reviewers had each named a different site, each was fixed, and a fourth shipped — so the fix is not a fifth correction but `tests/test_worker_predicate_roster.py`, which derives every site from `decorator.py`'s AST and fails on one that declares no category. Its subject vocabulary is derived too, to a fixpoint: a function whose return value names the worker is itself a worker name, or `worker = _snapshot()` rebinds a guard's category behind a neutral name with everything green. A roster that hand-lists anything — sites or tokens — rots. (SPEC-035, arch §9.2) **SPEC-040 made each question a method on one owner** (`_lifecycle._state`), so a call site *selects* a question instead of composing one, and the seven globals it read became that object's state. **None of the four takes the lock** — four guards ask with it already held, so a non-reentrant acquire inside a question deadlocks, and `_get_worker`'s outer check is unlocked on the `@trace` hot path. The roster now walks **both** modules, and its floor is **per module**: one total is cleared by one module alone while every site in the other stops being checked (measured, 37 against a floor of 36, passing). **A refactor shrinks a derived roster as silently as a deletion does** — two of this spec's own lint rules went dead in the commit that renamed their subject, with the file still green, and widening the scope immediately filed two SPEC-042 sites that had gone unfiled for two specs. (SPEC-040, arch §9.2) **SPEC-044 then locked the reads that must stay consistent.** A question is a single atomic load, but *acting* on one is not, and five races lived in that gap: a `shutdown()` that read "no worker" and returned having stopped a worker built one instruction later (`health()` reading `retired=True` over a live drain thread), a `_get_worker` that discarded an unclosed sink's close record, a log call that cancelled the stop signal a close was waiting on (8.01 s of an 8 s backoff, both paths), a swap that closed a sink without recording it, and a forked child hooking a superseded one. The fences: a shutdown-in-progress **depth counter** — a boolean is not nestable and two concurrent `shutdown()` calls are documented as normal, so the first to finish lowered it while the second still ran, reproducing the defect verbatim; a rule that **no transition clears the orphan close record without deciding who performs that close**; and an in-flight-close registry keyed on the **moment**, not on retirement, because retirement would reverse SPEC-033 FR-004's requirement that a sink adopted after `shutdown()` still backs off. The fence is deliberately not permanent — a worker built after `shutdown()` **returned** still delivers, which `_worker_health` had already settled and a permanent retirement fence would have superseded silently. What stays open and is recorded rather than half-fixed: `shutdown(timeout=)` does not bound the live sink's `close()` on either path (both bounding mechanisms were built and reverted; the third needs an interruptible `Sink.close`), and ~~two concurrent `configure(sink=…)` threads still double-close a sink at the same rate as before~~ — **SPEC-045 found that item was the wrong way round** (and the concurrent half was real after all: serialized by `config._sink_lock`, 2026-11-11, `docs/decisions/public-api/`). (SPEC-044, arch §13) **The record of which sinks the orphan path owes a close for is a set, not a slot**, and the defect was never a sink closed twice: it was the **live** sink closed by nobody. Arming a second sink discarded the first, so an ordinary `info()` that resolved a sink and was preempted armed a superseded sink over the live one — measured `C.closes == 0` with every `configure()` call sequential on one thread, which is what rules out a lock around a call documented as not thread-safe. A sink written to *after* its close has something new to flush, so a second close is owed rather than spurious: refusing it was built and measured stranding 2 of 3 events on a wrapper graph and losing on 31 of 80 fuzz seeds against 0 before, and two narrower variants each still lost. The set removes the trade instead of choosing a side. `_orphan_closed_sink` stays separate and unchanged — it names a sink a swap left *open*, which is a different claim from one that was closed. **Every site that consumes the record needs its own test**: three of the four consuming loops were found by mutation, not review, and the swap's worker branch survived a truncating mutant even after its no-worker sibling had one. (SPEC-045, arch §13) **The owed closes then run concurrently and are all joined** (SPEC-046), because draining a set in sequence cost one slow close *times* the number owed — 8.02 s for four 2-second closes against a 1.0 s budget, and 11.4 s at 200 sinks. Reusing SPEC-030's detached closer is the obvious move and loses data twice over: the grace is what remains of the budget (completed 1 of 4) and caps at `DEFAULT_CLOSER_GRACE` regardless (a 3 s close delivered nothing). **Joining beats detaching wherever there is no budget left to protect** — it is strictly better than the sequential drain on both axes, cost falls and loss stays zero — which is the opposite of `_start_closer`'s refusal to fall back inline, and the difference is whose budget is at stake. The join is in a `finally`: without it a Ctrl-C abandoned every close *mid-write* where the sequential drain abandoned one and had not started the rest, trading a leaked resource for a corrupt one. A single `Sink.close` is still unbounded. (SPEC-046, arch §12, §13)

## History

### 2026-12-01

- **Kept** by SPEC-121: the predicate roster, whose weight `architecture.md` §12 asked about since SPEC-040 FR-005 AC-1, stays on SPEC-054's catch; that item is struck.
- **Refined** by SPEC-116, on Andrew's ruling Q4 of 2026-11-30 and his ruling of 2026-12-01:
  `held` reads the marks a call on a caller's thread leaves inside a sink, `marked_by` names whose
  they are, and both are filed in the predicate roster as the moment.

### 2026-11-20

- **Refined** by SPEC-098: `Runtime.in_flight` is deleted with the signal refresh, its one
  reader; the roster's `_lifecycle` floor fell from 106 to 90 with the 21 sites deleted.

### 2026-11-09

- **Refined** by SPEC-078: the owed-close record and the join rules now live in the close registry, `Runtime._closes`. The moment's close half — whether a close of a sink is in flight — is `_CloseRegistry.in_flight`, which both `Runtime.in_flight` and `Runtime.held` end in; the three questions are unchanged. `Runtime.state` reads the stored state now, so its three roster sites moved to `Runtime._move`, and `_swap_sink`'s decline in `DRAINING` with no live worker is filed as liveness. The roster files the registry's reads of `_in_flight` too, through the `in_flight` token's over-match, and the `_lifecycle` floor rose from 47 to 53.

- **Refined** by SPEC-077: the guards' home, `_lifecycle._Lifecycle`, is now `Runtime`, and `_state` is still its one instance, so every question is unchanged. `Runtime.state` is a fourth lock-free reader, for the same reason the three questions take no lock. It is an observer that nothing in `src/` reads, and it is not a fourth question a guard may ask. The predicate roster files three of its sites, and the `_lifecycle` floor rose from 44 to 47. See *Lifecycle state has one holder, Runtime*.

### 2026-11-03

- **Clarified** by SPEC-062: `Worker.claim_stop(deadline)` is filed as the moment, asked as a transition (it sets `_stopped`, records the deadline and takes `Worker._lock`), so the category still carries two predicates and the fence says so.

### 2026-09-06

- **Reversed** by SPEC-054 FR-002/FR-004: it read four questions, and now reads three.

### 2026-09-01

- **Corrected** by SPEC-045: the two-concurrent-`configure` item was the wrong way round.

### 2026-08-09

- **Settled.**
