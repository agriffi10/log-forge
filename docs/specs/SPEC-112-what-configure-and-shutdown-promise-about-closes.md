---
type: Spec
id: SPEC-112
title: "What configure() and shutdown() Promise About Closes"
description: "Closes five open items in architecture.md §12 about what configure() and shutdown() promise about closing a sink: a sink the library has closed is refused when it is handed back, a sink handed over and never written to is closed once at exit, a shutdown() that found no worker is documented as not terminal, a refused frame read no longer makes configure() raise, and invariant 3 stops saying the closer grace bounds the live sink's close."
spec_status: Completed
depends_on: [SPEC-045, SPEC-081, SPEC-097, SPEC-101, SPEC-111]
arc: section-12-triage
arc_order: 1
---

## Overview

A caller hands sinks to `configure()` and expects two things: that every sink is closed once, and
that handing a sink over is either accepted and works or is refused at the call. Five open items
in `docs/architecture.md` §12 (`### Open`) record where the library breaks one of those
expectations or describes itself falsely. A sink the library has already closed can be handed
back, after which it loses every later event. A sink handed over and never written to is closed in
some orders of calls and left open in others, and an unused `FileSink` keeps its descriptor. The
README calls `shutdown()` terminal where a `shutdown()` that found no worker is not. An audit hook
that refuses a frame read makes `configure(sink=…)` raise an exception its `Raises:` does not name.
And invariant 3 says the closer grace bounds the exit, where it bounds only a swapped-out sink's
close.

The five items, by their bold headlines in §12 (their `#` on the triage page in brackets):

1. *A sink the library has released loses every later event when it is handed back, and two
   documents disagree about whether handing it back is allowed* (#2).
2. *A sink that never receives an event is closed in some orders of calls and left unclosed in
   others* (#77).
3. *A `shutdown()` made before anything is logged is not terminal* (#78).
4. *An audit hook that refuses `sys._getframe` makes `configure(sink=...)` raise outside its
   documented `Raises:`* (#46).
5. *`DEFAULT_CLOSER_GRACE` does not bound the live sink's close* (#59).

This is Spec A of the triage page `docs/audits/2026-11-30-section-12-triage.md` (PR #438), the
first spec of the arc `section-12-triage` (`docs/specs/ARCS.md`). Each FR closes one item.

**Andrew's rulings, all of 2026-11-30, which this spec builds and does not reopen.**

- **Q1 (#2):** a released sink handed back to `configure()` is refused with a named error. Q1 left
  one question open, whether a released sink that keeps accepting after `close()` is refused too.
  **Andrew ruled on it the same day: every released sink is refused**, including `BufferingSink`,
  `MemorySink`, `NullSink` and `CallbackSink`, which accept after `close()`.
- **Q2 (#77):** the library closes a sink it was handed and never wrote to, so an unused
  `FileSink`'s descriptor is freed.
- **Q3 (#78):** a `shutdown()` that found no worker stays non-terminal, and the README is
  corrected.
- **Q13 (#59):** invariant 3's sentence is corrected, and the live sink's close stays inline.
- **Q16 (#77 with #78):** a sink that was never written to is closed at exit, not by `shutdown()`.

## Scope

### In Scope

- **FR-001 (#2):** `configure(sink=X)` raises `ValueError` when X, or any sink in X's graph, is a
  sink this process has closed or is closing. Nothing changes before the refusal. The decisions,
  invariants, README, docstrings and tests that say a hand-back is supported are corrected.
- **FR-002 (#77):** the exit drain closes, once, every sink handed through `configure(sink=…)`
  that the library never armed and that is still alive. `shutdown()` does not close it, and a swap
  that displaces it does not close it. The drain's `atexit` registration keeps its place, and
  `configure(sink=…)` registers a close-only handler only where no library handler exists yet.
  Invariant 5's title and observable are rewritten, and the #77 rows become a test table.
- **FR-003 (#78):** documentation only. Every site that calls `shutdown()` terminal without
  qualification says it is terminal once it has stopped a worker and not before. A gate holds the
  README to it.
- **FR-004 (#46):** a refused `sys._getframe()` read in `config._change_sink` is read as no frame,
  and a refused frame read in `_on_stack` reads as "not on the stack". `configure()`'s `Raises:`
  stays true.
- **FR-005 (#59):** documentation only. Invariant 3's recorded exception, and the sink-lifecycle
  decision that repeats it, say that `DEFAULT_CLOSER_GRACE` bounds only a swapped-out sink's
  close.
- **The pending release notes** `docs/release-notes/v1.3.2.md` gain a *Changed* entry for FR-001
  and *Fixed* entries for FR-002 and FR-004. FR-002's entry answers the published 1.3.0 section
  *A sink that never receives an event may be left unclosed*.
- **At completion**, each of the five items moves to §12's `### Resolved`, following the section's
  convention, and the two gaps FR-001 states are filed as new open items.

### Out of Scope

- **The arming rule.** Which sinks the library arms before anything is written is unchanged: the
  worker build arms its sink, a swap with a live worker arms the sink it installs, and a no-worker
  swap arms it only when something was owed. FR-002 closes only sinks this rule never armed. The
  rows of FR-002's table in which a sink armed with nothing written is closed by a swap, by
  `shutdown()` or by the exit's existing take (rows 5, 6, 8, 12 and 13) are this rule working,
  and they stay.
- **A `sink_factory` that returns a released sink.** The factory is called lazily, on the drain
  thread or the orphan path, where invariant 13 already records that a factory's bad product is
  not refused at `configure()`. FR-001 refuses only `sink=`.
- **A sink a caller closed themselves.** A sink whose `close()` the caller called directly is not
  in the record, and FR-001 does not refuse it (FR-001 states the gap).
- **#80, a sink written from an `atexit` handler after the exit drain.** Spec R records it, under
  ruling Q15. FR-002 extends its README sentence to a sink handed and never written, which the
  exit now closes (FR-002, *A caller's handler that runs after the exit's closes*).
- **Anything else about the orphan path after a `shutdown()`.** That covers #17, #19, #20, #21,
  #22 and #34, which belong to Specs B and D.
- **The other triage specs (B to I, and R)** and every other §12 item.
- **A finding outside these five items goes into §12 unfixed.** The build files it as a new open
  item and does not fix it, even when the fix is one line.
- **Editing published release notes.** `docs/release-notes/v1.3.0.md` and `v1.3.1.md` describe
  their tags and are not edited. The pending notes answer them.
- **`CHANGELOG.md`.** The next release's section is written when the release is prepared.
- **Completed specs and their delivery docs.** SPEC-045's spec and delivery doc are history, and
  they keep their "supported" wording. The reversal lives in the decision files, invariants and
  §13, which this spec rewrites.

---

## Functional Requirements

### FR-001: `configure(sink=…)` refuses a sink the library has closed or is closing

#### Description:

**What happens today.** The library marks a sink it closed: `_Entry.closed`
(`src/log_foundry/_lifecycle.py:1074`, set by `_settle_close` at `:3185`). But `stamp()` clears
that mark when the sink is handed over again (`:2857-2861`). A sink that released its transport
refuses every later event (invariant 7, SPEC-032), so `configure(F)`, a log, `configure(M)`,
`configure(F)` loses every event written after the hand-back. The probe is
`docs/audits/2026-11-14-probes/lifecycle/released_sink_handed_back.py`, and the loss is counted
and announced. `configure()`'s docstring says a hand-back is "supported rather than forbidden"
(`src/log_foundry/config.py:306-310`). The README says not to do it (`README.md:335-336`).

**The rule.** A sink is **released** when this process's ownership record shows a close this
process took for it:

- a close that has finished, returned or raised: `_Entry.closed` set on an entry naming this
  process's pid;
- a close still in flight: an entry in `_CloseRegistry`'s in-flight half.

`configure(sink=X)` raises `ValueError` when X is released. It also raises when any sink the graph
read beneath X reaches is released: the bounded, static walk `_walk_beneath`, the read
`_installed_graph` makes, here without its stderr line. It reaches every sink the stamp walk
(`_reachable_sinks`) reaches, and also the members of a caller's wrapper that does not subclass a
package class, where the stamp walk stops (`_lifecycle.py:2179-2185`); with the stamp walk, a
released sink handed back inside such a wrapper was accepted. **So a released sink reachable
through any object beneath a handed sink refuses it**: `configure(sink=Duck(Holder(App(f))))`
after `f` was released is refused, where `Duck`, `Holder` and `App` are the caller's own classes.
This is the graph the library already treats as what a handed sink holds (SPEC-087's keep,
SPEC-101's ordering). The error names the argument, the cause and
both remedies (texts under *API / Interface Contract*). It applies on both delivery paths and in
every lifecycle state, including the sink the config still names. Q1's sub-ruling applies: a sink
that keeps accepting after `close()` is refused too.

**What does not count as released.** Each of these means the library performed no close of the
sink:

- a sink a swap kept and ceded into the graph it installs (SPEC-087);
- a sink a decision's keep spared;
- a sink a take passed over and put back (`_put_back_ordered`), once it is put back;
- a sink the library never closed: one displaced but never owed, or one an expired `shutdown()`
  left open.

**Consequences, stated so a reader does not discover them:**

- **A sink closed by a no-worker `shutdown()` is refused when handed again**, even though the
  config still names it. Today that call is a no-op that leaves a closed sink installed.
- **A sink a take has taken and not yet put back reads as in flight**, so a hand-back in that
  window is refused. The window lasts about as long as the taking call's inline close, the same
  window in which a swap already passes the sink over (`_close_owed`'s docstring).
- **A forked child judges only closes it performed itself.** An inherited entry names the parent's
  pid or `_FOREIGN`. Its `closed` mark records the parent's close, and the child's repair may have
  re-acquired that sink (`reclaim` writes a fresh entry). `_clear_after_fork` also empties the
  inherited in-flight half. So a child handed a sink its parent closed is not refused. The child
  installs it as today, never closes it (`releasable` refuses), and every event it then refuses
  is counted and announced (invariant 2). This gap is filed in §12 at completion.
- **A `configure(sink=X)` made from an `atexit` handler after the exit drain closed X is refused.**
  The exception is raised in the caller's own `atexit` handler, where CPython prints it.
- **A `configure(sink=X)` from a signal handler or finalizer** (SPEC-097 FR-004) is not checked
  where it is held: the validation-time check runs only when the call is not inside a library lock
  section (`_lifecycle.in_section()`). Raised there, the refusal would leave the section it
  interrupted, such as `_close_owed`'s take section, with a sink taken and not handed off. The held
  call re-runs `configure()` in full when it runs, so its own validation refuses X if X is
  released by then, and the `ValueError` propagates as any held call's exception
  does today (`_run_held`). While the interrupted call is unwinding, it is absorbed and announced
  (`_run_held_unwinding`).
- **Where the refusal sits relative to the re-entrant line.** The validation-time check runs in
  `configure()`, before `_change_sink`, so it pre-empts the line a re-entrant call writes
  (`config.py:558-563`, "configure(sink=...) was called by a sink's own code…"): a re-entrant
  call handing a released sink is refused before that line is written. The second check, where
  the stamp writes, runs after that line, and is reached only by a hand-back racing a close, so a
  re-entrant call refused there has written the line first.
- **Re-installing a sink no longer clears a stop signal on a released sink.** SPEC-098's "cleared
  by a `configure()` that installs the sink again" now applies only to a sink that is not
  released: one a stop set but never closed (for example a sink handed and never written, which
  FR-002 leaves to the exit), or a kept sink. The SPEC-098 decision's own evidence case is such a
  sink: a wrapper leaves P open, a `shutdown()` sets P's signal and P is configured again, so its
  reason still holds. Any test that exercised the clear by handing back a closed sink is
  rewritten to use such a sink.

**How far the record reaches into a graph, measured from the code at `b52cd38e`.** Every library
close goes through `release()` (SPEC-042). A performed release marks its sink's entry closed in
`_settle_close`, whether the sink is a root or a member reached by a shipped wrapper's forward
(`_lifecycle.release(member, owner=self)` in `multi.py`, `filtering.py`, `transform.py`,
`logstash.py`, `sentry.py` and `_factory.py`). A member is also marked when SPEC-101 closes it
after a caller's wrapper (`_release_after`). A detached close comes back through the inline path
on its thread (`_close_guarded` and `_close_taken` call `release`), so it is marked too. A member
has an entry when the stamp walk or `_repin`'s capture reached it. **What the record does not
mark:**

- a member a caller's wrapper closed itself, calling `member.close()` directly;
- a member added to a wrapper after `configure()` walked it, unless `_repin`'s capture recorded
  it when its holder was demoted. With no entry, `releasable` refuses to close it, so it is never
  released by the library. With a captured entry it is marked like any other member when the
  library closes it, and is then refused;
- a sink the caller closed directly;
- a `weakref.proxy` to a released sink, as the root or inside a wrapper: the graph read does not
  read through a proxy (§13), so the proxy is judged, not its referent.

None of these is refused, and handing one back loses events as #2 does, counted and announced.
The first is filed in §12 at completion as a new open item. The second and third are outside the
library's record by design (`releasable`'s docstring and §13): an unrecorded member is never
closed by the library, and a caller's own close is the caller's. The fourth is how the read
treats a proxy, by design too (§13).

**No instant may read a close as neither in flight nor closed, at either end of a release.**
There are two such windows today.

- **At the end**, `release()` discharges the in-flight entry (`finish`) and only then marks the
  entry closed (`_settle_close`).
- **At the start**, a forwarded release reads the entry's epoch (`_close_clock`,
  `_lifecycle.py:3095`) before it registers its close in flight (`register(sink, _Rule.INLINE)`,
  `:3097`).

A hand-back checked in either window passes, and its stamp bumps the epoch, so the settle never
marks the sink. That is #2 again, in a race. FR-001 requires that from a release's epoch read
through its settle, the check reads the sink as released. A sink a take has taken is in flight in
the registry from the take, and the validation-time check reads that half. A hand-back that races
the take itself is decided by which comes first, and if the take wins, a stop is closing a live
sink, which is what a stop does.

**The lock order the plan must keep.** `_CloseRegistry.in_flight_ids` is never called under the
record lock (`_repin_record` reads it with no library lock held), and a finalizer can forward a
close into `releasable()`, which takes `_owned_lock`, from inside a close. So the check must not
nest the registry's leaf lock under `_owned_lock`. The check made where the stamp writes reads
only state kept under `_owned_lock`, for example a mark the release writes on the entry in the
same section as its epoch read, before its in-flight registration, and clears or turns into
`closed` at its settle. The plan may choose another design, provided it keeps the existing lock
order and says how. The validation-time check may read the in-flight half and the record one
after the other, each under its own lock, as `releasable` and `_repin_record` already do. The
mechanism is the plan's, and the criteria below are what bind.

**Approved exception under invariant 10.** The refusal rejects a call 1.x accepted, as SPEC-100's
construction refusals did. It is invariant 13's rule ("a bad argument is refused where it is
written"), widened by Andrew's ruling Q1. It widens the sink-lifecycle decision's "`sink=` refuses
only what can never be a sink" and its **Do NOT** "refuse a sink … by a rule rather than the
closed list". The refusal reads no attribute of the sink and runs none of its code. It reads the
library's own record by `id` and identity, so the decision's other **Do NOT** lines stay true.

**Sites FR-001 must change.** Line numbers are at `b52cd38e`.

| Site | What changes |
|---|---|
| `src/log_foundry/config.py:306-310` (`configure()` docstring, "supported rather than forbidden") | Says a sink the library closed or is closing is refused; drops "supported rather than forbidden" (FR-002 rewrites the first sentence of that paragraph) |
| `config.py:392-402` (`configure()`'s `Raises:`) | `ValueError` gains the refusal |
| `config.py:413-414` (validation, beside `require_sink`) and `config.py:592` (`stamp` inside `_change_sink`) | The two checks |
| `_lifecycle.py:3095-3097` and the `finally` that discharges and settles (`release`) | The order at both ends of a release, or the mark that closes both windows |
| `_lifecycle.py:2790-2861` (`stamp`, docstring `:2801-2804`) | The docstring no longer describes a sink "handed over afresh, possibly while its earlier close is still running" as a `configure()` path; `Raises:` gains the refusal if the check raises from there |
| `_lifecycle.py:1467-1472` (`_owned_clock` docstring) and `:3004-3009` (`release` docstring, "unless the sink was handed over again while this close ran") and `_settle_close`'s docstring | Say what the epoch guard still covers once `configure()` refuses an in-flight sink, and the new order of the mark and the discharge |
| `docs/decisions/sink-lifecycle/a-sink-factory-builds-each-processs-own-sink-lazily-and-sink-refuses-only-what-can-never-be-a-sink.md`: title `:3`, fence `:4`, body `:38`, **Do NOT** `:79-82` | Rewritten in place with a dated History entry: `sink=` is also refused when the ownership record marks it, or a sink in its graph, released (SPEC-112, Q1) |
| `docs/decisions/sink-delivery/a-sink-that-released-its-transport-refuses-one-that-released-nothing-keeps-accepting.md` | Read and kept: it states what a sink does after `close()`, which FR-001 does not change |
| `docs/decisions/sink-lifecycle/a-sink-holds-one-stop-signal-of-its-own-handed-once-per-installation-set-by-every-stop-and-cleared-by-a-configure-that-installs-it-with-no-stop-running.md` | Read and kept: its clear on reinstall still holds for every sink `configure()` accepts, and its evidence case (`:36-46`) is a sink the `shutdown()` left open, which is not released |
| `docs/decisions/pipeline/a-swap-keeps-the-sinks-the-graph-it-installs-holds-and-one-decision-closes-a-sink-once.md:104-106`, `docs/decisions/pipeline/one-lifecycle-owner-the-bookkeeping-around-the-two-emit-paths-exists-once.md:59-61`, `docs/decisions/working-rules/the-model-gates-its-close-count-only-where-one-caller-makes-it-exact-and-soaks-it-under-concurrency-on-request.md:33-34` | Read and kept: each concerns a sink written after its close, which an orphan log after `shutdown()` still produces |
| `docs/invariants.md` invariant 13: the rule paragraph (`:986-1000`) and the recorded exception `:1010-1012` | Add SPEC-112's refusal, and state that a sink released outside the record is accepted (`architecture.md` §12) |
| `docs/invariants.md` invariant 10 `:897-901` | A second approved exception, for SPEC-112's refusal (text under *API / Interface Contract*) |
| `docs/invariants.md` invariant 5 `:452-453` ("a sink written to after its close is owed a second close") | Kept. FR-002 rewrites the rest of invariant 5 |
| `README.md:335-336` ("do not hand it back to a later call") | Says the call is refused with `ValueError`, and names the remedy |
| `README.md:384-385` ("after it is passed to `configure()` again, whether or not it takes another event") | Deleted from the list of ways a sink is closed more than once |
| `README.md:1128` ("until a `configure()` installs the sink again") | Read and kept: still true of a sink that is not released |
| `docs/architecture.md` §13 `:4873` (the struck entry *A sink handed back after being swapped out is closed twice…*) | A one-line superseded marker: since SPEC-112 that hand-back is refused at `configure()` |
| `tests/test_owed_closes.py::test_a_sink_written_to_after_its_close_is_owed_another[orphan\|worker]` (`:369`, hand-back at `:383`, `BufferingSink`) | Flipped: asserts the refusal, for `BufferingSink` and for a shipped `FileSink`, which refuses after `close()` |
| `tests/test_ownership_record.py::test_a_sink_re_handed_while_its_close_is_parked_stays_strong_and_unclosed` (`:228`) | Flipped: the hand-back while the close is parked is refused, and the entry ends marked closed |
| The census's hand-back tests: `test_delivery_paths.py::test_counts_survive_a_shutdown_and_a_new_worker` and `::test_counts_survive_a_swap_and_back`; `test_orphan_sink_handoff.py::test_a_sink_emitted_to_after_shutdown_still_backs_off[reconfigured]` and `::test_a_sink_a_retired_worker_holds_still_gets_a_usable_signal`; `test_stable_stop_signal.py::test_one_hand_per_installation_across_the_sequence`, `::test_a_pubsub_sink_configured_again_after_a_shutdown_confirms_what_it_published`, `::test_a_kafka_sink_configured_again_after_a_shutdown_confirms_what_it_produced`, `::test_a_child_forked_after_shutdown_holds_the_set_event_until_it_configures[and-reconfigure]`, `::test_configuring_a_wrapper_of_sinks_a_shutdown_set_clears_every_event`, `::test_a_first_delivery_racing_a_stop_ends_with_its_event_set`; `test_fork_mid_hand.py` (`_hand`, `:163`); `test_shutdown_mid_swap.py::test_a_withheld_change_that_cedes_still_arms_the_holder`, `::test_a_withheld_no_worker_change_that_cedes_arms_the_holder`, `_withheld_reassign_after_first_take` and `::test_the_last_marking_take_decides_what_a_withheld_change_saw`; `test_reentrant_stop_signal.py` (`_swapped_out_and_back` and its callers, `::test_a_late_hand_after_a_fresh_worker_leaves_the_sink_its_own_set_event`, `::test_an_orphan_log_after_the_last_take_finds_the_sinks_own_set_event`, `_retargeted_into_a_close`); `test_fork_lifecycle.py::test_a_retired_childs_sink_is_not_left_backing_off_at_zero` (unsure) | Each is rewritten to hand a fresh or unreleased sink, or flipped to assert the refusal, keeping what it tests. **The list is a heuristic scan, not the set** (criterion below) |
| `docs/release-notes/v1.3.2.md` | A *Changed* entry (criterion below) |

#### Acceptance Criteria:

- [ ] `configure(F)`, an event, `configure(M)`, then `configure(sink=F)` raises `ValueError`
      with FR-001's root text, on both delivery paths. `F` is a shipped `FileSink`, and in a
      second case a `BufferingSink`. After the raise, `get_config().sink` is `M`, F's entry is
      still marked closed at its old epoch, the owed record and the worker's sink are as before,
      `config._sink_lock` is free, and nothing was written to stderr.
- [ ] A sink whose close is in flight (parked inside `close()`) is refused when handed back. Once
      the close is released, its entry reads closed.
- [ ] A wrapper whose member is released (`MultiSink(F, G)` after F was closed) is refused with
      the member text, and nothing changes. A wrapper over two sinks neither of which is released
      is accepted.
- [ ] A sink closed by a no-worker `shutdown()` and then handed again with `configure(sink=…)` is
      refused, although the config still names it.
- [ ] These are each accepted, with no error, and their later events are delivered: a sink a swap
      kept, handed again; a sink a take passed over, handed again after the put-back; a sink
      displaced and never owed, handed again.
- [ ] A test parks a close between the moment it ends and the moment its entry would be marked
      (wherever the build puts the two). A hand-back made in that window is refused, and the
      entry ends marked closed. The test reddens when the order is reverted.
- [ ] A test parks a shipped wrapper's forwarded release of a member between its epoch read and
      its in-flight registration (or the build's equivalent of that start). A hand-back of the
      member made there is refused, and the member's entry ends marked closed once the release
      ends. The test reddens when the start-side protection is removed.
- [ ] The check where the stamp writes takes no lock but `_owned_lock`, or the plan names the
      design it chose instead and why it keeps the existing lock order;
      `tests/test_runtime_holder.py`'s `LOCK_SITES_AT_BASE` moves with any site added, and says
      so.
- [ ] In a forked child, `configure(sink=X)` for an X the parent closed before the fork is
      accepted, and the child does not close X. In the same child, a sink the child itself closed
      is refused.
- [ ] A subprocess whose `atexit` handler, registered before the library's, calls
      `configure(sink=X)` for an X the exit drain closed prints a `ValueError` traceback naming
      FR-001's text, and X is closed exactly once.
- [ ] A held `configure(sink=X)` (from a signal handler inside a library section) whose X is
      released before it runs is refused when it runs. It changes nothing, and the error reaches
      the caller of the interrupted public call, or is absorbed and announced while that call
      unwinds.
- [ ] **The set of tests to change is measured, not trusted from the scan.** Before the
      refusal lands, a full-suite run records every test in which `configure(sink=…)` was handed
      a sink the record then marked released, with `stamp` or the check instrumented. The tests
      that fail in a full run after the change are added to that set. Every test in the union is
      rewritten or flipped, and the delivery doc lists the union.
- [ ] `configure()`'s docstring and `README.md` agree: neither says a hand-back is supported, and
      both say it raises `ValueError`. `grep -n "supported rather than forbidden" src/` returns
      nothing.
- [ ] The sink-lifecycle decision is rewritten in place (title, fence, body, **Do NOT**) with a
      History entry dated on the build day that names SPEC-112 and Andrew's two Q1 rulings of
      2026-11-30. Invariants 10 and 13 carry the text under *API / Interface Contract*.
- [ ] `docs/release-notes/v1.3.2.md` gains a *Changed* entry. It names the refusal as a 1.x
      behaviour change, shows `configure(sink=F)` after F was closed, states that a sink which
      keeps accepting after `close()` is refused too, and gives both remedies. The file's title
      and opening paragraph no longer say the release changes only one diagnostic line.
- [ ] Serves invariants 2, 5, 10, 12 and 13: no event is lost to a hand-back the record can see
      (2), a closed sink is never installed to be closed again (5), the 1.x widening is an
      approved exception (10), a child judges only its own closes (12), and the bad argument is
      refused where it is written (13).

### FR-002: The exit drain closes, once, every handed sink the library never wrote to

#### Description:

**What happens today.** A sink is closed only once the library has **armed** it (SPEC-031 FR-006,
SPEC-054): put it in the owed record, which also records it as written in `_CloseRegistry._written`
(`arm()`, `_lifecycle.py:490-515`; "the sink something has delivered to, or will"). A sink handed
to `configure(sink=…)` that nothing armed is never closed. The #77 rows measured the result:
`configure(s)` then `shutdown()` leaves `s` unclosed, and an unused `FileSink` keeps its
descriptor. The exit handler is not even registered until something is written. The only calls to
`_register_exit_handler()` are at `_lifecycle.py:4712` (`_get_worker`), `:4796`
(`_note_orphan_emit`), `:5020` (`rearm_if_released`), and `:6866` and `:6884` (`_swap_sink`).

**The rule.** At exit, after the exit drain's own closes, the library closes once each sink X for
which all of these hold:

1. X was passed as `sink=` to a `configure()` this process ran before the exit's closes ran.
   Only a `sink=` root counts. The lazy default `StdoutSink` built by `_ensure_sink()` is not
   handed: it writes to the process's stdout, the reason the once-only decision gives. A sink
   reached only as a member of a handed graph is not counted on its own.
2. X is still alive. A sink the application dropped and the collector reclaimed is not closed, and
   the record of handed sinks stays bounded, as the ownership record does (SPEC-081).
3. This process never armed X (`_CloseRegistry.was_written(X)` is false). The existing arming
   rule is unchanged, and an armed sink keeps the closes it gets today.
4. The record does not mark X released (FR-001's rule), and this process may release it
   (`releasable`). A forked child therefore never closes a sink it inherited.
5. **X is the package's own, all of it, and not another owner's to close** (Andrew's ruling of
   2026-11-30). The exit closes X only when every sink the graph read beneath X finds (`_walk_beneath`,
   FR-001's read), X included, is the package's own: a shipped class, or a subclass for which
   `_ships_close` is true, that is not a `weakref.proxy` and whose `close` calls no callable the
   caller handed it (a `CallbackSink` with `on_close`), and only when the read neither passed its
   bound nor raised. **A caller's own sink class, handed and never written, stays open, as in
   1.3.1**, and so does any sink over one, or over a proxy: the caller closes it. Andrew chose
   this over a wider reach because a static read cannot see everything a caller's code reaches —
   a member held through a helper object, a nested container, a bound method, a closure or a
   proxy (the fourth diff review closed `x` a second time at exit through each, where `b52cd38e`
   closed it once). The package's read of a shipped class reaches every member that class's
   `close` forwards to: `MultiSink`, `FilteringSink`, `TransformSink`, `_FactorySink`,
   `LogstashSink` and `SentrySink` release only their declared child-sink slots
   (`_fork._CHILD_SINK_SLOTS`), which the read follows by position.

   **U** is what is not this decision's to close: every sink the record marks released, every
   sink still owed, every close in flight (one that ended while the drain waited is marked closed
   in the record), and the graph of
   every live holder that is not a qualifying candidate (the configured sink, the worker's sink,
   an owed sink or one in flight that the record holds, a handed sink the library armed or
   released, and a candidate that is not the package's own), each holder included. A qualifying
   candidate in U is its holder's to close; every other one is closed, by its own take.
   **A sink whose `close` is not entirely the package's, that the library closes or writes to,
   fails the exit closed**, alive or not: one of the caller's own class, a `CallbackSink` with
   `on_close`, a `weakref.proxy`, or a shipped sink holding a client, producer or connection the
   caller injected (which its `close` or `flush` calls into: the sixteen injected-client sinks
   each record `_owns_<client|producer|connection>`, and
   `tests/test_injected_client_roster.py` holds that every one does). Its `close()` runs the
   caller's code, and what that reaches through a closure, a bound method or a helper object no
   read can see. (A written caller's sink whose `close` called `x.close` through a closure, with
   `x` handed and never written, had `x` closed again at exit, measured; so did one closed by a
   swap and collected before the exit, one kept only inside a collected `MultiSink`, and an
   `AzureEventHubsSink` whose injected producer's `close` closed `x`.) So the close registry
   carries a per-process latch, `foreign`, set under its leaf lock when `release()`, having
   passed `releasable`, is about to close such a sink, so a forked child's refused take of an
   inherited one does not set it; the exit closes no handed sink while it is set, nor while a live
   holder outside the candidates, written to and not yet closed, is not all the package's own,
   and says so on one line. A forked child clears it (it closes none of the parent's sinks), and
   so does the test isolation reset.

   **A shipped sink the caller closed itself is skipped where its closed guard shows it.** The
   eleven sinks that release a transport hold a `ClosedGuard` (SPEC-076); a candidate whose guard,
   or its socket transport's, reads past `OPEN`, read from instance namespaces with none of its
   code run, is not closed again. A shipped sink with no guard (a `MemorySink`, `StdoutSink`,
   `NullSink`, `CallbackSink`, `LoggingSink`, `NATSSink`, the HTTP and cloud sinks, every wrapper)
   gives
   nothing to read and is closed again, and so is a member the caller closed itself, by its
   wrapper's forward: recorded exceptions to invariant 5.

   A shipped wrapper's forward closes a member once, whenever the library closes that wrapper,
   including under this rule. So `README.md:1379` ("A member it never delivered to directly is
   yours to close") stays true, as does §13's *A sink the library first writes through a caller's
   wrapper*. This condition is what keeps `configure(X)` then `configure(MultiSink(X, Y))`, with
   nothing logged, from closing X twice: both are taken, and the forward skips X, which its own
   take closes. A sink whose every holder was collected lies beneath nothing, and is closed under
   this rule. **No sink's code runs in the selection**: a sink is tested by identity and
   `is not None`, never by truth. **A fault reading one candidate's graph costs that candidate
   only.** **A fault reading any other holder's graph, or passing the shared budget, fails
   closed**: the exit closes none of these sinks and writes one line, since U is then unknown.

**The exit's added closes are one decision, under one keep**, seeded with U. So a shipped
wrapper's forwarded release, made inside one of these closes, skips a member that is released,
owed or beneath another owner, and a candidate this decision takes, and closes the others; a
member two of them share is closed once, by whichever forward claims it first. Without the seed,
`configure(MultiSink(x, y))`, `configure(x)`, `work()`, `shutdown()` closes x twice: `shutdown()`
closes x, and at exit the never-armed `MultiSink` qualifies and its forward closes x again
(reproduced in the spec review: `x.closes == 2`, both at write count 3). The configured sink, if
chosen, is closed first, inline, before any detached close starts, so a log a detached close
makes reaches it only once its close has returned.

**When: at exit only.** `shutdown()` never closes such a sink. Under Q3 a `shutdown()` that found
no worker is not terminal, so a later log can still reach the sink, and a closed `FileSink`
refuses (Q16). `atexit` binds `_shutdown_worker` (`_lifecycle.py:4746`), which explicit
`shutdown()` also calls (`__init__.py:274`), so the build needs an exit-only distinction.

**Registration: the drain keeps its place.** Two handlers, and the closes run once per process:

- **The drain handler** is registered where it is today, at the existing five sites, under the
  existing flag. It binds an exit function that runs `_shutdown_worker` and then these closes.
- **A close-only handler** is registered by `configure(sink=…)` only when neither handler is
  registered yet. It runs only these closes.
- **The closes run once.** Whichever library handler runs first performs them, and the other
  then does nothing. `atexit` runs the last-registered handler first. So whenever the drain
  handler exists, it runs before the close-only handler (which was registered earlier, if at
  all). A process that never armed anything has only the close-only handler.
- **The once-only latch is per process.** It is reset in a forked child, which is a process whose
  exit has not run, and by `tests/conftest.py`'s isolation reset. Neither resets a registration
  flag: a child inherits its parent's `atexit` registrations, and a handler really is registered
  for the life of the interpreter.

So the drain's position relative to a caller's `atexit` handlers is exactly today's. A caller's
handler registered after `configure(sink=…)` but before the first log still runs after the
drain, as today. A sink that handler then arms by logging to it is not closed by the close-only
handler, which runs after it: the sink is armed (condition 3), and in any case the closes have
already run. That is #80, unchanged for a written sink.

**A caller's handler that runs after the exit's closes** (found by the first diff review). A
caller's `atexit` handler registered before the library's runs after it, so it now finds a
handed, never-written sink already closed by the exit, and what it logs there is refused, counted
and announced, where before SPEC-112 that sink was never closed and the log was delivered. That is
#80's shape for a sink the drain closed, under ruling Q15 (nothing is owed to a sink written after
the library's exit handler), and a close made at exit cannot run after a handler registered before
it. It is a behaviour change for that narrow shape: the README's #80 sentence
(`README.md:382-383`) is extended to say it, invariant 5's recorded exceptions gain it, and the
release notes name it.
The README's sentence about a process's first log "before the library has set up its exit drain"
(`README.md:1743-1746`) also stays true, and gains that a sink handed and never written is still
closed at exit.

**After an explicit `shutdown()`.** The exit still closes such a sink. A `shutdown()` is not
terminal for a no-worker process (Q3), and the descriptor is freed only at exit.

**A swap that displaces a never-armed sink does not close it.** It is closed at exit. Closing it
at the swap would release a sink the library never used, so a later hand-back of that unused sink
would be refused under FR-001. At exit nothing can use it again.

**A frozen serverless process never runs `atexit`**, so such a sink is never closed there. The
README and the pipeline decision *Two drains, deliberately distinct* say so, and the README
promises nothing more.

**A `sink_factory=` root is not counted, and that leaves nothing open.** Read from the code at
`b52cd38e`, `_FactorySink` builds its product only inside `emit` (`sinks/_factory.py:163-178`,
`_build` and `_make`). Every library path reaches `emit` only after it has armed the wrapper: the
worker build arms its sink before the drain runs (`_get_worker`), a swap with a live worker arms
the sink it installs, `_note_orphan_emit` arms before the orphan emit (`api.py:210`), and
`_adopt_factory_after_fork` arms the child's wrapper when a worker exists. `flush()` and
`losses()` build nothing (`_factory.py:450-480`). So an unarmed factory wrapper holds no product,
and closing it would free nothing.

**A sink handed after the exit's closes ran** (from a caller's `atexit` handler that runs later)
is not closed. The closes have already run, and they run once.

**A forked child** never closes a sink it inherited (condition 4). It closes a sink handed to it
in the child, which its own stamp records under its pid.

**Bound (invariant 3).** The exit's added closes take the bound the exit drain's other closes
already take. The configured sink, if it qualifies, is closed inline, as the live sink's close is.
Any superseded one is closed detached and waited for within the exit's one closer grace, ending at
the same `grace_end` as its other graced waits. A close still running when that grace ends is
abandoned, as a swapped-out close is. So the exit's bound is unchanged in kind: the drain's
budget, plus the live sink's inline close, plus one closer grace at most. The close-only handler,
where it runs alone, takes the same shape from the default `shutdown()` budget
(`DEFAULT_SHUTDOWN_TIMEOUT`): the configured sink inline, any other within one closer grace.

**The #77 rows become a test table.** `work()` is a traced call that logs once. Rows 1 to 14 are
#77's, rows 15 to 17, 20, 21, 23 and 24 are condition 5's, rows 18, 19 and 22 are the keep's, and
the named rows after them are the fourth diff review's and Andrew's ruling's.
Rows 20 to 22 repeat rows 16, 17 and 19 with `DuckLeaves` and `DuckCloses`, caller's wrappers that
do not subclass a package class, which the stamp walk cannot see into and the graph read beneath
can, and row 24 repeats row 23 so. Every row's `x`, `y`, `s`, `a`, `b` and `c` is a package
sink (in the test, a `MemorySink` whose shipped `close` is recorded); `Leaves`, `Closes`,
`DuckLeaves` and `DuckCloses` are the caller's own classes. In every row each handed package sink
alive at exit is closed exactly once, by the library or by the one holder the row names, with two
exceptions: a member that condition 5 leaves to a caller's wrapper which leaves it alone (rows 16
and 20), and every handed package sink of a process where a caller's sink the library closes
might reach it unseen (rows 23 and 24). A caller's own sink, handed and never written, shows 0 at
exit in every row. The table says who makes each close:

| # | Order | Close of each sink, and who makes it |
|---|---|---|
| 1 | `configure(s)`, `shutdown()` | `s`: 1, the exit (0 by `shutdown()`) |
| 2 | `configure(s)`, `flush()`, `shutdown()` | `s`: 1, the exit |
| 3 | `configure(s)`, no `shutdown()` | `s`: 1, the exit |
| 4 | `configure(a)`, `configure(b)`, `work()`, `shutdown()` | `a`: 1, the exit; `b`: 1, `shutdown()` |
| 5 | `configure(a)`, `work()`, `flush()`, `configure(b)`, `shutdown()` | `a`: 1, the swap; `b`: 1, `shutdown()` |
| 6 | the same without `shutdown()` | `a`: 1, the swap; `b`: 1, the exit's existing take |
| 7 | `configure(a)`, a log outside any span, `configure(b)`, `shutdown()` | `a`: 1, the swap; `b`: 1, `shutdown()` |
| 8 | `configure(a)`, `work()`, `flush()`, `configure(b)`, `configure(c)` | `a`: 1 and `b`: 1, the swaps; `c`: 1, the exit's existing take |
| 9 | a `FileSink`, and separately a `SQLiteSink`, built, configured, `shutdown()`, nothing logged | 1, the exit; its descriptor still open after `shutdown()` and released by the exit |
| 10 | `configure(a)`, `work()`, `shutdown()`, `configure(b)` | `a`: 1, `shutdown()`; `b`: 1, the exit |
| 11 | the same, then `configure(c)` | `b`: 1 and `c`: 1, the exit |
| 12 | the same with a log outside any span between `configure(b)` and `configure(c)` | `b`: 1, the swap; `c`: 1, the exit's existing take |
| 13 | `configure(a)`, then inside the first traced call, still open, a log and `configure(b)` | `a`: 1, the swap (the arming rule, unchanged); `b`: 1, the exit's existing take |
| 14 | `configure(FilteringSink(a, predicate=lambda e: False))`, `work()`, `shutdown()` | the wrapper: 1, `shutdown()`; `a`: 1, through its forward |
| 15 | `configure(x)`, `configure(MultiSink(x, y))`, nothing logged | `MultiSink`: 1, the exit; `y`: 1, through its forward; `x`: 1, its own take at exit (the forward skips it) |
| 16 | `configure(x)`, `configure(Leaves(x))` (a caller's wrapper that leaves its member alone), `work()`, `shutdown()` | `Leaves`: 1, `shutdown()`; `x`: 0 (condition 5) |
| 17 | `configure(x)`, `configure(Closes(x))` (a caller's wrapper whose `close()` closes its member itself), `work()`, `shutdown()` | `Closes`: 1, `shutdown()`; `x`: 1, by `Closes`'s own `close()`, and none at exit (condition 5) |
| 18 | `configure(MultiSink(x, y))`, `configure(x)`, `work()`, `shutdown()` | `x`: 1, `shutdown()`, and not again; `MultiSink`: 1, the exit; `y`: 1, through its forward (the keep spares `x`) |
| 19 | `configure(Closes(x))`, `configure(x)`, `work()`, `shutdown()` | `x`: 1, `shutdown()`; `Closes`: 0 (a caller's own class, never closed at exit) |
| 20 | row 16 with `DuckLeaves(x)` | `DuckLeaves`: 1, `shutdown()`; `x`: 0 (condition 5) |
| 21 | row 17 with `DuckCloses(x)` | `DuckCloses`: 1, `shutdown()`; `x`: 1, by `DuckCloses`'s own `close()`, and none at exit (condition 5) |
| 22 | row 19 with `DuckCloses(x)` | `x`: 1, `shutdown()`; `DuckCloses`: 0 (a caller's own class, never closed at exit) |
| 23 | `configure(MultiSink(x, y))`, `configure(Leaves(x))`, `work()`, `shutdown()` | `Leaves`: 1, `shutdown()`; `MultiSink`, `x`, `y`: 0 (the written `Leaves` is the caller's own, so the exit closes no handed sink, and says so) |
| 24 | row 23 with `DuckLeaves(x)` | `DuckLeaves`: 1, `shutdown()`; `MultiSink`, `x`, `y`: 0 (as row 23) |
| proxy-root | `p = weakref.proxy(x)`, `configure(p)`, `configure(x)`, `work()`, `shutdown()` | `x`: 1, `shutdown()`; `p` is not closed (a proxy is not the package's own) |
| multi-proxy | `configure(MultiSink(weakref.proxy(x)))`, `configure(x)`, `work()`, `shutdown()` | `x`: 1, `shutdown()`; the `MultiSink`: 0 (its graph holds a proxy) |
| filtering-proxy | multi-proxy with `FilteringSink(weakref.proxy(x))` | `x`: 1, `shutdown()`; the `FilteringSink`: 0 |
| helper | `configure(W)`, `configure(x)`, `work()`, `shutdown()`, with `W` a caller's `Sink` subclass whose `close()` closes `x` through a helper object | `x`: 1, `shutdown()`; `W`: 0 (a caller's own class) |
| outside-closure | `configure(x)`, `configure(W)`, `work()`, `shutdown()`, with `W` a caller's sink whose `close()` calls `x.close` through a closure | `W`: 1 and `x`: 1, both `shutdown()` (through `W`); the exit closes none, and says so |
| outside-bound | outside-closure with the bound method `x.close` | as outside-closure |
| collected-* | `configure(x)`, `configure(W)`, `work()`, `flush()`, `configure(z)`, `W` dropped and collected, with `W` a caller's sink whose `close()` closes `x` through a helper, a nested container, a bound method, a closure or a proxy | `W`: 1 and `x`: 1, both by the swap (through `W`); `z`: 1, the exit's existing take; the exit closes no handed sink (the latch) |
| collected-wrapper | collected-bound with `W` kept only inside a `MultiSink` that is collected | `m`, `W`, `x`: 1 each, by the swap; `z`: 1, the exit's existing take |
| caller-closed-memory | `configure(x)`, then the caller's own `x.close()`, `x` a `MemorySink` | `x`: 2, the caller's and the exit's (no guard to read: the recorded exception) |
| caller-closed-multi | `configure(m)`, `m = MultiSink(a)`, then the caller's own `m.close()` | `m`: 2 (as above); `a`: 1, the caller's, spared at exit by the keep |
| caller-closed-file | `configure(f)`, `f` a `FileSink`, then the caller's own `f.close()` | `f`: 1, the caller's; the exit skips it, its guard reading `CLOSED` |
| caller-closed-stdout | `configure(StdoutSink(stream=fh))`, then the caller's own `fh.close()` | closed again at exit, its flush of the closed stream absorbed on one line (the recorded exception) |
| in-flight-holder | `configure(x)`, a factory-built `MultiSink(slow, x)` written, then a swap closing it on a closer thread past the exit's closer grace | `x`: 1, by that close's forward (its holder is in flight, so `x` is in U) |
| injected-producer | `configure(x)`, `configure(AzureEventHubsSink(producer=P))`, nothing logged, with `P` the caller's producer whose `close()` closes `x` | `x`: 1, the exit; the `AzureEventHubsSink`: 0 (it holds an injected producer) |
| injected-producer-written | the same `AzureEventHubsSink`, written, `shutdown()`, then `configure(x)` | `P`: 1 and `x`: 1, both `shutdown()` (through `P`); the exit closes no handed sink (the latch) |
| injected-producer-collected | injected-producer-written with the `AzureEventHubsSink` collected before the exit | as injected-producer-written |
| caller-closed-syslog | `configure(s)`, `s` a `SyslogSink`, then the caller's own `s.close()` | `s`: 1, the caller's; skipped at exit, its socket transport's guard reading `CLOSED` |
| fork-latched | a parent latched by a swap that closed a caller's sink forks; the child retires its worker, hands `x` and never writes it | the child's exit closes `x` once; the child's latch is clear |
| fork-refused | a parent owes a caller's sink when it forks; the child's `shutdown()` refuses that inherited take, then hands `x` | the child's latch is not set, and its exit closes `x` once |
| callers-own | `configure(DuckLeaves(c))`, nothing logged | `c`: 0 (a caller's own class, as in 1.3.1) |
| callback-hook | `configure(CallbackSink(fn, on_close=hook))`, nothing logged | `hook` not called (its `close` runs the caller's code) |

**SPEC-097's held-configure row is superseded, not reopened.**
`tests/test_signal_handler_calls.py::test_a_held_configure_is_never_left_after_the_drain_it_would_race[stop]`
asserts `other_closes=0`, citing "Andrew's decision, 2026-11-18", recorded in SPEC-097's
criterion (`docs/specs/SPEC-097-lifecycle-command-path.md:414-422`). That decision changed the
row from "closed once" to 0 for one reason: the held change arms nothing (the no-worker arming
rule), and a plain `configure(sink=other)` after `shutdown()` with no writes left `other`
unclosed at exit too. It decided nothing about arming that FR-002 changes, since `other` still
arms nothing. It only accepted that a never-written sink is not closed, which is the reading Q2
and Q16 reverse. So the row flipped to `other_closes=1`, made at exit. Andrew's ruling of
2026-11-30 then stopped the exit's close at shipped sinks, and `other` is a sink of the caller's own
class, so the row reads `other_closes=0` again, for that reason, and its docstring says so.
SPEC-097's spec is Completed history and is not edited.

**Invariant 5's new text.** The title becomes:

> ## 5. A sink the library wrote to or was handed is closed, once, by one owner, and a close in flight is waited for

The observable becomes:

> *Observable:* after `shutdown()`, every sink that received an event has `close()` called on it;
> at exit, once, by the exit, so has every sink passed as `sink=` to a `configure()` before the
> exit's closes ran that is still alive, that the library never wrote to, whose whole graph is the
> package's own with no `weakref.proxy`, whose closed guard does not show it closed already, and
> that no other live sink handed to the library or held by it reaches, unless the library has
> closed, in this process, a sink whose `close` is not entirely the package's, or one it has
> written to is alive, when the exit closes none of them; and no sink is closed by a process that
> did not open it.

The first paragraph gains:

> A sink the library was handed with `sink=` and never wrote to is closed once, at exit, and
> never by `shutdown()` (SPEC-112; Andrew's rulings Q2 and Q16 of 2026-11-30); a
> sink the record marks released is refused by `configure(sink=…)` rather than handed back
> (SPEC-112, Q1).

The recorded exceptions gain:

> a sink handed and never written is closed only at exit, so a frozen serverless process, which
> never runs `atexit`, never closes it, and one handed after the exit's closes ran is not closed;
> a caller's own sink class handed and never written is never closed at exit, nor is a sink whose
> graph holds one or a `weakref.proxy`, nor a `CallbackSink` whose `on_close` is the caller's
> code, nor a shipped sink over a client the caller injected (Andrew's ruling of 2026-11-30);
> once the library has closed, in this process, a sink whose `close` is not entirely the
> package's, or while one it has written to is alive, the exit closes no handed sink and says so;
> a
> shipped sink the caller closed itself is skipped where its closed guard shows it, and closed
> again at exit where it has none, as is a member of a handed shipped wrapper the caller closed
> itself; a
> handed sink that another live sink handed to the library, or held by it, reaches is that
> holder's to close, so beneath a caller's wrapper that leaves its member alone it is never
> closed; a caller that closes its own sink graph while the exit runs, through a wrapper the
> library never held, can see a sink that graph is about to close closed by the exit too; a log
> from a thread of the caller's that lands while the exit closes a handed sink can reach it during
> that close, the emit racing a close the library accepts for a written sink too; and a handed
> sink collected before exit is not closed, which keeps the record bounded (SPEC-112).

**Sites FR-002 must change.**

| Site | What changes |
|---|---|
| `_lifecycle.py:4725-4747` (`_register_exit_handler`, `atexit.register(_shutdown_worker)`) and `config.py` (`configure` or `_change_sink`) | The drain handler binds the exit function; `configure(sink=…)` registers the close-only handler when no library handler exists |
| `_lifecycle.py:6027-6031` (`_shutdown_worker`'s docstring: "The `atexit` registration binds this function") | Says the exit function binds it and what the exit runs after it (FR-003 corrects "Idempotent on both paths" in the same docstring) |
| `_lifecycle.py:6160-6166` (`_shutdown_worker`'s docstring: "the `atexit` drain binds this function, so every shutdown sets them") | Says what the `atexit` drain binds now; "until a `configure()` installs its sink again" stays true of a sink that is not released |
| `_lifecycle.py:1150-1156` (`Runtime`'s `UNCONFIGURED` bullet, "no sink is owed a close") | Gains that a sink handed and never written is still closed at exit, though never owed |
| `_lifecycle.py:1157-1161` (`Runtime`'s `RUNNING` bullet: "the `atexit` handler is armed by the emit that landed rather than by the sink existing") | Read: true of the drain handler; gains the close-only handler |
| `_lifecycle.py:4753-4756`, `:4758-4761` (`_note_orphan_emit`'s docstring) and `_get_worker`'s "registered via `atexit` exactly once, on first creation" | Read and kept: the drain handler's registration and the arming are unchanged; a sentence names the close-only handler where it says the exit closes |
| `_lifecycle.py:6607-6613` (`_swap_sink`: "a configured sink nothing wrote to is never owed a close") | Kept, with the addition that such a sink is closed at exit (SPEC-112) |
| `_lifecycle.py:6943-6949` (the flush docstring on a sink "nothing was ever written to") | Read and kept: about the lazy default, which is not handed |
| `api.py:47-52` ("closing one nothing was ever written to is cost with no benefit") | Says the lazy default is not closed, and a `sink=` sink nothing wrote to is closed at exit |
| `config.py:306-310` (`configure()` docstring, "**Every sink this has been given is closed** (SPEC-045)…") | Made true: one written to is closed by the replacing `configure()`, by `shutdown()` or at exit; one never written to only at exit |
| `__init__.py:195-218` (`shutdown()` docstring) | States that `shutdown()` does not close a handed sink nothing was written to, and the exit does |
| `docs/decisions/pipeline/the-close-is-once-only-across-both-delivery-paths-the-atexit-registration-is-not-the-thing-being-guarded.md` fence `:4` and body `:7` | Rewritten in place, dated, reversing part of it under Q2: a handed `sink=` root is closed at exit; keying on the **lazy default** stays wrong; the drain's one registration stays where it is, and the close-only handler beside it is the second handler the decision's body warns against only where it would close twice, which the once-only closes rule out. The fence's "the arming fires **after** the emit returns" is corrected to "before", which `api.py:52-58` states and the code does (`_note_orphan_emit` at `api.py:210` precedes the emit) |
| `docs/decisions/pipeline/two-drains-deliberately-distinct.md` fence and body | States that the exit's close of a handed, never-written sink never happens in a frozen process (with FR-003's change to the same file) |
| `docs/invariants.md` invariant 5: title `:425`, first paragraph `:427-444`, observable `:446-447`, recorded exceptions `:448-491` | The text above; *Guarded* names the new tests |
| `docs/specs/index.yaml`, `docs/decisions/index.yaml` | Regenerated |
| `README.md:337-340` | Read and kept |
| `README.md:354-357` ("`shutdown()` (which `atexit` runs for you)… one that never received an event may be left unclosed") | The exit is not one call to `shutdown()`: it runs the drain and then closes a handed sink nothing was written to |
| `README.md:373-375`, `:387-388` ("Every sink you pass here that receives events is closed…"; "may be left unclosed, so … close it yourself") | Every sink you pass is closed once: one that receives events as today, and one that never does at exit only; "close it yourself" goes, except for a frozen process and a member under your own wrapper that leaves it alone |
| `README.md:661-666` (*Ownership*) | Read and kept, since it speaks only of what a sink's own `close()` does |
| `README.md:1700` (table row *Closes the sink*) | `shutdown()` closes what received events, and the exit also closes a handed sink nothing was written to |
| `README.md:1705-1707` ("`shutdown()` is also registered via `atexit`") | The exit runs the drain and then those closes (FR-003 rewrites "It is idempotent" in the same paragraph) |
| `README.md:1743-1746` ("before the library has set up its exit drain … nothing is owed a close") | Kept, and gains that a sink handed and never written is still closed at exit |
| `README.md:1817-1819` (*Serverless*: "`atexit` does not save you") | Gains: a sink you configured and never logged to is not closed there either |
| `README.md:1379` | Read and kept (condition 5) |
| `docs/architecture.md` §13 `:4948-4952` ("Invariant 5 promises a close only to a sink the library wrote to") | Reworded to the new invariant 5 |
| `docs/architecture.md` §12 `:2574-2576` (inside the Azure/NATS item: "a sink that never receives an event may not be closed at all (the last open item below)") | Re-pointed: since SPEC-112 such a sink is closed at exit |
| `tests/test_api.py::test_configure_without_ever_logging_closes_nothing_and_creates_nothing` (`:559`, message "closing it is cost with no benefit") | Keeps `closes == 0` after `shutdown()`; message reworded; a subprocess twin asserts the exit's one close |
| `tests/test_orphan_sink_handoff.py::test_a_configured_but_never_written_sink_is_not_closed` (`:94`, calls `_close_owed()`) and `::test_a_swap_does_not_close_a_sink_a_retired_worker_holds` (`:1048`) | Read; renamed or reworded where a name says "never closed", with the in-process assertion kept |
| `tests/test_ownership_record.py::test_superseded_sinks_never_logged_to_go_weak_and_unclosed` (`:179`) | Keeps its weak and collected half; its docstring ("no close will ever reach") is corrected |
| `tests/test_lifecycle_transitions.py` (`:551`, `:692`, `:734`, which calls `_shutdown_worker(timeout=5.0)` as "the exit drain" and asserts `b.closes == 0`), `tests/test_fork_heap_marking.py:182`, `tests/test_shared_sink_swap.py:414`, `tests/test_sink_flush_hook.py:161`, `tests/test_after_holder_close.py:236`, `:760`, `:790` | Each is read. A test that stands in for the exit by calling `_shutdown_worker` asserts what `_shutdown_worker` does, unchanged; where it claims to be the exit, it moves to the exit-only function or says it is not the exit |
| `tests/model_oracles.py:409` (`check_repeat`), `tests/test_model_oracles.py:1482` (`closed-unwritten`), `tests/test_invariants_model.py` (its exit step) | The model's exit runs the new closes, or is held not to; a single exit close at count 0 is not a repeat |
| `tests/test_signal_handler_calls.py::test_a_held_configure_is_never_left_after_the_drain_it_would_race[stop]` (`:351-382`, asserts `other_closes=0`) | Flipped to `other_closes=1`, made at exit, then back to `other_closes=0` under Andrew's ruling of 2026-11-30 (a caller's own sink class); its docstring rewritten (below) |
| A child script whose `atexit` probe is registered after `configure(sink=…)` and reads a handed, never-armed sink's close count | Such a probe runs before the close-only handler where no drain handler exists, so it reads 0; it is moved before the first `configure(sink=…)`. The drain's own ordering is unchanged, so no other probe moves. Found by the measured set below, not by a scan |
| `tests/conftest.py` (`_reset_config`, through `_reset_worker`, `:563`) | Clears the record of handed sinks between tests, so a pytest worker's exit does not close a surviving test double, and resets the exit closes' once-only latch; the close-only handler's registration flag is not cleared, for `_atexit_registered`'s reason |
| `tests/test_runtime_state.py` `LOCK_COUNTS`, `tests/test_runtime_holder.py` `LOCK_SITES_AT_BASE` | Move with any acquisition or lock site the registration or the exit closes add, and say so |
| `docs/release-notes/v1.3.2.md` | A *Fixed* entry (criterion below) |

#### Acceptance Criteria:

- [ ] Each row of the table above is a subprocess test (`tests/test_handed_sink_exit_close.py`)
      asserting each sink's close count and who made it, with "the exit" told from `shutdown()`
      by a marker the test sets as the exit begins. Every row passes.
- [ ] An explicit `shutdown()`, run alone or several times, closes no handed sink the library
      never armed, on either delivery path. Asserted in-process after the call returns.
- [ ] The drain's ordering is unchanged. In a subprocess, a caller's `atexit` handler
      registered after `configure(sink=…)` but before the first log runs after the drain, as at
      `b52cd38e`. A sink that handler arms by logging to it after the drain is not closed by the
      close-only handler, and is closed by nothing else (#80, unchanged).
- [ ] A process that calls `configure(sink=s)` and never logs has exactly one library `atexit`
      handler, and its exit closes `s` once. A process that logs has the drain handler, and the
      handed-sink closes run once whichever handlers exist.
- [ ] A handed sink whose last reference the application dropped, and which the collector
      reclaimed, is not closed. `test_superseded_sinks_never_logged_to_go_weak_and_unclosed`
      still asserts that the four superseded sinks are collected.
- [ ] A handed, never-armed package sink beneath another handed package sink is closed once, by
      its own take, the outer sink's forward skipping it (row 15). One beneath a caller's wrapper
      is closed only by that wrapper: never by the library at exit (rows 16, 17, 20 and 21). A
      caller's own sink, handed and never written, is never closed at exit, nor is a sink over
      one or over a proxy (rows 19, 22, helper, proxy-root, multi-proxy, filtering-proxy,
      callers-own, callback-hook), and where a caller's sink the library closes is alive, the exit
      closes no handed sink (rows 23, 24, outside-closure, outside-bound).
- [ ] A released member of a handed, never-armed shipped wrapper is not closed again at exit, and
      the wrapper's other members are closed once (row 18). The test reddens when the keep is
      not seeded with the released sinks.
- [ ] `tests/conftest.py`'s isolation fixture clears the record of handed sinks. A test leaves a
      handed sink alive in a module global, and a later test in the same worker finds the record
      empty.
- [ ] **The set of tests to change is measured.** The tests that fail in a full-suite run after
      the change are each rewritten or flipped with the reason, the held-configure row among
      them, and the delivery doc lists them.
- [ ] A forked child that exits closes no sink it inherited. It does close one handed to it in the
      child and never written.
- [ ] A `sink_factory=` wrapper that was never armed is not closed at exit, and its factory was
      never called.
- [ ] The exit's bound: with a never-armed superseded sink whose `close()` blocks for longer than
      the grace, the process exits within the drain budget plus one `DEFAULT_CLOSER_GRACE` plus a
      tolerance, and the close is abandoned. A never-armed configured sink's close runs on the
      exiting thread.
- [ ] The README's #80 sentence (`README.md:382-383`) says that a caller's handler that runs
      after the library's exit handler finds every sink the library closed at exit closed, one
      that took events and one handed and never written, so what it logs there may be refused,
      counted and announced, and the sink is not closed again. A subprocess test pins it with and
      without a drain handler: the sink's close is the exit's handed close, the late log is
      refused, and the loss line is written.
- [ ] Invariant 5 carries the title, observable, paragraph and exceptions above, word for word.
      `configure()`'s docstring no longer says "supported rather than forbidden", and its
      first sentence on closes holds for every row of the table.
- [ ] `docs/release-notes/v1.3.2.md` gains a *Fixed* entry. It says a sink handed to
      `configure()` and never logged to is now closed once at exit, not by `shutdown()`, and that
      a frozen process never closes it. It answers 1.3.0's *A sink that never receives an event
      may be left unclosed* by name.
- [ ] Serves invariants 3, 5 and 12: the exit's bound is unchanged in kind (3), every handed sink
      is closed once by one owner (5), and a child closes only what it acquired (12).

### FR-003: Every site says `shutdown()` is terminal only once it has stopped a worker

#### Description:

The behaviour is settled and already pinned. A `shutdown()` that stopped a worker retires it, and
a later span is counted in `submitted_after_shutdown`. A `shutdown()` that found no worker is not
terminal: a later traced call builds a live worker and delivers (SPEC-044 FR-001, SPEC-078 FR-004;
the pipeline decision *Lifecycle state has one holder, Runtime*: "`CLOSED` keeps its arrows").
Andrew ruled under Q3 that this stays. A later `shutdown()` also closes whatever was armed since,
in both shapes, so "only the first call does anything" is false in both. FR-003 changes no code.

**Sites FR-003 must change:**

| Site | What it must say |
|---|---|
| `README.md:1661` (`lf.shutdown()   # drain, close the sink, and stop for good`) | It stops the worker for good when there is one |
| `README.md:1701` (row *Worker survives*: "**no** — it never comes back") | No, once it has stopped one. After a `shutdown()` that found no worker, a later traced call starts a worker, which a later `shutdown()` stops |
| `README.md:1702` (row *Repeatable*: "idempotent, but only the first call does anything") | Yes. A later call closes what was written since and stops a worker started since |
| `README.md:1705-1707` ("It is idempotent.") | Dropped or qualified to the same effect |
| `README.md:1830-1832` ("**Never call `shutdown()` per invocation.** It is terminal…") | Terminal once it has stopped a worker, which a handler using `@trace` builds; in a handler that only logs outside spans it closes the sink each time, so later logs reach a closed sink |
| `README.md:1838-1839` ("the terminal drain") | Read; kept if it describes the worker case it sits in |
| `README.md:1860-1862` (the handler example's comment: "NEVER shutdown() here — the worker does not come back") | The worker it stops does not come back |
| `src/log_foundry/_lifecycle.py:1178` (`Runtime`: "`_shutdown_worker` takes any state to `CLOSED` and is idempotent on both paths") and `:6031` (`_shutdown_worker`: "Idempotent on both paths.") | "Idempotent" goes: a later call closes what was armed since and stops a worker built since |
| `src/log_foundry/sinks/sentry.py:327` ("without it a terminal ``shutdown()`` stranded everything") | A final `shutdown()`, since the sentence is about a process that shuts down and freezes |
| `src/log_foundry/__init__.py:197-198` ("It retires the background worker it stops — that worker never comes back — and it is idempotent.") | The worker half is kept; "and it is idempotent" goes |
| `docs/architecture.md` §9 `:825-827` ("`shutdown()` is terminal and the worker never comes back") | Terminal once it has stopped a worker |
| `docs/architecture.md` §13 `:5581-5583` ("it is terminal, so only the first invocation on a warm container would log") | Once it has stopped the worker a traced handler builds |
| `docs/decisions/pipeline/two-drains-deliberately-distinct.md` fence `:4` and body `:7` ("`shutdown()` is terminal") | Rewritten in place, dated: terminal once it has stopped a worker, not before; with FR-002's frozen-process sentence |
| `docs/decisions/sink-lifecycle/a-terminal-shutdown-and-a-captured-sink-are-both-reported-not-prevented.md` title `:3` (index `:470`) and body `:7` | Title and body name the worker case ("A `shutdown()` that stopped a worker, and a captured sink, are both reported, not prevented"), dated; the file name stays (`knowledge-layout.md`) |
| `docs/decisions/pipeline/lifecycle-state-has-one-holder-runtime-and-state-observes-it.md` (`:4`, `:63-67`, `:119`) | Read and kept: it already states both shapes |
| `src/log_foundry/worker.py:754-755` and the stderr literal at `worker.py:1317` | Read and kept: both are on the retired-worker path |
| `docs/specs/ARCS.md` *Serverless usability* ("`shutdown()` is terminal — the worker never comes back") | Read and kept: arc history, and true of the traced handler it describes |

**The corrected README sentences**, fixed here so the gate's silent row is exact:

- `README.md:1830`: "**Never call `shutdown()` per invocation.** Once it has stopped a worker it
  is terminal: that worker does not come back, so the first invocation on a warm container would
  log and every later one would silently log nothing." The bullet then adds that in a handler
  that only logs outside spans, `shutdown()` closes the sink on every call, so a sink that refuses
  after `close()` loses every later event.
- Row *Worker survives*: "| Worker survives | yes | **no**, once it has stopped one; after a
  `shutdown()` that found no worker, a later traced call starts one |".
- Row *Repeatable*: "| Repeatable | yes | yes: a later call closes what was written since, and
  stops a worker started since |".

**The gate.** The behaviour is already pinned: `tests/test_lifecycle_transitions.py` (around
`:372`, `:385`, `:878`, `:946`), `tests/test_api.py:994`, `tests/test_lifecycle_races.py:494` and
`tests/test_invariants_model.py:2648-2653`. A README pin that re-ran the behaviour would repeat
those tests, so a string pin is enough, provided it asserts the reason. The existing gate
`test_no_docstring_calls_the_state_after_shutdown_terminal` (`_STALE_SHUTDOWN_CLAIM`,
`tests/test_lifecycle_transitions.py:1262-1266`, corpus `:1296-1311`) reads `src/` docstrings
only. FR-003 widens it as follows:

- **Population:** `README.md` and every decision's `description` (fence), each read sentence by
  sentence, with a markdown table row read as one sentence. `src/` docstrings keep the existing
  patterns alone, because their "never comes back" sentences name the worker `stop` retires
  (`worker.py:754-755`, `__init__.py:197`).
- **Patterns, beside the existing ones:** `\bit is terminal\b`; `\b(?:is|are) terminal\b`;
  `\b(?:does not|doesn't|never|won't|will not) comes? back\b`; `\bstops? for good\b`; `only
  the first call does anything` (widened after the second diff review).
- **The subject it requires:** a match counts only where its sentence, or a table row's header,
  names `shutdown` or the worker, so a sentence about another subject is silent.
- **The conditional it accepts:** a sentence that matches is silent when it also contains one of
  `stopped a worker`, `stops a worker`, `the worker it stops` or `the background worker it stops`;
  `found no worker` was one until the second diff review, and silenced a sentence saying the
  opposite.
- **Corpus rows that must fire:** README `:1830` as at `b52cd38e` ("It is terminal: the worker
  does not come back, so the first invocation on a warm container would log and every later one
  would silently log nothing."); the *Repeatable* row as at `b52cd38e`; the *Worker survives* row
  as at `b52cd38e`; README `:1661`'s comment ("drain, close the sink, and stop for good"); README
  `:1861`'s comment.
- **Corpus rows that must stay silent:** exactly the corrected `:1830` sentence above, and the two
  corrected rows.

#### Acceptance Criteria:

- [ ] Every site in the table says what it must say. A sweep of `README.md`, `docs/`
      (excluding `docs/specs/`, `docs/spec-delivery/`, `docs/audits/` and `docs/release-notes/`)
      and `src/` for `terminal`, `never comes back`, `stop for good`, `idempotent` and `only the
      first call` near `shutdown` finds no unconditional claim. The delivery doc lists each hit
      read and why it was kept.
- [ ] The widened gate, run on `README.md` and the fences at `b52cd38e`, fails naming
      `README.md:1661`, `:1701`, `:1702`, `:1830` and `:1861` and the *Two drains* fence. It is
      silent on the rewritten text. Its corpus carries each firing row and each silent row named
      above, and each new pattern and the conditional are mutation-tested once (pattern removed,
      its row stops firing; conditional removed, the silent rows fire).
- [ ] Neither decision's file name changes. Each carries a History entry dated on the build day
      naming SPEC-112 and Q3.
- [ ] `test_the_two_docstrings_state_both_shapes_of_a_later_span` still passes, and the full
      suite passes.
- [ ] This FR serves no invariant: it corrects prose about behaviour that the pinned tests already
      hold, and changes none.

### FR-004: A refused frame read is read as no frame

#### Description:

`config._change_sink` reads its own frame twice: `sys._getframe()` at `config.py:595`, passed to
`open_command_swap`, and at `config.py:611`, inside a `finally`, passed to `end_command_swap`.
`_on_stack` (`_lifecycle.py:5608`) reads `sys._getframe()` (`:5632`) and
`sys._current_frames().get(thread)` (`:5634`) under `Raises: None.`, and is called by
`_live_taker` (`:5662`). Both reads raise an audit event (`sys._getframe` and
`sys._current_frames`), and an audit hook may raise on either. Measured at `d00bc13c` with a hook
raising `RuntimeError`: `configure(sink=...)` raised `RuntimeError`, left the config on the old
sink, freed `_sink_lock` and registered no taker. Invariant 1 is broken, and `configure()`'s
`Raises:` names neither exception.

**The rule.** Only `Exception` is absorbed. A `BaseException` raised by a hook propagates, as
every library guard does (invariant 1).

- **The first read refused:** the change has no frame. It still publishes its operation, because
  publication needs no frame (`open_command_swap` adds the token and sets
  `_calls_here.published`), so a `shutdown()` landing between the config write and the swap still
  meets it, and SPEC-097 FR-001's protection stays. It skips only the taker registration, which
  is keyed on the frame. A `shutdown()` made inside the change is therefore not deferred to it,
  and runs as it did before SPEC-097 FR-002 (inline or merged into a running stop). This is the
  §12 item's own closer.
- **A residual of the first case.** `end_command_swap` finds an operation the change never bound
  (an interrupt between publication and the binding of `command`) only by the frame. With no
  frame, such an operation stays published: its `decided` is never set, so each later
  `shutdown()` waits out its closer grace on it. That needs an audit hook refusing the read and an
  interrupt in a window of a few bytecodes. It is filed in §12 at completion, not fixed.
- **The second read refused:** `end_command_swap` still ends the change through the operation
  the change bound (`command`). Where that operation is the registered taker, it is deregistered
  and its deferred stops are taken, matched by the operation's identity. Without this, a
  `shutdown()` already deferred to the change would be dropped, never run.
- **The identity trap** (census design fact (d)). `end_command_swap` matches by
  `published.change is change` (`:5958`) and `taker.change is change` (`:5963`). Both fields are
  set to `None` once an operation ends (in `end_command_swap` itself, and in `_live_taker`). So a `None` frame
  passed in would match a stale ended operation. **A `None` frame never matches anything**:
  `open_command_swap` and `end_command_swap` stay typed `FrameType`, or take `FrameType | None`
  with an explicit `is not None` guard before every identity test.
- **A refused read in `_on_stack`** reads as "not on the stack" and returns `False`, so
  `_live_taker` drops the taker. A stop that would have deferred runs inline instead, which is the
  pre-SPEC-097 behaviour and is a stop all the same. `_live_taker`'s existing rule says what
  happens to stops already deferred to a dropped taker: the stop being made is the one that runs.
- `README.md:1718-1721` (a `shutdown()` from a sink's own code during `configure(sink=...)`
  returns at once and runs when that `configure()` finishes) gains one qualification: under an
  audit hook that refuses frame reads, such a `shutdown()` runs at once instead.

**Sites.** `config.py:595`, `:611` and `_change_sink`'s docstring (the paragraph on "Both calls are
given this call's frame"); `_lifecycle.py:5608-5639` (`_on_stack`, `Raises: None.` made true),
`:5925-5968` (`end_command_swap`), `:6446-6492` (`open_command_swap`); `configure()`'s `Raises:`
(`config.py:392-402`, unchanged and now true) and `shutdown()`'s (`__init__.py:265-267`,
unchanged); `README.md:1718-1721`; the public-api decision
`concurrent-sink-changes-are-serialized-by-one-lock-whose-wait-is-spent-from-the-swap-budget.md:63-68`
and the pipeline decision
`a-shutdown-waits-for-a-swap-in-flight-to-decide-and-a-swap-releases-only-what-the-record-owes.md:165-169`,
each gaining a dated History line for the refused-read case. The pinned bytecode and source tests
for `open_command_swap` (`tests/test_deferred_stop_bound.py:538-551`, `:655-668`, `:675-689`), the
interrupt tests (`tests/test_change_interrupts.py:83-95`, `tests/_change_interrupt_child.py:49-50`,
`:201`) and `_deferred_lock`'s pinned counts (`tests/test_runtime_holder.py:132-133`) move only as
the change requires, and each move is stated.

#### Acceptance Criteria:

- [ ] In a subprocess (`sys.addaudithook` cannot be removed), a hook armed just before the call
      raises `RuntimeError` on `sys._getframe`. `configure(sink=B)` after `configure(sink=A)`
      returns normally. `get_config().sink` is B, delivery goes to B, no taker is registered, no
      operation stays in `_swaps_running`, and `_sink_lock` is free. Both delivery paths are
      covered.
- [ ] With that hook, a `shutdown()` on another thread that lands between the change's config
      write and its swap's first section waits for the change to decide, as SPEC-097 FR-001
      requires, so the operation was published.
- [ ] The same hook armed only for the second read (the one in the `finally`), with a
      `shutdown()` deferred to the change from its sink's stop-signal setter: the deferred
      `shutdown()` runs before `configure()` returns, and no taker stays registered.
- [ ] A hook raising on `sys._current_frames`, while a change on one thread is the registered
      taker and its sink's `emit` on the drain thread calls `shutdown()`: that `shutdown()`
      returns normally and its stop runs. Nothing raises out of `_on_stack`.
- [ ] A hook raising `KeyboardInterrupt` on `sys._getframe` makes `configure(sink=…)` raise
      `KeyboardInterrupt`, and leaves `_sink_lock` free and no taker registered.
- [ ] A unit test calls `end_command_swap` with a `None` frame (or the guarded equivalent)
      against an ended operation still in `_calls_here.published` and a cleared taker, and it
      matches neither. The test reddens when the guard is removed.
- [ ] `configure()`'s and `shutdown()`'s `Raises:` sections are unchanged, and true under each
      case above.
- [ ] `docs/release-notes/v1.3.2.md` gains a short *Fixed* entry: under an audit hook that
      refuses frame reads, `configure(sink=…)` no longer raises, and a `shutdown()` made from a
      sink's own code during it runs at once.
- [ ] Serves invariant 1, by its first sentence (every public call returns normally on a fault
      of the library's own), and keeps `configure()`'s `Raises:` true. The observable's
      innermost-frame test does not see this case, since the hook's frame is innermost, so the
      criteria above assert the return and the `Raises:` instead.

### FR-005: Invariant 3 says the closer grace bounds only a swapped-out sink's close

#### Description:

Invariant 3's recorded exception ends with "what bounds the exit is `DEFAULT_CLOSER_GRACE`, carved
from the shutdown budget (`architecture.md` §13)" (`docs/invariants.md:284-289`). That is false.
The grace bounds only a swapped-out sink's close, which runs detached on a closer thread. The live
sink's close runs inline on the thread that called `shutdown()` and is unbounded. §13's entry
*`shutdown()`'s timeout bounds the drain, not the sink's `close()`* (`architecture.md:5044-5078`)
says so, and records why bounding it was built and reverted. Andrew ruled under Q13 that the live
close stays inline and the sentence is corrected. Docs only.

**The corrected sentence**, which replaces the clause from "what bounds the exit" to the end of
that sentence:

> `DEFAULT_CLOSER_GRACE`, carved from the shutdown budget, bounds only the wait for a swapped-out
> sink's close, which runs detached on a closer thread; the live sink's close runs inline on the
> thread that called `shutdown()`, or on the exit drain's, and is unbounded, so a slow one holds
> `shutdown(timeout=t)` and the exit past `t` (`architecture.md` §13, *`shutdown()`'s timeout
> bounds the drain, not the sink's `close()`*; Andrew's ruling Q13 of 2026-11-30).

**Sites.**

- `docs/invariants.md:284-289`: the sentence above.
- `docs/invariants.md:293-297`: the pointer "`architecture.md` §12, the closer-grace item" is
  re-pointed to the §13 entry by its headline.
- `docs/decisions/sink-lifecycle/a-closing-sink-refuses-at-once-a-serial-close-waits-for-the-one-call-inside-a-close-only-close-waits-a-bounded-time.md:27-28`
  ("still bounded for the exit by `DEFAULT_CLOSER_GRACE`"): corrected in place to the same
  effect, with a dated History entry.
- Read and kept, already correct: `docs/invariants.md:324` (*Guarded*, "one closer grace at
  most"); `architecture.md:5076-5078`; `src/log_foundry/_lifecycle.py:55-62`
  (`DEFAULT_CLOSER_GRACE`'s docstring); `src/log_foundry/__init__.py:239-246`; `README.md:341-345`,
  `:358` and `:1670-1677`; the decisions *A terminal `shutdown()`…* (`:7`), *The close is
  once-only…* (`:7`) and *One lifecycle owner…* (`:74-77`).
- §12: #59 moves under *Resolved*, closed by SPEC-112 as the Q13 correction.

#### Acceptance Criteria:

- [ ] `docs/invariants.md` carries the corrected sentence word for word, and
      `grep -n "what bounds the exit is" docs/invariants.md` returns nothing.
- [ ] Invariant 3's pointer names the §13 entry, and no sentence in `docs/invariants.md` points at
      a §12 closer-grace item.
- [ ] The closing-sink decision no longer says the close is bounded for the exit by
      `DEFAULT_CLOSER_GRACE` without naming the swapped-out case, and carries a History entry
      dated on the build day naming SPEC-112 and Q13.
- [ ] `git grep -n -i "bounds the exit\|bounded for the exit"` over `docs/` (excluding
      `docs/specs/`, `docs/spec-delivery/` and `docs/audits/`), `src/` and `README.md` finds only
      sentences that name the swapped-out or detached close, and #59's own record in §12. That
      record, the struck headline in `### Open` and the entry under `### Resolved`, quotes the
      old sentence as history and keeps it.
- [ ] Serves invariant 3: it makes the invariant's recorded exception state the bound the code
      keeps.

---

## Data Model

```python
# src/log_foundry/_lifecycle.py — existing records FR-001 and FR-002 read (unchanged shapes)
class _Entry:            # one ownership-record entry per stamped sink
    pid: int             # this process, another process, or _FOREIGN
    closed: bool         # a close this process performed has finished, returned or raised
    epoch: int
    # FR-002 needs to know which entries were handed as a `sink=` root. The plan chooses
    # between a slot here (for example `handed: bool`, written by stamp when configure passes
    # a root, never by _ensure_sink, the factory wrapper or the fork walk) and a record of
    # its own. A record of its own is weak (`_weak_or_strong`, as `_written` is), opted out
    # of the fork repair walk (`_FORK_SKIP`), cleared in a forked child, and pruned of dead
    # entries on write. A sink that cannot be weakly referenced is then held for life, as
    # `_written` holds one (§13, the bounded ownership record's residual 1).

class _CloseRegistry:
    _in_flight: dict[int, _Close]   # FR-001 reads it: a close in flight is a release
    _written: dict[int, object]     # FR-002 reads it through was_written(): armed means written

def released(sink: object) -> bool: ...   # FR-001's question, one home (name is the plan's)
```

## API / Interface Contract

No public name, signature or type changes. `configure()` raises `ValueError` in one more case,
with these texts. The texts are what is fixed:

```python
# the root is released
"sink has already been closed by the library, or is being closed; build a new sink, "
"or pass sink_factory= to build one in each process"

# a sink the root holds is released
"sink holds a sink the library has already closed, or is closing; build a new sink, "
"or pass sink_factory= to build one in each process"
```

```python
import log_foundry as lf
from log_foundry.sinks.file import FileSink
from log_foundry.sinks.stdout import StdoutSink

f = FileSink("app.log")
lf.configure(sink=f)
lf.info("one")
lf.configure(sink=StdoutSink())   # f is closed here
lf.configure(sink=f)              # ValueError: sink has already been closed by the library, ...
```

**Invariant 10's second approved exception**, appended to its *Approved exception* text:

> SPEC-112's refusal, at `configure(sink=…)`, of a sink the library has closed or is closing,
> and of a sink whose graph, as the library reads it beneath a sink, reaches one through any
> object, refuses a call 1.x accepted (Andrew's ruling Q1 of 2026-11-30, and
> his ruling the same day that a sink which keeps accepting after `close()` is refused too). It
> is invariant 13's refusal, the typed consumer makes no such call, and the *Changed* section of
> the pending release notes names it.

**Invariant 13's additions.** The rule paragraph gains "SPEC-112 refused a `sink=` that is, or
holds, a sink this process's ownership record marks released, with a `ValueError`". The recorded
exception on `sink=` becomes:

> A `sink=` that `configure()` cannot prove unpatchable is accepted (SPEC-079 FR-005): only exactly
> one of a closed list of builtin types is refused, and, since SPEC-112, a sink graph holding a
> sink this process has closed or is closing, reached through any object beneath the sink by the
> read the library makes of what a sink holds (`_walk_beneath`). A sink released outside the record (closed by the
> caller, by a caller's wrapper's own `close()`, or by a forked child's parent) is accepted, and
> every event it refuses is counted and announced (`architecture.md` §12).

## Configuration / Environment

No configuration key, environment variable or setting is added.

## File & Folder Structure

```
src/log_foundry/config.py            # FR-001 the checks; FR-002 the registration; FR-004 the frame reads; docstrings
src/log_foundry/_lifecycle.py        # FR-001 released(), the mark/discharge order, stamp; FR-002 the exit closes; FR-004 _on_stack, open/end_command_swap
src/log_foundry/__init__.py          # FR-002, FR-003: shutdown()'s docstring
src/log_foundry/api.py               # FR-002: the orphan-arming docstring
tests/test_handed_sink_exit_close.py # FR-002: new, the #77 table and the registration order
tests/test_frame_read_refused.py     # FR-004: new, the audit-hook subprocess tests and the identity unit test
tests/test_owed_closes.py, tests/test_ownership_record.py and the measured hand-back set   # FR-001
tests/conftest.py                    # FR-002: the isolation fixture clears the record of handed sinks
tests/test_signal_handler_calls.py   # FR-002: the held-configure [stop] row flips to one close at exit
tests/test_lifecycle_transitions.py  # FR-003: the widened gate and its corpus
README.md                            # FR-001, FR-002, FR-003, FR-004
docs/invariants.md                   # invariants 3, 5, 10, 13
docs/decisions/sink-lifecycle/…, docs/decisions/pipeline/…, docs/decisions/public-api/…   # the rewrites named above, each dated
docs/release-notes/v1.3.2.md         # FR-001, FR-002, FR-004
docs/architecture.md                 # §9, §12, §13 sites; completion: five items to Resolved, two new Open items
```

## Implementation Phases

### Phase 1: The prose that is already wrong (FR-005, FR-003)

- Correct invariant 3's sentence and pointer, and the closing-sink decision.
- Rewrite the terminal-`shutdown()` sites, widen the docstring gate to the README and the
  fences, and watch it fire on the old text first.

### Phase 2: The refused frame read (FR-004)

- Write the audit-hook subprocess tests and the identity unit test, and watch them red at
  `b52cd38e`.
- Absorb the refused reads, guard every frame identity test, and end the taker through the bound
  operation.

### Phase 3: The refusal (FR-001)

- Instrument `stamp` and run the full suite to measure the hand-back set. Then write the refusal
  tests, including the parked-between-end-and-mark test.
- Add `released()`, the two checks and the order of the mark and the discharge. Rewrite or flip
  every test in the measured set.
- Rewrite the docstring, README, invariants 10 and 13 and the sink-lifecycle decision.

### Phase 4: The exit's closes (FR-002)

- Write the table as subprocess tests and watch them red, row 18 included. Write the ordering
  test, and run the full suite to find the tests the change reddens.
- Add the exit function the drain handler binds and the close-only handler, record handed roots,
  clear the record in `tests/conftest.py`, and run the once-only closes under one keep within the
  exit's one grace.
- Rewrite invariant 5, the two pipeline decisions, the README and the docstrings.

### Phase 5: The notes and the record

- Write the *Changed* and *Fixed* entries in `docs/release-notes/v1.3.2.md`, and retitle it.
- At completion, move #2, #46, #59, #77 and #78 under *Resolved*, each struck in `### Open` with
  `→ **closed by SPEC-112**; struck and moved under *Resolved*`. File two new open items: a member
  a caller's wrapper closed itself is not marked released, so handing it back is not refused
  (FR-001); and a forked child handed a sink its parent closed accepts it (FR-001). Then
  regenerate the indexes. FR-004's residual (an operation published with no frame and never
  bound) is filed as a third.

## Revision history

- **2026-11-30, drafted.**
- **2026-11-30, revised after the spec review.**
  - **The blocker.** A handed wrapper the library never armed, whose member a `shutdown()` had
    closed, had that member closed again by its forward at exit (reproduced: `x.closes == 2` at
    write count 3). The exit's closes now run under one keep seeded with released sinks, and a
    handed caller's wrapper holding a released sink is skipped and recorded as an invariant-5
    exception. Rows 18 and 19 are added.
  - **Registration.** The drain's `atexit` registration no longer moves. `configure(sink=…)`
    registers a close-only handler only where no library handler exists, and the closes run
    once, so the drain's position relative to a caller's handlers is today's. The side-effect
    paragraph, its release-note line and its criterion are gone.
  - **FR-001's race.** The start of a release (its epoch read before its in-flight registration)
    is a second window, with its own parked test. The prescription to nest the registry's leaf
    under the record lock is dropped. The constraint the plan must keep is named instead.
  - **FR-004.** The operation is published with no frame, and only the taker registration is
    skipped, so SPEC-097 FR-001's protection stays. The invariant-1 citation now names the first
    sentence and the `Raises:`.
  - **Smaller fixes.** FR-003's gate names its patterns, its conditional and its exact rows.
    SPEC-097's held-configure row is superseded and flips. FR-002 gains a measured-set criterion,
    and `tests/conftest.py` clears the new record. Every line reference was re-read at
    `b52cd38e`, and several were corrected. Sites were added: `_lifecycle.py:1178`, `:6031`,
    `:6160-6166` and `:1150-1156`, `sinks/sentry.py:327`, `README.md:1861`, and the SPEC-098
    decision. FR-005's grep excludes #59's own record. A member added after the walk can have a
    captured entry.
- **2026-11-30, corrected before the build** (the coordinator's decisions on the plan, and the plan
  review). Each correction makes the spec say what the code it names does.
  - **The graph read.** FR-001's member check and FR-002's condition 5 read the graph with
    `_walk_beneath`, not the stamp walk. Run at `ff17d60e`: for a caller's wrapper with no package
    base class, `_reachable_sinks` does not reach its member and `_installed_graph` does, so
    condition 5 as written would have closed `x` a second time at exit under a duck-typed
    `Closes(x)`. Rows 20 to 22 are added. A released sink reachable through any object beneath a
    handed sink now refuses it, and the invariant 10 and 13 texts say so.
  - **The caller's-wrapper test.** The exit uses `_ships_close`, not the exact-class
    `_fork._defined_here`: run, `class MyMulti(MultiSink): pass` reads `False` under the exact
    class and `True` under `_ships_close`, and its inherited `close()` forwards through `release`,
    which the keep steers.
  - **The held call.** The validation-time check runs only outside a library lock section.
    Raised from a signal handler inside `_close_owed`'s take section (the plan reviewer's `p2.py`),
    it would have left that section with a sink taken and not handed off.
  - **The once-only latch** is reset in a forked child and by the test isolation reset.
- **2026-11-30, at completion.** The API example imported `FileSink` and `StdoutSink` from
  `log_foundry.sinks`, which does not re-export them, so it raised `ImportError`; each is now
  imported from its own module, as the release notes do.
- **2026-11-30, after the first diff review.** A caller's `atexit` handler that runs after the
  library's exit handler and logs to a handed, never-written sink now finds it closed, where at
  `b52cd38e` that log was delivered. Andrew's ruling Q15 covers it (the coordinator's decision:
  document and pin, no design change), so FR-002 states it, its README criterion is amended from
  "unchanged" to say it, and invariant 5's recorded exceptions gain it.
- **2026-11-30, after the second diff review.** Condition 5 is rewritten as one pass over a
  member-to-holders map built from one read of each holder's graph under a budget shared by the
  whole exit, because three defects of the same class had recurred in the per-candidate test: a
  falsy sink, or one whose `__bool__` raised, was filtered by truth and cost every handed sink its
  close; two candidates holding each other were never closed; and a caller's wrapper over a sink
  an expired drain was still inside was closed. Candidates in a cycle with no outside holder are
  now closed together, a caller's wrapper reaching an owed or in-flight sink is skipped, a fault
  about one sink costs that sink only, and past the budget the exit closes none of them and says
  so. FR-001's gaps gain a `weakref.proxy` to a released sink. FR-003's gate also catches "stops
  for good", "doesn't" and "won't come back" and any "is terminal", counts a match only where the
  sentence, or a table row's header, names `shutdown()` or the worker, and no longer exempts a
  sentence for "found no worker". Invariant 5's text says each of these.
- **2026-11-30, after the third diff review** (an execution frame, which built seven probes).
  Condition 5 is restated as one structural rule over U, what is not the exit's to close: released,
  owed and in-flight sinks, and the graph of every live holder outside the candidates. Rule 1
  rejects a sink whose graph holds a caller's wrapper reaching U (a shipped wrapper over such a
  wrapper was accepted, probe q1); rule 2 rejects a sink sharing a member with an accepted one where
  a caller's wrapper is in either graph, and, within one graph, a sink whose caller's wrapper's
  member is reached a second way (a pair of caller's wrappers in a cycle closed one of them twice,
  overlapping, probe q2); rule 3 seeds the keep with U, which turns rows 23 and 24's `x` from 1 to
  0. **This reverses the second review's "closed together"**: sinks that hold each other are now
  left open, since a plain sink holding another cannot be told from a caller's wrapper that closes
  it. A fault reading a holder outside the candidates fails closed, as a trip does (probe q6). A
  close in flight when the exit drain began counts as in flight, since the drain waits for it and
  a sink the record never held is then forgotten (found by the property test). The configured
  sink is closed inline before the detached closes start (probe q3). A seeded generative test,
  `tests/test_handed_exit_property.py`, now guards the class.
- **2026-11-30, after the fourth diff review** (a guard-power frame). A `weakref.proxy` (as the root
  or under `MultiSink` or `FilteringSink`), a caller's `Sink` subclass holding its member through a
  helper object or a nested container, a bound method and a closure each hid a member from the
  read, and the exit closed `x` twice where `b52cd38e` closed it once. **Andrew ruled (2026-11-30)
  that the exit's close stops at shipped sinks**: condition 5 now closes a handed, never-written
  sink only when its whole graph is the package's own, with no proxy, and a caller's own sink
  class stays open as in 1.3.1. Rules 1 and 2 and the in-graph rule are removed as vacuous: each
  judged a caller's wrapper inside a candidate's graph, and no candidate now has one. The
  excusing of a candidate held by another goes too: every qualifying candidate takes itself, and
  the keep skips it in any forward. Two extensions follow the ruling's reason, each flagged for
  Andrew: a `CallbackSink` with `on_close` is the caller's code at close and does not qualify, and
  a live holder outside the candidates that is not the package's own fails the exit closed, since
  its `close()` reached a handed `x` through a closure and closed it again at exit (measured).
  Rows 19, 22, 23 and 24 change, and the named rows are added.
- **2026-11-30, after the fifth diff review.** The live-holder rule saw only live caller's sinks: one
  closed by a swap and collected, or kept only inside a collected shipped wrapper, still let the
  exit close `x` a second time. A per-process latch, set whenever the library arms or releases a
  sink that is not the package's own, now fails the exit closed too. A shipped sink the caller
  closed itself is skipped where its closed guard shows it; the rest, and members, are recorded
  exceptions, and the README's "Every sink you pass here is closed once" says so. The in-flight
  half of U gains its own test, and `in_flight_at_start` is removed: the record's closing and
  closed marks already hold a close the drain waited for. The named rows are added.
- **2026-11-30, after the sixth diff review.** A shipped sink holding a client, producer or
  connection the caller injected runs the caller's object at close (`AzureEventHubsSink` closes an
  injected producer, `KafkaSink` flushes one, `NATSSink` closes its client), so it is not the
  package's own, for qualifying a candidate and for the latch: the eight injected-client sinks
  without an ownership flag gain `_owns_<client|producer>`, and the roster test holds all sixteen.
  The latch is set in `release()` once `releasable` has passed, not at arming and not on a
  refused take, so a forked child's refusal of an inherited caller's sink leaves it clear. The
  named rows are added.
