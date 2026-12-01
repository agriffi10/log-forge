"""SPEC-035 FR-002 — every guard that asks about the worker declares which question it asks.

Three reviewers told SPEC-033 "ownership, not liveness", each naming a different call site; each
was fixed, and a fourth site shipped broken. SPEC-035 FR-001 was that fourth one, and its own
first draft prescribed a predicate that would have re-broken SPEC-033 the other way. The fix
for a defect that recurs at *sites* is not another site-by-site correction: it is a roster the
tests derive, so a new or changed site must be classified before it can pass.

The roster is walked out of `decorator.py`'s AST rather than hand-listed, for the reason the sink
rosters are (SPEC-028 FR-002, SPEC-032): a hand-maintained list rots, and this one is about
completeness.

**What it is complete about is guards that name the worker**, and that is narrower than "who owns
a close". The orphan path answers the same ownership question with no worker in it —
`_note_orphan_emit`'s `sink is _orphan_sink`, `_close_orphan_sink`'s `owed is None`,
`_adopt_declined_swap`'s re-arm guard, `_swap_sink`'s `old is None or old is new_sink` — and none
of them is filed here. That is scope, not oversight: the recurring defect this exists to stop is a
*worker* predicate answered with the wrong category. But SPEC-035 FR-003's own defect lived in
that other family, as an assignment rather than a predicate, so a reader must not take a green
roster as covering it. Recorded rather than quietly widened (SPEC-021), because widening the
sentinels to reach it would also match every sink comparison in the module.

**The module boundary is `decorator.py`, and that is a scope choice too.** `worker.py` decides
the same kind of question inside the object — `_close_if_owed`, `swap_sink`'s three
`_shutdown_done` re-checks, `shutdown`'s own gates — and none is filed. The four defects this
exists for were all in `decorator.py`, where the question is "which of the module's several
paths owns this", while inside `Worker` the answer is always "this worker"; but a fifth defect
is not obliged to respect that, and the FR's single-module scope is stated here rather than
left to be inferred from what the walker happens to be pointed at.

**One cost is recorded rather than paid down here.** The seam lint below and its exclusive
helpers are ~43% of this file, and four consecutive review rounds found a defect in them while
finding none in the roster they sit beside — what they protect is prose in a data table. A
line-oriented seam check over the same derived scope would need no source segment, no tokenizer
and no shape refusal, collapsing roughly half of it. It is **not** done here: the current reader
was just measured correct in both directions and pinned by six mutations, and replacing a
verified implementation with an unverified one during the review that verified it is how scope
added mid-review earns confidence it has not (`docs/process/reviewer-contract.md`). It belongs in its own change.
"""

import ast
import inspect
import io
import itertools
import pathlib
import textwrap
import tokenize

import pytest

# A plain import, not `importorskip`: a roster whose value is that it cannot be bypassed must
# not skip itself when the module it walks is renamed or fails to import.
from log_foundry import _lifecycle, decorator

# Tokens that make an expression a question about the worker. Every one names the worker, and
# that is load-bearing rather than incidental: SPEC-035 FR-003 answers "who owns the new sink"
# with a **return value** rather than a predicate, so the variable holding it is named
# `worker_holds_sink` — a roster keyed on worker-naming tokens cannot see a verdict stored under
# a name that hides what it is about. A first draft used the token `adopted` instead and matched
# `continue_trace`'s trace-context variable, which is not a worker question at all: a heuristic
# broad enough to catch every phrasing also catches things that are not the subject.
#
# SPEC-054 added the last five, and the first of them is the reason the list needed revisiting
# at all: `"retired"` is **not** a substring of `"retirements"`, so moving the retirement latch
# from a per-worker boolean to the owner's count would have dropped `_worker_health`'s guard out
# of the roster with the suite green and the re-derived floor blessing the shrink — the exact
# "a refactor silently shrinks a derived guard" shape this file exists to catch. `_epoch`,
# `in_flight`, `held` and `may_be_inside` name the questions that replaced `worker_owns` and
# `worker_owns_now`. Measured when they were added: the walked counts did not move
# (`_lifecycle` 46, `decorator` 2), so they over-match nothing here — and over-matching is the
# safe direction anyway, since it demands a classification rather than skipping one.
#
# SPEC-116 adds `marked_by`, the read of the marks a call on a caller's thread leaves while it is
# inside a sink: `held` now answers from it too, and every take site reads it a second time after
# its withdrawal, so a site that stopped reading it would close a sink under an orphan write with
# the suite green unless the roster demands a row.
#
# These are the *base*. The set actually used is derived per-tree by
# :func:`_accessor_names`, which adds any function that hands the worker back, because a
# hand-written token list is the one hand-list left in a file whose whole argument is that
# hand-lists rot.
_BASE_SENTINELS = (
    "_worker",
    "worker",
    "draining",
    "retired",
    "retirements",
    "_epoch",
    "in_flight",
    "held",
    "may_be_inside",
    "marked_by",
)

EXISTENCE = "existence — is there a worker at all, and therefore anything to do"
LIVENESS = (
    "liveness — who *performs* an action, and a retired worker performs nothing. Reading that "
    "same retirement in order to *report* it is this question asked for a different purpose, "
    "not a fifth category"
)
MOMENT = (
    "moment — is anything using this sink right now. **Two predicates**, because an abandoned "
    "drain answers them oppositely: `in_flight` reads `draining`, for the signal refresh, where "
    "an abandoned drain counts as over; `held` reads thread liveness, for the close, where it "
    "counts as still inside, and since SPEC-116 also the marks a call on a caller's thread leaves "
    "while it is inside the sink (`marked_by`). `worker.claim_stop(deadline)` is the same question asked as a "
    "transition (sets `_stopped`, records the deadline, takes `Worker._lock`), not a third "
    "predicate"
)

# One row per site: (enclosing function, the expression as `ast.unparse` renders it) -> why.
# Adding a call site without adding a row fails `test_every_worker_predicate_is_classified`,
# which is the whole point of the FR: a new site must be *decided*, not defaulted.
# Keyed by (function, expression, occurrence index within that function): two textually
# identical guards in one function ask two questions and get two rows.
ROSTER: dict[tuple[str, str, int], tuple[str, str]] = {
    ("_get_worker", "_state.worker_exists()", 0): (
        EXISTENCE,
        (
            "the double-checked build, outer half, and deliberately **unlocked** - this is the "
            "@trace hot path, so the question must not acquire anything (SPEC-040 FR-002). "
            "Neither liveness nor ownership: a retired worker is still the process worker, and "
            "rebuilding one would fight a process trying to exit (SPEC-019)."
        ),
    ),
    ("_get_worker", "worker is None", 0): (
        EXISTENCE,
        (
            "the test the unlocked binding above feeds. Filed apart from its binding because "
            "the binding can be retargeted at a liveness helper without this line changing, "
            "which would rebuild a worker on every call once one retired."
        ),
    ),
    ("_get_worker", "_state.worker_exists()", 1): (
        EXISTENCE,
        (
            "the second half of the double-check, re-read under the lock. Two bindings for one "
            "idiom is the honest count: each is a separate decision the compiler will not "
            "merge, and collapsing them hides that the outer one is deliberately unlocked."
        ),
    ),
    ("_get_worker", "worker is None", 1): (
        EXISTENCE,
        (
            "the locked half's test, and the one that actually decides whether a worker is "
            "built. Concurrent first-flushes both reach it; exactly one sees None."
        ),
    ),
    ("_get_worker", "worker", 0): (
        EXISTENCE,
        (
            "the **publication** of the newly built worker into the global, under the lock - the "
            "right-hand side of `_worker = worker`, not the return, which the walker excludes "
            "deliberately (`_boolean_positions`: a return hands the object to a caller who asks "
            "their own question). It is a write rather than a question, and it is on the roster "
            "as a stale-detector on the one line in `src/` that assigns `_worker`: any edit to "
            "how the worker is published changes this text and forces a re-decision. No claim "
            "is made that binding a local fixed anything - `_worker` is assigned in exactly one "
            "place and only under `_worker_lock`, so it is monotone None -> W and the previous "
            "`return _worker` after the lock could never have handed back a different object."
        ),
    ),
    ("_get_worker", "worker", 1): (
        EXISTENCE,
        (
            "the registration of that same object as the **late worker** for a `shutdown()` "
            "already running (SPEC-044 FR-001) - the right-hand side of `_late_worker = worker`. "
            "Existence for the reason the publication above is: it is a write of the object just "
            "built, not a question about it, and what decides whether it happens is "
            "`_state._shutdown_running`, which names no worker and gets no row. Ordering matters "
            "and was checked - `_state._worker = worker` stays **above** this line, so index 0 "
            "keeps naming the publication and this one is index 1."
        ),
    ),
    ("_rebuild_worker_after_fork", "_state.worker_exists()", 0): (
        EXISTENCE,
        (
            "the snapshot the two questions below read, taken once. The existence question "
            "rather than the liveness one, because both of those questions have to be "
            "answered and a helper "
            "that folds retirement into None collapses them into one: a retired worker still "
            "needs its queue replaced, which is what stops the child's next submit blocking on "
            "an inherited queue.Queue mutex. **This is the first binding on the roster that "
            "feeds two categories**, and the category filed is the first question it answers "
            "rather than a claim that the second is the same. _worker_health's rule - each "
            "binding classified by the one question it feeds - was written where two questions "
            "had two bindings, because the second read a different object; here there is one "
            "object and no second binding to invent honestly. Filing it still does the work a "
            "binding row is for: rebinding changes this text and the stale-row check fires."
        ),
    ),
    ("_rebuild_worker_after_fork", "worker is None", 0): (
        EXISTENCE,
        (
            "whether this process ever built a worker. A child of a parent that only ever "
            "logged outside a span has nothing to rebuild, and standing one up here would give "
            "it a drain thread the parent never had - SPEC-013's refusal to create a worker in "
            "order to prove there is nothing to drain."
        ),
    ),
    ("_adopt_factory_after_fork", "_state.worker_exists()", 0): (
        EXISTENCE,
        (
            "whether a worker is there to point at the child's own factory sink (SPEC-079 "
            "FR-006). Existence, not liveness: a retired child's worker still names a sink, and "
            "the child's sink must replace the inherited one wherever the inherited one is named."
        ),
    ),
    ("_adopt_factory_after_fork", "worker is not None", 0): (
        EXISTENCE,
        ("the guard on the result of the call above: the same existence question, asked once."),
    ),
    ("_clear_after_fork", "_state.live_worker()", 0): (
        LIVENESS,
        (
            "which worker's sink the child must owe a close (SPEC-079 FR-004). Liveness, because "
            "the arm says a worker will deliver to that sink and a retired worker performs "
            "nothing: a retired child's sink is owed only if the parent already owed it."
        ),
    ),
    (
        "_clear_after_fork",
        "worker is not None and id(worker.sink) not in _state._closes.owed",
        0,
    ): (
        LIVENESS,
        (
            "the arm's guard: a live worker whose sink a fork inside `_get_worker`'s section left "
            "unowed. The live result of the call above, so the same question, asked once."
        ),
    ),
    ("_rebuild_worker_after_fork", "_state.live_worker() is not None", 0): (
        LIVENESS,
        (
            "who performs: a retired worker performs no delivery, so the child gets no drain "
            "thread and a fork does not undo a shutdown() (SPEC-039 FR-002 AC-4). Hoisted into "
            "a named binding rather than left inline in the call, because a keyword argument is "
            "not a position this roster files - the decision would have been invisible. It is "
            "deliberately not ownership: nothing here is deciding who closes a sink. "
            "Was `not worker.retired` until SPEC-054 FR-001 moved the latch off the worker; the "
            "question and its category are unchanged, and it now asks the one helper rather "
            "than a per-worker flag that agreed with the process's by convention."
        ),
    ),
    ("Runtime.live_worker", "self._worker", 0): (
        LIVENESS,
        (
            "the snapshot the helper's own test reads. A binding is classified by the question "
            "it feeds, which is the only category a binding can have - and it is on the roster "
            "because rebinding is how a guard changes category without its text changing."
        ),
    ),
    ("Runtime.live_worker", "worker is None or self.retirements > worker._epoch", 0): (
        LIVENESS,
        (
            "the definition of the liveness helper itself, rather than a consumer of it. "
            "SPEC-054 FR-001 replaced the per-worker latch it read with the owner's count: a "
            "worker is live while the count has not moved past the one it recorded at its "
            "build. A count rather than a boolean because a worker built after a shutdown() "
            "returned still delivers, and against a latch every event it delivered would be "
            "counted as stranded. Spelled `>` rather than `!=`, matching worker.py's five "
            "reads: the two are equivalent only because the count is monotonic, which is a "
            "property of the current source and not of the design."
        ),
    ),
    ("_shutdown_worker", "_state.worker_exists()", 0): (
        EXISTENCE,
        (
            "which exit path to take. A worker that exists drains first, and only then is the "
            "orphan sink considered. What the else branch adds is not the orphan close - that "
            "is attempted on both branches and declines under _close_orphan_sink's ownership "
            "guard (SPEC-033 FR-002) - but the closer grace, which the worker branch leaves to "
            "Worker.shutdown so it is charged once rather than twice (SPEC-031 FR-006). "
            "Bound rather than read twice, so the branch and the shutdown it performs cannot "
            "name two different workers."
        ),
    ),
    ("_shutdown_worker", "worker is not None", 0): (
        EXISTENCE,
        (
            "the test the binding above feeds, filed separately because the binding can be "
            "retargeted without this line changing - the shape SPEC-035 FR-002 exists to catch."
        ),
    ),
    ("_shutdown_worker", "worker.claim_stop(op.deadline)", 0): (
        MOMENT,
        (
            "whether this caller is the one stopping the worker right now, and therefore "
            "whose deadline the exit drain declines against (SPEC-062 FR-001). The once-only "
            "gate and the deadline record are one decision under Worker._lock, taken inside "
            "the same critical section that moves the count, so a backoff the owner's set "
            "wakes finds the deadline of the caller whose join follows. Moment rather than "
            "liveness: a worker that lost its gate is still live, and the question is only "
            "whether a stop is already under way on it."
        ),
    ),
    ("_shutdown_worker", "worker is None", 0): (
        EXISTENCE,
        (
            "whether to raise the shutdown-in-progress counter (SPEC-044 FR-001), asked in the "
            "**same critical section** as the binding above so the retirement latch and the "
            "worker read cannot straddle a `_get_worker`. Existence rather than liveness: the "
            "counter exists to catch a worker that does not exist *yet*, and a retired worker "
            "found here is still the process worker and takes the branch that drains it. A "
            "second test of one binding rather than a re-read, which is what makes it safe to "
            "file apart from `worker is not None`."
        ),
    ),
    ("_shutdown_worker", "_state._late_worker", 0): (
        EXISTENCE,
        (
            "the read of whatever `_get_worker` registered while this call was running, in the "
            "last critical section - the right-hand side of `late_worker = _state._late_worker`, "
            "taken together with lowering the counter so nothing can be registered into a gap "
            "between the two. Existence: the question is only whether anything appeared. Bound "
            "rather than read twice for the reason the rows above are, and the local is named "
            "`late_worker` deliberately so that its test below is itself filed."
        ),
    ),
    ("_swap_sink", "_state.live_worker()", 0): (
        LIVENESS,
        (
            "the call that answers who performs. What is classified here is the *call*, not a "
            "second decision: the two rows below consume this verdict and cannot be answered "
            "with another category without editing this line. It is kept as its own row "
            "because the call moves independently of the tests that read it - reverting FR-001 "
            "puts a _live_worker() call back into the signal refresh's predicate (then "
            "_offer_orphan_signal, now _will_hand), and a roster that "
            "counted only predicates would not notice."
        ),
    ),
    ("_swap_sink", "worker is not None", 0): (
        LIVENESS,
        (
            "the in-lock branch: a live worker means the orphan path relinquishes its record, "
            "because that worker is *expected* to own the handoff - and reports through "
            "swap_sink's return value when it does not, which is the row two below (SPEC-035 "
            "FR-003). Liveness rather than ownership - a retired worker performs no swap, so "
            "the record must stay with the orphan path. This is the branch the loss is "
            "measured at: answering it with existence leaves a sink adopted after a retired "
            "worker closed by nobody."
        ),
    ),
    ("_flush_worker", "_state.worker_exists()", 0): (
        EXISTENCE,
        (
            "SPEC-097 FR-003's refusal, the call's first read: is this thread the drain thread "
            "of the worker that exists, retired or not. A flush there asks its own thread to "
            "answer a marker, so it returns `re-entrant` before it sweeps, opens its window or "
            "queues anything. Existence, not liveness: a retired worker's drain thread can still "
            "be inside a sink's `emit` during its exit drain, and a flush from there waits on "
            "itself just the same. Compared by identity with `_thread`, never by name."
        ),
    ),
    ("_flush_worker", "_state.worker_exists()", 1): (
        EXISTENCE,
        (
            "the snapshot the existence test below reads. Deliberately the existence question "
            "rather than _live_worker(), and what that buys is the honest verdict, not a "
            "drain: "
            "Worker.flush returns False immediately once _shutdown_done, so resolving liveness "
            "here would answer True for a queue nothing will ever read - SPEC-021's false "
            "success, in the call SPEC-013 built for a process that is not exiting. Measured "
            "with one post-shutdown call queued, and pinned by "
            "test_module_flush_after_shutdown_returns_false_promptly."
        ),
    ),
    ("_worker_health", "_state.worker_exists()", 0): (
        EXISTENCE,
        (
            "the snapshot the existence test below reads. The existence question again, and for "
            "the same reason: a retired worker's counters are exactly what health() is "
            "asked for "
            "(SPEC-030 FR-001), so resolving liveness here reports zeros instead - measured, "
            "queued, failed_batches and submitted_after_shutdown all collapse to 0, which "
            "leaves SPEC-030's retired-plus-submitted pair with a term that can never fire."
        ),
    ),
    ("_worker_health", "_ledger_reading().ledger", 0): (
        EXISTENCE,
        (
            "the event ledger read for health().events (SPEC-088 FR-004), whose worker terms come "
            "from the process worker whether or not it has retired: a retired worker's queue is "
            "what the ledger reports as stranded, so the existence question is the one asked, as "
            "it is for the counters beside it."
        ),
    ),
    ("_check_ledger", "_ledger_reading().ledger.unaccounted", 0): (
        EXISTENCE,
        (
            "the shutdown check's reading (SPEC-088 FR-003), which runs once the call has retired "
            "the worker it stopped, so it must read that worker's terms by existence: asked by "
            "liveness, a drain that ended holding events would read as no worker at all and the "
            "events it held would never be reported."
        ),
    ),
    ("_worker_health", "None if worker is None else worker.health()", 0): (
        LIVENESS,
        (
            "the snapshot whose retired field the row below reads, and the reason this "
            "function's binding is not ambiguous: the two questions here are fed by two "
            "bindings, so each is classified by the one question it feeds rather than by a "
            "choice between them."
        ),
    ),
    ("_flush_worker", "worker is not None", 0): (
        EXISTENCE,
        (
            "is there a queue to drain at all. Was `worker is None` guarding an early return; "
            "SPEC-036 FR-002 inverted it because the sink's own flush must still run in a "
            "process that has no worker — an orphan-only process with a client-buffering sink "
            "would otherwise never reach its buffer, the shape SPEC-031 FR-006 and SPEC-033 each "
            "found on the close path. Not liveness: a retired worker's queue is still drained "
            "here, and `Worker.flush` reports `retired` itself. ~~`worker is None`: a process "
            "that never logged has nothing to drain, and building a thread to prove it would be "
            "pure cost (SPEC-013)~~ — the same reason, inverted: that half is now the `is not "
            "None` branch, and the fall-through still builds nothing."
        ),
    ),
    ("_flush_worker", "worker._flush_marked(timeout, counted=counted)", 0): (
        LIVENESS,
        (
            "re-keyed from `worker.flush(timeout)` at SPEC-089 FR-003, the same question, and "
            "from `counted=True` after its second diff review, when a start that could not be "
            "read stopped asking the drain for a snapshot: "
            "`_flush_marked` is `Worker.flush`'s body, now also returning the marker it queued "
            "so the caller can close the window's counts. "
            "who *performs* the drain, and a retired worker performs nothing — `Worker.flush` "
            "returns a falsy result with reason `retired` as its first statement, before the "
            "liveness check and before any queue work. It is a **binding** because SPEC-036 "
            "FR-002 sequences the sink's own flush *after* the drain, so the drain's verdict has "
            "to be held while that runs; it was `return worker.flush(timeout)`, which the walker "
            "does not file because a Return is filed only for a boolean-shaped value. The "
            'precedent is `("_worker_health", "worker.health()", 0)` — a method-call binding '
            "on the worker, filed here. SPEC-036 FR-002 AC-9 settles this rather than leaving it "
            "to be discovered at build time against a red test, and settles it as a category that "
            "already exists: an earlier draft claimed none of the four described performing a "
            "drain, which is false against LIVENESS's own definition."
        ),
    ),
    ("_flush_worker", "_open_window()", 0): (
        EXISTENCE,
        (
            "the start of the flush's counted window (SPEC-089 FR-002), read before the sweep. "
            "It reads the event ledger through `_ledger_reading`, which takes the process worker "
            "by existence, retired or not, for the reason `_worker_health`'s ledger row gives: a "
            "retired worker's queue is the ledger's stranded term, and a flush after shutdown "
            "must see it rise."
        ),
    ),
    ("_flush_worker", "_close_window(worker, marker, deadline, start) if counted else None", 0): (
        EXISTENCE,
        (
            "the end of the flush's counted window (SPEC-089 FR-003), handed the worker the "
            "existence binding above found, and skipped when the start could not be read (the "
            "second diff review, MINOR 5). A retired worker is read rather than skipped: the "
            "buffers a post-shutdown flush sweeps into its queue are what the result counts as "
            "stranded, which liveness would report as no worker and no loss. It is handed the "
            "start too, whose pid says which process the wait for a dying drain belongs to (the "
            "execution-frame review, MINOR 1)."
        ),
    ),
    (
        "_await_accounting",
        "worker._drain_accounted.wait(step) or (left is not None and left <= step)",
        0,
    ): (
        LIVENESS,
        (
            "has the dying drain made its last debit, so that what it held is in drain_lost and "
            "its queue stranded (SPEC-089 FR-003) — `_close_window`'s dying test, asked again "
            "slice by slice. The wait is sliced only so that a thread forked during it stops "
            "waiting on the child's resumed drain, which sets the event when it ends (the "
            "execution-frame review, MINOR 1); the second half is the deadline, not a worker "
            "question."
        ),
    ),
    (
        "_close_window",
        "worker is not None and threading.current_thread() is not worker._thread",
        0,
    ): (
        MOMENT,
        (
            "is the calling thread the drain thread right now (SPEC-089 FR-003) — the guard "
            "`Worker.claim_stop` and `Worker.stop` use. A flush made from the dying drain's own "
            "stderr line runs on that thread, and joining it would wait for itself; `join` "
            "raises there. The `is not None` half is existence: with no worker there is no "
            "drain to wait for and the end is read at once."
        ),
    ),
    (
        "_close_window",
        "unwinding or (worker._drain_finished.is_set() and worker._thread.is_alive())",
        0,
    ): (
        LIVENESS,
        (
            "is the drain dying, so that what it held is not yet in drain_lost and its queue not "
            "yet stranded (SPEC-089 FR-003). Thread liveness, not `_drain_finished` alone: the "
            "flag is set before `_terminal_failure` debits and the thread ends after it, so the "
            "wait is for the thread. An expired shutdown leaves the flag clear on a drain still "
            "working, which is why its pessimistic answer causes no wait."
        ),
    ),
    ("_flush", "_lifecycle._get_worker()", 0): (
        LIVENESS,
        (
            "who *performs* the submit of a finished span's buffer — `_sweep_open_spans`'s "
            "sibling, and filed the same way, by the question it feeds: `worker.submit(events)`. "
            "Not existence, for that row's reason: `_get_worker` answers existence by "
            "construction. It became a roster site in SPEC-050 FR-003 without becoming a new "
            "question: the call was already here, inline as `_get_worker().submit(events)`, "
            "which files nothing. Binding it is what the sweep site already does and for the "
            "identical reason — `_get_worker` can raise out of `Thread.start()`, and a detach "
            "that already happened leaves the events in a discarded local, so `_end` counts "
            "zero into `in_span_lost` on precisely the path the counter exists for."
        ),
    ),
    ("_sweep_open_spans", "worker is None", 0): (
        EXISTENCE,
        (
            "whether this sweep has resolved its worker yet - a test of the sweep's own local, not "
            "of the process worker. A pass that meets a buffer before it has one stops without "
            "detaching, so the worker is built outside `_sweep_lock`: building it hands the sink "
            "its stop signal, and a setter that flushes or finishes a span takes that lock."
        ),
    ),
    ("_sweep_open_spans", "not needs_worker", 0): (
        EXISTENCE,
        (
            "the pass's verdict on the row above: nothing met a buffer without a worker, so the "
            "sweep is done. Matched only because the name contains `worker`."
        ),
    ),
    ("_sweep_open_spans", "_lifecycle._get_worker()", 0): (
        LIVENESS,
        (
            "who *performs* the submit of a swept buffer. It is a binding rather than a "
            "predicate, filed by the question it feeds: `worker.submit(buffered)`. Deliberately "
            "not existence — `_get_worker` answers that by construction, building one when none "
            "exists, which is SPEC-036 FR-001 narrowing SPEC-013's refusal for a sweep that "
            "found events. A retired worker still performs nothing here and the submission is "
            "counted in `submitted_after_shutdown` (SPEC-030), which is the documented "
            "behaviour for logging after shutdown rather than a case this site decides. It is "
            "bound rather than called inline because it must be resolved **before** the buffer "
            "is detached: `_get_worker` can raise out of `Thread.start()`, and a detach that "
            "already happened leaves the events in a discarded local — measured, 3 of 4 "
            "destroyed with `flush()` reporting success and every counter zero."
        ),
    ),
    ("_abandon", "_sweep_held_here()", 0): (
        EXISTENCE,
        (
            "whether this thread is already inside the sweep hold (SPEC-091 FR-001), which a collector callback or finalizer run inside one is. Not a worker question at all: matched only because `held` is a base sentinel (SPEC-054, for `Worker._held`). Filed rather than excluded, since excluding a name from a completeness roster is how a later site under it goes unseen. Here a nested abandon defers its take and its debit to the holder."
        ),
    ),
    ("_adopt_unswept", "_sweep_held_here()", 0): (
        EXISTENCE,
        (
            "whether this thread is already inside the sweep hold (SPEC-091 FR-001), which a collector callback or finalizer run inside one is. Not a worker question at all: matched only because `held` is a base sentinel (SPEC-054, for `Worker._held`). Filed rather than excluded, since excluding a name from a completeness roster is how a later site under it goes unseen. Here a nested `continue_trace()` is refused rather than re-entering the hold."
        ),
    ),
    ("_flush", "_sweep_held_here()", 0): (
        EXISTENCE,
        (
            "whether this thread is already inside the sweep hold (SPEC-091 FR-001), which a collector callback or finalizer run inside one is. Not a worker question at all: matched only because `held` is a base sentinel (SPEC-054, for `Worker._held`). Filed rather than excluded, since excluding a name from a completeness roster is how a later site under it goes unseen. Here a nested close defers its swap and submit to the holder, after "
            "`_lifecycle._get_worker()` has already resolved the worker."
        ),
    ),
    ("_sweep_open_spans", "_sweep_held_here()", 0): (
        EXISTENCE,
        (
            "whether this thread is already inside the sweep hold (SPEC-091 FR-001), which a collector callback or finalizer run inside one is. Not a worker question at all: matched only because `held` is a base sentinel (SPEC-054, for `Worker._held`). Filed rather than excluded, since excluding a name from a completeness roster is how a later site under it goes unseen. Here a nested `flush()` takes nothing from its own context and reports "
            "`abandoned`."
        ),
    ),
    ("_sweep_registered", "_sweep_held_here()", 0): (
        EXISTENCE,
        (
            "whether this thread is already inside the sweep hold (SPEC-091 FR-001), which a collector callback or finalizer run inside one is. Not a worker question at all: matched only because `held` is a base sentinel (SPEC-054, for `Worker._held`). Filed rather than excluded, since excluding a name from a completeness roster is how a later site under it goes unseen. Here a nested sweep, the drain's or a `flush()`'s, takes nothing and returns "
            "`None`."
        ),
    ),
    ("_sweep_registered", "span.held", 0): (
        EXISTENCE,
        (
            "the span's count of leading events a worker sweep leaves, 1 while `span.start` is "
            "buffered (SPEC-091 FR-001). Not a worker question: matched only because `held` is a "
            "base sentinel (SPEC-054)."
        ),
    ),
    ("_sweep_open_spans", "worker is not None", 0): (
        EXISTENCE,
        (
            "whether this sweep resolved a worker to announce its totals through, once the hold is "
            "released (SPEC-091 FR-001) - a test of the sweep's own local, the sibling of its "
            "`worker is None` row. A sweep that met no buffer resolved none and has nothing to "
            "announce."
        ),
    ),
    ("_begin", "_lifecycle._state._worker is None", 0): (
        EXISTENCE,
        (
            "whether the process has built its worker yet, so the open builds it (SPEC-091 "
            "FR-002): the drain thread can sweep the process's first span only once one exists. "
            "Existence, not liveness: a retired worker is still the process worker, and building "
            "another would fight a process trying to exit (SPEC-019). Read as one attribute load, "
            "not through `worker_exists()`, so that once a worker exists the open calls no "
            "`_lifecycle` function (FR-005)."
        ),
    ),
    ("_drain_deferred_closes", "_lifecycle._state.worker_exists()", 0): (
        EXISTENCE,
        (
            "the worker a deferred close's buffer is handed to (SPEC-091 FR-001). It exists by "
            "construction, because the nested close resolved `_get_worker()` before it deferred. "
            "Existence rather than liveness, as for `_flush`'s own submit: a retired worker is "
            "still handed the buffer, and the retirement read counts it as submitted after "
            "shutdown."
        ),
    ),
    ("_drain_deferred_closes", "worker is None", 0): (
        EXISTENCE,
        (
            "the row above's verdict, for a path no caller reaches: with no worker the buffer is "
            "counted in `in_span_lost` rather than dropped silently."
        ),
    ),
    ("_flush_worker", "_sweep_every_registered_span(worker)", 0): (
        EXISTENCE,
        (
            "the registry sweep a `flush()` makes into the process worker (SPEC-091 FR-003), "
            "existence for this function's other reads' reason: a `flush()` after `shutdown()` "
            "hands to the retired worker and is counted as such, which the hand-in's retirement "
            "read records."
        ),
    ),
    ("_flush_worker", "worker is not None and swept", 0): (
        EXISTENCE,
        (
            "whether there is a worker to sweep every registered span into, and the caller's own "
            "sweep succeeded (SPEC-091 FR-003). With no worker there is nothing to hand to, and a "
            "failed own sweep has already decided `abandoned`."
        ),
    ),
    ("_sweep_every_registered_span", "_sweep_registered(hand_in)", 0): (
        EXISTENCE,
        (
            "the binding of the registry sweep's result, whose hand-in enqueues into the worker "
            "the caller passed (SPEC-091 FR-003). It asks nothing of the worker; it is filed by "
            "the question its caller asked, `_flush_worker`'s existence read."
        ),
    ),
    ("continue_trace", "_adopt_unswept(*adopted)", 0): (
        EXISTENCE,
        (
            "the adoption's verdict, bound as a refusal reason (SPEC-091 FR-001). Not a worker "
            "question: `_adopt_unswept` returns a refusal text containing the word `worker`, so "
            "`_accessor_names` derives it as a function handing the worker back, which is the "
            "safe over-match that function chooses."
        ),
    ),
    ("_flush_worker", "worker is None and swept and _registered_spans_hold_events()", 0): (
        EXISTENCE,
        (
            "whether no worker exists while some registered span holds events, so the flush "
            "builds one for its registry sweep, as the caller's own sweep does (SPEC-091 diff "
            "review, frame 2). Existence: with the open-time build failed there is no worker at "
            "all, and a retired one is still the process worker, to which a late flush hands."
        ),
    ),
    ("_flush_worker", "_get_worker()", 0): (
        LIVENESS,
        (
            "who performs the registry sweep's hand-ins when the open-time build failed, filed as "
            "`_sweep_open_spans`' own build is: `_get_worker` answers existence by construction, "
            "and it is resolved before the sweep takes anything, so a build that raises loses "
            "nothing."
        ),
    ),
    ("_sweep_open_spans", "offered == worker_mod.LATE_UNTAKEN", 0): (
        LIVENESS,
        (
            "the offer's late code compared with the worker module's constant (SPEC-117 FR-002): "
            "whether the late put landed past the final drain's bound, so that nothing will take "
            "it, which is the liveness of the drain's read decided under the queue's mutex. "
            "Matched only because the module is imported as `worker_mod`; filed rather than "
            "excluded, as the sweep-hold rows are."
        ),
    ),
    ("_sweep_registered", "offered == worker_mod.LATE_UNTAKEN", 0): (
        LIVENESS,
        (
            "the offer's late code compared with the worker module's constant (SPEC-117 FR-002): "
            "whether the late put landed past the final drain's bound, so that nothing will take "
            "it, which is the liveness of the drain's read decided under the queue's mutex. "
            "Matched only because the module is imported as `worker_mod`; filed rather than "
            "excluded, as the sweep-hold rows are."
        ),
    ),
    ("_sweep_open_spans", "worker._offer(buffered, count_retired=True)", 0): (
        LIVENESS,
        (
            "the binding of the offer's verdict, which the worker resolved above performs: a put, "
            "a full queue or a mutex not free in time (SPEC-091 diff review, frame 2). It asks "
            "nothing of the worker beyond what that resolution decided."
        ),
    ),
    ("_live_sinks", "(_state.worker_exists(), _state._late_worker)", 0): (
        EXISTENCE,
        (
            "which workers' sinks a forked child records unconditionally as live delivery sinks "
            "(SPEC-079). Existence, not liveness: a retired worker's sink is still a transport "
            "the child inherited and must not release, so it is recorded like any other."
        ),
    ),
    ("_live_sinks", "worker is not None", 0): (
        EXISTENCE,
        ("the guard on the pair above: the same existence question, asked once per worker."),
    ),
    ("_delivering_sinks", "_state.live_worker()", 0): (
        LIVENESS,
        (
            "which worker still delivers, so its sink is one the library still holds and the "
            "ownership record pins strongly (SPEC-081 FR-001). Liveness, not existence: a "
            "retired worker's sink was closed by the shutdown that retired it, and holding it "
            "strongly for the retired worker's sake would keep a sink the library is done with "
            "pinned in the record, which is the growth this re-pin exists to end."
        ),
    ),
    ("_delivering_sinks", "worker is not None", 0): (
        LIVENESS,
        ("the guard on the binding above: the same liveness question, the local's answer."),
    ),
    ("_delivering_sinks", "_state._late_worker", 0): (
        LIVENESS,
        (
            "the worker a `shutdown()` with no worker built in its body, which delivers until "
            "that shutdown stops it (SPEC-044 FR-001); while it does, its sink is held, so the "
            "record pins it. A forked child forgets it in `_clear_after_fork`."
        ),
    ),
    ("_delivering_sinks", "late_worker is not None", 0): (
        LIVENESS,
        ("the guard on the read above: whether such a worker is delivering now."),
    ),
    ("_live_roots", "_state.worker_exists()", 0): (
        EXISTENCE,
        (
            "which worker a forked child's one walk repairs from, before any handler runs "
            "(SPEC-079 FR-002; SPEC-042 FR-001 for the marking it carries). Existence rather "
            "than liveness, deliberately: a retired worker's locks are still inherited and its "
            "sink is still a transport this process inherited and must not release. The "
            "existence question was `_inheritance_roots`' until SPEC-079 folded the marking "
            "into the walk; it keeps that site's reasoning, and it once read "
            "`decorator._worker` directly, one module away from a roster that walked only "
            "`decorator.py`, which is the gap SPEC-040 FR-004 widened the scope to close."
        ),
    ),
    ("_worker_health", "_state.retirements > 0", 0): (
        LIVENESS,
        (
            "reporting rather than deciding: this synthesizes `retired` for a process that shut "
            "down without ever building a worker (SPEC-031 FR-006). It is a liveness question "
            "even though the operand is the owner's counter, because that counter is the "
            "own retirement read off the one latch. A draft filed it under a fifth category, "
            "not-a-worker-question, which was an unbounded escape hatch: a site nobody wanted "
            "to think about could be filed there and pass both tests. "
            "Was `_orphan_retired and (not health.retired)`, guarding an early `replace()`; "
            "SPEC-036 FR-003 made the field set unconditional (two loss counters are merged on "
            "this branch whether or not `retired` needs correcting), so the same question is now "
            "asked as a value rather than as a branch. The category is unchanged, which is the "
            "point of filing a binding by the question it feeds rather than by its shape. "
            "SPEC-054 FR-001 made it one term instead of an `or` over two records, and the "
            "binding is load-bearing: `_boolean_positions` does not file a keyword argument, so "
            "writing it inline in the single `Health(...)` FR-005 requires would drop this row "
            "and take the module's count from 46 to 45 with nothing red."
        ),
    ),
    ("Runtime.held", "self._worker", 0): (
        MOMENT,
        "the snapshot the question below reads, for `in_flight`'s reason.",
    ),
    ("Runtime.held", "worker is not None and worker.may_be_inside(sink)", 0): (
        MOMENT,
        (
            "the moment, for the close. It reads thread **liveness** through the worker's own "
            "answer, so an abandoned drain counts as **still inside** and the sink is left open "
            "(SPEC-027 FR-004). Both halves of the pair were measured on the expired-shutdown "
            "state: SPEC-033 FR-002 closing under a live writer, SPEC-035 FR-001 the fresh event "
            "never arriving. It is not liveness in this file's sense - a *retired* worker whose "
            "thread has ended answers False here and must, because then nothing is inside it."
        ),
    ),
    ("Runtime.held", "self._closes.in_flight(sink)", 0): (
        MOMENT,
        (
            "a registered release counts as inside, so a second caller finding a close already "
            "running leaves the sink alone rather than closing it twice; written as its own test "
            "since SPEC-116 added the mark term after it."
        ),
    ),
    ("Runtime.held", "marks and bool(self.marked_by(sink))", 0): (
        MOMENT,
        (
            "SPEC-116 FR-002: an orphan delivery or a sink flush on a caller's thread is inside the "
            "sink, so the swap's takes pass it over. `marks=False` is what every `_close_owed` "
            "pass asks, reading the marks itself through `marked_by`, since whose mark it is "
            "decides what that take does (FR-003, FR-004)."
        ),
    ),
    ("_swap_sink", "[(stale, close) for stale, close in pairs if _state.marked_by(stale)]", 0): (
        MOMENT,
        (
            "SPEC-116 FR-002 at the swap's stale loop: every stale sink is taken first, then the "
            "marks are read and a marked sink put back, with any taken sink beneath it, before "
            "the keep and the order are built and any release starts."
        ),
    ),
    ("_swap_sink", "_state.marked_by(previous)", 0): (
        MOMENT,
        (
            "SPEC-116 FR-002 at the fenced branch: the displaced sink is taken, then the marks "
            "are read, and a marked one is put back instead of released."
        ),
    ),
    ("Runtime._move", "self.live_worker()", 0): (
        LIVENESS,
        (
            "the stored state's rule 3 (SPEC-077 FR-002, stored by SPEC-078 FR-003): a worker that "
            "still delivers is RUNNING, including one built after a shutdown() returned. Liveness "
            "rather than existence because a retired worker is still the process worker and must "
            "settle CLOSED. Moved here from `Runtime.state`, which now reads the stored value."
        ),
    ),
    ("Runtime._move", "self.retirements", 0): (
        LIVENESS,
        (
            "the snapshot of the retirement count rule 4 reads, filed as a binding because "
            "rebinding is how a guard changes category with its text unchanged. Reading the count "
            "to settle the state is the liveness question asked for a different purpose."
        ),
    ),
    ("Runtime._move", "retirements > 0", 0): (
        LIVENESS,
        (
            "rule 4: retired with no live worker settles CLOSED, which is when health().retired "
            "is true and nothing is drained. Tested after rule 3 deliberately - the other order "
            "settles a live worker built after a shutdown() as CLOSED, the mutant SPEC-077 "
            "FR-004's sequential driver kills."
        ),
    ),
    ("record_factory_install", "_state.retirements", 0): (
        LIVENESS,
        (
            "the retirement count a factory wrapper's configure() installed it at (SPEC-117 "
            "FR-003), read before the stop tokens so a stop entering between the reads is seen "
            "running. Not a worker question: the count is the liveness of the process's stops, "
            "the question `Runtime._move` reads it for, asked to decide whether a later build "
            "may clear a stop signal."
        ),
    ),
    (
        "reinstall_built_signals",
        "installed is None or _state.retirements != installed or (not _no_stop_running())",
        0,
    ): (
        LIVENESS,
        (
            "the factory build's clear decision (SPEC-117 FR-003): no install recorded, a stop "
            "running, or a stop begun since the install each keep the built sink's set event. "
            "The count compared is the liveness of the process's stops, as in `Runtime._move`; "
            "no worker is consulted."
        ),
    ),
    (
        "_swap_sink",
        "worker is None and _state._column() is State.DRAINING and _state._take_ahead()",
        0,
    ): (
        LIVENESS,
        (
            "the one cell of the transition table whose answer is new (SPEC-078 FR-004): a swap "
            "during a drain with **no live worker** declines at entry while the drain still has a "
            "take ahead of it, because until then the drain owns every owed close - at `fda134a` "
            "it released the drained sink onto a daemon. Liveness, from the binding above: a live "
            "worker in the drain (a late one, or one built in its tail) still swaps, since "
            "declining there loses the configure; after the drain's last take the swap runs its "
            "no-worker branch, or a sink re-armed in the tail is left owed and open."
        ),
    ),
    (
        "_shutdown_worker",
        (
            "late_worker is None and (not waited) and (op.publishing_worker is None) and (not "
            "reached_untaken)"
        ),
        0,
    ): (
        EXISTENCE,
        (
            "the no-worker drain's last take was its first pass when no late worker was built, "
            "nothing was waited on and its take did not decline for a worker built since the "
            "entry, so no later pass follows: the operation is marked drained in this section, "
            "which bounds the declining swap (SPEC-078 FR-004). The third term is the fix after "
            "SPEC-079 for a late build's signal: a declined take leaves the call a retake, a join "
            "and a final pass, and marking it drained here would let the hands refresh the "
            "signal through that join. The fourth is SPEC-116 FR-005's: an orphan log reached a "
            "sink after the first take that the call did not take, so the final pass still takes "
            "it, and the call is not drained before it."
        ),
    ),
    ("_close_owed", "_state.worker_exists()", 0): (
        EXISTENCE,
        (
            "is there a worker whose answers the take must consult at all. Not liveness: a "
            "**retired** worker's thread may still be inside a sink after an expired shutdown, "
            "which is exactly what must stop the closer taking it (SPEC-027 FR-004)."
        ),
    ),
    ("_close_owed", "_state.held(sink, marks=False)", 0): (
        MOMENT,
        (
            "the take: every owed sink nothing may be inside, decided in the same critical "
            "section that registers each one's close (SPEC-054 FR-003), and nothing at all when "
            "the take declines for a worker built since the stop's entry. What is left behind is "
            "either inside a live drain thread or already being closed by somebody else, and the "
            "two are answered differently below - a registration is waited on, a drain thread "
            "costs no grace. Asked without the marks since SPEC-116, which the next rows read "
            "apart, because whose mark it is decides what the take does."
        ),
    ),
    ("_close_owed", "_state.marked_by(sink)", 0): (
        MOMENT,
        (
            "SPEC-116 FR-003: who is inside the sink on a caller's thread. The call's own thread "
            "is passed over and never waited for, since its mark cannot clear while the call "
            "runs (#20); another thread's is passed over and its marks waited for by a first "
            "pass, passed over by a shutdown()'s final pass, and taken by the exit's (FR-004)."
        ),
    ),
    ("_close_owed", "_state.marked_by(sink)", 1): (
        MOMENT,
        (
            "SPEC-116 FR-002: the second read of the marks, after the take withdrew the sinks. An "
            "orphan log marks before its owed check, so a mark written before this read is seen "
            "and the sink put back; one written after belongs to a log whose owed check misses "
            "and arms the sink again. Moved before the take, the late write comes back. Only the "
            "exit's final pass keeps a sink another thread is inside (FR-004)."
        ),
    ),
    ("_close_owed", "_take_declines(operation, worker)", 0): (
        MOMENT,
        (
            "whether the current signal is the unset event of a worker built since this stop's "
            "entry, so the take must wait for that worker's stop to set it (the fix after "
            "SPEC-079 for a late build's signal). Moment: the question is whether that worker's "
            "stop has happened yet, which is what a set or unset event says, not whether the "
            "worker exists or performs. Its own terms are filed under `_take_declines`."
        ),
    ),
    ("_close_owed", "worker", 0): (
        EXISTENCE,
        (
            "the record of the worker the take declined for - the right-hand side of "
            "`operation.publishing_worker = worker`. A write rather than a question, filed for "
            "the reason `_get_worker`'s publication is: rebinding it changes this text and forces "
            "a re-decision."
        ),
    ),
    (
        "_close_owed",
        (
            "operation.publishing_worker is None and (not seen) and (not bystander_wait or not "
            "(waiting or operation.late_possible))"
        ),
        0,
    ): (
        EXISTENCE,
        (
            "whether this take is the call's last, so the operation is marked drained "
            "(SPEC-078 FR-004): never while a worker the call's take declined for is still to "
            "be stopped, since the retake after its event is set and the final pass after its "
            "join both follow. Measured without the first term: the retake marked the call "
            "drained, a swap and an orphan log during the worker's join refreshed the signal, "
            "and the final pass closed the new sink on the unset event, 4 s against none. "
            "Nor while the take passed a sink over for another thread's mark (SPEC-116 FR-003): "
            "the final pass retakes it after the wait, so a swap with no worker declines meanwhile."
        ),
    ),
    (
        "_close_owed",
        "operation.detach or (worker is not None and worker.holds_unfenced(sink))",
        0,
    ): (
        MOMENT,
        (
            "asked about a sink the take already let through, so the thread has ended - what it "
            "decides is **how** the close runs, not whether: the rule the take records for the "
            "entry (SPEC-078 FR-002). A sink swapped out without a confirmed fence is `GRACED`, "
            "released detached and granted only what is left of the closer grace, because it "
            "already had the swap's whole budget and is far more likely stuck than slow "
            "(SPEC-050 FR-004); every other is `JOINED`. A `detach` stop takes every sink "
            "`GRACED` before the worker is asked anything (SPEC-097 FR-002)."
        ),
    ),
    ("_close_owed", "_state._closes.bystanders(mine) if bystander_wait else []", 0): (
        MOMENT,
        (
            "the closes somebody else had in flight when this call took, captured in the same "
            "critical section (SPEC-050 FR-002: a close in flight is waited for, not returned "
            "through). Filed because `bystanders` reads the registry's `_in_flight`, which the "
            "`in_flight` token matches - the over-match the roster chooses on purpose. A second "
            "pass asks no bystanders and so waits for nothing a second time."
        ),
    ),
    ("_close_owed", "worker if _state.live_worker() is None else None", 0): (
        LIVENESS,
        (
            "the key a marking take records beside `withheld` (SPEC-108 FR-001): the worker this "
            "section read, only when it has already retired, else `None`. The take itself still "
            "decides by `held`; liveness here only records whether the worker the change "
            "retargets can write again. A retired worker was claimed in the same section that "
            "retired it, so it cannot write the taken sink; an unretired one, as in a forked child "
            "continuing a stop, may, so its change keeps an arm, withheld since SPEC-119."
        ),
    ),
    ("_CloseRegistry._enter", "self._in_flight.get(id(sink))", 0): (
        MOMENT,
        (
            "is a close of this sink already in flight - if so this release joins it as a "
            "participant rather than starting a second entry, so the entry outlives an inline "
            "forwarded release while a detached close of the same sink is still running "
            "(SPEC-078). A question about the close, not the worker; filed by the `in_flight` "
            "token's over-match."
        ),
    ),
    ("_CloseRegistry.finish", "done and self._in_flight.get(id(sink)) is close", 0): (
        MOMENT,
        (
            "the last participant removes the entry, and only if it is still the one it was "
            "handed - a fork's clear followed by the forking thread's late discharge must remove "
            "nothing (SPEC-054 FR-003). Filed by the `in_flight` token's over-match."
        ),
    ),
    ("_CloseRegistry.in_flight", "id(sink) in self._in_flight", 0): (
        MOMENT,
        (
            "the close half of the moment: is a close of this sink running right now. Both "
            "`Runtime.in_flight` and `Runtime.held` end in it, so a second caller finding a close "
            "already running leaves the sink alone (SPEC-044 FR-003, SPEC-054 FR-003)."
        ),
    ),
    (
        "_CloseRegistry.wait_graced",
        (
            "[close for close in self._in_flight.values() if close.rule is _Rule.GRACED and "
            "any((thread.is_alive() for thread in close.threads))]"
        ),
        0,
    ): (
        MOMENT,
        (
            "every detached close still running, for the shutdown's last graced join - what "
            "`join_closers` snapshotted from `_closers` before SPEC-078. Thread liveness, so a "
            "close that already ended costs no grace."
        ),
    ),
    (
        "_close_owed",
        "_inline_close_choice(taken, worker) if taken and (not operation.detach) else None",
        0,
    ): (
        EXISTENCE,
        (
            "hands the worker over so the choice can ask whether one holds any of these sinks. "
            "Existence rather than liveness on purpose: a retired worker's sink is still the one "
            "whose close must stay on the calling thread (SPEC-030, and the SPEC-028 objection). "
            "A `detach` stop, the one a sink change runs for the stops deferred during it, "
            "chooses none (SPEC-097 FR-002): every close it takes runs on a closer thread, so no "
            "`close()` takes `configure()` past its budget."
        ),
    ),
    ("_inline_close_choice", "None if worker is None else worker.sink", 0): (
        EXISTENCE,
        (
            "the worker's sink is the first preference for the inline close, ahead of the "
            "configured one, because the two differ after a declined swap - the config names B "
            "while the worker still delivers to A (SPEC-035 FR-003) - and putting A's close on a "
            "fan-out thread exposes it to the SPEC-028 objection."
        ),
    ),
    ("_swap_sink", "worker is None and (not _state._closes.owed)", 0): (
        LIVENESS,
        (
            "the no-worker branch's early return: a `configure(A)` then `configure(B)` with "
            "nothing ever written must arm nothing, which is FR-002's arming rule. Liveness "
            "because the binding above it is `live_worker()` - a retired worker keeps its sink "
            "and has no drain to fence, so this branch is where it belongs."
        ),
    ),
    ("_swap_sink", "None if worker is None else worker.sink", 0): (
        LIVENESS,
        (
            "the sink the swap must not release out from under a worker that is still draining "
            "into it. It is the same binding as the branch above, read for a different purpose."
        ),
    ),
    ("_library_locks", "_state._worker", 0): (
        EXISTENCE,
        (
            "the worker whose two locks join SPEC-097's ownership oracle: the process worker, "
            "retired or not, since a retired worker's lock and queue mutex are still taken by "
            "its exit drain, its health and a flush after shutdown on the thread that asks."
        ),
    ),
    ("_library_locks", "worker is not None", 0): (
        EXISTENCE,
        (
            "is there a worker at all whose locks a lifecycle call could be inside. With none, "
            "the oracle is the five module and runtime locks."
        ),
    ),
    (
        "_announce_unsettled",
        (
            "swap.withheld and swap.withheld_saw is not None and (installing is not None) and "
            "(not _state._closes.owes(installing))"
        ),
        0,
    ): (
        MOMENT,
        (
            "matched by the `held` sentinel inside `withheld`, and kept because over-matching "
            "demands a classification: it asks no worker anything. It reads the record's question "
            "of the moment at the announce - is the sink an unsettled change installs still owed - "
            "with the mark and the key a stop's marking take recorded beside it, to choose which "
            "not-decided line that change gets (SPEC-111 FR-002). `withheld_saw` is read only for "
            "being set, since a process has one worker."
        ),
    ),
    ("<module>", "('owed', '_written', '_after', 'withheld')", 0): (
        MOMENT,
        (
            "matched by the `held` sentinel inside `withheld`, and kept because over-matching "
            "demands a classification: it asks no worker anything. It is "
            "`_CloseRegistry._FORK_SKIP`, naming the withheld record (SPEC-119) among the records "
            "that hold sinks and are kept out of the fork repair walk."
        ),
    ),
    ("_CloseRegistry._unrecord", "self.withheld.get(id(sink))", 0): (
        MOMENT,
        (
            "matched by the `held` sentinel inside `withheld`, and kept because over-matching "
            "demands a classification: it asks no worker anything. It reads the sink's own "
            "withheld entry, which the one home of SPEC-119 FR-002's member rule drops when a move "
            "makes the record owe the sink a close of its own."
        ),
    ),
    ("_CloseRegistry.arm", "self.withheld", 0): (
        MOMENT,
        (
            "matched by the `held` sentinel inside `withheld`, and kept because over-matching "
            "demands a classification: it asks no worker anything. The common path's one "
            "truthiness test before an ordinary arm ends any withheld arm it touches (SPEC-119 "
            "FR-002)."
        ),
    ),
    ("_CloseRegistry.arm_withheld", "self.withheld.get(key)", 0): (
        MOMENT,
        (
            "matched by the `held` sentinel inside `withheld`, and kept because over-matching "
            "demands a classification: it asks no worker anything. It reads whether a withheld arm "
            "of the sink already stands, which decides whether the change records or extends one "
            "(SPEC-119 FR-001)."
        ),
    ),
    ("_CloseRegistry.cede", "self.withheld", 0): (
        MOMENT,
        (
            "matched by the `held` sentinel inside `withheld`, and kept because over-matching "
            "demands a classification: it asks no worker anything. The truthiness test before a "
            "cede folds a withheld sink's members into its new holder (SPEC-119 FR-001)."
        ),
    ),
    ("_CloseRegistry.cede", "self.withheld.get(id(sink))", 0): (
        MOMENT,
        (
            "matched by the `held` sentinel inside `withheld`, and kept because over-matching "
            "demands a classification: it asks no worker anything. It reads the ceded sink's own "
            "withheld entry, whose members the cede hands to the caller for the same holder "
            "(SPEC-119 FR-001)."
        ),
    ),
    (
        "_CloseRegistry.owed_ordinarily",
        "self.owed.get(id(sink)) is sink and (not (self.withheld and id(sink) in self.withheld))",
        0,
    ): (
        MOMENT,
        (
            "matched by the `held` sentinel inside `withheld`, and kept because over-matching "
            "demands a classification: it asks no worker anything. The record's question of the "
            "moment for a writer, read with no lock: does the record owe this sink a close of its "
            "own, or only a withheld one that the write must turn ordinary first (SPEC-119 "
            "FR-002)."
        ),
    ),
    ("_CloseRegistry.put_back", "self.withheld", 0): (
        MOMENT,
        (
            "matched by the `held` sentinel inside `withheld`, and kept because over-matching "
            "demands a classification: it asks no worker anything. The truthiness test before a "
            "put-back strips its sink from every other withheld entry's members (SPEC-119 FR-002)."
        ),
    ),
    ("_CloseRegistry.settle", "held(member)", 0): (
        MOMENT,
        (
            "the moment question a settle asks of each recorded member through "
            "`Runtime.held(marks=False)`, passed in as `held`: a member whose close is in flight "
            "or that a live drain thread may be inside is not taken, and stays recorded for a "
            "later take (SPEC-119 FR-003)."
        ),
    ),
    ("_CloseRegistry.settle", "self.withheld.get(key) is entry", 0): (
        MOMENT,
        (
            "matched by the `held` sentinel inside `withheld`, and kept because over-matching "
            "demands a classification: it asks no worker anything. It checks the entry the settle "
            "read is still the one standing before dropping it, since a re-entrant arm from a "
            "signal handler may have dropped it meanwhile (SPEC-119 FR-003)."
        ),
    ),
    ("_CloseRegistry.settle", "self.withheld[key]", 0): (
        MOMENT,
        (
            "matched by the `held` sentinel inside `withheld`, and kept because over-matching "
            "demands a classification: it asks no worker anything. It reads the entry of the sink "
            "being settled, which the caller found standing in the same section (SPEC-119 FR-003)."
        ),
    ),
    ("_CloseRegistry.unclosed", "self.withheld", 0): (
        MOMENT,
        (
            "matched by the `held` sentinel inside `withheld`, and kept because over-matching "
            "demands a classification: it asks no worker anything. The truthiness test before a "
            "discharge with no performed close looks for a withheld arm the discharged entry "
            "marked (SPEC-119 FR-001)."
        ),
    ),
    ("_CloseRegistry.unclosed", "self.withheld.get(id(sink))", 0): (
        MOMENT,
        (
            "matched by the `held` sentinel inside `withheld`, and kept because over-matching "
            "demands a classification: it asks no worker anything. It reads the sink's withheld "
            "entry, dropped when the entry discharged with no close is one of its marking entries "
            "(SPEC-119 FR-001)."
        ),
    ),
    ("_close_owed", "_state._closes.withheld", 0): (
        MOMENT,
        (
            "matched by the `held` sentinel inside `withheld`, and kept because over-matching "
            "demands a classification: it asks no worker anything. The truthiness test that keeps "
            "the settle block off the common path of every take (SPEC-119 FR-003)."
        ),
    ),
    ("_close_owed", "_state._closes.withheld.get(id(sink))", 0): (
        MOMENT,
        (
            "matched by the `held` sentinel inside `withheld`, and kept because over-matching "
            "demands a classification: it asks no worker anything. It reads whether a sink this "
            "take took stands under a withheld arm, which the take settles rather than closes "
            "(SPEC-119 FR-003)."
        ),
    ),
    ("_close_owed", "_state.marked_by(sink)", 2): (
        MOMENT,
        (
            "SPEC-119 FR-003: the marks read for each member a settle took in a withheld sink's "
            "place, after its withdrawal and by the same rule as the take's second read above, so "
            "a member a call on some thread is inside goes back to the record as a root and is "
            "never handed off under that call."
        ),
    ),
    ("_flush_live_sink", "withheld_now.get(id(sink)) is sink or released(sink)", 0): (
        MOMENT,
        (
            "SPEC-116 FR-001's flush twin, asked after the flush has marked the sink: whether the "
            "library is closing or has closed it, in which case its close is in hand and the flush "
            "skips it. Not the owed record, which a sink a swap kept and ceded has left while it is "
            "still live (the system-frame review's f6). Since SPEC-119 FR-003 it first asks the "
            "withheld record (matched by the `held` sentinel inside `withheld`): a sink under a "
            "withheld arm, whose close ran or is in flight, holds nothing to flush, and the record "
            "says so even where a stamp left `released` false."
        ),
    ),
    (
        "_flush_live_sink",
        "{id(held): held for held, _, _ in _state._closes.withheld.values()}",
        0,
    ): (
        MOMENT,
        (
            "matched by the `held` sentinel inside `withheld`, and kept because over-matching "
            "demands a classification: it asks no worker anything. The snapshot of the sinks under "
            "a withheld arm, read under the lock with the owed record, for the skip below "
            "(SPEC-119 FR-003)."
        ),
    ),
    (
        "_note_orphan_emit",
        "id(sink) not in closes.owed or (closes.withheld and id(sink) in closes.withheld)",
        0,
    ): (
        MOMENT,
        (
            "matched by the `held` sentinel inside `withheld`, and kept because over-matching "
            "demands a classification: it asks no worker anything. The orphan path's owed check, "
            "read with no lock: a sink owed only under a withheld arm is armed ordinarily before "
            "the write, as an unowed one is (SPEC-119 FR-002)."
        ),
    ),
    (
        "_note_orphan_emit",
        "id(sink) not in closes.owed or (closes.withheld and id(sink) in closes.withheld)",
        1,
    ): (
        MOMENT,
        (
            "matched by the `held` sentinel inside `withheld`, and kept because over-matching "
            "demands a classification: it asks no worker anything. The same question re-checked "
            "under `_state._lock` before the arm (SPEC-119 FR-002)."
        ),
    ),
    (
        "_swap_sink",
        "[(member, close) for member, close in pending if _state.marked_by(member)]",
        0,
    ): (
        MOMENT,
        (
            "SPEC-119 FR-003: the fenced branch's read of the marks for each member a settle of "
            "the displaced sink took, after its withdrawal, so a member a call on some thread is "
            "inside is put back as a root and never handed off under that call."
        ),
    ),
    ("_swap_sink", "[(stale, close) for stale, close in members if _state.marked_by(stale)]", 0): (
        MOMENT,
        (
            "SPEC-119 FR-003: the stale loop's read of the marks for each member a settle of a "
            "stale withheld sink took, after its withdrawal, as the loop reads them for the stale "
            "sinks it took."
        ),
    ),
    ("_swap_sink", "_state._closes.withheld", 0): (
        MOMENT,
        (
            "matched by the `held` sentinel inside `withheld`, and kept because over-matching "
            "demands a classification: it asks no worker anything. The truthiness test before "
            "the stale take's pre-section read collects the members recorded with each withheld "
            "sink it may take, so their graphs are read beside the owed ones (SPEC-119 FR-005)."
        ),
    ),
    ("_swap_sink", "_state._closes.withheld", 1): (
        MOMENT,
        (
            "matched by the `held` sentinel inside `withheld`, and kept because over-matching "
            "demands a classification: it asks no worker anything. The truthiness test that keeps "
            "the stale loop's settle off the common path (SPEC-119 FR-003)."
        ),
    ),
    ("_swap_sink", "_state._closes.withheld.get(id(previous))", 0): (
        MOMENT,
        (
            "matched by the `held` sentinel inside `withheld`, and kept because over-matching "
            "demands a classification: it asks no worker anything. It reads the displaced sink's "
            "withheld entry before the arm decision, so the members the installed graph keeps are "
            "ceded into it rather than settled (SPEC-119 FR-003)."
        ),
    ),
    ("_swap_sink", "_state._closes.withheld.get(id(previous), (None,))[0] is previous", 0): (
        MOMENT,
        (
            "matched by the `held` sentinel inside `withheld`, and kept because over-matching "
            "demands a classification: it asks no worker anything. It asks whether the displaced "
            "sink the fenced branch just took stands under a withheld arm, which it settles rather "
            "than releases (SPEC-119 FR-003)."
        ),
    ),
    ("_swap_sink", "_state._closes.withheld.get(id(stale))", 0): (
        MOMENT,
        (
            "matched by the `held` sentinel inside `withheld`, and kept because over-matching "
            "demands a classification: it asks no worker anything. It asks whether a stale sink "
            "the loop took stands under a withheld arm, which it settles rather than releases "
            "(SPEC-119 FR-003)."
        ),
    ),
    ("_swap_sink", "arms and op.withheld", 0): (
        MOMENT,
        (
            "matched by the `held` sentinel inside `withheld`, and kept because over-matching "
            "demands a classification: it asks no worker anything. It chooses, for a change that "
            "arms, between a withheld arm, when a stop's take withheld it, and an ordinary one "
            "(SPEC-119 FR-001)."
        ),
    ),
    (
        "_swap_sink",
        "bool(joins) or not (op.withheld and (outcome.verdict == 'declined' or op.withheld_saw is worker))",
        0,
    ): (
        MOMENT,
        (
            "the same `withheld` question after a retarget, read with the verdict the worker "
            "returned as a value and the key the marking take recorded: a withheld change arms "
            "nothing when its retarget declined or when that take saw the worker it retargets "
            "already retired, which cannot write the sink again, and arms when its section cedes "
            "(SPEC-108 FR-001). A change a take withheld that arms records a withheld arm "
            "(SPEC-119 FR-001), since the take closed the sink and a worker built after it, or "
            "unretired, may still write it."
        ),
    ),
    ("_swap_sink", "displaced and _state._closes.withheld", 0): (
        MOMENT,
        (
            "matched by the `held` sentinel inside `withheld`, and kept because over-matching "
            "demands a classification: it asks no worker anything. It gates the fold of a withheld "
            "displaced sink's kept members into the section's cedes, before the arm decision "
            "(SPEC-119 FR-003)."
        ),
    ),
    (
        "_swap_sink",
        "kept.get(id(member)) is member and member is not new_sink and (not _state.held(member)) and all((member is not sink for sink in joins))",
        0,
    ): (
        MOMENT,
        (
            "the fold's moment question, as `joins` asks it of a kept owed sink: a recorded member "
            "of the displaced withheld sink that the installed graph keeps, and that nothing may "
            "still be inside, is ceded into the installed graph with the rest of `joins` (SPEC-119 "
            "FR-003)."
        ),
    ),
    ("_swap_sink", "not op.withheld", 0): (
        MOMENT,
        (
            "matched by the `held` sentinel inside `withheld`, and kept because over-matching "
            "demands a classification: it asks no worker anything. The no-worker branch's ordinary "
            "arm, for a change no stop's take withheld (SPEC-097 FR-001)."
        ),
    ),
    ("_swap_sink", "op.withheld and joining", 0): (
        MOMENT,
        (
            "matched by the `held` sentinel inside `withheld`, and kept because over-matching "
            "demands a classification: it asks no worker anything. It is the record's question of "
            "the moment - has a stop's `_close_owed` take taken the sink this change installs "
            "since the config named it (SPEC-097 FR-001) - and the no-worker branch then records a "
            "withheld arm when its section cedes a kept sink (SPEC-119 FR-001), and arms nothing "
            "otherwise."
        ),
    ),
    ("_swap_sink", "worker is None", 0): (
        LIVENESS,
        (
            "in the stale loop's settle: on the no-worker branch the kept members a settle sent "
            "back as roots join `joining`, since the stale loop and the arm are one section there; "
            "on the worker branch section two's `joins` picks them up from the record (SPEC-119 "
            "FR-003)."
        ),
    ),
    ("rearm_if_released", "_state._closes.owed_ordinarily(sink)", 0): (
        MOMENT,
        (
            "the moment question a writer asks before it writes, with no lock: is the sink owed a "
            "close of its own, so it neither arms nor takes `_state._lock`, or owed only under a "
            "withheld arm or not at all, so it arms ordinarily (SPEC-119 FR-002). The drain thread "
            "asks it on every batch through `Worker._emit`."
        ),
    ),
    ("rearm_if_released", "_state._closes.owed_ordinarily(sink)", 1): (
        MOMENT,
        ("the same question re-checked under `_state._lock` before the arm (SPEC-119 FR-002)."),
    ),
    ("_swap_sink", "worker is None", 1): (
        LIVENESS,
        "arming the new sink is the no-worker branch's job; on the other branch an adoption does it.",
    ),
    ("_swap_sink", "stale is new_sink or stale is old or _state.held(stale)", 0): (
        MOMENT,
        (
            "the swap must not release a sink something may still be inside. Under one record a "
            "sink swapped out **without a confirmed fence** is still owed and still among the "
            "sinks the drain thread may be inside, so without the `held` term a later "
            "`configure()` finds it neither the old nor the new one and closes it under a live "
            "writer — SPEC-033 FR-002's measured defect at a new site, which two records hid "
            "because the stranded sink lived on the worker and this loop only saw the orphan "
            "one. Reproduced at `A.closes == 2`."
        ),
    ),
    (
        "_swap_sink",
        (
            "outcome.verdict == 'fenced' and previous is not None and "
            "(previous is not new_sink) and (not _state.held(previous)) and "
            "_state._closes.owes(previous)"
        ),
        0,
    ): (
        MOMENT,
        (
            "the fence says nothing of the **worker's** can still be inside the old sink; this "
            "asks whether anything else can. `retarget` drops the sink from the worker's held "
            "set when it confirms the fence, and this branch then re-takes the lock — in that "
            "gap the sink is owed and unheld, so a concurrent shutdown() takes it and starts "
            "closing it, and the registry hands this branch that *same* entry, so a "
            "detached release starts a second closer into a close already running. Measured at "
            "two overlapping closes with a preemption point, and 13 of 120 seeds unforced. "
            "The `owes` term is the same gap after that shutdown's take has *finished*: the "
            "close already ran inline, nothing is in flight for `held` to see, and a take that "
            "popped the absent sink with a default released it a second time (20 of 20 forced "
            "at `624d817f`, for shutdown() and the exit drain). A question about the record, not "
            "the worker; filed in this row because it is a term of the same boolean. Skipping a "
            "release of a sink the record no longer owes cannot orphan it: the worker's sink "
            "leaves the record only by a take whose taker closes it, since a cede (SPEC-087) is "
            "only of a kept sink in the section that arms its holder."
        ),
    ),
    (
        "_swap_sink",
        "[sink for sink in list(_state._closes.owed.values()) if sink is old or _state.held(sink)]",
        0,
    ): (
        MOMENT,
        (
            "the stale take's test of what something may be inside (SPEC-087 FR-003): the "
            "worker's current sink, or an owed sink `held` says a drain thread or a close may "
            "still be inside. A stale sink lying in the graph of one of these is passed over and "
            "stays owed. A sink kept by one swap and armed again as a root by a straddling orphan "
            "log is otherwise closed under the drain thread that is inside it through its holder: "
            "measured, 5 of 9 queued events arrived. `held` for the close, not `in_flight`, as "
            "the stale loop asks."
        ),
    ),
    (
        "_swap_sink",
        (
            "[sink for sink in list(_state._closes.owed.values()) if kept.get(id(sink)) is sink and "
            "sink is not new_sink and (fenced_out if sink is previous else not _state.held(sink))]"
        ),
        0,
    ): (
        MOMENT,
        (
            "the join after the retarget (SPEC-087 FR-001): an owed sink the installed graph "
            "holds leaves the record with no close and joins that graph, but only where the swap "
            "would have released it — the displaced sink once its fence is confirmed (the fenced "
            "test, `held` and `owes` included), or a stale sink nothing may still be inside. One "
            "displaced without a confirmed fence, or still `held`, stays in the record as before, "
            "where the worker's own record still names it."
        ),
    ),
    ("_swap_sink", "worker.retarget(new_sink, op.deadline)", 0): (
        LIVENESS,
        (
            "who **performs** the drain-reassign-fence. The verdict comes back as a **value** "
            "rather than a predicate (SPEC-035 FR-003): the decline is taken between two lock "
            "acquisitions and nothing outside the worker can observe it. A roster keyed on "
            "worker-naming tokens sees this because the call names the worker."
        ),
    ),
    ("_released_at", "id(sink) in in_flight", 0): (
        MOMENT,
        (
            "FR-001's released check (SPEC-112): a close in flight, or an entry this process "
            "closed or is closing, refuses a `sink=` hand-back. A question about the record, not "
            "the worker; filed because it reads the registry's in-flight half, which the "
            "`in_flight` token matches, and `_accessor_names` derives `_released_at` from it."
        ),
    ),
    ("refuse_released", "_released_at(graph, in_flight, pid)", 0): (
        MOMENT,
        (
            "FR-001's released check (SPEC-112): a close in flight, or an entry this process "
            "closed or is closing, refuses a `sink=` hand-back. A question about the record, not "
            "the worker; filed because it reads the registry's in-flight half, which the "
            "`in_flight` token matches, and `_accessor_names` derives `_released_at` from it."
        ),
    ),
    ("refuse_released", "_state._closes.in_flight_ids()", 0): (
        MOMENT,
        (
            "FR-001's released check (SPEC-112): a close in flight, or an entry this process "
            "closed or is closing, refuses a `sink=` hand-back. A question about the record, not "
            "the worker; filed because it reads the registry's in-flight half, which the "
            "`in_flight` token matches, and `_accessor_names` derives `_released_at` from it."
        ),
    ),
    ("released", "_released_at([sink], in_flight, pid) is not None", 0): (
        MOMENT,
        (
            "FR-001's released check (SPEC-112): a close in flight, or an entry this process "
            "closed or is closing, refuses a `sink=` hand-back. A question about the record, not "
            "the worker; filed because it reads the registry's in-flight half, which the "
            "`in_flight` token matches, and `_accessor_names` derives `_released_at` from it."
        ),
    ),
    ("released", "_state._closes.in_flight_ids()", 0): (
        MOMENT,
        (
            "FR-001's released check (SPEC-112): a close in flight, or an entry this process "
            "closed or is closing, refuses a `sink=` hand-back. A question about the record, not "
            "the worker; filed because it reads the registry's in-flight half, which the "
            "`in_flight` token matches, and `_accessor_names` derives `_released_at` from it."
        ),
    ),
    ("stamp", "_released_at(graph, in_flight, pid)", 0): (
        MOMENT,
        (
            "FR-001's released check (SPEC-112): a close in flight, or an entry this process "
            "closed or is closing, refuses a `sink=` hand-back. A question about the record, not "
            "the worker; filed because it reads the registry's in-flight half, which the "
            "`in_flight` token matches, and `_accessor_names` derives `_released_at` from it."
        ),
    ),
    ("stamp", "_state._closes.in_flight_ids() if handed else set()", 0): (
        MOMENT,
        (
            "FR-001's released check (SPEC-112): a close in flight, or an entry this process "
            "closed or is closing, refuses a `sink=` hand-back. A question about the record, not "
            "the worker; filed because it reads the registry's in-flight half, which the "
            "`in_flight` token matches, and `_accessor_names` derives `_released_at` from it."
        ),
    ),
    ("stamp", "released_at == 0", 0): (
        MOMENT,
        (
            "FR-001's released check (SPEC-112): a close in flight, or an entry this process "
            "closed or is closing, refuses a `sink=` hand-back. A question about the record, not "
            "the worker; filed because it reads the registry's in-flight half, which the "
            "`in_flight` token matches, and `_accessor_names` derives `_released_at` from it."
        ),
    ),
    ("stamp", "released_at is None", 0): (
        MOMENT,
        (
            "FR-001's released check (SPEC-112): a close in flight, or an entry this process "
            "closed or is closing, refuses a `sink=` hand-back. A question about the record, not "
            "the worker; filed because it reads the registry's in-flight half, which the "
            "`in_flight` token matches, and `_accessor_names` derives `_released_at` from it."
        ),
    ),
    ("stamp", "released_at is not None", 0): (
        MOMENT,
        (
            "FR-001's released check (SPEC-112): a close in flight, or an entry this process "
            "closed or is closing, refuses a `sink=` hand-back. A question about the record, not "
            "the worker; filed because it reads the registry's in-flight half, which the "
            "`in_flight` token matches, and `_accessor_names` derives `_released_at` from it."
        ),
    ),
    (
        "_handed_selection",
        "_state._closes.in_flight_ids()",
        0,
    ): (
        MOMENT,
        (
            "FR-002's exit closes of handed sinks nothing wrote to (SPEC-112): U, what is not "
            "the exit's to close, read from the record, the owed record, the in-flight half now "
            "and when the exit drain began, and the graphs of the holders outside the "
            "candidates. A question about the record and the graph, not about the worker; filed "
            "because it reads the in-flight half, which the sentinels match."
        ),
    ),
    (
        "_handed_selection",
        "[sink for key, sink, _given, closed, closing in snapshot if sink is not None and (closed or closing > 0 or key in in_flight)]",
        0,
    ): (
        MOMENT,
        (
            "FR-002's exit closes of handed sinks nothing wrote to (SPEC-112): U, what is not "
            "the exit's to close, read from the record, the owed record, the in-flight half now "
            "and when the exit drain began, and the graphs of the holders outside the "
            "candidates. A question about the record and the graph, not about the worker; filed "
            "because it reads the in-flight half, which the sentinels match."
        ),
    ),
    (
        "_handed_selection",
        "{id(sink): sink for sink in released}",
        0,
    ): (
        MOMENT,
        (
            "FR-002's exit closes of handed sinks nothing wrote to (SPEC-112): U, what is not "
            "the exit's to close, read from the record, the owed record, the in-flight half now "
            "and when the exit drain began, and the graphs of the holders outside the "
            "candidates. A question about the record and the graph, not about the worker; filed "
            "because it reads the in-flight half, which the sentinels match."
        ),
    ),
    ("_release_after", "_state._closes.owes(member) or _state._closes.in_flight(member)", 0): (
        MOMENT,
        (
            "whether a member attached to a caller's wrapper is closed after it now, or left to "
            "a close that is someone else's (SPEC-101 FR-001): a member the record owes is closed "
            "by its own take, and one whose close is in flight, an ordered member behind this "
            "same holder included, is being closed already, so closing it here would be a "
            "second close beside the first. Both are read in one critical section under "
            "_state._lock, as the take reads them. A question about the record, not the worker; "
            "filed here because it reads the same in-flight half `held` does."
        ),
    ),
    ("_shutdown_worker", "waited or stopping_worker is not None", 0): (
        EXISTENCE,
        (
            "whether a later pass has anything to do - a close somebody else held, or a worker "
            "built during this call, popped as the late worker or declined for by the first "
            "take. Run unconditionally it defeats FR-002's two-caller criterion: the first "
            "caller, just out of its own inline close, re-takes the re-armed sink before the "
            "bystander returns from its wait."
        ),
    ),
    ("_shutdown_worker", "late_worker if late_worker is not None else op.publishing_worker", 0): (
        EXISTENCE,
        (
            "which worker built since the entry this call must stop: the late worker it popped, "
            "or else the one its first take declined for (the fix after SPEC-079 for a late "
            "build's signal). Existence: either is a worker this call found, and whether it is "
            "still live is asked separately, in the section that retires it. It absorbs the "
            "`late_worker is not None` test that had its own row: a conditional expression is "
            "filed whole, so that test is in this text and any change to it re-keys this row. "
            "Bound to a local named for a worker, and the attribute is `publishing_worker` "
            "rather than `publisher`, for the reason `late_worker` was not called `late`: "
            "`_accessor_names` runs its fixpoint over function returns, so a local or attribute "
            "is a subject only when its **name** says so, and a neutral name would have hidden "
            "every test of it below from the walker with the file green."
        ),
    ),
    ("_shutdown_worker", "stopping_worker is not None", 0): (
        EXISTENCE,
        (
            "the loop's test of the binding above: is there a worker for this round to retire, "
            "claim, set and join, or only a final pass to run. Filed apart from the loop's own "
            "condition because the binding is reassigned at the end of each round."
        ),
    ),
    ("_shutdown_worker", "_state.live_worker() is stopping_worker", 0): (
        LIVENESS,
        (
            "whether the worker this call is about to stop still counts as live, and so whether "
            "the retirement count moves for it. Liveness, because the move exists to stop a "
            "worker reading as live after its stop; a worker another stop already retired - two "
            "no-worker stops meeting one late worker, one popping it and one declining for it - "
            "is not live, and moving the count again would count one worker twice. Measured: an "
            "unconditional move left two such stops at four retirements against three."
        ),
    ),
    ("_shutdown_worker", "stopping_worker.claim_stop(op.deadline)", 0): (
        MOMENT,
        (
            "whether this caller is the one stopping the worker built since its entry, decided in "
            "the section that retires it and sets its event, before the set, for the reason the "
            "entry's claim is: a backoff the set wakes must find the deadline of the caller whose "
            "join follows. Two stops can now reach one such worker, and the loser waits on its "
            "own budget. Moment, as the entry's claim is: a worker that lost its gate is still "
            "live, and the question is only whether a stop is already under way on it."
        ),
    ),
    ("_shutdown_worker", "op.publishing_worker is not None", 0): (
        EXISTENCE,
        (
            "whether this round's worker is one the take declined for, and so whether the owed "
            "sinks still wait for a take: the retake runs at once after the section sets the "
            "worker's event, so they close while the worker drains rather than after its join. "
            "Dropping it closed them only after the join - measured, a late worker's emit that "
            "waited 0.5 s for the owed sink's close never saw it."
        ),
    ),
    ("_shutdown_worker", "op.publishing_worker", 0): (
        EXISTENCE,
        (
            "the binding for the next round: a final pass that declined again names a worker "
            "still to stop. Unreachable as the code stands, since the section has set the "
            "event that is the current signal and nothing replaces a set signal while a take "
            "is ahead; filed because rebinding it is how the loop would change."
        ),
    ),
    ("_shutdown_worker", "stopping_worker is not None", 1): (
        EXISTENCE,
        (
            "whether the loop runs another round: only when the final pass declined, which is "
            "the unreachable case the binding above names. A second test of the same text, so "
            "it carries index 1; index 0 is the round's own test at the head of the loop body."
        ),
    ),
    (
        "_take_declines",
        (
            "op in _state._stops_running and (not stop.is_set()) and (worker is not None) and "
            "(worker._stop is stop)"
        ),
        0,
    ): (
        MOMENT,
        (
            "the decline itself: a running stop of this process, facing an unset current signal "
            "that is the worker's own event. Moment, for the reason the call site's row gives. "
            "The token-set term keeps a stop continuing in a forked child from declining for the "
            "child's own worker; the identity term keeps a signal some other writer published "
            "from making the loop set an event that is not the signal and decline again forever."
        ),
    ),
    ("_live_roots", "(config._live_config().sink, worker, _state._late_worker)", 0): (
        EXISTENCE,
        (
            "the runtime's live delivery targets, the roots of a forked child's repair "
            "frontier (SPEC-079 FR-002). Existence, not liveness: a retired worker's sink is "
            "exactly the one a child must not close, and the late worker is a root because a "
            "child inherits it as state to repair even though `_clear_after_fork` then forgets "
            "it. The owed record and the ownership record are not roots; they seed the marking "
            "frontier, never hooked, which is why `_FORK_SKIP` narrows the repair and not them."
        ),
    ),
}


_SOURCE = pathlib.Path(__file__).read_text(encoding="utf-8")

_BOOL_ATTRS = ("retired", "draining")


def _is_boolean_expr(node: ast.AST | None) -> bool:
    """Whether this expression is unambiguously an answer rather than an object.

    `return worker` hands back the object; `return worker.retired` hands back an answer. The
    distinction is what lets assignments and returns be searched without filing every mention.

    Args:
      node: The expression, or None.

    Returns:
      Whether it reads as a boolean.

    Raises:
      None.
    """
    if isinstance(node, ast.Compare | ast.BoolOp):
        return True
    if isinstance(node, ast.UnaryOp) and isinstance(node.op, ast.Not):
        return True
    if isinstance(node, ast.Attribute) and node.attr in _BOOL_ATTRS:
        return True
    if isinstance(node, ast.IfExp):
        return _is_boolean_expr(node.body) or _is_boolean_expr(node.orelse)
    return _is_liveness_call(node)


def _is_liveness_call(node: ast.AST) -> bool:
    """Whether a node is a call to the liveness question, in either spelling.

    The question is a *value* rather than a comparison, so nothing else in the walker would
    recognise it: `worker = _state.live_worker()` has no sentinel-bearing boolean in it, and
    SPEC-033's whole defect was a site answering with the wrong one of these.

    Both spellings are matched deliberately. SPEC-040 made it a method, so every shipped site is
    now `_state.live_worker()` — an `ast.Attribute` callee — and a rule keyed only on the old
    free-function `ast.Name` went dead in that commit while staying green, because the walker's
    own fixture still exercised the dead form. The `ast.Name` arm is kept so that reintroducing a
    module-level `_live_worker()` cannot slip past, and the `ast.Attribute` arm is what covers
    the code as it now ships.

    Args:
      node: The node to test.

    Returns:
      Whether it is a liveness call.

    Raises:
      None.
    """
    if not isinstance(node, ast.Call):
        return False
    if isinstance(node.func, ast.Name):
        return node.func.id == "_live_worker"
    return isinstance(node.func, ast.Attribute) and node.func.attr == "live_worker"


def _boolean_positions(node: ast.AST) -> list[ast.AST]:
    """Returns the expressions this node evaluates for truth.

    A bare attribute or name **is** a question when it sits here — `if _worker.retired:` asks
    exactly what `if not _worker.retired:` asks, and a draft that matched on node *shape* rather
    than position recognised only the second, letting a real guard into `decorator.py` with the
    whole suite green.

    Assignments and returns are searched too, but only for expressions that read as answers
    (:func:`_is_boolean_expr`). Hoisting a condition into a named local — `alive = _worker is not
    None` then `if alive:` — is an ordinary refactor, and a position model that only looked at
    `if` tests lost the site entirely.

    **Every** assignment value is filed, whatever its shape, and those are not questions at all
    — they are **bindings**, filed because rebinding is how a guard changes category while its
    text stays identical. One inserted `worker = _worker` above `_swap_sink`'s existing `if
    worker is not None:` turned that guard from liveness into existence with the roster, the
    suite, ruff and mypy all green, while the row below went on declaring liveness; measured,
    `configure()` then stopped fencing the previous sink's close (2.01 s → 0.00 s, `B.closed`
    1 → 0).

    The rule is **positional, not a list of value shapes**, and that is the whole lesson. A
    first version filed `Name` and `Attribute` values only; the same attack then went straight
    back through `worker, _unused = _worker, None`, through `worker = [_worker][0]`, and
    through a second accessor `worker = _process_worker()` — each reproducing the identical
    measurement. Enumerating shapes loses ground every round, because the set is open. Filing
    the value and letting `_sites`' sentinel filter decide over-matches instead, which is the
    safe direction: `snapshot = worker.health()` becomes a row nobody minds, while
    `_worker = Worker(_ensure_sink())` stays out on its own, the sentinel being lower-case.

    A binding is classified by the question it feeds. `Return` is deliberately excluded —
    `return worker` hands the object to a caller who must ask their own question, and the call
    that fetches it is filed at that caller.

    Neither a `BoolOp` nor a `not` is decomposed into its operand. It is filed whole wherever it appears, so
    one guard is one row; an earlier version returned the operands here, which filed a hoisted
    conjunction as two rows while the same conjunction in an `if` was one.

    Args:
      node: Any AST node.

    Returns:
      Its sub-expressions evaluated for truth, which may be empty.

    Raises:
      None.
    """
    if isinstance(node, ast.If | ast.While | ast.IfExp | ast.Assert):
        return [node.test]
    if isinstance(node, ast.comprehension):
        return list(node.ifs)
    if isinstance(node, ast.Lambda) and _is_boolean_expr(node.body):
        return [node.body]
    if isinstance(node, ast.Return | ast.Assign | ast.AnnAssign) and _is_boolean_expr(node.value):
        return [node.value]
    if isinstance(node, ast.Assign | ast.AnnAssign) and node.value is not None:
        return [node.value]
    return []


def _own_nodes(scope: ast.AST) -> list[ast.AST]:
    """Yields the nodes belonging to one scope, without descending into nested ones.

    A guard inside `@trace`'s wrapper belongs to that wrapper, not also to `decorate` and
    `trace`. A draft that used a bare `ast.walk` filed one such guard three times and would have
    demanded three identical roster rows. `Lambda` is not descended into either — its body is
    filed at the `Lambda` node itself, so descending would file it twice.

    Args:
      scope: The module or function node whose own nodes are wanted.

    Returns:
      Every node in the scope, excluding nested function and lambda bodies.

    Raises:
      None.
    """
    own: list[ast.AST] = []
    stack = [scope]
    while stack:
        node = stack.pop()
        own.append(node)
        for child in ast.iter_child_nodes(node):
            if isinstance(child, ast.FunctionDef | ast.AsyncFunctionDef | ast.Lambda):
                own.append(child)
                continue
            stack.append(child)
    return own


def _named_scopes(
    node: ast.AST,
    path: tuple[str, ...],
    seen: dict[tuple[tuple[str, ...], str], int] | None = None,
) -> list[tuple[str, ast.AST]]:
    """Every function scope under `node`, named by its **path** rather than its bare name.

    Two same-named nested functions — `decorate._inner` under two different decorators — are two
    sites, and a bare-name key put both under one roster row, which is the "two sites, one row"
    defect the occurrence index exists to prevent, one level up.

    Args:
      node: The node to search.
      path: The enclosing scope names.
      seen: How many times each `(enclosing path, name)` has been used, threaded through the
        whole walk so two same-named functions collide even when they are not siblings of one
        node — a `try:`/`except ImportError:` fallback pair being the ordinary shape a per-call
        counter missed. The enclosing path is part of the key, so two classes may each have a
        method of the same name without either being suffixed.

    Returns:
      (dotted path, scope node) for every function beneath `node`.

    Raises:
      None.
    """
    scopes: list[tuple[str, ast.AST]] = []
    seen = {} if seen is None else seen
    for child in ast.iter_child_nodes(node):
        if isinstance(child, ast.FunctionDef | ast.AsyncFunctionDef | ast.ClassDef):
            key = (path, child.name)
            seen[key] = seen.get(key, -1) + 1
            # A same-named sibling — two `def f()` in the arms of an `if`, or two classes with
            # the same method — is a second scope, and a bare name would collapse both onto one
            # roster row: the defect the occurrence index exists to prevent, one level up.
            suffix = "" if seen[key] == 0 else f"#{seen[key]}"
            here = (*path, f"{child.name}{suffix}")
            if not isinstance(child, ast.ClassDef):
                scopes.append((".".join(here), child))
            scopes.extend(_named_scopes(child, here, seen))
        else:
            scopes.extend(_named_scopes(child, path, seen))
    return scopes


def _accessor_names(tree: ast.AST, base: tuple[str, ...]) -> tuple[str, ...]:
    """The sentinel tokens for one tree: `base`, plus every function that hands the worker back.

    A roster keyed on names has exactly one way to be defeated that rewriting cannot reach — a
    **new** site under a name of the author's choosing — and the cheapest such name is a fresh
    accessor: `def _snapshot(): return _worker`, then `worker = _snapshot()` above an existing
    guard. Measured on `7a10348`, that converted `_swap_sink`'s out-of-lock guard from liveness
    to existence with the roster at 13 passed and the suite at 1196 passed. The binding *was*
    filed — every assignment value is — but `_snapshot()` named nothing the filter recognised.

    So the filter's vocabulary is derived from the module rather than written beside it: a
    function whose return value names the worker **is** a worker name, and one that returns the
    result of such a function is one too, which is why this runs to a fixpoint rather than one
    pass. The direction is the same over-match the substring model already chooses — a function
    returning `span.retired_at` would be added and cost a row nobody minds — because demanding a
    classification is the safe failure and skipping one is not.

    `Return` is the only shape read. An accessor that hands the worker back through a mutable
    argument or a module global is not covered, and is limitation 3 in :func:`_sites`.

    Args:
      tree: The parsed module.
      base: The tokens that name the worker outright.

    Returns:
      Every token that makes an expression a question about the worker, in this tree.

    Raises:
      None.
    """
    tokens = set(base)
    scopes = [
        (path.rsplit(".", 1)[-1].split("#", 1)[0], node) for path, node in _named_scopes(tree, ())
    ]
    while True:
        added = False
        for name, scope in scopes:
            if name in tokens:
                continue
            returns = [
                node.value
                for node in _own_nodes(scope)
                if isinstance(node, ast.Return) and node.value is not None
            ]
            if any(token in ast.unparse(value) for value in returns for token in tokens):
                tokens.add(name)
                added = True
        if not added:
            return tuple(sorted(tokens))


def _sites(tree: ast.AST) -> list[tuple[str, str, int]]:
    """Every worker question in a parsed module, keyed by scope, text and source ordinal.

    The ordinal is assigned in **source order**, which `ast.walk` does not give: it is
    breadth-first, so a draft that numbered in walk order handed `_swap_sink`'s two identical
    `worker is not None` guards indices that swapped the moment either one changed nesting depth
    — and, on the commit that introduced it, filed each site under the other's reason. Ordering
    by `lineno` means an index only moves when the guards themselves move, which is a
    reclassification a human should be asked about.

    Module level is walked as well as functions, since a guard does not stop being one for
    sitting outside a `def`.

    Three limitations are real, measured, and disclosed rather than papered over. A draft of this
    paragraph claimed `bool(_worker)` and `getattr(_worker, "retired", False)` were "both caught"
    and that `match` was the only gap; that is true in a **test** position and false in the
    hoisted one this walker had just added, so the note was over-optimistic in the direction that
    costs a contributor a green suite.

    1. **The subject is recognised by name**, matched as a substring of the rendered text
       against tokens :func:`_accessor_names` derives from the module. So `if owner is None:`
       is invisible where `if _worker is None:` is not — though `if owner.retired:` **is**
       caught, because `retired` is itself a token. What *rewriting* an existing site cannot do
       is hide, since the stale-row check fires on the text that disappeared regardless of what
       replaced it; so the exposure is **net-new sites under a name of the author's choosing**,
       and it is not confined to existence guards. Two drafts of this note claimed less: one
       that the failure mode was purely a missed site, one that only pure-existence guards were
       exposed. Both measured false, which is why the claim is stated at its widest.

       ~~An aliased `_live_worker` call, and an accessor added under a neutral name, are equally
       unfilterable.~~ — struck (SPEC-021) rather than deleted, because it read as a permanent
       property of a name-keyed filter and is not one. A function that hands the worker back is
       now itself a token, to a fixpoint, so `worker = _snapshot()` is filed; what remains is a
       fresh **local** whose value never passes through a `return` the derivation can read —
       a worker fetched into a mutable argument or a module global. The substring model also
       over-matches — `if networker:` and `if ticket.retired:` are filed — and that direction is
       the safe one, since it demands a classification rather than skipping one.
    2. **A hoist is followed only through an assignment.** Every assignment value is filed
       whatever its shape, so `held = _worker`, `held, _ = _worker, 1`, `held = [_worker][0]`
       and `held = _process_worker()` are all caught. An augmented assignment
       (`alive |= _worker is not None`), a `global`/`nonlocal` rebinding, a `setattr`, and a
       walrus outside a filed position are not. In a test position all of them are caught,
       because there the position alone settles it.
    3. **The *use* of a filed expression is not followed.** `owns = _worker is not None and
       _worker.sink is owed` is filed, and `if not owns:` below it carries no sentinel, so
       inverting a guard by negating its hoisted local passes with the roster green. Filing the
       binding is what makes the category reviewable; it does not make every later reference so.
    4. **A lambda body is searched only when it is itself boolean**, so
       `lambda: [x for x in y if _worker.retired]` is missed even though the same comprehension
       at statement level is caught.

    Each is a scope decision rather than an oversight: the alternative is following every value
    an arbitrary expression could carry, which is a walker nobody can reason about. `match` is
    likewise uncovered and unused here. The backstop for all four is that the four historical
    defects were mis-answered *existing* guards, which the stale-row check catches without
    exception.

    Args:
      tree: The parsed module.

    Returns:
      Every (scope, unparsed expression, source ordinal) triple.

    Raises:
      None.
    """
    sentinels = _accessor_names(tree, _BASE_SENTINELS)
    scopes: list[tuple[str, ast.AST]] = [("<module>", tree)]
    scopes.extend(_named_scopes(tree, ()))

    found: list[tuple[str, str, int]] = []
    for name, scope in scopes:
        filed: set[int] = set()
        hits: list[tuple[int, int, str]] = []
        for inner in _own_nodes(scope):
            candidates = [inner] if _is_liveness_call(inner) else _boolean_positions(inner)
            for expr in candidates:
                if id(expr) in filed:
                    continue
                for descendant in ast.walk(expr):
                    filed.add(id(descendant))
                rendered = ast.unparse(expr)
                if any(token in rendered for token in sentinels):
                    hits.append(
                        (getattr(expr, "lineno", 0), getattr(expr, "col_offset", 0), rendered)
                    )
        seen: dict[str, int] = {}
        for _, _, rendered in sorted(hits):
            seen[rendered] = seen.get(rendered, -1) + 1
            found.append((name, rendered, seen[rendered]))
    return found


_WALKED = (_lifecycle, decorator)
"""The modules the roster is complete about (SPEC-040 FR-004 AC-1).

`_lifecycle` first, because that is where the state and the four questions now live. `decorator`
stays in scope rather than being dropped: it still reaches the worker through
`_lifecycle._get_worker()` in `_flush` and `_sweep_open_spans`, and a roster pointed only at the
new home would go green while covering strictly less than it did — the vacuous case FR-004 names.
"""

_SITE_FLOOR = {"log_foundry._lifecycle": 90, "log_foundry.decorator": 16}
"""The floor each walked module must still meet, by name.

**Lowered at SPEC-098, 106 -> 90, to the count `_per_module_sites()` measured on its branch.**
SPEC-098 deleted the stop-signal hand machinery, and with it 21 filed sites, each a row removed
above: `Runtime.in_flight` (two, deleted with its one reader), `_CloseRegistry.defer_hand` and
`unmark`, `_arm_and_hand` (two), `_flush_live_sink`'s debt and token reads (two),
`_hand_after_close`, `_may_replace` (three), `_owed_candidates`, `_pay_marks_after_stop` (five),
`_settle_signal`, `_swap_sink`'s `_will_hand` and `_will_hand` itself. That is 106 + 5 sites added
since the last raise (111 measured at `c67931cd`), less 21. The new stop-signal helpers ask no worker question; their locals were
named `entry` rather than `held`, which the sentinel vocabulary matches. A lowered floor is the
deletion's, recorded here, not a shrink the floor failed to catch.

**Raised at SPEC-091's diff review, frame 2, 104 -> 106 and 15 -> 16, to the counts
`_per_module_sites()` measured.** `_flush_worker` gains the build its registry sweep needs when the
open-time build failed, a guard and its `_get_worker()` binding; `_sweep_open_spans` gains the
binding of `worker._offer(...)`'s verdict. All three are filed above.

**Raised at SPEC-091, 101 -> 104 and 4 -> 15, to the counts `_per_module_sites()` measured on its
branch.** `_lifecycle` gains three, all filed above: `_flush_worker`'s registry sweep and its guard,
and `_sweep_every_registered_span`'s binding. `decorator` gains eleven: the open-time build's
existence read in `_begin`; five `_sweep_held_here()` checks, one per hold site, and the
`span.held` read in `_sweep_registered`, all six matched only by the `held` sentinel;
`_sweep_open_spans`' announcement guard; the two reads of `_drain_deferred_closes`; and
`continue_trace`'s binding of `_adopt_unswept`, which `_accessor_names` derives because one of its
refusal texts contains the word `worker`.

**Raised from 100 to 101 at SPEC-089's execution-frame review, to the count measured on its
branch.** The wait for a dying drain moved into `_await_accounting`, sliced so that a forked thread
leaves it, and its slice test is one new site, filed above. The `_close_window` binding was re-keyed
in place to pass the window's start, adding none.

**Raised from 96 to 100 at SPEC-089, to the count measured on its branch.** SPEC-089 adds four
sites, all filed above: `_flush_worker`'s two window reads (`_open_window()`,
`_close_window(worker, marker, deadline)`) and `_close_window`'s two tests (the drain-thread guard
and the dying-drain test). `worker.flush(timeout)` was re-keyed in place to
`worker._flush_marked(timeout, counted=True)`, adding none. Its second diff review re-keyed that
row and the `_close_window` binding again, to `counted=counted` and to the conditional end read,
adding none: the count measured on the branch after it is still 100. `decorator` stays at 4.

**Raised from 92 to 96 at SPEC-088, to the count measured on its branch.** `_per_module_sites()`
read 94 for `_lifecycle` at `9d05e793`, the two sites added by the specs since the last raise
having left the floor at 92, and SPEC-088 adds two, both `EXISTENCE` rows above: the event
ledger's reading in `_worker_health` (`_ledger_reading().ledger`) and in `_check_ledger`
(`_ledger_reading().ledger.unaccounted`). The reading itself lives in `worker.py`, which the roster
does not walk, and `_lifecycle._ledger_reading` hands `_state.worker_exists()` to it without asking
a question of it. ~~SPEC-088 adds none~~ — struck: the first version of this note said so, read
from that last fact while the two callers' sites were already filed. `decorator` stays at 4.

**Raised to the derived counts by the fix after SPEC-079 for a late build's signal, 60 -> 92 and
2 -> 4.** Measured with this file's `_sites`, diffing the site list of `_lifecycle.py` at
`864d71e5` against the branch per scope: `_lifecycle` was already 82 at `864d71e5` and
`decorator` 4, the specs since SPEC-079 having added sites without raising the floor, so that
slack is absorbed here rather than left as room for a silent shrink. This change adds ten:

    +3  _close_owed       (the decline call, the record of its worker, the drained test;
                           the take re-keyed in place)
    +6  _shutdown_worker  (which worker to stop, the round's two tests, the liveness test of
                           the conditional retire, its claim, the retake's test, the next
                           round's binding; two rows re-keyed in place, one absorbed)
    +1  _take_declines    (the decline's own conjunction)

The absorbed row is `late_worker is not None`: its test now sits inside the binding
`late_worker if late_worker is not None else op.publishing_worker`, which is filed whole.
`decorator`'s four are `_sweep_open_spans`'s `worker is None`, `not needs_worker` and its
`_lifecycle._get_worker()`, and `_flush`'s `_lifecycle._get_worker()`.

**Raised at SPEC-079 to the derived count, 54 -> 60.** `_inheritance_roots`' two sites re-keyed to
`_live_roots` with their category; added: `_clear_after_fork`'s live-worker read and its arm guard,
`_adopt_factory_after_fork`'s existence read and its guard, and `_live_sinks`' worker pair and its
guard. Measured with this file's `_per_module_sites` on the branch.

**Raised to the derived count after SPEC-078's first diff review, 53 -> 54.** The decline now also
reads `_state._take_ahead()` (re-keyed in place), `_close_owed`'s rule choice is a plain `if` rather
than a comprehension (re-keyed, one site either way), and one site was added: `_shutdown_worker`'s
`late_worker is None and (not waited)`, which marks a no-worker drain's last take.

**Raised to the derived count again at SPEC-078 (FR-003, FR-004), 52 -> 53.** `Runtime.state`'s
three sites moved to `Runtime._move` with their categories, because the stored state is now
derived there and `state` reads it; the one added site is `_swap_sink`'s decline in `DRAINING`
with no live worker, which is the state read FR-006 asks to be filed with a category.

**Raised to the derived count at SPEC-078 (FR-001), 47 -> 52.** Measured with this file's
`_per_module_sites` on the branch, by diffing `_numbered()` against the base. Six rows re-keyed
in place with their categories unchanged, because their text named the moved record or the
operation's deadline (`_state._owed` -> `_state._closes.owed`, `deadline` -> `op.deadline`), and
the detach-set comprehension became the take's rule choice. Five sites were added:

    +4  _CloseRegistry (_enter, finish, in_flight, wait_graced)
    +1  _close_owed    (the bystander snapshot)

Every one is a question about a close in flight, filed because the `in_flight` token matches the
registry's `_in_flight` field, and `bystanders` reads that field, so `_accessor_names` derives it
as an accessor. That is the over-match this roster chooses: classifying them costs a row each,
skipping a real guard costs a defect.

**Raised to the derived count at SPEC-077, 44 -> 47.** The three added sites are
`Runtime.state`'s (`self.live_worker()`, the `retirements` binding and `retirements > 0`), the
observer's rules 3 and 4, measured with this file's `_per_module_sites` on the branch.

**Raised to the derived count at SPEC-071 (FR-001), 43 -> 44.** The one added site is
`_shutdown_worker`'s seventh, from SPEC-062 (`0aafcc18`), measured by diffing `_sites` per scope
between `2b68b981` and `2368ade3`: a guard added, so the floor rises to meet it rather than
leaving the later runtime specs in this arc a site of slack.

**Re-derived at SPEC-054, not lowered to whatever passed.** `_lifecycle` went 46 -> 43 and the
whole of the difference is accounted for below, measured by deriving the site list from both
trees with this file's own `_sites` and diffing it per scope:

    +2  _Lifecycle.in_flight        -2  _Lifecycle.worker_owns
    +2  _Lifecycle.held             -2  _Lifecycle.worker_owns_now
    +4  _close_owed                 -1  _close_orphan_sink
    +1  _inline_close_choice        -3  _flush_live_sink
    +1  _shutdown_worker            -1  _get_worker
                                    -1  _swap_sink (net, after two `held` guards)
                                    -2  _delivering_to_an_inherited_sink
                                    -1  _worker_health

The four questions became three (FR-004), which is a wash: two predicates replace two. The
**net** loss is five functions that stopped asking about the worker at all, each because the
thing they asked about is gone:

- `_flush_live_sink` no longer branches on which path armed a sink — it drains the one record.
- `_delivering_to_an_inherited_sink` and one of `_worker_health`'s reads answer from the
  **config** rather than from the worker, which is FR-005 and closes `architecture.md` §12's
  open item; the worker was never the authority for "installed".
- `_get_worker` no longer releases a sink its build did not adopt (FR-002).
- `_swap_sink` is one function over one record where it was two branches keeping two in step,
  and it gained **two** `held` guards — one on the loop that releases superseded sinks, one on
  the fenced branch that releases the sink the worker just displaced. Both were added during the
  build rather than designed in, each closing a close that ran under something still using the
  sink; the second was found by the spec's own diff review and reproduced at two overlapping
  `close()` calls (FR-003).

Each is a guard that is gone because the thing it guarded is gone, which is the only reason a
derived floor may fall.

A refactor that relocates guards can shrink a derived roster silently, which is the one failure
a roster cannot catch about itself. **Per module, and keyed by name, because a single total is
not enough**: with one number, dropping `decorator` from `_WALKED` left 37 sites against a floor
of 36 and passed — the exact scenario the test below is named for, measured. A name-keyed
mapping fails instead, because the dropped module's entry has nothing to satisfy it.

The counts are measured and may rise; either may fall only in a change that deliberately removes
guards and says so here, with the per-scope accounting above rather than a new number alone.
`decorator`'s floor was 2, `_sweep_open_spans`'s and `_flush`'s
`worker = _lifecycle._get_worker()` — small, and that is the point: they are the sites that make
walking both modules necessary; it is 4 now, its two others named at the top. It rose from 1 in
SPEC-050 FR-003, which bound `_flush`'s call to a name so the span's buffer survives a worker
that cannot be built; a floor left at 1 would have accepted losing either site.
"""


def _numbered() -> set[tuple[str, str, int]]:
    """The roster derived from the real modules named in :data:`_WALKED`.

    Args:
      None.

    Returns:
      Every site as (scope, expression, source ordinal within that scope).

    Raises:
      None.
    """
    found: set[tuple[str, str, int]] = set()
    for module in _WALKED:
        found |= set(_sites(ast.parse(textwrap.dedent(inspect.getsource(module)))))
    return found


def _per_module_sites() -> dict[str, int]:
    """Returns how many sites each walked module contributes, by module name.

    Args:
      None.

    Returns:
      One entry per module in :data:`_WALKED`.

    Raises:
      None.
    """
    return {
        module.__name__: len(_sites(ast.parse(textwrap.dedent(inspect.getsource(module)))))
        for module in _WALKED
    }


def test_the_roster_covers_at_least_as_many_sites_as_before_the_move() -> None:
    """FR-004 AC-2. A roster walking the wrong module is the vacuous case, and it passes.

    Asserted **per module against a name-keyed floor**, not against a total. A total is the
    version that fails to catch its own scenario: `_WALKED = (_lifecycle,)` yields 37 sites,
    clears a total floor of 36, and passes while every site in `decorator` has stopped being
    checked. Measured, which is why this test is written the way it is rather than the obvious
    way.
    """
    counted = _per_module_sites()
    assert set(counted) == set(_SITE_FLOOR), (
        f"the walked module set changed: expected {sorted(_SITE_FLOOR)}, got {sorted(counted)}"
    )
    for name, floor in _SITE_FLOOR.items():
        assert counted[name] >= floor, (
            f"{name} shrank to {counted[name]} sites, under its floor of {floor}"
        )


def test_no_scope_name_is_shared_across_the_walked_modules() -> None:
    """The three-part key has no module term, so a shared scope name would merge two sites.

    Keying by module instead would be the other fix and costs every row a rewrite; this asserts
    the property that makes the cheaper key sound, rather than assuming it.
    """
    scopes = {
        module.__name__: {
            scope for scope, _, _ in _sites(ast.parse(textwrap.dedent(inspect.getsource(module))))
        }
        for module in _WALKED
    }
    for left, right in itertools.combinations(sorted(scopes), 2):
        shared = scopes[left] & scopes[right]
        assert not shared, f"{left} and {right} share these scopes, which would collide: {shared}"


def test_every_worker_predicate_is_classified() -> None:
    """AC-1, AC-2. A new or changed site must be decided, not defaulted.

    This is the criterion that would have caught SPEC-035 FR-001: the shipped
    `_offer_orphan_signal` guard read `_live_worker()`, which no row here would have declared.
    """
    found = _numbered()
    declared = set(ROSTER)

    unclassified = found - declared
    renumbered = (
        "\n\nAt least one carries an index above 0, so this function already had rows for that "
        "text and inserting a site renumbered them. Re-read every row sharing it: the reasons "
        "are distinct per site and the check above cannot tell you they now name the wrong one."
        if any(n for _, _, n in unclassified)
        else ""
    )
    assert not unclassified, (
        "these worker-question sites are not in the roster — classify each one:\n  "
        + "\n  ".join(f"{fn}[{n}]: {expr}" for fn, expr, n in sorted(unclassified))
        + renumbered
    )
    stale = declared - found
    assert not stale, (
        "these roster rows match no site — the code moved and the roster did not:\n  "
        + "\n  ".join(f"{fn}[{n}]: {expr}" for fn, expr, n in sorted(stale))
    )


def test_every_row_states_a_category_and_a_reason() -> None:
    """AC-2. A category with no reason is a row that will be copied rather than thought about.

    The distinctness check is not pedantry. The valid set below is built from the same three
    constants the rows are written with, so a constant edited to another's text validates
    itself: setting `MOMENT` to `EXISTENCE`'s string left the whole file green with all the
    moment rows silently reading as existence.

    Three since SPEC-054 FR-004, where it was four. With one owed-close record, "who owns this
    sink's close" has one answer and is no longer a question a call site can get wrong, so
    `OWNERSHIP` and `OWNERSHIP_AND_MOMENT` are gone and what remains of the conjunction is the
    moment on its own — carrying **two predicates**, because an abandoned drain answers them
    oppositely and that has to be said at the category rather than rediscovered at a site.
    """
    categories = {EXISTENCE, LIVENESS, MOMENT}
    assert len(categories) == 3, "two categories carry the same text, so the rows using them agree"

    for site, (category, reason) in ROSTER.items():
        assert category in categories, f"{site} has an unknown category"
        assert len(reason) > 40, f"{site}'s reason is too short to be one"


def test_the_two_identical_build_guards_keep_their_own_reasons() -> None:
    """A reason swap between two rows sharing one expression is otherwise undetectable.

    Prose cannot be checked in general, but these two name the half of the double-checked build
    they describe, so the pairing is assertable — and this is the pair the occurrence index
    exists for, where getting it wrong is exactly round 3's defect re-introduced by hand.

    It was `_swap_sink`'s two `worker is not None` guards until SPEC-054 FR-003 made that one
    function with one branch. `_get_worker`'s double-checked build is the pair that remains, and
    it is the better subject: the two halves differ in whether the lock is held, which is what
    made the original pair worth distinguishing.
    """
    unlocked = ROSTER[("_get_worker", "worker is None", 0)][1]
    locked = ROSTER[("_get_worker", "worker is None", 1)][1]
    assert "unlocked" in unlocked and "locked half" not in unlocked
    assert "locked half" in locked


def test_the_roster_finds_the_bare_form_that_shipped_unseen() -> None:
    """AC-1. A bare `is not None` on its own is the phrasing SPEC-033's docstrings warn about,
    and a walk looking only for `_live_worker()` and `.sink is` comparisons would never see it.

    The site moved from `_worker is not None` to `worker is not None` when SPEC-040 FR-002 made
    `_shutdown_worker` bind the existence question rather than read the global twice. The
    property under test is unchanged — a bare comparison in boolean position, named only by a
    worker sentinel, is still found — and the local form is the *weaker* of the two for the
    walker, since it rests on the bare `worker` sentinel rather than on `_worker`.
    """
    assert ("_shutdown_worker", "worker is not None", 0) in _numbered()


def test_the_roster_finds_a_verdict_carried_by_a_return_value() -> None:
    """AC-1. SPEC-035 FR-003 answers with a value, not a predicate — the form a roster built
    only from worker-name comparisons would miss.

    The subject moved with SPEC-054 FR-003: the verdict used to be a bool bound to
    `worker_holds_sink`, caught because the **name** carried a sentinel, and it is now a
    `SwapOutcome` bound to `outcome`, caught because the **value** does. The value-side match is
    the stronger of the two, since it does not depend on what the author called the variable.

    The negative below is limitation 3 of `_sites`, pinned rather than left to be discovered: a
    use of a filed binding that carries **no sentinel of its own** is not followed. It is
    asserted on synthetic source rather than on the live module, because `_swap_sink`'s one
    reference to `outcome.verdict` sits inside a larger expression that *does* carry a sentinel
    (`_state.held`) and is therefore filed — which is the limitation's shape exactly, and would
    make an assertion over the real tree read as the opposite of what it means.
    """
    found = _numbered()
    assert ("_swap_sink", "worker.retarget(new_sink, op.deadline)", 0) in found
    assert not _sites(
        ast.parse(
            'def f():\n    outcome = g()\n    if outcome.verdict == "fenced":\n        pass\n'
        )
    ), (
        "limitation 3: a use carrying no sentinel of its own is not followed, stated rather than assumed"
    )


def _walk_source(source: str) -> set[str]:
    """Runs **the real walker** over a fixture, so these guards cannot drift from it.

    A draft duplicated `_sites`' loop here and the copy immediately diverged — it filtered
    `FunctionDef` only, so an async fixture was missed by the self-test and caught by the real
    walker. A self-test that can certify behaviour the walker does not have is the failure mode
    this file exists to prevent, one level up.

    Args:
      source: Python source to walk.

    Returns:
      The set of unparsed expressions the walker filed.

    Raises:
      None.
    """
    return {expr for _, expr, _ in _sites(ast.parse(textwrap.dedent(source)))}


def test_the_walker_matches_every_shape_it_claims_to() -> None:
    """Guards the guard: a walker that matched nothing would classify nothing, vacuously.

    Every entry here was a hole at some point. `return ...` was missed by a version that walked
    only `if`/`while` tests. **The bare-attribute and bare-name forms were missed by the version
    after it**, which matched on node shape — and this test's own fixture already contained
    `while worker.draining:` while its expected set omitted it, so the test certified the gap it
    was written to close. Anything in the fixture must appear below.
    """
    found = _walk_source(
        """
        def f():
            if _worker is None:
                pass
            while worker.draining:
                pass
            x = None if worker is None or worker.retired else worker
            emit(None if _worker.draining else worker)
            assert _worker.sink is owed
            y = _live_worker()
            if not worker_holds_sink:
                pass
            if _worker.retired:
                pass
            if _worker:
                pass
            held = _worker.sink
            pair, _ = _worker, None
            boxed = [_worker][0]
            fetched = _process_worker()
            snapshot = worker.health()
            return _worker is not None and _worker.sink is None
        """
    )
    assert found == {
        "_worker.sink",
        "(_worker, None)",
        "[_worker][0]",
        "_process_worker()",
        "worker.health()",
        "_worker is None",
        "worker.draining",
        "None if worker is None or worker.retired else worker",
        "_worker.draining",
        "_worker.sink is owed",
        "_live_worker()",
        "not worker_holds_sink",
        "_worker.retired",
        "_worker",
        "_worker is not None and _worker.sink is None",
    }, found


def test_a_conjunction_is_one_site_not_four() -> None:
    """Filing the operands as well would put one decision under rows nobody keeps in step."""
    found = _walk_source(
        """
        def f():
            if worker is not None and worker.sink is sink and worker.draining:
                pass
        """
    )
    assert found == {"worker is not None and worker.sink is sink and worker.draining"}, found


def test_the_walker_ignores_uses_that_are_not_questions() -> None:
    """A roster that filed every mention of the worker would be noise nobody maintains."""
    found = _walk_source(
        """
        def f():
            _worker = Worker(_ensure_sink())
            worker.stop(timeout)
            worker.flush(timeout)
            _worker.sink = new_sink
            return worker
        """
    )
    assert not found, f"these are actions on the worker, not questions about it: {found}"


def test_an_accessor_under_a_neutral_name_cannot_hide_a_binding() -> None:
    """The round-11 attack: a fresh accessor whose own name says nothing about the worker.

    `worker = _snapshot()` above `_swap_sink`'s out-of-lock guard converts it from liveness to
    existence. Measured on `7a10348`, before :func:`_accessor_names`: roster 13 passed, suite
    1196 passed, `configure()` 2.01 s → 0.00 s, `B.closed` 1 → 0. The binding was filed and the
    filter did not recognise it.
    """
    found = _walk_source(
        """
        def _snapshot():
            return _worker

        def _swap_sink(new_sink):
            worker = _snapshot()
            if worker is not None:
                pass
        """
    )
    assert "_snapshot()" in found, f"the accessor's call site was not filed: {found}"


def test_an_accessor_of_an_accessor_is_reached_in_either_order() -> None:
    """The wrapper is filed whether or not it is defined after what it calls.

    This is why :func:`_accessor_names` runs to a fixpoint. **Source order is the whole test**:
    a single pass already reaches `_fetch` when `_snapshot` is above it, since the token set is
    updated as the pass goes — a first version of this test used that order, and the
    no-fixpoint mutant passed it. Defining the wrapper *first* is the case that needs the
    second pass, and no rule says an attacker must add their accessor at the top of the file.
    """
    wrapper_first = """
        def _fetch():
            return _snapshot()

        def _snapshot():
            return _worker
    """
    snapshot_first = """
        def _snapshot():
            return _worker

        def _fetch():
            return _snapshot()
    """
    for order, source in (("wrapper first", wrapper_first), ("snapshot first", snapshot_first)):
        tokens = _accessor_names(ast.parse(textwrap.dedent(source)), _BASE_SENTINELS)
        assert "_fetch" in tokens, f"{order}: {tokens}"


def test_a_function_that_hands_back_no_worker_is_not_a_sentinel() -> None:
    """The derivation must not degenerate into "every function name is a token".

    That would file every call in the module and make the roster unmaintainable — which is the
    failure mode of over-matching, and the reason the added tokens are the ones a `return`
    justifies rather than all of them.
    """
    tokens = _accessor_names(
        ast.parse(
            textwrap.dedent(
                """
                def _ensure_sink():
                    return _config.sink

                def _open_span(name):
                    return Span(name=name)
                """
            )
        ),
        _BASE_SENTINELS,
    )
    assert tokens == tuple(sorted(_BASE_SENTINELS)), tokens


def test_no_reason_fuses_words_at_a_string_seam() -> None:
    """AC-2's deliverable is the reasons, and scripted rewrapping fused words three times.

    Detected at the **seam**, not in the result. A first version scored the rendered text —
    long words checked against the vocabulary of the code — and could not see `theprocess` (ten
    characters), which was simultaneously one of its own cited examples and live in the file; it
    also rejected any long English word the source happened not to use. Both failures come from
    guessing at the output. The seam itself is exact: in an implicitly concatenated literal,
    every part but the last must end with whitespace, or the next must begin with one. Exact
    against false *negatives*, which is the direction that matters; a part ending in a tab, a
    carriage return or a non-breaking space is reported as a fusion when it is not.
    """
    shapes: list[str] = []
    fused: list[str] = []
    unreadable: list[str] = []
    for subtree in _linted_nodes(_SOURCE):
        for node in ast.walk(subtree):
            if _is_unreadable_shape(node):
                shapes.append(ast.unparse(node)[:48])
                continue
            if not isinstance(node, ast.Constant) or not isinstance(node.value, str | bytes):
                continue
            try:
                siblings = _literal_parts(node, _SOURCE)
            except _UnsupportedLiteral as exc:
                unreadable.append(str(exc))
                continue
            for left, right in itertools.pairwise(siblings):
                if not left.endswith((" ", "\n")) and not right.startswith((" ", "\n")):
                    fused.append(f"...{left[-24:]}|{right[:24]}...")
    assert not shapes, (
        "write this as one plain literal or an implicit concatenation — this lint cannot read "
        "an interpolated or `+`-joined one:\n  " + "\n  ".join(shapes)
    )
    assert not unreadable, (
        "this lint could not read these literals, so it did not check them:\n  "
        + "\n  ".join(unreadable)
    )
    assert not fused, "these string seams fuse two words together:\n  " + "\n  ".join(fused)


def _linted_nodes(source: str) -> list[ast.AST]:
    """Every subtree whose prose this lint answers for, **derived** rather than named.

    The scope is ``ROSTER`` plus every module-level constant ``ROSTER`` references by name —
    the four categories today, and a fifth automatically if one is ever added. Scoping to
    ``ROSTER`` alone was a guess, and the guess was wrong: it excluded ``LIVENESS``, a
    three-part literal carrying the *category* half of what AC-2 calls "a category and a
    reason", and two live fusions inserted there passed the whole file. A lint whose value is
    completeness cannot rest on a hand-drawn boundary (SPEC-032's roster lesson, one level up).

    The module is deliberately **not** linted whole: it is full of legitimate f-strings, and
    refusing those shapes only makes sense where the string is prose a human reads.

    Args:
      source: This module's own source.

    Returns:
      The `ROSTER` node first, then each referenced constant's assignment.

    Raises:
      StopIteration: If the source declares no ``ROSTER``.
    """
    module = ast.parse(source)
    roster = next(
        node
        for node in ast.walk(module)
        if isinstance(node, ast.AnnAssign) and getattr(node.target, "id", None) == "ROSTER"
    )
    referenced = {node.id for node in ast.walk(roster) if isinstance(node, ast.Name)}
    linted: list[ast.AST] = [roster]
    for node in module.body:
        if node is roster:
            continue
        if isinstance(node, ast.AnnAssign):
            targets: list[ast.expr] = [node.target]
        elif isinstance(node, ast.Assign):
            targets = list(node.targets)
        else:
            continue
        if any(isinstance(t, ast.Name) and t.id in referenced for t in targets):
            linted.append(node)
    return linted


def _is_unreadable_shape(node: ast.AST) -> bool:
    """Whether this node builds a string in a way the seam reader cannot follow.

    Two shapes, refused rather than read, and both at the **AST** because neither is visible
    downstream. An f-string cannot be caught by looking for an ``f`` prefix in the source:
    CPython folds ``f"a" "b"`` into one ``Constant`` whose recorded position starts *inside* the
    f-string, so :func:`ast.get_source_segment` hands back ``a" "b"`` — a fragment that happens
    to tokenize as an ordinary single-part string and was skipped in silence. A ``+`` join is
    the opposite problem: it is never folded at all, so each operand reads as a complete
    one-part literal and a fusion across the operator is invisible with nothing raised.

    A reason is static prose, so neither shape has any business here and refusing them is
    cheaper and more honest than teaching the reader to follow them. An earlier version refused
    only the f-string and called that "both exact and sufficient", which measured false.

    Args:
      node: Any AST node.

    Returns:
      Whether it is an f-string or a binary operation.

    Raises:
      None.
    """
    return isinstance(node, ast.JoinedStr | ast.BinOp)


class _UnsupportedLiteral(Exception):
    """A literal this lint cannot read, raised rather than answered with an empty list.

    Every earlier version returned ``[]`` for both "there is no seam here" and "I could not
    look", which is how a whole quote shape went unchecked across two review rounds. The two
    answers are now different kinds of thing, and only one of them is silent.
    """


def _literal_parts(node: ast.Constant, source: str) -> list[str]:
    """Returns the **decoded** parts of an implicitly concatenated literal, in order.

    Tokenized rather than pattern-matched. A quote regex saw only double-quoted parts, so a
    reason written with single quotes or mixed quotes was skipped with no signal — and
    ``ruff format`` is deliberately not run here and the ``Q`` rules are not selected, so nothing
    else would have caught it. It also compared *source* text, where a trailing ``\\n`` escape
    reads as two characters and a triple-quoted part yields spurious empty pieces; decoding first
    makes the whitespace test mean what the docstring says it means. F-strings are not read here
    at all — :func:`_is_fstring` rejects them before this is reached.

    Args:
      node: The string constant whose concatenation run is wanted.
      source: The source the node was parsed from, passed rather than read from the module
        global so the shapes this claims to handle can be driven through it directly.

    Returns:
      The decoded parts, or an empty list when the literal has only one part.

    Raises:
      _UnsupportedLiteral: If the segment cannot be recovered, cannot be tokenized, or decodes
        to something other than text — each of which was previously an empty list, and so
        indistinguishable from a literal with nothing to check.
    """
    segment = ast.get_source_segment(source, node)
    if segment is None:
        raise _UnsupportedLiteral(f"no source segment for the constant at line {node.lineno}")
    readline = io.StringIO(f"({segment})").readline
    parts: list[str] = []
    try:
        for token in tokenize.generate_tokens(readline):
            if token.type != tokenize.STRING:
                continue
            part = ast.literal_eval(token.string)
            if not isinstance(part, str):
                raise _UnsupportedLiteral(f"{type(part).__name__} literal: {segment[:48]}")
            parts.append(part)
    except (tokenize.TokenError, SyntaxError, ValueError) as exc:
        raise _UnsupportedLiteral(f"{type(exc).__name__}: {segment[:48]}") from exc
    return parts if len(parts) > 1 else []


def _only_constant(source: str) -> ast.Constant:
    """Returns the one literal in a one-expression fixture.

    Args:
      source: Python source whose only constant is the literal under test.

    Returns:
      That constant's node.

    Raises:
      StopIteration: If the source has no literal.
    """
    return next(node for node in ast.walk(ast.parse(source)) if isinstance(node, ast.Constant))


_UNREADABLE = "unreadable"

# (fixture source, the parts the reader must recover — or `_UNREADABLE`). Every row was a real
# gap: the regex this replaced read only double quotes, compared *source* text so an escape and
# a triple-quoted part both lied, and answered "I could not look" with the same empty list it
# uses for "there is nothing to check".
_LITERAL_SHAPES: list[tuple[str, list[str] | str]] = [
    ('x = "ab" "cd"', ["ab", "cd"]),
    ("x = 'ab' 'cd'", ["ab", "cd"]),
    ("x = \"ab\" 'cd'", ["ab", "cd"]),
    ('x = """ab""" "cd"', ["ab", "cd"]),
    ('x = "ab\\n" "cd"', ["ab\n", "cd"]),
    ('x = "ab" "cd" "ef"', ["ab", "cd", "ef"]),
    ('x = "abcd"', []),
    ('x = b"ab" b"cd"', _UNREADABLE),
    ('x = f"the" "process"', _UNREADABLE),
]


def test_the_seam_lint_reads_every_literal_shape_it_claims_to() -> None:
    """Guards the guard: a reader that recovers nothing checks nothing, vacuously.

    Deleting :func:`_literal_parts`' body outright left the whole file green before this
    existed, which is what let two successive versions of the lint ship blind to a quote shape.

    All three ways of being unreadable are covered, and the coverage is uneven for a reason:
    the folded-f-string row is the one that has actually fired, the bytes row is reachable from
    the real lint only because it stopped pre-filtering constants to `str`, and the third —
    a node whose source segment cannot be recovered at all — has no source form, so it is
    driven from a synthesised node rather than a fixture. Two of the three reverted to
    `return []` with the whole file green before this said so.
    """
    for source, expected in _LITERAL_SHAPES:
        node = _only_constant(source)
        if expected == _UNREADABLE:
            with pytest.raises(_UnsupportedLiteral):
                _literal_parts(node, source)
            continue
        assert _literal_parts(node, source) == expected, source

    positionless = ast.Constant(value="x")
    positionless.lineno = 1
    with pytest.raises(_UnsupportedLiteral):
        _literal_parts(positionless, 'x = "x"')


def test_a_reason_built_by_interpolation_or_addition_is_refused() -> None:
    """Rounds 7 and 8: two ways of building a string that were not checked and said nothing.

    Each is pinned in both halves — that the reader genuinely cannot see the fusion, and that
    the shape is refused at the AST where it is unambiguous. The f-string case is proved with
    one in the **middle**, since CPython gives each surrounding literal its own one-part segment
    and the reader stays silent; a *leading* one only mangles the segment and is now at least
    loud. The `+` case never folds at all, so both operands read as complete one-part literals.
    """
    silent = 'x = "the" f"{y}" "process"'
    assert [
        _literal_parts(node, silent)
        for node in ast.walk(ast.parse(silent))
        if isinstance(node, ast.Constant) and isinstance(node.value, str)
    ] == [[], []]

    joined = 'x = "the" + "process"'
    assert [
        _literal_parts(node, joined)
        for node in ast.walk(ast.parse(joined))
        if isinstance(node, ast.Constant)
    ] == [[], []]

    for refused in ('(EXISTENCE, f"a{1}" "b")', '(EXISTENCE, "a" + "b")'):
        source = f'ROSTER: dict = {{("f", "x", 0): {refused}}}'
        subtrees = _linted_nodes(source)
        assert any(_is_unreadable_shape(node) for sub in subtrees for node in ast.walk(sub)), source

    plain = 'ROSTER: dict = {("f", "x", 0): (EXISTENCE, "a " "b")}'
    assert not any(
        _is_unreadable_shape(node) for sub in _linted_nodes(plain) for node in ast.walk(sub)
    )


def _linted_names(source: str) -> set[str]:
    """The names of the assignments :func:`_linted_nodes` selected.

    Args:
      source: Python source declaring a `ROSTER`.

    Returns:
      One name per selected assignment.

    Raises:
      None.
    """
    names: set[str] = set()
    for node in _linted_nodes(source):
        targets = [node.target] if isinstance(node, ast.AnnAssign) else getattr(node, "targets", [])
        names.update(t.id for t in targets if isinstance(t, ast.Name))
    return names


def test_the_lint_covers_the_categories_and_not_the_whole_module() -> None:
    """Round 8: scoping to `ROSTER` alone excluded `LIVENESS`, and two fusions there passed.

    Both bounds are asserted, because each failure mode is real. Too narrow leaves the category
    half of "a category and a reason" unchecked. Too wide — the whole module — refuses the
    f-strings this file legitimately uses to build its own failure messages, so the lint could
    not run at all. Deriving the scope from what `ROSTER` *references* is what makes a fifth
    category picked up with no edit here.
    """
    assert _linted_names(_SOURCE) == {
        "ROSTER",
        "EXISTENCE",
        "LIVENESS",
        "MOMENT",
    }

    unreferenced = 'UNUSED = "x"\nUSED = "y"\nROSTER: dict = {("f", "e", 0): (USED, "a")}\n'
    assert _linted_names(unreferenced) == {"ROSTER", "USED"}


# (fixture source, the scope names the walker must produce). The `try:`/`except ImportError:`
# pair is the shape a per-call counter missed: the two `def f()` are not siblings of one node,
# so both were named `f` and collapsed onto one roster row.
_SCOPE_SHAPES: list[tuple[str, list[str]]] = [
    ("def f():\n    pass\n\n\ndef f():\n    pass\n", ["f", "f#1"]),
    (
        "try:\n    def f():\n        pass\nexcept ImportError:\n    def f():\n        pass\n",
        ["f", "f#1"],
    ),
    ("if x:\n    def f():\n        pass\nelse:\n    def f():\n        pass\n", ["f", "f#1"]),
    (
        "class A:\n    def m(self):\n        pass\n\n\nclass B:\n    def m(self):\n        pass\n",
        ["A.m", "B.m"],
    ),
    ("def outer():\n    def inner():\n        pass\n", ["outer", "outer.inner"]),
]


def test_two_same_named_scopes_are_two_rows_wherever_they_sit() -> None:
    """Guards the guard: collapsing two scopes onto one name is the defect one level up.

    Replacing the threaded counter with a per-call one, or the `(path, name)` key with a bare
    name, leaves `decorator.py` unchanged — the module has no such pair today — so nothing but a
    fixture can hold this.
    """
    for source, expected in _SCOPE_SHAPES:
        found = [name for name, _ in _named_scopes(ast.parse(source), ())]
        assert found == expected, source
