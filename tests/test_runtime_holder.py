"""SPEC-077 FR-001 and FR-005: one holder for the lifecycle bookkeeping, and nothing public moved.

The lock-site literal below was derived on SPEC-077's base commit, ``3d65cf32``, from the
unmodified ``_lifecycle.py`` and ``worker.py`` (the spec's FR-001 criterion: not the set at
``fda134a``, since SPEC-072 rewrote ``Worker._emit`` in between). A moved lock is written under its
new path, ``_state.<name>``. It is held as a **multiset** of (enclosing function, lock), which
implies the spec's set equality and also catches a second identical acquisition added to one
function — the shape the pinned lock counts in ``tests/test_runtime_state.py`` measure at runtime.

**Re-recorded at SPEC-078 (FR-006), from the code at ``64d0d039`` plus the registry.** SPEC-078
merged ``_closing_now_lock`` and ``_closers_lock`` into the close registry's one leaf lock and
deleted ``join_closers``, which turns this literal red by design. The diff from SPEC-077's literal
is exactly: every site that took either merged leaf is listed under the registry's lock
(``_closing`` → ``_CloseRegistry.in_flight``, ``_register_closing`` → ``_CloseRegistry._enter``,
``_finish_closing`` → ``_CloseRegistry.finish``, ``_start_closer`` → ``_CloseRegistry.attach``,
``closing_count`` → ``_CloseRegistry.graced_alive``, ``_close_owed``'s snapshot →
``_CloseRegistry.bystanders``, and ``_clear_after_fork`` on ``_state._closes._lock``);
``join_closers``' site leaves with it; and the registry's graced join
(``_CloseRegistry.wait_graced``) enters. No ``_state._lock``, ``_owned_lock`` or ``worker.py`` row
changed.

**Re-recorded at SPEC-079.** SPEC-079 deleted ``_inheritance_roots`` and ``_mark_inherited``,
which turns this literal red by design. The diff from SPEC-078's literal is exactly: their two
``_state._owned_lock`` sites leave, and the same lock's two sites in the one walk that replaced
them enter (``_record_seeds``, reading the record as a seed, and ``_walk_after_fork``, writing
the marks). ``_clear_after_fork`` also takes ``_state._lock``, outside the registry's leaf, to
reset the shutdown count and the late worker and re-settle the stored state (FR-004), and
``_adopt_factory_after_fork`` takes it to install a factory's sink on the worker (FR-006).

**Re-recorded when the stop-signal hand left the lock** (fix after SPEC-079). The diff from
SPEC-079's literal is exactly three sites entering, none leaving: ``_settle_signal`` takes
``_state._lock`` when a hand finds the process signal moved under it, ``rearm_if_released`` takes
it when a setter released the sink a log is about to write to, and ``_hand_out``'s
``with handing(sink)``, which is no lock at all but the thread-local mark the walker reads as a
``with`` site like any other. No acquisition moved: each new ``_state._lock`` site runs after the
deciding section has released the lock, never inside it, so the order is unchanged. In the same
fix ``_note_orphan_emit``'s one site moved, unchanged, into ``_arm_and_hand``, the locked branch
it calls, so the fast path is its condition alone.

**Re-recorded when the worker build learned to decline its hand during a close** (fix after
SPEC-079, the stop-signal hand gaps). Two sites enter, none leave: ``_CloseRegistry.defer_hand``
takes the registry's leaf, asked by the build with ``_state._lock`` held, which is the order
``in_flight`` already uses; and ``_hand_after_close`` takes ``_state._lock`` with nothing held,
after a close's discharge. No acquisition moved, and no ``LOCK_COUNTS`` row in
``test_runtime_state.py`` changed: none of those calls reaches a marked entry.
In the same fix the last stop out pays a mark whose close outlives it: ``_CloseRegistry.marked``
and ``_CloseRegistry.unmark`` take the registry's leaf, the first with no lock held and the second
under ``_state._lock``, the order ``in_flight`` uses, and ``_pay_marks_after_stop`` takes
``_state._lock`` after the stop has discarded its token, only when a mark exists, so the pinned
shutdown counts do not move.

**Re-recorded at SPEC-081.** Six sites enter, none leave, and none nests inside another library
lock. ``_repin_record`` takes ``_state._owned_lock`` three times — to read the epoch, to prune,
promote and pick what to demote, and to write the captured sinks and demote — with its walks and
its capture between them, holding nothing; ``_begin_close`` takes it just before a performed
``close()`` and ``_settle_close`` just after, once the entry is discharged and any deferred hand
paid; and ``_CloseRegistry.in_flight_ids`` takes the registry's leaf with nothing held, for the
re-pin's snapshot. The record lock is an ``RLock`` since SPEC-081 FR-003, which changes no site.

**Re-recorded at SPEC-083.** One site enters, none leave: ``offer_stop_signal`` takes
``_state._lock`` to lower a child's inherited offer count and re-owe the fork's signal debt in
one section, only on the forking thread of a child as it leaves an inherited offer. No caller
holds ``_state._lock`` across an offer, since a setter never runs under a lifecycle lock, so the
site nests inside no other ``_state._lock`` section; a retarget's hand may hold
``config._sink_lock`` around it, the order ``_swap_sink`` already uses. No ``LOCK_COUNTS`` row in
``test_runtime_state.py`` moves, because no ordinary path reaches the branch.

**Re-recorded at SPEC-098.** Ten sites leave with the hand machinery: ``_arm_and_hand``'s
``_state._lock``, ``_settle_signal``'s, ``_hand_out``'s ``handing(sink)``,
``_CloseRegistry.defer_hand``, ``marked`` and ``unmark``'s leaf, ``_hand_after_close``'s,
``_pay_marks_after_stop``'s and ``_hand_retargeted``'s ``_state._lock``, and
``offer_stop_signal``'s. Five enter. ``_note_orphan_emit`` takes ``_state._lock`` to arm a sink the
record does not owe, the section ``_arm_and_hand`` held. Four take ``_state._owned_lock``, the last
lock in the order: ``_stable_signal`` to find or create a sink's entry and ``_signal_handed`` to
mark it, each with no other library lock held, since no caller holds one across an offer;
``reinstall_signals``, under only ``config._sink_lock``; and ``_set_every_signal``, inside a stop's
entry section under ``_state._lock``, which is ``_lock`` then ``_owned_lock``, the order the process
already uses. None calls sink code. The orphan log on an armed, handed sink takes no lock at all.

**Re-recorded at SPEC-112.** ``_close_clock`` becomes ``_begin_close``, the same one section,
which now also marks the release under way. Two sites enter, each taking ``_state._owned_lock``
with no other library lock held: ``released`` and ``refuse_released``, FR-001's checks, which read
the registry's in-flight half first, in its own leaf section, and never under the record lock.
``stamp``'s check runs in its existing section. No ``LOCK_COUNTS`` row moves: nothing new takes
``_state._lock``. FR-002 adds two more ``_state._owned_lock`` sites: ``_register_exit_handler``
takes it, under ``_state._lock``, once per process, to register the drain handler beside the flag
``stamp``'s section reads before registering the close-only handler, and ``_close_handed`` takes it
once at exit to set its latch and snapshot the record. Neither nests the registry's leaf.
"""

from __future__ import annotations

import ast
import collections
import pathlib
import re

import pytest

import log_foundry
from log_foundry import _lifecycle
from test_lifecycle_inventory import _NESTED_BINDINGS, module_bindings, module_scope

_SRC = pathlib.Path(log_foundry.__file__).resolve().parent

MOVED = (
    "_owned",
    "_owned_lock",
    "_marking_failed",
    "_closes",
)
"""SPEC-077's moved names still on ``Runtime``, and the registry SPEC-078 put in place of four."""

REPLACED = (
    "_closers",
    "_closers_lock",
    "_closing_now",
    "_closing_now_lock",
    "_owed",
)
"""SPEC-077's names SPEC-078 replaced with ``Runtime._closes``: bound nowhere any more."""

REMOVED_FROM_MODULE = (
    "_closing_now",
    "_closing_now_lock",
    "_closers",
    "_closers_lock",
    "_Closing",
    "_register_closing",
    "_finish_closing",
    "_closing",
    "join_closers",
    "closing_count",
)
"""SPEC-078 FR-001 AC-1's ten names, none of which ``_lifecycle.py`` binds at module level."""

LOCK_SITES_AT_BASE: dict[str, collections.Counter[tuple[str, str]]] = {
    "_lifecycle.py": collections.Counter(
        {
            ("_CloseRegistry.in_flight", "self._lock"): 1,
            ("_merged_or_deferred", "_state._deferred_lock"): 1,
            ("end_command_swap", "_state._deferred_lock"): 1,
            ("open_command_swap", "_state._deferred_lock"): 1,
            ("_CloseRegistry._enter", "self._lock"): 1,
            ("_CloseRegistry.note_release", "self._lock"): 1,
            ("_CloseRegistry.finish", "self._lock"): 1,
            ("_clear_after_fork", "_state._closes._lock"): 1,
            ("_clear_after_fork", "_state._lock"): 1,
            ("_adopt_factory_after_fork", "_state._lock"): 1,
            ("_restart_ledger_after_fork", "decorator._loss_lock"): 1,
            ("_check_ledger", "_ledger._registry.lock"): 1,
            ("_record_seeds", "_state._owned_lock"): 1,
            ("_walk_after_fork", "_state._owned_lock"): 1,
            ("reclaim", "_state._owned_lock"): 1,
            ("stamp", "_state._owned_lock"): 1,
            ("releasable", "_state._owned_lock"): 1,
            ("_CloseRegistry.attach", "self._lock"): 1,
            ("_CloseRegistry.wait_graced", "self._lock"): 1,
            ("_CloseRegistry.graced_alive", "self._lock"): 1,
            ("_get_worker", "_state._lock"): 1,
            ("_note_orphan_emit", "_state._lock"): 1,
            ("_close_owed", "_state._lock"): 2,
            ("_CloseRegistry.bystanders", "self._lock"): 1,
            ("_shutdown_worker", "_state._lock"): 3,
            ("_swap_sink", "_state._lock"): 2,
            ("_flush_live_sink", "_state._lock"): 1,
            ("rearm_if_released", "_state._lock"): 1,
            ("_repin_record", "_state._owned_lock"): 3,
            ("_begin_close", "_state._owned_lock"): 1,
            ("_register_exit_handler", "_state._owned_lock"): 1,
            ("_close_handed", "_state._owned_lock"): 1,
            ("released", "_state._owned_lock"): 1,
            ("refuse_released", "_state._owned_lock"): 1,
            ("_settle_close", "_state._owned_lock"): 1,
            ("_CloseRegistry.in_flight_ids", "self._lock"): 1,
            ("_CloseRegistry.unclosed", "_state._lock"): 1,
            ("_stable_signal", "_state._owned_lock"): 1,
            ("_signal_handed", "_state._owned_lock"): 1,
            ("_set_every_signal", "_state._owned_lock"): 1,
            ("reinstall_signals", "_state._owned_lock"): 1,
            ("_CloseRegistry.arm", "self._lock"): 1,
            ("_CloseRegistry.was_written", "self._lock"): 1,
            ("_CloseRegistry.attach_member", "self._lock"): 1,
            ("_CloseRegistry.detach_member", "self._lock"): 1,
            ("_CloseRegistry.members_of", "self._lock"): 1,
            ("_CloseRegistry.take_ordered", "self._lock"): 1,
            ("_release_after", "_state._lock"): 1,
            ("_put_back_rest", "_state._lock"): 1,
            ("_announce_unsettled", "_state._lock"): 1,
            ("record_factory_install", "_state._owned_lock"): 1,
            ("reinstall_built_signals", "_state._owned_lock"): 1,
        }
    ),
    "worker.py": collections.Counter(
        {
            ("Worker._enqueue", "self._lock"): 1,
            ("Worker._count_overflow", "self._lock"): 1,
            ("Worker._count_undeliverable", "self._lock"): 1,
            ("Worker.health", "self._lock"): 1,
            ("Worker._flush_marked", "self._lock"): 1,
            ("Worker.retarget", "self._lock"): 3,
            ("Worker._record_incomplete_swap", "self._lock"): 1,
            ("Worker.claim_stop", "self._lock"): 1,
            ("Worker.stop", "self._lock"): 1,
            ("Worker._queued_submissions", "self._queue.mutex"): 1,
            ("Worker._take_marker", "self._lock"): 1,
            ("Worker._release_marker", "self._lock"): 1,
            ("Worker._release_waiters", "self._lock"): 1,
            ("Worker._release_waiters", "self._queue.mutex"): 1,
            ("Worker._terminal_failure", "self._lock"): 1,
            ("Worker._nothing_lost_since", "self._lock"): 1,
            ("Worker._emit", "self._lock"): 3,
            ("Worker._decline_exit_batch", "self._lock"): 1,
            ("Worker._write_exit_tallies", "self._lock"): 1,
            ("_CountingQueue.put_reading_bound", "self.mutex"): 1,
            ("_CountingQueue.fix_bound", "self.mutex"): 1,
        }
    ),
}
"""The ``with <lock>:`` sites as SPEC-078 recorded them, plus one SPEC-088 added on purpose.

``_restart_ledger_after_fork`` zeroes the two loss counters under ``decorator._loss_lock``, the
lock they are written under everywhere else, in a forked child's handler, after the fork roster
has replaced that lock; it takes nothing else, so the lock order does not move. ``_check_ledger``
decides its once-per-count line under the ledger's registration lock, a leaf no lifecycle lock is
held around (diff review frame 1).

**Re-recorded at SPEC-090 (2026-11-16).** Exactly two ``worker.py`` sites enter, none leave:
``_decline_exit_batch`` counts a declined exit batch in ``failed_batches`` and its tally under the
worker's lock, and ``_write_exit_tallies`` takes and zeroes both exit tallies under it. Each takes
that lock alone, as a leaf, so the order does not move. ``retarget`` stays at three, because its
generation bump is inside the reassign's existing section, ``_emit`` at three, because the
abandon tally is added inside the sections that already count ``failed_batches``, and ``stop`` at
one.

**Moved at SPEC-091 (2026-11-17), not added.** ``Worker.submit`` was split into ``_enqueue``, which
puts and counts, and ``_announce``, which writes, so that a hand-in made inside the sweep hold
writes nothing there (FR-001). The overflow count's ``self._lock`` section moved with the counting
half, unchanged in what it guards and still taken alone, so ``Worker.submit``'s site is now
``Worker._enqueue``'s and the lock order does not move.

**One site added at SPEC-091's diff review, frame 2.** ``Worker._count_overflow`` counts the buffer
a caller's own ``flush()`` sweep could not queue, in ``dropped`` and ``_overflow_lost``, the counting
``_enqueue`` does on overflow. It takes the worker's lock alone, as a leaf, and only after the sweep
hold is released, which is why it exists: no lock but the queue's mutex, bounded, is taken under the
hold, so the order does not move.

**Eight sites added at SPEC-101 (2026-11-24).** Six are the close registry's leaf, taken alone
around a dictionary read or write of the two records SPEC-101 adds beside the in-flight half:
``arm`` records the sink as written, under the leaf, inside the ``_state._lock`` section every
caller already holds, which is the order that section already took the leaf in through ``held``;
``was_written``, ``attach_member``, ``detach_member``, ``members_of`` and ``take_ordered`` are each
the leaf alone, and none calls ``finish`` or ``put_back`` while holding it. Two take
``_state._lock`` with nothing held: ``_release_after`` reads whether the record owes each
persistent member or a close of it is in flight, only when the holder has persistent members, and
``_put_back_rest`` puts back the ordered members a caller took and did not hand off, after an
interrupt: a member's close raising a ``BaseException`` in ``_release_ordered``, or one landing in
``_release_after`` or in ``release``'s own ``finally`` before the members were handed off.
``_release_after`` runs only inside an inline release, which no caller makes under
``_state._lock``, and ``release``'s ``finally`` reaches the site only after such a release.
``_release_ordered`` is reached there too, and also from the swap's stale take, under
``_state._lock``, when a detached release is refused or gets no thread; that lock is re-entrant,
so the section re-enters it and takes nothing new. So the lock order does not move.

**One site added at SPEC-111 (2026-11-30).** ``_announce_unsettled`` reads, under
``_state._lock``, each unsettled swap's ``withheld`` mark, its ``withheld_saw`` key, its
``installing`` sink and whether the record still owes that sink, to choose which not-decided line
it gets (FR-002). It takes that lock alone, with nothing held: ``_shutdown_worker`` calls it after
its last take, outside every section, and ``_CloseRegistry.owes`` takes no lock of its own. Both
lines are written after the section ends. It returns before the lock when no swap was given up
on, so only a stop whose wait gave up on a swap takes it. So the lock order does not move.

**Four sites added at SPEC-117 (2026-12-01).** In ``worker.py``,
``_CountingQueue.put_reading_bound`` is the submit path's put, ``queue.Queue.put(block=False)``'s
body under the queue's mutex with the read of ``past_bound`` beside it, and
``_CountingQueue.fix_bound`` sets ``past_bound`` and reads the size under it (FR-002). Each runs
only queue internals inside the mutex, as ``put_nowait`` and ``qsize`` did at the sites they
replace, so the mutex stays a leaf. In ``_lifecycle.py``, ``record_factory_install`` and
``reinstall_built_signals`` each take ``_state._owned_lock`` alone, the last lock in the order, and
call nothing under it but the reads and the clear ``reinstall_signals`` already makes (FR-003). The
new nestings, ``Worker._lock`` then the queue's mutex and, on the ``shutdown()`` route,
``_state._lock`` above both, come from ``Worker.claim_stop``'s sentinel put inside its ``_lock``
section, a call rather than a ``with`` site (FR-001, ``Runtime``'s docstring). The mutex stays a
leaf under each, so the lock order does not move.

**One site added at SPEC-119 (2026-12-01).** ``_CloseRegistry.unclosed`` takes ``_state._lock`` to
drop a withheld arm whose marking take's entry is discharged with no performed close (FR-001), and
only while the record holds a withheld arm at all. Its callers are ``put_back``, which already
holds that lock, and ``release``'s refused, spared and no-thread branches, which reach it on a
closer thread or a caller's thread holding no library lock, or inside the swap's section, where
the lock is re-entrant. Nothing is held under it but the registry's own dictionaries, and the
entry's discharge, the leaf, runs after the section, so the order ``_state._lock`` then the leaf
holds. The worker's new arm (FR-002) adds no site: the drain thread reaches ``_state._lock``
through ``rearm_if_released``'s existing one, holding no library lock there."""


def _tree(name: str) -> ast.Module:
    """Parses one module of the package."""
    return ast.parse((_SRC / name).read_text(encoding="utf-8"))


def _with_sites(tree: ast.Module) -> collections.Counter[tuple[str, str]]:
    """Every ``with`` item in a module, as (qualified enclosing function, the lock it takes)."""
    found: collections.Counter[tuple[str, str]] = collections.Counter()

    def visit(node: ast.AST, qual: tuple[str, ...]) -> None:
        for child in ast.iter_child_nodes(node):
            if isinstance(child, ast.FunctionDef | ast.AsyncFunctionDef | ast.ClassDef):
                visit(child, (*qual, child.name))
                continue
            if isinstance(child, ast.With | ast.AsyncWith):
                for item in child.items:
                    found[(".".join(qual) or "<module>", ast.unparse(item.context_expr))] += 1
            visit(child, qual)

    visit(tree, ())
    return found


def test_runtime_replaces_the_lifecycle_class_and_has_one_instance() -> None:
    """FR-001 AC-1: ``Runtime`` exists, ``_Lifecycle`` does not, and one instance is built."""
    assert hasattr(_lifecycle, "Runtime")
    assert not hasattr(_lifecycle, "_Lifecycle"), "the old name is an alias, a second home"
    assert type(_lifecycle._state) is _lifecycle.Runtime
    builds = [
        (path.name, node.lineno)
        for path in sorted(_SRC.rglob("*.py"))
        for node in ast.walk(ast.parse(path.read_text(encoding="utf-8")))
        if isinstance(node, ast.Call)
        and isinstance(node.func, ast.Name | ast.Attribute)
        and (node.func.id if isinstance(node.func, ast.Name) else node.func.attr) == "Runtime"
    ]
    at_import = [
        node.lineno
        for node in _tree("_lifecycle.py").body
        if isinstance(node, ast.Assign)
        and isinstance(node.value, ast.Call)
        and isinstance(node.value.func, ast.Name)
        and node.value.func.id == "Runtime"
    ]
    assert len(builds) == 1 and builds[0][0] == "_lifecycle.py", (
        f"exactly one Runtime() is built in src/: {builds}"
    )
    assert at_import == [builds[0][1]], "and it is the module-level `_state = Runtime()`"


def test_no_moved_name_is_bound_at_module_level() -> None:
    """FR-001 AC-2, re-expressed for SPEC-078 FR-001 AC-1: nothing moved or replaced is a global.

    SPEC-077's seven names and ``_FORK_SKIP`` left module scope for ``Runtime``; SPEC-078 then
    replaced four of them, and ``_owed``, with ``Runtime._closes``. So: none of the moved, replaced
    or removed names is bound at module level; the moved ones and the registry are assigned on
    ``self`` in ``Runtime.__init__``; and the replaced ones are not assigned there either.
    """
    tree = _tree("_lifecycle.py")
    leftover = _module_bound(tree) & {*MOVED, *REPLACED, *REMOVED_FROM_MODULE, "_FORK_SKIP"}
    assert not leftover, f"still bound at module level: {sorted(leftover)}"

    runtime = next(n for n in tree.body if isinstance(n, ast.ClassDef) and n.name == "Runtime")
    init = next(n for n in runtime.body if isinstance(n, ast.FunctionDef) and n.name == "__init__")
    on_self = {
        target.attr
        for node in ast.walk(init)
        if isinstance(node, ast.Assign | ast.AnnAssign)
        for target in (node.targets if isinstance(node, ast.Assign) else [node.target])
        if isinstance(target, ast.Attribute)
        and isinstance(target.value, ast.Name)
        and target.value.id == "self"
    }
    missing = set(MOVED) - on_self
    assert not missing, f"not assigned on self in Runtime.__init__: {sorted(missing)}"
    kept = set(REPLACED) & on_self
    assert not kept, f"replaced by the close registry, yet still on Runtime: {sorted(kept)}"
    assert not any(hasattr(_lifecycle._state, name) for name in REPLACED)


def _module_bound(tree: ast.Module) -> set[str]:
    """Every name bound at module scope, compound statements and imports included.

    Through ``test_lifecycle_inventory.module_scope``, the one walker both module-scope scans
    share: reading ``tree.body`` alone, a ``try:`` block re-binding ``_closing_now`` at module level
    survived the whole suite.
    """
    bound = {name for name, _ in module_bindings(tree)}
    for statement in module_scope(tree):
        if isinstance(statement, ast.Import | ast.ImportFrom):
            bound |= {(a.asname or a.name).split(".")[0] for a in statement.names}
    return bound


@pytest.mark.parametrize("kind", sorted(_NESTED_BINDINGS))
def test_the_module_scan_sees_a_binding_under_every_statement_kind(kind: str) -> None:
    """The scan above is not vacuous: a moved name bound under each compound statement is found."""
    source = _NESTED_BINDINGS[kind].replace("_cache", "_closing_now").replace("_i", "_closing_now")
    assert "_closing_now" in _module_bound(ast.parse(source)), source


def test_the_module_scan_sees_an_import_and_ignores_function_bodies() -> None:
    """An import binds at module scope; a function's or class's local does not."""
    assert "_owned" in _module_bound(ast.parse("from x import y as _owned\n"))
    assert not _module_bound(ast.parse("def f():\n    _owned = 1\nclass C:\n    _owned = 2\n")) & {
        "_owned"
    }


def test_the_fork_opt_out_lists_both_pinning_records() -> None:
    """FR-001 AC-3: both records that pin superseded sinks are opted out, each on its holder.

    SPEC-078 moved the owed record onto the close registry, so ``Runtime._FORK_SKIP`` names
    ``_owned`` and ``_CloseRegistry._FORK_SKIP`` names ``owed``; SPEC-098 adds the stop-signal
    table and the event set to ``Runtime``'s, which the seed repairs before the walk
    (``tests/test_fork_roster.py`` holds that declaration). SPEC-101 adds the written record and
    the after-holder record to the registry's, since each can hold a sink strongly. ``_fork._skipped_names`` reads the
    opt-out off the holder of the attribute. The behavioural half — a child of ``configure(A)``,
    ``info()``, ``configure(B)`` runs no hook on A — is
    ``test_lifecycle_races.test_a_forked_child_does_not_hook_a_superseded_sink``. SPEC-116 adds
    the marks and the waiter table, since a mark holds its sink strongly and a child keeps only
    the forking thread's. SPEC-119 adds the withheld record to the registry's, since it holds
    each sink under a withheld arm, and its members, strongly.
    """
    assert _lifecycle.Runtime._FORK_SKIP == (
        "_owned",
        "_signals",
        "_signal_events",
        "_inside",
        "_mark_waiters",
    )
    assert _lifecycle._CloseRegistry._FORK_SKIP == ("owed", "_written", "_after", "withheld")


def test_the_lock_sites_are_the_base_commits() -> None:
    """FR-001 AC-4: every ``with <lock>:`` site, by function and lock, is the base commit's."""
    for name, expected in LOCK_SITES_AT_BASE.items():
        found = _with_sites(_tree(name))
        added = found - expected
        lost = expected - found
        assert not added and not lost, (
            f"{name}: the lock sites moved from those recorded at SPEC-078 — added "
            f"{dict(added)}, lost {dict(lost)}. Moving a lock changes the lock order, which is "
            "behaviour (SPEC-077 FR-001)"
        )


_STALE_DOC = re.compile(
    r"\b_Lifecycle\b"
    r"|_lifecycle\.(_closers|_closing_now|_owned|_marking_failed|_FORK_SKIP)\b"
    r"|:data:`(_closers|_closers_lock|_closing_now|_closing_now_lock|_owned|_owned_lock"
    r"|_marking_failed|_FORK_SKIP)`"
    r"|_state\.(_owed|_closers|_closers_lock|_closing_now|_closing_now_lock)\b"
    r"|:(func|attr|class|meth):`[~.\w]*\b(_Closing|_closing|_register_closing|_finish_closing"
    r"|join_closers|closing_count|_owed|_closers|_closers_lock|_closing_now"
    r"|_closing_now_lock)`"
)
"""A docstring cross-reference to a name that no longer exists.

SPEC-078 FR-001 widened it to the registry's removed names, as a live path (``_state._owed``) or
as a Sphinx role (:func:`join_closers`), which are the two shapes that claim a symbol exists. A
backticked name in prose, ``join_closers``, is history and is left alone.
"""


def test_no_docstring_names_a_removed_module_attribute() -> None:
    """FR-001 AC-5: the spec's grep, run as part of the suite, finds nothing in ``src/``."""
    hits = [
        f"{path.relative_to(_SRC)}:{number}: {line.strip()}"
        for path in sorted(_SRC.rglob("*.py"))
        for number, line in enumerate(path.read_text(encoding="utf-8").splitlines(), 1)
        if _STALE_DOC.search(line)
    ]
    assert not hits, "these lines name a module attribute that moved:\n  " + "\n  ".join(hits)


@pytest.mark.parametrize("name", ["Runtime", "State"])
def test_runtime_and_state_are_not_public(name: str) -> None:
    """FR-005 AC-3: neither name is importable from the package or listed in ``__all__``."""
    assert name not in log_foundry.__all__
    with pytest.raises(ImportError):
        exec(f"from log_foundry import {name}", {})  # noqa: S102


@pytest.mark.parametrize(
    ("line", "stale"),
    [
        ("    the wait takes :func:`join_closers`' grace", True),
        ("    it reads :attr:`Runtime._owed` under the lock", True),
        ("    registered in ``_state._closing_now`` now", True),
        ("    see :func:`~log_foundry._lifecycle.closing_count`", True),
        ("    ``join_closers`` granted it, before SPEC-078", False),
        ("    the closer, :func:`_close_owed`, takes it", False),
        ("    a worker's ``_join_owed`` flag", False),
    ],
)
def test_the_stale_docstring_pattern_names_what_it_refuses(line: str, stale: bool) -> None:
    """The widened pattern is not vacuous, and it leaves history and live neighbours alone.

    A Sphinx role or a live ``_state.`` path claims the symbol exists, so either one naming a
    removed name is refused; a backticked name in prose is a record of what used to be, and
    ``_close_owed`` and ``_join_owed`` contain the old record's name without being it.
    """
    assert bool(_STALE_DOC.search(line)) is stale, line
