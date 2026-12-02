"""SPEC-108: reproduces the cede cost, a withheld change that cedes a kept sink and keeps its arm.

Written for SPEC-108 from its plan review's ``cede_wrap.py`` and the author's no-worker twin. W is
a caller's wrapper over K; the change C installs W, whose graph keeps K.

Shared start: ``configure(sink=W)``; a log with no span reads W and is held before its arm;
``configure(sink=K)`` returns at once; the held log arms W and writes it (and K through it).
``shutdown()`` A enters with no worker and is held; C publishes its change and is held; A's first
take, with no worker, takes W, marks C withheld and closes W (and K, when W forwards its close).

- default, the worker branch: a traced call builds a late worker on K, which arms K and writes it;
  C retargets it from K to W (``fenced``) and its section cedes K. The take saw no worker, so C
  keeps its arm, and K is closed through W after its last write.
- ``no-worker``: A returns; a log with no span then writes K and arms it (after A returns since
  SPEC-116, whose final pass closes a sink an orphan log first reached during the stop); C, with no
  worker, finds K owed and kept, so K is in ``joining``. ``6430b618`` cedes K and arms nothing,
  leaving K written after its last close and owed by nothing; SPEC-108 arms W because its section
  cedes.
- ``noforward``: W does not forward its close to K.

Under SPEC-108 W, which A already closed, was closed a second time in sequence at the same write
count: the cede cost. Since SPEC-119 the change records a withheld arm of W with K, which the last
take settles: W is closed once and K after its last write, so every form exits 0.

Run: PYTHONPATH=src python spec108_cede.py [no-worker] [noforward]

Exit: 2 when a premise fails (checked first); then 3 when K is written after its last close, or
written and never closed; then 1 when W is closed twice at one write count; else 0. Each wrapper
passes SPEC-116's ``only=`` keyword through. On SPEC-119's tree every form exits 0; at ``11508cdd``
the forwarding and ``noforward`` worker forms exit 1, and the no-worker forms, with the log moved
after the stop, 1 as well.
"""

from __future__ import annotations

import sys
import threading

import log_foundry
from log_foundry import _lifecycle
from log_foundry import api as api_mod
from log_foundry import worker as worker_mod

WAIT = 10.0
NO_WORKER = "no-worker" in sys.argv
FORWARD = "noforward" not in sys.argv


class Sink:
    """Counts writes and records closes."""

    def __init__(self, name: str) -> None:
        self.name = name
        self.writes = 0
        self.closes: list[tuple[int, str]] = []
        self.worker_wrote = threading.Event()
        self._lock = threading.Lock()

    def emit(self, batch: list[dict[str, object]]) -> None:
        with self._lock:
            self.writes += 1
        if threading.current_thread().name.startswith("log-foundry-worker"):
            self.worker_wrote.set()

    def close(self) -> None:
        with self._lock:
            self.closes.append((self.writes, threading.current_thread().name))


class Wrap(Sink):
    """A caller's wrapper over one inner sink; its close forwards unless ``noforward``."""

    def __init__(self, name: str, inner: Sink) -> None:
        super().__init__(name)
        self.inner = inner

    def emit(self, batch: list[dict[str, object]]) -> None:
        super().emit(batch)
        self.inner.emit(batch)

    def close(self) -> None:
        super().close()
        if FORWARD:
            self.inner.close()


class Premise(Exception):
    """A step of the choreography did not happen."""


def need(ok: object, what: str) -> None:
    if not ok:
        raise Premise(what)


stale_read, stale_go = threading.Event(), threading.Event()
a_entered, a_go = threading.Event(), threading.Event()
c_published, c_go = threading.Event(), threading.Event()
a_first_done, a_finally_go = threading.Event(), threading.Event()
first_take_worker: list[object] = []
verdicts: list[tuple[str, object]] = []
published: list[object] = []
ceded: list[object] = []

real_ensure = api_mod._ensure_sink
real_await = _lifecycle._await_swap_decisions
real_open = _lifecycle.open_command_swap
real_close_owed = _lifecycle._close_owed
real_retarget = worker_mod.Worker.retarget
real_cede = _lifecycle._CloseRegistry.cede


def ensure_sink():  # type: ignore[no-untyped-def]
    sink = real_ensure()
    if threading.current_thread().name == "stale-O" and not stale_read.is_set():
        stale_read.set()
        stale_go.wait(WAIT * 3)
    return sink


def await_swaps(op, swaps):  # type: ignore[no-untyped-def]
    if threading.current_thread().name == "stop-A" and not a_entered.is_set():
        a_entered.set()
        a_go.wait(WAIT * 3)
    return real_await(op, swaps)


def open_swap(budget, installing, change):  # type: ignore[no-untyped-def]
    op = real_open(budget, installing, change)
    if threading.current_thread().name == "change-C" and not c_published.is_set():
        published.append(op)
        c_published.set()
        c_go.wait(WAIT * 3)
    return op


def close_owed(op=None, *, bystander_wait=True, only=None):  # type: ignore[no-untyped-def]
    result = real_close_owed(op, bystander_wait=bystander_wait, only=only)
    if threading.current_thread().name == "stop-A" and not a_first_done.is_set():
        first_take_worker.append(_lifecycle._state.worker_exists())
        a_first_done.set()
        a_finally_go.wait(WAIT * 3)
    return result


def retarget(self, new_sink, deadline=None):  # type: ignore[no-untyped-def]
    outcome = real_retarget(self, new_sink, deadline)
    if threading.current_thread().name == "change-C":
        verdicts.append((outcome.verdict, outcome.previous))
    return outcome


def cede(self, sink, *folded):  # type: ignore[no-untyped-def]
    if threading.current_thread().name == "change-C":
        ceded.append(sink)
    return real_cede(self, sink, *folded)


api_mod._ensure_sink = ensure_sink
_lifecycle._await_swap_decisions = await_swaps
_lifecycle.open_command_swap = open_swap
_lifecycle._close_owed = close_owed
worker_mod.Worker.retarget = retarget
_lifecycle._CloseRegistry.cede = cede


@log_foundry.trace
def spanned() -> None:
    log_foundry.info("in a span")


def run(target, name):  # type: ignore[no-untyped-def]
    thread = threading.Thread(target=target, name=name, daemon=True)
    thread.start()
    return thread


def choreography(k: Sink, w: Wrap) -> None:
    log_foundry.configure(service="probe", sink=w)
    stale = run(lambda: log_foundry.info("stale orphan"), "stale-O")
    need(stale_read.wait(WAIT), "the stale log never read W")
    log_foundry.configure(service="probe", sink=k)
    stale_go.set()
    stale.join(WAIT)
    need(_lifecycle.owes_close(w), "the stale log did not arm W")
    stop_a = run(lambda: log_foundry.shutdown(timeout=5.0), "stop-A")
    need(a_entered.wait(WAIT), "stop-A never reached its wait")
    change_c = run(lambda: log_foundry.configure(service="probe", sink=w), "change-C")
    need(c_published.wait(WAIT), "change-C never published its change")
    a_go.set()
    need(a_first_done.wait(WAIT), "stop-A never finished its first take")
    need(w.closes, "stop-A's first take did not close W")
    if NO_WORKER:
        a_finally_go.set()
        stop_a.join(WAIT)
        need(not stop_a.is_alive(), "stop-A did not return")
        run(lambda: log_foundry.info("orphan on K"), "orphan-K").join(WAIT)
        need(_lifecycle.owes_close(k), "the log on K did not arm K")
        need(_lifecycle._state.worker_exists() is None, "a worker exists in the no-worker form")
        c_go.set()
        change_c.join(WAIT)
    else:
        run(spanned, "span-1").join(WAIT)
        need(k.worker_wrote.wait(WAIT), "no late worker wrote K")
        c_go.set()
        change_c.join(WAIT)
        need(stop_a.is_alive(), "stop-A left its hold after its first take before change-C decided")
        a_finally_go.set()
        stop_a.join(WAIT)
        need(not stop_a.is_alive(), "stop-A did not return")
    need(not change_c.is_alive(), "change-C did not return")
    log_foundry.shutdown(timeout=5.0)


def main() -> int:
    k = Sink("K")
    w = Wrap("W", k)
    try:
        choreography(k, w)
    except Premise as exc:
        for event in (stale_go, a_go, c_go, a_finally_go):
            event.set()
        print(f"log_foundry.__file__={log_foundry.__file__}")
        print(f"RESULT: PREMISE FAILED: {exc}")
        return 2
    op = published[0] if published else None
    withheld = getattr(op, "withheld", None)
    saw = getattr(op, "withheld_saw", "n/a")
    print(f"log_foundry.__file__={log_foundry.__file__}")
    print(f"form={'no-worker' if NO_WORKER else 'worker'} forward={FORWARD} verdicts={verdicts}")
    print(f"withheld={withheld} withheld_saw={saw!r} ceded K: {any(s is k for s in ceded)}")
    print(f"K closes {k.closes} writes {k.writes} owed={_lifecycle.owes_close(k)}")
    print(f"W closes {w.closes} writes {w.writes} owed={_lifecycle.owes_close(w)}")
    premises = [
        first_take_worker == [None],
        verdicts == [] if NO_WORKER else (len(verdicts) == 1 and verdicts[0] == ("fenced", k)),
        withheld is True,
        saw == "n/a" or saw is None,
        any(s is k for s in ceded),
    ]
    if not all(premises):
        print(f"RESULT: PREMISE FAILED: {premises}")
        return 2
    k_counts = [count for count, _ in k.closes]
    if not k_counts or k_counts[-1] < k.writes:
        print("RESULT: K WRITTEN AFTER ITS LAST CLOSE, or never closed")
        return 3
    counts = [count for count, _ in w.closes]
    if any(first == second for first, second in zip(counts, counts[1:])):
        print(f"RESULT: W CLOSED TWICE AT ONE WRITE COUNT {counts}: the cede cost")
        return 1
    print("RESULT: clean")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
