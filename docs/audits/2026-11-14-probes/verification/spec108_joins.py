"""SPEC-108: a worker-branch cede whose marking take saw the worker retired (the `joins or` term).

Written for SPEC-108 from its execution review's ``p_joins.py``. Sinks: K (the member), R (a
caller's wrapper over K, which the change C installs) and P (the worker's sink).

1. ``configure(sink=K)``; a log with no span reads K and is held before its arm.
2. ``configure(sink=P)`` returns at once; a traced call builds the worker W on P.
3. C = ``configure(sink=R)`` is held inside ``Worker.retarget``: before the real retarget runs
   (``declined``) or after it returned (``fenced``).
4. A log with no span writes R (and K through it) and arms R.
5. ``shutdown(timeout=0.5)`` B: its wait for C runs out, it retires and stops W, and its take, made
   once W's thread has ended, takes P and R and marks C withheld, seeing W retired.
6. The held log arms K and writes it, after K's close by R's forward.
7. C is released: K is kept and owed, so ``joins = [K]``. ``main`` cedes K after ``declined`` and
   arms nothing, so K is written after its last close and owed by nothing; SPEC-108 arms R because
   its section cedes, and R, already closed by B, is closed again in sequence: the cede cost.
8. A final ``shutdown()``.

``noforward`` makes R leave K alone at its close; K is then never closed on any tree, the §12 item
for a member armed after the swap read the graph (SPEC-108 neither introduces nor fixes it).

Run: PYTHONPATH=src python spec108_joins.py [declined|fenced] [noforward]

Exit: 2 when a premise fails (checked first, holding on ``main`` and SPEC-108's tree alike; the
``withheld_saw`` premise is read only where the attribute exists); then 3 when K is written after
its last close, or written and never closed; then 1 when R is closed twice at one write count;
else 0. The wrapper passes SPEC-116's ``only=`` keyword through. At ``11508cdd`` the forwarding
forms exit 1 (the cede cost) and the ``noforward`` forms 3 (K written and never closed, §12 #38).
Since SPEC-119 every form exits 0: the change records a withheld arm of R with K, attaches K beneath
R at the cede, and the last take settles R by closing K in its place.
"""

from __future__ import annotations

import sys
import threading

import log_foundry
from log_foundry import _lifecycle
from log_foundry import api as api_mod
from log_foundry import worker as worker_mod

WAIT = 10.0
MODE = "fenced" if "fenced" in sys.argv else "declined"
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


l_read, l_go = threading.Event(), threading.Event()
c_held, c_go = threading.Event(), threading.Event()
verdicts: list[str] = []
published: list[object] = []

real_ensure = api_mod._ensure_sink
real_retarget = worker_mod.Worker.retarget
real_close_owed = _lifecycle._close_owed
real_open = _lifecycle.open_command_swap


def ensure_sink():  # type: ignore[no-untyped-def]
    sink = real_ensure()
    if threading.current_thread().name == "stale-L" and not l_read.is_set():
        l_read.set()
        l_go.wait(WAIT * 3)
    return sink


def open_swap(budget, installing, change):  # type: ignore[no-untyped-def]
    op = real_open(budget, installing, change)
    if threading.current_thread().name == "change-C":
        published.append(op)
    return op


def retarget(self, new_sink, deadline=None):  # type: ignore[no-untyped-def]
    mine = threading.current_thread().name == "change-C"
    if mine and MODE == "declined":
        c_held.set()
        c_go.wait(WAIT * 3)
    outcome = real_retarget(self, new_sink, deadline)
    if mine:
        verdicts.append(outcome.verdict)
        if MODE == "fenced":
            c_held.set()
            c_go.wait(WAIT * 3)
    return outcome


def close_owed(op=None, *, bystander_wait=True, only=None):  # type: ignore[no-untyped-def]
    if threading.current_thread().name == "stop-B":
        worker = _lifecycle._state.worker_exists()
        if worker is not None:
            worker._thread.join(WAIT)
    return real_close_owed(op, bystander_wait=bystander_wait, only=only)


api_mod._ensure_sink = ensure_sink
worker_mod.Worker.retarget = retarget
_lifecycle._close_owed = close_owed
_lifecycle.open_command_swap = open_swap


@log_foundry.trace
def spanned() -> None:
    log_foundry.info("in a span")


def run(target, name):  # type: ignore[no-untyped-def]
    thread = threading.Thread(target=target, name=name, daemon=True)
    thread.start()
    return thread


def choreography(k: Sink, r: Wrap, p: Sink) -> None:
    log_foundry.configure(service="probe", sink=k)
    stale = run(lambda: log_foundry.info("stale orphan"), "stale-L")
    need(l_read.wait(WAIT), "the stale log never read K")
    log_foundry.configure(service="probe", sink=p)
    run(spanned, "span-1").join(WAIT)
    need(p.worker_wrote.wait(WAIT), "the worker never wrote P")
    change_c = run(lambda: log_foundry.configure(service="probe", sink=r), "change-C")
    need(c_held.wait(WAIT), "change-C was never held in its retarget")
    run(lambda: log_foundry.info("orphan"), "orphan-O").join(WAIT)
    need(_lifecycle.owes_close(r), "the log on R did not arm R")
    stop_b = run(lambda: log_foundry.shutdown(timeout=0.5), "stop-B")
    stop_b.join(WAIT)
    need(not stop_b.is_alive(), "stop-B did not return")
    need(r.closes, "stop-B did not close R")
    l_go.set()
    stale.join(WAIT)
    need(_lifecycle.owes_close(k), "the held log did not arm K")
    c_go.set()
    change_c.join(WAIT)
    need(not change_c.is_alive(), "change-C did not return")
    log_foundry.shutdown(timeout=5.0)


def main() -> int:
    k, p = Sink("K"), Sink("P")
    r = Wrap("R", k)
    try:
        choreography(k, r, p)
    except Premise as exc:
        for event in (l_go, c_go):
            event.set()
        print(f"log_foundry.__file__={log_foundry.__file__}")
        print(f"RESULT: PREMISE FAILED: {exc}")
        return 2
    op = published[0] if published else None
    withheld = getattr(op, "withheld", None)
    saw = getattr(op, "withheld_saw", "n/a")
    worker = _lifecycle._state.worker_exists()
    print(f"log_foundry.__file__={log_foundry.__file__}")
    print(f"mode={MODE} forward={FORWARD} verdicts={verdicts} withheld={withheld}")
    print(f"withheld_saw is W: {saw is worker} (n/a before SPEC-108: {saw == 'n/a'})")
    print(f"K closes {k.closes} writes {k.writes} owed={_lifecycle.owes_close(k)}")
    print(f"R closes {r.closes} writes {r.writes} owed={_lifecycle.owes_close(r)}")
    premises = [verdicts == [MODE], withheld is True, saw == "n/a" or saw is worker]
    if not all(premises):
        print(f"RESULT: PREMISE FAILED: {premises}")
        return 2
    k_counts = [count for count, _ in k.closes]
    if not k_counts or k_counts[-1] < k.writes:
        print("RESULT: K WRITTEN AFTER ITS LAST CLOSE, or never closed")
        return 3
    counts = [count for count, _ in r.closes]
    if any(first == second for first, second in zip(counts, counts[1:])):
        print(f"RESULT: R CLOSED TWICE AT ONE WRITE COUNT {counts}: the cede cost")
        return 1
    print("RESULT: clean")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
