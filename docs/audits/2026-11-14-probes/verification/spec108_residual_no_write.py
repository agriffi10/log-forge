"""SPEC-108: reproduces the recorded residual, a withheld change whose marking take saw no worker.

Written for SPEC-108 from its second spec review's ``probe_residual_no_write.py``. The order:

1. ``configure(sink=S1)``; a log with no span reads S1 from the config and is held before its arm.
2. ``configure(sink=S0)`` returns at once, nothing owed; the held log then arms S1 and writes it, so
   S1 is owed while the config names S0.
3. ``shutdown()`` A enters with no worker and is held at its swap wait.
4. ``configure(sink=S1)`` C publishes its change and is held before its config write.
5. A's first take runs with no worker: it takes S1, marks C withheld (seeing no worker) and closes
   S1. A is held after that take.
6. A traced call builds a worker W on S0, a late worker of A.
7. C is released and retargets W from S0 to S1: ``fenced``. The take saw no worker, so the change
   keeps its arm, on ``main`` and on SPEC-108's tree alike, since a worker built after the take may
   write S1.
8. Nothing writes S1 again. A is released, retires and stops W, and its final take closes S1 a
   second time at count 1: invariant 5's recorded residual (SPEC-108).

Run: PYTHONPATH=src python spec108_residual_no_write.py   (it takes no argument; one is ignored)

Exit: 2 when a premise fails (checked first, holding on both trees); then 3 when S1 is written
after its last close, or written and never closed; then 1 when S1 is closed twice at one write
count, which is what ``main`` and SPEC-108's tree do; else 0. The wrapper passes SPEC-116's
``only=`` keyword through. Since SPEC-119 the change records a withheld arm of S1, which the final
take settles without closing S1 again, so the probe exits 0; at ``11508cdd`` it exits 1.
"""

from __future__ import annotations

import threading

import log_foundry
from log_foundry import _lifecycle
from log_foundry import api as api_mod
from log_foundry import worker as worker_mod

WAIT = 10.0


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

real_ensure = api_mod._ensure_sink
real_await = _lifecycle._await_swap_decisions
real_open = _lifecycle.open_command_swap
real_close_owed = _lifecycle._close_owed
real_retarget = worker_mod.Worker.retarget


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


api_mod._ensure_sink = ensure_sink
_lifecycle._await_swap_decisions = await_swaps
_lifecycle.open_command_swap = open_swap
_lifecycle._close_owed = close_owed
worker_mod.Worker.retarget = retarget


@log_foundry.trace
def spanned() -> None:
    log_foundry.info("in a span")


def run(target, name):  # type: ignore[no-untyped-def]
    thread = threading.Thread(target=target, name=name, daemon=True)
    thread.start()
    return thread


def choreography(s0: Sink, s1: Sink) -> None:
    log_foundry.configure(service="probe", sink=s1)
    stale = run(lambda: log_foundry.info("stale orphan"), "stale-O")
    need(stale_read.wait(WAIT), "the stale log never read S1")
    log_foundry.configure(service="probe", sink=s0)
    stale_go.set()
    stale.join(WAIT)
    need(_lifecycle.owes_close(s1) and s1.writes == 1, "the stale log did not arm and write S1")
    stop_a = run(lambda: log_foundry.shutdown(timeout=5.0), "stop-A")
    need(a_entered.wait(WAIT), "stop-A never reached its wait")
    change_c = run(lambda: log_foundry.configure(service="probe", sink=s1), "change-C")
    need(c_published.wait(WAIT), "change-C never published its change")
    a_go.set()
    need(a_first_done.wait(WAIT), "stop-A never finished its first take")
    need(s1.closes, "stop-A's first take did not close S1")
    run(spanned, "span-1").join(WAIT)
    need(s0.worker_wrote.wait(WAIT), "no worker built after the first take wrote S0")
    c_go.set()
    change_c.join(WAIT)
    need(not change_c.is_alive(), "change-C did not return")
    need(stop_a.is_alive(), "stop-A left its hold after its first take before change-C decided")
    a_finally_go.set()
    stop_a.join(WAIT)
    need(not stop_a.is_alive(), "stop-A did not return")
    log_foundry.shutdown(timeout=5.0)


def main() -> int:
    s0, s1 = Sink("S0"), Sink("S1")
    try:
        choreography(s0, s1)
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
    print(f"verdicts={verdicts} first take saw a worker: {first_take_worker}")
    print(f"withheld={withheld} withheld_saw={saw!r}")
    print(f"S1 closes {s1.closes} writes {s1.writes}")
    premises = [
        first_take_worker == [None],
        len(verdicts) == 1 and verdicts[0][0] == "fenced" and verdicts[0][1] is s0,
        withheld is True,
        saw == "n/a" or saw is None,
    ]
    if not all(premises):
        print(f"RESULT: PREMISE FAILED: {premises}")
        return 2
    counts = [count for count, _ in s1.closes]
    if not counts or counts[-1] < s1.writes:
        print("RESULT: S1 WRITTEN AFTER ITS LAST CLOSE, or never closed")
        return 3
    if any(first == second for first, second in zip(counts, counts[1:])):
        print(f"RESULT: S1 CLOSED TWICE AT ONE WRITE COUNT {counts}: the recorded residual")
        return 1
    print(f"RESULT: S1 closed at {counts}, after its last write")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
