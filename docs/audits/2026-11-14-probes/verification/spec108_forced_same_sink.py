"""SPEC-108: forces the same-sink sub-path, a retarget answering fenced at once on the worker's sink.

Written for SPEC-108 from the investigation's ``forced_shape_a.py``, with that probe's log made
outside a span taken out (the form SPEC-108's *Evidence* measured). The order:

1. ``shutdown()`` A enters with no live worker, so its entry snapshot holds no sink change.
2. ``configure(sink=S1)`` C publishes its change and writes the config, and is held there.
3. A traced call builds a worker W during A (a late worker) on S1 itself, which arms S1.
4. C's retarget finds W already on S1 and answers ``fenced`` at once; C is held inside it.
5. A retires and stops W, takes S1 (marking C withheld, seeing W retired) and closes it.
6. C decides. ``main`` arms S1 again, so a later ``shutdown()`` closes it a second time at the same
   write count; SPEC-108's keyed withhold arms nothing.

``control`` releases C before A, the order in which nothing should repeat.

Run: PYTHONPATH=src python spec108_forced_same_sink.py [control]

Exit: 2 when a premise fails (checked first; every premise holds on ``main`` and on SPEC-108's tree
alike). One premise orders the stop's take before the change's decision: S1's closes, read as the
change leaves the offer inside its retarget for its decision, are one forced and none in
``control``, and S1's first close is stop-A's; then 3 when S1 is written after its last close, or written and never closed; then 1 when
S1 is closed twice at one write count; else 0.
"""

from __future__ import annotations

import sys
import threading

import log_foundry
from log_foundry import _lifecycle
from log_foundry import worker as worker_mod

CONTROL = len(sys.argv) > 1 and sys.argv[1] == "control"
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


a_entered, a_go = threading.Event(), threading.Event()
c_before_swap, c_swap_go = threading.Event(), threading.Event()
c_in_window, c_go = threading.Event(), threading.Event()
snapshot: list[int] = []
verdicts: list[tuple[str, object]] = []
published: list[object] = []
owed_at_return: list[bool] = []
closed_at_decide: list[int] = []
watched: list[Sink] = []

real_await = _lifecycle._await_swap_decisions
real_swap = _lifecycle._swap_sink
real_offer = _lifecycle.offer_once
real_open = _lifecycle.open_command_swap
real_retarget = worker_mod.Worker.retarget
in_retarget = threading.local()


def await_swaps(op, swaps):  # type: ignore[no-untyped-def]
    if threading.current_thread().name == "stop-A" and not a_entered.is_set():
        snapshot.append(len(swaps))
        a_entered.set()
        a_go.wait(WAIT * 3)
    return real_await(op, swaps)


def swap_sink(new_sink, timeout=_lifecycle.DEFAULT_SWAP_TIMEOUT):  # type: ignore[no-untyped-def]
    if threading.current_thread().name == "change-C" and not c_before_swap.is_set():
        c_before_swap.set()
        c_swap_go.wait(WAIT * 3)
    return real_swap(new_sink, timeout)


def offer_once(sink, *rest):  # type: ignore[no-untyped-def]
    result = real_offer(sink, *rest)
    if getattr(in_retarget, "on", False) and not c_in_window.is_set():
        c_in_window.set()
        c_go.wait(WAIT * 3)
        closed_at_decide.append(len(watched[0].closes))
    return result


def open_swap(budget, installing, change):  # type: ignore[no-untyped-def]
    op = real_open(budget, installing, change)
    if threading.current_thread().name == "change-C":
        published.append(op)
    return op


def retarget(self, new_sink, deadline=None):  # type: ignore[no-untyped-def]
    in_retarget.on = True
    try:
        outcome = real_retarget(self, new_sink, deadline)
    finally:
        in_retarget.on = False
    verdicts.append((outcome.verdict, outcome.previous))
    return outcome


_lifecycle._await_swap_decisions = await_swaps
_lifecycle._swap_sink = swap_sink
_lifecycle.offer_once = offer_once
_lifecycle.open_command_swap = open_swap
worker_mod.Worker.retarget = retarget


@log_foundry.trace
def spanned() -> None:
    log_foundry.info("in a span")


def run(target, name):  # type: ignore[no-untyped-def]
    thread = threading.Thread(target=target, name=name, daemon=True)
    thread.start()
    return thread


def change(s1: Sink) -> None:
    log_foundry.configure(service="probe", sink=s1)
    owed_at_return.append(_lifecycle.owes_close(s1))


def choreography(s0: Sink, s1: Sink) -> None:
    log_foundry.configure(service="probe", sink=s0)
    stop_a = run(lambda: log_foundry.shutdown(timeout=5.0), "stop-A")
    need(a_entered.wait(WAIT), "stop-A never reached its wait")
    change_c = run(lambda: change(s1), "change-C")
    need(c_before_swap.wait(WAIT), "change-C never reached its swap")
    run(spanned, "span-T").join(WAIT)
    need(s1.worker_wrote.wait(WAIT), "no worker built during stop-A wrote S1")
    c_swap_go.set()
    if CONTROL:
        c_go.set()
        change_c.join(WAIT)
        a_go.set()
        stop_a.join(WAIT)
    else:
        need(c_in_window.wait(WAIT), "change-C never reached the offer inside its retarget")
        a_go.set()
        stop_a.join(WAIT)
        c_go.set()
        change_c.join(WAIT)
    need(not stop_a.is_alive() and not change_c.is_alive(), "a thread did not return")
    log_foundry.shutdown(timeout=5.0)


def main() -> int:
    s0, s1 = Sink("S0"), Sink("S1")
    watched.append(s1)
    try:
        choreography(s0, s1)
    except Premise as exc:
        for event in (a_go, c_swap_go, c_go):
            event.set()
        print(f"log_foundry.__file__={log_foundry.__file__}")
        print(f"RESULT: PREMISE FAILED: {exc}")
        return 2
    op = published[0] if published else None
    withheld = getattr(op, "withheld", None)
    saw = getattr(op, "withheld_saw", "n/a")
    worker = _lifecycle._state.worker_exists()
    print(f"log_foundry.__file__={log_foundry.__file__}")
    print(f"mode={'control' if CONTROL else 'forced'} snapshot={snapshot} verdicts={verdicts}")
    print(f"withheld={withheld} withheld_saw is W: {saw is worker} (n/a before SPEC-108: {saw == 'n/a'})")
    print(f"owes_close(S1) when configure() returned: {owed_at_return}")
    print(f"S1's closes as change-C went on to decide: {closed_at_decide}")
    print(f"S1 closes {s1.closes} writes {s1.writes}")
    premises = [
        snapshot == [0],
        len(verdicts) == 1 and verdicts[0][0] == "fenced" and verdicts[0][1] is s1,
        withheld is (not CONTROL),
        saw == "n/a" or CONTROL or saw is worker,
        closed_at_decide == [0 if CONTROL else 1],
        bool(s1.closes) and s1.closes[0][1] == "stop-A",
    ]
    if not all(premises):
        print(f"RESULT: PREMISE FAILED: {premises}")
        return 2
    counts = [count for count, _ in s1.closes]
    if not counts or counts[-1] < s1.writes:
        print("RESULT: S1 WRITTEN AFTER ITS LAST CLOSE, or never closed")
        return 3
    if any(first == second for first, second in zip(counts, counts[1:])):
        print(f"RESULT: S1 CLOSED TWICE AT ONE WRITE COUNT {counts}")
        return 1
    print(f"RESULT: S1 closed at {counts}, after its last write")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
