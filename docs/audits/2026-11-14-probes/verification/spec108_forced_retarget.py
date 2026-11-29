"""SPEC-108: forces the order the nightly soak met, a fenced retarget a stop's take overtook.

Written for SPEC-108 from the investigation's ``forced_shape_a_retarget.py`` (the soak's item
``[http-seed53526]``, run 46081483295). The order:

1. ``shutdown()`` A enters with no live worker, so its entry snapshot holds no sink change.
2. A traced call on another thread builds a worker W during A (a late worker), on sink S0.
3. ``configure(sink=S1)`` C starts after A's entry and retargets W from S0 to S1 (a reassign).
4. A log with no span writes S1 and arms it, as its writer.
5. A second traced call's events are being written to S1 by W when C's fence flush is queued.
6. A retires and stops W, which drains into S1 and answers the fence; A's last take takes S1,
   marks C withheld (seeing W retired) and closes S1.
7. C decides. ``main`` arms S1 again, so a later ``shutdown()`` closes it a second time at the same
   write count; SPEC-108's keyed withhold arms nothing.

``control`` lets C decide before A's last take, the order in which nothing should repeat.

Run: PYTHONPATH=src python spec108_forced_retarget.py [control]

Exit: 2 when a premise fails (checked first, and every premise holds on ``main`` and on SPEC-108's
tree alike, so a broken choreography cannot read as a defect). One premise orders the stop's last
take before the change's decision: S1's closes, read as the change is released into its decision,
are one forced and none in ``control``. ``withheld`` alone cannot order it, since a take that lands
just after a decision the change made while still in ``_swaps_running`` marks it too. Two more hold
the order: the fence marker is queued while the worker is inside S1, and S1's first close is
stop-A's; then 3 when S1 is written after its
last close, or written and never closed; then 1 when S1 is closed twice at one write count; else 0.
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
    """Counts writes, records closes, and can hold the worker inside ``emit``."""

    def __init__(self, name: str) -> None:
        self.name = name
        self.writes = 0
        self.closes: list[tuple[int, str]] = []
        self.writers: list[str] = []
        self.gate: threading.Event | None = None
        self.worker_inside = threading.Event()
        self.worker_wrote = threading.Event()
        self._lock = threading.Lock()

    def emit(self, batch: list[dict[str, object]]) -> None:
        name = threading.current_thread().name
        with self._lock:
            self.writes += 1
            self.writers.append(name)
        if name.startswith("log-foundry-worker"):
            self.worker_wrote.set()
            if self.gate is not None:
                self.worker_inside.set()
                self.gate.wait(WAIT)

    def close(self) -> None:
        with self._lock:
            self.closes.append((self.writes, threading.current_thread().name))


class Premise(Exception):
    """A step of the choreography did not happen."""


def need(ok: object, what: str) -> None:
    if not ok:
        raise Premise(what)


a_entered, a_go = threading.Event(), threading.Event()
c_reassigned, c_fence_go = threading.Event(), threading.Event()
fence_queued = threading.Event()
c_returned, c_decide_go = threading.Event(), threading.Event()
gate = threading.Event()
snapshot: list[int] = []
verdicts: list[tuple[str, object]] = []
published: list[object] = []
owed_at_return: list[bool] = []
closed_at_decide: list[int] = []
fence_behind_write: list[bool] = []
watched: list[Sink] = []

real_await = _lifecycle._await_swap_decisions
real_offer = _lifecycle.offer_once
real_open = _lifecycle.open_command_swap
real_retarget = worker_mod.Worker.retarget
real_stop = worker_mod.Worker.stop
real_put = worker_mod.Worker._put_marker
in_retarget = threading.local()


def await_swaps(op, swaps):  # type: ignore[no-untyped-def]
    if threading.current_thread().name == "stop-A" and not a_entered.is_set():
        snapshot.append(len(swaps))
        a_entered.set()
        a_go.wait(WAIT * 3)
    return real_await(op, swaps)


def offer_once(sink, *rest):  # type: ignore[no-untyped-def]
    result = real_offer(sink, *rest)
    if getattr(in_retarget, "on", False) and not c_reassigned.is_set():
        c_reassigned.set()
        c_fence_go.wait(WAIT * 3)
    return result


def put_marker(self, marker, deadline):  # type: ignore[no-untyped-def]
    result = real_put(self, marker, deadline)
    if threading.current_thread().name == "change-C" and c_reassigned.is_set():
        if not fence_queued.is_set():
            fence_behind_write.append(watched[0].worker_inside.is_set())
        fence_queued.set()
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
    c_returned.set()
    c_decide_go.wait(WAIT * 3)
    closed_at_decide.append(len(watched[0].closes))
    return outcome


def stop(self, *args, **kwargs):  # type: ignore[no-untyped-def]
    if threading.current_thread().name == "stop-A":
        gate.set()
    return real_stop(self, *args, **kwargs)


_lifecycle._await_swap_decisions = await_swaps
_lifecycle.offer_once = offer_once
_lifecycle.open_command_swap = open_swap
worker_mod.Worker.retarget = retarget
worker_mod.Worker.stop = stop
worker_mod.Worker._put_marker = put_marker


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
    run(spanned, "span-1").join(WAIT)
    need(s0.worker_wrote.wait(WAIT), "no worker built during stop-A wrote S0")
    change_c = run(lambda: change(s1), "change-C")
    need(c_reassigned.wait(WAIT), "change-C never reassigned the worker")
    run(lambda: log_foundry.info("orphan"), "orphan-O").join(WAIT)
    run(spanned, "span-2").join(WAIT)
    need(s1.worker_inside.wait(WAIT), "the worker never entered S1")
    c_fence_go.set()
    need(fence_queued.wait(WAIT), "change-C's fence marker was never queued")
    if CONTROL:
        gate.set()
        need(c_returned.wait(WAIT), "change-C's retarget never returned")
        c_decide_go.set()
        change_c.join(WAIT)
        a_go.set()
        stop_a.join(WAIT)
    else:
        a_go.set()
        stop_a.join(WAIT)
        need(c_returned.wait(WAIT), "change-C's retarget never returned")
        c_decide_go.set()
        change_c.join(WAIT)
    need(not stop_a.is_alive() and not change_c.is_alive(), "a thread did not return")
    log_foundry.shutdown(timeout=5.0)


def main() -> int:
    s0, s1 = Sink("S0"), Sink("S1")
    s1.gate = gate
    watched.append(s1)
    try:
        choreography(s0, s1)
    except Premise as exc:
        for event in (a_go, c_fence_go, c_decide_go, gate):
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
    print(f"the fence marker was queued behind the worker's write to S1: {fence_behind_write}")
    print(f"S0 closes {s0.closes} writes {s0.writes}")
    print(f"S1 closes {s1.closes} writes {s1.writes} writers {s1.writers}")
    premises = [
        snapshot == [0],
        len(verdicts) == 1 and verdicts[0][0] == "fenced" and verdicts[0][1] is s0,
        withheld is (not CONTROL),
        saw == "n/a" or CONTROL or saw is worker,
        closed_at_decide == [0 if CONTROL else 1],
        fence_behind_write == [True],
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
