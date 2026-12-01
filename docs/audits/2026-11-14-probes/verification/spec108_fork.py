"""SPEC-108: a no-worker stop continuing in a forked child takes while the child's worker is live.

Written for SPEC-108 from its execution review's ``p_fork.py``. In the parent:
``configure(sink=S0)``; ``shutdown()`` A on the main thread enters with no worker; a traced call
builds a late worker W during A; A's thread then forks (the hook stands in for a signal handler
or a sink's own code on A's thread forking). In the child, where A continues on its only thread
and ``_stops_running`` and ``_late_worker`` were cleared:

1. ``configure(sink=S1)`` C on a child thread reads the live W and is held before its retarget.
2. A log with no span writes S1 and arms it.
3. A's first take: W exists, but A's operation is not in the child's ``_stops_running``, so the
   take does not decline. S1 is not in W's held set, so it takes S1, marks C withheld (seeing W
   unretired) and closes S1.
4. C is released: W was never retired in the child, so the retarget reassigns, ``fenced``.
5. A traced call: W writes S1, after its close.
6. The child exits normally, so its exit drain retires and stops W and takes what is owed.

The key must keep C's arm, since the take saw W unretired: SPEC-108 and ``main`` close S1 after
W's write; a key on the worker's mere existence drops the arm and leaves S1 written after its last
close. The child's ``atexit`` reporter, registered before the library's handler and so run after
it, writes the outcome to a file the parent reads. The parent waits for the child with a bound and
kills it past that bound.

Run: PYTHONPATH=src python spec108_fork.py [result-file]

Exit (the parent's): 2 when a premise fails (checked first; ``withheld_saw`` is read only where
the attribute exists; one premise is that the change's retarget began only after A's take); then 3 when S1 is written after its last close, or written and never
closed; then 1 when S1 is closed twice at one write count; else 0. The wrapper passes SPEC-116's
``only=`` keyword through. It exits 0 at ``11508cdd`` and on SPEC-119's tree alike.
"""

from __future__ import annotations

import atexit
import os
import signal
import sys
import tempfile
import threading
import time

import log_foundry
from log_foundry import _lifecycle
from log_foundry import worker as worker_mod

WAIT = 10.0
CHILD_BOUND = 60.0
PARENT = os.getpid()
RESULT = sys.argv[1] if len(sys.argv) > 1 else os.path.join(tempfile.mkdtemp(), "fork-result")


class Sink:
    """Counts writes and records closes."""

    def __init__(self, name: str) -> None:
        self.name = name
        self.writes = 0
        self.closes: list[int] = []
        self.worker_wrote = threading.Event()
        self._lock = threading.Lock()

    def emit(self, batch: list[dict[str, object]]) -> None:
        with self._lock:
            self.writes += 1
        if threading.current_thread().name.startswith("log-foundry-worker"):
            self.worker_wrote.set()

    def close(self) -> None:
        with self._lock:
            self.closes.append(self.writes)


s0, s1 = Sink("S0"), Sink("S1")
notes: list[str] = []
verdicts: list[str] = []
published: list[object] = []
take_saw_live: list[bool] = []
retarget_after_take: list[bool] = []
c_held, c_go = threading.Event(), threading.Event()
forked: list[int] = []


def report() -> None:
    """Writes the child's outcome once its exit drain has run."""
    if os.getpid() == PARENT:
        return
    op = published[0] if published else None
    saw = getattr(op, "withheld_saw", "n/a")
    premises = [
        verdicts == ["fenced"],
        getattr(op, "withheld", None) is True,
        take_saw_live == [True],
        saw == "n/a" or saw is None,
        s1.worker_wrote.is_set(),
        retarget_after_take == [True],
    ]
    counts = s1.closes
    if not all(premises):
        code = 2
    elif not counts or counts[-1] < s1.writes:
        code = 3
    elif any(a == b for a, b in zip(counts, counts[1:])):
        code = 1
    else:
        code = 0
    with open(RESULT, "w") as fh:
        fh.write(
            f"{code}\nRESULT: exit {code}\nfile={log_foundry.__file__}\npremises={premises} verdicts={verdicts} "
            f"withheld_saw={saw!r} take saw W live={take_saw_live}\nnotes={notes}\n"
            f"S0 closes={s0.closes} writes={s0.writes}\nS1 closes={s1.closes} writes={s1.writes}\n"
        )


atexit.register(report)

real_await = _lifecycle._await_swap_decisions
real_close_owed = _lifecycle._close_owed
real_retarget = worker_mod.Worker.retarget
real_open = _lifecycle.open_command_swap


@log_foundry.trace
def spanned() -> None:
    log_foundry.info("in a span")


def run(target, name):  # type: ignore[no-untyped-def]
    thread = threading.Thread(target=target, name=name, daemon=True)
    thread.start()
    return thread


def reap(pid: int) -> int | None:
    """Waits for the child up to ``CHILD_BOUND`` seconds, then kills it; its status or ``None``."""
    end = time.monotonic() + CHILD_BOUND
    while time.monotonic() < end:
        done, status = os.waitpid(pid, os.WNOHANG)
        if done:
            return status
        time.sleep(0.01)
    os.kill(pid, signal.SIGKILL)
    os.waitpid(pid, 0)
    return None


def await_swaps(op, swaps):  # type: ignore[no-untyped-def]
    if threading.current_thread() is threading.main_thread() and not forked:
        forked.append(1)
        run(spanned, "span-1").join(WAIT)
        notes.append(f"late worker built in the parent: {s0.worker_wrote.wait(WAIT)}")
        pid = os.fork()
        if pid:
            notes.append(f"child status {reap(pid)}")
        else:
            run(lambda: log_foundry.configure(service="probe", sink=s1), "change-C")
            if not c_held.wait(WAIT):
                notes.append("change-C was never held before its retarget")
            run(lambda: log_foundry.info("orphan"), "orphan-O").join(WAIT)
    return real_await(op, swaps)


def close_owed(op=None, *, bystander_wait=True, only=None):  # type: ignore[no-untyped-def]
    child_main = os.getpid() != PARENT and threading.current_thread() is threading.main_thread()
    if child_main and not take_saw_live:
        take_saw_live.append(_lifecycle._state.live_worker() is not None)
    result = real_close_owed(op, bystander_wait=bystander_wait, only=only)
    if child_main and not c_go.is_set():
        c_go.set()
        for thread in threading.enumerate():
            if thread.name == "change-C":
                thread.join(WAIT)
        run(spanned, "span-2").join(WAIT)
        notes.append(f"W wrote S1 after the take: {s1.worker_wrote.wait(WAIT)}")
    return result


def retarget(self, new_sink, deadline=None):  # type: ignore[no-untyped-def]
    if threading.current_thread().name == "change-C":
        c_held.set()
        c_go.wait(WAIT * 3)
        retarget_after_take.append(bool(take_saw_live))
        outcome = real_retarget(self, new_sink, deadline)
        verdicts.append(outcome.verdict)
        return outcome
    return real_retarget(self, new_sink, deadline)


def open_swap(budget, installing, change):  # type: ignore[no-untyped-def]
    op = real_open(budget, installing, change)
    if threading.current_thread().name == "change-C":
        published.append(op)
    return op


_lifecycle._await_swap_decisions = await_swaps
_lifecycle._close_owed = close_owed
worker_mod.Worker.retarget = retarget
_lifecycle.open_command_swap = open_swap


def main() -> int:
    log_foundry.configure(service="probe", sink=s0)
    log_foundry.shutdown(timeout=5.0)
    if os.getpid() != PARENT:
        return 0
    print(f"parent log_foundry.__file__={log_foundry.__file__} notes={notes}")
    try:
        with open(RESULT) as fh:
            text = fh.read()
    except OSError:
        print("RESULT: PREMISE FAILED: the child wrote no result")
        return 2
    print(text)
    return int(text.split("\n", 1)[0])


if __name__ == "__main__":
    raise SystemExit(main())
