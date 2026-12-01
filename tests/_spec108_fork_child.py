"""SPEC-108 FR-002's forked-child order, run in a fresh interpreter by the test that reads it.

Run as ``python _spec108_fork_child.py <result-file>``. In this process: ``configure(sink=S0)``; a
``shutdown()`` A on the main thread enters with no worker; a traced call builds a late worker W
during A; A's thread then forks. In the child, where A continues on its only thread and
``_stops_running`` and ``_late_worker`` were cleared: a change to S1 on a child thread reads the
live W and is held before its retarget; a log with no span writes S1 and arms it; A's first take
does not decline (A is not in the child's ``_stops_running``), takes S1 while W is unretired and
marks the change; the change, released, reassigns W (``fenced``); a traced call makes W write S1;
and the child exits normally, so its exit drain closes what is owed. An ``atexit`` reporter
registered before the library's handler, and so run after it, writes one JSON object to the
result file: S1's closes and writes, whether S1 is still owed, which tree ran, and the premises.

The child is reaped with a bound, polled with ``WNOHANG`` and killed past it, so a child stuck in
its exit drain fails the test rather than hanging it. Its order was measured on macOS only.
"""

from __future__ import annotations

import atexit
import json
import os
import signal
import sys
import threading
import time

RESULT = sys.argv[1]
WAIT = 10.0
CHILD_BOUND = 60.0
PARENT = os.getpid()


class Sink:
    """Counts writes and records each close at the count it saw."""

    def __init__(self, name: str) -> None:
        self.name = name
        self.writes = 0
        self.closes: list[int] = []
        self.worker_wrote = threading.Event()
        self._lock = threading.Lock()

    def emit(self, batch: list[dict[str, object]]) -> None:
        """Counts one write, and notes the worker's."""
        with self._lock:
            self.writes += 1
        if threading.current_thread().name.startswith("log-foundry-worker"):
            self.worker_wrote.set()

    def close(self) -> None:
        """Records the close at the write count."""
        with self._lock:
            self.closes.append(self.writes)


s0, s1 = Sink("S0"), Sink("S1")
verdicts: list[str] = []
published: list[object] = []
take_saw_live: list[bool] = []
notes: list[str] = []
c_held, c_go = threading.Event(), threading.Event()
forked: list[int] = []


def _report() -> None:
    """Writes the child's outcome once its exit drain has run; nothing in the parent."""
    if os.getpid() == PARENT:
        return
    from log_foundry import _lifecycle

    op = published[0] if published else None
    report = {
        "file": log_foundry.__file__,
        "S1 closes": s1.closes,
        "S1 writes": s1.writes,
        "S1 owed": _lifecycle.owes_close(s1),
        "premises": {
            "verdicts": verdicts,
            "withheld": getattr(op, "withheld", None),
            "the take saw the worker unretired": take_saw_live,
            "withheld_saw is None": getattr(op, "withheld_saw", None) is None,
            "the worker wrote S1": s1.worker_wrote.is_set(),
        },
        "notes": notes,
    }
    text = json.dumps(report)
    with open(RESULT, "w", encoding="utf-8") as fh:
        fh.write(text)


atexit.register(_report)

import log_foundry  # noqa: E402
from log_foundry import _lifecycle  # noqa: E402
from log_foundry import worker as worker_mod  # noqa: E402

real_await = _lifecycle._await_swap_decisions
real_close_owed = _lifecycle._close_owed
real_retarget = worker_mod.Worker.retarget
real_open = _lifecycle.open_command_swap


@log_foundry.trace
def _spanned() -> None:
    log_foundry.info("in a span")


def _run(target: object, name: str) -> threading.Thread:
    thread = threading.Thread(target=target, name=name, daemon=True)  # type: ignore[arg-type]
    thread.start()
    return thread


def _reap(pid: int) -> str:
    """Waits for the child up to ``CHILD_BOUND`` seconds, polling, then kills it."""
    end = time.monotonic() + CHILD_BOUND
    while time.monotonic() < end:
        done, status = os.waitpid(pid, os.WNOHANG)
        if done:
            return f"status {status}"
        time.sleep(0.01)
    os.kill(pid, signal.SIGKILL)
    os.waitpid(pid, 0)
    return "killed past its bound"


def _await_swaps(op: object, swaps: object) -> object:
    if threading.current_thread() is threading.main_thread() and not forked:
        forked.append(1)
        _run(_spanned, "span-1").join(WAIT)
        notes.append(f"a late worker wrote S0 in the parent: {s0.worker_wrote.wait(WAIT)}")
        pid = os.fork()
        if pid:
            notes.append(_reap(pid))
        else:
            _run(lambda: log_foundry.configure(service="fork", sink=s1), "change-C")
            notes.append(f"the change was held: {c_held.wait(WAIT)}")
            _run(lambda: log_foundry.info("orphan"), "orphan-O").join(WAIT)
    return real_await(op, swaps)  # type: ignore[arg-type]


def _close_owed(
    op: object = None, *, bystander_wait: bool = True, only: frozenset[int] | None = None
) -> object:
    child_main = os.getpid() != PARENT and threading.current_thread() is threading.main_thread()
    if child_main and not take_saw_live:
        take_saw_live.append(_lifecycle._state.live_worker() is not None)
    result = real_close_owed(op, bystander_wait=bystander_wait, only=only)  # type: ignore[arg-type]
    if child_main and not c_go.is_set():
        c_go.set()
        for thread in threading.enumerate():
            if thread.name == "change-C":
                thread.join(WAIT)
        _run(_spanned, "span-2").join(WAIT)
        notes.append(f"W wrote S1 after the take: {s1.worker_wrote.wait(WAIT)}")
    return result


def _retarget(self: object, new_sink: object, deadline: float | None = None) -> object:
    if threading.current_thread().name == "change-C":
        c_held.set()
        c_go.wait(WAIT * 3)
        outcome = real_retarget(self, new_sink, deadline)  # type: ignore[arg-type]
        verdicts.append(outcome.verdict)
        return outcome
    return real_retarget(self, new_sink, deadline)  # type: ignore[arg-type]


def _open_swap(budget: float | None, installing: object, change: object) -> object:
    op = real_open(budget, installing, change)  # type: ignore[arg-type]
    if threading.current_thread().name == "change-C":
        published.append(op)
    return op


_lifecycle._await_swap_decisions = _await_swaps  # type: ignore[assignment]
_lifecycle._close_owed = _close_owed  # type: ignore[assignment]
worker_mod.Worker.retarget = _retarget  # type: ignore[assignment,method-assign]
_lifecycle.open_command_swap = _open_swap  # type: ignore[assignment]

log_foundry.configure(service="fork", sink=s0)
log_foundry.shutdown(timeout=5.0)
