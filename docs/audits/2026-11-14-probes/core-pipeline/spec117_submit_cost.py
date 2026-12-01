"""SPEC-117 FR-002: what the submit path costs per submission, on two trees, interleaved.

``sample`` (run with ``PYTHONPATH=<tree>/src``) builds a ``Worker`` whose sink parks its first
emit, so the drain thread consumes nothing while the loop runs, and times
``worker.submit(events)`` followed by ``worker._queue.get_nowait()``, so the queue never grows, on
the thread's CPU clock: the minimum of 30 runs of 20,000 iterations, per iteration, with the empty
loop subtracted. It prints one number, in nanoseconds. ``compare <base-src> <head-src> [n]`` runs
``sample`` in a fresh interpreter per sample, alternating the two trees ``n`` times (21 by
default), and prints both medians, their difference and ``sys.version``.
Run: python spec117_submit_cost.py compare <base>/src <head>/src
"""

import os
import statistics
import subprocess
import sys
import threading
import time

LOOP = 20_000
RUNS = 30


def _empty() -> float:
    start = time.thread_time_ns()
    for _ in range(LOOP):
        pass
    return (time.thread_time_ns() - start) / LOOP


def sample() -> None:
    from log_foundry.worker import Worker

    entered, release = threading.Event(), threading.Event()

    class Parked:
        def emit(self, batch: list[dict[str, object]]) -> None:
            entered.set()
            release.wait(60)

        def close(self) -> None:
            pass

    worker = Worker(Parked(), batch_size=1, flush_interval=60.0, max_queue=LOOP * 4)  # type: ignore[arg-type]
    worker.submit([{"message": "park"}])
    entered.wait(5)
    events: list[dict[str, object]] = [{"message": "x"}]
    submit, take = worker.submit, worker._queue.get_nowait
    best = float("inf")
    for _ in range(RUNS):
        start = time.thread_time_ns()
        for _ in range(LOOP):
            submit(events)
            take()
        best = min(best, (time.thread_time_ns() - start) / LOOP - _empty())
    release.set()
    print(f"{best:.1f}")


def compare(base: str, head: str, n: int) -> None:
    samples: dict[str, list[float]] = {"base": [], "head": []}
    for _ in range(n):
        for name, src in (("base", base), ("head", head)):
            env = {**os.environ, "PYTHONPATH": src}
            out = subprocess.run(  # noqa: S603
                [sys.executable, __file__, "sample"],
                env=env,
                capture_output=True,
                text=True,
                check=True,
                timeout=300,
            )
            samples[name].append(float(out.stdout.strip().splitlines()[-1]))
    base_median = statistics.median(samples["base"])
    head_median = statistics.median(samples["head"])
    print(
        f"base median {base_median:.1f} ns, head median {head_median:.1f} ns, "
        f"head - base {head_median - base_median:+.1f} ns, n={n} each"
    )
    print(sys.version.replace("\n", " "))


if __name__ == "__main__":
    if sys.argv[1] == "sample":
        sample()
    else:
        compare(sys.argv[2], sys.argv[3], int(sys.argv[4]) if len(sys.argv) > 4 else 21)
