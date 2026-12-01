"""SPEC-114 P3 (§12 #25, the backlog tail), written on 2026-11-30 against b52cd38e; a wrapper: optionally cap Worker._set_target by the sink's publish_timeout, then run spec090 probe.

Usage: python spec114_p3_backlog.py <mode: base|a|b> <ack> <spans> <publish_timeout>
  a: target additionally capped at rate * publish_timeout / 2
  b: target additionally capped at rate * (max_retries + 1) * publish_timeout / 2
  rate = events / elapsed, as _set_target computes it; publish_timeout read off self.sink.
Prints the probe's lines plus a P3 line with the targets set.
"""
import json, os, runpy, sys
from log_foundry.worker import Worker
MODE = sys.argv[1]
sys.argv = [sys.argv[0]] + sys.argv[2:]
orig = Worker._set_target
targets = []
def _set_target(self, events, elapsed, *, failed, generation):
    orig(self, events, elapsed, failed=failed, generation=generation)
    if MODE != "base" and self._target > 0 and elapsed > 0:
        pt = getattr(self.sink, "publish_timeout", None)
        if isinstance(pt, (int, float)) and pt > 0:
            rate = events / elapsed
            mult = 1 if MODE == "a" else (max(self.max_retries, 0) + 1)
            self._target = min(self._target, rate * mult * pt / 2)
    targets.append(round(self._target, 1))
Worker._set_target = _set_target
try:
    runpy.run_path(os.path.join(os.path.dirname(__file__), "spec090_nats_ack_backlog.py"), run_name="__main__")
finally:
    print("P3 " + json.dumps({"mode": MODE, "targets": targets}))
