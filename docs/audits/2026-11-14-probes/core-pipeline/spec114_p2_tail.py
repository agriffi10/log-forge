"""SPEC-114 P2 (§12 #28, the MultiSink tail), written on 2026-11-30 against b52cd38e; a wrapper: optionally give NATSSink.emit up to K further no-wait rounds for an unattempted tail.

Usage: python spec114_p2_tail.py <K or -1 for unpatched> <wrap> <phase> <stall>
Patch (K >= 0): NATSSink.emit calls _engine._run directly with sink_retries=K, worker_retries=0,
the sink's stop signal, a deliver wrapper and a decline predicate. The deliver wrapper runs the
real NATSSink.deliver and, when the round published something (any outcome other than
RETRYABLE) and left a RETRYABLE tail, records it; every verdict is re-issued with retry_after=1e-6 (a 0.0 hint reads as no hint and falls back to the 0.1 s backoff) so the engine's
wait before the next round is zero. The decline predicate ends the run before any further round
when the previous round published nothing (every outcome RETRYABLE: a refusal, or nothing
landed), so a stalled first round still raises after one round as today. Failure handling copies
emit_via_deliver (raise refused / raise_on_failure / SinkDeliveryError).
"""
import json, os, runpy, statistics, sys, time
from log_foundry.sinks import _engine
from log_foundry.sinks.base import SinkDeliveryError
from log_foundry.sinks.nats import NATSSink
from log_foundry.sinks.verdict import Outcome, Verdict

K = int(sys.argv[1])
sys.argv = [sys.argv[0]] + sys.argv[2:]
st = {"emits": [], "rounds_per_emit": [], "extra_rounds": 0, "waits": []}
orig_emit = NATSSink.emit

if K >= 0:
    def emit(self, batch):
        events = list(batch)
        if not events:
            return
        last = {"published": False}
        rounds = [0]
        def deliver(b):
            rounds[0] += 1
            v = self.deliver(b)
            outs = tuple(v.outcomes)
            pub = any(o is not Outcome.RETRYABLE for o in outs)
            last["published"] = pub
            if pub and any(o is Outcome.RETRYABLE for o in outs):
                last["t"] = time.monotonic()
            return Verdict(outcomes=outs, retry_after=1e-6)
        def decline(longest):
            if "t" in last:
                st["waits"].append(round(time.monotonic() - last.pop("t"), 4))
            return not last["published"]
        t0 = time.monotonic()
        try:
            d = _engine._run(self, deliver, self.log_foundry_counters, events, sink_retries=K,
                             worker_retries=0, stop=_engine.stop_signal_of(self), decline=decline)
        finally:
            st["emits"].append(time.monotonic() - t0); st["rounds_per_emit"].append(rounds[0])
        if d.failed:
            if d.refused is not None:
                raise d.refused
            if d.raise_on_failure is not None:
                raise d.raise_on_failure
            raise SinkDeliveryError(f"delivered none of {len(events)} event(s)")
    NATSSink.emit = emit
else:
    def emit(self, batch):
        t0 = time.monotonic()
        try:
            return orig_emit(self, batch)
        finally:
            st["emits"].append(time.monotonic() - t0)
    NATSSink.emit = emit

try:
    runpy.run_path(os.path.join(os.path.dirname(__file__), "spec104_nats_twin_paths.py"), run_name="__main__")
finally:
    e = st["emits"]
    print("P2 " + json.dumps({"K": K, "emit_calls": len(e),
        "emit_max": round(max(e), 3) if e else None, "emit_p50": round(statistics.median(e), 4) if e else None,
        "rounds_per_emit": st["rounds_per_emit"], "inter_round_wait": st["waits"]}))
