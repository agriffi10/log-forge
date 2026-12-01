"""SPEC-114 P1 diagnostic, written on 2026-11-30 against b52cd38e: log each round's start remainder and fate tallies, then run spec104 probe main.

Usage: python spec114_p1_fates.py <wrap> <phase> <stall>
"""
import collections, json, os, runpy, sys, time
from log_foundry.sinks.nats import NATSSink
orig = NATSSink._publish_all
rec = []
async def pa(self, batch, deadline):
    left = deadline - time.monotonic(); t = time.monotonic()
    p = await orig(self, batch, deadline)
    rec.append({"n": len(batch), "left": round(left, 4), "took": round(time.monotonic() - t, 4),
                "fates": dict(collections.Counter(s for s, _ in p.fates))})
    return p
NATSSink._publish_all = pa
try:
    runpy.run_path(os.path.join(os.path.dirname(__file__), "spec104_nats_twin_paths.py"), run_name="__main__")
finally:
    for r in rec: print("ROUND", json.dumps(r))
