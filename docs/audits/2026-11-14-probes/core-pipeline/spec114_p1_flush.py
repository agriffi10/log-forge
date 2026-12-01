"""SPEC-114 P1, written on 2026-11-30 against b52cd38e: does _flush_on_loop take the sliver? Stall one publish m*P, call flush() right after the abandonment.

Usage: python spec114_p1_flush.py <m> <flush_seconds>
"""
import asyncio, sys, time
from log_foundry.sinks.nats import NATSSink
P = 0.4
M, FS = float(sys.argv[1]), float(sys.argv[2])
class JS:
    def __init__(s, c): s.c = c
    async def publish(s, subject, payload, *, timeout=None):
        s.c.n += 1
        await asyncio.sleep(M * P if s.c.n == 1 else 0.001)
class C:
    is_connected = True
    n = 0
    def jetstream(self): return JS(self)
    async def flush(self): await asyncio.sleep(FS)
    async def close(self): return None
s = NATSSink("x", client=C(), jetstream=True, publish_timeout=P)
t0 = time.monotonic()
s.deliver([{"a": 1}, {"a": 2}])
t1 = time.monotonic()
try:
    s.flush(); r = "ok"
except Exception as e:
    r = f"{type(e).__name__}: {e}"
print(f"m={M} flush_s={FS} deliver={t1-t0:.3f} flush_call={time.monotonic()-t1:.3f} -> {r}")
s.close()
