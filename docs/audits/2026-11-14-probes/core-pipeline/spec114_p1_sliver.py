"""SPEC-114 P1 (§12 #29, the floor before publishing), written on 2026-11-30 against b52cd38e: an optional
floor in NATSSink._round_on_loop, then spec104_nats_twin_paths.py (beside this file) run as main.

Usage: python spec114_p1_sliver.py <floor_frac or 0> <wrap> <phase> <stall>
Prints the probe's JSON line plus a P1 JSON line: rounds, refused-by-floor count, wall.
"""
import json, os, runpy, sys, time
from log_foundry.sinks import nats as N
from log_foundry.sinks.nats import NATSSink, _Report
from log_foundry.sinks._refusal import SinkDeliveryError  # noqa
import log_foundry.sinks.nats as nm

FRAC = float(sys.argv[1])
sys.argv = [sys.argv[0]] + sys.argv[2:]
stats = {"rounds": 0, "floor_refused": 0, "floor_remaining": []}
orig_round = NATSSink._round

def counted_round(self, batch):
    stats["rounds"] += 1
    return orig_round(self, batch)

NATSSink._round = counted_round

if FRAC > 0:
    async def _round_on_loop(self, batch):
        deadline = time.monotonic() + self.publish_timeout
        refusal = f"NATSSink published none of {len(batch)} event(s)"
        if not await self._await_stuck():
            return _Report(self._stuck_error(refusal))
        left = deadline - time.monotonic()
        if left < FRAC * self.publish_timeout:
            stats["floor_refused"] += 1
            stats["floor_remaining"].append(round(left, 4))
            return _Report(nm.SinkDeliveryError(f"{refusal}: {left:.3f}s left after the wait"))
        if not self._is_connected():
            return _Report(nm.SinkDeliveryError(f"{refusal}: the client is disconnected"))
        probing = self._probing()
        if probing:
            if not await self._await_probe(deadline):
                return _Report(nm.SinkDeliveryError(f"{refusal}: no PONG"))
            if not self._is_connected():
                return _Report(nm.SinkDeliveryError(f"{refusal}: the client is disconnected"))
        published = await self._publish_all(batch, deadline)
        sent = any(s in ("ok", "abandoned") for s, _ in published.fates)
        unconfirmed = False
        if probing and not self._jetstream and sent:
            unconfirmed = not (self._is_connected() and await self._confirm(deadline, arm=True))
        return _Report(published=published, unconfirmed=unconfirmed)
    NATSSink._round_on_loop = _round_on_loop

t0 = time.monotonic()
try:
    runpy.run_path(os.path.join(os.path.dirname(__file__), "spec104_nats_twin_paths.py"), run_name="__main__")
finally:
    stats["wall"] = round(time.monotonic() - t0, 3)
    print("P1 " + json.dumps(stats))
