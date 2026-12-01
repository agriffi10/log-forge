"""SPEC-114 M3 (§12 #29's floor), written on 2026-11-30 against b52cd38e: the healthy cost of what a round does after
_await_stuck, against a real, unpaused nats-server. An OWNED NATSSink (servers=), core or JetStream (a stream on the
subject is created first), publish_timeout 1.0. N sequential deliver([event]) calls, ~1 ms apart; wrappers (timing only,
behaviour unchanged) time the whole deliver on the caller thread and, on the loop thread, _round_on_loop, _await_stuck,
_await_probe (the pre-publish probe), the round's first _publish_bounded, and _confirm (core only). "after_stuck" is
_round_on_loop's time less _await_stuck's: what a floor before _publish_all must leave room for (the probe and the publish,
plus the confirm on core). The first 20 calls are warm-up and dropped.
Usage: python spec114_m3_round_floor.py <core|js> <calls> <port>
"""
import asyncio, statistics, sys, time, uuid

from log_foundry.sinks.nats import NATSSink

MODE, N, PORT = sys.argv[1], int(sys.argv[2]), sys.argv[3]
URL = f"nats://localhost:{PORT}"
TAG = uuid.uuid4().hex[:8]
SUBJECT = f"spec114.m3.{MODE}.{TAG}"
STREAM = f"S114M3{TAG}"
CUR = {}
ROWS = []


def wrap_async(name, key, first_only=False):
    orig = getattr(NATSSink, name)

    async def w(self, *a, **k):
        t = time.perf_counter()
        try:
            return await orig(self, *a, **k)
        finally:
            if not (first_only and key in CUR):
                CUR[key] = time.perf_counter() - t

    setattr(NATSSink, name, w)


for name, key, first in (("_round_on_loop", "round_on_loop", False), ("_await_stuck", "await_stuck", False),
                         ("_await_probe", "probe", True), ("_publish_bounded", "publish1", True), ("_confirm", "confirm", False)):
    wrap_async(name, key, first)


async def stream(create):
    import nats
    nc = await nats.connect(URL)
    js = nc.jetstream()
    if create:
        await js.add_stream(name=STREAM, subjects=[SUBJECT])
    else:
        await js.delete_stream(STREAM)
    await nc.close()


if MODE == "js":
    asyncio.run(stream(True))
sink = NATSSink(SUBJECT, servers=URL, jetstream=(MODE == "js"), publish_timeout=1.0)
event = {"ts": "2026-11-30T21:00:00.000000Z", "level": "INFO", "service": "probe", "trace_id": uuid.uuid4().hex,
         "span_id": uuid.uuid4().hex[:16], "name": "work", "status": "ok", "duration_ms": 1.234, "message": "m3",
         "fields": {"k": "v" * 200}}
bad = 0
for i in range(N + 20):
    CUR.clear()
    t = time.perf_counter()
    v = sink.deliver([dict(event, n=i)])
    total = time.perf_counter() - t
    if v.outcomes[0].name != "ACCEPTED":
        bad += 1
    if i >= 20:
        row = dict(CUR, deliver=total)
        row["after_stuck"] = row["round_on_loop"] - row.get("await_stuck", 0.0)
        ROWS.append(row)
    time.sleep(0.001)
sink.close()
if MODE == "js":
    asyncio.run(stream(False))


def q(xs, p):
    xs = sorted(xs)
    return xs[min(len(xs) - 1, int(round(p * (len(xs) - 1))))]


print(f"mode={MODE} calls={N} not_accepted={bad} python={sys.version.split()[0]}")
print(f"{'phase':<14}{'n':>5}{'p50 ms':>10}{'p99 ms':>10}{'p99.9 ms':>10}{'max ms':>10}")
for key in ("deliver", "round_on_loop", "await_stuck", "after_stuck", "probe", "publish1", "confirm"):
    xs = [r[key] for r in ROWS if key in r]
    if xs:
        print(f"{key:<14}{len(xs):>5}{q(xs, .5) * 1e3:>10.3f}{q(xs, .99) * 1e3:>10.3f}{q(xs, .999) * 1e3:>10.3f}{max(xs) * 1e3:>10.3f}")
