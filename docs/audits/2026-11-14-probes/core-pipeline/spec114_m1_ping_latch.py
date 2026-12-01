"""SPEC-114 M1, written on 2026-11-30 against b52cd38e: the PING latch's dating (§12 "An owned core NATSSink whose
abandoned publish leaves its buffer undrained..."), against a real nats-server in a container this script pauses.
An OWNED core NATSSink (servers=, jetstream=False). Batches are run exactly as the worker runs them, through
_engine.run_delivery(sink, batch, worker_retries=3, stop=Event()), so a batch gets max_retries+1 = 4 rounds with the
engine's own cycle backoff (0.01, 0.02, 0.04 s), one batch after another on one thread. Every event carries a ~100 KB
string. Batch TRIGGER's first round pauses the container (docker pause, blocking the loop for its ~0.1-0.2 s) at the
start of _publish_all, i.e. after that round's probe was answered, and a timer unpauses it PAUSE seconds later. A core
subscriber on a separate connection, opened before the pause, counts what arrives.
Variant A is the code as it is. Variant B monkeypatches NATSSink._confirm to date the probe it leaves behind from when it
is sent (self._send_probe() with no silent_since); nothing else changes.
Usage: python spec114_m1_ping_latch.py <A|B> <pause seconds> <events per batch> <batches> <container> <port>
"""
import asyncio, collections, contextlib, io, json, re, subprocess, sys, threading, time

from log_foundry.sinks import _engine
from log_foundry.sinks.nats import NATSSink

VARIANT, PAUSE, PER, NB, NAME, PORT = sys.argv[1], float(sys.argv[2]), int(sys.argv[3]), int(sys.argv[4]), sys.argv[5], sys.argv[6]
TIMEOUT = 1.0
TRIGGER = 2
SUBJECT = f"spec114.m1.{VARIANT}.{time.time_ns()}"
URL = f"nats://localhost:{PORT}"
T = {"pause": None, "unpause": None}
CUR = {"batch": -1, "fired": False}
ROUNDS, CONFIRMS, PUBS = [], [], []
TLS = threading.local()

# --- subscriber on its own connection and loop ---
seen = collections.Counter()
sub_ready = threading.Event()
sub_stop = threading.Event()


def subscriber():
    async def main():
        import nats
        nc = await nats.connect(URL)

        async def cb(msg):
            m = re.search(rb'"n": (\d+)', msg.data[:40])
            seen[int(m.group(1))] += 1

        await nc.subscribe(SUBJECT, cb=cb, pending_msgs_limit=1_000_000, pending_bytes_limit=2**34)
        await nc.flush()
        sub_ready.set()
        while not sub_stop.is_set():
            await asyncio.sleep(0.05)
        await nc.close()

    asyncio.run(main())


st = threading.Thread(target=subscriber, daemon=True)
st.start()
sub_ready.wait(10)


def unpause():
    subprocess.run(["docker", "unpause", NAME], check=True, capture_output=True)
    T["unpause"] = time.monotonic()


def rel(t):
    return None if t is None or T["pause"] is None else round(t - T["pause"], 3)


# --- variant B ---
async def _confirm_b(self, deadline, *, arm):
    if not await self._drained(deadline):
        if arm and self._outstanding_probe() is None:
            self._send_probe()
        return False
    if self._outstanding_probe() is not None and not await self._await_probe(deadline):
        return False
    return await self._await_probe(deadline)


if VARIANT == "B":
    NATSSink._confirm = _confirm_b

# --- instrumentation (wraps only; behaviour unchanged) ---
_orig_confirm = NATSSink._confirm


async def confirm(self, deadline, *, arm):
    p0 = self._pending_bytes()
    t0 = time.monotonic()
    ok = await _orig_confirm(self, deadline, arm=arm)
    probe = self._probe
    w = self._client._transport._io_writer
    CONFIRMS.append(dict(batch=CUR["batch"], at=rel(t0), ok=ok, pending_in=p0, pending_out=self._pending_bytes(),
                         wbuf_out=w.transport.get_write_buffer_size(), paused_out=w._protocol._paused,
                         probe_left=probe is not None and not probe[0].done(),
                         probe_age_at_return=None if probe is None else round(time.monotonic() - probe[1], 3)))
    return ok


NATSSink._confirm = confirm

_orig_publish_all = NATSSink._publish_all


async def publish_all(self, batch, deadline):
    if CUR["batch"] == TRIGGER and not CUR["fired"]:
        CUR["fired"] = True
        subprocess.run(["docker", "pause", NAME], check=True, capture_output=True)
        T["pause"] = time.monotonic()
        if PAUSE > 0:
            threading.Timer(PAUSE, unpause).start()
    res = await _orig_publish_all(self, batch, deadline)
    if CUR["batch"] == TRIGGER:
        w = self._client._transport._io_writer
        PUBS.append(dict(at=rel(time.monotonic()), pending=self._pending_bytes(), wbuf=w.transport.get_write_buffer_size(),
                         paused=w._protocol._paused, fates=dict(collections.Counter(s for s, _ in res.fates))))
    return res


NATSSink._publish_all = publish_all

_orig_outside = NATSSink._refusal_outside_the_lock


def outside(self, prefix):
    r = _orig_outside(self, prefix)
    TLS.why = None if r is None else "pre-lock: " + str(r[1]).split(": ", 1)[1][:60]
    return r


NATSSink._refusal_outside_the_lock = outside
_orig_rol = NATSSink._round_on_loop


async def round_on_loop(self, batch):
    rep = await _orig_rol(self, batch)
    TLS_LOOP["why"] = None if rep.refused is None else "loop: " + str(rep.refused).split(": ", 1)[1][:60]
    TLS_LOOP["fates"] = None if rep.published is None else collections.Counter(s for s, _ in rep.published.fates)
    TLS_LOOP["unconfirmed"] = rep.unconfirmed
    return rep


TLS_LOOP = {}
NATSSink._round_on_loop = round_on_loop
_orig_round = NATSSink._round


def round_(self, batch):
    TLS.why = None
    TLS_LOOP.clear()
    latched, aged = self._latched(), self._stuck_aged()
    t0 = time.monotonic()
    v = _orig_round(self, batch)
    took = time.monotonic() - t0
    ROUNDS.append(dict(batch=CUR["batch"], n=len(batch), at=rel(t0), took=round(took, 3), latched_at_entry=latched,
                       stuck_aged_at_entry=aged, why=TLS.why or TLS_LOOP.get("why"),
                       fates=dict(TLS_LOOP.get("fates") or {}), unconfirmed=TLS_LOOP.get("unconfirmed"),
                       outcomes=dict(collections.Counter(o.name for o in v.outcomes))))
    return v


NATSSink._round = round_

sink = NATSSink(SUBJECT, servers=URL, jetstream=False, publish_timeout=TIMEOUT)
blob = "x" * 100_000
err = io.StringIO()
runs = []
n = 0
t_start = time.monotonic()
with contextlib.redirect_stderr(err):
    for b in range(NB):
        CUR["batch"] = b
        batch = []
        for _ in range(PER):
            batch.append({"n": n, "blob": blob})
            n += 1
        t0 = time.monotonic()
        d = _engine.run_delivery(sink, batch, worker_retries=3, stop=threading.Event())
        runs.append(dict(batch=b, at=rel(t0), took=round(time.monotonic() - t0, 3), attempts=d.attempts,
                         accepted=d.accepted, unresolved=d.unresolved, unknown=d.unknown, failed=d.failed))
        time.sleep(0.05)
    if PAUSE <= 0:
        unpause()
    while T["unpause"] is None:
        time.sleep(0.05)
    time.sleep(3.0)
    losses = sink.losses()
    sink.close()
sub_stop.set()
st.join(5)
lines = [l for l in err.getvalue().splitlines() if l.startswith("log-foundry")]
print(f"variant={VARIANT} pause={PAUSE} per={PER} batches={NB} sent={n} python={sys.version.split()[0]}")
print(f"pause_at={round(T['pause'] - t_start, 3) if T['pause'] else None} unpause_at_rel_pause={rel(T['unpause'])}")
for r in runs:
    print("RUN", json.dumps(r))
for r in ROUNDS:
    print("ROUND", json.dumps(r))
for c in CONFIRMS:
    if not c["ok"]:
        print("CONFIRM", json.dumps(c))
for p_ in PUBS:
    print("PUBLISH_ALL_END", json.dumps(p_))
received = len(seen)
dups = sum(1 for v in seen.values() if v > 1)
print(f"SUMMARY variant={VARIANT} pause={PAUSE} received={received}/{n} dup_events={dups} accepted={sum(r['accepted'] for r in runs)} "
      f"failed={losses.failed} unresolved={sum(r['unresolved'] for r in runs)} unknown={sum(r['unknown'] for r in runs)} "
      f"lines={len(lines)} refused_at_once={sum(1 for r in ROUNDS if r['latched_at_entry'] and r['took'] < 0.05)}")
for l in lines:
    print("LINE", l[:160])
