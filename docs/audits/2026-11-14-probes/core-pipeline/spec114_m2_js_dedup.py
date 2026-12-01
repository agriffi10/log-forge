"""SPEC-114 M2 (Q9), written on 2026-11-30 against b52cd38e: JetStream deduplication and the ack-timeout exception,
against a real nats-server (pinned 2.10-alpine image) in a container this script pauses. Raw nats-py, no log_foundry.
Usage: python spec114_m2_js_dedup.py <container> <port>
"""
import asyncio, subprocess, sys, time, uuid
import nats

NAME, PORT = sys.argv[1], sys.argv[2]
TAG = uuid.uuid4().hex[:8]


def docker(cmd):
    subprocess.run(["docker", cmd, NAME], check=True, capture_output=True)


async def count(js, stream):
    return (await js.stream_info(stream)).state.messages


async def main():
    nc = await nats.connect(f"nats://localhost:{PORT}")
    js = nc.jetstream()
    print(f"python={sys.version.split()[0]} nats-py={nats.__version__ if hasattr(nats, '__version__') else '?'}")
    # 1. default stream config
    sa, subj = f"S114A{TAG}", f"spec114.m2.a.{TAG}"
    si = await js.add_stream(name=sa, subjects=[subj])
    print(f"default stream: duplicate_window={si.config.duplicate_window!r} (type {type(si.config.duplicate_window).__name__})")
    mid = uuid.uuid4().hex
    a1 = await js.publish(subj, b"payload", headers={"Nats-Msg-Id": mid})
    a2 = await js.publish(subj, b"payload", headers={"Nats-Msg-Id": mid})
    print(f"same Nats-Msg-Id twice: ack1 seq={a1.seq} duplicate={a1.duplicate!r}; ack2 seq={a2.seq} duplicate={a2.duplicate!r}; "
          f"stream messages={await count(js, sa)}")
    # 2. ack wait expiring against a paused server
    mid2 = uuid.uuid4().hex
    docker("pause")
    t0 = time.monotonic()
    try:
        await js.publish(subj, b"x", timeout=0.2, headers={"Nats-Msg-Id": mid2})
        print("paused publish returned (unexpected)")
    except BaseException as e:
        took = time.monotonic() - t0
        print(f"paused publish raised after {took:.3f}s: class={type(e).__module__}.{type(e).__qualname__} repr={e!r}")
        print(f"  mro={[f'{c.__module__}.{c.__qualname__}' for c in type(e).__mro__]}")
        print(f"  isinstance(e, TimeoutError)={isinstance(e, TimeoutError)} isinstance(e, asyncio.TimeoutError)={isinstance(e, asyncio.TimeoutError)} "
              f"asyncio.TimeoutError is TimeoutError: {asyncio.TimeoutError is TimeoutError}")
    finally:
        docker("unpause")
    await asyncio.sleep(0.5)
    print(f"after unpause: stream messages={await count(js, sa)} (was 1 before the paused publish)")
    a3 = await js.publish(subj, b"x", headers={"Nats-Msg-Id": mid2})
    print(f"re-publish of the timed-out one with the same id: seq={a3.seq} duplicate={a3.duplicate!r}; stream messages={await count(js, sa)}")
    # 3. duplicate_window=0 and a 1 s window
    for win in (0, 1.0):
        sn, sj = f"S114W{int(win * 1000)}{TAG}", f"spec114.m2.w{int(win * 1000)}.{TAG}"
        si = await js.add_stream(name=sn, subjects=[sj], duplicate_window=win)
        print(f"stream created with duplicate_window={win}: returned config.duplicate_window={si.config.duplicate_window!r}")
        mid3 = uuid.uuid4().hex
        b1 = await js.publish(sj, b"y", headers={"Nats-Msg-Id": mid3})
        b2 = await js.publish(sj, b"y", headers={"Nats-Msg-Id": mid3})
        print(f"  immediate repeat: seq {b1.seq}/{b2.seq} duplicate {b1.duplicate!r}/{b2.duplicate!r} messages={await count(js, sn)}")
        for wait in (1.5, 3.0):
            await asyncio.sleep(wait)
            b3 = await js.publish(sj, b"y", headers={"Nats-Msg-Id": mid3})
            print(f"  repeat after a further {wait}s: seq={b3.seq} duplicate={b3.duplicate!r} messages={await count(js, sn)}")
    for s in (sa, f"S114W0{TAG}", f"S114W1000{TAG}"):
        await js.delete_stream(s)
    await nc.close()


asyncio.run(main())
