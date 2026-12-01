"""SPEC-114 M1 calibration, written on 2026-11-30 against b52cd38e: how many bytes a paused server's path absorbs before nats-py's flusher blocks.
Raw nats-py core client against localhost:54333; the container is paused by this script (docker pause), a 100 KB payload is
published every 20 ms, and after each publish the driver's pending_data_size and the transport's write-buffer size are read.
Usage: python spec114_m1_calibrate.py <container> <port>
"""
import asyncio, subprocess, sys, time
import nats

NAME, PORT = sys.argv[1], sys.argv[2]


async def main():
    nc = await nats.connect(f"nats://localhost:{PORT}")
    payload = b"x" * 100_000
    subprocess.run(["docker", "pause", NAME], check=True)
    t0 = time.monotonic()
    sent = 0
    try:
        for i in range(200):
            task = asyncio.ensure_future(nc.publish("cal", payload))
            done, _ = await asyncio.wait({task}, timeout=0.5)
            sent += 100_000
            wb = nc._transport._io_writer.transport.get_write_buffer_size() if hasattr(nc._transport, "_io_writer") else -1
            if not done or i % 10 == 0:
                print(f"t={time.monotonic()-t0:.2f} published={sent} pending={nc.pending_data_size} wbuf={wb} done={bool(done)} flusher_done={nc._flusher_task.done()} paused={nc._transport._io_writer._protocol._paused} hw={nc._transport._io_writer.transport.get_write_buffer_limits()}")
            if not done:
                print("publish blocked (force flush behind a blocked drain)")
                break
            await asyncio.sleep(0.02)
    finally:
        subprocess.run(["docker", "unpause", NAME], check=True)
    await asyncio.sleep(1)
    print(f"after unpause pending={nc.pending_data_size}")
    await nc.close()

asyncio.run(main())
