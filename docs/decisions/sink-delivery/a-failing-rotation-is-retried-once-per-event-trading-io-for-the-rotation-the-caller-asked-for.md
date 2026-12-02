---
type: Decision
title: "A failing rotation is retried once per event, trading I/O for the rotation the caller asked for"
description: "a `RotatingFileSink` whose rotation keeps failing tries it again on each later event, its diagnostic damped to one line per outage; nothing is lost or duplicated, and the cost is I/O on the drain thread. Deferring the next attempt until the file grows by another `max_bytes` is rejected: it trades away a rotation the caller asked for. (SPEC-048, SPEC-121)"
---

**A failing rotation is retried once per event, trading I/O for the rotation the caller asked
for.** When a `RotatingFileSink`'s rotation fails, the sink absorbs the failure and re-seeds
`_size` from a file already over `max_bytes`, so the size trigger stays true and every later
event attempts the rotation again: a close, a rename, a reopen and a `getsize` on the drain
thread, measured as 598 attempts over 600 events (SPEC-048 FR-006). Nothing is lost or
duplicated, and the diagnostic is damped to one line per outage on
`PostgresSink._reconnect_if_broken`'s rule, so what remains is I/O rather than noise. The time
trigger is already damped by its re-arm. The rotation is retried because the caller asked for a
file no larger than `max_bytes`, and the first event after the fault clears is the earliest
moment that request can be honoured again.

**Rejected:** deferring the next attempt until the file has grown by another `max_bytes`, which
the item that recorded this in `architecture.md` §12 named as its closer. It would cut the I/O,
but a fault that clears at once would then leave the file up to twice the size the caller set
before the next rotation, a rotation the caller asked for traded away for a cost that loses
nothing.

**Do NOT** throttle the rotation attempt by size or time without a measurement showing its I/O
harms a deployment; do NOT remove the one-line-per-outage damping of the diagnostic.

## History

### 2026-12-01

- **Recorded** by SPEC-121 from `architecture.md` §12 (*A `RotatingFileSink` whose rotation
  keeps failing retries it once per event*), as a decision rather than an open item.
