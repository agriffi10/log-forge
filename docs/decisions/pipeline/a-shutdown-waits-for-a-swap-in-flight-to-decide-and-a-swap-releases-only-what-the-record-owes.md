---
type: Decision
title: "A shutdown waits for a swap in flight to decide, and a swap releases only what the record owes"
description: "a `shutdown()` or the exit drain waits on each sink change in flight's `_Operation.decided`, published before its config write, within its one closer grace, before it drains; one made from inside a running stop or change, or inside a library lock section, never waits: it is merged, deferred or held (SPEC-097). A swap's fenced branch releases the displaced sink only while `_CloseRegistry.owes` it, and cedes it when the installed graph still holds it; a change whose sink a stop's `_close_owed` take took arms nothing with no worker, after `declined`, or where that take saw its worker retired, unless it cedes (SPEC-108), and where it arms, arms withheld (SPEC-119). Never hold or wait on `config._sink_lock` for this. (fix after SPEC-079; SPEC-087; SPEC-097; SPEC-108; SPEC-119)"
---

**The defect.** `configure(sink=B)` with a live worker on A retargets the worker (A to B, verdict
`fenced`, A dropped from the worker's held set) and then, in a second critical section, arms B and
takes A to release it detached. A `shutdown()` landing between the two found A owed and unheld,
took it and closed it inline; B was the worker's sink and was drained into, but was not owed yet,
so the shutdown did not close it. The swap's decision then took A again — `take` popped with a
default — and released it a second time on `log-foundry-sink-close`, and armed B after the
shutdown's last take. Measured at `624d817f` with the swap parked after its retarget, a fresh
process per run: A closed at `[(3, MainThread), (3, log-foundry-sink-close)]` in 20 of 20 runs, the
same for the exit drain, and `shutdown()` returning with B open after it had received 6 events in 5
of 5 — invariant 5's observable failing. Probes: `tests/test_shutdown_mid_swap.py` forces each.

**Part 1: a swap releases its displaced sink only while the record still owes it.** The fenced
branch's condition gains `_state._closes.owes(previous)` (identity, not `in`), and `take` is
documented as taking only a sink its caller found owed: `_close_owed` and the stale loop already
take only from the record's own values. This is what keeps A once on every path the wait below
cannot cover — a re-entrant `shutdown()`, one whose wait ran out, and the unserialized configure
pair. **It is not the arm re-check the `_sink_lock` decision rejected.** Skipping an *arm* can leave
a sink owed by nobody, because nothing else may arm it. Skipping a *release* of a sink the record
no longer owes cannot, because the worker's sink leaves the record only by a take whose taker
performs the close (`take` moves it to in flight in one call). The two other ways a sink leaves the
record since SPEC-087 never apply to it: the closer's guard passes over only a sink lying beneath
one still in use, and puts it back, so it reads as owed again; and `_CloseRegistry.cede`, the one
route out that closes nothing, is made only of a kept sink, in the section that arms the graph
holding it, never of the worker's current sink. And the worker's sink is always armed — the build
arms it, the swap arms what it installs, a forked child re-arms `worker.sink` — so "not owed" on the
fenced branch means "taken", never "never armed". An unserialized second swap retargeting B to C
before B's swap has armed B finds B not owed and skips it; B's own swap then arms it, so B is closed
once, later, instead of twice.

**When the graph the swap installs still holds the displaced sink, the fenced branch cedes it
rather than releasing it** (SPEC-087). The swap reads that graph once, before its first critical
section; where the displaced sink is in it and the record owes it, the branch takes it out of the
record with `_CloseRegistry.cede` and closes nothing, so the sink joins the installed graph and is
closed once, by that graph's own forward, when it is released. The `owes` and `held` terms still
decide whether the branch acts on the sink at all; the cede only replaces the release. Releasing it
here closed the live destination: `configure(A)` then `configure(MultiSink(A, B))` lost every
later event a sink that refuses after `close()` was offered. The rule, and what it rejected:
*A swap keeps the sinks the graph it installs holds, and one decision closes a sink once*, in this
directory.

**Part 2: a shutdown waits for each swap in flight to take its decision.** `_Operation` carries
`decided`, a `threading.Event`, and `thread`, the ident of the call that built it. `_swap_sink` sets
`decided` right after its last critical section — the decision on the worker branch, or the
absorbed retarget exception; the first section on the no-worker branch — before it joins its
closers, and again in its `finally`. The shutdown snapshots, in its entry critical section after
the retirement and `_stop.set()` (no added lock acquisition, so the pinned counts hold), every token
not yet decided whose `thread` is not its own; on a `log-foundry-` thread it snapshots none. A swap
not in the snapshot reads the worker after the retirement, finds none live and meets the drain at
its own entry (SPEC-078 FR-004). The wait sits at the head of each branch — before `worker.stop`,
and as the first statement inside the no-worker branch's `try`, so an interrupt there still lowers
`_shutdown_running`.

**The change is in flight from before its config write** (SPEC-097 FR-001). `config._change_sink`
writes the new sink to the config before `_swap_sink` reaches its first section, and a shutdown
landing between the two read no swap in flight. A non-re-entrant change now publishes its
`_Operation` in `_swaps_running` before `_rebind` (`_lifecycle.open_command_swap`), lock-free as
the tokens are discarded, so `configure()`'s pinned lock counts do not move, and `_swap_sink`
decides with that same operation, its budget set from what the wait for `config._sink_lock` left.
The operation records the sink it installs (`installing`) and drops it when the change ends
(`close_command_swap`), so a published change never keeps a superseded sink alive.

**Part 3: a swap does not arm a sink a stop closed since its config write, where nothing can write
it again** (SPEC-097 FR-001; keyed by SPEC-108 FR-001). A `_close_owed` take that takes a published
change's `installing` marks that change `withheld`, in the same section. Since SPEC-108 the same
loop records `_Operation.withheld_saw`. That is the worker the section read from
`_state.worker_exists()`, but only when `_state.live_worker()` says it has already retired, and
`None` otherwise. Each marking take overwrites it.

A withheld change then arms nothing on the no-worker branch, after a `declined` retarget, or where
`withheld_saw` is the worker it retargets. In every other case it arms: where the take saw no worker
or saw it unretired, and whenever its deciding section cedes a kept sink into the installed graph.
The conditions are `if not op.withheld or joining:` on the no-worker branch, and
`if joins or not (op.withheld and (outcome.verdict == "declined" or op.withheld_saw is worker)):` on
the worker branch, moved below the `joins` computation and before the cedes.

**Why a take that saw the worker retired lets the arm go.** Every retirement is made in a
`_state._lock` section that also calls `Worker.claim_stop`, which takes `Worker._lock`. These are
`_shutdown_worker`'s entry section and the late-worker loop's section, and a take also runs under
`_state._lock`. So a take that sees W retired comes after W's claim. `Worker.retarget` reads the
retirement count and reassigns inside one `Worker._lock` section. Either the reassign finished
before the claim, `installing` is in W's `_held`, and `Runtime.held` keeps every take off it until
W's thread has ended; or the reassign comes after and answers `declined`. A process builds one
worker, so `withheld_saw is worker` means the worker this change retargets was retired at the take.

**Why existence is not enough, and why the arm stays otherwise.**
- A take that saw no worker came before the worker the change retargets was built. That worker may
  write `installing`.
- A take can see the worker unretired in a forked child. `_clear_after_fork` empties
  `_stops_running`, so a stop continuing there makes its no-worker first take with the child's late
  worker live, and `_take_declines`, which asks `op in _state._stops_running` first, does not
  decline. Keyed on existence, the withhold dropped the arm there, and the worker wrote the closed
  sink: 5 of 5 by SPEC-108's execution review, where `main` closed it after its last write.

**Why the cede keeps the arm.** `_CloseRegistry.cede` relies on an owed holder, so a cede with the
arm withheld leaves the member owed by nothing. That was a gap since SPEC-097, on the no-worker
branch and after a `declined` retarget, which Andrew's answer of 2026-11-29 ("Keep the arm only for
a cede") closes.

**Why not withhold on every verdict.** That leaves a live worker's sink owed by nothing until its
next write. Four SPEC-087 guard paths read "in use" from the owed record: the stale loop's `in_use`,
the first and second swap `_Keep`'s `remaining`, and `_close_owed`'s pass-over. In that window they
closed a sink under a live write, 5 of 5 each in SPEC-108's plan sweep and never on `main`. The
keyed withhold never leaves a live sink unowed, so the window never opens. Andrew chose it on
2026-11-29 ("Keyed withhold") over the same design with a four-site guard.

Without the withhold at all, `p11_swap_arms_a_sink_a_shutdown_closed.py`'s forced
variant closed the installed sink twice at one write count in 7 of 7 runs at `ead40798`; with it,
in 0 of 7. **This is not the arm re-check the `_sink_lock` decision rejects**, which can leave a
sink owed by nobody. The mark is set only by a `_close_owed` take, whose taker closes the sink, and
never by a swap's stale take: a withhold keyed on any take left a sink written after its last close
and owed by nobody, measured 3 of 3 by a reviewer at `027b39a5`, and with the stale take not
marking, that sink's closes enter at `[1, 2]`. The mark is per change, since one global slot is
overwritten by an unserialized or re-entrant `configure()`, and it is the config write's, since a
mark taken at the swap's entry left p11 at 3 of 3 double closes. The `declined` half reverses
SPEC-054's accepted trade (*One lifecycle owner*, in this directory), by Andrew's answer of
2026-11-16.

**On the no-worker branch the decision is published before the stop-signal hand.** That branch's
decision is whole when its first section ends — the stale sinks taken, the new sink armed, the
signal chosen — and the hand after it runs the sink's own setter. Published only after the hand,
a slow setter held a `shutdown()` on another thread for the whole grace: measured, a setter parked
3 s made `shutdown(timeout=5)` take 2.00 s and write the not-decided line for a decision taken
long before; published first, 0.00 s and no line. The shutdown may then close the new sink while
its setter still runs, the window the stop-signal decision records under *What is left*; the
setter stores the event that shutdown set. **The worker branch keeps the wait**: its retarget
hands the new sink its signal before the decision arms it, so a slow setter there still holds a
shutdown on another thread for the grace, measured at 2.00 s with the line. That is this
decision's bound for somebody else's slow step, not a gap, because returning before the arm is
the defect Part 2 exists to prevent.

**Bounded by the call's one closer grace, and charged to it, not to the drain.** The wait ends at
`now + closer_grace(op.deadline)`, so `shutdown(None)` cannot hang on a stuck swap. What it waited
is recorded as `op.grace_spent`, and `_open_grace` fixes `grace_end` at
`now + max(0, closer_grace(deadline) - grace_spent)`, so the call spends at most one grace (SPEC-078
FR-002) and the drain in between is not charged to it. A free snapshot waits on nothing and records
nothing. A swap that does not decide in time is proceeded past: Part 1 still closes A once. The swap
may yet decide during the drain, and then its arm lands before the call's take and the call closes
B, so the not-decided `pending` line is written only after the call's last take, and only for a
swap that had still not decided in that take's critical section (`_Operation.unsettled`, narrowed
by `_close_owed`). Written at the wait, it was false on the frame-2 review's reproduction: a swap
stuck in its first flush behind a 3 s `emit` declined and armed B in time for the same call to
close it. Since SPEC-111 `_announce_unsettled` writes one of two lines per swap, reading the
record under `_state._lock` at the announce. A swap that a take withheld (`withheld`), whose
marking take saw the worker already retired (`withheld_saw` set), and whose installed sink the
record no longer owes, gets "…; the sink that change installs was taken for closing; a sink the
change keeps from the one it replaces may be left open until exit". Every other swap gets the
1.3.1 line, "…; the sink it installs may be left open until the process exits". That line is
written first, each at most once, and an empty list returns before the lock. The new line says
"taken for closing" rather than "closed", because the announce runs before the graced wait and
a detached close may outlive it, and it names no actor, because the marks outlive the take that
made them: a later stop that gives up on the same change reads them too and took nothing.

**Re-entrant never waits, and since SPEC-097 never runs under the command it is inside.** At
`_shutdown_worker`'s entry, first (FR-004): a call on a thread that owns one of the library's
locks, or that is inside its own `flush()`'s wait on its marker, which is what a signal handler or
a finalizer that interrupted the library is, is held on its thread and runs at the end of the
public call the thread was in. Then (FR-002): one on a running stop's own thread, or on a
`log-foundry-` thread while a stop runs, is merged and returns, the running stop being its
effect; one on the thread of the change registered as the taker of deferred stops (so a
stop-signal setter the retarget runs) or on a `log-foundry-` thread (a sink's `emit` that a
retarget's flush waits on, a closer), while that change's frame is still on its thread's stack, is
deferred to it, and that change runs one stop for every call deferred to it once it has released
its lock, before `configure()` returns, with every close detached and
its waits inside the change's swap budget. A change with no frame, because an audit hook refused
the read, is never the taker, so such a call runs at once (SPEC-112 FR-004). Until SPEC-097 such a call drained and returned: a
drain-thread stop took and closed the sink the change installs, which the change then armed again
(the two `installed-closed-twice` cells), and one nested in a sink's `close()` waited out the
closer grace on the close it was inside. The snapshot still skips its own thread's token and takes
none on a `log-foundry-` thread, for a call that reaches it on a thread an undecided swap may be
waiting on: a setter's `shutdown()` during a change whose wait for the lock ran out, while the
change holding the lock is the registered taker, is one.

**A retirement after the retarget's reassign is a declined swap once the displaced sink is no
longer owed.** A cross-thread `shutdown()` that retires the worker before the retarget's fence
flush reads the count makes that flush answer `retired` without trying. (A `shutdown()` from the
new sink's stop-signal setter did the same until SPEC-097; it is now deferred to the change's end,
so the swap completes, counting nothing, and the deferred stop closes the displaced sink once.) The verdict turns on the fact the unconfirmed-swap line reports:
whether the displaced sink is still owed, read after that flush. Not owed, the retiring shutdown
took it — a take happens only once nothing of the drain can be inside it, and the taker closes it;
no swap cedes the worker's own sink, and the closer's guard puts back only a sink lying beneath one
still held — so `Worker.retarget` reports `declined`; it used to read `unfenced`, so `incomplete_swaps` went
to 1 and a line said the displaced sink "could not be confirmed drained" and was "left open"
though it had been closed. **Still owed, it stays `unfenced`**, line and count as before: a
cross-thread shutdown waiting for this swap's decision has not taken it yet, and one that expired
with the drain inside it left it open until a later `shutdown()` finds the thread ended, where the
line is true. The owner's path is the same for both verdicts. A first rule keyed on the drain
thread's liveness was wrong in a measured case: read after the setter returned, it found a thread
that had left the displaced sink only after the retiring shutdown had expired, reported `declined`
and wrote nothing, for a sink left owed and open. **A first drain that failed stays `unfenced`**
too, deliberately, even when such a shutdown lands after the reassign: that drain really was
unconfirmed, and the verdict reports it. Its line then still says the displaced sink is "left
open", which is false if that shutdown already closed it; reading the record there too would bury
the failed drain under the shutdown's verdict.

**Rejected: holding `config._sink_lock` for the shutdown (v1).** The plan review built it: six
shipped tests broke, and a backoff that the stop signal should cut short was held behind the lock
instead (a 4 s backoff under `shutdown(2)`: 0.00 s at the base, 3.80 s and a `ShutdownTimeout` with
the lock). **Rejected: passing `config._sink_lock` as a barrier (v2).** The lock is held through the
swap's closer join, so the barrier also waited out slow displaced closes; it opened the call's grace
before the drain and starved the graced waits after it; it printed a line claiming a wait it had
not made; and it sat before the no-worker branch's `try`, so an interrupt leaked
`_shutdown_running`. What the shutdown needs is narrower than the lock — that no swap is between its
retarget and its decision when it takes — so it waits on exactly that.

**Not covered, recorded.** A swap that starts after the shutdown's entry and retargets a *late*
worker (one built during a no-worker shutdown) is not in the snapshot. Part 1 keeps the displaced
sink once; the installed one may be left owed until the exit closes it. `invariants.md` §5 records
it beside the not-decided fallback, the only one of the two that writes a `pending` line.
~~A `shutdown()` whose wait for a `fenced` change runs out takes and closes the installed sink before
the change decides, and the change, which keeps its arm on `fenced`, arms it again, so the exit
closes it a second time at the same write count; `architecture.md` §12 holds that open.~~ (closed
by SPEC-108: that take saw the worker retired, so the change arms nothing.)

What the keyed withhold left, which `architecture.md` §12's item *A sink change a shutdown
withheld still arms the sink it installs…* and invariant 5 recorded until SPEC-119 closed it:
- ~~**The residual.** Where the marking take saw no worker or saw it unretired and the worker then
  writes nothing to `installing`, the kept arm closes it a second time in sequence at the same write
  count, as before SPEC-108.~~ Closed by SPEC-119's withheld arm (below).
- ~~**The cede cost.** A withheld change that cedes still arms the graph, so its root, which a stop
  already closed, is closed a second time in sequence at the same write count. Its member is closed
  after its last write where the wrapper forwards its close or the member was armed before the swap
  read the graph. §12 holds the member that neither reaches as an open item of its own.~~ Closed by
  SPEC-119's withheld arm, whose take closes the member in the root's place, and its every-cede
  attach, which reaches the member that neither reached (§12 #38).
- ~~**The orphan-log sliver.** An orphan log that passed its owed check before the take writes after
  the close and is owed nothing, which §12's orphan late-write item records.~~ Closed by SPEC-116:
  the log marks the sink before its owed check, and every take reads the marks after it withdraws
  a sink and puts a marked one back (*A call on the caller's thread marks the sink it is inside,
  and no take hands off a marked sink*, in this area).

**The withheld arm** (SPEC-119, on Andrew's ruling Q12 of 2026-11-30, which asked for a fix that
makes the second close go away rather than a `KNOWN` soak row). Wherever a withheld change arms the
sink it installs, it records a withheld arm instead (`_CloseRegistry.arm_withheld`): the sink stays
owed, so every reader of "in use" keeps its answer, but it owes no close of its own until something
writes it, and the kept sinks the section cedes are recorded with it. A writer, the worker on each
attempt or a log with no span, arms it ordinarily before it writes, and a take that takes it while
the arm stands settles it (`_CloseRegistry.settle`): its entry is discharged with no close and its
members are taken in its place, at `_close_owed`'s take, the stale loop and the fenced branch. The
arm stands only while the marking take's close ran or is in flight; a put-back of that take's
entry, a refused or spared release and a closer thread that never starts turn it ordinary
(`_CloseRegistry.unclosed`). Its rules in full are their own decision: *A withheld arm owes its
sink no close until a writer arms it…*, in this directory. **Rejected: leaving the installed sink unowed** and having the worker
re-arm it at its next write. It was built and measured: the residual probe went clean, but
`test_no_close_of_a_sink_beneath_a_withheld_changes_sink_overlaps_the_workers_write` failed rows 3a
and 3c, because a sink owed as a root beneath the unowed one was closed under the worker's write
through it, by the stale loop and by the closer's pass-over, which read "in use" from the owed
record. That is the four-guard window below, and the reason SPEC-108 kept the arm.

**And the swap's graph-read window** (SPEC-119). Every cede attaches its written member to the
closest caller's wrapper in the installed graph, from graphs read before the first section, so a
member armed after the swap's read is closed after a wrapper that does not close it (§12 #38); and
the stale take takes only the sinks in its pre-section snapshot, so a sink armed after the read is
left for a later call that reads its graph, and its close no longer overlaps its wrapper's (§12 #61).

What the keyed withhold never opens: **the four-guard window.** A withhold on every `fenced` or
`unfenced` verdict would leave a live worker's sink owed by nothing until that worker's next write.
Four SPEC-087 guard paths read "in use" from the owed record: the stale loop's `in_use`, the first
and second swap `_Keep`'s `remaining`, and `_close_owed`'s pass-over. In that window they would
close a sink under a live write, as SPEC-108's plan sweep measured (5 of 5 each, never on `main`).
The keyed withhold drops an arm only where the marking take saw the worker retired. That worker
was claimed before the take and writes nothing more, and every other withheld decision keeps its
arm. So no withheld decision leaves a live worker's sink unowed, and the window does not arise.

~~Nor is
a re-entrant shutdown (on the drain thread, on the swap's own thread, or in a signal handler)
landing between the retarget and the decision: it drains and returns with the installed sink not
yet owed~~, and ~~a `shutdown()` nested in a sink's `close()`, or in a signal handler on a thread
that is not the swap's, waits its own grace on the same stuck swap~~ — struck by SPEC-097: each is
now merged into the running stop, deferred to the change's end or held on its thread, so none
drains under the change and none waits on the close it is inside.

## History

### 2026-12-01

- **Refined** by SPEC-119, on Andrew's ruling Q12 of 2026-11-30: a withheld change that arms now
  records a withheld arm, which every take settles by closing its members and not its sink, so the
  residual and the cede cost are closed; the fence says so, and the body records the rejected
  unowed design with rows 3a and 3c as its refutation, and the closure of §12 #38 and #61.
- **Narrowed** by SPEC-116, on Andrew's ruling Q4 of 2026-11-30 and his ruling of 2026-12-01: the
  orphan-log sliver is closed, struck in *Not covered*. A take puts back a sink a log outside a
  span is inside, so the late write the withheld change used to close again by accident cannot
  happen, and SPEC-108's accepted widening lapses with the item.

### 2026-11-30

- **Extended by SPEC-112 FR-004**: a sink change whose frame read an audit hook refused is still
  published before its config write, because publication needs no frame, so a `shutdown()`
  landing between that write and the swap still waits for it to decide. Only its registration as
  the taker of deferred stops is skipped.

- **Reworded by SPEC-111**: the not-decided `pending` line is now one of two. A swap given up on
  that a take withheld after seeing the worker retired, and whose installed sink the record no
  longer owes at the announce, gets a line saying, with no actor named, that the sink was taken
  for closing and that a sink the change keeps may be left open until exit; every other swap keeps
  the 1.3.1 line, byte for byte. Since SPEC-108 the one line said the installed sink may be left
  open where the change armed nothing and the take had it. Suppressing the line there was
  rejected: a take marks the change before it passes the sink over, so a put-back sink is still
  owed and the line true, and a change that cedes arms after the announce. The line says "taken
  for closing", not "closed", because the announce runs before the graced wait, and is passive
  because a later stop that gives up on the same change reads the same marks and took nothing.
  *Bounded by the call's one closer grace* says so.

### 2026-11-29

- **Keyed by SPEC-108**: SPEC-097 FR-001's kept `fenced` and `unfenced` arm is narrowed. A withheld
  change arms nothing where the marking take saw the worker it retargets already retired
  (`_Operation.withheld_saw`), and still arms where the take saw no worker or saw it unretired, and
  whenever its section cedes. The reason is that a retired worker was claimed in the section that
  retired it, so it cannot write the sink again. Withholding on every verdict was rejected because
  it opens the guard paths' window, and keying on existence because of the forked child. The
  expired-wait and late-worker double closes are closed. The fence, Part 3 and *Not covered* say
  so, recording the residual, the cede cost and the orphan sliver.

### 2026-11-18

- **Refined by SPEC-097's diff reviews**: a stop defers to the change registered as the taker while
  its frame is on its thread's stack, not to the holder of `config._sink_lock`; the re-entrant
  paragraph says so, and
  `docs/decisions/public-api/concurrent-sink-changes-are-serialized-by-one-lock-whose-wait-is-spent-from-the-swap-budget.md`
  says why.
- **Refined by SPEC-097**: a sink change is published before its config write, so a shutdown
  meets it from there; a no-worker or `declined` swap withholds its arm of a sink a stop's
  `_close_owed` take closed since that write (Part 3, reversing SPEC-054's trade); and a stop made
  from inside a running stop or change, or inside a library lock section, is merged, deferred or
  held at `_shutdown_worker`'s entry rather than draining under the command. The fence says so,
  the setter case leaves the retirement paragraph, and *Not covered* strikes the re-entrant
  shutdown and the nested two-grace wait in place, adding the expired-wait `fenced` double close
  that §12 holds open.

### 2026-11-15

- **Refined by SPEC-087**: the fenced branch cedes the displaced sink, closing nothing, when the
  graph the swap installs still holds it, rather than releasing it under the graph that now
  delivers to it; fence and Part 1 say so. Part 1's reason that "not owed" means "taken" no longer
  rests on every route out of the record being a take, which `cede` and the closer's guard made
  false as written: it now says why neither applies to the worker's sink. The retirement
  paragraph's verdict is unchanged, with the same reason added.

### 2026-11-12

- **Refined**: the no-worker swap sets `decided` before its stop-signal hand again, as this file
  always stated; #341 had moved it after the hand, and a slow setter held a cross-thread
  `shutdown()` for the grace. The worker branch's wait, unchanged, is recorded beside it.
- **Refined**: a retarget whose fence flush finds the worker retired and the displaced sink no
  longer owed reports `declined`, so a setter's `shutdown()` no longer counts `incomplete_swaps` or
  writes the unfenced line; with the sink still owed, or after a failed first drain, it stays
  `unfenced`. Keyed first on the drain thread's liveness, which a late-leaving thread fooled.
- **Settled**, as a fix after SPEC-079. Supersedes SPEC-078's `STOP` row's `SWAPPING` cell ("drains
  and closes; the swap's retarget declines"), marked in that spec.
