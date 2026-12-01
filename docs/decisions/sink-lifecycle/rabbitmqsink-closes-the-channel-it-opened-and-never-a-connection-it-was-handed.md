---
type: Decision
title: "`RabbitMQSink` closes the channel it opened, and never a connection it was handed"
description: "`RabbitMQSink`'s release closes and drops the channel in both modes, and closes and drops the connection only when the sink opened it; a connection passed as `connection=` is left open and its reference kept, so the sink never opens a connection of its own in its place. The ownership test is written once, in `_reset`, which `_release` calls. A process closes only a connection it opened: in any other, a forked child, `close()` returns before the guard, `_reset` drops its references unclosed, and a borrowed sink opens no channel, refusing each later publish. (SPEC-107, SPEC-118)"
---

**Andrew's choice, 2026-11-27: "Fix the behaviour".** The README's *Ownership* rule says an
injected resource is left open for the caller to manage, and `RabbitMQSink.close`'s docstring said
it closes "the channel and, when owned, the connection". The code did otherwise: `_release` closed
the connection with no ownership test, so an application that passed the sink a `pika` connection
it had built found that connection closed at `shutdown()`. Shown the contradiction, he chose the
documentation: the code was the defect. The other way to end it, rewriting the documentation to
say this sink closes what it is handed, was not taken.

**The rule.** The channel is the sink's own in both modes: `_active_channel` opens it on
whichever connection the sink holds, and the sink never borrows one
(*`RabbitMQSink` asks the broker to confirm only when told to, and a lost confirm is unknown*,
`docs/decisions/sink-delivery/`). So every release closes the channel and drops its reference. The
connection is closed, and its reference dropped, only when `_owns_connection` is true. A
connection passed as `connection=` is never closed by the sink: not at `close()`, on any path that
reaches it (`shutdown()`, the exit drain, a swap, a wrapper's forwarded release, the caller's own
call), and not after a failed publish or a failed probe. `confirm` does not enter into it. A
connection the sink opened from `url=` is closed with the sink, as before.

**A borrowed reference is kept, and that is what rules out a leak.** `_active_channel` connects
whenever it finds `self._connection` is `None`. A borrowed sink has no URL, because `url=` is
refused beside `connection=`, so `_connect()` would build `pika`'s default parameters, a broker on
localhost, and nothing would ever close that connection: the sink does not own it and the guard's
one release has already run. With no release storing `None` for a borrowed sink, the reconnect is
reached only by a sink that opened its own connection. The siblings are the precedent: none of
them drops its reference in its release, borrowed or owned.

**The ownership test is written once.** `_reset` states the rule and `_release` calls it, where
`_release` used to restate the release without the test; two copies are how the two sites came to
disagree. `connection_release_sites` in `tests/test_sinks_rabbitmq.py` holds the module to that:
it collects every statement that passes `self._connection` to `_safe_close`, calls
`self._connection.close()` or assigns `None` to `self._connection`, and allows one only inside the
`body`, never the `orelse`, of an `if` whose test is `self._owns_connection` or an `and` with that
as a direct operand. Its bound: it reads those three shapes and no other. It does not follow an
alias of the connection, a keyword argument to `_safe_close`, a tuple assignment such as
`self._channel, self._connection = None, None`, `del self._connection`, a bound
`self._connection.close` handed to another call, or a `with` statement that closes the
connection, and it reports a correct release that follows an early `return` on
`not self._owns_connection`. It is not the proof that a release is right, which is the
behavioural tests beside it. It catches a release site written without the ownership test.

**The refusal after close is unchanged, and it now carries more.** The closed guard refuses a
round from the moment a close begins, keyed on the sink being released and never on who owns the
client (*A sink that released its transport refuses; one that released nothing keeps accepting*,
`docs/decisions/sink-delivery/`), so a closed borrowed sink refuses exactly as a closed owned one
does. With the reference kept, a missing refusal would no longer open a connection nothing reaps:
it would publish on the caller's connection after the close. The `rabbitmq` case of
`test_a_closed_sink_refuses_a_batch_instead_of_reaching_its_driver` is the guard, and it fails
with `DID NOT RAISE SinkDeliveryError` when the refusal is removed from `_round` (run at
`a00162ea` against a scratch copy of `src/`).

**Three trades are accepted.** A call that goes around the guard, such as a subclass calling
`_active_channel()` on a closed sink, opens a new channel on the caller's connection, where it
used to open a connection of the sink's own. The connection is the caller's and is still open,
and a channel on it ends when the caller closes it. The alternative was a connection nothing
closes.

A subclass that overrides `_reset` now has its override run at close, because the release is that
method; at `71fb3b9c` the close did not call it. `_reset` is private, and an override that
reconnects eagerly would leave a connection open after the close.

After `shutdown()` the library still holds the closed sink, and the sink still holds the borrowed
reference, so the caller's connection object stays reachable through the library until a later
`configure()` replaces the sink; at `71fb3b9c` the reference was dropped at close.

**A process closes only a connection it opened itself** (SPEC-118 FR-003, the coordinator's ruling
in its plan review of 2026-12-01). The sink records `_conn_pid`, the process that opened the
connection it holds: the constructing process, and again whichever process `_active_channel` opens
a connection in through `_connect()`. A borrowed connection is never replaced, so for a borrowed
sink it stays the constructing process. `close()` returns at once, before the guard, in any other
process, touching neither the guard, the channel nor the connection, owned or borrowed, though
it marks the sink closed in that process (`_closed_in`, no lock) so every later round there is
refused before any I/O with a final refusal, "a forked child closed it", as
`NATSSink.close` and `SQLiteSink.close` compare their pid first, because a lock a parent thread held
at the fork may still be held in the child. `_reset` closes the channel, and an owned connection,
only in that process; anywhere else it drops the channel's reference and an owned connection's
without closing either, and keeps a borrowed connection's reference, as in every process. Measured
on Linux with pika 1.4.4 against a real broker (M4 in `spec-118-measurements.md`): a child's
`close()` of the inherited channel ended the parent's channel on the broker, so on a borrowed
connection with `confirm` off the parent's next `emit` returned with `losses()` at zero and its
event never reached the queue, the broker having closed the caller's connection; with `confirm` on
that event was counted `failed`; and on an owned connection the parent's next `emit` hung. macOS
showed none of it in the same runs. The same release ran in a child that never called `close()`,
after a failed `_active_channel()`, a `basic_publish` that raised anything but a broker refusal, or
a failed confirm probe, so `_reset` compares the pid too. A child's next publish after a failed one
therefore reconnects when the sink owns its connection, and from then on that child closes and
resets what it opened through the guard as the parent does. ~~On a borrowed connection it opens a
new channel over the parent's socket, and never closes either.~~ **Superseded by Andrew's ruling of
2026-12-01, refuse after a failure:** on a borrowed connection the child opens nothing; that publish
and every later one in the child is refused through `_refusal.final_refusal`, `REJECTED`, counted in
`failed` with the sink's usual loss line and never resent. Each process's copy of a pika connection
numbers its channels on its own, so a channel the child opened took the number the parent's copy
would open next, and the caller's own next `channel()` on that connection made the broker close it,
`504 CHANNEL_ERROR - second 'channel.open' seen`, losing the caller's publish and the sink's next
event (measured by SPEC-118's second diff review on Linux with pika 1.4.4). A channel is therefore
only ever opened on the process's own connection, so `_active_channel`'s close of a channel whose
`confirm_delivery` raised is always that process's to send. Until its first failed publish a child
publishes over the inherited channel, unchanged; a borrowed child that inherited no channel refuses
from its first publish, since its first `channel()` would collide with the parent's first. The store of `None` over the connection stays
inside the ownership test's body, so `_reset` is still the one place that test is written.
`tests/test_sinks_rabbitmq_fork.py` holds it under a real `os.fork`, and
`tests/integration/test_rabbitmq.py` against a real broker, which reddens only on Linux.

~~**What this does not settle.**~~ It speaks for `RabbitMQSink` alone and rules on no other sink.
`AzureEventHubsSink` and `NATSSink` each close an injected client at close today~~, against the same
README sentence, and whether those sinks or that sentence's universal wording move has not been
decided~~. The sentence moved on 2026-11-29 and now names the two as its exceptions
(*History*); whether those sinks change has not been decided (`docs/architecture.md` §12,
"`AzureEventHubsSink` and `NATSSink` each close a client the caller passed in…"). Nor does it
touch a forked child: `RabbitMQSink` compares no pid, so a caller's own `close()` in a child runs
the same release as in the parent (§12, "`RabbitMQSink.close()` in a forked child closes the
channel and the owned connection it inherited"). **Retired by SPEC-118: this paragraph is kept as
it read, and neither half holds now.** The first half was answered by Andrew's ruling Q10 of 2026-11-30, under which every
sink leaves an injected client open: *A sink's own `close()` leaves an injected client open, and a roster derived from the constructors holds every sink to it* (`docs/decisions/sink-lifecycle/`). The fork half was answered by FR-003, the
paragraph above.

**Rejected:**

- **Dropping the borrowed reference at close**, as the old `_release` did. It is the leak above.
- **A second ownership test in `_release`.** Two statements of one rule drifted apart once; one
  statement and a guard over the module cannot.
- **An argument that restores the old close.** A caller who wants the connection closed closes it.
- ~~**A roster over every sink that takes an injected client.** None exists, and building one would
  rule on sinks this decision does not change.~~ Built by SPEC-118 FR-002, once ruling Q10 had
  ruled on every sink: *A sink's own `close()` leaves an injected client open, and a roster derived from the constructors holds every sink to it* (`docs/decisions/sink-lifecycle/`).

**Do NOT** close a borrowed connection in any release; do NOT store `None` over a borrowed
connection's reference; do NOT write the ownership test a second time; do NOT close a channel or
connection in a process other than the one that opened the connection; do NOT read this as the
rule for another sink, whose rule is *A sink's own `close()` leaves an injected client open, and a roster derived from the constructors holds every sink to it* (`docs/decisions/sink-lifecycle/`).

## History

### 2026-12-01

- **Refined again** by SPEC-118, on Andrew's ruling of 2026-12-01 after its second diff review:
  refuse after a failure. A borrowed sink's forked child opens no channel on the inherited
  connection; after its first failed publish every publish in that child is refused, counted and
  not retried, while an owned sink's child still reconnects with a connection of its own. It
  replaces the borrowed child's reopening of a channel over the parent's socket, which closed the
  caller's connection on a channel-number collision. The fence gains the refusal.
- **Refined** by SPEC-118. FR-003, on the coordinator's ruling in the plan review: a process sends
  close frames only on a connection it opened itself, keyed on `_conn_pid`, compared in `close()`
  before the guard and in `_reset`, which in any other process drops its references without
  closing; a child that reconnected closes its own normally. The *The ownership test is written
  once* paragraph stays true, since `_reset` is still that one place. FR-001 and FR-002, under
  Andrew's ruling Q10 of 2026-11-30: `AzureEventHubsSink` and `NATSSink` leave an injected client
  open too, and a roster derived from the constructors holds every sink to it, so *What this does
  not settle* is retired, the rejected roster bullet is struck with a pointer, and the "do NOT
  read this as the rule for another sink" line points to the new decision. The fence gains the
  fork clause and loses "This speaks for `RabbitMQSink` alone", which the new decision now says
  for every sink.

### 2026-11-29

- **The README's *Ownership* sentence now names its two exceptions** (the 1.3.0 release
  preparation, Andrew's decision; no sink changed, and nothing this decision rules on moved).
  The rule quoted at the head of this entry is the README's as it read when the choice was
  made. It now adds that `AzureEventHubsSink` closes a `producer=` it was passed and `NATSSink`
  a `client=` it was passed. *What this does not settle* is corrected to say so: the wording
  has moved, and the ruling on those two sinks is still open.

### 2026-11-27

- **Settled** by SPEC-107, on Andrew's answer of the same day. It supersedes the clause of
  SPEC-010 FR-006 that read "`close()` closes the channel and connection", which carried no
  ownership clause. `tests/test_sinks_rabbitmq.py` and `tests/test_rabbitmq_confirm.py` hold it,
  and `tests/integration/test_rabbitmq.py` against a real broker over a borrowed
  `pika.BlockingConnection`, for both values of `confirm`.
