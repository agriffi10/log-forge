"""KinesisSink — put event records to a Kinesis Data Stream (arch §8, §9.1, SPEC-010)."""

from __future__ import annotations

import json
from typing import TYPE_CHECKING, Any, Final, cast

from log_foundry import _diag
from log_foundry.sanitize import _int_text
from log_foundry.sinks import _engine
from log_foundry.sinks._chunk import chunk_items
from log_foundry.sinks._classify import aws_retryable, is_retryable
from log_foundry.sinks._encode import encode_round
from log_foundry.sinks._engine import emit_via_deliver, run_context
from log_foundry.sinks._extras import import_extra
from log_foundry.sinks._retry import exact_int, floor_count
from log_foundry.sinks._rounds import Called, Lost, mark_sent, settle_positional
from log_foundry.sinks.verdict import Outcome, SinkCounters, Verdict

if TYPE_CHECKING:
    import threading
    from collections.abc import Mapping

    from log_foundry.sinks._deferral import Deferral
    from log_foundry.sinks._engine import _Drops
    from log_foundry.sinks.base import SinkLosses

__all__ = ["KinesisSink"]

_SERVICE_MAX_BYTES: Final = 10_485_760
"""The most bytes Kinesis takes in one record and in one ``PutRecords`` request (SPEC-113 FR-006).

``PutRecords``, read on 2026-11-30: "Each record in the request can be as large as 10 MiB, up to
a limit of 10 MiB for the entire request, including partition keys". Not measured against a
stream. Every limit the sink applies is capped here, whatever a class attribute says.
"""

_LIMIT_FLOOR: Final = 1_048_576
"""The smallest ``max_record_bytes`` the sink accepts, a stream's least record limit, 1024 KiB.

``UpdateMaxRecordSize`` puts a stream's ``MaxRecordSizeInKiB`` "between 1024 and 10240 KiB", and
*Handle large records* sets a new stream's at 1 MiB, the value 1.x's
:attr:`KinesisSink.MAX_RECORD_BYTES` already held.
"""


class KinesisSink:
    """A :class:`~log_foundry.sinks.base.Sink` that writes events to a Kinesis Data Stream.

    This extends the durable-buffer path ``SQSSink`` established: a stream absorbs spikes and
    outages while a separate consumer drains it into ELK. ``boto3`` is the optional ``aws``
    extra, imported lazily inside the sink. The worst-case delay (SPEC-027 FR-005) is
    ``max_retries`` interruptible waits per run, 0.7 s at the defaults: it delivers through
    SPEC-072's engine (SPEC-074 FR-002), one call per chunk per round, the engine resending only
    the records the reply codes as failed.

    Attributes:
      log_foundry_counters: The engine's event totals, which :meth:`losses` reports.
      failed: Records the stream said failed or never answered for, ``failed_events`` less
        ``dropped_unadjudicated``, as 1.x kept the two apart; assignable.
      dropped_oversized: Records too large for the run's record limit to ever accept,
        ``max_record_bytes`` or :attr:`MAX_RECORD_BYTES`, counted only by a run that settled.
      dropped_unadjudicated: Records in a ``put_records`` response whose results array did not
        describe the chunk sent, so none could be paired to an outcome. A non-zero count means
        those records were abandoned without the stream ever confirming them — treat it as loss,
        and as a sign the client is not AWS-shaped.
      max_record_bytes: The record limit the caller passed, an exact ``int`` from 1,048,576 to
        10,485,760, or ``None`` for :attr:`MAX_RECORD_BYTES` (SPEC-113 FR-006).
      MAX_RECORDS: The most records one request carries, 500.
      MAX_REQUEST_BYTES: The request budget when the record limit is at most 5 MiB, 5,242,880
        bytes, 1.x's value.
      MAX_RECORD_BYTES: The record limit when ``max_record_bytes`` is ``None``, 1,048,576 bytes.

    **The limits are read once per run** (:meth:`_limits`). The record limit is
    ``max_record_bytes`` when it is not ``None``, else :attr:`MAX_RECORD_BYTES` read through
    ``self``, capped at :data:`_SERVICE_MAX_BYTES`. The request budget is the larger of
    :attr:`MAX_REQUEST_BYTES` and the record limit, capped there too, so every accepted record
    fits one request and a default caller's requests are what they were. **The default budget
    stays 5 MiB** although ``PutRecords`` documents 10 MiB: that figure has not been measured
    against a stream, and if the service still refused a request over 5 MiB, ``aws_retryable``
    would read the refusal as final and a whole chunk of up to 10 MiB would fail at once for every
    default caller. Raising the budget only with a record limit past 5 MiB puts that risk on the
    caller who configured a large-record stream, and no one else.

    The driver requirement satisfied (SPEC-028 FR-002): this sink takes **no** transport
    lock. ``boto3`` clients are documented thread-safe, this one is built once in
    ``__init__``, and the sink rebinds nothing after construction.

    It also **adds no post-close guard** (SPEC-032 FR-003): ``close()`` is a documented no-op,
    because the client is the caller's to release or the SDK's to reap, so a batch emitted
    afterwards still reaches the stream.


    It keeps **no** client buffer (SPEC-036 FR-002): the driver call returns only once the
    destination has the batch, so nothing is queued locally between emits.
    """

    MAX_RECORDS = 500
    MAX_REQUEST_BYTES = 5 * 1024 * 1024
    MAX_RECORD_BYTES = 1024 * 1024

    def __init__(
        self,
        stream_name: str,
        *,
        client: Any = None,
        partition_key_field: str = "trace_id",
        max_retries: int = 3,
        max_record_bytes: int | None = None,
    ) -> None:
        """Binds the sink to a stream.

        Args:
          stream_name: The stream to write to.
          client: A boto3-shaped Kinesis client, or ``None`` to build one lazily.
          partition_key_field: The event key used as the record's partition key.
          max_retries: Further rounds the engine gives the records still failing, floored at
            zero as ``Worker._emit`` floors its own (SPEC-021). Anything but an ``int`` is refused
            with ``TypeError`` (SPEC-066 FR-001), before any client is built; a ``bool`` or
            ``int`` subclass is read as the ``int`` it holds.
          max_record_bytes: The most bytes one record may cost, data and partition key, or
            ``None`` for :attr:`MAX_RECORD_BYTES` (SPEC-113 FR-006). Pass the stream's
            ``MaxRecordSizeInKiB`` times 1024. It is judged before any client is built, read
            through ``exact_int``, so a ``bool`` or ``int`` subclass is judged and stored as the
            exact ``int`` it holds, and refused outside 1,048,576 to 10,485,760, the range a
            stream's own limit takes. A limit past 5 MiB raises the request budget with it.

        Returns:
          None.

        Raises:
          TypeError: If ``max_retries`` is not an ``int`` (SPEC-066), or ``max_record_bytes`` is
            neither ``None`` nor an ``int``.
          ValueError: If ``max_record_bytes`` holds a number below 1,048,576 or above
            10,485,760; the message names the exact number.
          ImportError: If ``boto3`` is needed and the ``aws`` extra is not installed.
        """
        self.max_retries = floor_count(max_retries, 0, "max_retries", "KinesisSink")
        if max_record_bytes is not None:
            max_record_bytes = exact_int(max_record_bytes, "max_record_bytes", "KinesisSink")
            if max_record_bytes < _LIMIT_FLOOR or max_record_bytes > _SERVICE_MAX_BYTES:
                raise ValueError(
                    f"KinesisSink max_record_bytes must be from {_LIMIT_FLOOR} to "
                    f"{_SERVICE_MAX_BYTES} bytes, got {_int_text(max_record_bytes)}"
                )
        self._owns_client = client is None
        if client is None:
            client = import_extra("boto3", "aws").client("kinesis")
        self.stream_name = stream_name
        self.client = client
        self.partition_key_field = partition_key_field
        self.max_record_bytes = max_record_bytes
        self.log_foundry_stop_signal: threading.Event | None = None
        self.log_foundry_counters = SinkCounters()
        self.dropped_oversized = 0
        self.dropped_unadjudicated = 0

    @property
    def _counter_lock(self) -> threading.Lock:
        """The counters' lock, which every commit and ``losses()`` read takes.

        Assigning it replaces the counters' lock, so a test installing a counting lock here
        counts every acquisition the engine makes (SPEC-074 FR-001).

        Args:
          None.

        Returns:
          The lock.

        Raises:
          None.
        """
        return self.log_foundry_counters._counter_lock

    @_counter_lock.setter
    def _counter_lock(self, lock: threading.Lock) -> None:
        """Replaces the counters' lock.

        Args:
          lock: The new lock.

        Returns:
          None.

        Raises:
          None.
        """
        self.log_foundry_counters._counter_lock = lock

    @property
    def failed(self) -> int:
        """Records lost to an exhausted retry, a refused call or a raise, never the unadjudicated.

        The engine's ``failed_events`` less ``dropped_unadjudicated``: 1.x kept the two apart on
        the instance and summed them in ``losses().failed`` (SPEC-074 FR-001). Both are read
        under the counter lock, which the engine's one commit holds while it moves both, so a
        read never sees one moved and not the other.

        Args:
          None.

        Returns:
          The count.

        Raises:
          None.
        """
        with self._counter_lock:
            return self.log_foundry_counters.failed_events - self.dropped_unadjudicated

    @failed.setter
    def failed(self, value: int) -> None:
        """Sets the count under the counter lock, keeping the unadjudicated in ``losses()``.

        Args:
          value: The new count.

        Returns:
          None.

        Raises:
          None.
        """
        with self._counter_lock:
            self.log_foundry_counters.failed_events = value + self.dropped_unadjudicated

    def emit(self, batch: list[dict[str, object]]) -> None:
        """Delivers the batch through the engine inline, keeping the 1.x ``emit`` contract.

        An unadjudicable chunk is unknown, not nothing, and suppresses the raise: SPEC-018
        settled that such a chunk is abandoned rather than resent, because some of it may have
        landed. Every drop — oversize, unencodable — is counted and announced only when ``emit``
        returns; on the engine, only when the run settles.

        Args:
          batch: The events to write.

        Returns:
          None.

        Raises:
          SinkDeliveryError: When the run failed: nothing landed, something was still failing or
            refused, and nothing was unadjudicable (SPEC-026 FR-001).
        """
        emit_via_deliver(self, batch)

    def losses(self) -> SinkLosses:
        """Reports oversized and unencodable drops, abandoned records and unadjudicable chunks.

        The engine's totals (SPEC-074 FR-001): ``dropped`` folds in the events the encode step
        could not encode (SPEC-069 FR-001), and ``dropped_oversized`` still means oversize only.

        Args:
          None.

        Returns:
          The counters. ``failed`` sums the abandoned and the unadjudicated, since both are
          records the stream never confirmed; they stay apart on the instance because "the
          stream said these failed" and "the response did not describe them" have different
          remedies (SPEC-018).

        Raises:
          None.
        """
        return self.log_foundry_counters.losses()

    def deliver(self, batch: list[dict[str, object]]) -> Verdict:
        """Runs one round and reports each event's fate by index (SPEC-074 FR-002).

        Args:
          batch: The events.

        Returns:
          The round's verdict.

        Raises:
          None. A ``BaseException`` from the client propagates.
        """
        return _engine.one_round(self._round, batch)

    def _round(self, batch: list[dict[str, object]]) -> Verdict:
        """Sends every remaining chunk once and classifies every event of the round.

        Every event is encoded once per run (:func:`~log_foundry.sinks._encode.encode_round`),
        an unencodable one ``DROPPED`` with SPEC-069's line; :meth:`_records` drops one above the
        run's record limit; the rest are chunked with ``chunk_items`` under the run's request
        budget and each chunk sent once through :meth:`_send`, its reply settled positionally
        (:func:`settle_positional`). Both limits come from :meth:`_limits`, read by the run's
        first round and kept in its notes under ``"limits"``, so a limit changed mid-run reaches
        no round of it (SPEC-113 FR-006).

        Args:
          batch: The events this round is offered.

        Returns:
          A verdict with one outcome per event of ``batch``.

        Raises:
          None. A ``BaseException`` from the client propagates.
        """
        context = run_context()
        notes = context.notes(self)
        if "limits" not in notes:
            notes["limits"] = self._limits()
        record_limit, request_budget = cast("tuple[int, int]", notes["limits"])
        fates = [Outcome.DROPPED] * len(batch)
        pairs = encode_round(self, batch, self._encode, sink=_diag.type_name(self))
        records = self._records(pairs, context.drops(self), record_limit)
        lost = Lost(self)
        for chunk in chunk_items(
            records,
            max_count=self.MAX_RECORDS,
            max_bytes=request_budget,
            size_of=lambda pair: _record_size(pair[1]),
        ):
            positions = [position for position, _ in chunk]
            carried = [batch[position] for position in positions]
            sending = [record for _, record in chunk]
            mark_sent(self, carried)
            sent = self._send(sending)
            settle_positional(
                self,
                positions=positions,
                carried=carried,
                records=sending,
                error=sent.error,
                retryable=sent.retryable,
                response=sent.result,
                call="put_records",
                name="KinesisSink",
                count_key="FailedRecordCount",
                results_key="Records",
                fates=fates,
                lost=lost,
            )
        lost.register()
        return Verdict(outcomes=tuple(fates))

    def close(self) -> None:
        """Does nothing, since the sink buffers nothing internally (FR-001).

        Args:
          None.

        Returns:
          None.

        Raises:
          None.
        """

    def _encode(self, event: dict[str, object]) -> tuple[bytes, str]:
        """Encodes one event as its record data and partition key.

        Args:
          event: The event to encode.

        Returns:
          The UTF-8 JSON data and the partition key.

        Raises:
          TypeError: If the event is not JSON-serializable, which ``encode_round`` turns into a
            drop of this one event. Neither source of events produces one: assembly coerces every
            value (``sanitize``), and a ``TransformSink`` checks and coerces what its function
            returns (SPEC-058 FR-001).
        """
        data = json.dumps(event).encode("utf-8")
        return data, _partition_key(str(event.get(self.partition_key_field) or "log-foundry"))

    def _limits(self) -> tuple[int, int]:
        """Returns the run's record limit and request budget, in bytes (SPEC-113 FR-006).

        The record limit is ``max_record_bytes`` when it is not ``None``, otherwise
        :attr:`MAX_RECORD_BYTES` read through ``self``, so an instance assignment and a subclass
        override reach it as in 1.x; then the smaller of that and :data:`_SERVICE_MAX_BYTES`. The
        request budget is the larger of :attr:`MAX_REQUEST_BYTES` and the record limit, capped
        at :data:`_SERVICE_MAX_BYTES`, so every record the limit admits fits one request, and no
        request is costed past what ``PutRecords`` documents. The test is ``is None``, never
        truthiness.

        Args:
          None.

        Returns:
          ``(record limit, request budget)``.

        Raises:
          None.
        """
        limit = self.MAX_RECORD_BYTES if self.max_record_bytes is None else self.max_record_bytes
        record = min(limit, _SERVICE_MAX_BYTES)
        return record, min(max(self.MAX_REQUEST_BYTES, record), _SERVICE_MAX_BYTES)

    def _records(
        self,
        encoded: list[tuple[int, tuple[bytes, str]]],
        pending: Deferral | _Drops,
        limit: int,
    ) -> list[tuple[int, dict[str, Any]]]:
        """Builds the request entries, dropping any record too large to ever fit (FR-011).

        It takes what :meth:`_encode` built (SPEC-069 FR-001), so sizing and the oversize drop
        run over encoded forms and nothing here can fail on an event.

        A drop goes to ``pending`` rather than to the counter, so it is counted and announced
        only when ``emit`` returns (SPEC-059 FR-001) — on the engine, ``pending`` is the run
        context's ``SETTLED`` view, so only when the run settles (SPEC-074). Each dropped record's charged size
        is collected here, as the drop is decided, and the announcer writes one line per size —
        today's shape, each line naming its own record rather than the last one met.

        Args:
          encoded: Each encodable event's position in the round's batch with its data and partition key.
          pending: The run's ``SETTLED`` view, which holds every drop decided here until the run
            is known to settle.
          limit: The run's record limit, from :meth:`_limits`.

        Returns:
          The position and request entry of each record that can be sent.

        Raises:
          None.
        """
        records: list[tuple[int, dict[str, Any]]] = []
        oversized: list[int] = []
        for position, (data, key) in encoded:
            charged = len(data) + len(key.encode("utf-8"))
            if charged > limit:
                oversized.append(charged)
                continue
            records.append((position, {"Data": data, "PartitionKey": key}))
        if oversized:
            pending.count("dropped_oversized", len(oversized))
            pending.announce(lambda: self._announce_oversized(oversized, limit))
        return records

    def _announce_oversized(self, sizes: list[int], limit: int) -> None:
        """Writes one line per record dropped for exceeding the per-record limit (FR-011).

        Called after the count is committed, outside the counter lock, and only by a run that
        settled (SPEC-059 FR-001, SPEC-074).

        Args:
          sizes: The charged size of each dropped record, partition key included, in the order
            they were met.
          limit: The run's record limit, which the line names (SPEC-113 FR-006).

        Returns:
          None.

        Raises:
          None.
        """
        for size in sizes:
            _diag.lost(
                "event",
                1,
                f"KinesisSink, {size} bytes with its partition key exceeds the "
                f"{limit}-byte per-record limit",
            )

    def _retryable_error(self, err: Exception) -> bool:
        """Reports whether a failed call is worth another attempt (SPEC-070 FR-002).

        botocore's transient and throttling failures, through the predicate the four AWS sinks
        share (:func:`~log_foundry.sinks._classify.aws_retryable`); anything else — a
        ``ParamValidationError``, an ``AccessDenied``, a ``TypeError`` from the caller's own
        code — fails at once, counted and announced on its first attempt with no backoff wait.

        Args:
          err: The exception the attempt raised.

        Returns:
          True when another attempt may succeed.

        Raises:
          None. :func:`~log_foundry.sinks._classify.is_retryable` reads a raise here as False.
        """
        return aws_retryable(err)

    def _retryable_entry(self, entry: Mapping[str, object]) -> bool:
        """Reports whether a resend of one failed record may succeed: always (SPEC-070 FR-003).

        Kinesis ``PutRecords`` documents a record's ``ErrorCode`` as one of
        ``ProvisionedThroughputExceededException`` and ``InternalFailure``, each transient, so the
        vendor's whole per-record list is retryable. A code the page does not list — or one that
        is not a ``str`` — is retried too, bounded by ``max_retries``: the permanent kinds of
        failure on this service are reported as whole-request errors (``InvalidArgumentException``,
        the KMS errors), so the per-record channel carries what the service failed to do; the
        page's only remedy for a failed record is to resend it; and the two mistakes are not
        symmetric — an undocumented permanent code costs at most ``max_retries`` bounded, idle
        waits, while an undocumented transient code read as permanent loses records the service
        would have taken.

        It is asked only about a record the response marks failed, by a truthy ``ErrorCode``, and
        :meth:`_send` does not ask it: with every answer True the branch for False would be dead
        code. SPEC-072's engine takes no entry predicate, so nothing calls it; it is declared so the
        rule is written down where the sink's other predicate is.

        Args:
          entry: The failed record's result entry.

        Returns:
          True.

        Raises:
          None.
        """
        return True

    def _send(self, records: list[dict[str, Any]]) -> Called[object]:
        """Sends one chunk once (SPEC-074 FR-002); the reply is read by the round.

        Nothing here waits or retries: the engine resends a record the reply codes as failed in a
        later round. **A client exception costs this chunk, never the batch** (SPEC-048 FR-002),
        and is treated as **provable non-delivery** for it: SPEC-018's "unadjudicable" is a
        property of a *response*, and an exception is not one. A read timeout means the request
        went out and the reply was lost, so a resend may duplicate — taken because an unreachable
        endpoint is the common case. **The failed count and the coded records must agree**
        (SPEC-070 FR-003): the round passes the reply whole to ``adjudicate_positional`` with its
        count, and every disagreement is unadjudicated, never resent.

        Args:
          records: One chunk's request entries.

        Returns:
          The call's reply or its exception.

        Raises:
          None. ``Exception`` is caught rather than ``BaseException``, so a ``KeyboardInterrupt``
            or ``SystemExit`` still reaches the caller (SPEC-025 FR-004).
        """
        try:
            response = self.client.put_records(StreamName=self.stream_name, Records=records)
        except Exception as err:
            return Called(None, error=err, retryable=is_retryable(self._retryable_error, err))
        return Called(response)


MAX_PARTITION_KEY_BYTES = 256
"""This sink's ceiling on a ``PutRecords`` partition key, in UTF-8 bytes.

At or below the service's own limit, which its API reference states as 256 **characters**: a
byte bound is stricter for any non-ASCII key and therefore safe (2026-09-04 audit, N12).
"""


def _partition_key(raw: str) -> str:
    """Bounds a partition key to 256 UTF-8 **bytes**, at or below the service's 256-character limit.

    Both encodes carry an ``errors=`` and both are load-bearing. Assembly replaces a lone
    surrogate since SPEC-055 FR-001, so an event field cannot carry one — but this key is derived
    from whatever field the caller named, on a batch a ``TransformSink`` or a caller's own
    ``Sink`` may have rewritten after assembly, and a bare ``encode("utf-8")`` on a surrogate
    raises ``UnicodeEncodeError`` — a raw exception out of ``emit``, which is the failure SPEC-048
    exists to remove rather than introduce. ``errors="ignore"`` on the decode drops a character
    the byte cut landed inside, so the result always decodes cleanly.

    ``sanitize.truncate_str`` is the inventoried byte-bounded clipper and is deliberately **not**
    reused: it appends a truncation marker, and a marker inside a partition key changes the shard
    the record lands on.

    Args:
      raw: The derived key.

    Returns:
      The key, at most :data:`MAX_PARTITION_KEY_BYTES` UTF-8 bytes and always valid UTF-8.

    Raises:
      None.
    """
    encoded = raw.encode("utf-8", errors="replace")
    if len(encoded) <= MAX_PARTITION_KEY_BYTES:
        return encoded.decode("utf-8")
    return encoded[:MAX_PARTITION_KEY_BYTES].decode("utf-8", errors="ignore")


def _record_size(record: dict[str, Any]) -> int:
    """Measures one request entry, partition key included (SPEC-038 FR-009).

    ``PutRecords`` charges the partition key against the request limit (the run's budget, 5 MiB
    by default, SPEC-113 FR-006), and a key may be up to 256 characters at the service (bounded
    here to 256 bytes), so a 500-record request could understate itself by ~128 KB — enough to
    have the service reject a chunk this sink believed was inside the budget. ``SQSSink``
    charges its FIFO ids for the same reason and records the same rationale.

    The charge is the key's **UTF-8 byte length**, not its character count (SPEC-048 FR-003): the
    two differ for any non-ASCII key, and the service bills bytes. No ``errors=`` is needed here,
    because :func:`_partition_key` already built this value and its output always encodes cleanly.

    This applies to Kinesis alone: a Firehose record is ``{"Data": data}`` and that API has no
    partition key, so there is nothing there to charge.

    Args:
      record: One ``PutRecords`` entry.

    Returns:
      The bytes it contributes to the request.

    Raises:
      None.
    """
    return len(record["Data"]) + len(record["PartitionKey"].encode("utf-8"))
