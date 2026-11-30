"""LogstashSink — JSON lines to Logstash over HTTP or a raw TCP/UDP socket (arch §8, SPEC-009)."""

from __future__ import annotations

import json
from typing import TYPE_CHECKING, Unpack

from log_foundry import _diag, _lifecycle
from log_foundry.sinks._args import ReadOnlyCount, ReadOnlySeconds
from log_foundry.sinks._engine import emit_via_deliver
from log_foundry.sinks._socket import (
    DEFAULT_MAX_DATAGRAM_BYTES,
    SocketTransport,
    refuse_a_non_bool_ack_wait,
    require_ack_wait,
)
from log_foundry.sinks._wrapper import (
    ForwardedStopSignal,
    copy_budget,
    current_deliver,
    offered_counters,
)
from log_foundry.sinks.base import SinkLosses
from log_foundry.sinks.http import HTTPAuthKwargs, HTTPSink, _valid_url
from log_foundry.sinks.verdict import SinkCounters

if TYPE_CHECKING:
    import threading

    from log_foundry.sinks.verdict import Verdict

__all__ = ["LogstashSink"]

_BODY_FORMATS = frozenset({"json_array", "ndjson"})
"""The two HTTP wire forms, validated rather than passed through.

``HTTPSink._body`` branches on ``== "json_array"`` and treats everything else as NDJSON, so a
typo -- ``"json-array"`` -- would silently ship the exact body FR-003 exists to stop shipping,
against a destination that cannot parse it. A parameter documented as taking one of two values
refuses the third.
"""


class LogstashSink:
    """A :class:`~log_foundry.sinks.base.Sink` that ships JSON lines to Logstash (FR-005).

    Two mutually-exclusive modes are chosen at construction: with a URL the batch goes over HTTP,
    reusing the ``HTTPSink`` core, and with a host and port each event goes as one
    newline-terminated line over a raw TCP or UDP socket, reusing
    :class:`~log_foundry.sinks._socket.SocketTransport`. Either backend handles its own bounded
    retry and raises on total failure of its own accord, so ``emit`` needs no rule of its own.

    **What the Logstash side must be configured as** (SPEC-041 FR-003). In HTTP mode the default
    ``body_format="json_array"`` posts a JSON array as ``application/json``, which a **stock**
    ``http`` input parses into one event per element with no configuration at all. That is a
    change: this sink used to post NDJSON as ``application/x-ndjson``, which the ``http`` input's
    default ``additional_codecs`` map (``{"application/json" => "json"}``) does not cover, so the
    body fell through to the ``plain`` codec. Measured against Logstash 8.15 — a batch of three
    arrived as **one** event with the whole payload as text in ``message`` and every structured
    field gone.

    ``body_format="ndjson"`` restores the old wire form, and it is not merely legacy: an input
    configured ``additional_codecs => {"application/x-ndjson" => "json_lines"}`` -- the documented
    workaround for the behaviour above -- needs it. That setting **replaces** the default map
    rather than merging with it, so such an input parses NDJSON correctly and a JSON array
    incorrectly. The two configurations are mutually exclusive unless the input lists both, which
    is why the wire form is a parameter rather than a silent change.

    Socket mode is unaffected: it is newline-delimited either way, and a ``tcp``/``udp`` input
    uses the ``line``/``json_lines`` codec rather than ``additional_codecs``.

    In socket mode both IPv4 and IPv6 destinations are supported, over either transport
    (SPEC-031 FR-002): the UDP socket's address family is resolved from ``host`` rather than
    assumed, which is what an unconditional ``AF_INET`` used to make impossible.

    **A hostname that resolves to both families goes to IPv4**, because that is where every
    release before this one sent and moving it silently would strand a collector bound to
    ``0.0.0.0``. The consequence is the mirror case, stated because nothing else states it: a
    dual-stack *name* whose collector listens on IPv6 only will not be reached over UDP, and
    since UDP is unconnected that failure is silent — no exception, no counter. Give the IPv6
    literal, or a name with no ``A`` record, to select IPv6 for such a destination. TCP is
    unaffected either way; ``create_connection`` tries each candidate in turn.

    It takes **no** transport lock (SPEC-028 FR-002) of its own: whichever backend it built owns
    that decision — ``SocketTransport`` locks its sends, ``HTTPSink`` holds no transport to
    guard. The post-close rule follows the same split (SPEC-032 FR-004), and the two modes
    genuinely differ: in socket mode a batch after ``close()`` is refused with
    ``SinkDeliveryError`` and reopens nothing, while in HTTP mode ``close()`` released nothing
    and the batch still ships. Both are the backend's answer, correctly, rather than one this
    class invents on top.


    It keeps **no** client buffer (SPEC-036 FR-002): each ``emit`` hands its bytes to the
    socket before it returns, and no client object outlives it holding data. What the *network*
    then does with a datagram is not something a flush could hurry.

    **It delegates** :meth:`deliver` **to whichever backend offers it** (SPEC-075 FR-003). It
    decides nothing per event in either mode, so it is a pure delegate: its verdict is the
    backend's, unmapped. In socket mode the backend is the ``SocketTransport``, which defines
    ``deliver`` and deliberately no ``emit``, so SPEC-072's probe never offers it; this sink
    offers on the transport's counters from construction and calls the transport's ``deliver``
    directly, as ``SyslogSink`` does over the same transport. In HTTP mode it offers when the
    probe offers the ``HTTPSink``'s ``deliver`` at construction. Either way
    ``log_foundry_counters`` is the backend's own object, so the engine's totals, and every count
    the backend registers through the run context under its own name, land exactly where a run
    through the bare backend puts them, and the unchanged :meth:`losses` and :attr:`failed`
    report it. A socket-mode batch the worker delivers therefore runs through the engine inside
    SPEC-062's per-round prediction, and a lost event is counted once per batch rather than once
    per worker attempt.

    Attributes:
      log_foundry_counters: The backend's own counters when it offers ``deliver``, else
        ``None``, fixed at construction.
      log_foundry_stop_signal: This wrapper's own stop signal (SPEC-098), stored where the
        engine reads it statically and forwarded to the backend.
      max_retries: The ``max_retries`` the engine reads off the backend, copied at
        construction and read-only; ``None`` when this sink offers nothing.
      max_retry_after: The HTTP backend's ``max_retry_after`` as the engine reads it, copied and
        read-only as ``max_retries`` is; ``None`` in socket mode, whose transport has none.
    """

    log_foundry_stop_signal = ForwardedStopSignal()
    max_retries: ReadOnlyCount[int | None] = ReadOnlyCount("it is copied from the backend")
    max_retry_after = ReadOnlySeconds("it is copied from the backend")

    def __init__(
        self,
        url: str | None = None,
        *,
        host: str | None = None,
        port: int | None = None,
        transport: str | None = None,
        body_format: str = "json_array",
        timeout: float = 5.0,
        max_retries: int = 3,
        max_datagram_bytes: int | None = None,
        ack_wait: bool | None = None,
        **http_kwargs: Unpack[HTTPAuthKwargs],
    ) -> None:
        """Selects and builds exactly one backend.

        Args:
          url: The HTTP endpoint, selecting HTTP mode.
          host: The destination host, selecting socket mode.
          port: The destination port, selecting socket mode; an ``int`` in ``0``–``65535``,
            judged by the :class:`~log_foundry.sinks._socket.SocketTransport` socket mode builds
            (SPEC-066 FR-003).
          transport: ``"tcp"`` or ``"udp"`` in socket mode, or ``None`` for ``"tcp"``. The
            default is ``None`` rather than ``"tcp"`` so that an explicitly-passed value is
            distinguishable from one the caller never gave — SPEC-043's recorded limit, and what
            makes the refusal below total rather than partial.
          body_format: ``"json_array"`` (the default) or ``"ndjson"``. It selects the HTTP wire
            form and has **no effect** in socket mode, which is always newline-delimited — but it
            is *validated* in both, because a value this class silently ignores in one mode and
            silently misreads in the other is worse than a refusal. See the class docstring for
            what each one requires of the Logstash side; ``"ndjson"`` is the escape hatch for an
            input already configured with ``additional_codecs``.
          timeout: Seconds allowed per request or connection.
          max_retries: Retries the chosen backend makes, an ``int`` floored at zero; anything
            else is refused with ``TypeError`` by that backend, in either mode (SPEC-066 FR-001).
          max_datagram_bytes: In UDP socket mode, the largest datagram to attempt, or ``None``
            for :data:`DEFAULT_MAX_DATAGRAM_BYTES`; a frame over it is dropped and counted rather
            than sent, retried and abandoned (SPEC-038 FR-007). ``None`` by default for the reason
            ``transport`` is. Still ignored over TCP, which is a stream — that is a property of the
            transport the caller chose, not an argument the backend cannot use.
          ack_wait: In TCP socket mode, whether each round ends by waiting, up to 0.25 s, for the
            peer to acknowledge what it wrote, so frames a closed peer discarded are counted
            (SPEC-093 FR-001). ``None``, the default, waits; ``False`` checks once without
            waiting. Unlike ``max_datagram_bytes`` its default is ``None`` in every mode, so a
            ``bool`` given for UDP or beside ``url=`` is told from the default and refused with
            ``ValueError``; a value that is not a ``bool`` is a ``TypeError`` in every mode.
          **http_kwargs: Forwarded to :class:`~log_foundry.sinks.http.HTTPSink` in HTTP mode,
            typed as ``HTTPAuthKwargs`` (SPEC-051 FR-005) — every keyword it takes except
            ``body_format``, ``timeout`` and ``max_retries``, each a parameter of this sink's
            own: the last two because socket mode uses them, and ``body_format`` because it is
            validated in both modes and defaults differently here.

        Returns:
          None.

        Raises:
          TypeError: If ``ack_wait`` is neither ``None`` nor a ``bool``, in either mode and before
            any other argument is judged, or if ``max_retries``
            (either mode) or ``port`` (socket mode) is not an ``int``,
            or in HTTP mode a forwarded ``max_batch_count`` is not an ``int`` or
            ``max_retry_after`` not an ``int`` or ``float`` (SPEC-066), refused by the backend this
            sink builds.
          ValueError: If neither a URL nor a host and port were given; if ``body_format`` is
            neither ``"json_array"`` nor ``"ndjson"``; if a socket-only argument accompanies
            ``url=``; or if an HTTP-only keyword accompanies ``host=``/``port=``. The last two are
            SPEC-043's rule — an argument no selectable backend can consume is an error, not an
            ignore — applied in both directions (SPEC-049 FR-004): the four socket arguments this
            constructor used to discard in HTTP mode, and every ``**http_kwargs`` key, which
            ``SocketTransport`` takes none of, so a caller who meant one backend and selected the
            other is told rather than left to wonder. ``body_format`` is outside the second set: it
            is a documented no-effect switch in socket mode, validated there on purpose. A
            ``url`` the wrapped :class:`HTTPSink` would refuse is refused here first, so the
            message names this class rather than the one it wraps. Every other HTTP-mode refusal
            is the wrapped sink's, under its name — a forwarded ``auth`` beside an
            ``Authorization`` header in a forwarded ``headers``, in any case, among them.
        """
        refuse_a_non_bool_ack_wait(ack_wait, _diag.type_name(self))
        if body_format not in _BODY_FORMATS:
            raise ValueError(
                f"LogstashSink body_format must be one of {sorted(_BODY_FORMATS)}, "
                f"not {body_format!r}"
            )
        socket_only = {
            "host": host,
            "port": port,
            "transport": transport,
            "max_datagram_bytes": max_datagram_bytes,
            "ack_wait": ack_wait,
        }
        if url is not None:
            unusable = sorted(n for n, v in socket_only.items() if v is not None)
            if unusable:
                raise ValueError(
                    f"LogstashSink cannot apply {', '.join(unusable)} to the HTTP backend that "
                    "url= selects; drop them, or drop url= to use the socket backend"
                )
            _valid_url(url, _diag.type_name(self))
            self._http: HTTPSink | None = HTTPSink(
                url, body_format=body_format, timeout=timeout, max_retries=max_retries,
                **http_kwargs,
            )
            self._socket: SocketTransport | None = None
        elif host is not None and port is not None:
            if http_kwargs:
                raise ValueError(
                    f"LogstashSink cannot apply {', '.join(sorted(http_kwargs))} to the socket "
                    "backend that host= and port= select; drop them, or pass url= to use the "
                    "HTTP backend"
                )
            self._http = None
            wait_for_ack = require_ack_wait(
                ack_wait, _diag.type_name(self), transport if transport is not None else "tcp"
            )
            self._socket = SocketTransport(
                host,
                port,
                transport=transport if transport is not None else "tcp",
                timeout=timeout,
                max_retries=max_retries,
                max_datagram_bytes=(
                    max_datagram_bytes
                    if max_datagram_bytes is not None
                    else DEFAULT_MAX_DATAGRAM_BYTES
                ),
                frame=self._frame,
                sink_name=_diag.type_name(self),
                ack_wait=wait_for_ack,
            )
        else:
            raise ValueError("LogstashSink requires either url= (HTTP) or host= + port= (socket)")
        vars(self)["log_foundry_stop_signal"] = None
        backend: HTTPSink | SocketTransport | None = None
        if self._socket is not None:
            counters = self._socket.log_foundry_counters
            if type(counters) is SinkCounters:
                backend = self._socket
                self.log_foundry_counters: SinkCounters | None = counters
            else:
                self.log_foundry_counters = None
        else:
            self.log_foundry_counters = offered_counters(self._http)
            if self.log_foundry_counters is not None:
                backend = self._http
        copy_budget(self, backend)

    def emit(self, batch: list[dict[str, object]]) -> None:
        """Sends the batch over the configured backend (FR-005).

        The assertion narrows the type for mypy rather than checking at runtime: the constructor
        guarantees exactly one backend is set, and the branch above covers the other.

        In socket mode the inline adapter runs the engine over the transport,
        ``emit_via_deliver(self._socket, batch)`` (SPEC-074 FR-005), so this ``emit``'s 1.x
        contract is the engine's: a UDP frame over the datagram limit, and an event whose frame
        cannot be built (SPEC-069 FR-001), are counted and announced only when ``emit`` returns —
        on the engine, only when the run settles — on the transport's ledger, and a closed
        transport refuses even a batch of nothing encodable (FR-002). The HTTP branch delegates
        to ``HTTPSink.emit``, which runs the engine over its own round; the HTTP mode is
        ``HTTPSink._items``' twin rule.

        Args:
          batch: The events to ship. An empty batch is a no-op.

        Returns:
          None.

        Raises:
          SinkDeliveryError: If the backend delivered nothing, leaving nothing counted.
        """
        if not batch:
            return
        if self._http is not None:
            self._http.emit(batch)
        else:
            assert self._socket is not None  # noqa: S101
            emit_via_deliver(self._socket, batch)

    def deliver(self, batch: list[dict[str, object]]) -> Verdict:
        """Hands the round to the backend's ``deliver`` and returns its verdict (SPEC-075 FR-003).

        The verdict is the backend's own object, unmapped: this sink decides nothing per event.
        In socket mode it is the transport's ``deliver``; in HTTP mode the ``HTTPSink``'s, taken
        through the probe again on every call, so an ``HTTPSink`` whose counters were replaced
        since construction is refused rather than counted into two objects.

        Args:
          batch: The events. The list is not mutated.

        Returns:
          The backend's verdict.

        Raises:
          TypeError: When this sink offers no ``deliver`` (its backend offered none at
            construction), naming this class; or when the HTTP backend stopped offering since,
            naming its type.
          Exception: Whatever the backend's ``deliver`` raises, unchanged.
        """
        if self.log_foundry_counters is None:
            raise TypeError(
                f"{_diag._STR_STR(_diag._STORED_NAME(type(self)))} offers no deliver: its backend "
                "offered none at construction"
            )
        if self._socket is not None:
            return self._socket.deliver(batch)
        deliver = current_deliver(self._http, self.log_foundry_counters)
        if deliver is None:
            raise TypeError(
                f"{_diag._STR_STR(_diag._STORED_NAME(type(self._http)))} no longer offers "
                "deliver with the counters its LogstashSink holds"
            )
        return deliver(batch)

    def _frame(self, event: dict[str, object]) -> bytes:
        """Frames one event as a newline-terminated UTF-8 JSON line for the socket.

        Args:
          event: The event to frame.

        Returns:
          The exact bytes to put on the wire.

        Raises:
          TypeError: If the event is not JSON-serializable, which ``encode_round`` turns into a
            drop of this one event. Neither source of events produces one: assembly coerces every
            value (``sanitize``), and a ``TransformSink`` checks and coerces what its function
            returns (SPEC-058 FR-001).
        """
        return (json.dumps(event) + "\n").encode("utf-8")

    def close(self) -> None:
        """Closes whichever backend is held (FR-005).

        The two branches are deliberately not symmetric. The HTTP backend is a ``Sink`` and goes
        through ``_lifecycle.release``, so a forked child cannot release one it inherited
        (SPEC-042 FR-002); the socket is a ``SocketTransport`` this sink built and owns
        outright, which no sink-ownership record describes.

        Args:
          None.

        Returns:
          None.

        Raises:
          Exception: Whatever the backend raises on close.
        """
        if self._http is not None:
            _lifecycle.release(self._http, owner=self)
        elif self._socket is not None:
            self._socket.close()

    def _forward_stop_signal(self, signal: threading.Event | None) -> None:
        """Forwards the stop signal to the active backend.

        The library sets ``log_foundry_stop_signal`` on the configured sink (SPEC-027 FR-002),
        and since SPEC-098 it is this sink's own event, not the worker's.
        The engine's rounds over this sink read it from here, but the HTTP backend's own
        ``emit`` and the socket transport's inline engine wait too, on the 1.x path, so the
        signal is handed on to whichever backend is held.
        :class:`~log_foundry.sinks._wrapper.ForwardedStopSignal` has already stored it where the
        engine's static read finds it.

        Args:
          signal: The wrapper's own stop signal, which it forwards (SPEC-098): set when a
            shutdown starts, staying set for a delivery after it, and cleared when
            ``configure()`` installs the sink again; or ``None``.

        Returns:
          None.

        Raises:
          None.
        """
        if self._http is not None:
            self._http.log_foundry_stop_signal = signal
        elif self._socket is not None:
            self._socket.log_foundry_stop_signal = signal

    @property
    def failed(self) -> int:
        """Requests or messages abandoned past the retry bound, from the active backend.

        Args:
          None.

        Returns:
          The count.

        Raises:
          None.
        """
        return self._http.failed if self._http is not None else (
            self._socket.failed if self._socket is not None else 0
        )

    def losses(self) -> SinkLosses:
        """Delegates to whichever backend is held (SPEC-026 FR-002).

        Args:
          None.

        Returns:
          The active backend's counters. The zeroed fallback is unreachable, since the
          constructor sets exactly one backend.

        Raises:
          None.
        """
        if self._http is not None:
            return self._http.losses()
        if self._socket is not None:
            return self._socket.losses()
        return SinkLosses(dropped=0, failed=0, resent=0)
