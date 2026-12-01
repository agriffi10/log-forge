"""SentrySink — route error-level events to Sentry (arch §8, SPEC-009)."""

from __future__ import annotations

import json
import re
import threading
import uuid
from typing import Any, Final, Literal, get_args
from urllib.parse import urlsplit

from log_foundry import _diag, _lifecycle
from log_foundry.sinks._deferral import Deferral
from log_foundry.sinks._extras import import_extra
from log_foundry.sinks.base import SinkDeliveryError, SinkLosses
from log_foundry.sinks.http import (
    HTTPSink,
    _carries_userinfo,
    _unsendable_header,
    _valid_url,
)

__all__ = ["Backend", "SentrySink"]

Backend = Literal["auto", "sdk", "http"]
"""Which transport a :class:`SentrySink` uses.

Exported (SPEC-051 FR-004) because it is in a public signature: passing the literal is still
the ordinary way to call, but a caller annotating a variable that holds one needs the name.
"""

_BACKENDS: Final = get_args(Backend)

_Selected = Literal["sdk", "http"]
"""A backend actually chosen for one batch -- never ``"auto"``, which selects rather than is."""

_ABSENT: Final = object()
"""Sentinel telling an absent member from one whose value is ``None`` (SPEC-043 FR-001)."""

_PROJECT_ID = re.compile(r"[0-9]+")
"""A project id sent as written; any other the SDK's ``int`` reads is sent as ``int`` reads it."""

_LEVEL_RANK = {"DEBUG": 10, "INFO": 20, "WARNING": 30, "ERROR": 40, "CRITICAL": 50}
_SENTRY_LEVEL = {
    "DEBUG": "debug", "INFO": "info", "WARNING": "warning", "ERROR": "error", "CRITICAL": "fatal",
}


class SentrySink:
    """A :class:`~log_foundry.sinks.base.Sink` that captures qualifying events to Sentry (FR-011).

    It uses the ``sentry-sdk`` when one is installed *and able to deliver*, imported lazily inside
    the sink so importing this module never requires it. Otherwise it POSTs a Sentry envelope over
    HTTP to the DSN's ingest URL. Only events at or above the configured minimum level are sent.

    ``backend`` selects explicitly and ``"auto"`` is the default (SPEC-043 FR-002). An explicit
    selection is honoured rather than substituted: under ``"sdk"`` a client that cannot deliver is
    refused, never diverted to HTTP, and under ``"http"`` no client is held, consulted or flushed.
    What is built, and what each ``emit`` then does:

    ===========  ==========  ======  ==============  ===========  ==================================
    ``backend``  client?     DSN?    ``self.client`` ``_http``    Per emit
    ===========  ==========  ======  ==============  ===========  ==================================
    ``auto``     yes         yes     the client      built        SDK if it can deliver, else HTTP
    ``auto``     yes         no      the client      ``None``     SDK if it can deliver, else refuse
    ``auto``     no          yes     ``None``        built        HTTP
    ``auto``     no          no      —               —            ``ValueError`` at construction
    ``sdk``      yes         either  the client      ``None``     SDK if it can deliver, else refuse
    ``sdk``      no          either  —               —            ``ValueError`` at construction
    ``http``     rejected    yes     ``None``        built        HTTP
    ``http``     rejected    no      —               —            ``ValueError`` at construction
    ===========  ==========  ======  ==============  ===========  ==================================

    "Can deliver" is judged once per ``emit``, so an application that initialises the SDK after
    building this sink starts using it without rebuilding one. An argument whose only consumer is
    a backend this construction will never select is a ``ValueError`` rather than a silent
    ignore — ``opener`` where no HTTP fallback is built, ``client`` under ``"http"``. That is the
    defect this rule comes from: ``opener`` used to be accepted and then ignored whenever the SDK
    imported. ``max_retries`` is deliberately outside the rule, since its default cannot be told
    from an explicit pass of the same value.

    Attributes:
      client: The SDK object this sink captures through, or ``None`` when the HTTP fallback is
        the only backend it can select.
      sent: Events the SDK took an id for at capture, or the HTTP fallback sent. An event
        ``capture_event`` returned ``None`` for is never counted here (SPEC-093 FR-002).
      discarded: Events the Sentry SDK discarded at capture, its ``capture_event`` returning
        ``None``: an ignored error, ``before_send`` or an event processor dropping it, the error
        sample rate, or no transport. Reported by :meth:`losses` as ``dropped``, counted only when
        ``emit`` returns, with one line per batch. Sampling and ``before_send`` drops are counted
        here too, as Andrew chose on 2026-11-15, because ``None`` cannot tell them from an SDK that
        cannot deliver.
      skipped: Events below the minimum level, or without a usable level, that were not sent.
      transport_errors: Events whose send raised something other than an already-counted
        abandonment — an SDK fault, or an exception a caller-injected ``opener`` raises that
        ``HTTPSink`` does not catch.

    The driver requirement satisfied (SPEC-028 FR-002): this sink takes **no** transport
    lock. This sink owns no transport: it delegates to a ``sentry_sdk`` built for capture from any
    thread, or to an ``HTTPSink`` that builds a fresh request per call and rebinds nothing.
    Its counters take the counter lock like every other sink's.

    It also **adds no post-close guard** (SPEC-032 FR-003), for the same reason: neither backend
    holds anything ``close()`` releases, so a batch emitted afterwards still reaches Sentry.
    """

    def __init__(
        self,
        dsn: str | None = None,
        *,
        min_level: str = "ERROR",
        backend: Backend = "auto",
        client: Any = None,
        opener: Any = None,
        max_retries: int = 3,
    ) -> None:
        """Selects the SDK or the HTTP-envelope fallback and sets the level floor.

        The order is deliberate: an unknown ``backend`` is rejected first, then the arguments the
        selection cannot use, then the selections nothing can build. Several constructions trip a
        conflict *and* a refusal — any of them with no DSN, for instance — and each raises
        ``ValueError`` either way, so the conflict is reported first because it names an argument
        the caller can drop, where the refusal only says the selection cannot be built.

        Both backends this construction can select are built here rather than on first use. A
        fallback built lazily would miss the worker's one-shot ``log_foundry_stop_signal`` offer
        and stop being interruptible (SPEC-027), and it would rebind transport state inside
        ``emit``, contradicting this class's SPEC-028 exemption.

        Args:
          dsn: The Sentry DSN. It is required for the fallback, which needs it to know where to
            POST.
          min_level: The lowest level worth sending.
          backend: Which transport to use — ``"auto"``, ``"sdk"`` or ``"http"``.
          client: A ``sentry_sdk``-shaped object to use instead of importing one.
          opener: A ``urlopen``-shaped callable for the fallback, for tests.
          max_retries: Retries the fallback's HTTP transport makes, an ``int`` floored at zero;
            anything else is refused with ``TypeError`` by that transport (SPEC-066 FR-001),
            wherever this construction builds the fallback. Under ``backend="sdk"`` no fallback
            is built, nothing reads the value, and nothing judges it.

        Returns:
          None.

        Raises:
          TypeError: If the HTTP fallback is built and ``max_retries`` is not an ``int``
            (SPEC-066), refused by the :class:`~log_foundry.sinks.http.HTTPSink` it builds.
          ValueError: If ``backend`` is not one of the three names; if an argument cannot be used
            by any backend this construction can select; if the selection cannot be built —
            ``"sdk"`` with no client available, ``"http"`` with no DSN, or the default with
            neither; or if a DSN that **will be used** is malformed (SPEC-049 FR-004).

            That last is deliberately narrow. ``backend="sdk"`` never parses the DSN and never
            reads it — the envelope header that uses ``_dsn`` belongs to the HTTP fallback, which
            that backend does not build — so a malformed one there has no effect, and refusing it
            would invent a failure rather than report one. It is validated wherever it is actually
            parsed, which is every construction that builds the fallback.

            The fallback posts to the ingest URL exactly as the SDK builds it, an ``@`` in the
            DSN's path prefix included, which :class:`HTTPSink` refuses in any URL it is given:
            it is built on the URL with that ``@`` written ``%40``, which passes every one of its
            checks, and its ``url`` is then set to the ingest URL itself. The only literal ``@``
            an ingest URL can hold is in that prefix — the host's is refused by :func:`_parse_dsn`
            and the project id is an integer — so the two URLs differ there alone, and
            :func:`_parse_dsn` has already checked the real one. Three alternatives were
            rejected. A private ``HTTPSink`` subclass would change the ``type(self).__name__``
            in the fallback's stderr lines and join the roster of shipped subclasses the tests
            derive. A private keyword on ``HTTPSink.__init__`` would widen a public signature a
            roster test reads. And posting the ``%40`` form would send a different request from
            the SDK's.
        """
        if backend not in _BACKENDS:
            raise ValueError(f"SentrySink backend must be one of {_BACKENDS!r}, not {backend!r}")
        self._owns_client = client is None
        if client is not None and backend == "http":
            raise ValueError(
                "SentrySink(backend='http') never captures through a client; drop client= or "
                "select a backend that can use it"
            )
        if opener is not None and (backend == "sdk" or dsn is None):
            remedy = "drop backend='sdk'" if backend == "sdk" else "pass a dsn"
            raise ValueError(
                "SentrySink builds no HTTP fallback for this construction, so opener= would "
                f"never be called; {remedy}"
            )
        self._dsn = dsn
        self._backend = backend
        self._min_rank = _LEVEL_RANK.get(min_level.upper(), _LEVEL_RANK["ERROR"])
        self.sent = 0
        self.skipped = 0
        self.transport_errors = 0
        self.discarded = 0
        self._counter_lock = threading.Lock()
        self.client: Any = None if backend == "http" else (
            client if client is not None else _import_sdk()
        )
        self._http: HTTPSink | None = None
        self._auth_header = ""
        if backend == "sdk":
            if self.client is None:
                raise ValueError(
                    "SentrySink(backend='sdk') requires the sentry extra or an injected client="
                )
        elif dsn is None:
            if backend == "http":
                raise ValueError(
                    "SentrySink(backend='http') requires a dsn for the HTTP-envelope fallback"
                )
            if self.client is None:
                raise ValueError(
                    "SentrySink without sentry-sdk requires a dsn for the HTTP-envelope fallback"
                )
        else:
            ingest_url, self._auth_header = _parse_dsn(dsn)
            self._http = HTTPSink(
                ingest_url.replace("@", "%40"), opener=opener, max_retries=max_retries
            )
            self._http.url = ingest_url
        self._stop_signal: threading.Event | None = None

    def emit(self, batch: list[dict[str, object]]) -> None:
        """Captures each qualifying event via the SDK or the HTTP fallback (FR-011).

        One envelope goes per event, so an abandoned request is a per-event outcome: it is
        caught, counted, and only re-raised when the whole batch got through to nothing (SPEC-026
        FR-001). Letting the first failure propagate would hand the worker a batch whose earlier
        events Sentry had already accepted, and the retry would duplicate them.

        The backend is chosen once, before the loop, so one batch cannot split across transports
        partway through and so the client is probed once rather than per event.

        An event the SDK discarded at capture (SPEC-093 FR-002) is counted in ``discarded``
        through this call's ``Deferral``, so the count and its one line, ``lost N event(s);
        SentrySink, discarded by the Sentry SDK at capture``, land only when it returns. A batch
        with any discard returns, whatever else befell it: a resend would roll the sampler again
        and hand ``before_send`` an event it had already dropped. Its failures are counted at
        capture in ``transport_errors`` (or the HTTP fallback's ``failed``), as in 1.x.

        Args:
          batch: The events to consider.

        Returns:
          None.

        Raises:
          SinkDeliveryError: If every qualifying event failed to land and none was discarded,
            which includes the case where no backend can deliver at all (SPEC-043 FR-003). An
            event below the minimum level is skipped rather than lost, so a batch of nothing but
            skipped events is a successful emit — there was never anything to deliver.
        """
        backend = self._select_backend()
        attempted = delivered = discarded = 0
        with Deferral(self) as pending:
            for event in batch:
                if not self._qualifies(event):
                    with self._counter_lock:
                        self.skipped += 1
                    continue
                attempted += 1
                landed = self._capture(event, backend)
                if landed is None:
                    discarded += 1
                    continue
                if not landed:
                    continue
                with self._counter_lock:
                    self.sent += 1
                delivered += 1
            if discarded:
                pending.count("discarded", discarded)
                pending.announce(
                    lambda: _diag.lost(
                        "event", discarded, "SentrySink, discarded by the Sentry SDK at capture"
                    )
                )
            if attempted and not delivered and not discarded:
                raise SinkDeliveryError(
                    f"SentrySink delivered none of {attempted} qualifying event(s)"
                )

    def flush(self) -> None:
        """Pushes the Sentry SDK's own transport queue, which nothing else here ever does.

        SPEC-036 FR-002, and a case SPEC-042's measured roster of five did not reach: that roster
        was derived from what a *refused close* costs, and :meth:`close` releases nothing here, so
        this sink never appeared in it. ``capture_event`` hands to the SDK's **background
        transport** and returns, so without this hook an event accepted by Sentry's client was
        unreachable through ``log_foundry.flush()`` and went out only when the SDK's own timer or
        interpreter exit got to it.

        Only the injected-or-imported SDK client has a queue. The ``urllib`` fallback posts an
        envelope per event and holds nothing, so with no client this is correctly a no-op — and
        ``backend="http"`` holds none, which is what keeps this from pushing an application's own
        Sentry transport on behalf of a sink that never captures through it.

        A client the per-emit predicate currently reads as unable to deliver is still flushed: it
        may become usable before the next batch, and flushing one that cannot is a no-op anyway.

        ``Client.flush`` is probed by name, as every optional member the library calls on an object
        it does not own is: a stand-in ``client=`` satisfying only ``capture_event`` stays valid,
        which is what the injected-client tests use.

        **It cannot report a failure, and that is the SDK's shape rather than a choice here.**
        ``sentry_sdk.Client.flush`` logs a warning and returns ``None`` when its own timeout
        expires, so a queue the SDK just gave up on is indistinguishable from one it drained, and
        ``log_foundry.flush()`` reports success either way. Recorded rather than worked around: the
        alternatives are reading a private attribute or timing the call, and both would invent a
        verdict the SDK declines to give.

        Args:
          None.

        Returns:
          None.

        Raises:
          Exception: Whatever the SDK raises while flushing.
        """
        if self.client is None:
            return
        flush = getattr(self.client, "flush", None)
        if callable(flush):
            flush()

    def close(self) -> None:
        """Pushes the SDK transport, then forwards to the HTTP fallback (FR-012, SPEC-048 FR-005).

        **The flush comes first, and without it a final ``shutdown()`` stranded everything.**
        ``capture_event`` hands to the SDK's background transport and returns, so a process that
        calls ``shutdown()`` and freezes — the whole of the serverless path, where the SDK's own
        timer never fires again — left every captured event in the SDK's worker. :meth:`flush`
        already pushes that queue; this method reached only the ``urllib`` fallback, which holds
        nothing. Measured before the fix: 25 events captured, zero ``flush`` calls seen by the
        client during ``close()``.

        It is absorbed, because this is an isolation boundary and a failing flush must not stop
        the release below it. And it is **not** suppressed on a repeat close: this sink adds no
        post-close guard (SPEC-032 FR-003), so events can legitimately be captured between two
        closes, and a flag suppressing the second flush would strand exactly what this exists to
        un-strand. A repeat flush of a drained queue is a no-op.

        Idempotent, and it releases nothing — which is why the class docstring's post-close claim
        holds despite this method calling a ``close()``. ``HTTPSink.close`` is a documented no-op,
        since ``urllib`` builds a fresh connection per request; the forward exists so a future
        ``HTTPSink`` that *did* hold a pool would be released here rather than leaked. It goes
        through ``_lifecycle.release`` for that same future: the day the forward releases
        something is the day a forked child must not perform it (SPEC-042 FR-002).

        Args:
          None.

        Returns:
          None.

        Raises:
          None.
        """
        try:
            self.flush()
        except Exception as err:
            _diag.absorbed("closing SentrySink", err)
        if self._http is not None:
            _lifecycle.release(self._http, owner=self)

    @property
    def log_foundry_stop_signal(self) -> threading.Event | None:
        """This sink's own stop signal, forwarded to whatever actually holds the retry loop.

        The library sets this on the configured sink (SPEC-027 FR-002), and since SPEC-098 it is
        the sink's own event, not the worker's: every stop sets it, and a ``configure()`` that
        installs the sink again clears it. A wrapper is not
        where the waiting happens. Without the forward the attribute is set on an object that
        never waits, and the backoff one level down stays uninterruptible — which is the whole
        defect, moved rather than fixed.

        Args:
          None.

        Returns:
          The stop signal, or ``None`` if none was offered.

        Raises:
          None.
        """
        return self._stop_signal

    @log_foundry_stop_signal.setter
    def log_foundry_stop_signal(self, signal: threading.Event | None) -> None:
        """Forwards the stop signal to the HTTP fallback, which is what waits.

        Args:
          signal: The sink's own stop signal, which it forwards (SPEC-098): set when a shutdown
            starts, staying set for a delivery after it, and cleared when ``configure()``
            installs the sink again; or ``None``.

        Returns:
          None.

        Raises:
          None.
        """
        self._stop_signal = signal
        if self._http is not None:
            self._http.log_foundry_stop_signal = signal

    @property
    def failed(self) -> int:
        """Requests abandoned past the retry bound, on the HTTP fallback only.

        Args:
          None.

        Returns:
          The count.

        Raises:
          None.
        """
        return self._http.failed if self._http is not None else 0

    def losses(self) -> SinkLosses:
        """Reports envelopes abandoned past the retry bound (SPEC-026 FR-002).

        Args:
          None.

        Returns:
          The counters. ``skipped`` is deliberately not reported as ``dropped``: an event below
          the minimum level was never meant for Sentry, and reporting a configured filter as
          loss would make the alert idiom fire on every INFO log. What is reported is an
          abandoned envelope and an event whose send raised, on either transport, in ``failed``,
          and an event the SDK discarded at capture, in ``dropped`` (SPEC-093 FR-002), which
          includes one sampled out or dropped by ``before_send``; delivery the SDK accepts and
          then loses internally is the SDK's to report. ``resent`` is the HTTP backend's count
          of envelopes sent again after a send that may have landed them (SPEC-095). The
          backend's ``failed`` and ``resent`` are read together under its one lock, which one
          commit holds for both, then released before this sink's lock is taken, so the two
          never tear and no lock nests.

        Raises:
          None.
        """
        http, failed, resent = self._http, 0, 0
        if http is not None:
            with http._counter_lock:
                failed, resent = http.failed, http.log_foundry_counters.resent_events
        with self._counter_lock:
            return SinkLosses(
                dropped=self.discarded, failed=failed + self.transport_errors, resent=resent
            )

    def _capture(self, event: dict[str, object], backend: _Selected | None) -> bool | None:
        """Sends one event by the backend ``emit`` resolved for this batch.

        A ``None`` backend is refused here, before the ``try``, and moves nothing. Letting it fall
        into the envelope branch instead would reach ``_post_envelope``'s assertion, whose
        ``AssertionError`` the guard below counts as a ``transport_errors`` and announces through
        ``_diag`` — both forbidden for a refusal (SPEC-043 FR-003), because the caller is told by
        the ``SinkDeliveryError`` ``emit`` raises and counting it here would report one loss twice.
        The refusal stays inside the per-event loop so the level filter keeps running ahead of it
        and the raise names the qualifying count.

        The branch is on the resolved name rather than on ``self.client is not None``: that
        condition is still true under ``"auto"`` when the client cannot deliver, so it would take
        the SDK branch anyway and preserve the very defect this selection exists to fix.

        One guard covers both branches, catching ``Exception`` rather than an enumerated set.
        Anything escaping here propagates mid-batch and hands the worker a batch Sentry has
        already accepted the earlier events of, and the retry duplicates them. Enumerating was
        tried and was wrong twice over: the SDK branch is third-party code that can raise
        anything, and ``HTTPSink._send`` once caught only ``(URLError, OSError)``, so an
        ``IncompleteRead`` off ``response.read()`` came straight through. ``_send`` now catches
        every ``Exception`` before a status line, but :meth:`_post_envelope` asks it to re-raise
        one its predicate rejects, so that it is counted here on ``.transport_errors`` as before
        (SPEC-070 FR-001); the guard here therefore stays ``Exception``.

        Args:
          event: The event to send.
          backend: The backend ``emit`` resolved, or ``None`` when nothing can deliver.

        Returns:
          True when it landed, False when it did not, and ``None`` when the SDK's
          ``capture_event`` returned ``None``, discarding it (SPEC-093 FR-002). Any other return
          value, ``""`` and ``0`` included, reads as captured, as in 1.x.

        Raises:
          None. ``SinkDeliveryError`` is caught separately only because ``HTTPSink._send``
            has already counted and announced it, and counting it again would double-report.
            Only the exception type is ever written (arch §6).
        """
        if backend is None:
            return False
        try:
            if backend == "sdk":
                if self.client.capture_event(self._sentry_event(event)) is None:
                    return None
            else:
                self._post_envelope(event)
        except SinkDeliveryError:
            return False
        except Exception as err:
            with self._counter_lock:
                self.transport_errors += 1
            _diag.lost("event", 1, f"SentrySink, {_diag.type_name(err)}")
            return False
        return True

    def _select_backend(self) -> _Selected | None:
        """Picks the transport for one batch, or ``None`` when nothing can deliver.

        An explicit selection is honoured rather than substituted (SPEC-043 FR-002): ``"sdk"``
        against a client that cannot deliver returns ``None`` so the batch is refused, because a
        caller who named a backend and got a different one is this sink's original defect in a
        new place. ``"http"`` never consults the client, which is what keeps a held-but-unusable
        SDK out of the decision entirely.

        Args:
          None.

        Returns:
          ``"sdk"``, ``"http"``, or ``None`` when neither backend can deliver.

        Raises:
          None.
        """
        if self._backend == "http":
            return "http"
        if self.client is not None and self._client_can_deliver():
            return "sdk"
        if self._backend == "sdk":
            return None
        return "http" if self._http is not None else None

    def _client_can_deliver(self) -> bool:
        """Reports whether the held client has somewhere to send, not merely that it exists.

        Three states cannot deliver and only one of them reports itself inactive: an
        uninitialised process holds a ``NonRecordingClient`` (``is_active()`` false), while
        ``init()`` without a DSN and a client that has been ``close()``d both report themselves
        active with a ``None`` transport and drop every event silently. So the predicate takes
        both members, and it is the transport that binds — ``is_active()`` is a hardcoded class
        discriminator, kept because it is the SDK's documented answer and a future client may
        diverge, not because anything here can distinguish it from the transport alone.

        It descends first: ``__init__`` holds the ``sentry_sdk`` **module**, which publishes
        neither member, so a probe that read the held object would call the defective path usable
        and leave the defect in place. ``is_active`` is *called* rather than read, since a bound
        method is truthy and reading one yields a guard that can never fail; a non-callable
        ``is_active`` is treated as absent instead. Absence means usable throughout, which is what
        keeps an injected double, a pre-SPEC-043 client and a pre-2.0 SDK working — hence the
        sentinel, since an absent ``transport`` and a ``None`` one are opposite answers.

        Args:
          None.

        Returns:
          True when the client is worth capturing through.

        Raises:
          None. A probe may never be the reason a batch fails (SPEC-025), so a client that raises
            while being questioned is treated as usable and the fault is announced by type.
        """
        try:
            target = self.client
            descend = getattr(target, "get_client", None)
            if callable(descend):
                descended = descend()
                if descended is not None:
                    target = descended
            is_active = getattr(target, "is_active", None)
            if callable(is_active) and not is_active():
                return False
            return getattr(target, "transport", _ABSENT) is not None
        except Exception as err:
            _diag.absorbed("probing the Sentry client", err, "it is treated as usable")
            return True

    def _qualifies(self, event: dict[str, object]) -> bool:
        """Reports whether an event is at or above the configured level floor.

        Args:
          event: The event to test.

        Returns:
          True when it should be sent.

        Raises:
          None.
        """
        level = event.get("level")
        if not _diag.is_a(level, str):
            return False
        return _LEVEL_RANK.get(level.upper(), -1) >= self._min_rank

    def _sentry_event(self, event: dict[str, object]) -> dict[str, object]:
        """Converts an event into Sentry's event shape, with the whole event as ``extra``.

        Args:
          event: The event to convert.

        Returns:
          The Sentry event.

        Raises:
          None.
        """
        level = event.get("level")
        sentry_level = _SENTRY_LEVEL.get(level.upper(), "error") if _diag.is_a(level, str) else (
            "error"
        )
        return {
            "message": event.get("message", ""),
            "level": sentry_level,
            "logger": "log_foundry",
            "extra": event,
        }

    def _post_envelope(self, event: dict[str, object]) -> None:
        """POSTs one event as a Sentry envelope over the HTTP fallback.

        The assertion narrows the type for mypy rather than checking at runtime: the HTTP
        transport is set in the constructor whenever the path that reaches here is in use, which
        is true because ``_capture`` refuses a ``None`` backend before reaching this branch and
        ``_select_backend`` only answers ``"http"`` where one was built.

        The response body is never read here: Sentry's status is its whole answer, so a ``2xx``
        envelope whose body could not be read counts as sent, as any other ``2xx`` does.

        ``count_unexpected=False`` keeps an exception the held sink's predicate rejects on this
        sink's own ``.transport_errors`` (SPEC-070 FR-001): ``_send`` re-raises it unchanged after
        its one attempt, uncounted, and :meth:`_capture` counts it as it always has. A transport
        error is retried and, past the bound, counted on the held sink's ``failed``, as before.
        An opener that raises a ``SinkDeliveryError`` itself is the one exception to the
        re-raise: :meth:`_capture` reads that type as already counted, so ``_send`` abandons it
        through the held sink instead — one request, counted once on its ``failed``, one line —
        rather than letting it pass uncounted by either sink.

        Args:
          event: The event to send.

        Returns:
          None.

        Raises:
          SinkDeliveryError: If the request was abandoned past the retry bound.
          Exception: Whatever the opener raised that the held sink does not retry, unchanged.
        """
        assert self._http is not None  # noqa: S101
        header = {"event_id": uuid.uuid4().hex, "dsn": self._dsn}
        item_header = {"type": "event"}
        body = (
            json.dumps(header) + "\n"
            + json.dumps(item_header) + "\n"
            + json.dumps(self._sentry_event(event)) + "\n"
        ).encode("utf-8")
        self._http._send(
            body,
            content_type="application/x-sentry-envelope",
            extra_headers={"X-Sentry-Auth": self._auth_header},
            count_unexpected=False,
        )


def _import_sdk() -> Any:
    """Imports ``sentry_sdk`` lazily.

    Args:
      None.

    Returns:
      The module, or ``None`` if the optional extra is not installed.

    Raises:
      None.
    """
    try:
        return import_extra("sentry_sdk", "sentry")
    except ImportError:
        return None


def _parse_dsn(dsn: str) -> tuple[str, str]:
    """Derives the ingest URL and auth header from a Sentry DSN, or refuses it.

    **The refusal is what makes this docstring true** (SPEC-049 FR-004). It has always documented
    a ``ValueError``, and ``urlparse`` almost never raises one: a DSN with no scheme, no host or no
    public key parsed happily into an ingest URL of ``://None/api//envelope/`` and an auth header
    reading ``sentry_key=None``, and the sink then posted every event to a URL that cannot exist,
    for the life of the process. All four parts are required here instead.

    **The URL is the one Sentry's SDKs build** (``sentry_sdk.utils.Dsn``): the path's last
    segment is the project id and whatever precedes it is a prefix placed before ``api/``, so
    ``https://k@h/prefix/1`` posts to ``/prefix/api/1/envelope/``. This sink built
    ``/api/prefix/1/envelope/`` before, a path the SDKs never use. A DSN with no prefix builds the
    URL it always did, ``//1`` included, which the SDK would send to ``//api/1/envelope/`` and
    this sink keeps at ``/api/1/envelope/``, so a prefix made only of slashes is no prefix. The
    DSN is split with ``urlsplit``, as the SDK splits it, rather than ``urlparse``, which cut
    ``;x`` from the last segment and sent project ``1;x``'s events to project ``1``. A project id
    is refused exactly where the SDK refuses it, where ``int`` cannot read it: ``..`` reached
    ``/api/../envelope/``. Refusing more than that would refuse, under the default ``auto``
    backend, a DSN whose events the SDK delivers, since this fallback is built whenever a ``dsn``
    is given. ASCII digits are sent as written, so ``01`` keeps the URL it had where the SDK
    sends ``1``; any other id ``int`` reads — ``+1``, `` 1``, ``1_0``, non-ASCII digits — is sent
    as the SDK sends it, ``str(int(id))``. An IPv6 host is put back in brackets, which ``hostname``
    strips: ``[2001:db8::1]`` otherwise reached ``http.client`` as host ``2001:db8:`` on port
    ``1``. The SDK has that defect too, and it is not copied. A port is kept whenever the DSN
    names one: ``0`` was dropped as falsy, so ``https://k@h:0/1`` posted to the default port where
    the SDK posts to ``h:0``, which never delivers, and it is now refused as a port no socket can
    reach. An ``@`` in the path prefix is kept too, since the SDK posts there, so the ingest URL is
    checked with ``path_at`` (:func:`~log_foundry.sinks.http._valid_url`).

    Args:
      dsn: The Sentry DSN.

    Returns:
      The envelope ingest URL and the ``X-Sentry-Auth`` header value.

    Raises:
      ValueError: If the DSN lacks a scheme, a host, a public key or a project id, the project
        id is not an integer ``int`` can read, the port is ``0``, or the ingest URL or auth
        header it derives could not be sent —
        checked here, under ``dsn``, because :class:`HTTPSink` would otherwise refuse a URL the
        caller never wrote under its own name, and the header only fails at ``emit``. A DSN
        ``urlsplit`` cannot read — an unclosed IPv6 bracket, a port past ``65535``, a bracketed
        host that is no IP address, a character NFKC turns into a delimiter — is refused naming
        ``dsn`` too, and so is a host holding an ``@`` once percent-decoded, which ``urllib``
        decodes into the host it connects to. **No refusal echoes the DSN or chains an exception
        that does**: the public key is in it, and ``urlsplit``'s own error quotes the whole netloc
        for an NFKC character, key included, and on some Python releases (3.13.1, for one) the
        bracketed text for a bad bracket, which in ``https://[key]@h/1`` is the key — so the
        reason is fixed text, raised outside the ``except``. A user before the ``@`` is not refused: by Sentry's format it is the key.
    """
    try:
        parsed = urlsplit(dsn)
        port = f":{parsed.port}" if parsed.port is not None else ""
    except ValueError:
        unreadable = True
    else:
        unreadable = False
    if unreadable:
        raise ValueError(
            "SentrySink dsn is not a URL urlsplit can read: an unclosed IPv6 bracket, a port "
            "that is not a number from 0 to 65535, a bracketed host that is not an IP address, "
            "or a character NFKC normalization turns into a URL delimiter"
        )
    missing = [
        name
        for name, value in (
            ("scheme", parsed.scheme),
            ("host", parsed.hostname),
            ("public key", parsed.username),
            ("project id", parsed.path.lstrip("/")),
        )
        if not value
    ]
    if missing:
        raise ValueError(f"SentrySink dsn is missing its {', '.join(missing)}")
    head, _, project = parsed.path.rpartition("/")
    if not _PROJECT_ID.fullmatch(project):
        try:
            project = str(int(project))
        except ValueError:
            raise ValueError(
                "SentrySink dsn project id must be an integer, the last segment of the DSN's path"
            ) from None
    prefix = f"{head}/" if head.strip("/") else "/"
    host = parsed.hostname or ""
    if ":" in host:
        host = f"[{host}]"
    ingest_url = f"{parsed.scheme}://{host}{port}{prefix}api/{project}/envelope/"
    auth_header = f"Sentry sentry_key={parsed.username}, sentry_version=7, sentry_client=log-foundry"
    if _carries_userinfo(ingest_url):
        raise ValueError(
            "SentrySink dsn host must not hold an '@', percent-encoded or not: urllib decodes it "
            "into the host name it connects to"
        )
    _valid_url(ingest_url, "SentrySink", name="dsn", path_at=True)
    failure = _unsendable_header("X-Sentry-Auth", auth_header)
    if failure:
        raise ValueError(f"SentrySink dsn public key cannot be sent over HTTP ({failure})")
    return ingest_url, auth_header
