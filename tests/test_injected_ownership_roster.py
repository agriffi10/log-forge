"""SPEC-118 FR-002 — a sink's own ``close()`` leaves every injected resource open, held per sink.

The ownership rule (ruling Q10, 2026-11-30): a sink that was handed an object whose lifetime the
caller manages makes no close-like call on it in its own ``close()``, and calls on it only what the
README's *Ownership* sentence allows. This roster derives which constructor arguments hand a sink
such an object and checks each one behaviourally.

**Population, derived.** Every public class in ``src/log_foundry/sinks/*.py`` that defines or
inherits ``emit``. A base named in a class statement is resolved among the classes of every module
the scan parses, through the name its module imports it under (``from log_foundry.sinks.http
import HTTPSink``, a relative import, an ``as`` alias, or ``module.Class``), so membership does not
depend on which file a base sits in. A class's parameters come from the ``__init__`` it defines or,
when it defines none, from the nearest base's (left to right, depth first, within the scan).
``base.Sink``, the ``Protocol``, is a member with no ``__init__`` and contributes nothing; it is
left in rather than excluded by name.

**Candidates.** Every parameter, ``self`` excepted, read from ``posonlyargs``, ``args``,
``kwonlyargs``, ``vararg`` and ``kwarg`` with its annotation, whose annotation is not a plain
value. A plain annotation uses only the names in :data:`PLAIN`, with their subscripts and unions;
``Literal``'s arguments are values and are not read; a string annotation is parsed and read. A
missing annotation is a candidate, and so is ``object`` anywhere, even inside a subscript.

**Classification.** :data:`CLASSIFIED` maps each candidate's name to one of five classes. Only a
``RESOURCE`` row is checked: the roster builds the sink over a recording double for that argument
(:data:`BUILDERS`), makes one ``emit`` of one event, asserting it reached the double, then calls
the sink's own ``close()`` and asserts (a) no close-like call (:data:`CLOSE_LIKE`) on the
injected object or on an object it already held, (b) every other call is in the row's allowed set
(:data:`ALLOWED`), and (c) the double is still usable afterwards.

**What the recording proxy sees, and its one false positive.** Calls are recorded from
construction on, but classified, and the closed latch armed, only once ``close()`` begins: a
SQLite connection's ``with conn:`` during ``_ensure_schema`` runs ``__exit__``, which commits and
does not close. Inside ``close()`` an ``__exit__`` is classified close-like, so a future
``SQLiteSink.close`` that wrote ``with self._conn:`` would fail its row here although
``sqlite3.Connection.__exit__`` commits and does not close; that row would then need ``__exit__``
in its allowed set, with the reason written beside it. Return values are never wrapped: a
channel, cursor, pipeline, batch, collection or publish future the sink obtained from the injected
object is the sink's own, and closing it is allowed. An object the caller's object already held,
such as a logger's handler, is declared by its builder and recorded under the same row.

**Fails closed** on a candidate with no row, a table name matching no candidate, a ``RESOURCE``
row with no builder, a builder with no row, and an ``emit`` that handed the double nothing. The
``client``, ``producer`` and ``connection`` rows are held equal to
``tests/test_injected_client_roster.py``'s ``EXPECTED_CLASSES``, and the ``RESOURCE`` rows to
:data:`EXPECTED_RESOURCE_ROWS`, so neither roster can drift from the other or shrink silently.

**Its bound.** It reads ``sinks/*.py`` and no subpackage; it follows a base only through a class
statement in a parsed module; and it checks a sink's own ``close()`` only, never the exit's
closes, which ``tests/test_handed_sink_exit_close.py`` holds. Serves invariant 6.
"""

from __future__ import annotations

import ast
import asyncio
import importlib
import logging
import sys
import textwrap
import uuid
from dataclasses import dataclass, field
from typing import TYPE_CHECKING, Any, Literal, Self

import pytest

import sink_rigs
from conformance_backend import Backend
from conformance_doubles import Handler, NATSClient, SentrySDK
from test_injected_client_roster import _SINKS, EXPECTED_CLASSES

if TYPE_CHECKING:
    from collections.abc import Callable, Iterator
    from pathlib import Path

RosterClass = Literal["RESOURCE", "CALLABLE", "CHILD_SINK", "FORWARDED", "VALUE"]

PLAIN = frozenset(
    {
        "str",
        "int",
        "float",
        "bool",
        "bytes",
        "None",
        "dict",
        "list",
        "tuple",
        "Mapping",
        "Sequence",
        "Literal",
    }
)
"""The names a plain-value annotation may use; ``object`` is deliberately absent."""

CLASSIFIED: dict[str, RosterClass] = {
    "client": "RESOURCE",
    "producer": "RESOURCE",
    "connection": "RESOURCE",
    "stream": "RESOURCE",
    "logger": "RESOURCE",
    "opener": "CALLABLE",
    "fn": "CALLABLE",
    "on_close": "CALLABLE",
    "predicate": "CALLABLE",
    "message_group_id": "CALLABLE",
    "message_deduplication_id": "CALLABLE",
    "inner": "CHILD_SINK",
    "sinks": "CHILD_SINK",
    "http_kwargs": "FORWARDED",
    "backend": "VALUE",
    "producer_config": "VALUE",
}
"""FR-002's classification table, by parameter name."""

CLOSE_LIKE = frozenset(
    {
        "close",
        "aclose",
        "stop",
        "disconnect",
        "shutdown",
        "terminate",
        "drain",
        "release",
        "dispose",
        "__exit__",
        "__aexit__",
    }
)
"""A call that ends an object's life for everyone holding it."""

ALLOWED: dict[str, frozenset[str]] = {
    "KafkaSink": frozenset({"flush"}),
    "StdoutSink": frozenset({"flush"}),
    "StderrSink": frozenset({"flush"}),
    "SentrySink": frozenset({"flush"}),
    "PostgresSink": frozenset({"commit"}),
    "SQLiteSink": frozenset({"commit"}),
}
"""What a sink's own ``close()`` may call on an injected resource; every other row, nothing."""

EXPECTED_RESOURCE_ROWS = frozenset(
    {
        "clickhouse.py:ClickHouseSink.client",
        "eventhubs.py:AzureEventHubsSink.producer",
        "firehose.py:FirehoseSink.client",
        "kafka.py:KafkaSink.producer",
        "kinesis.py:KinesisSink.client",
        "logging_sink.py:LoggingSink.logger",
        "mongodb.py:MongoDBSink.client",
        "nats.py:NATSSink.client",
        "postgres.py:PostgresSink.connection",
        "pubsub.py:GooglePubSubSink.client",
        "rabbitmq.py:RabbitMQSink.connection",
        "redis.py:RedisListSink.client",
        "redis.py:RedisStreamsSink.client",
        "sentry.py:SentrySink.client",
        "sns.py:SNSSink.client",
        "sqlite.py:SQLiteSink.connection",
        "sqs.py:SQSSink.client",
        "stdout.py:StderrSink.stream",
        "stdout.py:StdoutSink.stream",
    }
)
"""The ``RESOURCE`` rows on the tree SPEC-118 was built on: a new one is a visible edit here."""


# --- the scan ----------------------------------------------------------------------------------


@dataclass
class _Class:
    """One class statement of a parsed module."""

    file: str
    name: str
    node: ast.ClassDef
    bases: list[tuple[str, str]] = field(default_factory=list)


@dataclass
class Scan:
    """What the scan derived from one directory.

    Attributes:
      population: ``file:Class`` of every public class defining or inheriting ``emit``.
      candidates: ``file:Class.param -> param`` for every candidate parameter of the population.
    """

    population: set[str] = field(default_factory=set)
    candidates: dict[str, str] = field(default_factory=dict)


def _imports(tree: ast.Module) -> tuple[dict[str, tuple[str, str]], dict[str, str]]:
    """Returns the module's imported names and module aliases, each to a parsed-module stem.

    A ``from X import Y as Z`` binds ``Z`` to ``(last component of X, Y)``; an ``import X as m``
    binds ``m`` to the last component of ``X``. Whether that stem is a parsed module is decided by
    the caller.
    """
    names: dict[str, tuple[str, str]] = {}
    modules: dict[str, str] = {}
    for node in tree.body:
        if isinstance(node, ast.ImportFrom) and node.module is not None:
            stem = node.module.rsplit(".", 1)[-1]
            for alias in node.names:
                names[alias.asname or alias.name] = (stem, alias.name)
        elif isinstance(node, ast.ImportFrom):
            for alias in node.names:
                modules[alias.asname or alias.name] = alias.name
        elif isinstance(node, ast.Import):
            for alias in node.names:
                modules[alias.asname or alias.name.rsplit(".", 1)[-1]] = alias.name.rsplit(".", 1)[
                    -1
                ]
    return names, modules


def _annotation_names(node: ast.expr | None) -> set[str] | None:
    """The names an annotation uses, or ``None`` when it has none (a missing annotation)."""
    if node is None:
        return None
    found: set[str] = set()

    def visit(expr: ast.AST) -> None:
        if isinstance(expr, ast.Constant):
            if isinstance(expr.value, str):
                visit(ast.parse(expr.value, mode="eval").body)
            return
        if isinstance(expr, ast.Name):
            found.add(expr.id)
            return
        if isinstance(expr, ast.Attribute):
            found.add(ast.unparse(expr))
            return
        if isinstance(expr, ast.Subscript):
            visit(expr.value)
            head = expr.value
            if isinstance(head, ast.Name | ast.Attribute) and ast.unparse(head).endswith("Literal"):
                return
            visit(expr.slice)
            return
        for child in ast.iter_child_nodes(expr):
            visit(child)

    visit(node)
    return found


def is_candidate(annotation: ast.expr | None) -> bool:
    """Whether a parameter with this annotation hands the sink an object rather than a value."""
    names = _annotation_names(annotation)
    return names is None or not names <= PLAIN


def scan(root: Path) -> Scan:
    """Derives the population and its candidate parameters from every ``*.py`` under ``root``."""
    classes: dict[tuple[str, str], _Class] = {}
    for path in sorted(root.glob("*.py")):
        tree = ast.parse(path.read_text(encoding="utf-8"))
        names, modules = _imports(tree)
        stem = path.stem
        local = {n.name for n in tree.body if isinstance(n, ast.ClassDef)}
        for node in tree.body:
            if not isinstance(node, ast.ClassDef):
                continue
            info = _Class(path.name, node.name, node)
            for base in node.bases:
                if isinstance(base, ast.Name) and base.id in local:
                    info.bases.append((stem, base.id))
                elif isinstance(base, ast.Name) and base.id in names:
                    info.bases.append(names[base.id])
                elif (
                    isinstance(base, ast.Attribute)
                    and isinstance(base.value, ast.Name)
                    and base.value.id in modules
                ):
                    info.bases.append((modules[base.value.id], base.attr))
            classes[(stem, node.name)] = info

    def defines(info: _Class, method: str) -> ast.FunctionDef | ast.AsyncFunctionDef | None:
        return next(
            (
                n
                for n in info.node.body
                if isinstance(n, ast.FunctionDef | ast.AsyncFunctionDef) and n.name == method
            ),
            None,
        )

    def emits(key: tuple[str, str], seen: frozenset[tuple[str, str]]) -> bool:
        info = classes.get(key)
        if info is None or key in seen:
            return False
        if defines(info, "emit") is not None:
            return True
        return any(emits(base, seen | {key}) for base in info.bases)

    def init_of(
        key: tuple[str, str], seen: frozenset[tuple[str, str]]
    ) -> ast.FunctionDef | ast.AsyncFunctionDef | None:
        info = classes.get(key)
        if info is None or key in seen:
            return None
        own = defines(info, "__init__")
        if own is not None:
            return own
        for base in info.bases:
            found = init_of(base, seen | {key})
            if found is not None:
                return found
        return None

    result = Scan()
    for key, info in classes.items():
        if info.name.startswith("_") or not emits(key, frozenset()):
            continue
        result.population.add(f"{info.file}:{info.name}")
        init = init_of(key, frozenset())
        if init is None:
            continue
        args = init.args
        params = [*args.posonlyargs, *args.args, *args.kwonlyargs]
        params += [a for a in (args.vararg, args.kwarg) if a is not None]
        for param in params:
            if param.arg == "self" or not is_candidate(param.annotation):
                continue
            result.candidates[f"{info.file}:{info.name}.{param.arg}"] = param.arg
    return result


def classify(found: Scan, table: dict[str, RosterClass]) -> list[str]:
    """Findings for a candidate with no row and for a row matching no candidate."""
    findings = [
        f"{row}: no row in the classification table"
        for row, name in sorted(found.candidates.items())
        if name not in table
    ]
    used = set(found.candidates.values())
    findings += [
        f"{name}: a classification-table name that matches no candidate"
        for name in sorted(table)
        if name not in used
    ]
    return findings


def resource_rows(found: Scan, table: dict[str, RosterClass]) -> set[str]:
    """The ``file:Class.param`` of every candidate the table classes ``RESOURCE``."""
    return {row for row, name in found.candidates.items() if table.get(name) == "RESOURCE"}


def check_builders(rows: set[str], builders: dict[str, object]) -> list[str]:
    """Findings for a ``RESOURCE`` row with no builder and a builder with no row."""
    findings = [f"{row}: a RESOURCE row with no builder" for row in sorted(rows - set(builders))]
    findings += [
        f"{row}: a builder for a row that does not exist" for row in sorted(set(builders) - rows)
    ]
    return findings


# --- the recording proxy and the behavioural check --------------------------------------------


class _ClosedDoubleError(RuntimeError):
    """What a recorded double raises on any use after a close-like call, as a closed client does."""


class Recorded:
    """Wraps a double, logging every method called on it by name, closing it on a close-like call.

    Attributes:
      label: How a finding names this object.
      calls: ``(name, armed)`` per call, in order.
    """

    def __init__(self, target: object, label: str) -> None:
        object.__setattr__(self, "_target", target)
        object.__setattr__(self, "label", label)
        object.__setattr__(self, "calls", [])
        object.__setattr__(self, "_armed", False)
        object.__setattr__(self, "_closed", False)

    def arm(self) -> None:
        """Starts classifying calls and arms the closed latch; ``close()`` is about to begin."""
        object.__setattr__(self, "_armed", True)

    def _note(self, name: str) -> None:
        if self._closed:
            raise _ClosedDoubleError(f"{self.label} was closed; {name} called after it")
        self.calls.append((name, self._armed))
        if self._armed and name in CLOSE_LIKE:
            object.__setattr__(self, "_closed", True)

    def __getattr__(self, name: str) -> Any:
        attribute = getattr(self._target, name)
        if not callable(attribute):
            return attribute

        def call(*args: Any, **kwargs: Any) -> Any:
            self._note(name)
            return attribute(*args, **kwargs)

        return call

    def __setattr__(self, name: str, value: object) -> None:
        setattr(self._target, name, value)

    def _dunder(self, name: str, *args: Any) -> Any:
        self._note(name)
        return getattr(self._target, name)(*args)

    def __enter__(self) -> Any:
        return self._dunder("__enter__")

    def __exit__(self, *exc: object) -> Any:
        return self._dunder("__exit__", *exc)

    async def __aenter__(self) -> Any:
        return await self._dunder("__aenter__")

    async def __aexit__(self, *exc: object) -> Any:
        return await self._dunder("__aexit__", *exc)

    def __len__(self) -> int:
        return int(self._dunder("__len__"))

    def __getitem__(self, key: object) -> Any:
        return self._dunder("__getitem__", key)

    def __iter__(self) -> Iterator[Any]:
        return iter(self._dunder("__iter__"))


@dataclass
class Built:
    """A sink built over recorded doubles.

    Attributes:
      sink: The sink.
      recorded: The injected object first, then any object it already held.
      delivered: Whether the ``emit`` reached the double.
      probe: Uses the injected object after ``close()``, which must not raise.
    """

    sink: Any
    recorded: list[Recorded]
    delivered: Callable[[], bool]
    probe: Callable[[], object]


EVENT = {"log_id": "spec118-roster", "level": "ERROR", "message": "one"}


def check_close(row: str, built: Built, allowed: frozenset[str]) -> list[str]:
    """Runs one ``emit`` and the sink's own ``close()``, then reports (a), (b) and (c)."""
    findings: list[str] = []
    built.sink.emit([dict(EVENT)])
    if not built.delivered():
        return [f"{row}: the emit before close() handed nothing to the double"]
    for recorded in built.recorded:
        recorded.arm()
    built.sink.close()
    for recorded in built.recorded:
        for name, armed in recorded.calls:
            if not armed:
                continue
            if name in CLOSE_LIKE:
                findings.append(f"{row}: close-like call {name} on the {recorded.label}")
            elif name not in allowed:
                findings.append(
                    f"{row}: call {name} on the {recorded.label} outside the allowed set "
                    f"{sorted(allowed)}"
                )
    try:
        built.probe()
    except _ClosedDoubleError:
        findings.append(f"{row}: the {built.recorded[0].label} is unusable after close()")
    return findings


# --- the builders, one per RESOURCE row --------------------------------------------------------


def _handed(state: sink_rigs.State) -> Callable[[], bool]:
    return lambda: any(kind == "handoff" for kind, _ in state.log)


def _rig(
    double: Callable[[sink_rigs.State], object],
    build: Callable[[Recorded], Any],
    use: Callable[[Recorded], object],
    label: str,
) -> Callable[[pytest.MonkeyPatch], Built]:
    """A builder over a ``sink_rigs`` double, built with the rig's own constructor arguments."""

    def builder(monkeypatch: pytest.MonkeyPatch) -> Built:
        sink_rigs._no_wait(monkeypatch)
        state = sink_rigs.State()
        recorded = Recorded(double(state), label)
        return Built(build(recorded), [recorded], _handed(state), lambda: use(recorded))

    return builder


def _eventhubs(monkeypatch: pytest.MonkeyPatch) -> Built:
    from log_foundry.sinks.eventhubs import AzureEventHubsSink

    monkeypatch.setattr("log_foundry.sinks.eventhubs._event_data_cls", lambda: lambda body: body)
    return _rig(
        lambda s: sink_rigs._EHProducer(s, 1),
        lambda r: AzureEventHubsSink(producer=r, max_retries=0),
        lambda r: r.create_batch(),
        "injected producer",
    )(monkeypatch)


def _sqlite(monkeypatch: pytest.MonkeyPatch) -> Built:
    """As ``sink_rigs.sqlite``: the real connection injected, the recorded proxy swapped in after.

    ``_ensure_schema`` runs ``with self._conn:`` at construction, and the rig's own proxy is
    swapped into ``_conn`` for the same reason, so the row's checks hold over the object
    ``_release`` reads.
    """
    from log_foundry.sinks.sqlite import SQLiteSink

    state = sink_rigs.State()
    proxy = sink_rigs._SQLiteProxy(state)
    sink = SQLiteSink(":memory:", connection=proxy.real)
    recorded = Recorded(proxy, "injected connection")
    sink._conn = recorded
    return Built(sink, [recorded], _handed(state), lambda: proxy.real.execute("SELECT 1"))


def _nats(monkeypatch: pytest.MonkeyPatch) -> Built:
    from log_foundry.sinks.nats import NATSSink

    backend = Backend("none")
    recorded = Recorded(NATSClient(backend), "injected client")

    def probe() -> object:
        coroutine = recorded.publish("logs", b"{}")
        coroutine.close()
        return coroutine

    sink = NATSSink("logs", client=recorded)
    return Built(sink, [recorded], lambda: bool(backend.calls), probe)


def _sentry(monkeypatch: pytest.MonkeyPatch) -> Built:
    from log_foundry.sinks.sentry import SentrySink

    backend = Backend("none")
    recorded = Recorded(SentrySDK(backend), "injected client")
    sink = SentrySink(backend="sdk", client=recorded, min_level="DEBUG")
    return Built(sink, [recorded], lambda: bool(backend.calls), lambda: recorded.flush())


def _logging(monkeypatch: pytest.MonkeyPatch) -> Built:
    """A real logger, ``propagate = False``, whose handler it already held is recorded too."""
    from log_foundry.sinks.logging_sink import LoggingSink

    backend = Backend("none")
    log = logging.getLogger(f"spec118.roster.{uuid.uuid4().hex}")
    handler = Recorded(Handler(backend), "handler the injected logger already held")
    log.handlers[:] = [handler]  # type: ignore[list-item]
    log.propagate = False
    log.setLevel(logging.DEBUG)
    recorded = Recorded(log, "injected logger")
    sink = LoggingSink(recorded)  # type: ignore[arg-type]
    return Built(
        sink, [recorded, handler], lambda: bool(backend.calls), lambda: recorded.info("after")
    )


def _stream(cls_name: str) -> Callable[[pytest.MonkeyPatch], Built]:
    def build(recorded: Recorded) -> Any:
        from log_foundry.sinks import stdout

        return getattr(stdout, cls_name)(stream=recorded)

    return _rig(sink_rigs._Stream, build, lambda r: r.write("x"), "injected stream")


def _built_with(
    path: str, keyword: str, *args: object, **options: object
) -> Callable[[Recorded], Any]:
    """Builds ``module.Class(*args, keyword=<recorded double>, **options)``, as the rig does."""
    module_name, cls_name = path.rsplit(".", 1)

    def build(recorded: Recorded) -> Any:
        cls = getattr(importlib.import_module(f"log_foundry.sinks.{module_name}"), cls_name)
        return cls(*args, **{keyword: recorded}, **options)

    return build


BUILDERS: dict[str, Callable[[pytest.MonkeyPatch], Built]] = {
    "clickhouse.py:ClickHouseSink.client": _rig(
        sink_rigs._ClickHouse,
        _built_with("clickhouse.ClickHouseSink", "client", "t", max_retries=0, chunk_size=1),
        lambda r: r.insert("t", [], column_names=[]),
        "injected client",
    ),
    "eventhubs.py:AzureEventHubsSink.producer": _eventhubs,
    "firehose.py:FirehoseSink.client": _rig(
        sink_rigs._Firehose,
        _built_with("firehose.FirehoseSink", "client", "d", max_retries=0),
        lambda r: r.put_record_batch(DeliveryStreamName="d", Records=[]),
        "injected client",
    ),
    "kafka.py:KafkaSink.producer": _rig(
        sink_rigs._Producer,
        _built_with("kafka.KafkaSink", "producer", "topic"),
        lambda r: r.produce("topic", b"x"),
        "injected producer",
    ),
    "kinesis.py:KinesisSink.client": _rig(
        sink_rigs._Kinesis,
        _built_with("kinesis.KinesisSink", "client", "s", max_retries=0),
        lambda r: r.put_records(StreamName="s", Records=[]),
        "injected client",
    ),
    "logging_sink.py:LoggingSink.logger": _logging,
    "mongodb.py:MongoDBSink.client": _rig(
        sink_rigs._MongoClient,
        _built_with("mongodb.MongoDBSink", "client", database="d", collection="c", max_retries=0),
        lambda r: r["d"],
        "injected client",
    ),
    "nats.py:NATSSink.client": _nats,
    "postgres.py:PostgresSink.connection": _rig(
        sink_rigs._PGConnection,
        _built_with("postgres.PostgresSink", "connection", "t", max_retries=0),
        lambda r: r.cursor(),
        "injected connection",
    ),
    "pubsub.py:GooglePubSubSink.client": _rig(
        sink_rigs._Publisher,
        _built_with("pubsub.GooglePubSubSink", "client", "projects/p/topics/t"),
        lambda r: r.publish("projects/p/topics/t", b"x"),
        "injected client",
    ),
    "rabbitmq.py:RabbitMQSink.connection": _rig(
        sink_rigs._Connection,
        _built_with(
            "rabbitmq.RabbitMQSink", "connection", exchange="x", routing_key="k", max_retries=0
        ),
        lambda r: r.channel(),
        "injected connection",
    ),
    "redis.py:RedisListSink.client": _rig(
        sink_rigs._Redis,
        _built_with("redis.RedisListSink", "client", "k", max_retries=0),
        lambda r: r.pipeline(),
        "injected client",
    ),
    "redis.py:RedisStreamsSink.client": _rig(
        sink_rigs._Redis,
        _built_with("redis.RedisStreamsSink", "client", "k", max_retries=0),
        lambda r: r.pipeline(),
        "injected client",
    ),
    "sentry.py:SentrySink.client": _sentry,
    "sns.py:SNSSink.client": _rig(
        sink_rigs._SNS,
        _built_with("sns.SNSSink", "client", "arn", max_retries=0),
        lambda r: r.publish_batch(TopicArn="arn", PublishBatchRequestEntries=[]),
        "injected client",
    ),
    "sqlite.py:SQLiteSink.connection": _sqlite,
    "sqs.py:SQSSink.client": _rig(
        sink_rigs._SQS,
        _built_with("sqs.SQSSink", "client", "https://sqs/q", max_retries=0),
        lambda r: r.send_message_batch(QueueUrl="https://sqs/q", Entries=[]),
        "injected client",
    ),
    "stdout.py:StderrSink.stream": _stream("StderrSink"),
    "stdout.py:StdoutSink.stream": _stream("StdoutSink"),
}
"""One builder per ``RESOURCE`` row, keyed by the row; the doubles are ``sink_rigs``'s and
``conformance_doubles``'s, unchanged, wrapped in :class:`Recorded`."""


def _allowed(row: str) -> frozenset[str]:
    return ALLOWED.get(row.split(":", 1)[1].split(".", 1)[0], frozenset())


# --- the shipped tree --------------------------------------------------------------------------


def test_every_candidate_has_a_row_and_every_row_a_candidate() -> None:
    """FR-002 AC-1, failing closed on an unclassified candidate or a stale table name."""
    assert classify(scan(_SINKS), CLASSIFIED) == []


def test_the_resource_rows_are_the_declared_population() -> None:
    """FR-002 AC-1: the derived rows are the declared ones, and agree with the client roster."""
    found = scan(_SINKS)
    rows = resource_rows(found, CLASSIFIED)
    assert rows == EXPECTED_RESOURCE_ROWS
    injected = {
        row.split(":", 1)[1].split(".", 1)[0]
        for row in rows
        if row.rsplit(".", 1)[1] in ("client", "producer", "connection")
    }
    assert injected == EXPECTED_CLASSES
    assert {
        "elasticsearch.py:OpenSearchSink",
        "stdout.py:StderrSink",
        "datadog.py:DatadogSink",
    } <= found.population, "inheritance is resolved within and across modules"
    assert "datadog.py:DatadogSink.http_kwargs" in found.candidates, "read from the inherited form"


def test_every_resource_row_has_a_builder_and_every_builder_a_row() -> None:
    """FR-002: fails closed on a row the builders cannot build and on a builder with no row."""
    assert check_builders(resource_rows(scan(_SINKS), CLASSIFIED), dict(BUILDERS)) == []


@pytest.mark.parametrize("row", sorted(EXPECTED_RESOURCE_ROWS))
def test_a_sinks_own_close_leaves_its_injected_resource_open(
    row: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    """FR-002 AC-1 (invariant 6): (a), (b) and (c) hold for every ``RESOURCE`` row."""
    assert check_close(row, BUILDERS[row](monkeypatch), _allowed(row)) == []


def test_an_unconditional_producer_close_fails_its_row(monkeypatch: pytest.MonkeyPatch) -> None:
    """FR-002 AC-2: ``_release`` restored to closing whatever producer it holds fails by name."""
    from log_foundry.sinks.eventhubs import AzureEventHubsSink

    monkeypatch.setattr(AzureEventHubsSink, "_release", lambda self: self.producer.close())
    row = "eventhubs.py:AzureEventHubsSink.producer"
    assert check_close(row, BUILDERS[row](monkeypatch), _allowed(row)) == [
        f"{row}: close-like call close on the injected producer",
        f"{row}: the injected producer is unusable after close()",
    ]


def test_an_unconditional_client_close_fails_its_row(monkeypatch: pytest.MonkeyPatch) -> None:
    """FR-002 AC-2: step two reaching an injected client, as before FR-001, fails by name.

    ``_owns_client`` set true after the build, with ``_probing`` (the flag's only other reader)
    held false, is exactly the old reach: the round trip skipped, ``client.close()`` run.
    """
    from log_foundry.sinks.nats import NATSSink

    monkeypatch.setattr(NATSSink, "_probing", lambda self: False)
    row = "nats.py:NATSSink.client"
    built = BUILDERS[row](monkeypatch)
    built.sink._owns_client = True
    assert check_close(row, built, _allowed(row)) == [
        f"{row}: close-like call close on the injected client",
        f"{row}: the injected client is unusable after close()",
    ]


# --- the fixture corpus ------------------------------------------------------------------------


class CorpusClient:
    """A plain client for the corpus: ``send`` delivers, ``channel()`` opens a separate object."""

    def __init__(self) -> None:
        self.sent: list[object] = []
        self.transport = CorpusChannel()

    def send(self, batch: object) -> None:
        self.sent.append(batch)

    def channel(self) -> CorpusChannel:
        return CorpusChannel()

    def ping(self) -> None:
        pass

    def flush(self) -> None:
        pass

    def dispose(self) -> None:
        pass

    def close(self) -> None:
        pass

    def __enter__(self) -> Self:
        return self

    def __exit__(self, *exc: object) -> None:
        return None


class CorpusChannel:
    """An object a corpus sink opens from its client, or the client already holds."""

    def close(self) -> None:
        pass


_SINK_BODY = """
from typing import Any

class {name}:
    def __init__(self, client: Any) -> None:
        self.client = client
        self._channel = client.channel()

    def emit(self, batch: list[dict[str, object]]) -> None:
        self.client.send(batch)

    def close(self) -> None:
{close}
"""


@dataclass
class Corpus:
    """A synthetic ``sinks`` directory, importable as its own package."""

    root: Path
    package: str

    def write(self, files: dict[str, str]) -> None:
        for name, source in files.items():
            (self.root / name).write_text(textwrap.dedent(source), encoding="utf-8")

    def built(self, module: str, cls: str, held: bool = False) -> Built:
        sink_cls = getattr(importlib.import_module(f"{self.package}.{module}"), cls)
        client = CorpusClient()
        recorded = Recorded(client, "injected client")
        transport = Recorded(client.transport, "transport the injected client already held")
        if held:
            client.transport = transport  # type: ignore[assignment]
        return Built(
            sink_cls(recorded),
            [recorded, transport] if held else [recorded],
            lambda: bool(client.sent),
            lambda: recorded.send([]),
        )


@pytest.fixture
def corpus(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Iterator[Corpus]:
    package = f"spec118_corpus_{uuid.uuid4().hex}"
    root = tmp_path / package
    root.mkdir()
    (root / "__init__.py").write_text("", encoding="utf-8")
    monkeypatch.syspath_prepend(str(tmp_path))
    yield Corpus(root, package)
    for name in [m for m in sys.modules if m == package or m.startswith(f"{package}.")]:
        del sys.modules[name]


def _sink(name: str, close: str) -> str:
    return _SINK_BODY.format(name=name, close=textwrap.indent(textwrap.dedent(close), " " * 8))


_TABLE: dict[str, RosterClass] = {"client": "RESOURCE"}


def test_the_corpus_fails_an_unclassified_candidate(corpus: Corpus) -> None:
    """AC-3: ``session: Any`` has no row, so the scan names it."""
    corpus.write(
        {
            "s.py": """
            from typing import Any
            class S:
                def __init__(self, session: Any) -> None: ...
                def emit(self, batch): ...
            """
        }
    )
    assert classify(scan(corpus.root), {}) == ["s.py:S.session: no row in the classification table"]


def test_the_corpus_fails_a_stale_table_name(corpus: Corpus) -> None:
    """AC-3: a table name no candidate carries is reported, so the table cannot rot."""
    corpus.write({"a.py": _sink("A", "pass")})
    assert classify(scan(corpus.root), {"client": "RESOURCE", "ghost": "VALUE"}) == [
        "ghost: a classification-table name that matches no candidate"
    ]


def test_the_corpus_fails_a_resource_row_without_a_builder_and_a_builder_without_a_row(
    corpus: Corpus,
) -> None:
    """AC-3: both directions of the builder table fail closed."""
    corpus.write({"a.py": _sink("A", "pass")})
    rows = resource_rows(scan(corpus.root), _TABLE)
    assert check_builders(rows, {}) == ["a.py:A.client: a RESOURCE row with no builder"]
    assert check_builders(rows, {"a.py:A.client": 1, "b.py:B.client": 1}) == [
        "b.py:B.client: a builder for a row that does not exist"
    ]


def test_the_corpus_fails_a_close_like_call_under_a_new_name(corpus: Corpus) -> None:
    """AC-3: ``dispose`` is close-like, and the double is then unusable, so (a) and (c) fire."""
    corpus.write({"a.py": _sink("A", "self.client.dispose()")})
    assert check_close("a.py:A.client", corpus.built("a", "A"), frozenset()) == [
        "a.py:A.client: close-like call dispose on the injected client",
        "a.py:A.client: the injected client is unusable after close()",
    ]


def test_the_corpus_fails_a_call_outside_the_allowed_set(corpus: Corpus) -> None:
    """AC-3: (b) names a call the row does not allow, and (b) alone fires."""
    corpus.write({"a.py": _sink("A", "self.client.ping()")})
    assert check_close("a.py:A.client", corpus.built("a", "A"), frozenset()) == [
        "a.py:A.client: call ping on the injected client outside the allowed set []"
    ]


def test_the_corpus_allows_a_flush_only_where_the_row_does(corpus: Corpus) -> None:
    """AC-3: the allowed set is the row's own, and silence where it holds is asserted too."""
    corpus.write({"a.py": _sink("A", "self.client.flush()")})
    assert check_close("a.py:A.client", corpus.built("a", "A"), frozenset({"flush"})) == []
    assert check_close("a.py:A.client", corpus.built("a", "A"), frozenset()) == [
        "a.py:A.client: call flush on the injected client outside the allowed set []"
    ]


def test_the_corpus_fails_a_close_of_an_object_the_client_already_held(corpus: Corpus) -> None:
    """FR-002 (a): a held object's close is the caller's, recorded under the same row."""
    corpus.write({"a.py": _sink("A", "self.client.transport.close()")})
    assert check_close("a.py:A.client", corpus.built("a", "A", held=True), frozenset()) == [
        "a.py:A.client: close-like call close on the transport the injected client already held"
    ]


def test_the_corpus_is_silent_on_a_channel_the_sink_opened(corpus: Corpus) -> None:
    """AC-4: closing a channel opened from the injected connection is the sink's own business."""
    corpus.write({"a.py": _sink("A", "self._channel.close()")})
    assert check_close("a.py:A.client", corpus.built("a", "A"), frozenset()) == []


def test_the_corpus_is_silent_on_a_with_block_before_close(corpus: Corpus) -> None:
    """Plan review MAJOR-1: an ``__exit__`` before ``close()`` begins is not classified.

    ``sqlite3.Connection.__exit__`` commits and does not close, and ``SQLiteSink`` runs
    ``with self._conn:`` outside ``close()``; the latch arms only once ``close()`` starts, so a
    double the sink used in a ``with`` block is still usable and the row stays silent.
    """
    corpus.write(
        {
            "a.py": _sink("A", "pass").replace(
                "self.client.send(batch)", "with self.client:\n            self.client.send(batch)"
            )
        }
    )
    assert check_close("a.py:A.client", corpus.built("a", "A"), frozenset()) == []


def test_the_corpus_fails_an_emit_that_reached_nothing(corpus: Corpus) -> None:
    """A builder whose sink never reached its double is a finding, never a pass."""
    corpus.write({"a.py": _sink("A", "pass").replace("self.client.send(batch)", "pass")})
    assert check_close("a.py:A.client", corpus.built("a", "A"), frozenset()) == [
        "a.py:A.client: the emit before close() handed nothing to the double"
    ]


def test_the_corpus_is_silent_on_a_correctly_classified_source(corpus: Corpus) -> None:
    """AC-3: one parameter of each class, every one in the table, produces no finding."""
    corpus.write(
        {
            "a.py": """
            from collections.abc import Callable
            from typing import Any, Literal
            class A:
                def __init__(
                    self,
                    client: Any,
                    fn: Callable[[], None],
                    inner: "Sink",
                    backend: Backend,
                    http_kwargs: Unpack[K],
                    mode: Literal["x", "y"] = "x",
                    retries: int | None = None,
                    labels: dict[str, list[str]] | None = None,
                ) -> None: ...
                def emit(self, batch): ...
            """
        }
    )
    table: dict[str, RosterClass] = {
        "client": "RESOURCE",
        "fn": "CALLABLE",
        "inner": "CHILD_SINK",
        "backend": "VALUE",
        "http_kwargs": "FORWARDED",
    }
    found = scan(corpus.root)
    assert classify(found, table) == []
    assert set(found.candidates.values()) == set(table)


def test_the_corpus_keeps_object_a_candidate_even_inside_a_subscript(corpus: Corpus) -> None:
    """``object`` is outside the plain set, so ``dict[str, object]`` is a candidate."""
    corpus.write(
        {
            "a.py": """
            class A:
                def __init__(self, cfg: dict[str, object], n: dict[str, int], bare=None): ...
                def emit(self, batch): ...
            """
        }
    )
    assert set(scan(corpus.root).candidates) == {"a.py:A.cfg", "a.py:A.bare"}


def test_the_corpus_reads_inherited_and_variadic_constructors(corpus: Corpus) -> None:
    """AC-5: a base in another module, imported under an alias; ``*sinks`` and ``**kw``."""
    corpus.write(
        {
            "base_mod.py": """
            from typing import Any
            class Base:
                def __init__(self, client: Any) -> None: ...
                def emit(self, batch): ...
            class _Hidden(Base): ...
            class NotASink:
                def __init__(self, client: Any) -> None: ...
            """,
            "child_mod.py": f"""
            from {corpus.package}.base_mod import Base as B
            class Child(B):
                pass
            """,
            "fan.py": """
            from typing import Unpack
            class Fan:
                def __init__(self, *sinks: Sink, **kw: Unpack[K]) -> None: ...
                def emit(self, batch): ...
            """,
        }
    )
    found = scan(corpus.root)
    assert found.population == {"base_mod.py:Base", "child_mod.py:Child", "fan.py:Fan"}
    assert classify(found, {"client": "RESOURCE"}) == [
        "fan.py:Fan.kw: no row in the classification table",
        "fan.py:Fan.sinks: no row in the classification table",
    ]
    assert classify(found, {"sinks": "CHILD_SINK", "kw": "FORWARDED"}) == [
        "base_mod.py:Base.client: no row in the classification table",
        "child_mod.py:Child.client: no row in the classification table",
    ]


def test_the_recorded_proxy_records_dunders_and_refuses_use_after_a_close() -> None:
    """The proxy's own contract: implicit dunders are recorded, and a close ends the double."""
    recorded = Recorded({"d": 1}, "map")
    assert recorded["d"] == 1
    assert recorded.calls == [("__getitem__", False)]
    client = Recorded(CorpusClient(), "client")
    client.arm()
    client.close()
    with pytest.raises(_ClosedDoubleError):
        client.send([])
    assert asyncio.iscoroutinefunction(NATSClient.close), "the NATS double's close is async"
