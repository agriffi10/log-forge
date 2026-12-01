"""Every sink that talks to a real destination is verified against one, or says why not.

SPEC-041 FR-001 AC-4: "which sinks remain unverified after this job exists is written down, so
the next audit knows what it is still reading rather than running." This is that record, and it
is a **derived** roster rather than prose, because a hand-listed set is one this repo has twice
watched rot (SPEC-028's roster missed three sinks; SPEC-038's two rosters drifted twice).

**The population is derived from two markers, and the second one is the correction.** The obvious
derivation -- modules that import a third-party client lazily, which since SPEC-071 means a call
to `sinks/_extras.import_extra` (before it, the text `# type: ignore[import-not-found]` on the
import line) -- is what an optional extra looks like, and it yields fourteen modules behind the
eleven optional extras the spec's Overview counts (`aws` alone covers four of them). It
also **silently excludes `logstash`**, which is one of AC-1's named minimum four *and* the entire
subject of FR-003, because that sink reaches Logstash over stdlib HTTP and imports no third-party
client at all. The same hole hides `syslog`, `elasticsearch`, `loki` and the four SaaS sinks. So
the population is that set **union** the modules that reach a network destination through
`HTTPSink` or `SocketTransport` -- or that **define** one, which is what admits `sinks/http.py`
itself, the module holding the public generic HTTP sink: "needs an optional extra" and "talks to something real" are
different questions, and AC-4 asks the second.

**What this file certifies is a name, not a run.** It asserts an integration module exists for
each verified sink; whether that module's tests actually executed is enforced by the floor in
`tests/integration/conftest.py`, which fails a run where a module contributed nothing or where
anything skipped. Stated here rather than left for a reader to discover, because the two halves
are only a guarantee together.
"""

from __future__ import annotations

import ast
import pathlib
import types

import pytest

import log_foundry
from integration.conftest import GATE, MODULE_FLOORS, pytest_sessionfinish

_SINKS = pathlib.Path(log_foundry.__file__).parent / "sinks"
_INTEGRATION = pathlib.Path(__file__).parent / "integration"

_NETWORK_CORES = {
    ("sinks.http", "HTTPSink"),
    ("sinks._socket", "SocketTransport"),
}
"""The two things a stdlib-only sink imports when it reaches a network destination.

Kept as (module suffix, name) pairs rather than matched on the module alone: importing something
*else* from `sinks.http` -- `merge_headers`, say -- does not make a sink a network client.
"""

_NETWORK_CORE_NAMES = {name for _, name in _NETWORK_CORES}
"""The same cores by bare name, for the module that *defines* one instead of importing it."""


def _callee_name(func: ast.expr) -> str | None:
    """Returns the name a call's callee is spelled with, bare or as an attribute.

    Args:
      func: The call's ``func`` node.

    Returns:
      ``f`` for ``f(...)`` and ``m.f(...)``, ``None`` for anything else.

    Raises:
      None.
    """
    if isinstance(func, ast.Name):
        return func.id
    if isinstance(func, ast.Attribute):
        return func.attr
    return None


def _population() -> dict[str, set[str]]:
    """Returns the sink modules that reach a real destination, by how they were detected.

    A module qualifies as `network` by **importing** a network core or by **defining** one that
    is itself a sink. Importing alone was the first version and left a hole: `sinks/http.py`
    defines `HTTPSink` rather than importing it, so the module holding the one directly
    constructible generic HTTP sink -- public, and documented in `README.md` -- was outside the
    population and could not be given a roster answer at all. "Defines a class with an `emit`"
    is what keeps `_socket.SocketTransport` out on the same pass: it is a transport a sink owns,
    not a sink, which is the distinction `test_sink_release_roster.py` had to draw too.
    """
    marker: set[str] = set()
    network: set[str] = set()
    for path in sorted(_SINKS.glob("*.py")):
        text = path.read_text(encoding="utf-8")
        tree = ast.parse(text)
        for node in ast.walk(tree):
            if isinstance(node, ast.Call) and _callee_name(node.func) == "import_extra":
                marker.add(path.stem)
            if isinstance(node, ast.ImportFrom) and node.module:
                for alias in node.names:
                    for suffix, name in _NETWORK_CORES:
                        if node.module.endswith(suffix) and alias.name == name:
                            network.add(path.stem)
            if (
                isinstance(node, ast.ClassDef)
                and node.name in _NETWORK_CORE_NAMES
                and any(
                    isinstance(child, ast.FunctionDef | ast.AsyncFunctionDef)
                    and child.name == "emit"
                    for child in node.body
                )
            ):
                network.add(path.stem)
    return {"marker": marker, "network": network}


VERIFIED: dict[str, str] = {
    "clickhouse": "test_clickhouse",
    # `LogstashSink(url=...)` IS an `HTTPSink` -- it builds one and delegates to it -- so
    # `test_logstash` drives this module against a real HTTP destination. Two sink modules
    # legitimately share one integration module; the cross-check below compares sets.
    "http": "test_logstash",
    "kafka": "test_kafka",
    "logstash": "test_logstash",
    "mongodb": "test_mongo",
    "nats": "test_nats",
    "postgres": "test_postgres",
    "pubsub": "test_pubsub",
    "rabbitmq": "test_rabbitmq",
    "redis": "test_redis",
}
"""Sink modules exercised against a real service, and the integration module that does it."""

UNVERIFIED: dict[str, str] = {
    "sqs": "AWS; no emulator is run in the job. Fakes cover chunking and id-keyed adjudication.",
    "sns": "AWS; as sqs.",
    "kinesis": "AWS; as sqs. Positional adjudication is covered by fakes (SPEC-018).",
    "firehose": "AWS; as sqs.",
    "eventhubs": "Azure; no emulator is run in the job.",
    "sentry": "SaaS; no local ingest. The HTTP-envelope fallback is covered by a fake opener.",
    "datadog": "SaaS; no local ingest.",
    "splunk": "SaaS; no local ingest.",
    "newrelic": "SaaS; no local ingest.",
    "honeycomb": "SaaS; no local ingest.",
    "elasticsearch": "An official image exists upstream; none is run here. Not in AC-1's minimum.",
    "loki": "An official image exists upstream; none is run here. Not in AC-1's minimum.",
    "syslog": "No container is run; the socket transport is covered by a local listener fake.",
    "otlp": (
        "No Collector is run in the job. The generated-class round trip in "
        "tests/test_otel_envelope.py is the verification this sink carries (SPEC-056)."
    ),
}
"""Sink modules NOT executed against a real service, each with the reason.

The `elasticsearch`/`loki` entries are deliberately honest rather than flattering: unlike the
AWS and SaaS entries there is no obstacle beyond a decision -- an official image exists for each
-- and a reader deciding what to add next should be able to see that at a glance.
"""


def _compose_services() -> set[str]:
    """Returns the service names the compose file declares.

    Scoped to the `services:` block and to keys that look like identifiers. A first version took
    every 2-space-indented line ending in a colon, which is a guess that reads a top-level
    `volumes:` entry or a 2-space comment ending in a colon as a service -- both demonstrated,
    and this file already carries several blocks of indented prose.

    Args:
      None.

    Returns:
      The declared service names.

    Raises:
      None.
    """
    services: set[str] = set()
    in_block = False
    for raw in (_INTEGRATION / "docker-compose.yml").read_text(encoding="utf-8").splitlines():
        if not raw.strip() or raw.lstrip().startswith("#"):
            continue
        if not raw.startswith(" "):
            in_block = raw.rstrip() == "services:"
            continue
        if not in_block:
            continue
        stripped = raw[2:]
        if raw.startswith("    ") or not stripped.endswith(":"):
            continue
        name = stripped[:-1]
        if name.isidentifier():
            services.add(name)
    return services


def test_every_sink_that_talks_to_something_real_is_verified_or_says_why_not() -> None:
    population = set().union(*_population().values())
    answered = set(VERIFIED) | set(UNVERIFIED)

    unanswered = population - answered
    assert not unanswered, (
        f"sink module(s) with no integration answer: {sorted(unanswered)}. Add an integration "
        "module and a VERIFIED entry, or an UNVERIFIED entry with a reason."
    )
    stale = answered - population
    assert not stale, f"roster names module(s) that no longer reach a destination: {sorted(stale)}"


def test_logstash_is_in_the_population_via_the_network_marker() -> None:
    # The reason this roster derives from two markers rather than one. `logstash` is AC-1's named
    # minimum and FR-003's subject, and it carries no third-party import marker at all, so a
    # single-marker population would omit exactly the sink this spec exists to fix.
    detected = _population()
    assert "logstash" not in detected["marker"]
    assert "logstash" in detected["network"]


def test_every_verified_sink_names_an_integration_module_that_exists() -> None:
    for sink, module in sorted(VERIFIED.items()):
        assert (_INTEGRATION / f"{module}.py").is_file(), (
            f"{sink} is recorded as verified by {module}.py, which does not exist"
        )


def test_the_service_rosters_agree_with_each_other() -> None:
    # Three hand-written lists describe the same nine services: the compose file's `services:`,
    # the conftest's SERVICES/MODULE_FLOORS, and the integration modules on disk. SPEC-038 FR-001
    # AC-1a/AC-1b records what happens without this check -- two rosters drifted twice, once on
    # the trigger and once on the base spelling.
    from integration.conftest import SERVICES

    declared = _compose_services()
    # BOTH directions. The first version asserted only that every SERVICES key was in the compose
    # file, so a service added with no readiness probe and no module floor went unnoticed --
    # confirmed by appending an `elasticsearch:` entry and watching all five tests stay green.
    assert declared == set(SERVICES), (
        f"compose declares {sorted(declared)} but SERVICES names {sorted(SERVICES)}"
    )
    assert set(MODULE_FLOORS) == set(VERIFIED.values()), (
        "the conftest's per-module floors and the roster's verified modules have drifted"
    )
    on_disk = {path.stem for path in _INTEGRATION.glob("test_*.py")}
    assert on_disk == set(VERIFIED.values()), (
        f"integration modules on disk {sorted(on_disk)} do not match the roster "
        f"{sorted(VERIFIED.values())}"
    )
    # Comparing sets collapses duplicates, so two sinks CAN claim one module -- which is right
    # for `http`/`logstash` (one is the other's backend) and wrong for anything else, since it
    # would let a sink claim evidence from a module that does not exercise it. Sanction the one
    # case rather than the pattern.
    shared: dict[str, list[str]] = {}
    for sink, module in VERIFIED.items():
        shared.setdefault(module, []).append(sink)
    assert {
        module: sorted(sinks) for module, sinks in shared.items() if len(sinks) > 1
    } == {"test_logstash": ["http", "logstash"]}, (
        "a sink may only share an integration module where one is the other's backend"
    )
    # And a sink may not be recorded as both verified and unverified.
    both = set(VERIFIED) & set(UNVERIFIED)
    assert not both, f"recorded as verified AND unverified: {sorted(both)}"


def test_the_roster_has_not_collapsed() -> None:
    # The floor both sibling rosters carry, and for the reason SPEC-038 records: moving five
    # `emit`s into a base class dropped five classes out of two lints in one commit, 34 to 29,
    # with the suite green, and only the roster that had a floor noticed.
    population = set().union(*_population().values())
    assert len(population) >= 23, f"population collapsed to {len(population)}"
    assert len(VERIFIED) >= 10, f"verified set collapsed to {len(VERIFIED)}"


_PINNED_MARKER = frozenset(
    {
        "clickhouse",
        "eventhubs",
        "firehose",
        "kafka",
        "kinesis",
        "mongodb",
        "nats",
        "postgres",
        "pubsub",
        "rabbitmq",
        "redis",
        "sentry",
        "sns",
        "sqs",
    }
)
"""The lazy-import population by name, derived on `2368ade3` (SPEC-071 FR-001).

Pinned before SPEC-071 moved every lazy import into `import_extra`, so the move that changes what
`marker` reads cannot also shrink what it finds: the derivation is re-aimed, this set is not
edited. A floor would have let the population fall from 24 to 11 and asked for the floor to be
lowered.
"""


def _marker_findings(found: set[str]) -> list[str]:
    """Names each module the marker population gained or lost against the pinned set.

    Args:
      found: The marker population to compare.

    Returns:
      One line per difference, sorted, empty when the sets are equal.

    Raises:
      None.
    """
    missing = [f"missing: {name}" for name in sorted(_PINNED_MARKER - found)]
    unexpected = [f"unexpected: {name}" for name in sorted(found - _PINNED_MARKER)]
    return [*missing, *unexpected]


def test_the_lazy_import_population_is_pinned_by_name() -> None:
    """SPEC-071 FR-001 AC-1: the marker set is compared exactly, serving invariant 7."""
    assert _marker_findings(_population()["marker"]) == []


def test_the_marker_pin_names_a_removed_module() -> None:
    assert _marker_findings(set(_PINNED_MARKER - {"sqs"})) == ["missing: sqs"]


def test_the_marker_pin_names_an_added_module() -> None:
    assert _marker_findings(set(_PINNED_MARKER | {"extra"})) == ["unexpected: extra"]


def _finish(passed: dict[str, int]) -> tuple[list[str], int]:
    """Runs the integration suite's ``pytest_sessionfinish`` over a stubbed whole-suite session.

    The session, its config and its terminal reporter are plain namespaces holding only what the
    hook reads: the reporter's ``stats`` and ``write_line``, the config's ``pluginmanager``,
    ``option.keyword``, ``option.markexpr`` and ``args``, and the session's ``exitstatus``. So the
    floor check runs in the default suite with no service, and ``_collected_here`` and
    ``_is_whole_suite`` hold because the reports sit under ``tests/integration/`` and the run names
    the directory with no selection.

    Args:
      passed: The passing test count per module stem.

    Returns:
      The lines the hook wrote, and the session's exit status after it.

    Raises:
      None.
    """
    written: list[str] = []
    reports = [
        types.SimpleNamespace(nodeid=f"tests/integration/{stem}.py::test_{i}")
        for stem, count in passed.items()
        for i in range(count)
    ]
    reporter = types.SimpleNamespace(
        stats={"passed": reports},
        write_line=lambda line, **_: written.append(line),
    )
    config = types.SimpleNamespace(
        pluginmanager=types.SimpleNamespace(
            getplugin=lambda name: reporter if name == "terminalreporter" else None
        ),
        option=types.SimpleNamespace(keyword="", markexpr=""),
        args=["tests/integration"],
    )
    session = types.SimpleNamespace(config=config, exitstatus=0)
    pytest_sessionfinish(session, 0)  # type: ignore[arg-type]
    return written, session.exitstatus


@pytest.mark.parametrize("stem", sorted(MODULE_FLOORS))
def test_the_floor_check_fires_one_test_short_of_each_floor(
    stem: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    """SPEC-115 FR-005: one passing test short of a module's floor fails the run, naming it.

    Every other module sits exactly at its floor, so the one line written is this module's. The
    floors are read from ``MODULE_FLOORS``, never copied, so raising one needs no edit here.
    """
    monkeypatch.setenv(GATE, "1")
    passed = dict(MODULE_FLOORS)
    passed[stem] -= 1
    floor = MODULE_FLOORS[stem]
    assert _finish(passed) == (
        [
            "",
            f"INTEGRATION FLOOR: {stem} contributed {floor - 1} passing test(s), floor is {floor}",
        ],
        1,
    )


def test_the_floor_check_is_silent_at_every_floor(monkeypatch: pytest.MonkeyPatch) -> None:
    """SPEC-115 FR-005: a run with every module exactly at its floor writes nothing and passes."""
    monkeypatch.setenv(GATE, "1")
    assert _finish(dict(MODULE_FLOORS)) == ([], 0)
