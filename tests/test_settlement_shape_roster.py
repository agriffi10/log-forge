"""SPEC-106 FR-004: each round settlement shape is written in one place, by name.

SPEC-106 gave three settlements the shipped sinks wrote by hand one function each in
``sinks/_rounds.py``. This roster refuses the hand-written form if it comes back. It reads the
AST of every module under ``src/log_foundry/sinks/``, as ``tests/test_chunk_helper_roster.py``
does, and names each function, by module and qualified name, that holds one of two shapes:

- **a raised call settled by hand**: a conditional expression whose two results are
  ``When.LAST`` and ``When.ALWAYS``, in either order, beside a call of ``raised_line`` or an
  ``add`` call that passes ``line=``;
- **an unadjudicated reply settled by hand**: a call of ``resends_unknown`` beside a ``count``
  call that names ``"dropped_unadjudicated"``.

The functions found are compared **exactly** with each shape's home and its exemptions, so a home
that lost its shape and an exemption that no longer applies are findings too, and a walker that
matches nothing cannot pass.

**What the roster does not see.** It reads one spelling of each shape. A function that chooses
between the two rules with an ``if``/``else`` statement, that settles a raise with no ``Lost``
as ``HTTPSink._exchange`` does, or that takes its rule from a helper holding the conditional in
another function (``when=self._when(retryable)``) is not found: each function is read alone, and
the rule is not widened to follow a call. That every site still behaves as it did is held by
``tests/test_settlement_differential.py``, not here.

Six smaller checks beside the two rules hold the spec's "only inside" and "no site still"
criteria the rules cannot: that each of the nine sites calls ``settle_raised`` and neither of the
calls it replaced, that ``dropped_unadjudicated`` is counted in its home alone, that the home
formats no text, that its four callers each pass a ``lambda`` around ``_diag.lost``, that the
still-failing line is spelt in its helper alone, and that both of its sites pass that helper.
Each is a findings function with corpus cases of its own, and every case asserts the **whole**
findings list, so it asserts its own reason and that nothing else was reported.

Serves no invariant: it guards where code sits.
"""

from __future__ import annotations

import ast
from pathlib import Path

import pytest

_SINKS = Path(__file__).resolve().parents[1] / "src" / "log_foundry" / "sinks"
"""Derived from this file, never from ``log_foundry.__file__``."""

HOME_RAISED = "_rounds.settle_raised"
HOME_UNADJUDICATED = "_rounds.lose_unadjudicated"
HOME_STILL_FAILING = "_rounds.still_failing_line"

EXEMPT_RAISED = {
    "file._Writes.lose": (
        "writes the shape beside a torn-line group that shares its Lost and its whole"
    ),
    "stdout.StdoutSink._lose": (
        "writes the shape beside a handed-line group that shares its Lost and its whole"
    ),
}
"""Functions that keep the raised-call shape by hand, each with the reason it cannot move."""

SITES = (
    "_rounds.settle_keyed",
    "_rounds.settle_positional",
    "_socket.SocketTransport._round",
    "clickhouse.ClickHouseSink._round",
    "eventhubs.AzureEventHubsSink._settle",
    "mongodb.MongoDBSink._round",
    "postgres.PostgresSink._round",
    "rabbitmq.RabbitMQSink._round",
    "redis._RedisSink._round",
)
"""FR-001's nine sites: the functions that settle a raised batch call through the helper."""

HANDOVERS = {
    "_rounds.settle_keyed": 2,
    "_rounds.settle_positional": 1,
    "http.HTTPSink._unadjudicated": 1,
}
"""FR-002's four sites: how many times each function calls ``lose_unadjudicated``."""

STILL_FAILING_SITES = {
    "_rounds.settle_keyed": "message",
    "_rounds.settle_positional": "record",
}
"""FR-003's two sites, each with the unit word it passes ``still_failing_line``."""

_COUNTER = "dropped_unadjudicated"
_WORDS = "still failing after"

Function = ast.FunctionDef | ast.AsyncFunctionDef


def _tree(root: Path = _SINKS) -> dict[str, str]:
    """Reads every module under the sinks package, a future subpackage included.

    Args:
      root: The package directory.

    Returns:
      Source text keyed by the module's dotted path below the package.
    """
    return {
        ".".join(path.relative_to(root).with_suffix("").parts): path.read_text(encoding="utf-8")
        for path in sorted(root.rglob("*.py"))
    }


def _functions_of(tree: ast.Module, module: str) -> list[tuple[str, Function]]:
    """Every function at module level or directly in a class body of one parsed module."""
    found: list[tuple[str, Function]] = []

    def visit(body: list[ast.stmt], prefix: str) -> None:
        for node in body:
            if isinstance(node, ast.FunctionDef | ast.AsyncFunctionDef):
                found.append((f"{prefix}.{node.name}", node))
            elif isinstance(node, ast.ClassDef):
                visit(node.body, f"{prefix}.{node.name}")

    visit(tree.body, module)
    return found


def functions(sources: dict[str, str]) -> list[tuple[str, Function]]:
    """Every function at module level or directly in a class body, at any class depth.

    A nested ``def`` or ``lambda`` belongs to the function that encloses it, so each function
    here is walked whole.

    Args:
      sources: Source text keyed by module.

    Returns:
      ``module.function`` or ``module.Class.method`` with its node, in source order.

    Raises:
      SyntaxError: If a source does not parse.
    """
    found: list[tuple[str, Function]] = []
    for module, source in sources.items():
        found.extend(_functions_of(ast.parse(source), module))
    return found


def _is_when(node: ast.expr, member: str) -> bool:
    """Whether ``node`` is ``When.<member>``, reached bare or through a module."""
    if not isinstance(node, ast.Attribute) or node.attr != member:
        return False
    owner = node.value
    if isinstance(owner, ast.Name):
        return owner.id == "When"
    return isinstance(owner, ast.Attribute) and owner.attr == "When"


def _calls(fn: ast.AST) -> list[tuple[str, bool, ast.Call]]:
    """Every call inside ``fn``: the called name, whether it was an attribute, and the node."""
    found: list[tuple[str, bool, ast.Call]] = []
    for node in ast.walk(fn):
        if not isinstance(node, ast.Call):
            continue
        if isinstance(node.func, ast.Name):
            found.append((node.func.id, False, node))
        elif isinstance(node.func, ast.Attribute):
            found.append((node.func.attr, True, node))
    return found


def chooses_last_or_always(fn: ast.AST) -> bool:
    """Predicate (a): a conditional expression between ``When.LAST`` and ``When.ALWAYS``."""
    for node in ast.walk(fn):
        if not isinstance(node, ast.IfExp):
            continue
        if _is_when(node.body, "LAST") and _is_when(node.orelse, "ALWAYS"):
            return True
        if _is_when(node.body, "ALWAYS") and _is_when(node.orelse, "LAST"):
            return True
    return False


def builds_a_line(fn: ast.AST) -> bool:
    """Predicate (b): a call of ``raised_line``, or an ``add`` call that passes ``line=``."""
    for name, attribute, call in _calls(fn):
        if name == "raised_line" and not attribute:
            return True
        if name == "raised_line" and attribute:
            return True
        if name == "add" and attribute and any(word.arg == "line" for word in call.keywords):
            return True
    return False


def asks_the_run(fn: ast.AST) -> bool:
    """Predicate (c): a call of an attribute named ``resends_unknown``."""
    return any(name == "resends_unknown" and attribute for name, attribute, _ in _calls(fn))


def counts_unadjudicated(fn: ast.AST) -> bool:
    """Predicate (d): a ``count`` call naming ``"dropped_unadjudicated"``, by position or keyword."""
    for name, attribute, call in _calls(fn):
        if name != "count" or not attribute:
            continue
        if any(isinstance(arg, ast.Constant) and arg.value == _COUNTER for arg in call.args):
            return True
        if any(
            isinstance(word.value, ast.Constant) and word.value.value == _COUNTER
            for word in call.keywords
        ):
            return True
    return False


def shape_findings(
    sources: dict[str, str],
    *,
    home_raised: str = HOME_RAISED,
    exempt_raised: dict[str, str] | None = None,
    home_unadjudicated: str = HOME_UNADJUDICATED,
) -> list[str]:
    """Names every function holding a shape outside its home, and every stale home or exemption.

    Args:
      sources: Source text keyed by module.
      home_raised: The one function allowed the raised-call shape.
      exempt_raised: Functions that keep the raised-call shape, each with its reason; ``None``
        is the roster's own table.
      home_unadjudicated: The one function allowed the unadjudicated shape.

    Returns:
      One line per finding, sorted; empty when each shape sits only where it may.

    Raises:
      SyntaxError: If a source does not parse.
    """
    exempt = EXEMPT_RAISED if exempt_raised is None else exempt_raised
    raised: set[str] = set()
    unadjudicated: set[str] = set()
    for name, fn in functions(sources):
        if chooses_last_or_always(fn) and builds_a_line(fn):
            raised.add(name)
        if asks_the_run(fn) and counts_unadjudicated(fn):
            unadjudicated.add(name)
    found = [
        f"{name} settles a raised call by hand; call settle_raised (sinks/_rounds.py)"
        for name in raised
        if name != home_raised and name not in exempt
    ]
    if home_raised not in raised:
        found.append(f"{home_raised} is the raised-call shape's home and no longer holds it")
    for name, reason in exempt.items():
        if name not in raised:
            found.append(
                f"{name} is exempt and no longer holds the raised-call shape; remove its row"
            )
        if not reason.strip():
            found.append(f"{name} is exempt with no reason")
    found.extend(
        f"{name} counts and announces an unadjudicated reply by hand; "
        "call lose_unadjudicated (sinks/_rounds.py)"
        for name in unadjudicated
        if name != home_unadjudicated
    )
    if home_unadjudicated not in unadjudicated:
        found.append(
            f"{home_unadjudicated} is the unadjudicated shape's home and no longer holds it"
        )
    return sorted(found)


def site_findings(sources: dict[str, str], sites: tuple[str, ...] = SITES) -> list[str]:
    """Names each listed site that is gone, skips the helper, or keeps a call it replaced.

    Args:
      sources: Source text keyed by module.
      sites: The functions that must settle a raised call through ``settle_raised``.

    Returns:
      One line per finding, sorted.

    Raises:
      SyntaxError: If a source does not parse.
    """
    by_name = dict(functions(sources))
    found: list[str] = []
    for site in sites:
        if site not in by_name:
            found.append(f"{site} is listed as a settle_raised site and no longer exists")
            continue
        called = {name for name, _, _ in _calls(by_name[site])}
        if "settle_raised" not in called:
            found.append(f"{site} is listed as a settle_raised site and no longer calls it")
        if "mark_may_have_landed" in called:
            found.append(f"{site} still calls mark_may_have_landed; settle_raised makes the mark")
        if "raised_line" in called:
            found.append(f"{site} still calls raised_line; settle_raised builds the line")
    return sorted(found)


def count_findings(sources: dict[str, str], home: str = HOME_UNADJUDICATED) -> list[str]:
    """Names every count of ``dropped_unadjudicated``, and every question of the run, off its home.

    The count may sit only in ``home``. ``resends_unknown`` may be asked elsewhere in the
    package, as ``MongoDBSink`` and ``NATSSink`` ask it for lines of their own, but not by
    another function of ``home``'s module and not by a site of :data:`HANDOVERS`, which hand the
    question to ``home``. The module is read from ``home`` rather than spelt here, so renaming
    ``_rounds.py`` and its constants keeps the check over the renamed module.

    Args:
      sources: Source text keyed by module.
      home: The one function allowed the count, named ``module.function``.

    Returns:
      One line per finding, sorted.

    Raises:
      SyntaxError: If a source does not parse.
    """
    module = home.rsplit(".", 1)[0] + "."
    found: list[str] = []
    counting = False
    for name, fn in functions(sources):
        if counts_unadjudicated(fn):
            if name == home:
                counting = True
            else:
                found.append(
                    f"{name} counts dropped_unadjudicated itself; only lose_unadjudicated "
                    "(sinks/_rounds.py) may"
                )
        handed_over = name.startswith(module) or name in HANDOVERS
        if handed_over and name != home and asks_the_run(fn):
            found.append(f"{name} asks resends_unknown itself; lose_unadjudicated asks the run")
    if not counting:
        found.append(f"{home} no longer counts dropped_unadjudicated")
    return sorted(found)


def _bare_strings(tree: ast.AST) -> set[int]:
    """The identities of every bare string statement: a docstring, never text the program runs."""
    return {
        id(node.value)
        for node in ast.walk(tree)
        if isinstance(node, ast.Expr)
        and isinstance(node.value, ast.Constant)
        and isinstance(node.value.value, str)
    }


def text_findings(sources: dict[str, str], home: str = HOME_UNADJUDICATED) -> list[str]:
    """Names anything in the unadjudicated home that formats text or reaches a ``_diag`` writer.

    The home is handed its line whole. Its only strings are its docstring, the counter's name
    and the type its ``cast`` names.

    Args:
      sources: Source text keyed by module.
      home: The function to read.

    Returns:
      One line per finding, sorted.

    Raises:
      SyntaxError: If a source does not parse.
    """
    by_name = dict(functions(sources))
    if home not in by_name:
        return [f"{home} is the unadjudicated shape's home and no longer exists"]
    fn = by_name[home]
    docstrings = _bare_strings(fn)
    allowed = {_COUNTER, "_Counted"}
    found: set[str] = set()
    for node in ast.walk(fn):
        if isinstance(node, ast.Name) and node.id == "_diag":
            found.add(f"{home} names _diag; its line arrives whole from the caller")
        elif isinstance(node, ast.JoinedStr):
            found.add(f"{home} builds an f-string; its line arrives whole from the caller")
        elif (
            isinstance(node, ast.Constant)
            and isinstance(node.value, str)
            and id(node) not in docstrings
            and node.value not in allowed
        ):
            found.add(f"{home} holds the string {node.value!r}; it builds no text")
    return sorted(found)


def _is_diag_lost(node: ast.expr) -> bool:
    """Whether ``node`` is a call of ``_diag.lost``."""
    return (
        isinstance(node, ast.Call)
        and isinstance(node.func, ast.Attribute)
        and node.func.attr == "lost"
        and isinstance(node.func.value, ast.Name)
        and node.func.value.id == "_diag"
    )


def handover_findings(sources: dict[str, str], sites: dict[str, int] | None = None) -> list[str]:
    """Names every ``lose_unadjudicated`` call off its sites or not handed a ``_diag.lost`` lambda.

    **A new caller is refused on purpose, even one that calls the helper correctly.** This is
    the opposite of ``settle_raised``, whose :data:`SITES` are checked one way only, so a new
    sink may call it with no row. The difference is chosen, not overlooked. SPEC-106 FR-002 names
    exactly four places that count an unadjudicated reply, and every call of
    ``lose_unadjudicated`` moves ``dropped_unadjudicated``, the sub-count a caller reads to learn
    how many events may have landed unadjudicated. A sink that starts counting on it changes what
    that counter means for the sink, so the change has to add its row to :data:`HANDOVERS` where
    a reviewer sees it, rather than pass silently because it used the right helper.

    Args:
      sources: Source text keyed by module.
      sites: How many calls each site makes; ``None`` is the roster's own table.

    Returns:
      One line per finding, sorted.

    Raises:
      SyntaxError: If a source does not parse.
    """
    expected = HANDOVERS if sites is None else sites
    made: dict[str, int] = {}
    found: list[str] = []
    for name, fn in functions(sources):
        for called, _, call in _calls(fn):
            if called != "lose_unadjudicated":
                continue
            made[name] = made.get(name, 0) + 1
            line = call.args[2] if len(call.args) > 2 else None
            for word in call.keywords:
                if word.arg == "line":
                    line = word.value
            if not isinstance(line, ast.Lambda):
                found.append(f"{name} passes lose_unadjudicated a line that is not a lambda")
            elif not _is_diag_lost(line.body):
                found.append(
                    f"{name} passes lose_unadjudicated a lambda whose body is not a _diag.lost call"
                )
    for name in sorted(set(made) | set(expected)):
        if name not in expected:
            found.append(f"{name} calls lose_unadjudicated and is not one of its sites")
        elif made.get(name, 0) != expected[name]:
            found.append(
                f"{name} calls lose_unadjudicated {made.get(name, 0)} time(s), not {expected[name]}"
            )
    return sorted(found)


def spelling_findings(sources: dict[str, str], home: str = HOME_STILL_FAILING) -> list[str]:
    """Names every place the still-failing words are spelt in code outside their helper.

    A docstring may quote the line, as ``settle_keyed``'s and ``base.py``'s do; only a string
    the program can run counts.

    Args:
      sources: Source text keyed by module.
      home: The one function allowed the words.

    Returns:
      One line per finding, sorted.

    Raises:
      SyntaxError: If a source does not parse.
    """
    found: set[str] = set()
    spelt_at_home = False
    for module, source in sources.items():
        tree = ast.parse(source)
        docstrings = _bare_strings(tree)
        inside: dict[int, str] = {}
        for name, fn in _functions_of(tree, module):
            for node in ast.walk(fn):
                inside[id(node)] = name
        for node in ast.walk(tree):
            if not (isinstance(node, ast.Constant) and isinstance(node.value, str)):
                continue
            if _WORDS not in node.value:
                continue
            if id(node) in docstrings:
                continue
            where = inside.get(id(node), f"{module}, at module level,")
            if where == home:
                spelt_at_home = True
            else:
                found.add(
                    f"{where} spells {_WORDS!r} in code; only still_failing_line "
                    "(sinks/_rounds.py) may"
                )
    if not spelt_at_home:
        found.add(f"{home} no longer spells {_WORDS!r}")
    return sorted(found)


def _passes_the_helper(line: ast.expr | None, unit: str) -> bool:
    """Whether ``line`` is ``still_failing_line(<unit>, name)``, by position or keyword.

    The call is read by its function's name, bare or through a module, and by what it binds to
    each of the helper's two parameters, so ``still_failing_line(unit="message", name=name)`` is
    the same call as ``still_failing_line("message", name)``. A third argument, another keyword,
    or a parameter bound twice or not at all is not the helper's call. A starred argument needs no
    check of its own: it binds a parameter to something that is neither the unit's literal nor
    the bare ``name``, or it is a third argument, or a keyword then binds its parameter twice.

    Args:
      line: The ``line=`` value an ``add`` call passes, or ``None`` when it passes none.
      unit: The unit word the site must pass.

    Returns:
      Whether the call binds ``unit`` to that word and ``name`` to the bare name ``name``.

    Raises:
      None.
    """
    if not isinstance(line, ast.Call):
        return False
    func = line.func
    called = func.id if isinstance(func, ast.Name) else getattr(func, "attr", None)
    if called != "still_failing_line":
        return False
    if len(line.args) > 2:
        return False
    bound: dict[str, ast.expr] = dict(zip(("unit", "name"), line.args, strict=False))
    for word in line.keywords:
        if word.arg not in ("unit", "name") or word.arg in bound:
            return False
        bound[word.arg] = word.value
    given_unit, given_name = bound.get("unit"), bound.get("name")
    return (
        isinstance(given_unit, ast.Constant)
        and given_unit.value == unit
        and isinstance(given_name, ast.Name)
        and given_name.id == "name"
    )


def still_failing_site_findings(
    sources: dict[str, str], sites: dict[str, str] | None = None
) -> list[str]:
    """Names each still-failing site that no longer passes the helper to its ``entry`` group.

    The helper's call is compared by what it binds (:func:`_passes_the_helper`), never by its
    text, so a site that spells the same call with keywords is not refused.

    Args:
      sources: Source text keyed by module.
      sites: Each site with the unit word it passes; ``None`` is the roster's own table.

    Returns:
      One line per finding, sorted.

    Raises:
      SyntaxError: If a source does not parse.
    """
    expected = STILL_FAILING_SITES if sites is None else sites
    by_name = dict(functions(sources))
    found: list[str] = []
    for site, unit in expected.items():
        if site not in by_name:
            found.append(f"{site} is listed as a still-failing site and no longer exists")
            continue
        passed = [
            {word.arg: word.value for word in call.keywords}
            for name, attribute, call in _calls(by_name[site])
            if name == "add" and attribute
        ]
        wanted = f"still_failing_line('{unit}', name)"
        if not any(
            ast.unparse(words["when"]) == "When.LAST"
            and ast.unparse(words["key"]) == "'entry'"
            and _passes_the_helper(words.get("line"), unit)
            for words in passed
            if "when" in words and "key" in words
        ):
            found.append(
                f"{site} no longer adds its entry group with when=When.LAST, key='entry' and "
                f"line={wanted}"
            )
    return sorted(found)


# --- the finished tree ---------------------------------------------------------------------------


def test_the_shapes_sit_only_in_their_homes() -> None:
    """FR-004: ``settle_raised`` and its two exemptions hold the first shape, and nothing else."""
    assert shape_findings(_tree()) == []


def test_every_in_scope_site_calls_the_helper_and_nothing_older() -> None:
    """FR-001: each of the nine sites calls ``settle_raised`` and neither call it replaced."""
    assert site_findings(_tree()) == []


def test_dropped_unadjudicated_is_counted_only_in_its_home() -> None:
    """FR-002: the count sits in ``lose_unadjudicated`` alone, and its callers ask no run."""
    assert count_findings(_tree()) == []


def test_lose_unadjudicated_builds_no_text() -> None:
    """FR-002: the home calls no ``_diag`` writer and builds no string."""
    assert text_findings(_tree()) == []


def test_the_four_unadjudicated_sites_pass_a_diag_lambda() -> None:
    """FR-002: exactly four calls, each handing a ``lambda`` whose body is ``_diag.lost(...)``."""
    assert handover_findings(_tree()) == []


def test_still_failing_after_is_spelt_only_in_its_helper() -> None:
    """FR-003: the words are in executable code only inside ``still_failing_line``."""
    assert spelling_findings(_tree()) == []


def test_the_still_failing_sites_pass_the_helper() -> None:
    """FR-003: both sites pass the helper, under ``key="entry"`` and ``when=When.LAST``."""
    assert still_failing_site_findings(_tree()) == []


# --- the corpus: the two shapes ------------------------------------------------------------------

_HOMES = '''
def settle_raised(lost, carried, retryable, kind):
    lost.add(
        carried,
        when=When.LAST if retryable else When.ALWAYS,
        key=kind,
        line=raised_line("row", "X", kind),
    )


def lose_unadjudicated(owner, count, line):
    """Counts on ``dropped_unadjudicated``."""
    context = run_context()
    when = When.LAST if context.resends_unknown(owner) else When.ALWAYS
    context.count(cast("_Counted", owner), "dropped_unadjudicated", count, when=when)
    context.announce(line, when=when)


def still_failing_line(unit, name):
    return lambda attempts, count: _diag.lost(
        unit, count, f"{name}, still failing after {attempts} attempt(s); abandoned"
    )
'''
"""A ``_rounds`` module whose three homes each hold their shape, for a case to plant beside."""


def _sink(body: str) -> str:
    """A module ``m`` whose ``Sink._round`` has ``body``, given at no indent."""
    lines = "".join(f"        {line}\n" for line in body.strip("\n").splitlines())
    return f"class Sink:\n    def _round(self, lost, c, r, kind, context, n):\n{lines}"


_BY_HAND_RAISED = (
    "m.Sink._round settles a raised call by hand; call settle_raised (sinks/_rounds.py)"
)
_BY_HAND_UNADJUDICATED = (
    "m.Sink._round counts and announces an unadjudicated reply by hand; "
    "call lose_unadjudicated (sinks/_rounds.py)"
)
_STALE_HOME_RAISED = "_rounds.settle_raised is the raised-call shape's home and no longer holds it"
_STALE_HOME_UNADJUDICATED = (
    "_rounds.lose_unadjudicated is the unadjudicated shape's home and no longer holds it"
)

_RAISED_LINE = """
lost.add(c, when=When.LAST if r else When.ALWAYS, key=kind, line=raised_line("row", "X", kind))
"""
_UNADJUDICATED = """
context = _engine.run_context()
when = When.LAST if context.resends_unknown(self) else When.ALWAYS
context.count(self, "dropped_unadjudicated", n, when=when)
context.announce(lambda: _diag.lost("event", n, f"{kind}; not retried"), when=when)
"""

REFUSED = {
    "raised-line": (_RAISED_LINE, _BY_HAND_RAISED),
    "inline-lambda": (
        """
lost.add(
    c,
    when=When.LAST if r else When.ALWAYS,
    key=f"raised {kind}",
    line=lambda n, count: _diag.lost("message", count, f"X, {n} attempt(s), {kind}"),
)
""",
        _BY_HAND_RAISED,
    ),
    "when-bound-to-a-name": (
        """
when = When.LAST if r else When.ALWAYS
lost.add(c, when=when, key=kind, line=raised_line("row", "X", kind))
""",
        _BY_HAND_RAISED,
    ),
    "inverted": (
        """
lost.add(c, when=When.ALWAYS if not r else When.LAST, key=kind, line=raised_line("row", "X", kind))
""",
        _BY_HAND_RAISED,
    ),
    "through-the-engine-module": (
        """
lost.add(
    c,
    when=_engine.When.LAST if r else _engine.When.ALWAYS,
    key=kind,
    line=raised_line("row", "X", kind),
)
""",
        _BY_HAND_RAISED,
    ),
    "raised-line-without-add": (
        """
write = raised_line("row", "X", kind)
context.announce(lambda: write(1, n), when=When.LAST if r else When.ALWAYS)
""",
        _BY_HAND_RAISED,
    ),
    "raised-line-as-attribute": (
        """
write = _rounds.raised_line("row", "X", kind)
context.announce(lambda: write(1, n), when=When.LAST if r else When.ALWAYS)
""",
        _BY_HAND_RAISED,
    ),
    "unadjudicated-by-hand": (_UNADJUDICATED, _BY_HAND_UNADJUDICATED),
    "count-named-by-keyword": (
        """
when = When.LAST if context.resends_unknown(self) else When.ALWAYS
context.count(self, name="dropped_unadjudicated", n=n, when=when)
context.announce(lambda: _diag.lost("event", n, "not retried"), when=when)
""",
        _BY_HAND_UNADJUDICATED,
    ),
}
"""Each shape planted in a sink, in every spelling the rules read, with its one finding."""


@pytest.mark.parametrize("case", list(REFUSED))
def test_the_roster_names_each_planted_shape(case: str) -> None:
    """A shape written by hand in a sink is named, with its module, function and helper."""
    body, finding = REFUSED[case]
    sources = {"_rounds": _HOMES, "m": _sink(body)}
    assert shape_findings(sources, exempt_raised={}) == [finding]


SILENT = {
    "unconditional-last": """
lost.add(c, when=When.LAST, key=kind, line=raised_line("message", "X produce", kind))
""",
    "resends-unknown-without-the-count": """
when = When.LAST if context.resends_unknown(self) else When.ALWAYS
context.announce(lambda: _diag.lost("event", n, "not retried"), when=when)
""",
    "last-else-settled": """
lost.add(c, when=When.LAST if r else When.SETTLED, key=kind, line=raised_line("row", "X", kind))
""",
    "always-else-settled": """
lost.add(c, when=When.ALWAYS if r else When.SETTLED, key=kind, line=raised_line("row", "X", kind))
""",
    "a-conditional-between-another-enums-members": """
lost.add(c, when=Rule.LAST if r else Rule.ALWAYS, key=kind, line=raised_line("row", "X", kind))
""",
    "a-conditional-between-another-modules-enum": """
lost.add(
    c,
    when=_engine.Rule.LAST if r else _engine.Rule.ALWAYS,
    key=kind,
    line=raised_line("row", "X", kind),
)
""",
    "docstring-naming-the-shape": '''
"""Adds ``when=When.LAST if retryable else When.ALWAYS`` with ``raised_line(...)``.

Counts ``context.count(self, "dropped_unadjudicated", n)`` if ``resends_unknown(self)``.
"""
return None
''',
    "a-conditional-beside-an-add-with-no-line": """
seen.add(When.LAST if r else When.ALWAYS)
""",
    "a-bare-add-with-a-line": """
add(c, line=write)
when = When.LAST if r else When.ALWAYS
""",
    "a-count-of-another-counter": """
when = When.LAST if context.resends_unknown(self) else When.ALWAYS
context.count(self, "dropped_oversized", n, when=when)
""",
    "a-bare-question-beside-a-count": """
if resends_unknown(self):
    context.count(self, "dropped_unadjudicated", n, when=When.ALWAYS)
""",
    "a-question-beside-a-bare-count": """
if context.resends_unknown(self):
    count(self, "dropped_unadjudicated", n)
""",
}
"""Neighbours of each shape, one token away from a refused case, that must stay unnamed."""


@pytest.mark.parametrize("case", list(SILENT))
def test_the_roster_is_silent_on_the_neighbouring_shapes(case: str) -> None:
    """A function one token away from a shape is not named, so the rules discriminate."""
    sources = {"_rounds": _HOMES, "m": _sink(SILENT[case])}
    assert shape_findings(sources, exempt_raised={}) == []


def test_a_stale_exemption_is_named() -> None:
    """An exempt function that no longer holds the shape must lose its row."""
    sources = {"_rounds": _HOMES, "m": _sink(SILENT["unconditional-last"])}
    assert shape_findings(sources, exempt_raised={"m.Sink._round": "shares its Lost"}) == [
        "m.Sink._round is exempt and no longer holds the raised-call shape; remove its row"
    ]


def test_an_exemption_that_still_applies_is_silent_and_one_with_no_reason_is_named() -> None:
    """An exemption is a row with a reason; the shape it covers is not reported."""
    sources = {"_rounds": _HOMES, "m": _sink(_RAISED_LINE)}
    assert shape_findings(sources, exempt_raised={"m.Sink._round": "shares its Lost"}) == []
    assert shape_findings(sources, exempt_raised={"m.Sink._round": " "}) == [
        "m.Sink._round is exempt with no reason"
    ]


_HOME_RAISED_BY_STATEMENT = """
def settle_raised(lost, carried, retryable, kind):
    if retryable:
        when = When.LAST
    else:
        when = When.ALWAYS
    lost.add(carried, when=when, key=kind, line=raised_line("row", "X", kind))
"""

_HOME_COUNTING_UNASKED = """
def lose_unadjudicated(owner, count, line):
    context = run_context()
    context.count(owner, "dropped_unadjudicated", count, when=When.ALWAYS)
    context.announce(line, when=When.ALWAYS)
"""

_HOME_ASKING_UNCOUNTED = """
def lose_unadjudicated(owner, count, line):
    context = run_context()
    when = When.LAST if context.resends_unknown(owner) else When.ALWAYS
    context.announce(line, when=when)
"""


def _homes(raised: str | None = None, unadjudicated: str | None = None) -> str:
    """``_HOMES`` with one home's source replaced."""
    first, rest = _HOMES.split("\n\n\ndef lose_unadjudicated", 1)
    second, third = ("def lose_unadjudicated" + rest).split("\n\n\ndef still_failing_line", 1)
    return "\n\n\n".join(
        [
            first if raised is None else raised,
            second if unadjudicated is None else unadjudicated,
            "def still_failing_line" + third,
        ]
    )


@pytest.mark.parametrize(
    ("sources", "findings"),
    [
        ({"_rounds": _homes(raised=_HOME_RAISED_BY_STATEMENT)}, [_STALE_HOME_RAISED]),
        ({"_rounds": _homes(unadjudicated=_HOME_COUNTING_UNASKED)}, [_STALE_HOME_UNADJUDICATED]),
        ({"_rounds": _homes(unadjudicated=_HOME_ASKING_UNCOUNTED)}, [_STALE_HOME_UNADJUDICATED]),
        ({"m": "def f():\n    return None\n"}, [_STALE_HOME_UNADJUDICATED, _STALE_HOME_RAISED]),
    ],
    ids=[
        "stale-home-raised",
        "stale-home-unadjudicated",
        "stale-home-that-asks-and-does-not-count",
        "nothing-matches",
    ],
)
def test_a_home_that_lost_its_shape_is_named(sources: dict[str, str], findings: list[str]) -> None:
    """A home is required to hold its shape, so a walker that matches nothing cannot pass."""
    assert shape_findings(sources, exempt_raised={}) == findings


def test_the_shapes_planted_in_the_real_tree_are_the_only_findings() -> None:
    """Over the real modules, a planted copy of each shape is named and nothing else is."""
    tree = _tree()
    tree["kafka"] += "\n\ndef _planted(lost, c, r, kind):\n" + "".join(
        f"    {line}\n" for line in _RAISED_LINE.strip().splitlines()
    )
    tree["honeycomb"] += "\n\ndef _planted(self, kind, n):\n" + "".join(
        f"    {line}\n" for line in _UNADJUDICATED.strip().splitlines()
    )
    assert shape_findings(tree) == [
        _BY_HAND_UNADJUDICATED.replace("m.Sink._round", "honeycomb._planted"),
        _BY_HAND_RAISED.replace("m.Sink._round", "kafka._planted"),
    ]


def test_a_module_in_a_subpackage_is_read(tmp_path: Path) -> None:
    """A sink moved into a subpackage is still read, and named by its dotted path."""
    (tmp_path / "aws").mkdir()
    (tmp_path / "_rounds.py").write_text(_HOMES, encoding="utf-8")
    (tmp_path / "aws" / "m.py").write_text(_sink(_RAISED_LINE), encoding="utf-8")
    assert shape_findings(_tree(tmp_path), exempt_raised={}) == [
        "aws.m.Sink._round settles a raised call by hand; call settle_raised (sinks/_rounds.py)"
    ]


def test_a_method_of_a_nested_class_is_named_by_its_whole_path() -> None:
    """A function is found at any class depth, and a nested ``def`` belongs to its encloser."""
    source = (
        "class Outer:\n"
        "    class Inner:\n"
        "        async def _round(self, lost, c, r, kind):\n"
        "            def later():\n"
        "                lost.add(c, when=When.LAST if r else When.ALWAYS, key=kind, line=None)\n"
        "            return later\n"
    )
    assert shape_findings({"_rounds": _HOMES, "pkg.m": source}, exempt_raised={}) == [
        _BY_HAND_RAISED.replace("m.Sink._round", "pkg.m.Outer.Inner._round")
    ]


# --- the corpus: the six checks beside the rules -------------------------------------------------


_SETTLED = 'settle_raised(lost, [0], c, fates, err, r, unit="row", name="X")'


@pytest.mark.parametrize(
    ("body", "findings"),
    [
        (_SETTLED, []),
        (f"_rounds.{_SETTLED}", []),
        (
            f"mark_may_have_landed([0], err, r)\n{_SETTLED}",
            ["m.Sink._round still calls mark_may_have_landed; settle_raised makes the mark"],
        ),
        (
            f'{_SETTLED}\nlost.add(c, when=When.LAST, key=kind, line=raised_line("row", "X", kind))',
            ["m.Sink._round still calls raised_line; settle_raised builds the line"],
        ),
        (
            "fates[0] = Outcome.REJECTED",
            ["m.Sink._round is listed as a settle_raised site and no longer calls it"],
        ),
    ],
    ids=["clean", "clean-as-attribute", "still-marks", "still-builds-the-line", "skips-the-helper"],
)
def test_a_site_that_keeps_an_older_call_is_named(body: str, findings: list[str]) -> None:
    """A listed site must call the helper and neither of the two calls the helper replaced."""
    assert site_findings({"m": _sink(body)}, ("m.Sink._round",)) == findings


def test_a_renamed_site_is_named_rather_than_dropped() -> None:
    """A rename must not shrink the guard: a listed site that is gone is a finding."""
    source = _sink("settle_raised(lost, [0], c, fates, err, r)").replace("_round", "_send_round")
    assert site_findings({"m": source}, ("m.Sink._round",)) == [
        "m.Sink._round is listed as a settle_raised site and no longer exists"
    ]


_ASKS = "m.Sink._round asks resends_unknown itself; lose_unadjudicated asks the run"
_COUNTS = (
    "m.Sink._round counts dropped_unadjudicated itself; only lose_unadjudicated "
    "(sinks/_rounds.py) may"
)


@pytest.mark.parametrize(
    ("sources", "findings"),
    [
        ({"_rounds": _HOMES}, []),
        (
            {
                "_rounds": _HOMES,
                "m": _sink('context.count(self, "dropped_unadjudicated", 1, when=When.ALWAYS)'),
            },
            [_COUNTS],
        ),
        ({"_rounds": _HOMES, "m": _sink('pending.count("dropped_unadjudicated")')}, [_COUNTS]),
        (
            {
                "_rounds": _HOMES + "\n\ndef settle_keyed(owner, context):\n"
                "    return context.resends_unknown(owner)\n"
            },
            [_ASKS.replace("m.Sink._round", "_rounds.settle_keyed")],
        ),
        (
            {
                "_rounds": _HOMES,
                "http": "class HTTPSink:\n    def _unadjudicated(self, context):\n"
                "        return context.resends_unknown(self)\n",
            },
            [_ASKS.replace("m.Sink._round", "http.HTTPSink._unadjudicated")],
        ),
        (
            {
                "_rounds": _HOMES,
                "mongodb": "class MongoDBSink:\n    def _settle_bulk(self, context):\n"
                "        return context.resends_unknown(self)\n",
            },
            [],
        ),
        (
            {"_rounds": _homes(unadjudicated=_HOME_ASKING_UNCOUNTED)},
            ["_rounds.lose_unadjudicated no longer counts dropped_unadjudicated"],
        ),
    ],
    ids=[
        "clean",
        "a-count-with-no-question",
        "a-deferral-style-count",
        "a-question-left-in-settle-keyed",
        "a-question-left-in-the-http-method",
        "a-question-another-sink-asks-for-its-own-line",
        "a-home-that-stopped-counting",
    ],
)
def test_a_count_or_a_question_off_its_home_is_named(
    sources: dict[str, str], findings: list[str]
) -> None:
    """Any ``count`` of the counter outside the home is named, with or without the question."""
    assert count_findings(sources) == findings


def test_a_renamed_home_module_keeps_its_functions_under_the_question_check() -> None:
    """Renaming ``_rounds.py`` moves the check with it: the module is read from the home's name.

    The home and a ``settle_keyed`` that asks the run itself are planted in ``_settle``, as a
    rename of the module and its constants would leave them, and the question is still named.
    """
    sources = {
        "_settle": _HOMES + "\n\ndef settle_keyed(owner, context):\n"
        "    return context.resends_unknown(owner)\n"
    }
    assert count_findings(sources, home="_settle.lose_unadjudicated") == [
        _ASKS.replace("m.Sink._round", "_settle.settle_keyed")
    ]


def _unadjudicated_home(body: str) -> dict[str, str]:
    """A ``_rounds`` whose ``lose_unadjudicated`` has ``body``, given at no indent."""
    lines = "".join(f"    {line}\n" for line in body.strip("\n").splitlines())
    return {"_rounds": f"def lose_unadjudicated(owner, count, line):\n{lines}"}


_HOME = "_rounds.lose_unadjudicated"


@pytest.mark.parametrize(
    ("sources", "findings"),
    [
        ({"_rounds": _HOMES}, []),
        (
            _unadjudicated_home("context.announce(lambda: _diag.note(count), when=When.ALWAYS)"),
            [f"{_HOME} names _diag; its line arrives whole from the caller"],
        ),
        (
            _unadjudicated_home('text = f"{count}"\ncontext.announce(line, when=When.ALWAYS)'),
            [f"{_HOME} builds an f-string; its line arrives whole from the caller"],
        ),
        (
            _unadjudicated_home('unit = "event"\ncontext.announce(line, when=When.ALWAYS)'),
            [f"{_HOME} holds the string 'event'; it builds no text"],
        ),
        (
            {"_rounds": "def settle_raised():\n    return None\n"},
            [f"{_HOME} is the unadjudicated shape's home and no longer exists"],
        ),
    ],
    ids=["clean", "calls-a-diag-writer", "builds-an-f-string", "holds-a-string", "home-is-gone"],
)
def test_text_built_in_the_unadjudicated_home_is_named(
    sources: dict[str, str], findings: list[str]
) -> None:
    """The home takes its line whole: a ``_diag`` name, an f-string or a stray string is named."""
    assert text_findings(sources) == findings


def _caller(body: str, name: str = "f") -> str:
    """A module-level function ``name`` with ``body``, given at no indent."""
    lines = "".join(f"    {line}\n" for line in body.strip("\n").splitlines())
    return f"def {name}(owner, n, write):\n{lines}"


_HANDED = 'lose_unadjudicated(owner, n, lambda: _diag.lost("event", n, "x"))'


@pytest.mark.parametrize(
    ("source", "sites", "findings"),
    [
        (_caller(_HANDED), {"m.f": 1}, []),
        (_caller(f"_rounds.{_HANDED}"), {"m.f": 1}, []),
        (
            _caller('lose_unadjudicated(owner, n, line=lambda: _diag.lost("event", n, "x"))'),
            {"m.f": 1},
            [],
        ),
        (
            _caller(
                'line = lambda: _diag.lost("event", n, "x")\nlose_unadjudicated(owner, n, line)'
            ),
            {"m.f": 1},
            ["m.f passes lose_unadjudicated a line that is not a lambda"],
        ),
        (
            _caller("lose_unadjudicated(owner, n, line=write)"),
            {"m.f": 1},
            ["m.f passes lose_unadjudicated a line that is not a lambda"],
        ),
        (
            _caller("lose_unadjudicated(owner, n, lambda: write(n))"),
            {"m.f": 1},
            ["m.f passes lose_unadjudicated a lambda whose body is not a _diag.lost call"],
        ),
        (
            _caller("lose_unadjudicated(owner, n, lambda: _diag.dropped(n))"),
            {"m.f": 1},
            ["m.f passes lose_unadjudicated a lambda whose body is not a _diag.lost call"],
        ),
        (
            _caller("lose_unadjudicated(owner, n, lambda: write.lost(n))"),
            {"m.f": 1},
            ["m.f passes lose_unadjudicated a lambda whose body is not a _diag.lost call"],
        ),
        (
            _caller(_HANDED) + "\n\n" + _caller(_HANDED, "g"),
            {"m.f": 1},
            ["m.g calls lose_unadjudicated and is not one of its sites"],
        ),
        (_caller(_HANDED), {"m.f": 2}, ["m.f calls lose_unadjudicated 1 time(s), not 2"]),
        (
            _caller("return None"),
            {"m.f": 1},
            ["m.f calls lose_unadjudicated 0 time(s), not 1"],
        ),
    ],
    ids=[
        "clean",
        "clean-as-attribute",
        "clean-by-keyword",
        "a-name-built-earlier",
        "a-name-by-keyword",
        "a-lambda-around-something-else",
        "a-lambda-around-another-diag-writer",
        "a-lambda-around-another-objects-lost",
        "a-fifth-site",
        "a-site-with-a-call-missing",
        "a-site-that-stopped-calling",
    ],
)
def test_a_handover_off_its_sites_or_without_a_diag_lambda_is_named(
    source: str, sites: dict[str, int], findings: list[str]
) -> None:
    """Each call hands a ``lambda`` whose body is ``_diag.lost(...)``, from a listed site."""
    assert handover_findings({"m": source}, sites) == findings


_SPELT = (
    "m.Sink._round spells 'still failing after' in code; only still_failing_line "
    "(sinks/_rounds.py) may"
)


@pytest.mark.parametrize(
    ("sources", "findings"),
    [
        ({"_rounds": _HOMES}, []),
        (
            {
                "_rounds": _HOMES,
                "m": _sink('write = f"X, still failing after {n} attempt(s); abandoned"'),
            },
            [_SPELT],
        ),
        ({"_rounds": _HOMES, "m": _sink('write = "still failing after"')}, [_SPELT]),
        (
            {
                "_rounds": _HOMES,
                "m": _sink('"""Writes ``still failing after N attempt(s)``."""\nreturn None'),
            },
            [],
        ),
        (
            {"_rounds": _HOMES, "m": 'LINE = "still failing after"\n'},
            [_SPELT.replace("m.Sink._round", "m, at module level,")],
        ),
        (
            {
                "_rounds": _HOMES,
                "m": 'LINE = "abandoned"\n"""Quotes ``still failing after``, as 1.x wrote it."""\n',
            },
            [],
        ),
        (
            {"_rounds": _HOMES.replace("still failing after", "failing still, after")},
            ["_rounds.still_failing_line no longer spells 'still failing after'"],
        ),
    ],
    ids=[
        "clean",
        "an-f-string-in-a-sink",
        "a-plain-string-in-a-sink",
        "a-docstring-with-the-words",
        "a-module-constant",
        "an-attribute-docstring-with-the-words",
        "a-home-that-lost-the-words",
    ],
)
def test_the_still_failing_words_in_code_off_their_helper_are_named(
    sources: dict[str, str], findings: list[str]
) -> None:
    """Only a string the program can run counts; a docstring quoting the line is not code."""
    assert spelling_findings(sources) == findings


def _settle(add: str) -> str:
    """A module-level ``settle`` whose one statement is ``add``."""
    return f"def settle(lost, retrying, name):\n    {add}\n"


_NO_LONGER = (
    "m.settle no longer adds its entry group with when=When.LAST, key='entry' and "
    "line=still_failing_line('message', name)"
)


@pytest.mark.parametrize(
    ("source", "findings"),
    [
        (
            _settle(
                'lost.add(retrying, when=When.LAST, key="entry", '
                'line=still_failing_line("message", name))'
            ),
            [],
        ),
        (
            _settle(
                'lost.add(retrying, when=When.ALWAYS, key="entry", '
                'line=still_failing_line("message", name))'
            ),
            [_NO_LONGER],
        ),
        (
            _settle(
                'lost.add(retrying, when=When.LAST, key="held", '
                'line=still_failing_line("message", name))'
            ),
            [_NO_LONGER],
        ),
        (
            _settle(
                'lost.add(retrying, when=When.LAST, key="entry", '
                'line=still_failing_line("record", name))'
            ),
            [_NO_LONGER],
        ),
        (
            _settle(
                'lost.add(retrying, when=When.LAST, key="entry", '
                'line=lambda n, count: _diag.lost("message", count, f"{name}, {n}"))'
            ),
            [_NO_LONGER],
        ),
        (
            _settle("return None").replace("def settle", "def settle_all"),
            ["m.settle is listed as a still-failing site and no longer exists"],
        ),
        (
            _settle(
                'lost.add(retrying, when=When.LAST, key="entry", '
                'line=still_failing_line(unit="message", name=name))'
            ),
            [],
        ),
        (
            _settle(
                'lost.add(retrying, when=When.LAST, key="entry", '
                'line=still_failing_line(name=name, unit="message"))'
            ),
            [],
        ),
        (
            _settle(
                'lost.add(retrying, when=When.LAST, key="entry", '
                'line=_rounds.still_failing_line("message", name=name))'
            ),
            [],
        ),
        (
            _settle(
                'lost.add(retrying, when=When.LAST, key="entry", '
                'line=still_failing_line(unit="record", name=name))'
            ),
            [_NO_LONGER],
        ),
        (
            _settle(
                'lost.add(retrying, when=When.LAST, key="entry", '
                'line=still_failing_line("message", name=label))'
            ),
            [_NO_LONGER],
        ),
        (
            _settle(
                'lost.add(retrying, when=When.LAST, key="entry", '
                'line=still_failing_line("record", name, unit="message"))'
            ),
            [_NO_LONGER],
        ),
        (
            _settle(
                'lost.add(retrying, when=When.LAST, key="entry", '
                'line=still_failing_line("message", name, extra))'
            ),
            [_NO_LONGER],
        ),
        (
            _settle(
                'lost.add(retrying, when=When.LAST, key="entry", '
                'line=still_failing_line("message", name, sep=","))'
            ),
            [_NO_LONGER],
        ),
        (
            _settle(
                'lost.add(retrying, when=When.LAST, key="entry", line=raised_line("message", name))'
            ),
            [_NO_LONGER],
        ),
    ],
    ids=[
        "clean",
        "another-rule",
        "another-key",
        "another-unit",
        "an-inline-lambda",
        "renamed",
        "clean-by-keyword",
        "clean-by-keyword-reordered",
        "clean-mixed-as-attribute",
        "another-unit-by-keyword",
        "another-name-by-keyword",
        "the-unit-bound-twice",
        "a-third-argument",
        "another-keyword",
        "another-helper",
    ],
)
def test_a_still_failing_site_that_stopped_passing_the_helper_is_named(
    source: str, findings: list[str]
) -> None:
    """Both sites pass the helper with their unit, under the ``entry`` key and ``When.LAST``."""
    assert still_failing_site_findings({"m": source}, {"m.settle": "message"}) == findings
