"""SPEC-112 condition 5, generated: the exit's added closes over random small sink graphs.

Each seed builds two to six sinks — package leaves (a ``MemorySink`` whose shipped ``close`` the
child records), shipped ``MultiSink`` and ``FilteringSink`` wrappers, and the caller's own
wrappers that close or leave their members, with and without the package's base — joined by
random edges of every kind the fourth diff review found a static read can miss: a direct
attribute, a ``weakref.proxy``, a plain helper object, a nested container, a bound method and a
closure. Shared members and cycles through a caller's wrapper are drawn too. It then puts them
through random states: handed or not (a proxy handed as the root too), configured, written,
closed by a swap or a ``shutdown()``, owed with an expired drain still inside an ``emit``,
superseded, and a member whose close a caller's thread has in flight when the exit runs. The child
runs the real exit and records every close and every ``emit`` of every sink, with the chain of
closes that led to it.

The parent judges each run against an oracle built from what the child did and the edges the seed
drew — never from the selection's own output. A close is the exit's handed closes' when the root
of its chain is a handed sink and it began once ``_close_handed`` had. **Qualifying** (Andrew's
ruling of 2026-11-30) is a candidate whose drawn graph, itself included, is all package sinks
joined by no proxy. U is every sink a close had started on before the exit's closes, and the drawn
graph of every live holder outside the qualifying candidates. Then, for every sink:

- a sink the exit's handed closes touch is closed once in the whole run, never in U, never during
  an ``emit`` of it, and its close's root qualifies;
- **liveness**: a qualifying candidate whose drawn graph shares nothing with U is closed exactly
  once, unless a holder outside the candidates that the library writes to or closes is not all
  the package's own, in which case the exit closes none of them.

The seeds below are fixed, so a failure reproduces; ``LOG_FOUNDRY_EXIT_PROPERTY_SEEDS=N`` adds ``N``
more. The test also holds that the fixed seeds still draw each shape the third and fourth diff
reviews built by hand. Serves invariant 5.
"""

from __future__ import annotations

import json
import os
import random
import subprocess
import sys
import textwrap
from concurrent.futures import ThreadPoolExecutor
from typing import Any

_CALLER = ("Closes", "Leaves", "DuckCloses", "DuckLeaves")
"""The caller's wrapper kinds: with the package's base and without, closing members or not."""

_SHIPPED = ("MultiSink", "FilteringSink")
"""The shipped wrapper kinds, whose closes forward through the keep."""

_PACKAGE = ("Rec", *_SHIPPED)
"""The kinds that are the package's own: the recorded ``MemorySink`` leaf and the wrappers."""

_CLOSING = ("Closes", "DuckCloses")
"""The caller's wrapper kinds whose ``close()`` closes their members."""

_DUCKS = ("DuckCloses", "DuckLeaves")
"""The caller's wrapper kinds with no package base, which the record's stamp cannot see into."""

_HIDDEN = ("holder", "nested", "bound", "closure")
"""Edge kinds a caller's wrapper may hold a member by that the read cannot follow, or need not."""

_SEEDS = list(range(60))
"""The fixed seeds; each is one child process."""


def _node(name: str, kind: str, members: list[list[str]] | None = None) -> dict[str, Any]:
    """One drawn sink: its name, kind, members as ``[name, edge kind]`` pairs, and slowness."""
    return {"name": name, "kind": kind, "members": members or [], "slow": False}


def _motif(
    rng: random.Random,
) -> tuple[list[dict[str, Any]], list[list[str]], str | None, set[str]]:
    """Plants, or not, one of the shapes the diff reviews built by hand, as a graph's start.

    Third review: ``q1`` a shipped wrapper over a caller's wrapper that closes a sink the library
    wrote to; ``q5`` a handed ``MultiSink`` over a member a shipped wrapper the caller closes at
    exit, never handed, also holds, half the time with a log first so a worker exists;
    ``1d`` a shipped wrapper over a sink beneath a written caller's wrapper that leaves it alone;
    ``q2`` two handed sinks sharing a member. Fourth review: a proxy handed as the root, a shipped
    wrapper over a proxy, a caller's wrapper over a sink through a hidden edge, and a written
    caller's wrapper whose ``close`` reaches a handed package sink through a hidden edge. The
    random steps never hand the sinks a motif names as protected.

    Returns:
      The planted sinks, their steps in order, the sink a caller closes at exit, and the
      protected sinks.
    """
    roll = rng.random()
    shipped = rng.choice(_SHIPPED)
    if roll < 0.1:
        nodes = [
            _node("n0", "Rec"),
            _node("n1", rng.choice(_CLOSING), [["n0", "direct"]]),
            _node("n2", shipped, [["n1", "direct"]]),
        ]
        return nodes, [["hand", "n0"], ["log"], ["hand", "n2"]], None, set()
    if roll < 0.2:
        nodes = [
            _node("n0", "Rec"),
            _node("n1", "MultiSink", [["n0", "direct"]]),
            _node("n2", "MultiSink", [["n0", "direct"]]),
        ]
        nodes[0]["slow"] = True
        drain = [["log"], ["shutdown"], ["hand", "n1"]]
        steps = drain if rng.random() < 0.5 else [["shutdown"], ["hand", "n1"]]
        return nodes, steps, "n2", {"n0", "n1", "n2"}
    if roll < 0.3:
        leaves = rng.choice([kind for kind in _CALLER if kind not in _CLOSING])
        nodes = [
            _node("n0", "Rec"),
            _node("n1", leaves, [["n0", "direct"]]),
            _node("n2", shipped, [["n0", "direct"]]),
        ]
        return nodes, [["hand", "n2"], ["hand", "n1"], ["log"], ["shutdown"]], None, {"n0"}
    if roll < 0.4:
        nodes = [
            _node("n0", "Rec"),
            _node("n1", rng.choice((*_PACKAGE, *_CLOSING)), [["n0", "direct"]]),
            _node("n2", rng.choice((*_PACKAGE, *_CLOSING)), [["n0", "direct"]]),
        ]
        for node in nodes[1:]:
            if node["kind"] == "Rec":
                node["kind"] = "MultiSink"
        return nodes, [["hand", "n1"], ["hand", "n2"]], None, set()
    if roll < 0.5:
        nodes = [_node("n0", "Rec")]
        return nodes, [["hand-proxy", "n0"], ["hand", "n0"], ["log"], ["shutdown"]], None, set()
    if roll < 0.6:
        nodes = [_node("n0", "Rec"), _node("n1", shipped, [["n0", "proxy"]])]
        return nodes, [["hand", "n1"], ["hand", "n0"], ["log"], ["shutdown"]], None, set()
    if roll < 0.7:
        kind = rng.choice(_HIDDEN)
        nodes = [_node("n0", "Rec"), _node("n1", rng.choice(_CLOSING), [["n0", kind]])]
        return nodes, [["hand", "n1"], ["hand", "n0"], ["log"], ["shutdown"]], None, set()
    if roll < 0.8:
        kind = rng.choice(_HIDDEN)
        nodes = [_node("n0", "Rec"), _node("n1", rng.choice(_CLOSING), [["n0", kind]])]
        return nodes, [["hand", "n0"], ["hand", "n1"], ["log"], ["shutdown"]], None, set()
    if roll < 0.88:
        kind = rng.choice((*_HIDDEN, "proxy"))
        nodes = [
            _node("n0", "Rec"),
            _node("n1", rng.choice(_CLOSING), [["n0", kind]]),
            _node("n2", "Rec"),
        ]
        steps = [["hand", "n0"], ["hand", "n1"], ["log"], ["flush"], ["hand", "n2"], ["drop", "n1"]]
        return nodes, steps, None, {"n1"}
    return [], [], None, set()


def _plan(seed: int) -> dict[str, Any]:
    """Draws one seed's sinks, edges and steps: a motif or none, then random sinks and steps.

    The sink a caller closes at exit is a shipped wrapper never handed, beneath no handed sink,
    over one leaf: the library never records such a wrapper, so while its close is in flight
    only the members its forward has reached are known to be closing, and a wrapper with a second
    member or a caller's wrapper beneath it would close a sink the exit cannot see coming. That
    is a caller closing a sink graph it shares with the library during the exit, recorded under
    invariant 5 rather than drawn here.
    """
    rng = random.Random(seed)  # noqa: S311
    nodes, planted, in_flight, protected = _motif(rng)
    fixed = len(nodes)
    count = max(2, rng.randint(fixed, 6))
    kinds = rng.choices(
        ["Rec", *_CALLER, *_SHIPPED], weights=[3, 3, 1, 2, 1, 3, 1], k=count - fixed
    )
    nodes.extend(_node(f"n{i}", kind) for i, kind in enumerate(kinds, start=fixed))
    for i in range(fixed, count):
        node = nodes[i]
        if node["kind"] == "Rec":
            continue
        pool = list(range(i)) if node["kind"] in _SHIPPED else [j for j in range(count) if j != i]
        if not pool:
            node["kind"] = "Rec"
            continue
        width = 1 if node["kind"] == "FilteringSink" else rng.randint(1, min(2, len(pool)))
        for j in rng.sample(pool, width):
            if node["kind"] in _SHIPPED:
                edge = rng.choices(["direct", "proxy"], weights=[4, 1])[0]
            else:
                edge = rng.choices(["direct", "proxy", *_HIDDEN], weights=[3, 1, 1, 1, 1, 1])[0]
            node["members"].append([nodes[j]["name"], edge])
    dropped = {step[1] for step in planted if step[0] == "drop"}
    for node in nodes[fixed:]:
        node["members"] = [edge for edge in node["members"] if edge[0] not in dropped]
        if not node["members"] and node["kind"] != "Rec":
            node["kind"] = "Rec"
    names = [node["name"] for node in nodes if node["name"] not in protected]
    steps: list[list[str]] = []
    for _ in range(rng.randint(1, 5)):
        action = rng.choices(["hand", "log", "shutdown", "flush"], weights=[6, 2, 1, 1])[0]
        if action == "hand":
            steps.append(["hand", rng.choice(names)] if names else ["log"])
        else:
            steps.append([action])
    if in_flight is not None:
        steps.extend(planted)
    else:
        places = sorted(rng.randint(0, len(steps)) for _ in planted)
        for offset, (place, step) in enumerate(zip(places, planted, strict=True)):
            steps.insert(place + offset, step)
    if in_flight is None and rng.random() < 0.2:
        steps.append(["wedge"])
    if names and rng.random() < 0.15:
        steps.append(["drop", rng.choice(names)])
    handed = {step[1] for step in steps if step[0] in ("hand", "hand-proxy")}
    reach = _closure(nodes, handed)
    kind_of = {node["name"]: node["kind"] for node in nodes}
    loose = [
        node["name"]
        for node in nodes
        if node["kind"] in _SHIPPED
        and node["name"] not in handed | reach
        and len(node["members"]) == 1
        and node["members"][0][1] == "direct"
        and kind_of[node["members"][0][0]] == "Rec"
    ]
    if in_flight not in loose:
        in_flight = rng.choice(loose) if loose and rng.random() < 0.5 else None
    if in_flight is not None:
        target = next(node for node in nodes if node["name"] == in_flight)
        for node in nodes:
            if node["name"] == target["members"][0][0]:
                node["slow"] = True
    steps = [step for step in steps if step != ["drop", in_flight]]
    return {"seed": seed, "nodes": nodes, "steps": steps, "in_flight": in_flight}


def _edges(nodes: list[dict[str, Any]]) -> dict[str, list[str]]:
    """Each sink's members, by name, as the seed drew them, whatever the edge's kind."""
    return {node["name"]: [member for member, _kind in node["members"]] for node in nodes}


def _closure(nodes: list[dict[str, Any]], roots: set[str]) -> set[str]:
    """Every sink beneath the roots over the drawn edges; a root is in it only round a cycle.

    A root named ``~n`` is a proxy handed for ``n``, whose one drawn edge is to ``n``.
    """
    edges = _edges(nodes)
    seen: set[str] = set()
    stack = [m for root in roots for m in ([root[1:]] if root.startswith("~") else edges[root])]
    while stack:
        name = stack.pop()
        if name in seen:
            continue
        seen.add(name)
        stack.extend(edges[name])
    return seen


def _qualifies(nodes: list[dict[str, Any]], name: str) -> bool:
    """Whether a handed sink's drawn graph is all the package's own, joined by no proxy."""
    if name.startswith("~"):
        return False
    by_name = {node["name"]: node for node in nodes}
    graph = _closure(nodes, {name}) | {name}
    return all(
        by_name[member]["kind"] in _PACKAGE
        and all(edge == "direct" for _m, edge in by_name[member]["members"])
        for member in graph
    )


_CHILD = textwrap.dedent(
    """
    import atexit, faulthandler, gc, json, sys, threading, time, weakref
    faulthandler.dump_traceback_later(30, exit=True)
    PLAN = json.loads(sys.argv[1])
    T0 = time.monotonic()
    REC = {"closes": [], "emits": {}, "hands": [], "written": [], "refused": [],
           "exit_at": None, "wedged": None, "dead": [], "dropped": []}
    LOCK = threading.Lock()
    LOCAL = threading.local()
    WEDGE = [False]
    WEDGED = threading.Event()

    def now():
        return time.monotonic() - T0

    def report():
        sys.stdout.write(json.dumps(REC) + "\\n")
        sys.stdout.flush()

    atexit.register(report)
    import log_foundry
    from log_foundry import _lifecycle
    from log_foundry.sinks.base import Sink as SinkBase
    from log_foundry.sinks.filtering import FilteringSink
    from log_foundry.sinks.memory import MemorySink
    from log_foundry.sinks.multi import MultiSink

    CLOSE_CODES = set()

    def chain():
        names = []
        frame = sys._getframe(3)
        while frame is not None:
            if frame.f_code in CLOSE_CODES:
                holder = frame.f_locals.get("self")
                if holder is not None:
                    names.append(holder.__dict__["name"])
            frame = frame.f_back
        return names

    def record_close(sink, body):
        entry = {"n": sink.__dict__["name"], "th": threading.current_thread().name, "s": now(),
                 "e": None, "chain": chain()}
        with LOCK:
            REC["closes"].append(entry)
        active = getattr(LOCAL, "closing", None)
        if active is None:
            active = LOCAL.closing = set()
        try:
            if sink.__dict__.get("slow"):
                time.sleep(0.3)
            if id(sink) not in active:
                active.add(id(sink))
                try:
                    body()
                finally:
                    active.discard(id(sink))
        finally:
            entry["e"] = now()

    def record_emit(sink, body):
        active = getattr(LOCAL, "emitting", None)
        if active is None:
            active = LOCAL.emitting = set()
        if id(sink) in active:
            return
        name = sink.__dict__["name"]
        entry = [now(), None]
        with LOCK:
            REC["emits"].setdefault(name, []).append(entry)
            if not active:
                REC["written"].append(name)
        active.add(id(sink))
        try:
            if (WEDGE[0] and not WEDGED.is_set()
                    and threading.current_thread().name.startswith("log-foundry-")):
                WEDGED.set()
                REC["wedged"] = name
                time.sleep(1.2)
            body()
        finally:
            active.discard(id(sink))
            entry[1] = now()

    class Holder:
        pass

    def reach(sink, slot, kind):
        value = getattr(sink, slot)
        if kind == "holder":
            return value.s
        if kind == "nested":
            return value[0][0]
        return value

    class Node:
        kind = "Rec"
        closes_members = False

        def __init__(self, name):
            self.name = name
            self.edges = ()

        def hold(self, members):
            edges = []
            for i, (member, kind) in enumerate(members):
                slot = f"m{i}"
                if kind == "proxy":
                    value = weakref.proxy(member)
                elif kind == "holder":
                    value = Holder()
                    value.s = member
                elif kind == "nested":
                    value = [[member]]
                elif kind == "bound":
                    value = member.close
                elif kind == "closure":
                    value = (lambda m: lambda: m.close())(member)
                else:
                    value = member
                setattr(self, slot, value)
                edges.append((slot, kind))
            self.edges = tuple(edges)

        def emit(self, batch):
            record_emit(self, lambda: [reach(self, slot, kind).emit(batch)
                                       for slot, kind in self.edges
                                       if kind not in ("bound", "closure")])

        def close(self):
            def body():
                if not self.closes_members:
                    return
                for slot, kind in self.edges:
                    if kind in ("bound", "closure"):
                        getattr(self, slot)()
                    else:
                        reach(self, slot, kind).close()
            record_close(self, body)

    class Rec(MemorySink):
        kind = "Rec"

        def __init__(self, name):
            super().__init__()
            self.name = name

        def emit(self, batch):
            record_emit(self, lambda: MemorySink.emit(self, batch))

    class Closes(Node, SinkBase):
        kind = "Closes"
        closes_members = True

    class Leaves(Node, SinkBase):
        kind = "Leaves"

    class DuckCloses(Node):
        kind = "DuckCloses"
        closes_members = True

    class DuckLeaves(Node):
        kind = "DuckLeaves"

    CLOSE_CODES.add(Node.close.__code__)
    for cls in (MultiSink, FilteringSink, MemorySink):
        def close(self, _real=cls.close):
            record_close(self, lambda: _real(self))

        cls.close = close
        CLOSE_CODES.add(close.__code__)
    for cls in (MultiSink, FilteringSink):
        def emit(self, batch, _real=cls.emit):
            record_emit(self, lambda: _real(self, batch))

        cls.emit = emit

    real_close_handed = _lifecycle._close_handed

    def close_handed(op):
        if REC["exit_at"] is None:
            REC["exit_at"] = now()
            REC["dead"] = [name for name, ref in REFS.items() if ref() is None]
            REC["written"].extend(
                "~" + name for name, proxy in PROXIES
                if _lifecycle._state._closes.was_written(proxy)
            )
        return real_close_handed(op)

    _lifecycle._close_handed = close_handed

    @log_foundry.trace
    def work():
        log_foundry.info("x")

    log_foundry.configure(service="property")
    NODES = {}
    for spec in PLAN["nodes"]:
        kind = spec["kind"]
        if kind in ("MultiSink", "FilteringSink"):
            members = [NODES[m] if edge == "direct" else weakref.proxy(NODES[m])
                       for m, edge in spec["members"]]
            if kind == "MultiSink":
                sink = MultiSink(*members)
            else:
                sink = FilteringSink(members[0], predicate=lambda event: True)
            sink.name, sink.kind = spec["name"], kind
        else:
            sink = globals()[kind](spec["name"])
        sink.slow = spec["slow"]
        NODES[spec["name"]] = sink
    for spec in PLAN["nodes"]:
        if spec["kind"] not in ("MultiSink", "FilteringSink", "Rec") and spec["members"]:
            NODES[spec["name"]].hold([(NODES[m], edge) for m, edge in spec["members"]])

    REFS = {}
    for name, node in NODES.items():
        try:
            REFS[name] = weakref.ref(node)
        except TypeError:
            pass
    PROXIES = []
    CONFIGURED = [None]
    for step in PLAN["steps"]:
        if step[0] in ("hand", "hand-proxy"):
            target = NODES[step[1]]
            name = step[1]
            if step[0] == "hand-proxy":
                target = weakref.proxy(target)
                PROXIES.append((step[1], target))
                name = "~" + step[1]
            try:
                log_foundry.configure(sink=target)
            except Exception as exc:
                REC["refused"].append([name, type(exc).__name__])
            else:
                CONFIGURED[0] = name
                REC["hands"].append(name)
        elif step[0] == "log":
            work()
        elif step[0] == "flush":
            log_foundry.flush(timeout=5.0)
        elif step[0] == "shutdown":
            log_foundry.shutdown(timeout=5.0)
        elif step[0] == "drop":
            NODES.pop(step[1], None)
            target = sink = node = None
            gc.collect()
            REC["dropped"].append(step[1])
        elif step[0] == "wedge" and CONFIGURED[0] is not None:
            WEDGE[0] = True
            work()
            log_foundry.flush(timeout=0.05)
            if WEDGED.wait(0.5):
                log_foundry.shutdown(timeout=0.3)
            WEDGE[0] = False

    if PLAN["in_flight"] is not None:
        target = NODES[PLAN["in_flight"]]

        def start_close():
            threading.Thread(target=target.close, daemon=True, name="caller-closer").start()
            deadline = time.monotonic() + 5
            while time.monotonic() < deadline and not any(
                c["n"] != target.name and c["chain"][-1:] == [target.name]
                for c in list(REC["closes"])
            ):
                time.sleep(0.01)

        atexit.register(start_close)
    """
)


def _run_seed(seed: int) -> tuple[dict[str, Any], dict[str, Any], str]:
    """Runs one seed's child and returns its plan, its record and its stderr."""
    plan = _plan(seed)
    result = subprocess.run(  # noqa: S603
        [sys.executable, "-c", _CHILD, json.dumps(plan)],
        capture_output=True,
        text=True,
        timeout=60,
        check=False,
    )
    lines = [line for line in result.stdout.splitlines() if line.startswith("{")]
    if result.returncode != 0 or not lines:
        raise AssertionError(
            f"seed {seed}: the child failed (exit {result.returncode}): {result.stderr[-2000:]}"
        )
    record: dict[str, Any] = json.loads(lines[-1])
    return plan, record, result.stderr


def _oracle(plan: dict[str, Any], record: dict[str, Any]) -> dict[str, Any]:
    """The candidates, the qualifying ones, U and the hidden-holder flag, from the run and edges.

    U is every sink a close had started on before the exit's closes, and the drawn graph of every
    live holder the library writes to, has closed or will close. ``hidden`` is whether the library
    ever wrote to or closed a sink that is not the package's own, alive or collected since, or a
    live holder outside the candidates is not: the exit then closes none of them. A candidate that does not qualify
    is never closed by the library, so what it reaches is not in U here: closing that at exit is
    no second close unless the caller closes the candidate itself, the invariant-5 exception for a
    caller closing what it handed. The selection adds what it can read of such a candidate to U
    anyway, so a qualifying candidate it reaches (``left``) is exempt from the liveness check.
    """
    nodes = plan["nodes"]
    exit_at = record["exit_at"]
    started = {c["n"] for c in record["closes"] if exit_at is not None and c["s"] < exit_at}
    running = {
        c["n"]
        for c in record["closes"]
        if exit_at is not None and c["s"] < exit_at and (c["e"] is None or c["e"] > exit_at)
    }
    handed = set(record["hands"])
    written = set(record["written"])
    dead = set(record["dead"])
    candidates = {
        name
        for name in handed
        if name not in written and name not in started and name.lstrip("~") not in dead
    }
    qualifying = {name for name in candidates if _qualifies(nodes, name)}
    configured = record["hands"][-1] if record["hands"] else None
    outside = ((handed - candidates) | running) - dead
    if configured is not None and configured not in candidates:
        outside.add(configured)
    u = started | outside | _closure(nodes, outside)
    kinds = {node["name"]: node["kind"] for node in nodes}
    ever = {name for name in written | started if not name.startswith("~")}
    hidden = any(kinds[name] not in _PACKAGE for name in ever) or any(
        name.startswith("~") for name in written
    )
    hidden = hidden or any(not _qualifies(nodes, name) for name in outside)
    left = candidates - qualifying
    return {
        "candidates": candidates,
        "qualifying": qualifying,
        "u": u,
        "hidden": hidden,
        "left": left | _closure(nodes, left),
    }


def _overlaps(a: list[Any], b: list[Any]) -> bool:
    """Whether two ``[start, end]`` spans meet; an end of ``None`` never came."""
    a_end = float("inf") if a[1] is None else a[1]
    b_end = float("inf") if b[1] is None else b[1]
    return a[0] < b_end and b[0] < a_end


def _judge(plan: dict[str, Any], record: dict[str, Any], *, liveness: bool = True) -> list[str]:
    """Every way one seed's exit broke condition 5, each naming the sink, the closes and by whom.

    A close is the exit's handed closes' when the root of its chain is a handed sink and it began
    once ``_close_handed`` had: attributed by time and by root, never by what the selection
    returned. The per-sink checks cover every sink those closes touched; sinks they never touched
    are left to the swap's, ``shutdown()``'s and the drain's closes, whose recorded exceptions to
    invariant 5 this test does not re-judge. ``liveness`` exists so the mutation run can show the
    liveness check is what kills a selection that closes too little.
    """
    seed = plan["seed"]
    failures: list[str] = []
    oracle = _oracle(plan, record)
    u, qualifying = oracle["u"], oracle["qualifying"]
    handed = set(record["hands"])
    exit_at = record["exit_at"]
    by_sink: dict[str, list[dict[str, Any]]] = {}
    for close in record["closes"]:
        by_sink.setdefault(close["n"], []).append(close)

    def root_of(close: dict[str, Any]) -> str:
        return str(close["chain"][-1] if close["chain"] else close["n"])

    def who(close: dict[str, Any]) -> str:
        return (
            f"{close['th']} via {[*reversed(close['chain']), close['n']]} (root {root_of(close)})"
        )

    def by_handed(close: dict[str, Any]) -> bool:
        return exit_at is not None and root_of(close) in handed and close["s"] >= exit_at

    for name, closes in by_sink.items():
        mine = [close for close in closes if by_handed(close)]
        if not mine:
            continue
        if len(closes) > 1:
            failures.append(
                f"seed {seed}: {name}, closed by the exit's handed closes, was closed "
                f"{len(closes)} times: {[who(c) for c in closes]}"
            )
        failures.extend(
            f"seed {seed}: the exit's handed closes closed {name}, in U: {who(close)}"
            for close in mine
            if name in u
        )
        failures.extend(
            f"seed {seed}: the exit's handed closes closed {name} from {root_of(close)}, which "
            f"is not a candidate that is the package's own: {who(close)}"
            for close in mine
            if root_of(close) not in qualifying
        )
        failures.extend(
            f"seed {seed}: {name} closed by {who(close)} during an emit of it {emit}"
            for close in mine
            for emit in record["emits"].get(name, [])
            if _overlaps([close["s"], close["e"]], emit)
        )
    if liveness and exit_at is not None and not oracle["hidden"]:
        nodes = plan["nodes"]
        for name in sorted(qualifying):
            graph = _closure(nodes, {name}) | {name}
            if graph & u or name in oracle["left"]:
                continue
            count = len(by_sink.get(name, []))
            if count != 1:
                failures.append(
                    f"seed {seed}: {name} is the package's own, handed, never written and "
                    f"shares nothing with U, but was closed {count} times"
                )
    return failures


def _seeds() -> list[int]:
    """The fixed seeds and, under ``LOG_FOUNDRY_EXIT_PROPERTY_SEEDS``, that many more."""
    extra = int(os.environ.get("LOG_FOUNDRY_EXIT_PROPERTY_SEEDS", "0"))
    return _SEEDS + list(range(10_000, 10_000 + extra))


def _shapes(plan: dict[str, Any], record: dict[str, Any]) -> set[str]:
    """Which of the hand-measured shapes one seed's exit met, read from the oracle and the edges."""
    nodes = plan["nodes"]
    by_name = {node["name"]: node for node in nodes}
    oracle = _oracle(plan, record)
    candidates, u, qualifying = oracle["candidates"], oracle["u"], oracle["qualifying"]
    handed = set(record["hands"])
    exit_at = record["exit_at"]
    found: set[str] = set()

    def kind(name: str) -> str:
        return "proxy" if name.startswith("~") else str(by_name[name]["kind"])

    def edge_kinds(names: set[str]) -> set[str]:
        return {
            edge
            for name in names
            if not name.startswith("~")
            for _m, edge in by_name[name]["members"]
        }

    graphs = {name: _closure(nodes, {name}) | {name} for name in candidates}
    for name, graph in graphs.items():
        wrappers = [m for m in graph if not m.startswith("~") and kind(m) in _CLOSING]
        if kind(name) in _SHIPPED and any(_closure(nodes, {w}) & u for w in wrappers):
            found.add("q1: a shipped candidate over a caller's wrapper reaching U")
        closing = {
            c["n"]
            for c in record["closes"]
            if c["chain"][-1:] == [plan["in_flight"]] and c["n"] not in handed
        }
        if graph & closing:
            found.add("q5: a candidate over a member whose close is in flight")
        waited = {
            c["n"]
            for c in record["closes"]
            if c["n"] in closing
            and exit_at is not None
            and c["e"] is not None
            and c["e"] <= exit_at
        }
        if graph & waited:
            found.add("q5 with a worker: the exit drain waited for that close before the selection")
        for other, other_graph in graphs.items():
            apart = other not in graph and name not in other_graph
            if other != name and apart and graph & other_graph and wrappers:
                found.add("q2: two candidates share a member beneath a caller's wrapper")
        if name.startswith("~") and name[1:] in u:
            found.add("r4: a proxy handed as the root over a sink another owner closes")
        if kind(name) in _SHIPPED and "proxy" in edge_kinds(graph) and graph & u:
            found.add(f"r4: a {kind(name)} over a proxy to a sink another owner closes")
        hidden = edge_kinds(graph) & set(_HIDDEN)
        if kind(name) in _CALLER and hidden and graph & u:
            found.update(
                f"r4: a caller's candidate over a closed sink by a {e} edge" for e in hidden
            )
        if name in qualifying and not graph & u:
            found.add("liveness: a qualifying candidate that shares nothing with U")
    for name in handed - candidates:
        hidden = edge_kinds(_closure(nodes, {name}) | {name}) & {"bound", "closure"}
        if hidden and kind(name) in _CLOSING and candidates & _closure(nodes, {name}):
            found.add("r4: a caller's sink the library closed reaches a candidate unseen")
    dead = set(record["dead"])
    started = {c["n"] for c in record["closes"] if exit_at is not None and c["s"] < exit_at}
    for name in dead & started:
        unwritten = set(record["hands"]) - set(record["written"])
        hidden_edge = edge_kinds({name}) & {*_HIDDEN, "proxy"}
        if kind(name) in _CLOSING and hidden_edge and _closure(nodes, {name}) & unwritten:
            found.add("r5: a caller's sink the library closed, collected, reached a handed sink")
    return found


_SHAPES_DRAWN = {
    "q1: a shipped candidate over a caller's wrapper reaching U",
    "q2: two candidates share a member beneath a caller's wrapper",
    "q5: a candidate over a member whose close is in flight",
    "q5 with a worker: the exit drain waited for that close before the selection",
    "r4: a proxy handed as the root over a sink another owner closes",
    "r4: a MultiSink over a proxy to a sink another owner closes",
    "r4: a FilteringSink over a proxy to a sink another owner closes",
    "r4: a caller's candidate over a closed sink by a holder edge",
    "r4: a caller's candidate over a closed sink by a nested edge",
    "r4: a caller's candidate over a closed sink by a bound edge",
    "r4: a caller's candidate over a closed sink by a closure edge",
    "r4: a caller's sink the library closed reaches a candidate unseen",
    "r5: a caller's sink the library closed, collected, reached a handed sink",
    "liveness: a qualifying candidate that shares nothing with U",
}
"""What the fixed seeds must draw between them, so the rules are tested at all."""


def test_the_exit_closes_each_generated_graph_once_by_its_owner() -> None:
    """Condition 5 over every seed: once, never in U, only the package's own, and never too few.

    Each failure names its seed, the sink, its closes and the chain of closes behind each, so a
    seed reproduces alone: ``_judge(*_run_seed(seed)[:2])``. The fixed seeds must also still draw
    each shape the third and fourth diff reviews built by hand; without that, a change to the
    generator could stop drawing the shapes the rules exist for, and this would pass over graphs
    that test none.
    """
    with ThreadPoolExecutor(max_workers=12) as pool:
        runs = list(pool.map(_run_seed, _seeds()))
    failures = [failure for plan, record, _stderr in runs for failure in _judge(plan, record)]
    assert not failures, "\n".join(failures[:40])
    fixed = [(plan, record) for plan, record, _stderr in runs if plan["seed"] in _SEEDS]
    drawn = set().union(*(_shapes(plan, record) for plan, record in fixed))
    assert drawn >= _SHAPES_DRAWN, _SHAPES_DRAWN - drawn
