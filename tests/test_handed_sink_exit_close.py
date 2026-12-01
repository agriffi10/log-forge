"""SPEC-112 FR-002: the exit closes, once, every handed sink the library never wrote to.

A sink is closed only once the library has armed it, so a sink handed to ``configure(sink=…)`` and
never written to was closed in some orders of calls and left open in others, and an unused
``FileSink`` kept its descriptor (§12 #77). At exit, after the drain's own closes, the library now
closes each sink passed as ``sink=`` that is still alive, was never armed, is not released, may be
released by this process, and lies beneath no other live sink handed to the library or held by
it. ``shutdown()`` never closes such a sink (Andrew's rulings Q2 and Q16 of 2026-11-30).

The #77 rows are a table of child processes. Each child records, for every close, the phase it ran
in: ``swap`` and ``shutdown`` around those calls, ``exit-take`` from an ``atexit`` marker registered
after the row's last step, which runs first at exit, and ``exit-handed`` from a wrapper the child
puts around ``_lifecycle._close_handed``, the exit's added closes. A probe registered before the
library is imported runs last and prints every close. Serves invariants 3, 5 and 12.

**The exit closes only the package's own sinks** (Andrew's ruling of 2026-11-30). So a row's
``Rec`` is a ``MemorySink``, whose shipped ``close`` the child patches on ``MemorySink`` itself to
record the close and run an optional per-instance ``hook``; the class defining ``close`` is still
the package's, so the exit treats it as shipped. ``Leaves``, ``Closes``, ``DuckLeaves`` and
``DuckCloses`` are the caller's own classes, which the exit never closes.
"""

from __future__ import annotations

import json
import subprocess
import sys
import textwrap
import threading
import time
from typing import Any

import pytest

import log_foundry
from log_foundry import _lifecycle
from log_foundry.sinks.memory import MemorySink

_PRELUDE = textwrap.dedent(
    """
    import atexit, faulthandler, json, os, sys, threading, time, weakref
    faulthandler.dump_traceback_later(30, exit=True)
    PHASE = ["setup"]
    CLOSES = {}
    EXTRA = {}

    def note(name):
        CLOSES.setdefault(name, []).append(PHASE[0])

    def probe():
        sys.stdout.write(json.dumps({"closes": CLOSES, "extra": EXTRA}) + "\\n")
        sys.stdout.flush()

    atexit.register(probe)
    import log_foundry
    from log_foundry import _lifecycle
    from log_foundry.sinks.base import Sink as SinkBase
    from log_foundry.sinks.callback import CallbackSink
    from log_foundry.sinks.filtering import FilteringSink
    from log_foundry.sinks.memory import MemorySink
    from log_foundry.sinks.multi import MultiSink

    for cls in (MultiSink, FilteringSink):
        def wrapped(self, _real=cls.close):
            note(self.name)
            return _real(self)
        cls.close = wrapped

    _real_handed = _lifecycle._close_handed

    def close_handed(op):
        PHASE[0] = "exit-handed"
        return _real_handed(op)

    _lifecycle._close_handed = close_handed

    def recorded_close(self, _real=MemorySink.close):
        note(self.name)
        hook = self.__dict__.get("hook")
        if hook is not None:
            hook(self)
        return _real(self)

    MemorySink.close = recorded_close

    class Rec(MemorySink):
        def __init__(self, name, hook=None):
            super().__init__()
            self.name = name
            if hook is not None:
                self.hook = hook

    class Leaves(SinkBase):
        def __init__(self, name, inner):
            self.name, self.inner = name, inner
        def emit(self, batch):
            self.inner.emit(batch)
        def close(self):
            note(self.name)

    class Closes(Leaves):
        def close(self):
            note(self.name)
            self.inner.close()

    class DuckLeaves:
        def __init__(self, name, inner):
            self.name, self.inner = name, inner
        def emit(self, batch):
            self.inner.emit(batch)
        def close(self):
            note(self.name)

    class DuckCloses(DuckLeaves):
        def close(self):
            note(self.name)
            self.inner.close()

    class MyMulti(MultiSink):
        pass

    class Box:
        pass

    def calls(name, member, kind):
        if kind == "helper":
            box = Box()
            box.s = member
            reach = lambda: box.s.close()
        elif kind == "nested":
            box = {"a": [(member,)]}
            reach = lambda: box["a"][0][0].close()
        elif kind == "bound":
            reach = member.close
        elif kind == "proxy":
            p = weakref.proxy(member)
            reach = lambda: p.close()
        else:
            reach = (lambda m: lambda: m.close())(member)

        class Calls(SinkBase):
            def emit(self, batch):
                return None
            def close(self):
                note(name)
                reach()

        return Calls()

    def named(sink, name):
        sink.name = name
        return sink

    @log_foundry.trace
    def work():
        log_foundry.info("x")

    def swap(sink):
        PHASE[0] = "swap"
        log_foundry.configure(sink=sink)
        PHASE[0] = "setup"

    def stop():
        PHASE[0] = "shutdown"
        log_foundry.shutdown(timeout=5.0)
        PHASE[0] = "setup"

    def marker():
        PHASE[0] = "exit-take"

    log_foundry.configure(service="rows")
    """
)

_ROWS: dict[str, tuple[str, dict[str, list[str]]]] = {
    "row01": ("s = Rec('s'); swap(s); stop()", {"s": ["exit-handed"]}),
    "row02": (
        "s = Rec('s'); swap(s); log_foundry.flush(timeout=5.0); stop()",
        {"s": ["exit-handed"]},
    ),
    "row03": ("s = Rec('s'); swap(s)", {"s": ["exit-handed"]}),
    "row04": (
        "a, b = Rec('a'), Rec('b'); swap(a); swap(b); work(); stop()",
        {"a": ["exit-handed"], "b": ["shutdown"]},
    ),
    "row05": (
        "a, b = Rec('a'), Rec('b'); swap(a); work(); log_foundry.flush(timeout=5.0); swap(b); stop()",
        {"a": ["swap"], "b": ["shutdown"]},
    ),
    "row06": (
        "a, b = Rec('a'), Rec('b'); swap(a); work(); log_foundry.flush(timeout=5.0); swap(b)",
        {"a": ["swap"], "b": ["exit-take"]},
    ),
    "row07": (
        "a, b = Rec('a'), Rec('b'); swap(a); log_foundry.info('x'); swap(b); stop()",
        {"a": ["swap"], "b": ["shutdown"]},
    ),
    "row08": (
        (
            "a, b, c = Rec('a'), Rec('b'), Rec('c'); swap(a); work(); "
            "log_foundry.flush(timeout=5.0); swap(b); swap(c)"
        ),
        {"a": ["swap"], "b": ["swap"], "c": ["exit-take"]},
    ),
    "row10": (
        "a, b = Rec('a'), Rec('b'); swap(a); work(); stop(); swap(b)",
        {"a": ["shutdown"], "b": ["exit-handed"]},
    ),
    "row11": (
        "a, b, c = Rec('a'), Rec('b'), Rec('c'); swap(a); work(); stop(); swap(b); swap(c)",
        {"a": ["shutdown"], "b": ["exit-handed"], "c": ["exit-handed"]},
    ),
    "row12": (
        (
            "a, b, c = Rec('a'), Rec('b'), Rec('c'); swap(a); work(); stop(); swap(b); "
            "log_foundry.info('x'); swap(c)"
        ),
        {"a": ["shutdown"], "b": ["swap"], "c": ["exit-take"]},
    ),
    "row13": (
        (
            "a, b = Rec('a'), Rec('b'); swap(a)\n"
            "@log_foundry.trace\n"
            "def first():\n"
            "    log_foundry.info('x')\n"
            "    swap(b)\n"
            "first()"
        ),
        {"a": ["swap"], "b": ["exit-take"]},
    ),
    "row14": (
        (
            "a = Rec('a'); w = named(FilteringSink(a, predicate=lambda e: False), 'w'); swap(w); "
            "work(); stop()"
        ),
        {"w": ["shutdown"], "a": ["shutdown"]},
    ),
    "row15": (
        "x, y = Rec('x'), Rec('y'); swap(x); m = named(MultiSink(x, y), 'm'); swap(m)",
        {"m": ["exit-handed"], "x": ["exit-handed"], "y": ["exit-handed"]},
    ),
    "row16": (
        "x = Rec('x'); swap(x); swap(Leaves('w', x)); work(); stop()",
        {"w": ["shutdown"]},
    ),
    "row17": (
        "x = Rec('x'); swap(x); swap(Closes('w', x)); work(); stop()",
        {"w": ["shutdown"], "x": ["shutdown"]},
    ),
    "row18": (
        (
            "x, y = Rec('x'), Rec('y'); m = named(MultiSink(x, y), 'm'); swap(m); swap(x); work(); "
            "stop()"
        ),
        {"x": ["shutdown"], "m": ["exit-handed"], "y": ["exit-handed"]},
    ),
    "row18-subclass": (
        (
            "x, y = Rec('x'), Rec('y'); m = named(MyMulti(x, y), 'm'); swap(m); swap(x); work(); "
            "stop()"
        ),
        {"x": ["shutdown"], "m": ["exit-handed"], "y": ["exit-handed"]},
    ),
    "row19": (
        "x = Rec('x'); w = Closes('w', x); swap(w); swap(x); work(); stop()",
        {"x": ["shutdown"]},
    ),
    "row20": (
        "x = Rec('x'); swap(x); swap(DuckLeaves('w', x)); work(); stop()",
        {"w": ["shutdown"]},
    ),
    "row21": (
        "x = Rec('x'); swap(x); swap(DuckCloses('w', x)); work(); stop()",
        {"w": ["shutdown"], "x": ["shutdown"]},
    ),
    "row22": (
        "x = Rec('x'); w = DuckCloses('w', x); swap(w); swap(x); work(); stop()",
        {"x": ["shutdown"]},
    ),
    "row23": (
        (
            "x, y = Rec('x'), Rec('y'); m = named(MultiSink(x, y), 'm'); swap(m); "
            "swap(Leaves('w', x)); work(); stop()"
        ),
        {"w": ["shutdown"]},
    ),
    "row24": (
        (
            "x, y = Rec('x'), Rec('y'); m = named(MultiSink(x, y), 'm'); swap(m); "
            "swap(DuckLeaves('w', x)); work(); stop()"
        ),
        {"w": ["shutdown"]},
    ),
    "proxy-root": (
        "x = Rec('x'); p = weakref.proxy(x); swap(p); swap(x); work(); stop()",
        {"x": ["shutdown"]},
    ),
    "multi-proxy": (
        (
            "x = Rec('x'); m = named(MultiSink(weakref.proxy(x)), 'm'); swap(m); swap(x); work(); "
            "stop()"
        ),
        {"x": ["shutdown"]},
    ),
    "filtering-proxy": (
        (
            "x = Rec('x'); f = named(FilteringSink(weakref.proxy(x), predicate=lambda e: True), "
            "'f'); swap(f); swap(x); work(); stop()"
        ),
        {"x": ["shutdown"]},
    ),
    "helper": (
        (
            "class Helper:\n"
            "    pass\n"
            "class Via(SinkBase):\n"
            "    def __init__(self, name, helper):\n"
            "        self.name, self.helper = name, helper\n"
            "    def emit(self, batch):\n"
            "        return None\n"
            "    def close(self):\n"
            "        note(self.name)\n"
            "        self.helper.s.close()\n"
            "h = Helper(); x = Rec('x'); h.s = x; w = Via('w', h); swap(w); swap(x); work(); stop()"
        ),
        {"x": ["shutdown"]},
    ),
    "outside-closure": (
        (
            "class Calls:\n"
            "    def __init__(self, name, fn):\n"
            "        self.name, self.fn = name, fn\n"
            "    def emit(self, batch):\n"
            "        return None\n"
            "    def close(self):\n"
            "        note(self.name)\n"
            "        self.fn()\n"
            "x = Rec('x'); swap(x); w = Calls('w', lambda: x.close()); swap(w); work(); stop()"
        ),
        {"w": ["shutdown"], "x": ["shutdown"]},
    ),
    "outside-bound": (
        (
            "class Calls:\n"
            "    def __init__(self, name, fn):\n"
            "        self.name, self.fn = name, fn\n"
            "    def emit(self, batch):\n"
            "        return None\n"
            "    def close(self):\n"
            "        note(self.name)\n"
            "        self.fn()\n"
            "x = Rec('x'); swap(x); w = Calls('w', x.close); swap(w); work(); stop()"
        ),
        {"w": ["shutdown"], "x": ["shutdown"]},
    ),
    "collected-helper": (
        (
            "import gc\n"
            "x = Rec('x'); swap(x); w = calls('w', x, 'helper'); swap(w); work(); "
            "log_foundry.flush(timeout=5.0); z = Rec('z'); swap(z); del w; gc.collect()"
        ),
        {"w": ["swap"], "x": ["swap"], "z": ["exit-take"]},
    ),
    "collected-nested": (
        (
            "import gc\n"
            "x = Rec('x'); swap(x); w = calls('w', x, 'nested'); swap(w); work(); "
            "log_foundry.flush(timeout=5.0); z = Rec('z'); swap(z); del w; gc.collect()"
        ),
        {"w": ["swap"], "x": ["swap"], "z": ["exit-take"]},
    ),
    "collected-bound": (
        (
            "import gc\n"
            "x = Rec('x'); swap(x); w = calls('w', x, 'bound'); swap(w); work(); "
            "log_foundry.flush(timeout=5.0); z = Rec('z'); swap(z); del w; gc.collect()"
        ),
        {"w": ["swap"], "x": ["swap"], "z": ["exit-take"]},
    ),
    "collected-closure": (
        (
            "import gc\n"
            "x = Rec('x'); swap(x); w = calls('w', x, 'closure'); swap(w); work(); "
            "log_foundry.flush(timeout=5.0); z = Rec('z'); swap(z); del w; gc.collect()"
        ),
        {"w": ["swap"], "x": ["swap"], "z": ["exit-take"]},
    ),
    "collected-proxy": (
        (
            "import gc\n"
            "x = Rec('x'); swap(x); w = calls('w', x, 'proxy'); swap(w); work(); "
            "log_foundry.flush(timeout=5.0); z = Rec('z'); swap(z); del w; gc.collect()"
        ),
        {"w": ["swap"], "x": ["swap"], "z": ["exit-take"]},
    ),
    "collected-wrapper": (
        (
            "import gc\n"
            "x = Rec('x'); swap(x); w = calls('w', x, 'bound'); swap(named(MultiSink(w), 'm')); "
            "work(); log_foundry.flush(timeout=5.0); z = Rec('z'); swap(z); gc.collect()"
        ),
        {"m": ["swap"], "w": ["swap"], "x": ["swap"], "z": ["exit-take"]},
    ),
    "caller-closed-memory": ("x = Rec('x'); swap(x); x.close()", {"x": ["setup", "exit-handed"]}),
    "caller-closed-multi": (
        "a = Rec('a'); m = named(MultiSink(a), 'm'); swap(m); m.close()",
        {"m": ["setup", "exit-handed"], "a": ["setup"]},
    ),
    "injected-producer": (
        (
            "import types\n"
            "az = types.ModuleType('azure'); eh = types.ModuleType('azure.eventhub')\n"
            "class EventData:\n"
            "    def __init__(self, body=None):\n"
            "        self.body = body\n"
            "class EventHubProducerClient:\n"
            "    pass\n"
            "eh.EventData, eh.EventHubProducerClient, az.eventhub = EventData, EventHubProducerClient, eh\n"
            "sys.modules['azure'], sys.modules['azure.eventhub'] = az, eh\n"
            "from log_foundry.sinks.eventhubs import AzureEventHubsSink\n"
            "class P:\n"
            "    def __init__(self, member):\n"
            "        self.reach = member.close\n"
            "    def create_batch(self, *a, **k):\n"
            "        raise RuntimeError('no hub')\n"
            "    def send_batch(self, *a, **k):\n"
            "        raise RuntimeError('no hub')\n"
            "    def close(self):\n"
            "        note('P')\n"
            "        self.reach()\n"
            "x = Rec('x'); e = AzureEventHubsSink(producer=P(x)); swap(x); swap(e)"
        ),
        {"x": ["exit-handed"]},
    ),
    "injected-producer-written": (
        (
            "import types\n"
            "az = types.ModuleType('azure'); eh = types.ModuleType('azure.eventhub')\n"
            "class EventData:\n"
            "    def __init__(self, body=None):\n"
            "        self.body = body\n"
            "class EventHubProducerClient:\n"
            "    pass\n"
            "eh.EventData, eh.EventHubProducerClient, az.eventhub = EventData, EventHubProducerClient, eh\n"
            "sys.modules['azure'], sys.modules['azure.eventhub'] = az, eh\n"
            "from log_foundry.sinks.eventhubs import AzureEventHubsSink\n"
            "class P:\n"
            "    def __init__(self, member):\n"
            "        self.reach = member.close\n"
            "    def create_batch(self, *a, **k):\n"
            "        raise RuntimeError('no hub')\n"
            "    def send_batch(self, *a, **k):\n"
            "        raise RuntimeError('no hub')\n"
            "    def close(self):\n"
            "        note('P')\n"
            "        self.reach()\n"
            "x = Rec('x'); e = AzureEventHubsSink(producer=P(x), max_retries=0); swap(e); "
            "log_foundry.info('orphan'); stop(); swap(x)"
        ),
        {},
    ),
    "injected-producer-collected": (
        (
            "import types\n"
            "az = types.ModuleType('azure'); eh = types.ModuleType('azure.eventhub')\n"
            "class EventData:\n"
            "    def __init__(self, body=None):\n"
            "        self.body = body\n"
            "class EventHubProducerClient:\n"
            "    pass\n"
            "eh.EventData, eh.EventHubProducerClient, az.eventhub = EventData, EventHubProducerClient, eh\n"
            "sys.modules['azure'], sys.modules['azure.eventhub'] = az, eh\n"
            "from log_foundry.sinks.eventhubs import AzureEventHubsSink\n"
            "class P:\n"
            "    def __init__(self, member):\n"
            "        self.reach = member.close\n"
            "    def create_batch(self, *a, **k):\n"
            "        raise RuntimeError('no hub')\n"
            "    def send_batch(self, *a, **k):\n"
            "        raise RuntimeError('no hub')\n"
            "    def close(self):\n"
            "        note('P')\n"
            "        self.reach()\n"
            "x = Rec('x'); e = AzureEventHubsSink(producer=P(x), max_retries=0); swap(e); "
            "log_foundry.info('orphan'); stop(); swap(x); import gc; gone = weakref.ref(e); del e; "
            "gc.collect(); EXTRA['e_alive'] = gone() is not None"
        ),
        {},
    ),
    "caller-closed-syslog": (
        (
            "from log_foundry.sinks.syslog import SyslogSink\n"
            "def recorded(self, _real=SyslogSink.close):\n"
            "    note('s')\n"
            "    return _real(self)\n"
            "SyslogSink.close = recorded\n"
            "s = SyslogSink('127.0.0.1', 9); swap(s); s.close()"
        ),
        {"s": ["setup"]},
    ),
    "callers-own": ("c = DuckLeaves('c', None); swap(c)", {}),
    "callback-hook": (
        "cb = CallbackSink(lambda batch: None, on_close=lambda: note('cb')); swap(cb)",
        {},
    ),
    "swapped-holder": (
        (
            "x, z = Rec('x'), Rec('z'); swap(x); w = Closes('w', x); swap(w); work(); "
            "log_foundry.flush(timeout=5.0); swap(z)"
        ),
        {"w": ["swap"], "x": ["swap"], "z": ["exit-take"]},
    ),
    "swapped-duck": (
        (
            "x, z = Rec('x'), Rec('z'); swap(x); w = DuckCloses('w', x); swap(w); work(); "
            "log_foundry.flush(timeout=5.0); swap(z)"
        ),
        {"w": ["swap"], "x": ["swap"], "z": ["exit-take"]},
    ),
}
"""SPEC-112 FR-002's table: each row's steps, and each sink's closes by the phase that made them.

``proxy-root``, ``multi-proxy``, ``filtering-proxy`` and ``helper`` are the fourth diff review's
shapes: a handed sink that reaches ``x``, which ``shutdown()`` closed, only through a proxy or a
helper object the read cannot see into; each is not the package's own, so the exit leaves it and
``x`` is closed once, as at ``b52cd38e``. ``outside-closure`` and ``outside-bound`` turn it round:
``x`` is the handed sink never written, and the caller's sink that ``shutdown()`` closes closes it
through a closure or a bound method; since that holder is not the package's own, the exit closes
none of the handed sinks, and ``x`` is closed once. Rows 23 and 24 fail closed the same way: the
written wrapper is the caller's, so the ``MultiSink`` is left open too. ``collected-*`` (the fifth diff review's b05, over all five hidden edges) and
``collected-wrapper`` (its b09): the caller's sink whose close reached ``x`` unseen is written,
closed by a swap and collected, or kept only inside a ``MultiSink`` that is collected, before
the exit; the latch set when the library released it makes the exit close no handed sink, so
``x`` is closed once. ``caller-closed-memory`` and ``caller-closed-multi`` (its b03 and b04) are
the recorded exception: a shipped sink the caller closed itself that has no closed guard to read
is closed again at exit; the ``MultiSink``'s member, already released, is spared by the keep.
``injected-producer`` and ``injected-producer-written`` (the sixth diff review's k01 and
k02): an ``AzureEventHubsSink`` over a producer the caller injected, whose ``close`` closes ``x``,
is not the package's own; unwritten it is not closed at exit, so ``x`` is closed once there, and
written and closed by ``shutdown()`` it sets the latch, so the exit closes no handed sink and
~~``x`` is closed once, by the producer~~. **Superseded by SPEC-118 FR-001** for
``injected-producer-written`` and ``injected-producer-collected``: the sink's ``close()`` no
longer calls the injected producer's ``close``, so ``P`` is never noted and ``x`` is never
closed; the exit still classes the sink as the caller's own
(``_fork._holds_an_injected_client``) and so still closes no handed sink, which leaves ``x``
open. Both rows now expect ``{}``, and that classification is the open item ``architecture.md``
section 12 files for it. ``caller-closed-syslog``: a ``SyslogSink`` the caller
closed itself, whose closed guard sits on its socket transport, is skipped at exit.
``callers-own``: a caller's own sink class, handed and
never written, is not closed (Andrew's ruling of 2026-11-30). ``callback-hook``: a
``CallbackSink`` whose ``on_close`` is the caller's code is not either. Row 9, the descriptor row,
is its own test below. Rows 16, 20, 23 and 24 are the exception that
leaves a member unclosed (a caller's wrapper that leaves it alone). Rows 19 and 22 hand a caller's
wrapper, which the exit never closes. ``swapped-holder`` and ``swapped-duck`` (the first diff
review's rows) hold condition 5 against handed holders that are no longer configured: a caller's
wrapper that closes its member itself is swapped away, closing ``x`` once, and the exit must not
close ``x`` again, though ``x`` is now beneath no sink the library holds, only beneath a handed one.
Each wrapper a row hands over is bound to a name, so it is alive at exit, as the table's rows
assume; a dropped one is collected and not closed (AC-5).
"""


def _run(script: str) -> tuple[dict[str, Any], str]:
    """Runs a child of the prelude and ``script``, with the marker registered after the steps."""
    body = _PRELUDE + script + "\natexit.register(marker)\n"
    result = subprocess.run(  # noqa: S603
        [sys.executable, "-c", body], capture_output=True, text=True, timeout=60, check=False
    )
    lines = [line for line in result.stdout.splitlines() if line.startswith("{")]
    assert result.returncode == 0 and lines, result.stdout[-3000:] + result.stderr[-3000:]
    report: dict[str, Any] = json.loads(lines[-1])
    return report, result.stderr


@pytest.mark.parametrize("row", list(_ROWS))
def test_each_handed_sink_is_closed_once_by_its_owner(row: str) -> None:
    """AC-1, AC-6, AC-7: every handed sink alive at exit is closed once, by the owner the row names.

    Row 18 is the keep's: ``x`` is closed by ``shutdown()``, and at exit the never-armed
    ``MultiSink`` is closed and its forward spares ``x``; unseeded, the keep let it close ``x``
    again. ``row18-subclass`` holds the same for a subclass of ``MultiSink`` that inherits its
    ``close``, which ``_ships_close`` reads as shipped.
    """
    script, expected = _ROWS[row]
    report, stderr = _run(script)
    assert report["closes"] == expected, (report, stderr[-2000:])


_ROW09 = textwrap.dedent(
    """
    import tempfile
    from log_foundry.sinks.file import FileSink
    from log_foundry.sinks.sqlite import SQLiteSink

    directory = tempfile.mkdtemp()
    if sys.argv[1] == "file":
        cls = FileSink
        sink = FileSink(os.path.join(directory, "a.log"))
        def is_open():
            return not sink._stream.closed
    else:
        cls = SQLiteSink
        sink = SQLiteSink(os.path.join(directory, "a.db"))
        def is_open():
            try:
                sink._conn.execute("select 1")
                return True
            except Exception:
                return False

    def recorded(self, _real=cls.close):
        note("sink")
        return _real(self)

    cls.close = recorded

    def last():
        EXTRA["open_at_exit"] = is_open()

    atexit.register(last)
    swap(sink)
    stop()
    EXTRA["open_after_shutdown"] = is_open()
    """
)


@pytest.mark.parametrize("kind", ["file", "sqlite"])
def test_an_unused_file_sinks_descriptor_is_freed_at_exit(kind: str) -> None:
    """Row 9: built, configured, ``shutdown()``, nothing logged: open after it, closed by the exit."""
    body = _PRELUDE + _ROW09 + "\natexit.register(marker)\n"
    result = subprocess.run(  # noqa: S603
        [sys.executable, "-c", body, kind],
        capture_output=True,
        text=True,
        timeout=60,
        check=False,
    )
    lines = [line for line in result.stdout.splitlines() if line.startswith("{")]
    assert result.returncode == 0 and lines, result.stdout[-3000:] + result.stderr[-3000:]
    report = json.loads(lines[-1])
    assert report["closes"] == {"sink": ["exit-handed"]}, report
    assert report["extra"] == {"open_after_shutdown": True, "open_at_exit": False}, report


class _Rec:
    def __init__(self) -> None:
        self.closes = 0

    def emit(self, batch: list[dict[str, object]]) -> None:
        return None

    def close(self) -> None:
        self.closes += 1


@pytest.mark.parametrize("times", [1, 3], ids=["once", "thrice"])
@pytest.mark.parametrize("path", ["orphan", "worker"])
def test_an_explicit_shutdown_closes_no_handed_sink_it_never_armed(path: str, times: int) -> None:
    """AC-2: ``shutdown()``, alone or repeated, closes no handed sink the library never armed."""
    s, armed = _Rec(), _Rec()
    log_foundry.configure(service="explicit", sink=s)  # type: ignore[arg-type]
    log_foundry.configure(sink=armed)  # type: ignore[arg-type]

    @log_foundry.trace
    def work() -> None:
        log_foundry.info("x")

    if path == "worker":
        work()
    else:
        log_foundry.info("x")
    for _ in range(times):
        log_foundry.shutdown(timeout=5.0)
        assert s.closes == 0, "shutdown() closed a handed sink it never armed"
    assert armed.closes == 1


_ORDER = textwrap.dedent(
    """
    ORDER = []
    for name in ("_exit_drain", "_exit_closes"):
        def entered(_name=name, _real=getattr(_lifecycle, name)):
            ORDER.append(_name)
            return _real()
        setattr(_lifecycle, name, entered)

    def report_order():
        EXTRA["order"] = ORDER

    atexit.register(report_order)

    s, t, q, r = Rec("s"), Rec("t"), Rec("q"), Rec("r")
    swap(s)
    swap(t)

    def caller():
        ORDER.append("caller")
        log_foundry.configure(sink=r)
        log_foundry.configure(sink=q)
        log_foundry.info("q")

    atexit.register(caller)
    log_foundry.info("the first log")
    EXTRA["written_t"] = _lifecycle._state._closes.was_written(t)
    """
)


def test_the_drain_still_runs_before_a_caller_handler_registered_before_the_first_log() -> None:
    """AC-3: the drain keeps its place among the caller's ``atexit`` handlers, as at ``b52cd38e``.

    ``configure(sink=s)`` and ``configure(sink=t)`` register the close-only handler; the caller
    registers a handler; the first log, to ``t``, registers the drain. At exit the drain runs
    first and closes ``s``, handed and never written, as its added close; the caller's handler then
    hands over ``r``, never written, and ``q``, and logs to ``q``, arming it after the drain, so
    nothing closes ``q`` (#80, unchanged); the close-only handler, last, does nothing, the closes
    having run once, so ``r``, handed after them, is not closed either. The registered
    handlers' entry points are wrapped, so the order is observed rather than inferred. The drain
    calls the close-only function itself, as its fallback, after its closes have run, so
    ``_exit_closes`` is entered once inside the drain, doing nothing, and once as its own handler.
    """
    report, stderr = _run(_ORDER)
    assert report["extra"]["written_t"] is True, report
    assert report["extra"]["order"] == ["_exit_drain", "_exit_closes", "caller", "_exit_closes"], (
        report
    )
    assert report["closes"].get("s") == ["exit-handed"], (report, stderr[-2000:])
    assert report["closes"].get("t") == ["exit-take"], report
    assert "q" not in report["closes"] and "r" not in report["closes"], report


@pytest.mark.parametrize("logs", [False, True], ids=["no-log", "log"])
def test_one_library_exit_handler_without_a_log_and_closes_once_either_way(logs: bool) -> None:
    """AC-4: no log, one library handler; a log adds the drain; the closes run once either way.

    The library's registrations are counted by wrapping ``atexit.register``: ``atexit``'s own count
    also holds the one ``weakref.finalize`` registers for its class on first use, which the event
    ledger's first finalizer makes.
    """
    script = textwrap.dedent(
        f"""
        library = []
        _register = atexit.register

        def counted(fn, *args, **kwargs):
            if getattr(fn, "__module__", "").startswith("log_foundry"):
                library.append(fn.__qualname__)
            return _register(fn, *args, **kwargs)

        atexit.register = counted
        s, t = Rec("s"), Rec("t")
        swap(s)
        swap(t)
        if {logs}:
            log_foundry.info("x")
        atexit.register = _register
        EXTRA["handlers"] = library
        """
    )
    report, _stderr = _run(script)
    expected = ["_exit_closes", "_exit_drain"] if logs else ["_exit_closes"]
    assert report["extra"]["handlers"] == expected, report
    if logs:
        assert report["closes"] == {"s": ["exit-handed"], "t": ["exit-take"]}, report
    else:
        assert report["closes"] == {"s": ["exit-handed"], "t": ["exit-handed"]}, report


def test_a_collected_handed_sink_is_not_closed() -> None:
    """AC-5: a handed sink the application dropped and the collector reclaimed is not closed."""
    script = textwrap.dedent(
        """
        import gc, weakref
        s1, s2 = Rec("s1"), Rec("s2")
        swap(s1)
        swap(s2)
        gone = weakref.ref(s1)
        del s1
        gc.collect()
        EXTRA["collected"] = gone() is None
        """
    )
    report, _stderr = _run(script)
    assert report["extra"]["collected"] is True, report
    assert report["closes"] == {"s2": ["exit-handed"]}, report


def test_the_isolation_reset_clears_the_handed_record() -> None:
    """AC-8: ``conftest``'s reset leaves no handed sink to close and the exit closes' latch clear.

    The reset is called directly: the suite runs ``--dist worksteal``, so two tests cannot be put
    on one worker in order. The latch is set first, so the reset is what clears it.
    """
    import conftest

    _LEFT.append(_Rec())
    log_foundry.configure(service="left", sink=_LEFT[-1])  # type: ignore[arg-type]
    with _lifecycle._state._owned_lock:
        assert any(entry.given for entry in _lifecycle._state._owned.values())
        _lifecycle._state._handed_closes_ran = True
    conftest._reset_worker()
    with _lifecycle._state._owned_lock:
        assert not any(entry.given for entry in _lifecycle._state._owned.values())
        assert _lifecycle._state._handed_closes_ran is False


_LEFT: list[_Rec] = []
"""A module global that keeps a handed sink alive past its test, as a careless test would."""


_FORK = textwrap.dedent(
    """
    x = Rec("x")
    swap(x)
    read, write = os.pipe()
    pid = os.fork()
    if pid == 0:
        os.close(read)
        y = Rec("y")
        swap(y)
        atexit._run_exitfuncs()
        os.write(write, json.dumps(CLOSES).encode())
        os._exit(0)
    os.close(write)
    os.waitpid(pid, 0)
    EXTRA["child"] = json.loads(os.read(read, 65536).decode())
    """
)


_FORK_LATCHED = textwrap.dedent(
    """
    w = calls("w", Rec("inner"), "bound")
    swap(w)
    work()
    log_foundry.flush(timeout=5.0)
    z = Rec("z")
    swap(z)
    EXTRA["parent_latched"] = _lifecycle._state._closes.foreign
    read, write = os.pipe()
    pid = os.fork()
    if pid == 0:
        os.close(read)
        CLOSES.clear()
        log_foundry.shutdown(timeout=2.0)
        x = Rec("x")
        swap(x)
        child_latched = _lifecycle._state._closes.foreign
        atexit._run_exitfuncs()
        os.write(write, json.dumps({"closes": CLOSES, "latched": child_latched}).encode())
        os._exit(0)
    os.close(write)
    os.waitpid(pid, 0)
    EXTRA["child"] = json.loads(os.read(read, 65536).decode())
    """
)


def test_a_forked_child_of_a_latched_parent_closes_what_was_handed_to_it() -> None:
    """The latch is the parent's: a child clears it, and closes a sink handed to it once.

    The parent's swap closed a sink of the caller's own class, which sets the latch, so its own
    exit closes no handed sink; the swap also leaves the live sinks the package's own. The child
    retires its rebuilt worker first, so handing ``x`` arms nothing. The child forked after it hands ``x`` and never writes it;
    it has closed no caller's sink, so its exit closes ``x`` once. Without the clear in
    ``_clear_after_fork`` the child inherited the latch and left ``x`` open.
    """
    report, stderr = _run(_FORK_LATCHED)
    assert report["extra"]["parent_latched"] is True, report
    child = report["extra"]["child"]
    assert child["latched"] is False, child
    assert child["closes"] == {"x": ["exit-handed"]}, (child, stderr[-2000:])


_FORK_REFUSED = textwrap.dedent(
    """
    w = calls("w", Rec("inner"), "bound")
    swap(w)
    log_foundry.info("orphan")
    log_foundry.flush(timeout=5.0)
    read, write = os.pipe()
    pid = os.fork()
    if pid == 0:
        os.close(read)
        CLOSES.clear()
        owed = id(w) in _lifecycle._state._closes.owed
        log_foundry.shutdown(timeout=2.0)
        x = Rec("x")
        swap(x)
        child_latched = _lifecycle._state._closes.foreign
        atexit._run_exitfuncs()
        report = {"closes": CLOSES, "latched": child_latched, "owed": owed}
        os.write(write, json.dumps(report).encode())
        os._exit(0)
    os.close(write)
    os.waitpid(pid, 0)
    EXTRA["child"] = json.loads(os.read(read, 65536).decode())
    """
)


def test_a_forked_childs_refused_take_of_an_inherited_callers_sink_sets_no_latch() -> None:
    """The latch is set by a close this process performs, never by a take it refuses.

    The parent's ``w``, a sink of the caller's own class, is owed after an orphan log when the
    process forks. The child's ``shutdown()`` takes it and :func:`releasable` refuses the close,
    since the sink is the parent's; that must not set the child's latch, so the child's exit still
    closes the ``x`` handed to it, once (the sixth diff review's m02). Set before the refusal,
    the latch left ``x`` open.
    """
    report, stderr = _run(_FORK_REFUSED)
    child = report["extra"]["child"]
    assert child["owed"] is True, child
    assert child["latched"] is False, child
    assert child["closes"] == {"x": ["exit-handed"]}, (child, stderr[-2000:])


def test_a_forked_child_closes_only_what_was_handed_to_it() -> None:
    """AC-10: a child's exit closes the sink handed to it, never the one it inherited.

    The child runs its exit handlers with ``atexit._run_exitfuncs()`` and then ``os._exit``: a
    forked child's normal exit deadlocks under a faulthandler timeout. The parent's own exit then
    closes X once.
    """
    report, _stderr = _run(_FORK)
    child = report["extra"]["child"]
    assert "x" not in child and child.get("y") == ["exit-handed"], report
    assert report["closes"].get("x") == ["exit-handed"], report


def test_an_unarmed_factory_wrapper_is_not_closed_and_its_factory_never_called() -> None:
    """AC-11: a ``sink_factory=`` root is not counted; unarmed, it holds no product to free."""
    script = textwrap.dedent(
        """
        from log_foundry.sinks._factory import _FactorySink
        calls = []
        def wrapped_close(self, _real=_FactorySink.close):
            note("wrapper")
            return _real(self)
        _FactorySink.close = wrapped_close
        def factory():
            calls.append(1)
            return Rec("built")
        def report_calls():
            EXTRA["calls"] = len(calls)
        atexit.register(report_calls)
        log_foundry.configure(sink_factory=factory)
        """
    )
    report, _stderr = _run(script)
    assert report["extra"]["calls"] == 0, report
    assert "wrapper" not in report["closes"], report


_BOUND = textwrap.dedent(
    """
    _lifecycle.DEFAULT_CLOSER_GRACE = 0.5
    import threading

    def slow_hook(self):
        sys.stdout.write("slow-entered\\n")
        sys.stdout.flush()
        threading.Event().wait(30)
        note("slow-returned")

    def fast_hook(self):
        EXTRA["fast_thread"] = threading.current_thread().name

    slow, fast = Rec("slow", slow_hook), Rec("fast", fast_hook)
    if sys.argv[1] == "drain":
        a = Rec("a")
        swap(a)
        work()
        stop()
        swap(slow)
        swap(fast)
    else:
        swap(slow)
        swap(fast)
    EXTRA["written"] = [
        _lifecycle._state._closes.was_written(slow), _lifecycle._state._closes.was_written(fast)
    ]

    def stamp_exit():
        sys.stdout.write(f"exit-at={time.monotonic()}\\n")
        sys.stdout.flush()

    atexit.register(stamp_exit)
    """
)


@pytest.mark.parametrize("route", ["drain", "close-only"])
def test_the_exit_bounds_a_superseded_handed_close_by_one_grace(route: str) -> None:
    """AC-12: a never-armed superseded sink's stuck close costs the exit one grace, then is left.

    ``drain`` is rows 10 and 11's shape, so the drain handler exists and runs the closes; with no
    log, the close-only handler runs them. Neither sink was written, read in the child before the
    exit. The configured sink's close runs on the exiting thread; the superseded one's runs
    detached and is abandoned when the grace (0.5 s here) ends. The child reports the monotonic
    instant its first ``atexit`` handler ran, and the parent reads the clock once the process has
    ended; both are ``CLOCK_MONOTONIC`` on one host, so the difference is the exit's own time.
    """
    result = subprocess.run(  # noqa: S603
        [sys.executable, "-c", _PRELUDE + _BOUND, route],
        capture_output=True,
        text=True,
        timeout=60,
        check=False,
    )
    ended = time.monotonic()
    lines = result.stdout.splitlines()
    assert result.returncode == 0, result.stdout[-2000:] + result.stderr[-2000:]
    report = json.loads(next(line for line in reversed(lines) if line.startswith("{")))
    exit_at = float(next(line for line in lines if line.startswith("exit-at="))[len("exit-at=") :])
    assert report["extra"]["written"] == [False, False], report
    assert "slow-entered" in lines, result.stdout
    assert report["closes"].get("slow") == ["exit-handed"], report
    assert "slow-returned" not in report["closes"], report
    assert report["closes"].get("fast") == ["exit-handed"], report
    assert report["extra"]["fast_thread"] == "MainThread", report
    assert ended - exit_at < 0.5 + 2.0, ended - exit_at


_LATE = textwrap.dedent(
    """
    class Refuses(Rec):
        closed = False
        def emit(self, batch):
            if self.closed:
                note(self.name + "-refused")
                raise RuntimeError("closed")
            note(self.name + "-emit")

    def refuse_after(self):
        self.closed = True

    def late():
        PHASE[0] = "late"
        log_foundry.info("late")

    atexit.register(late)
    if sys.argv[1] == "drain":
        a = Rec("a")
        swap(a)
        work()
        stop()
    b = Refuses("b", refuse_after)
    swap(b)
    """
)


@pytest.mark.parametrize("route", ["close-only", "drain"])
def test_a_log_after_the_exit_closes_finds_a_handed_sink_closed(route: str) -> None:
    """A caller's handler that runs after the exit's closes and logs to B meets B closed.

    B was handed and never written to, so the exit closes it (``exit-handed``). A caller's
    ``atexit`` handler registered before the library's, which therefore runs after it, then logs
    to B: the log is refused, counted and announced with one loss line, and B is not closed again.
    At ``b52cd38e`` B was never closed and that log was delivered. This is #80's shape for a sink
    handed and never written (Andrew's ruling Q15): nothing is owed to a sink written after the
    library's exit handler, and a close made at exit cannot run after a handler registered before
    it. ``close-only`` has no drain handler; ``drain`` has one, from an earlier traced call.
    """
    body = _PRELUDE + _LATE + "\natexit.register(marker)\n"
    result = subprocess.run(  # noqa: S603
        [sys.executable, "-c", body, route],
        capture_output=True,
        text=True,
        timeout=60,
        check=False,
    )
    lines = [line for line in result.stdout.splitlines() if line.startswith("{")]
    assert result.returncode == 0 and lines, result.stdout[-3000:] + result.stderr[-3000:]
    closes = json.loads(lines[-1])["closes"]
    assert closes.get("b") == ["exit-handed"], closes
    assert closes.get("b-refused") == ["late"] and "b-emit" not in closes, closes
    assert "emitting an orphan log (RuntimeError); the event was lost" in result.stderr, (
        result.stderr[-2000:]
    )


# -- the selection's fixture corpus (the second diff review) ------------------------------------

_CLOSED: dict[str, list[str]] = {}
"""Each in-process corpus sink's closes, by name: the thread that made each."""


class _Named(MemorySink):
    """A package sink that holds whatever the shape gives it; the fixture records its closes."""

    def __init__(self, name: str) -> None:
        super().__init__()
        self.name = name


@pytest.fixture(autouse=True)
def _record_memory_closes(monkeypatch: pytest.MonkeyPatch) -> None:
    """Records each named ``MemorySink``'s closes, patched on the shipped class itself.

    Patching ``MemorySink.close`` leaves the class defining ``close`` the package's, so the exit
    still reads a ``_Named`` as the package's own; a subclass overriding ``close`` would not be.
    """
    real = MemorySink.close

    def close(self: MemorySink) -> None:
        name = self.__dict__.get("name")
        if name is not None:
            _CLOSED.setdefault(name, []).append(threading.current_thread().name)
        real(self)

    monkeypatch.setattr(MemorySink, "close", close)


class _Falsy(_Named):
    """A sink whose truth is false, as an empty buffer's is."""

    def __len__(self) -> int:
        return 0


class _RaisingBool(_Named):
    """A sink whose ``__bool__`` raises, so a truth test of it raises."""

    def __bool__(self) -> bool:
        raise RuntimeError("no truth")


def _hand(*sinks: object) -> None:
    for sink in sinks:
        log_foundry.configure(sink=sink)  # type: ignore[arg-type]


def _exit_closes_now() -> None:
    """Runs the exit's added closes in-process, as the close-only handler does, and waits."""
    op = _lifecycle._Operation(_lifecycle._Op.STOP, 5.0)
    assert _lifecycle._close_handed(op), "the premise: the latch was clear"
    _lifecycle._state._closes.wait_graced(op, None)


def _shape_falsy() -> list[object]:
    x = _Falsy("x")
    _hand(x)
    return [x]


def _shape_raising_bool() -> list[object]:
    a, odd, c = _Named("a"), _RaisingBool("odd"), _Named("c")
    _hand(a, odd, c)
    return [a, odd, c]


def _shape_dead_proxy() -> list[object]:
    import gc
    import weakref

    a, c = _Named("a"), _Named("c")
    _hand(a)
    tmp = _Named("tmp")
    _hand(weakref.proxy(tmp))
    del tmp
    gc.collect()
    _hand(c)
    return [a, c]


def _shape_mutual_pair() -> list[object]:
    p, f = _Named("p"), _Named("f")
    p.other = f  # type: ignore[attr-defined]
    f.other = p  # type: ignore[attr-defined]
    _hand(p, f)
    return [p, f]


def _shape_three_cycle() -> list[object]:
    a, b, c = _Named("a"), _Named("b"), _Named("c")
    a.next = b  # type: ignore[attr-defined]
    b.next = c  # type: ignore[attr-defined]
    c.next = a  # type: ignore[attr-defined]
    _hand(a, b, c)
    return [a, b, c]


def _shape_cycle_with_an_outside_holder() -> list[object]:
    a, b, outer = _Named("a"), _Named("b"), _Named("outer")
    a.other = b  # type: ignore[attr-defined]
    b.other = a  # type: ignore[attr-defined]
    outer.held = a  # type: ignore[attr-defined]
    _hand(a, b, outer)
    log_foundry.info("arms outer, which then holds the cycle as a sink the library wrote to")
    return [a, b, outer]


def _shape_chain() -> list[object]:
    a, b, c = _Named("a"), _Named("b"), _Named("c")
    a.next = b  # type: ignore[attr-defined]
    b.next = c  # type: ignore[attr-defined]
    _hand(c, b, a)
    return [a, b, c]


def _shape_diamond() -> list[object]:
    a, b, c, d = _Named("a"), _Named("b"), _Named("c"), _Named("d")
    a.left, a.right = b, c  # type: ignore[attr-defined]
    b.down = d  # type: ignore[attr-defined]
    c.down = d  # type: ignore[attr-defined]
    _hand(d, c, b, a)
    return [a, b, c, d]


def _shape_shipped_diamond() -> list[object]:
    from log_foundry.sinks.filtering import FilteringSink
    from log_foundry.sinks.multi import MultiSink

    d = _Named("d")
    b = FilteringSink(d, predicate=lambda event: True)
    c = FilteringSink(d, predicate=lambda event: True)
    a = MultiSink(b, c)
    a.name = "a"  # type: ignore[attr-defined]
    _hand(a)
    return [a, b, c, d]


def _shape_callers_own_beside_a_package_sink() -> list[object]:
    class Mine:
        def __init__(self, name: str) -> None:
            self.name = name

        def emit(self, batch: list[dict[str, object]]) -> None:
            return None

        def close(self) -> None:
            _CLOSED.setdefault(self.name, []).append(threading.current_thread().name)

    mine, a = Mine("mine"), _Named("a")
    _hand(mine, a)
    return [mine, a]


_SHAPES: dict[str, tuple[Any, dict[str, int]]] = {
    "falsy-sink": (_shape_falsy, {"x": 1}),
    "raising-bool-beside-ordinary-sinks": (_shape_raising_bool, {"a": 1, "odd": 1, "c": 1}),
    "dead-proxy-beside-ordinary-sinks": (_shape_dead_proxy, {"a": 1, "c": 1}),
    "mutual-pair": (_shape_mutual_pair, {"p": 1, "f": 1}),
    "three-cycle": (_shape_three_cycle, {"a": 1, "b": 1, "c": 1}),
    "cycle-with-an-outside-holder": (_shape_cycle_with_an_outside_holder, {}),
    "chain": (_shape_chain, {"a": 1, "b": 1, "c": 1}),
    "diamond": (_shape_diamond, {"a": 1, "b": 1, "c": 1, "d": 1}),
    "shipped-diamond": (_shape_shipped_diamond, {"d": 1}),
    "callers-own-beside-a-package-sink": (_shape_callers_own_beside_a_package_sink, {"a": 1}),
}
"""In-process selection shapes, and how many closes the exit's added closes make of each sink.

A sink not named is closed by nothing. Every ``_Named`` is a ``MemorySink``, the package's own,
whose shipped ``close`` forwards to nothing, so a ``_Named`` that holds another in an attribute
closes only itself. ``mutual-pair``, ``three-cycle``, ``chain`` and ``diamond``: every candidate is
closed once, by its own take. ``shipped-diamond``: the ``MultiSink`` and the two
``FilteringSink`` wrappers are not named (their shipped ``close`` is not recorded); ``d``, which
both arms forward to, is closed once, by whichever forward claims it first.
``cycle-with-an-outside-holder``: the cycle lies beneath a handed sink the library wrote to, which
is its holder's to close, so the exit closes none of it. ``callers-own-beside-a-package-sink``: a
caller's own class is never closed at exit (Andrew's ruling of 2026-11-30), and the package sink
beside it still is. The frame-1 rows ``swapped-holder`` and ``swapped-duck`` above are the holder
swapped away.
"""


@pytest.mark.parametrize("shape", list(_SHAPES))
def test_the_exit_selection_closes_each_shape_once_by_its_owner(shape: str) -> None:
    """Condition 5 on its corpus: per sink, how many closes the exit made.

    No sink's dunder runs in the selection, so a falsy sink, one whose ``__bool__`` raises and a
    dead ``weakref.proxy`` are judged like any other, and the others beside them are still closed.
    Package sinks that hold each other are each closed once; a caller's own class is not closed.
    """
    build, expected = _SHAPES[shape]
    _CLOSED.clear()
    keep = build()
    _exit_closes_now()
    assert {name: len(closes) for name, closes in _CLOSED.items()} == expected, _CLOSED
    del keep


def test_a_holder_outside_the_candidates_excuses_one_that_holds_it_back() -> None:
    """An outside holder excuses a candidate even where the candidate holds it back.

    That is what tells an outside holder from a candidate in a cycle: two candidates that hold
    each other share one graph, but a shipped wrapper handed and never written that holds,
    and is held by, a handed sink the library wrote to is that sink's to close. Its entry stays
    unclosed, and the written sink, owed, is closed by nothing here.
    """
    from log_foundry.sinks.multi import MultiSink

    outer = _Named("outer")
    held = MultiSink(outer)  # type: ignore[arg-type]
    outer.held = held  # type: ignore[attr-defined]
    _hand(held, outer)
    log_foundry.info("arms outer")
    _CLOSED.clear()
    _exit_closes_now()
    with _lifecycle._state._owned_lock:
        entry = _lifecycle._entry_for(held)
        assert entry is not None and not entry.closed, "the exit closed the held wrapper"
    assert _CLOSED == {}, _CLOSED


def test_a_fault_reading_one_sink_costs_that_sink_only(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    """A read that raises for one candidate leaves it unclosed, closes the rest, and says so."""
    a, bad, c = _Named("a"), _Named("bad"), _Named("c")
    _hand(a, bad, c)
    real = _lifecycle._walk_beneath

    def walk(roots: list[object], **kwargs: Any) -> Any:
        if roots and roots[0] is bad:
            raise RuntimeError("cannot read this one")
        return real(roots, **kwargs)

    monkeypatch.setattr(_lifecycle, "_walk_beneath", walk)
    _CLOSED.clear()
    capsys.readouterr()
    _exit_closes_now()
    assert {name: len(closes) for name, closes in _CLOSED.items()} == {"a": 1, "c": 1}, _CLOSED
    assert "reading what that sink holds failed" in capsys.readouterr().err


def test_past_the_budget_the_exit_closes_none_and_says_so(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    """The reads share one budget; past it the exit fails closed and writes one line."""
    sinks = [_Named(f"s{i}") for i in range(4)]
    _hand(*sinks)
    monkeypatch.setattr(_lifecycle, "_MARKING_CEILING", 2)
    _CLOSED.clear()
    capsys.readouterr()
    _exit_closes_now()
    assert _CLOSED == {}, _CLOSED
    err = capsys.readouterr().err
    assert err.count("passed its bound or failed, so none of them is closed") == 1, err


_EXPIRED = textwrap.dedent(
    """
    INSIDE = threading.Event()

    class Wedge(Rec):
        def emit(self, batch):
            if threading.current_thread().name.startswith("log-foundry-"):
                INSIDE.set()
                time.sleep(8)

    x = Wedge("x")
    if sys.argv[1] == "caller":
        w = DuckCloses("w", x)
    else:
        w = named(MultiSink(x, Rec("y")), "w")
    swap(w)
    swap(x)
    work()
    INSIDE.wait(5)
    log_foundry.shutdown(timeout=0.5)
    """
)


@pytest.mark.parametrize("wrapper", ["caller", "shipped"])
def test_a_wrapper_over_a_sink_an_expired_drain_left_open(wrapper: str) -> None:
    """A handed wrapper over a sink an expired drain is still inside (invariant 5's SPEC-027 case).

    ``caller``: a caller's wrapper whose ``close()`` closes its member is not closed at exit, since
    its graph reaches an owed sink and its own ``close()`` would close it under the drain thread.
    ``shipped``: a ``MultiSink`` is closed, and its forward spares the owed sink, so only the other
    member is closed with it. Either way the owed sink is closed by nothing.
    """
    body = _PRELUDE + _EXPIRED + "\natexit.register(marker)\n"
    result = subprocess.run(  # noqa: S603
        [sys.executable, "-c", body, wrapper],
        capture_output=True,
        text=True,
        timeout=60,
        check=False,
    )
    lines = [line for line in result.stdout.splitlines() if line.startswith("{")]
    assert result.returncode == 0 and lines, result.stdout[-3000:] + result.stderr[-3000:]
    closes = json.loads(lines[-1])["closes"]
    if wrapper == "caller":
        assert closes == {}, closes
    else:
        assert closes == {"w": ["exit-handed"], "y": ["exit-handed"]}, closes


_SELF_STOP = textwrap.dedent(
    """
    def stop_inside(self):
        started = time.monotonic()
        log_foundry.shutdown(timeout=10)
        EXTRA[self.name] = round(time.monotonic() - started, 2)

    x = Rec("x", stop_inside)
    swap(x)
    if sys.argv[1] == "superseded":
        swap(Rec("y"))
    """
)


@pytest.mark.parametrize("shape", ["configured", "superseded"])
def test_a_shutdown_from_a_handed_sinks_close_on_the_close_only_path_returns_at_once(
    shape: str,
) -> None:
    """The close-only handler's stop is published as running, so a nested ``shutdown()`` merges.

    A handed sink's ``close()`` that calls ``shutdown()``, inline on the exiting thread
    (``configured``) or on a closer thread (``superseded``), used to wait out a whole closer grace,
    2 s, on the close it was inside, where the drain handler's path returned at once. It now
    returns at once on both: well under the grace.
    """
    body = _PRELUDE + _SELF_STOP + "\natexit.register(marker)\n"
    result = subprocess.run(  # noqa: S603
        [sys.executable, "-c", body, shape],
        capture_output=True,
        text=True,
        timeout=60,
        check=False,
    )
    lines = [line for line in result.stdout.splitlines() if line.startswith("{")]
    assert result.returncode == 0 and lines, result.stdout[-3000:] + result.stderr[-3000:]
    report = json.loads(lines[-1])
    assert report["closes"].get("x") == ["exit-handed"], report
    assert report["extra"]["x"] < 1.0, report


_IN_FLIGHT = textwrap.dedent(
    """
    ENTERED = threading.Event()

    def slow(self):
        ENTERED.set()
        time.sleep(1.0)

    q = Rec("q", slow)
    d = named(MultiSink(q), "d")
    mine = named(MultiSink(q), "mine")
    swap(d)

    def start_close():
        threading.Thread(target=mine.close, daemon=True).start()
        ENTERED.wait(5)
        EXTRA["q_in_flight"] = id(q) in _lifecycle._state._closes.in_flight_ids()
        with _lifecycle._state._owned_lock:
            EXTRA["q_entry"] = _lifecycle._entry_for(q) is not None

    atexit.register(start_close)
    """
)


def test_a_handed_wrapper_over_a_member_whose_close_is_in_flight_spares_it() -> None:
    """Condition 5's U: a handed wrapper over a member being closed elsewhere spares that member.

    ``d``, a ``MultiSink`` over ``q``, is handed and never written, so it is a candidate. The
    caller's own ``MultiSink`` over ``q``, never handed, is being closed on a thread of the
    caller's when the exit runs, so ``q``'s close is in flight, and the record, which holds ``q``
    as a member of ``d``, marks it closing. ``d`` is closed and its forward spares ``q``, which
    the keep holds as claimed; unseeded, the forward closed ``q`` a second time, under the close
    still running (the third diff review's q5, made with a shipped wrapper since the fourth).
    """
    report, stderr = _run(_IN_FLIGHT)
    assert report["extra"] == {"q_in_flight": True, "q_entry": True}, report
    closes = report["closes"]
    assert closes == {"mine": ["exit-take"], "q": ["exit-take"], "d": ["exit-handed"]}, (
        report,
        stderr,
    )


_OUTSIDE_FAULT = textwrap.dedent(
    """
    INSIDE = threading.Event()

    class Wedge(Rec):
        def emit(self, batch):
            if threading.current_thread().name.startswith("log-foundry-"):
                INSIDE.set()
                time.sleep(4)

    x = Wedge("x")
    swap(x)
    c = named(MultiSink(x), "C")
    swap(c)
    work()
    EXTRA["inside"] = INSIDE.wait(5)
    PHASE[0] = "shutdown"
    log_foundry.shutdown(timeout=0.5)
    PHASE[0] = "setup"
    if sys.argv[1] == "fault":
        real_beneath = _lifecycle._beneath

        def beneath(holder, found):
            if holder is c and PHASE[0] == "exit-handed":
                raise RuntimeError("dictionary changed size during iteration")
            return real_beneath(holder, found)

        _lifecycle._beneath = beneath
    """
)


@pytest.mark.parametrize("read", ["clean", "fault"])
def test_a_fault_reading_a_holder_outside_the_candidates_closes_none(read: str) -> None:
    """A raise reading a non-candidate holder's graph fails closed, as a trip does.

    ``x`` is handed and never written, so it is a candidate, but it lies beneath ``C``, the
    configured ``MultiSink`` the library wrote to, whose drain expired with its thread inside
    ``x.emit``. ``C``'s graph is what puts ``x`` in U. When reading it raises, U is unknown, so the
    exit closes no handed sink and says so; reading it as empty closed ``x`` under the drain
    thread still inside it (the third diff review's q6). ``clean`` is the twin with no fault.
    """
    result = subprocess.run(  # noqa: S603
        [sys.executable, "-c", _PRELUDE + _OUTSIDE_FAULT, read],
        capture_output=True,
        text=True,
        timeout=60,
        check=False,
    )
    lines = [line for line in result.stdout.splitlines() if line.startswith("{")]
    assert result.returncode == 0 and lines, result.stdout[-3000:] + result.stderr[-3000:]
    report = json.loads(lines[-1])
    assert report["extra"] == {"inside": True}, report
    assert "x" not in report["closes"], (report, result.stderr[-2000:])
    short = "reading what they hold passed its bound or failed, so none of them is closed"
    assert (short in result.stderr) is (read == "fault"), result.stderr[-2000:]


_INLINE_FIRST = textwrap.dedent(
    """
    ORDER = []
    EXTRA["order"] = ORDER

    def logs(self):
        ORDER.append("y-close")
        log_foundry.info("from y.close")

    class Slow(Rec):
        def emit(self, batch):
            ORDER.append("x-emit")
            time.sleep(0.5)

    y = Rec("y", logs)
    x = Slow("x", lambda self: ORDER.append("x-close"))
    swap(y)
    swap(x)
    """
)


def test_the_configured_candidate_is_closed_before_the_detached_closes_start() -> None:
    """The configured sink is closed inline first, so a log a detached close makes meets it closed.

    ``y`` is superseded and ``x`` configured, both handed and never written. ``y``'s close logs, an
    orphan log into ``x``. Closing ``x`` on the exiting thread before ``y``'s detached close starts
    means that log reaches ``x`` only after ``x``'s close has returned, as a log after the exit's
    closes does (a sink that refuses it is announced: the late-log test above); started the other
    way round, ``x`` was closed while the log was inside its ``emit`` (the third diff review's q3).
    """
    report, stderr = _run(_INLINE_FIRST)
    order = report["extra"]["order"]
    assert order == ["x-close", "y-close", "x-emit"], (report, stderr[-2000:])
    assert report["closes"] == {"x": ["exit-handed"], "y": ["exit-handed"]}, report


_GUARDED = textwrap.dedent(
    """
    import tempfile
    from log_foundry.sinks.file import FileSink
    from log_foundry.sinks.stdout import StdoutSink

    def recorded(self, _real=FileSink.close):
        note("f")
        return _real(self)

    FileSink.close = recorded
    directory = tempfile.mkdtemp()
    if sys.argv[1] == "file":
        f = FileSink(os.path.join(directory, "a.log"))
        swap(f)
        f.close()
    else:
        fh = open(os.path.join(directory, "o.jsonl"), "w")
        s = StdoutSink(stream=fh)
        swap(s)
        fh.close()
    """
)


@pytest.mark.parametrize("kind", ["file", "stdout"])
def test_a_shipped_sink_the_caller_closed_is_skipped_where_its_guard_says_so(kind: str) -> None:
    """A handed, never-written shipped sink the caller closed itself: skipped when a guard reads so.

    ``file`` (the fifth diff review's b12): a ``FileSink``'s closed guard reads ``CLOSED`` after the
    caller's own close, so the exit skips it and it is closed once. ``stdout`` (its b11): a
    ``StdoutSink`` over a stream the caller closed has no guard to read, so the exit closes it
    again, and its flush of the closed stream is absorbed with one line: the recorded exception.
    """
    result = subprocess.run(  # noqa: S603
        [sys.executable, "-c", _PRELUDE + _GUARDED, kind],
        capture_output=True,
        text=True,
        timeout=60,
        check=False,
    )
    lines = [line for line in result.stdout.splitlines() if line.startswith("{")]
    assert result.returncode == 0 and lines, result.stdout[-3000:] + result.stderr[-3000:]
    closes = json.loads(lines[-1])["closes"]
    absorbed = "while closing a sink configure() was given and nothing wrote to, at exit"
    if kind == "file":
        assert closes == {"f": ["setup"]}, closes
        assert absorbed not in result.stderr, result.stderr[-2000:]
    else:
        assert closes == {}, closes
        assert absorbed in result.stderr, result.stderr[-2000:]


_IN_FLIGHT_FACTORY = textwrap.dedent(
    """
    _lifecycle.DEFAULT_CLOSER_GRACE = 0.3

    def linger():
        time.sleep(1.5)

    atexit.register(linger)

    def slow_hook(self):
        time.sleep(1.0)

    x = Rec("x")
    swap(x)
    slow = Rec("slow", slow_hook)
    log_foundry.configure(sink_factory=lambda: named(MultiSink(slow, x), "m"))
    work()
    log_foundry.flush(timeout=5.0)
    y = Rec("y")
    started = threading.Event()

    def swapper():
        started.set()
        log_foundry.configure(sink=y)

    threading.Thread(target=swapper, daemon=True).start()
    started.wait()
    time.sleep(0.2)
    """
)


def test_a_handed_sink_beneath_a_holder_whose_close_is_in_flight_is_left_to_it() -> None:
    """The in-flight half of U (the fifth diff review's g02).

    ``x`` is handed and never written, and is also the second member of a factory-built
    ``MultiSink`` that a swap is closing on a closer thread when the exit runs, its first member's
    close still sleeping. The ``MultiSink`` is in flight and held by the record, so its graph is
    in U and the exit leaves ``x`` to its forward, which closes it once, during the exit. Without
    the in-flight holders' graphs in U, the exit closed ``x`` and the forward closed it again. The
    closer grace is cut to 0.3 s so the drain stops waiting for that close before the first
    member's 1 s close returns; with the default grace the drain outwaited it, the release marked
    ``x`` closed first, and the record alone kept ``x`` out, which tested nothing of this half.
    """
    report, stderr = _run(_IN_FLIGHT_FACTORY)
    assert len(report["closes"].get("x", [])) == 1, (report, stderr[-2000:])
