"""SPEC-121 FR-001: the sweep that shows no live site still calls a moved section 12 row open.

Run from the repository root: ``python docs/spec-delivery/SPEC-121-sweep.py``, or with ``-v`` to
print every hit and every pointer with its verdict. It needs ``git`` and the triage commit
``dfda73c4`` in the history, whose ``### Open`` gives each row its number (the n-th unstruck bullet
is #n) and its lead, so the same leads are swept at any commit.

**First pass, the fragments.** Each tracked text file is read with each line's leading ``>``,
``#`` or ``//`` markers stripped, backticks and asterisks removed, whitespace collapsed and case
folded, so a phrase wrapped across a line, a blockquote or a comment is still found. Each row's
full lead and *Appendix A*'s fragments are searched, and each hit is classed: ``history`` (the
history tiers, and §12 *Resolved* text other than a moved row's own entry), ``own`` (the row's
struck line under ``### Open`` or its entry under ``### Resolved``), ``destination`` (§13 or the
file that records the row), or a keep (:data:`KEEPS`), which names its row, its file, the exact
number of lines it keeps there and why. Any other hit is a site still to re-point, and fails the
run; so does a keep whose count differs from the lines it met, so a new hit in a kept file is
never absorbed silently. A fragment that matches nothing anywhere is reported, not failed.

**Second pass, the pointers.** Every ``§12`` or ``§ 12`` line in the live tier was read by hand.
Outside ``docs/architecture.md`` each file's verdict is a reason in :data:`POINTER_KEEPS`, or
:data:`DECISION_POINTERS` for a decision; in ``docs/architecture.md``, a line outside §12 takes
its region's verdict from :data:`ARCH_POINTERS`, before §12 or inside §13, and a line past
``## 14.`` has none. A line with no verdict fails the run.
"""

from __future__ import annotations

import bisect
import re
import subprocess
import sys
from pathlib import Path

TRIAGE = "dfda73c4"
ARCH = "docs/architecture.md"
S13 = "§13"
HISTORY = ("docs/spec-delivery/", "docs/specs/", "docs/audits/", "docs/release-notes/")
LIVE_SPEC = "docs/specs/ARCS.md"
INDEX = "docs/decisions/index.yaml"
DECISIONS = "docs/decisions/"
SELF = "docs/spec-delivery/SPEC-121-sweep.py"

FRAGMENTS: dict[int, tuple[str, ...]] = {
    3: ("predicate roster still earns its weight",),
    4: ("are unsplit and unscheduled", "the split was considered"),
    5: ("natssink refuses rather than reconnects",),
    6: ("sqlitesink refuses rather than reopens",),
    7: ("reader that dies while the status stays connected", "status stays connected"),
    8: ("spent its reconnect budget",),
    10: ("rotation keeps failing", "retries it once per event"),
    11: ("bounds pymongo's socket wait",),
    12: ("blocked-connection wait", "records it as such"),
    13: ("send_receive_timeout rather than overriding",),
    18: ("event ledger's registration lock",),
    24: ("raised while a span closes",),
    26: ("sizes a batch from a rate it measured earlier",),
    32: ("a reinstall's clear",),
    33: ("inside a sink's first setter", "inside a first setter at the fork"),
    35: ("two comprehensions in _swap_sink",),
    36: ("command path's deletion half",),
    40: ("claim read inside yielding()", "the one residual (spec-097's report)"),
    41: ("consolewriter._lock stays a plain lock",),
    42: ("inside an event's own lock", "the window that remains is in spec-097's report"),
    43: ("took of a displaced sink",),
    44: ("release config._sink_lock or clear _sink_holder",),
    45: ("skip a with statement's __exit__",),
    47: ("deferred to a blocked first taker",),
    48: ("forked while a sink change is in flight", "fork-mid-swap"),
    49: ("fork from inside a sink's close()", "_shutdown_running at " + chr(0x2212) + "1"),
    50: ("writing to sys.stderr hangs",),
    51: ("an event a send may have landed", "reply-counted-lost"),
    54: ("one generative test cannot find",),
    62: ("_written and _after hold a sink strongly",),
    63: ("keyboardinterrupt in release()'s preamble", "contains no call"),
    66: ("two timing tests fail", "loaded 4-cpu runner"),
    67: ("reads any run of 8 to 40 hex digits",),
    68: ("seventeen tests assert a falsy flush()",),
    69: ("ties a filed_nights value",),
    71: ("night its job timeout kills",),
    74: ("probes rabbitmq with a bare tcp connect", "answers a connect honestly enough"),
    79: ("test_the_finite_path_is_not_measurably_more_expensive",),
    80: ("atexit handler that runs after the library's exit drain",),
    82: ("source line number in its parametrised test ids",),
}
"""SPEC-121 *Appendix A*: each moved row's fragments; its full lead is swept as well."""


def decision(area: str, start: str) -> str:
    """Returns the one decision file in ``area`` whose name starts with ``start``."""
    found = sorted(Path(DECISIONS, area).glob(start + "*.md"))
    if len(found) != 1:
        msg = f"{len(found)} decisions in {area} start {start!r}"
        raise SystemExit(msg)
    return found[0].as_posix()


_GUARD = decision("pipeline", "a-worker-guard-asks-one-of-three-questions")
_SPLIT = decision("pipeline", "worker-py-and-lifecycle-py-stay-unsplit")
_ROT = decision("sink-delivery", "a-failing-rotation-is-retried-once-per-event")
_RESEND = decision("sink-delivery", "a-resend-after-a-send-that-may-have-landed")
_IDEMPOTENT = decision("sink-delivery", "no-shipped-sink-declares-itself-idempotent")
_BOUND = decision("sink-lifecycle", "a-driver-wait-with-no-bound-gets-a-library-default")
_KEEP = decision("sink-lifecycle", "the-swaps-two-keep-comprehensions")
_CMD = decision("sink-lifecycle", "the-command-paths-deletion-half")
_LIVENESS = decision("sink-lifecycle", "a-drivers-liveness-flag-is-not-evidence")
_SETTER = decision("sink-lifecycle", "a-child-forked-inside-a-stop-signal-setter")
_STOP = decision("sink-lifecycle", "a-stop-never-takes-while-the-current-signal")
_MODEL = decision("working-rules", "the-model-gates-its-close-count")
_PIN = decision("working-rules", "a-red-adversarial-cell-is-pinned")
_HEX = decision("working-rules", "the-soaks-ceiling-check-reads-any-hex-run")
_FLAKE = decision("working-rules", "a-test-failure-seen-only-locally-or-only-when-forced")
_FILED = decision("working-rules", "a-filed-night-is-history")
_NIGHT = decision("working-rules", "what-github-reports-for-a-night")
_IDS = decision("working-rules", "a-roster-tests-id-may-carry-a-source-line-number")
_TRAP = "docs/process/operational-traps.md"

DESTINATIONS: dict[int, tuple[str, ...]] = {
    **dict.fromkeys((5, 6, 7, 8, 18, 24, 26, 32, 33, 40, 41, 42, 43, 44, 45, 47), (S13,)),
    **dict.fromkeys((48, 49, 50, 62, 63, 66, 80), (S13,)),
    3: (_GUARD, INDEX),
    4: (_SPLIT, INDEX),
    10: (_ROT, INDEX),
    11: (_BOUND, INDEX),
    12: (_BOUND, INDEX),
    13: (_BOUND, INDEX),
    35: (_KEEP, INDEX),
    36: (_CMD, INDEX),
    51: (_RESEND, INDEX),
    54: (_MODEL, INDEX),
    67: (_HEX, INDEX),
    68: (_FLAKE, INDEX),
    69: (_FILED, INDEX),
    71: (_NIGHT, INDEX),
    74: (_TRAP,),
    79: (_FLAKE, INDEX),
    82: (_IDS, INDEX),
}
"""Where each row went: §13 of ``docs/architecture.md``, or the file that records it.

A decision's fence is copied into the generated ``docs/decisions/index.yaml``, so that file is a
decision row's destination too.
"""

_INVARIANT = "the invariants page's recorded exception for the row's §13 entry, naming it by lead"
_MECHANISM = "the mechanism's own words, with no claim that a §12 item is open"
_DEPARTURE = "the departure's name in the model register, which holds the cell at its verdict"
_CONF = "the departure's name in the conformance register, which holds its rows at their verdict"

KEEPS: dict[tuple[int, str], tuple[int, str]] = {
    (7, "src/log_foundry/sinks/nats.py"): (2, _MECHANISM + ": why the probe never cancels a wait"),
    (7, _LIVENESS): (
        1,
        "the decision names the dead-reader shape it cannot see, and points at §13",
    ),
    (12, "tests/test_sinks_rabbitmq.py"): (1, _MECHANISM + ": the heading of SPEC-049's bound"),
    (24, "docs/invariants.md"): (1, _INVARIANT),
    (33, _SETTER): (2, "the setter decision names the case it does not cover as a §13 limit"),
    (33, "src/log_foundry/_lifecycle.py"): (
        1,
        (
            "the fork seed's docstring on SPEC-083's own case, the forking thread inside a first "
            "setter, which is not the other thread #33 records"
        ),
    ),
    (36, _STOP): (1, "names the deletion-half decision by its title, which carries the fragment"),
    (36, "src/log_foundry/_lifecycle.py"): (
        1,
        "`_take_declines`' docstring names the deletion-half decision by its title",
    ),
    (40, "tests/test_lock_oracle.py"): (
        1,
        "the lock oracle's reason for `_build_lock`, naming SPEC-097's report and §13's case 2",
    ),
    (42, "docs/invariants.md"): (1, _INVARIANT),
    (42, "tests/test_lock_oracle.py"): (
        1,
        "the lock oracle's `EVENT_REASON`, naming SPEC-097's report and §13's case 4",
    ),
    (43, "docs/invariants.md"): (1, _INVARIANT),
    (48, _PIN): (1, "the pin decision's History names the departure `fork-mid-swap`"),
    (48, "docs/invariants.md"): (1, "invariant 12's carve-out names the departure and its record"),
    (48, "tests/model_pins.py"): (2, _DEPARTURE),
    (48, "tests/test_model_oracles.py"): (2, "the register's counts test names the live departure"),
    (49, "docs/invariants.md"): (2, _INVARIANT),
    (50, "docs/invariants.md"): (2, _INVARIANT),
    (51, _IDEMPOTENT): (1, _MECHANISM),
    (51, "docs/invariants.md"): (1, _MECHANISM + ": invariant 2's guard on the resend count"),
    (51, "src/log_foundry/sinks/_engine.py"): (2, _MECHANISM),
    (51, "tests/test_resend_count.py"): (1, _MECHANISM),
    (51, "tests/conformance_pins.py"): (4, _CONF),
    (51, "tests/test_conformance_gate.py"): (1, _CONF),
    (63, "docs/invariants.md"): (1, _INVARIANT),
    (66, "tests/soak_known.py"): (
        1,
        "`FILED_NIGHTS` keeps `45975518690-1` filed against the timing item's lead, as history",
    ),
    (79, "tests/test_sanitize.py"): (1, "the test's own name"),
    (80, "docs/invariants.md"): (1, _INVARIANT),
}
"""Each hit outside a row's own text and its destination: the lines it keeps, and why.

The count is exact: a kept file that gains or loses a line for its row fails the run, so a new
hit there is read rather than absorbed.
"""

_GENERIC = "names §12 as the register of open items, or a pin's or row's mechanism"
_SETTLED = "names an item settled or closed by an earlier spec, none of the forty moved rows"
_STILL_OPEN = "names an item still open in §12, none of the forty moved rows"

POINTER_KEEPS: dict[str, str] = {
    ".github/workflows/model-soak.yml": _GENERIC,
    "CLAUDE.md": _GENERIC,
    "docs/best-practices/python/python.md": "the rulebook's own §12, Truthiness",
    "docs/implementation-guide.md": _SETTLED,
    "docs/invariants.md": (
        "the page's rule that open defects live in §12, struck pointers to closed items, the model "
        "and conformance carve-outs (which name departures), the soak's known rows, and items "
        "still open: the exit item beside #26, the `MultiSink` parity gap and released sinks"
    ),
    "docs/process/completion-ritual.md": "history of the dated-measurement rule (`dcb07c3`)",
    "scripts/docs-lint.sh": "history of the dated-measurement rule (`dcb07c3`)",
    "docs/process/several-agents.md": _GENERIC,
    "docs/templates/multi-agent-briefing.md": _GENERIC,
    LIVE_SPEC: "the arc record's history of §12, which names no moved row as open",
    "scripts/model-soak-report.py": _GENERIC,
    "scripts/pr-queue/PROTOCOL.md": _GENERIC,
    "src/log_foundry/_lifecycle.py": (
        "SPEC-054's config authority, SPEC-117's factory clear, the open item on a change "
        "published with no frame, and closed items #38, #61 and the orphan late write"
    ),
    "src/log_foundry/api.py": _SETTLED,
    "src/log_foundry/decorator.py": _SETTLED,
    "src/log_foundry/ids.py": _SETTLED,
    "src/log_foundry/sinks/_driver_error.py": _SETTLED,
    "src/log_foundry/sinks/base.py": _SETTLED,
    "src/log_foundry/sinks/elasticsearch.py": _STILL_OPEN + ": the short-array exposure",
    "src/log_foundry/sinks/nats.py": _SETTLED,
    "src/log_foundry/worker.py": _SETTLED + ", or SPEC-117's residual on late submissions",
    "tests/conformance_pins.py": _GENERIC,
    "tests/model_oracles.py": _SETTLED,
    "tests/model_pins.py": _GENERIC,
    "tests/soak_known.py": _GENERIC,
    "tests/soak_verdict.py": _GENERIC,
    "tests/test_conformance.py": _GENERIC,
    "tests/test_conformance_gate.py": _GENERIC + ": the register gate's fixture lines",
    "tests/test_driver_error_corpus.py": _SETTLED,
    "tests/test_exit_drain_batches.py": _SETTLED + ": SPEC-103's dead sink at a zero target",
    "tests/test_handed_sink_exit_close.py": _SETTLED,
    "tests/test_invariants_model.py": _GENERIC,
    "tests/test_model_cells.py": _SETTLED,
    "tests/test_model_oracles.py": _GENERIC + ": the register gate and its fixture lines",
    "tests/test_model_soak_workflow.py": _GENERIC,
    "tests/test_orphan_mark.py": _SETTLED,
    "tests/test_otel_mapping.py": _SETTLED,
    "tests/test_owed_closes.py": _SETTLED,
    "tests/test_released_sink_refused.py": _SETTLED,
    "tests/test_reply_names_no_event.py": _STILL_OPEN + ": the short-array item",
    "tests/test_shutdown_mid_swap.py": _SETTLED,
    "tests/test_sink_losses.py": _SETTLED,
    "tests/test_sink_ownership.py": _SETTLED,
    "tests/test_sinks_elasticsearch.py": _STILL_OPEN + ": the `_bulk` exposure",
    "tests/test_sinks_honeycomb.py": _SETTLED,
    "tests/test_soak_known.py": _GENERIC,
    "tests/test_swap_residual.py": _SETTLED,
    "tests/test_worker_predicate_roster.py": _SETTLED,
}
"""The second pass's verdict for each file outside ``docs/decisions/`` holding a ``§12`` line."""

DECISION_POINTERS = (
    "a decision names §12 as the register, an item an earlier spec closed, an item still open, "
    "or, for SPEC-121's records, the row it came from; none names a moved row as open, which the "
    "first pass would also see by its lead or fragments"
)
"""The verdict for every ``§12`` line under ``docs/decisions/``, read by hand at SPEC-121's head."""

ARCH_POINTERS = {
    "before": "the design sections name settled or still-open items, none of the forty moved rows",
    "s13": "a §13 entry naming its measurements under §12 *Resolved*, or an item still open",
}
"""The verdict for ``docs/architecture.md``'s ``§12`` lines outside §12, by region."""

_MARKER = re.compile(r"^[ \t]*(?:(?:>[ \t]?)+|#+(?![0-9a-zA-Z_])[ \t]?|//[ \t]?)", re.MULTILINE)
_POINTER = re.compile(r"§ ?12")


def _git(*args: str) -> str:
    """Runs git and returns its output, or raises on a failure."""
    return subprocess.run(  # noqa: S603
        ["git", *args],  # noqa: S607
        capture_output=True,
        text=True,
        check=True,
    ).stdout


def norm(text: str) -> tuple[str, list[int]]:
    """Returns the swept form of ``text`` and, per character of it, its source offset."""
    skip: set[int] = set()
    for match in _MARKER.finditer(text):
        skip.update(range(match.start(), match.end()))
    out: list[str] = []
    where: list[int] = []
    space = False
    for i, ch in enumerate(text):
        if ch in "`*" or i in skip:
            continue
        if ch.isspace():
            if not space and out:
                out.append(" ")
                where.append(i)
            space = True
            continue
        space = False
        out.append(ch.lower())
        where.append(i)
    return "".join(out), where


def triage_leads() -> dict[int, str]:
    """Returns each moved row's bold lead, by the triage's number."""
    text = _git("show", f"{TRIAGE}:{ARCH}")
    section = text.split("\n### Open\n", 1)[1].split("\n### Resolved\n", 1)[0]
    unstruck = [b for b in re.split(r"\n(?=- )", "\n" + section) if b.startswith("- **")]
    return {n: " ".join(unstruck[n - 1][4:].split("**", 1)[0].split()) for n in FRAGMENTS}


def _regions(lines: list[str]) -> dict[str, int]:
    """Returns the line numbers of §12, its two headings, §13 and §14."""

    def at(prefix: str) -> int:
        return next(i + 1 for i, line in enumerate(lines) if line.startswith(prefix))

    return {
        "s12": at("## 12."),
        "open": at("### Open"),
        "resolved": at("### Resolved"),
        "s13": at("## 13."),
        "s14": at("## 14."),
    }


def own_ranges(lines: list[str], leads: dict[int, str]) -> dict[int, list[tuple[int, int]]]:
    """Returns, per row, the line spans of its struck bullets under Open and Resolved."""
    reg = _regions(lines)
    heads = [i + 1 for i, line in enumerate(lines) if line.startswith("- ")]
    heads.append(len(lines) + 1)
    found: dict[int, list[tuple[int, int]]] = {n: [] for n in leads}
    by_lead = {lead: n for n, lead in leads.items()}
    for k, start in enumerate(heads[:-1]):
        if not reg["open"] < start < reg["s13"]:
            continue
        end = min(heads[k + 1], reg["s13"]) - 1
        bullet = " ".join(" ".join(lines[start - 1 : end]).split())
        match = re.match(r"- ~~\*\*(.+?)\*\*", bullet)
        if match and " ".join(match.group(1).split()) in by_lead:
            found[by_lead[" ".join(match.group(1).split())]].append((start, end))
    return found


def first_pass(
    leads: dict[int, str], verbose: list[str]
) -> tuple[list[str], list[str], dict[tuple[int, str], set[int]]]:
    """Returns the unexplained hits, the fragments that matched nothing, and the kept lines."""
    arch_lines = Path(ARCH).read_text(encoding="utf-8").split("\n")
    reg = _regions(arch_lines)
    own = own_ranges(arch_lines, leads)
    bad: list[str] = []
    kept: dict[tuple[int, str], set[int]] = {}
    matched: set[tuple[int, str]] = set()
    for path in filter(None, _git("ls-files", "-z").split("\0")):
        if path == SELF:
            continue
        try:
            text = Path(path).read_text(encoding="utf-8")
        except (UnicodeDecodeError, IsADirectoryError, FileNotFoundError):
            continue
        swept, where = norm(text)
        newlines = [i for i, ch in enumerate(text) if ch == "\n"]
        for n in sorted(FRAGMENTS):
            for needle in (norm(leads[n])[0], *FRAGMENTS[n]):
                for hit in re.finditer(re.escape(needle), swept):
                    matched.add((n, needle))
                    line = bisect.bisect_left(newlines, where[hit.start()]) + 1
                    kind = _classify(n, path, line, reg, own)
                    verbose.append(f"#{n}\t{kind}\t{path}:{line}\t{needle}")
                    if kind == "keep":
                        kept.setdefault((n, path), set()).add(line)
                    elif kind == "site":
                        bad.append(f"#{n} {path}:{line} ({needle})")
    missing = [
        f"#{n} {needle}"
        for n in sorted(FRAGMENTS)
        for needle in (norm(leads[n])[0], *FRAGMENTS[n])
        if (n, needle) not in matched
    ]
    return bad, missing, kept


def _classify(
    n: int, path: str, line: int, reg: dict[str, int], own: dict[int, list[tuple[int, int]]]
) -> str:
    """Returns ``history``, ``own``, ``destination``, ``keep`` or ``site`` for one hit."""
    if path.startswith(HISTORY) and path != LIVE_SPEC:
        return "history"
    if path == ARCH:
        if any(s <= line <= e for s, e in own[n]):
            return "own"
        if reg["resolved"] < line < reg["s13"]:
            return "history"
        if reg["s13"] < line < reg["s14"] and S13 in DESTINATIONS[n]:
            return "destination"
    elif path in DESTINATIONS[n]:
        return "destination"
    return "keep" if (n, path) in KEEPS else "site"


def _verdict(path: str) -> str | None:
    """Returns the second pass's verdict for a ``§12`` line outside ``docs/architecture.md``."""
    if path.startswith(DECISIONS):
        return DECISION_POINTERS
    return POINTER_KEEPS.get(path)


def second_pass(verbose: list[str]) -> list[str]:
    """Returns every ``§12`` line in the live tier with no verdict."""
    listed = _git(
        "grep",
        "-n",
        "-E",
        "§ ?12",
        "--",
        ".",
        ":!docs/spec-delivery",
        ":!docs/specs",
        ":!docs/audits",
        ":!docs/release-notes",
        ":!" + ARCH,
    )
    listed += _git("grep", "-n", "-E", "§ ?12", "--", LIVE_SPEC)
    bad = []
    for row in filter(None, listed.split("\n")):
        verdict = _verdict(row.split(":", 1)[0])
        verbose.append(f"{row[:100]}\t=> {verdict}")
        if verdict is None:
            bad.append(row[:160])
    lines = Path(ARCH).read_text(encoding="utf-8").split("\n")
    reg = _regions(lines)
    for i, line in enumerate(lines, 1):
        if not _POINTER.search(line) or reg["s12"] <= i < reg["s13"]:
            continue
        region = "before" if i < reg["s12"] else "s13" if i < reg["s14"] else None
        verdict = ARCH_POINTERS.get(region) if region else None
        verbose.append(f"{ARCH}:{i}: {line.strip()[:80]}\t=> {verdict}")
        if verdict is None:
            bad.append(f"{ARCH}:{i}: {line[:120]}")
    return bad


def main() -> int:
    """Runs both passes and prints what fails; returns the exit status."""
    verbose: list[str] = []
    leads = triage_leads()
    bad, missing, kept = first_pass(leads, verbose)
    counts = [
        f"#{n} {path}: keeps {want} line(s), met {len(kept.get((n, path), ()))}"
        f" {sorted(kept.get((n, path), ()))}"
        for (n, path), (want, _reason) in KEEPS.items()
        if len(kept.get((n, path), ())) != want
    ]
    pointers = second_pass(verbose)
    if "-v" in sys.argv:
        print("\n".join(verbose))
    for title, rows in (
        ("hits outside a row's own text, its destination and the keeps", bad),
        ("keeps whose line count differs from what they met", counts),
        ("§12 lines with no verdict", pointers),
        ("fragments that matched nothing (reported, not failed)", missing),
    ):
        print(f"{title}: {len(rows)}")
        for row in rows:
            print(f"  {row}")
    print(f"kept lines: {sum(len(v) for v in kept.values())} in {len(kept)} of {len(KEEPS)} keeps")
    return 1 if bad or counts or pointers else 0


if __name__ == "__main__":
    sys.exit(main())
