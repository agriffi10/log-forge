"""SPEC-121 FR-001: the sweep that shows no live site still calls a moved section 12 row open.

Run from the repository root: ``python docs/spec-delivery/SPEC-121-sweep.py``. It needs ``git``,
and the triage commit ``dfda73c4`` in the history, whose ``### Open`` gives each row its number
(the n-th unstruck bullet is #n) and its lead, so the same leads are swept at any commit.

**First pass, the fragments.** Each tracked text file is read with each line's leading ``>``,
``#`` or ``//`` markers stripped, backticks and asterisks removed, whitespace collapsed and case
folded, so a phrase wrapped across a line, a blockquote or a comment is still found. Each row's
full lead and *Appendix A*'s fragments are searched, and each hit is classed: ``history`` (the
history tiers, and §12 *Resolved* text other than a moved row's own entry), ``own`` (the row's
struck line under ``### Open`` or its entry under ``### Resolved``), ``destination`` (§13 or the
file that records the row), or a keep with its reason (:data:`KEEPS`). Any other hit is a site
still to re-point, and fails the run. A keep that matches no hit fails it too, so the list stays
true; a fragment that matches nothing anywhere is reported, not failed.

**Second pass, the pointers.** Every ``§12`` or ``§ 12`` line in the live tier outside
``docs/architecture.md`` was read by hand, and each file's verdict is a reason in
:data:`POINTER_KEEPS`; a file with such a line and no verdict fails the run. In
``docs/architecture.md``, the lines outside §12 are read by region (:data:`ARCH_POINTERS`).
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

_D = "docs/decisions/"
_GUARD = (
    _D
    + "pipeline/a-worker-guard-asks-one-of-three-questions-and-the-set-is-enforced-rather-than-remembered.md"
)
_SPLIT = _D + "pipeline/worker-py-and-lifecycle-py-stay-unsplit-until-a-spec-needs-the-split.md"
_ROT = (
    _D
    + "sink-delivery/a-failing-rotation-is-retried-once-per-event-trading-io-for-the-rotation-the-caller-asked-for.md"
)
_BOUND = (
    _D
    + "sink-lifecycle/a-driver-wait-with-no-bound-gets-a-library-default-and-a-finite-driver-default-is-exposed-not-overridden.md"
)
_KEEP = (
    _D
    + "sink-lifecycle/the-swaps-two-keep-comprehensions-read-the-live-owed-record-until-a-call-enters-them.md"
)
_CMD = _D + "sink-lifecycle/the-command-paths-deletion-half-waits-for-a-spec-that-needs-it.md"
_RESEND = (
    _D
    + "sink-delivery/a-resend-after-a-send-that-may-have-landed-is-counted-and-its-key-is-the-events-log-id.md"
)
_MODEL = (
    _D
    + "working-rules/the-model-gates-its-close-count-only-where-one-caller-makes-it-exact-and-soaks-it-under-concurrency-on-request.md"
)
_HEX = (
    _D
    + "working-rules/the-soaks-ceiling-check-reads-any-hex-run-as-a-commit-and-its-reviewer-checks-that-it-is-one.md"
)
_FLAKE = (
    _D
    + "working-rules/a-test-failure-seen-only-locally-or-only-when-forced-is-recorded-and-one-seen-on-ci-stays-open-until-fixed.md"
)
_FILED = (
    _D + "working-rules/a-filed-night-is-history-and-no-test-ties-its-value-to-a-section-12-lead.md"
)
_NIGHT = (
    _D
    + "working-rules/what-github-reports-for-a-night-its-job-timeout-kills-stays-unmeasured-until-a-night-ends-that-way.md"
)
_IDS = (
    _D
    + "working-rules/a-roster-tests-id-may-carry-a-source-line-number-and-a-name-diff-reads-its-renames-by-hand.md"
)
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
_DEPARTURE = "the departure's name in the model register, which keeps the cell held at its verdict"
_CONF = (
    "the departure's name in the conformance register, which holds the two rows at their verdict"
)

KEEPS: dict[tuple[int, str], str] = {
    (7, "src/log_foundry/sinks/nats.py"): _MECHANISM + ": why the probe never cancels a PONG wait",
    (
        7,
        _D
        + "sink-lifecycle/a-drivers-liveness-flag-is-not-evidence-a-sink-that-cannot-see-the-wire-asks-the-server-and-never-cancels-a-wait-the-server-may-still-answer.md",
    ): ("the liveness decision names the dead-reader shape it cannot see, and points at §13"),
    (12, "tests/test_sinks_rabbitmq.py"): _MECHANISM + ": the section heading of SPEC-049's bound",
    (24, "docs/invariants.md"): _INVARIANT,
    (
        33,
        _D
        + "sink-lifecycle/a-child-forked-inside-a-stop-signal-setter-keeps-its-mark-and-the-event-it-was-offered-and-its-shutdown-sets-that-event.md",
    ): ("the setter decision names the case it does not cover as a recorded limit in §13"),
    (33, "src/log_foundry/_lifecycle.py"): (
        "the fork seed's docstring on SPEC-083's own case, the forking thread inside a first "
        "setter, which is not the other thread #33 records"
    ),
    (
        36,
        _D
        + "sink-lifecycle/a-stop-never-takes-while-the-current-signal-is-the-unset-event-of-a-worker-built-since-its-entry.md",
    ): ("names the deletion-half decision by its title, which carries the fragment"),
    (36, "src/log_foundry/_lifecycle.py"): (
        "`_take_declines`' docstring names the deletion-half decision by its title"
    ),
    (40, "tests/test_lock_oracle.py"): (
        "the lock oracle's reason for `_build_lock`, naming SPEC-097's report and §13's case 2"
    ),
    (42, "docs/invariants.md"): _INVARIANT,
    (42, "tests/test_lock_oracle.py"): (
        "the lock oracle's `EVENT_REASON`, naming SPEC-097's report and §13's case 4"
    ),
    (43, "docs/invariants.md"): _INVARIANT,
    (
        48,
        _D
        + "working-rules/a-red-adversarial-cell-is-pinned-to-its-open-item-at-its-exact-verdict-and-a-pin-moves-only-after-the-owner-hears-why.md",
    ): ("the pin decision's History names the departure `fork-mid-swap`"),
    (48, "docs/invariants.md"): "invariant 12's carve-out names the departure and its §13 record",
    (48, "tests/model_pins.py"): _DEPARTURE,
    (48, "tests/test_model_oracles.py"): "the register's counts test names the live departure",
    (49, "docs/invariants.md"): _INVARIANT,
    (50, "docs/invariants.md"): _INVARIANT,
    (51, _D + "sink-delivery/no-shipped-sink-declares-itself-idempotent.md"): _MECHANISM,
    (51, "docs/invariants.md"): _MECHANISM
    + ": invariant 2's guard on `tests/test_resend_count.py`",
    (51, "src/log_foundry/sinks/_engine.py"): _MECHANISM,
    (51, "tests/test_resend_count.py"): _MECHANISM,
    (51, "tests/conformance_pins.py"): _CONF,
    (51, "tests/test_conformance_gate.py"): _CONF,
    (63, "docs/invariants.md"): _INVARIANT,
    (66, "tests/soak_known.py"): (
        "`FILED_NIGHTS` keeps `45975518690-1` filed against the timing item's lead, as history"
    ),
    (79, "tests/test_sanitize.py"): "the test's own name",
    (80, "docs/invariants.md"): _INVARIANT,
}
"""Each hit that stays outside a row's own text and its destination, with why (SPEC-121)."""

_GENERIC = "names §12 as the register of open items, or a pin's or row's mechanism, not a moved row"
_SETTLED = "names an item settled or closed by an earlier spec, none of the forty moved rows"
_STILL_OPEN = "names an item still open in §12, none of the forty moved rows"
_RECORD = "a SPEC-121 record naming where its row came from"

POINTER_KEEPS: dict[str, str] = {
    ".github/workflows/model-soak.yml": _GENERIC,
    "CLAUDE.md": _GENERIC,
    "docs/best-practices/python/python.md": "the rulebook's own §12, Truthiness, not architecture.md's",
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
    "docs/specs/ARCS.md": "the arc record's history of §12, which names no moved row as open",
    "scripts/model-soak-report.py": _GENERIC,
    "scripts/pr-queue/PROTOCOL.md": _GENERIC,
    INDEX: (
        "fences naming §12 as the register, SPEC-054's settled authority, and SPEC-121's own "
        "decisions saying where their rows came from"
    ),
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
"""The second pass's verdict for each file holding a ``§12`` line, read by hand (SPEC-121).

Every decision under ``docs/decisions/`` is read the same way and needs no row of its own: each
names §12 as the register, an item an earlier spec closed, an item still open, or, for SPEC-121's
records, the row it came from. They were read at the build head and none names a moved row as
open; a decision added later that names a moved row by its lead or fragments fails the first pass.
"""

DECISION_POINTERS = _SETTLED + ", " + _STILL_OPEN + ", " + _GENERIC + ", or " + _RECORD

ARCH_POINTERS = {
    "before": "the design sections' pointers name settled or still-open items, none moved",
    "s13": "a §13 entry naming its measurements under §12 *Resolved*, or an item still open",
}
"""The verdict for ``docs/architecture.md``'s ``§12`` lines outside §12, by region."""

_MARKER = re.compile(r"^[ \t]*(?:(?:>[ \t]?)+|#+(?![0-9a-zA-Z_])[ \t]?|//[ \t]?)", re.MULTILINE)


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


def first_pass(leads: dict[int, str]) -> tuple[list[str], list[str], set[tuple[int, str]]]:
    """Returns the unexplained hits, the fragments that matched nothing, and the keeps used."""
    arch_lines = Path(ARCH).read_text(encoding="utf-8").split("\n")
    reg = _regions(arch_lines)
    own = own_ranges(arch_lines, leads)
    bad: list[str] = []
    used: set[tuple[int, str]] = set()
    matched: set[tuple[int, str]] = set()
    for path in filter(None, _git("ls-files", "-z").split("\0")):
        if path == "docs/spec-delivery/SPEC-121-sweep.py":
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
                    if kind == "keep":
                        used.add((n, path))
                    elif kind == "site":
                        bad.append(f"#{n} {path}:{line} ({needle})")
    missing = [
        f"#{n} {needle}"
        for n in sorted(FRAGMENTS)
        for needle in (norm(leads[n])[0], *FRAGMENTS[n])
        if (n, needle) not in matched
    ]
    return bad, missing, used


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


def second_pass() -> list[str]:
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
        path = row.split(":", 1)[0]
        if path not in POINTER_KEEPS and not path.startswith(_D):
            bad.append(row[:160])
    lines = Path(ARCH).read_text(encoding="utf-8").split("\n")
    reg = _regions(lines)
    bad += [
        f"{ARCH}:{i + 1}: {line[:120]}"
        for i, line in enumerate(lines)
        if re.search(r"§ ?12", line) and reg["s14"] <= i + 1
    ]
    return bad


def main() -> int:
    """Runs both passes and prints what fails; returns the exit status."""
    leads = triage_leads()
    bad, missing, used = first_pass(leads)
    stale = [f"#{n} {path}" for (n, path) in KEEPS if (n, path) not in used]
    pointers = second_pass()
    for title, rows in (
        ("hits outside a row's own text, its destination and the keeps", bad),
        ("keeps that matched nothing", stale),
        ("§12 lines with no verdict", pointers),
        ("fragments that matched nothing (reported, not failed)", missing),
    ):
        print(f"{title}: {len(rows)}")
        for row in rows:
            print(f"  {row}")
    print(f"keeps used: {len(used)} of {len(KEEPS)}")
    return 1 if bad or stale or pointers else 0


if __name__ == "__main__":
    sys.exit(main())
