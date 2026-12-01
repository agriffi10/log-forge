"""SPEC-115 FR-002, FR-003: every workflow job is bounded, and no `uses:` is workspace-relative.

The workflows are read as text, as ``tests/test_model_soak_workflow.py`` and
``tests/test_python_version_roster.py`` read them, because no YAML parser is a dependency. The
reader understands the one layout every workflow here uses: ``jobs:`` at column 0, each job key at
two spaces, each job's own keys at four. Anything inside ``jobs:`` at a job key's indent that it
cannot read is a finding rather than a skipped line, so a layout it does not understand fails
instead of thinning the population it checks. It reads block-style YAML in the spellings above
only, so a ``uses:`` written another way is not read; examples are a flow-style ``uses:``
(``- {uses: ./x}`` or ``[{uses: ./x}]``), a quoted ``"uses":`` key, a space before the colon
(``- uses : ./x``) and a block-scalar value. This gate does not see them, and zizmor in code scanning still reports a
workspace-relative reference written any of those ways.

Each check is a function from a file's name and text to findings, and this is a gate, so each has
corpus rows asserting its exact findings, including rows that must stay silent. SPEC-115's
delivery records the mutants that turned each row red.
"""

from __future__ import annotations

import dataclasses
import pathlib
import re

import pytest

ROOT = pathlib.Path(__file__).resolve().parent.parent
WORKFLOWS = sorted((ROOT / ".github" / "workflows").glob("*.yml")) + sorted(
    (ROOT / ".github" / "workflows").glob("*.yaml")
)
ACTIONS = sorted((ROOT / ".github" / "actions").glob("**/action.yml")) + sorted(
    (ROOT / ".github" / "actions").glob("**/action.yaml")
)

_JOB_KEY = re.compile(r"""^  (?:"([^"]+)"|'([^']+)'|([A-Za-z0-9_-]+)):[ \t]*(?:#.*)?$""")
"""A job key at two spaces: bare, or quoted either way, with nothing after it but a comment."""

_WORKSPACE_RELATIVE = re.compile(r"""^\s*(?:-\s+)?uses:\s*(["']?)(\./[^"'\s]*)\1""")
"""A ``uses:`` key at any indent whose value, quoted or not, starts with ``./``."""


@dataclasses.dataclass
class Jobs:
    """The jobs one workflow declares, as this reader sees them.

    Attributes:
      found: Whether the file has a ``jobs:`` line at column 0.
      jobs: Each job's id, in source order, mapped to its job-level lines, stripped.
      unreadable: The line numbers inside ``jobs:`` at a job key's indent that this reader cannot
        parse.
      misindented: Each job whose first body line is deeper than four spaces, mapped to that
        line's number and indent; this reader reads none of such a job's keys. A line at one or
        three spaces is in ``unreadable`` instead.
    """

    found: bool = False
    jobs: dict[str, list[str]] = dataclasses.field(default_factory=dict)
    unreadable: list[int] = dataclasses.field(default_factory=list)
    misindented: dict[str, tuple[int, int]] = dataclasses.field(default_factory=dict)


def _code_lines(text: str) -> list[tuple[int, str]]:
    """Returns the lines that are read, with their 1-based numbers.

    **This is the comment skip.** A line whose first non-blank character is ``#`` is not read, and
    neither is a blank line. It is observable because a job ends at the first read line indented
    less than four spaces: without the skip, a comment at column 0 or at two spaces inside a job
    would end it, and the job's own keys after the comment would go unread.

    Args:
      text: A workflow's or action's text.

    Returns:
      ``(line number, line)`` for every line that is neither blank nor a comment.

    Raises:
      None.
    """
    return [
        (number, line)
        for number, line in enumerate(text.splitlines(), start=1)
        if line.strip() and not line.lstrip().startswith("#")
    ]


def parse_jobs(text: str) -> Jobs:
    """Reads a workflow's jobs, each with its job-level lines.

    A job ends at the first read line indented less than four spaces. **Only a line at exactly
    four spaces is the job's own**, which is the step-indent exclusion: a ``timeout-minutes`` or a
    ``uses:`` deeper than that belongs to a step or a nested mapping, never to the job.

    A job whose first body line is deeper than four spaces is recorded as misindented rather
    than read as having no keys, so its finding says why it was not read instead of claiming it
    has no ``timeout-minutes`` (``keys-at-six-spaces``, ``caller-at-six-spaces``).

    A ``jobs:`` line holding a value needs no check of its own: a flow value carries every job on
    that line, so none is parsed and rule 3 fires (``flow-valued-jobs-line``), and an anchor or a
    tag before a block body leaves the body read like any other.

    Args:
      text: A workflow's text.

    Returns:
      The jobs found, and any line at a job key's indent that could not be read.

    Raises:
      None.
    """
    parsed = Jobs()
    in_jobs = False
    current: str | None = None
    first_body = False
    for number, line in _code_lines(text):
        indent = len(line) - len(line.lstrip(" "))
        if indent == 0:
            current = None
            in_jobs = line.startswith("jobs:")
            if in_jobs:
                parsed.found = True
            continue
        if not in_jobs:
            continue
        if indent < 4:
            key = _JOB_KEY.match(line) if indent == 2 else None
            if key is None:
                parsed.unreadable.append(number)
                current = None
                continue
            current = next(group for group in key.groups() if group is not None)
            parsed.jobs[current] = []
            first_body = True
            continue
        if current is not None and first_body:
            first_body = False
            if indent != 4:
                parsed.misindented[current] = (number, indent)
        if current is not None and indent == 4:
            parsed.jobs[current].append(line.strip())
    return parsed


def job_findings(name: str, text: str) -> list[str]:
    """Rules 1-3: a job with no timeout, a caller with one, and a ``jobs:`` block not read whole.

    1. A job with no job-level ``timeout-minutes`` is a finding, unless it has a job-level
       ``uses:``, which makes it a call to a reusable workflow.
    2. A caller with a ``timeout-minutes`` is a finding, because GitHub refuses the key there.
    3. A file with no ``jobs:`` block, a ``jobs:`` block from which no job is parsed, and every line
       at a job key's indent that is not a parseable job key are findings, so an unreadable layout
       fails instead of passing as an empty or thinned population.

    Args:
      name: The file's name, for the findings.
      text: The workflow's text.

    Returns:
      One line per finding: rule 3's first, then each job's in source order.

    Raises:
      None.
    """
    parsed = parse_jobs(text)
    findings: list[str] = []
    if not parsed.found:
        findings.append(f"{name}: has no `jobs:` block")
    elif not parsed.jobs:
        findings.append(f"{name}: no job was parsed from its `jobs:` block")
    findings += [
        f"{name}:{number}: a line inside `jobs:` that is not a job key this reader can parse"
        for number in parsed.unreadable
    ]
    for job, lines in parsed.jobs.items():
        if job in parsed.misindented:
            number, indent = parsed.misindented[job]
            findings.append(
                f"{name}:{number}: job `{job}`'s keys are at {indent} spaces, "
                "not the four this reader reads"
            )
            continue
        calls = any(line.startswith("uses:") for line in lines)
        bounded = any(line.startswith("timeout-minutes:") for line in lines)
        if not bounded and not calls:
            findings.append(f"{name}: job `{job}` has no job-level `timeout-minutes`")
        if bounded and calls:
            findings.append(
                f"{name}: job `{job}` calls a reusable workflow and carries `timeout-minutes`, "
                "which GitHub refuses on a caller"
            )
    return findings


def reference_findings(name: str, text: str) -> list[str]:
    """Rule 4: a ``uses:`` that starts with ``./``, by file and line, naming the ``$/`` form.

    zizmor's ``self-repository`` audit flags the workspace-relative form, which loads whatever sits
    at that path in the runner's workspace; ``$/`` reads the repository at the running commit. A
    value in double or single quotes is the same reference, since YAML reads ``"./x"`` as ``./x``.
    Comment lines are not read, so a comment may quote the old form.

    Args:
      name: The file's name, for the findings.
      text: A workflow's or composite action's text.

    Returns:
      One line per workspace-relative reference.

    Raises:
      None.
    """
    findings: list[str] = []
    for number, line in _code_lines(text):
        found = _WORKSPACE_RELATIVE.match(line)
        if found:
            ref = found.group(2)
            findings.append(
                f"{name}:{number}: `uses: {ref}` is workspace-relative; write `uses: $/{ref[2:]}`"
            )
    return findings


def test_the_populations_are_not_empty() -> None:
    """The globs found the workflows and the one composite action, so no check runs over nothing."""
    assert WORKFLOWS
    assert ACTIONS


@pytest.mark.parametrize("path", WORKFLOWS, ids=[path.name for path in WORKFLOWS])
def test_a_job_is_parsed_from_every_workflow(path: pathlib.Path) -> None:
    """FR-002: at least one job is read from each workflow, so its findings cover something."""
    assert parse_jobs(path.read_text(encoding="utf-8")).jobs


def test_every_workflow_job_carries_a_timeout_or_calls_a_workflow() -> None:
    """FR-002: no job can hold a runner for GitHub's six-hour default."""
    assert [
        finding
        for path in WORKFLOWS
        for finding in job_findings(path.name, path.read_text(encoding="utf-8"))
    ] == []


def test_no_uses_is_workspace_relative() -> None:
    """FR-003: zizmor's ``self-repository`` finding cannot regrow in a workflow or an action."""
    assert [
        finding
        for path in WORKFLOWS + ACTIONS
        for finding in reference_findings(
            str(path.relative_to(ROOT / ".github")), path.read_text(encoding="utf-8")
        )
    ] == []


_CHECKOUT = "      - uses: actions/checkout@3d3c42e5aac5ba805825da76410c181273ba90b1 # v7.0.1\n"


@pytest.mark.parametrize(
    ("text", "expected"),
    [
        (
            "on: push\njobs:\n  build:\n    runs-on: x\n    steps:\n" + _CHECKOUT,
            ["t.yml: job `build` has no job-level `timeout-minutes`"],
        ),
        ("on: push\njobs:\n  test:\n    uses: $/.github/workflows/ci.yml\n", []),
        (
            (
                "on: push\njobs:\n  test:\n    uses: $/.github/workflows/ci.yml\n"
                "    timeout-minutes: 10\n"
            ),
            [
                (
                    "t.yml: job `test` calls a reusable workflow and carries `timeout-minutes`, "
                    "which GitHub refuses on a caller"
                )
            ],
        ),
        (
            (
                "on: push\njobs:\n  build:\n    runs-on: x\n    steps:\n      - run: true\n"
                "        timeout-minutes: 10\n"
            ),
            ["t.yml: job `build` has no job-level `timeout-minutes`"],
        ),
        (
            (
                "on: push\njobs:\n  build:\n    runs-on: x\n    # timeout-minutes: 10\n"
                "    steps:\n" + _CHECKOUT
            ),
            ["t.yml: job `build` has no job-level `timeout-minutes`"],
        ),
        (
            (
                "on: push\njobs:\n  build:\n# why this job exists, at column 0\n"
                "  # and a second note at a job key's indent\n    runs-on: x\n"
                "    timeout-minutes: 10\n    steps:\n" + _CHECKOUT
            ),
            [],
        ),
        (
            "on: push\njobs:\n    build:\n        runs-on: x\n",
            ["t.yml: no job was parsed from its `jobs:` block"],
        ),
        (
            (
                "on: push\njobs:\n  first:\n    runs-on: x\n  second:\n    runs-on: x\n"
                "    timeout-minutes: 10\n  third:\n    runs-on: x\n"
            ),
            [
                "t.yml: job `first` has no job-level `timeout-minutes`",
                "t.yml: job `third` has no job-level `timeout-minutes`",
            ],
        ),
        (
            (
                "jobs:\n  a:\n    runs-on: x\n    timeout-minutes: 10\n"
                "  build:   # builds the wheel\n    runs-on: x\n"
                '  "quoted":\n    runs-on: x\n'
            ),
            [
                "t.yml: job `build` has no job-level `timeout-minutes`",
                "t.yml: job `quoted` has no job-level `timeout-minutes`",
            ],
        ),
        (
            (
                "on: push\njobs:\n  build:\n    runs-on: x\n    timeout-minutes: 10\n"
                "  lint: {runs-on: x}\n"
            ),
            ["t.yml:6: a line inside `jobs:` that is not a job key this reader can parse"],
        ),
        ("on: push\n", ["t.yml: has no `jobs:` block"]),
        ("jobs:\n  'q':\n    runs-on: x\n", ["t.yml: job `q` has no job-level `timeout-minutes`"]),
        (
            "on: push\njobs: {b: {runs-on: x, timeout-minutes: 10}}\n",
            ["t.yml: no job was parsed from its `jobs:` block"],
        ),
        (
            "on: push\njobs:\n  b:\n      runs-on: x\n      timeout-minutes: 5\n",
            ["t.yml:4: job `b`'s keys are at 6 spaces, not the four this reader reads"],
        ),
        (
            "on: push\njobs:\n  t:\n      uses: $/.github/workflows/ci.yml\n",
            ["t.yml:4: job `t`'s keys are at 6 spaces, not the four this reader reads"],
        ),
        (
            "on: push\njobs:\n  b:\n        runs-on: x\n        timeout-minutes: 5\n",
            ["t.yml:4: job `b`'s keys are at 8 spaces, not the four this reader reads"],
        ),
        (
            "on: push\njobs:\n  b:\n     runs-on: x\n     timeout-minutes: 5\n",
            ["t.yml:4: job `b`'s keys are at 5 spaces, not the four this reader reads"],
        ),
    ],
    ids=[
        "job-without-timeout",
        "caller-without-timeout",
        "caller-with-timeout",
        "timeout-only-at-step-indent",
        "commented-out-timeout",
        "comment-lines-between-key-and-body",
        "jobs-block-indented-four",
        "a-job-ends-at-the-next-key",
        "trailing-comment-and-quoted-keys",
        "unparseable-two-space-line",
        "no-jobs-block",
        "single-quoted-job-key",
        "flow-valued-jobs-line",
        "keys-at-six-spaces",
        "caller-at-six-spaces",
        "keys-at-eight-spaces",
        "keys-at-five-spaces",
    ],
)
def test_job_findings(text: str, expected: list[str]) -> None:
    """Rules 1-3 over planted workflows, each asserting its exact findings."""
    assert job_findings("t.yml", text) == expected


@pytest.mark.parametrize(
    ("text", "expected"),
    [
        (
            "jobs:\n  build:\n    steps:\n      - uses: ./.github/actions/install-poetry\n",
            [
                (
                    "t.yml:4: `uses: ./.github/actions/install-poetry` is workspace-relative; "
                    "write `uses: $/.github/actions/install-poetry`"
                )
            ],
        ),
        (
            "jobs:\n  test:\n    uses: ./.github/workflows/ci.yml\n",
            [
                (
                    "t.yml:3: `uses: ./.github/workflows/ci.yml` is workspace-relative; "
                    "write `uses: $/.github/workflows/ci.yml`"
                )
            ],
        ),
        (
            'jobs:\n  build:\n    steps:\n      - uses: "./.github/actions/install-poetry"\n',
            [
                (
                    "t.yml:4: `uses: ./.github/actions/install-poetry` is workspace-relative; "
                    "write `uses: $/.github/actions/install-poetry`"
                )
            ],
        ),
        (
            "jobs:\n  build:\n    steps:\n      - uses: './.github/actions/install-poetry'\n",
            [
                (
                    "t.yml:4: `uses: ./.github/actions/install-poetry` is workspace-relative; "
                    "write `uses: $/.github/actions/install-poetry`"
                )
            ],
        ),
        ("jobs:\n  build:\n    steps:\n      - uses: $/.github/actions/install-poetry\n", []),
        ("jobs:\n  build:\n    steps:\n" + _CHECKOUT, []),
        (
            (
                "jobs:\n  build:\n    steps:\n      # uses: ./.github/actions/install-poetry\n"
                "      - run: true\n"
            ),
            [],
        ),
    ],
    ids=[
        "step-level-dot-slash",
        "job-level-dot-slash-call",
        "double-quoted-dot-slash",
        "single-quoted-dot-slash",
        "self-repository-reference",
        "pinned-remote",
        "comment-quoting-dot-slash",
    ],
)
def test_reference_findings(text: str, expected: list[str]) -> None:
    """Rule 4 over planted workflows, each asserting its exact findings.

    ``comment-quoting-dot-slash`` proves the pattern's anchor, not the comment skip:
    ``_WORKSPACE_RELATIVE`` requires ``uses:`` after leading whitespace and an optional ``- ``, so a
    ``#`` line cannot match whether or not ``_code_lines`` skips it. The skip is proved by
    ``comment-lines-between-key-and-body`` in ``test_job_findings``.
    """
    assert reference_findings("t.yml", text) == expected
