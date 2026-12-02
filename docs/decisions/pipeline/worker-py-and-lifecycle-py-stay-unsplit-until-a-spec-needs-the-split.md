---
type: Decision
title: "`worker.py` and `_lifecycle.py` stay unsplit until a spec needs the split"
description: "the two largest modules in `src/log_foundry/` are not split on size: a split is made by the spec whose change needs it, and no line count is written down as its trigger, since `wc -l` is the answer and a recorded count goes stale within a commit. (SPEC-040, SPEC-121)"
---

**`worker.py` and `_lifecycle.py` stay unsplit until a spec needs the split.** They are the two
largest modules in `src/log_foundry/`, and both still grow with the specs that settle lifecycle
questions. `Worker` owns the drain thread, the queue, the retry, the counters, the swap and the
shutdown, and the questions inside it are one object's own state, which is why SPEC-035 FR-002 drew
the predicate roster's module boundary where it did. Neither module's size is a defect, and the
split was considered (SPEC-040 FR-005 AC-2): it is made by the spec whose change needs it, measured
against that change, not scheduled on size alone.

**No line count is written down.** `wc -l src/log_foundry/worker.py src/log_foundry/_lifecycle.py`
is the answer. The pair of counts the §12 item once carried, written by `dcb07c3`, was one line
stale in that commit, `a58dfff` moved one of them outright, and by `3c973b9` both were wrong: a
threshold in prose here would be a stale fence, and the dated-measurement rule in
`docs/process/completion-ritual.md` grew from that entry.

**Rejected:** a split scheduled on size, which would move code without a change that asks for it
and re-derive every roster that reads a module boundary for nothing; and a size threshold as the
trigger, for the reason above.

**Do NOT** write a line count for either module into a decision, a docstring or §12.

## History

### 2026-12-01

- **Recorded** by SPEC-121 from `architecture.md` §12 (*`worker.py` and `_lifecycle.py` are
  unsplit and unscheduled*), whose closer, "a decision that the shape is right", this is.
