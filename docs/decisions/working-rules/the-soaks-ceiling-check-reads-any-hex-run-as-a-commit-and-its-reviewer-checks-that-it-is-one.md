---
type: Decision
title: "The soak's ceiling check reads any hex run as a commit, and its reviewer checks that it is one"
description: "`ceiling_findings` accepts any run of 8 to 40 hex digits in a ceiling's comment as the commit it was measured at, so a run id alone passes; the reviewer of a change to `tests/soak_ceilings.py` checks that the cited hex is a commit a reader can re-measure from. (SPEC-109, SPEC-121)"
---

**The soak's ceiling check reads any hex run as a commit, and its reviewer checks that it is
one.** `ceiling_findings` in `tests/test_soak_known.py` requires each entry of
`tests/soak_ceilings.py` to name the commit it was measured at by matching `\b[0-9a-f]{8,40}\b` in
the entry's comment. A GitHub Actions run id is 11 decimal digits, every one of them a hex digit,
so a comment citing only a run id passes with no commit at all. The commit is what lets a later
reader re-measure a ceiling, so a ceiling change is reviewed for it: the reviewer checks that the
hex the comment cites names a commit on `main`, not a run id or a measurement branch that was never
merged. Both comments in the file cite a real commit (SPEC-109's plan found this, 2026-11-29).

**Rejected:** a commit pattern the check can tell from a run id, such as one requiring a letter
`a` to `f`, or a short sha resolved with `git cat-file -e`, with a corpus row whose comment cites
only a run id, the item's closer. Ceilings change rarely, each with a fresh-context review, and the
second form would tie a default-suite test to the repository's history.

**Do NOT** cite only a run id as a ceiling's measurement commit.

## History

### 2026-12-01

- **Recorded** by SPEC-121 from `architecture.md` §12 (*The soak's ceiling check reads any run of
  8 to 40 hex digits…*), as a decision rather than an open item.
