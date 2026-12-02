---
type: Decision
title: "A filed night is history, and no test ties its value to a section 12 lead"
description: "a `FILED_NIGHTS` value records which §12 item a failed night was filed under when it was filed; no test ties it to a lead, and a filing stays when its item closes, since removing it re-blocks the night inside the PR queue's 30-run window. (SPEC-099, SPEC-121)"
---

**A filed night is history, and no test ties its value to a section 12 lead.** A clearing pull
request files a failed scheduled night of the model soak as a `FILED_NIGHTS` entry in
`tests/soak_known.py`, `"<run id>-<attempt>": "<§12 lead>"`. `scripts/pr-queue/queue.sh` reads
only the key, and `tests/test_soak_known.py` holds the entry's one-line form and the count of
filings, so a value reworded or misspelt leaves the filing naming nothing with every gate green.
That is accepted: the value is history, what the night was filed under when it was filed, and an
item's lead changes when it is narrowed, split or recorded, as SPEC-121 recorded the timing item a
filing names. **A filing stays when its item closes**, because removing the line puts the night
back to blocking the PR queue while it is still inside the queue's window of 30 scheduled runs.

**Rejected:** a test that requires each value to be the lead of a §12 bullet, open or struck under
*Resolved*, the item's closer. An item recorded in §13 leaves §12 as a struck line whose lead
stays, so such a test would hold, but it would make every lead edit of a filed item a clearing
concern, for a value nothing reads.

**Do NOT** remove a `FILED_NIGHTS` entry when its item closes, and do NOT make the queue read a
filing's value.

## History

### 2026-12-01

- **Recorded** by SPEC-121 from `architecture.md` §12 (*Nothing ties a `FILED_NIGHTS` value…*),
  as a decision rather than an open item.
