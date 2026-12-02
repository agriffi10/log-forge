---
type: Decision
title: "The swap's two keep comprehensions read the live owed record until a call enters them"
description: "`_swap_sink`'s two `_Keep` comprehensions iterate `_state._closes.owed.values()` directly, not a snapshot, because neither calls anything a signal handler could land in and arm a sink; a snapshot is read there only if a change puts a call inside either comprehension. (SPEC-098, SPEC-121)"
---

**The swap's two keep comprehensions read the live owed record until a call enters them.** Two
comprehensions in `_swap_sink`, the first section's `_Keep` remaining list and the second
`_Keep`'s on the fenced branch, read `_state._closes.owed.values()` directly rather than a
snapshot. Neither calls `held()` or any other function that enters a lock section, so no signal
handler can land inside the comprehension and arm a sink, which is what made the three `held()`
comprehensions SPEC-098 fixed raise. The shape predates SPEC-098, which found it in its first diff
review (m-7). It concerns invariant 5 and makes its observable false nowhere: the comprehensions
call nothing a handler can land in.

**Rejected:** reading a snapshot there now, the closer the §12 item named, since it guards against
a call that is not there; it is the right change the moment one is.

**Do NOT** put a call, `held()` or anything that takes a lock section, inside either comprehension
without reading a snapshot of the owed record there in the same change.

## History

### 2026-12-01

- **Recorded** by SPEC-121 from `architecture.md` §12 (*Two comprehensions in `_swap_sink`
  iterate the live owed record*).
