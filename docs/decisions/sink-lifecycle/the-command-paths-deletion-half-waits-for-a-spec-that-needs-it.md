---
type: Decision
title: "The command path's deletion half waits for a spec that needs it"
description: "SPEC-097 built the lifecycle command path beside five mechanisms it could retire and deleted none, since their deletion was never measured; they are deleted only by a spec that needs it, against the adversarial cells, rewriting every decision the `grep -l` here returns. (SPEC-097, SPEC-121)"
---

**The command path's deletion half waits for a spec that needs it.** SPEC-097 built the
lifecycle command path beside the mechanisms the 2026-11-14 audit's lifecycle frame expected it to
retire, and deleted none of them, because its prototype added the path without deleting them, so
their deletion is unmeasured. The five:

1. `_await_swap_decisions`;
2. `_take_declines`;
3. `_shutdown_running`;
4. `_late_worker`;
5. `config._sink_lock` with `_sink_holder`.

SPEC-098 deleted the hand machinery, a different set. It also removed `_take_declines`' stated
reason: no hand delivers the worker's unset event to a sink a stop's take is about to close, since
each sink holds its own event, which the stop set. What remains is the stop of a worker built since
the stop's entry, before the take, so deleting it is a simplification to measure, not a
correctness question. The mechanisms concern invariant 5, and all five still run, so its observable
holds.

The spec that deletes them measures the deletion against the adversarial cells
(`tests/test_model_cells.py`) and rewrites in place, dated, every decision this returns over what
it deletes:

```
grep -l "_await_swap_decisions\|_take_declines\|_shutdown_running\|_late_worker\|_sink_holder" docs/decisions/*/*.md
```

**Rejected:** deleting them as housekeeping, without a spec whose change needs the deletion and
measures it, since the §12 item's closer asked for one written after the child-rebuild spec, which
no spec has yet taken.

**Do NOT** delete one of the five without rewriting every decision that `grep -l` returns.

## History

### 2026-12-01

- **Recorded** by SPEC-121 from `architecture.md` §12 (*The command path's deletion half*), as a
  decision rather than an open item.
