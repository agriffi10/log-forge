---
type: Decision
title: "A roster test's id may carry a source line number, and a name diff reads its renames by hand"
description: "`tests/test_numeric_door_roster.py` names each parametrised case `<site>@<line>`, so an edit above a call renames the collected test; a comparison of test names collected on two refs reads such a rename by hand rather than the ids dropping the line number. (SPEC-106, SPEC-121)"
---

**A roster test's id may carry a source line number, and a name diff reads its renames by hand.**
`test_removing_a_helper_call_is_reported` in `tests/test_numeric_door_roster.py` is parametrised
with `ids=lambda call: f"{call.site or call.file}@{call.lineno}"`, so an edit above a `floor_count`
or `exact_int` call renames the collected test, and a comparison of the names collected from the
runner on two refs reports one test removed and another added. Between `a03c1fa9` and `0af1a70a`,
four ids changed that way with no test touched. Each such rename is checked by hand against the
call it names, which is what the runner-level name diff is for: it sees through the noise because
a reader looks.

**Rejected:** ids that name the file, the function and the argument without a line number, the
item's closer. At `0af1a70a` no two calls shared those three, but nothing holds that, and a roster
whose ids could collide silently would lose a case where a renamed one only costs a look.

**Do NOT** read a removed-and-added pair in this file's ids as a deleted test without checking the
call it names.

## History

### 2026-12-01

- **Recorded** by SPEC-121 from `architecture.md` §12 (*`tests/test_numeric_door_roster.py` puts
  a source line number in its parametrised test ids*), as a decision rather than an open item.
