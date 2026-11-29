"""MEASUREMENT ONLY (SPEC-109): summarises the soak's per-item call margins from soak.xml."""

import collections
import sys
import xml.etree.ElementTree as ET

cases = list(ET.parse(sys.argv[1]).getroot().iter("testcase"))
worst = []
over = []
loads = []
for case in cases:
    name = case.get("name", "")
    if not name.startswith("test_soak_the_close_count_under_concurrency["):
        continue
    props = {p.get("name"): p.get("value") or "" for p in case.iter("property")}
    if "m_worst" in props:
        m, n, b = props["m_worst"].split("|")
        worst.append((float(m), n, float(b), name))
    for item in filter(None, props.get("m_over03", "").split(";")):
        m, n, b = item.split("|")
        over.append((float(m), n, float(b), name, props.get("m_load", "")))
    if "m_load" in props:
        loads.append(float(props["m_load"].split("/")[0]))
print(f"items with margins: {len(worst)}")
edges = [0.1, 0.2, 0.3, 0.4, 0.5, 0.6, 0.7, 0.8, 0.9, 1.0, 1.1, 1.2, 1.3, 1.5, 2.0, 99]
hist = collections.Counter()
for m, *_ in worst:
    for e in edges:
        if m <= e:
            hist[e] += 1
            break
print("item worst margin histogram (<= edge):", dict(sorted(hist.items())))
calls_hist = collections.Counter()
for m, *_ in over:
    for e in edges:
        if m <= e:
            calls_hist[e] += 1
            break
print("calls over 0.3 s histogram (<= edge):", dict(sorted(calls_hist.items())))
print("budgets of calls over 0.3 s:", collections.Counter(b for _, _, b, *_ in over))
print("names of calls over 0.3 s:", collections.Counter(n for _, n, *_ in over))
per_item = collections.Counter(name for *_, name, _ in over if _ > 0.8)
if loads:
    loads.sort()
    print(f"load 1-min: min {loads[0]} median {loads[len(loads)//2]} max {loads[-1]}")
print("top 40 calls:")
for row in sorted(over, reverse=True)[:40]:
    print("  ", row)
by_item = collections.defaultdict(list)
for m, n, b, name, load in over:
    by_item[name].append(m)
multi = {k: sorted(v, reverse=True) for k, v in by_item.items() if max(v) > 0.7}
print("items with a call over 0.7 s, all their >0.3 s margins:")
for k, v in sorted(multi.items(), key=lambda kv: -kv[1][0])[:40]:
    print("  ", k, v)
