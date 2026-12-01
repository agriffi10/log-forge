#!/bin/sh
# SPEC-114 P1 (§12 #29, the floor before publishing), run on 2026-11-30 against b52cd38e: the floor
# fraction (0 = none, 0.05, 0.1, 0.25 of publish_timeout) x the stall m (1.9 to 2.0 budgets) x 3 runs
# of `spec104_nats_twin_paths.py bare steady <m>`, through spec114_p1_sliver.py beside this file.
# Each line counts the run's "JetStream publish abandoned" stderr lines; a second one is the false loss.
# Usage: sh spec114_p1_grid.sh <outfile>, from anywhere inside the repository.
D=$(cd "$(dirname "$0")" && pwd); OUT=$1; : > "$OUT"
cd "$(git -C "$D" rev-parse --show-toplevel)"
for f in 0 0.05 0.1 0.25; do for m in 1.9 1.95 1.98 1.995 2.0; do for r in 1 2 3; do
  E=$(mktemp)
  O=$(poetry run python "$D/spec114_p1_sliver.py" $f bare steady $m 2>"$E")
  ab=$(grep -c "JetStream publish abandoned" "$E"); oth=$(grep -v "JetStream publish abandoned" "$E" | tr '\n' '|')
  echo "f=$f m=$m r=$r abandoned_lines=$ab other=[$oth] $(echo "$O" | tr '\n' ' ')" >> "$OUT"
  rm -f "$E"
done; done; done
