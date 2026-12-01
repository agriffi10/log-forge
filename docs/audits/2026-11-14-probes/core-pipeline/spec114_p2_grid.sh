#!/bin/sh
# SPEC-114 P2 (§12 #28, the MultiSink tail), run on 2026-11-30 against b52cd38e: K in -1 (unpatched),
# 1, 2, 3 further emit rounds x wrap (multi, bare) x phase (steady, exit) x 3 runs, stall young,
# through spec114_p2_tail.py beside this file. Each line keeps the run's NATSSink stderr lines.
# Usage: sh spec114_p2_grid.sh <outfile>, from anywhere inside the repository.
D=$(cd "$(dirname "$0")" && pwd); OUT=$1; : > "$OUT"
cd "$(git -C "$D" rev-parse --show-toplevel)"
for k in -1 1 2 3; do for w in multi bare; do for ph in steady exit; do for r in 1 2 3; do
  [ "$w" = bare ] && [ "$k" != -1 ] && continue
  E=$(mktemp)
  O=$(poetry run python "$D/spec114_p2_tail.py" $k $w $ph young 2>"$E")
  L=$(grep "NATSSink" "$E" | sed 's/log-foundry: //' | tr '\n' '|')
  echo "k=$k w=$w ph=$ph r=$r lines=[$L] $(echo "$O" | tr '\n' ' ')" >> "$OUT"; rm -f "$E"
done; done; done; done
