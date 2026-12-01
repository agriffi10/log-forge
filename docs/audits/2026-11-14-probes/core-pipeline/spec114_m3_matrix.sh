#!/bin/sh
# SPEC-114 M3 matrix, run on 2026-11-30 against b52cd38e: core and JetStream x 3 runs x {3.13.1 poetry,
# 3.12.12 venv at <scratch>/venv312}, idle then loaded by 8 Python busy-loops (each bounded by
# `timeout 60`, killed at the end, survivors checked with pgrep), against an unpaused nats-server on
# <port>. Output under <scratch>/out/m3/.
# Usage: sh spec114_m3_matrix.sh <scratch dir> <port>
D=$(cd "$(dirname "$0")" && pwd); S=$1; P=$2
W=$(git -C "$D" rev-parse --show-toplevel)
mkdir -p $S/out/m3
run() { # $1 label
  for py in 313 312; do for m in core js; do for i in 1 2 3; do
    f=$S/out/m3/$1_py${py}_${m}_r$i.txt; uptime > $f
    if [ $py = 313 ]; then (cd $W && timeout 100 poetry run python $D/spec114_m3_round_floor.py $m 500 $P >> $f 2>&1)
    else (cd /tmp && PYTHONPATH=$W/src timeout 100 $S/venv312/bin/python $D/spec114_m3_round_floor.py $m 500 $P >> $f 2>&1); fi
  done; done; done
}
run idle
PIDS=""
for k in 1 2 3 4 5 6 7 8; do timeout 60 python3 -c 'while True: pass  # spec114-burner' & PIDS="$PIDS $!"; done
sleep 2
run loaded
kill $PIDS 2>/dev/null; sleep 1
echo "burners alive after kill: $(pgrep -f spec114-burner | wc -l)"
