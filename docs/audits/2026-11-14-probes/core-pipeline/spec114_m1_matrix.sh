#!/bin/sh
# SPEC-114 M1 matrix, run on 2026-11-30 against b52cd38e: variants A (today's dating) and B (send-time
# dating) x pause 1.2 s (transient) and 5.0 s (dead) x 3 runs, on 3.12.12 (a venv at <scratch>/venv312
# with nats-py 2.16.0, PYTHONPATH=<repo>/src) and 3.13.1 (poetry run), against a nats-server container
# named spec114-nats on port 54333 (the integration compose file's pinned 2.10-alpine image, -js).
# Output: one file per cell under <scratch>/out/m1/.
# Usage: sh spec114_m1_matrix.sh <scratch dir> <per> <batches>  (the measured runs used 150 6)
D=$(cd "$(dirname "$0")" && pwd); S=$1; PER=$2; NB=$3
W=$(git -C "$D" rev-parse --show-toplevel)
mkdir -p $S/out/m1
for py in 312 313; do for pause in 1.2 5.0; do for v in A B; do for i in 1 2 3; do
  f=$S/out/m1/py${py}_${v}_${pause}_${PER}_r$i.txt
  uptime > $f
  if [ $py = 312 ]; then
    (cd /tmp && PYTHONPATH=$W/src timeout 120 $S/venv312/bin/python $D/spec114_m1_ping_latch.py $v $pause $PER $NB spec114-nats 54333 >> $f 2>&1)
  else
    (cd $W && timeout 120 poetry run python $D/spec114_m1_ping_latch.py $v $pause $PER $NB spec114-nats 54333 >> $f 2>&1)
  fi
  docker unpause spec114-nats >/dev/null 2>&1
done; done; done; done
