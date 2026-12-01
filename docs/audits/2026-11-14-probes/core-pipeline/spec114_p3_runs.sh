#!/bin/sh
# SPEC-114 P3 (§12 #25, the backlog tail), run on 2026-11-30 against b52cd38e: <runs> runs of
# `spec114_p3_backlog.py <mode> <ack> <spans> <timeout>` beside this file, one parsed line per run, with
# `uptime` before and after. The measured runs used 20 to 40 CPU busy-loops on 10 cores alongside.
# Usage: sh spec114_p3_runs.sh <base|a|b> <runs> <outfile> [ack spans timeout], defaults 0.002 200 0.2.
D=$(cd "$(dirname "$0")" && pwd); MODE=$1; N=$2; OUT=$3; ACK=${4:-0.002}; SP=${5:-200}; TO=${6:-0.2}
cd "$(git -C "$D" rev-parse --show-toplevel)"
echo "# mode=$MODE args=$ACK $SP $TO start $(uptime)" >> "$OUT"
i=1; while [ $i -le $N ]; do
  E=$(mktemp)
  O=$(poetry run python "$D/spec114_p3_backlog.py" $MODE $ACK $SP $TO 2>"$E")
  ab=$(grep -c "JetStream publish abandoned" "$E"); pt=$(grep "publish_timeout" "$E" | sed 's/log-foundry: //' | tr '\n' '|')
  acked=$(echo "$O" | sed -n 's/.*acked=\([0-9]*\).*/\1/p'); sf=$(echo "$O" | sed -n 's/.*sink.failed=\([0-9]*\).*/\1/p')
  fb=$(echo "$O" | sed -n 's/.*failed_batches=\([0-9]*\).*/\1/p'); took=$(echo "$O" | sed -n 's/.*took=\([0-9.]*\)s.*/\1/p')
  dc=$(echo "$O" | sed -n 's/^deliver calls=\([0-9]*\) largest batch=\([0-9]*\) longest deliver=\([0-9.]*\)s.*/\1 \2 \3/p')
  echo "mode=$MODE run=$i acked=$acked sink_failed=$sf fb=$fb abandoned=$ab took=$took calls/largest/longest=$dc pt_lines=[$pt]" >> "$OUT"
  rm -f "$E"; i=$((i+1))
done
echo "# end $(uptime)" >> "$OUT"
