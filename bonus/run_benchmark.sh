#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")"
mkdir -p results
out="results/bonus_64k.csv"
echo 'mode,items,msg_bytes,slots,run,elapsed_s,mb_per_s' > "$out"
for mode in copy zero-copy; do
  for run in 1 2 3 4 5; do
    line=$(./zero_copy_bonus --mode "$mode" --items 2000 --bytes 65536 --slots 16)
    echo "$line"
    elapsed=$(sed -n 's/.*elapsed_s=\([^ ]*\).*/\1/p' <<< "$line")
    mbps=$(sed -n 's/.*MB_per_s=\([^ ]*\).*/\1/p' <<< "$line")
    printf '%s,2000,65536,16,%s,%s,%s\n' "$mode" "$run" "$elapsed" "$mbps" >> "$out"
  done
done
python3 - <<'PY'
import csv, statistics
rows = list(csv.DictReader(open('results/bonus_64k.csv', newline='')))
vals = {m: [float(r['mb_per_s']) for r in rows if r['mode'] == m] for m in ('copy', 'zero-copy')}
med = {m: statistics.median(v) for m, v in vals.items()}
print(f"\nMedian copy:      {med['copy']:.3f} MB/s")
print(f"Median zero-copy: {med['zero-copy']:.3f} MB/s")
if med['copy'] > 0:
    print(f"Median throughput gain: {(med['zero-copy'] / med['copy'] - 1) * 100:.2f}%")
PY
