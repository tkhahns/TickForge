#!/usr/bin/env bash
# Socket-free benchmarks: what one message costs to decode and apply, and what
# moves that number.
#
#   tools/run_bench.sh [outdir]             default outdir: results/bench
#
#   decode cost against live-order count   50k, 500k, 2M (order map 4, 32, 128 MiB)
#   huge pages on and off                  TF_NO_THP=1
#   software prefetch on and off           --no-prefetch
#   two-thread ring, saturated             bench_ring
#
# Each configuration is run REPS times (default 3) in rotation, so slow drift
# on the host spreads across configurations instead of landing on one.
set -u
cd "$(dirname "$0")/.."
OUT="${1:-results/bench}"
BUILD="${BUILD:-build}"; PYTHON="${PYTHON:-python3}"; REPS="${REPS:-3}"; CPU="${CPU:-4}"
mkdir -p "$OUT"; rm -f "$OUT"/*.json

for rep in $(seq 1 "$REPS"); do
  echo "== rotation $rep of $REPS"
  "$BUILD/bench_decode" --cpu "$CPU" --passes 2 --live 50000   --json "$OUT/decode-50k-r$rep.json"            >/dev/null
  "$BUILD/bench_decode" --cpu "$CPU" --passes 2 --live 500000  --json "$OUT/decode-500k-r$rep.json"           >/dev/null
  "$BUILD/bench_decode" --cpu "$CPU" --passes 2 --live 2000000 --json "$OUT/decode-2M-r$rep.json"             >/dev/null
  TF_NO_THP=1 "$BUILD/bench_decode" --cpu "$CPU" --passes 2 --live 500000 --json "$OUT/decode-500k-nothp-r$rep.json"  >/dev/null
  "$BUILD/bench_decode" --cpu "$CPU" --passes 2 --live 500000 --no-prefetch --json "$OUT/decode-500k-nopf-r$rep.json" >/dev/null
  "$BUILD/bench_ring" --secs 5 --json "$OUT/ring-500k-r$rep.json" >/dev/null
done

"$PYTHON" - "$OUT" <<'PY' | tee "$OUT/summary.txt"
import glob, json, os, sys
out = sys.argv[1]
def load(prefix):
    return [json.load(open(p)) for p in sorted(glob.glob(os.path.join(out, prefix + "-r*.json")))]
def rng(v):
    return f"{min(v):.1f}-{max(v):.1f}" if max(v) - min(v) >= 0.05 else f"{v[0]:.1f}"
print(f"{'configuration':<44}{'order map':>10}{'mean ns/msg':>14}{'p50':>12}{'p99':>14}{'p99.9':>14}{'p99.99':>18}")
rows = [("50,000 live orders", "decode-50k"), ("500,000 live orders", "decode-500k"), ("2,000,000 live orders", "decode-2M"),
        ("500,000 live, huge pages off", "decode-500k-nothp"), ("500,000 live, prefetch off", "decode-500k-nopf")]
md = ["| Configuration | Order map | Decode and apply, mean | p50 | p99 | p99.9 | p99.99 |", "| --- | ---: | ---: | ---: | ---: | ---: | ---: |"]
for label, prefix in rows:
    r = load(prefix)
    if not r:
        continue
    means = [x["mean_ns"] for x in r]
    pc = lambda k: rng([float(x["msg_ns"][k]) for x in r])
    print(f"{label:<44}{str(r[0]['order_map_mib']) + ' MiB':>10}{rng(means):>14}{pc('p50'):>12}{pc('p99'):>14}{pc('p99_9'):>14}{pc('p99_99'):>18}")
    md.append(f"| {label} | {r[0]['order_map_mib']} MiB | {rng(means)} ns | {pc('p50')} ns | {pc('p99')} ns | {pc('p99_9')} ns | {pc('p99_99')} ns |")
ring = load("ring-500k")
if ring:
    rates = [x["rate"] / 1e6 for x in ring]
    ok = all(x["pass"] for x in ring)
    print(f"{'two-thread ring, saturated, 500,000 live':<44}{'32 MiB':>10}{rng([1e3 / x for x in rates]):>14}   = {rng(rates)} M msg/s, every message delivered: {ok}")
    md.append(f"| Two-thread ring, saturated, 500,000 live | 32 MiB | {rng([1e3 / x for x in rates])} ns | | | | {rng(rates)}M msg/s |")
open(os.path.join(out, "summary.md"), "w").write("\n".join(md) + "\n")
PY
