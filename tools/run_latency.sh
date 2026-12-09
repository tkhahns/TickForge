#!/usr/bin/env bash
# Latency runs, reported separately from service time (measurement protocol, step 6).
#
#   tools/run_latency.sh [outdir]           default outdir: results/latency
#
# The simulator sends ONE packet per sendmmsg, so the receiver sees no bursts
# beyond what the rate itself implies, and stamps the send time into each
# packet's first message. The handler reports three clocks per sampled packet:
#
#   wire -> book   kernel receive stamp (SO_TIMESTAMPNS) to book updated
#   send -> book   sender's stamp to book updated (end to end, both on one host clock)
#   recv -> book   recvmmsg return to book updated (queueing inside the handler)
#
# One extra run at the top rate uses 32-packet bursts, to show what burst size
# alone does to latency.
set -u
cd "$(dirname "$0")/.."
OUT="${1:-results/latency}"
PYTHON="${PYTHON:-python3}"
RATES="${RATES:-1 5 10}"; SECS="${SECS:-10}"; WARMUP="${WARMUP:-2}"; MODE="${MODE:-}"
CPU_SIM="${CPU_SIM:-6}"; CPU_READER="${CPU_READER:-2}"; CPU_PROC="${CPU_PROC:-4}"
mkdir -p "$OUT"
TOTAL=$(awk "BEGIN{print $SECS + $WARMUP}")
HND="--cpu-reader $CPU_READER --cpu-proc $CPU_PROC --quiet --rxts --e2e --warmup-secs $WARMUP $MODE ${EXTRA:-}"

LAST=""
for r in $RATES; do
  echo "== ${r}M msg/s, single packets"
  tools/run_pair.sh "$HND" "--rate ${r}000000 --secs $TOTAL --cpu $CPU_SIM --batch 1 --stamp --quiet" "$OUT/${r}M-batch1" >"$OUT/${r}M-batch1.txt" 2>&1
  LAST=$r
done
echo "== ${LAST}M msg/s, 32-packet bursts"
tools/run_pair.sh "$HND" "--rate ${LAST}000000 --secs $TOTAL --cpu $CPU_SIM --batch 32 --stamp --quiet" "$OUT/${LAST}M-batch32" >"$OUT/${LAST}M-batch32.txt" 2>&1

"$PYTHON" - "$OUT" <<'PY' | tee "$OUT/summary.txt"
import glob, json, os, re, sys
out = sys.argv[1]
us = lambda h, k: f"{h[k] / 1e3:,.1f}" if h and h.get("n") else "-"
rows = []
for d in sorted(glob.glob(os.path.join(out, "*M-batch*")), key=lambda p: (int(re.search(r"batch(\d+)", p).group(1)), float(re.search(r"([\d.]+)M-", p).group(1)))):
    if not os.path.isdir(d):
        continue
    h, s = json.load(open(os.path.join(d, "handler.json"))), json.load(open(os.path.join(d, "sim.json")))
    rows.append((s, h))
hdr = f"{'rate':>7}{'batch':>6}{'gaps':>5}{'drops':>6} | wire->book us {'p50':>8}{'p90':>9}{'p99':>10} | send->book us {'p50':>8}{'p90':>9}{'p99':>10} | recv->book us {'p50':>8}{'p99':>10}"
print(hdr)
print("-" * len(hdr))
md = ["| Rate | Packets per send | Wire to book p50 | p90 | p99 | Send to book p50 | p99 | Gaps | Kernel drops |", "| ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |"]
for s, h in rows:
    w, e, i = h["wire_ns"], h["e2e_ns"], h["inproc_ns"]
    print(f"{s['rate'] / 1e6:>6.1f}M{s['batch']:>6}{h['gaps']:>5}{h['rcvbuf_errors']:>6} | {'':14}{us(w, 'p50'):>8}{us(w, 'p90'):>9}{us(w, 'p99'):>10} | "
          f"{'':14}{us(e, 'p50'):>8}{us(e, 'p90'):>9}{us(e, 'p99'):>10} | {'':14}{us(i, 'p50'):>8}{us(i, 'p99'):>10}")
    md.append(f"| {s['rate'] / 1e6:.0f}M | {s['batch']} | {us(w, 'p50')} us | {us(w, 'p90')} us | {us(w, 'p99')} us | {us(e, 'p50')} us | {us(e, 'p99')} us | {h['gaps']} | {h['rcvbuf_errors']} |")
open(os.path.join(out, "summary.md"), "w").write("\n".join(md) + "\n")
PY
