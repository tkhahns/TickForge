#!/usr/bin/env bash
# Fault harness: inject five kinds of outage, log every injection and every
# detection, and report time to detect and time to recover per scenario.
#
#   tools/run_faults.sh [outdir]            default outdir: results/faults
#
# Environment (defaults reproduce the resume line; record them with the result):
#   TRIALS=20        trials for the timer-bound scenarios (stall, restart, gateway hang)
#   STALL_MS=3300    how long the publisher stays silent
#   RESET_MS=200     how long the publisher is down before it returns as a new session
#   HANG_MS=2500     how long the gateway server is frozen with its socket open
#   SILENCE_MS=750   handler's feed-silence timeout (three missed 250 ms heartbeats)
#   RATE=2000000     feed rate during the fault runs, messages per second
#   DROP_EVERY=2000  lose / swap one packet in this many
#   LOSS_SECS=6      length of the loss and reorder runs (about 22 trials per second at 2M msg/s)
#   PRESET=reference use the build guide's outage lengths instead: STALL_MS=2000 HANG_MS=1500
#
# The gateway's heartbeat timeout (1 s) and heartbeat interval (250 ms) are
# fixed in include/tf/soup.hpp. MTTD is set by the two timeouts; MTTR by the
# outage lengths above, because with one feed line and one gateway the handler
# can only recover when the far side comes back.
set -u
cd "$(dirname "$0")/.."
OUT="${1:-results/faults}"
BUILD="${BUILD:-build}"
PYTHON="${PYTHON:-python3}"
if [ "${PRESET:-}" = "reference" ]; then STALL_MS="${STALL_MS:-2000}"; HANG_MS="${HANG_MS:-1500}"; fi
TRIALS="${TRIALS:-20}"; STALL_MS="${STALL_MS:-3300}"; RESET_MS="${RESET_MS:-200}"; HANG_MS="${HANG_MS:-2500}"
SILENCE_MS="${SILENCE_MS:-750}"; RATE="${RATE:-2000000}"; DROP_EVERY="${DROP_EVERY:-2000}"; LOSS_SECS="${LOSS_SECS:-6}"
FAULT_GAP="${FAULT_GAP:-1.0}"
CPU_SIM="${CPU_SIM:-6}"; CPU_READER="${CPU_READER:-2}"; CPU_PROC="${CPU_PROC:-4}"

rm -rf "$OUT"; mkdir -p "$OUT"
SIM="--rate $RATE --live 50000 --msgs 2000000 --cpu $CPU_SIM --quiet"
HND="--cpu-reader $CPU_READER --cpu-proc $CPU_PROC --silence-ms $SILENCE_MS --quiet"
# sending time, outages excluded: 1 s lead-in, FAULT_GAP between faults, 1 s tail
TIMED_SECS=$(awk "BEGIN{print 2 + $TRIALS * $FAULT_GAP}")

cat >"$OUT/params.json" <<EOF
{"trials": $TRIALS, "stall_ms": $STALL_MS, "reset_ms": $RESET_MS, "hang_ms": $HANG_MS, "silence_timeout_ms": $SILENCE_MS,
 "gateway_heartbeat_timeout_ms": 1000, "gateway_heartbeat_ms": 250, "reorder_wait_us": 500, "rerequest_retry_ms": 50,
 "rate_msgs_per_s": $RATE, "drop_every": $DROP_EVERY, "loss_secs": $LOSS_SECS, "path": "loopback multicast, one host",
 "date": "$(date -u +%Y-%m-%dT%H:%M:%SZ)", "kernel": "$(uname -r)", "cpu": "$(grep -m1 'model name' /proc/cpuinfo | cut -d: -f2 | xargs)",
 "git": "$(git rev-parse --short HEAD 2>/dev/null || echo none)"}
EOF

"$PYTHON" tools/check_clock.py 5 >"$OUT/clock.txt" 2>&1 || echo "WARNING: $(tail -1 "$OUT/clock.txt")"

run() {  # name, handler args, sim args
  echo "== $1"
  tools/run_pair.sh "$HND $2" "$SIM $3" "$OUT/$1" | grep -E "^(sim:|messages applied|sequencing|session|book)" | sed 's/^/   /'
}

run 1-packet-loss       ""  "--secs $LOSS_SECS --drop-every $DROP_EVERY"
run 2-reordering        ""  "--secs $LOSS_SECS --swap-every $DROP_EVERY"
run 3-feed-stall        ""  "--secs $TIMED_SECS --stall-at 1 --stall-ms $STALL_MS --stall-count $TRIALS --fault-gap $FAULT_GAP"
run 4-publisher-restart ""  "--secs $TIMED_SECS --reset-at 1 --reset-gap-ms $RESET_MS --reset-count $TRIALS --fault-gap $FAULT_GAP"

echo "== 5-gateway-hang"
mkdir -p "$OUT/5-gateway-hang"
"$BUILD/gateway_test" --kill-trials 0 --hang-trials "$TRIALS" --hang-ms "$HANG_MS" --orders 2000 --rate 400 \
  --events "$OUT/5-gateway-hang/gateway.events" | sed 's/^/   /'

# Also measured, not part of the five-scenario mean.
run x-burst-loss        ""  "--secs 4 --burst-at 2 --burst-pkts 300"
echo "== x-gateway-kill"
mkdir -p "$OUT/x-gateway-kill"
"$BUILD/gateway_test" --kill-trials "$TRIALS" --hang-trials 0 --orders 2000 --rate 400 --fault-gap-ms 300 \
  --events "$OUT/x-gateway-kill/gateway.events" | sed 's/^/   /'

echo
"$PYTHON" tools/fault_report.py "$OUT" --md "$OUT/fault_report.md" --json "$OUT/fault_report.json" | tee "$OUT/fault_report.txt"
