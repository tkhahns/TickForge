#!/usr/bin/env bash
# Throughput steps, per the measurement protocol: step the offered rate, hold
# each step, and pass it only with 0 sequence gaps, 0 RcvbufErrors, 0 socket
# drops and 0 book-checksum mismatches, with the sender on schedule.
#
#   tools/run_throughput.sh [outdir]        default outdir: results/throughput
#
# Environment:
#   RATES="5 8 10 12 14"   offered rates, millions of messages per second
#   SECS=20                measured seconds per step
#   WARMUP=2               seconds discarded first (one full cycle at 10M msg/s is 1.7 s)
#   MODE=""                handler mode: "" = reader + processor threads, "--inline" = one thread
#   BATCH=32               packets per sendmmsg (the burst size the receiver sees)
#   EXTRA=""               extra handler arguments, e.g. "--spin 0" to let the reader block in epoll_wait
#                          instead of spinning (use it when busy threads outnumber fast cores)
#   CPU_SIM / CPU_READER / CPU_PROC   core pinning
set -u
cd "$(dirname "$0")/.."
OUT="${1:-results/throughput}"
PYTHON="${PYTHON:-python3}"
RATES="${RATES:-5 8 10 12 14}"; SECS="${SECS:-20}"; WARMUP="${WARMUP:-2}"; MODE="${MODE:-}"; BATCH="${BATCH:-32}"; EXTRA="${EXTRA:-}"
CPU_SIM="${CPU_SIM:-6}"; CPU_READER="${CPU_READER:-2}"; CPU_PROC="${CPU_PROC:-4}"
mkdir -p "$OUT"
TOTAL=$(awk "BEGIN{print $SECS + $WARMUP}")

{
  echo "date:     $(date -u +%Y-%m-%dT%H:%M:%SZ)"
  echo "git:      $(git rev-parse --short HEAD 2>/dev/null || echo none)"
  echo "kernel:   $(uname -r)"
  echo "cpu:      $(grep -m1 'model name' /proc/cpuinfo | cut -d: -f2 | xargs), $(nproc) logical CPUs visible"
  echo "compiler: $(${CXX:-g++} --version | head -1)"
  echo "flags:    -O3 -march=native -std=c++20"
  echo "path:     loopback multicast 239.1.1.1 on lo, simulator and handler on one host"
  echo "thp:      $(cat /sys/kernel/mm/transparent_hugepage/enabled)"
  echo "clock:    intervals on CLOCK_MONOTONIC_RAW, clocksource $(cat /sys/devices/system/clocksource/clocksource0/current_clocksource 2>/dev/null)"
  echo "mode:     ${MODE:-reader + processor threads}${EXTRA:+, handler args: $EXTRA}; batch $BATCH; $SECS s per step after $WARMUP s warm-up"
  echo "pinning:  sim $CPU_SIM, reader $CPU_READER, processor $CPU_PROC"
} >"$OUT/environment.txt"

"$PYTHON" tools/check_clock.py 5 >"$OUT/clock.txt" 2>&1 || echo "WARNING: $(tail -1 "$OUT/clock.txt")"

for r in $RATES; do
  printf "%5sM msg/s ... " "$r"
  RATE=$(awk "BEGIN{printf \"%d\", $r * 1000000}")   # rates may be fractional, e.g. 10.5
  tools/run_pair.sh "--cpu-reader $CPU_READER --cpu-proc $CPU_PROC --quiet --gate --warmup-secs $WARMUP $MODE $EXTRA" \
    "--rate $RATE --secs $TOTAL --cpu $CPU_SIM --batch $BATCH --quiet" "$OUT/${r}M" >"$OUT/${r}M.txt" 2>&1
  grep -E "^RESULT" "$OUT/${r}M.txt" | awk '{print $2}'
done
echo
"$PYTHON" tools/throughput_table.py "$OUT" $RATES | tee "$OUT/summary.txt"
