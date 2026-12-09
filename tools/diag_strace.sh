#!/usr/bin/env bash
# strace diagnostic: how long each receive call takes, and whether any other
# syscall is on the hot path.
#
#   tools/diag_strace.sh [outdir]           default outdir: results/diag/strace       (needs root)
#
# strace slows the traced process many times over. This is a test run to look
# for stalls and stray syscalls; none of its timings are performance numbers.
#
# Three captures against a handler under a 1M msg/s feed with one 1.2 s stall:
#   1  strace -c -f            every syscall the handler makes over 3 s of steady
#                              feed, counted per call: anything other than
#                              recvmmsg on the reader thread would show here
#   2  strace -f -T -e trace=recvmmsg,epoll_wait    per-call durations while
#                              the feed is live, and across the stall, where the
#                              reader should fall back from spinning to epoll_wait
#   3  the same, filtered to network calls, while packets are being lost: the
#                              sendto / recv pairs of gap recovery
set -u
cd "$(dirname "$0")/.."
OUT="${1:-results/diag/strace}"
BUILD="${BUILD:-build}"; PYTHON="${PYTHON:-python3}"; PORT="${PORT:-30001}"
CPU_SIM="${CPU_SIM:-6}"; CPU_READER="${CPU_READER:-2}"; CPU_PROC="${CPU_PROC:-4}"
mkdir -p "$OUT"; rm -f "$OUT"/*.out "$OUT"/*.txt "$OUT"/*.json "$OUT"/*.err

# shellcheck disable=SC2086
"$BUILD/feed_handler" --cpu-reader $CPU_READER --cpu-proc $CPU_PROC --quiet --port $PORT --json "$OUT/handler.json" \
  >"$OUT/handler.out" 2>"$OUT/handler.err" &
HP=$!
sleep 1
# 1M msg/s; a 1.2 s stall at t=9 s; one packet in 500 lost from t=0 (so recovery calls are always present)
# shellcheck disable=SC2086
"$BUILD/feed_sim" --rate 1000000 --secs 14 --live 50000 --msgs 2000000 --cpu $CPU_SIM --quiet --port $PORT \
  --stall-at 9 --stall-ms 1200 --drop-every 500 >"$OUT/sim.out" 2>"$OUT/sim.err" &
SP=$!
sleep 2.5   # cycle generated, feed flowing

for t in /proc/$HP/task/*; do echo "$(basename "$t") $(cat "$t/comm")"; done >"$OUT/threads.txt"
echo "handler threads:"; sed 's/^/   /' "$OUT/threads.txt"

echo "== 1: every syscall over 3 s of steady feed (strace -c -f)"
timeout -s INT 3 strace -c -f -p "$HP" -o "$OUT/1-count.txt" 2>/dev/null
sed 's/^/   /' "$OUT/1-count.txt"

echo "== 2: receive-path calls with durations, live feed then a stall (strace -f -T -e trace=recvmmsg,epoll_wait)"
timeout -s INT 6 strace -f -T -e trace=recvmmsg,epoll_wait -p "$HP" -o "$OUT/2-recv.out" 2>/dev/null
"$PYTHON" tools/strace_summary.py "$OUT/2-recv.out" --threads "$OUT/threads.txt" | tee "$OUT/2-recv.summary.txt" | sed 's/^/   /'
echo "   sample lines:"
grep -m3 "recvmmsg.*= [1-9]" "$OUT/2-recv.out" | cut -c1-150 | sed 's/^/      /'
grep -m2 "epoll_wait" "$OUT/2-recv.out" | cut -c1-150 | sed 's/^/      /'

echo "== 3: gap recovery on the processor thread (strace -f -T -e trace=sendto,recvfrom)"
timeout -s INT 2 strace -f -T -e trace=sendto,recvfrom -p "$HP" -o "$OUT/3-recovery.out" 2>/dev/null
"$PYTHON" tools/strace_summary.py "$OUT/3-recovery.out" --threads "$OUT/threads.txt" | tee "$OUT/3-recovery.summary.txt" | sed 's/^/   /'
echo "   sample lines:"
grep -m2 "sendto" "$OUT/3-recovery.out" | cut -c1-170 | sed 's/^/      /'
grep -m2 "recvfrom.*= [1-9]" "$OUT/3-recovery.out" | cut -c1-170 | sed 's/^/      /'

wait "$SP"; wait "$HP"
echo "== handler report for the traced run (timings here are distorted by strace)"
grep -E "^(messages applied|packets|sequencing|loss counters|session|book)" "$OUT/handler.out" | sed 's/^/   /'
