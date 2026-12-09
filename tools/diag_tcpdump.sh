#!/usr/bin/env bash
# tcpdump diagnostic: is a sequence gap on the wire, or only in the handler?
#
#   tools/diag_tcpdump.sh [outdir]          default outdir: results/diag/tcpdump      (needs root)
#
# Captures the feed port and the re-request port while two different faults
# produce the same symptom, gaps in the handler, and lets the capture tell
# them apart:
#
#   A  wire-loss       the simulator drops one packet in 2,000 at the source.
#                      Expect: the same holes in the capture. Loss is upstream.
#   B  frozen-reader   nothing is dropped at the source. The handler runs with
#                      a 1 MiB socket buffer and is frozen (SIGSTOP) for 150 ms.
#                      Expect: a clean capture, gaps in the handler and
#                      RcvbufErrors > 0. Loss is at this host's socket buffer.
#
# The capture shows the recoveries too. A's holes are one packet each and are
# refilled by unicast re-requests. B's hole is a quarter of a million messages,
# too large to refill 45 messages at a time while the feed keeps running, so
# the handler reloads the book from a snapshot over TCP instead.
set -u
cd "$(dirname "$0")/.."
OUT="${1:-results/diag/tcpdump}"
BUILD="${BUILD:-build}"; PYTHON="${PYTHON:-python3}"; PORT="${PORT:-30001}"
CPU_SIM="${CPU_SIM:-6}"; CPU_READER="${CPU_READER:-2}"; CPU_PROC="${CPU_PROC:-4}"
mkdir -p "$OUT"
SIM="--rate 2000000 --live 50000 --msgs 2000000 --cpu $CPU_SIM --quiet --port $PORT"
HND="--cpu-reader $CPU_READER --cpu-proc $CPU_PROC --quiet --port $PORT"

capture_start() {  # name
  # -s 96 keeps link + IP + UDP + the 20-byte MoldUDP64 header and nothing else; -B is the capture buffer in KiB
  tcpdump -i lo -n -s 96 -B 131072 -w "$OUT/$1.pcap" "(udp and (port $PORT or port $((PORT + 1)))) or tcp port $((PORT + 2))" \
    2>"$OUT/$1.tcpdump.log" &
  TCPDUMP_PID=$!
  sleep 1
}
capture_stop() {
  sleep 0.5
  kill -INT "$TCPDUMP_PID"
  wait "$TCPDUMP_PID" 2>/dev/null
}
verdict() {  # name
  "$PYTHON" tools/pcap_seqcheck.py "$OUT/$1.pcap" --port "$PORT" --handler-json "$OUT/$1/handler.json" \
    --tcpdump-log "$OUT/$1.tcpdump.log" | tee "$OUT/$1.verdict.txt"
  echo "first packets of the recovery, as tcpdump prints them:"
  tcpdump -n -r "$OUT/$1.pcap" "udp port $((PORT + 1)) or (tcp port $((PORT + 2)) and tcp[tcpflags] & tcp-syn != 0)" 2>/dev/null \
    | head -4 | cut -c1-110 | sed 's/^/   /' | tee -a "$OUT/$1.verdict.txt"
}

echo "== A: loss injected at the source"
capture_start A-wire-loss
tools/run_pair.sh "$HND" "$SIM --secs 4 --drop-every 2000" "$OUT/A-wire-loss" >/dev/null
capture_stop
verdict A-wire-loss

echo
echo "== B: handler frozen for 150 ms with a 1 MiB socket buffer, snapshot resync enabled"
capture_start B-frozen-reader
D="$OUT/B-frozen-reader"; mkdir -p "$D"; rm -f "$D"/handler.* "$D"/sim.*
# shellcheck disable=SC2086
"$BUILD/feed_handler" --events "$D/handler.events" --json "$D/handler.json" $HND --rcvbuf 1048576 --snapshot >"$D/handler.out" 2>"$D/handler.err" &
HP=$!
sleep 1
# shellcheck disable=SC2086
"$BUILD/feed_sim" --events "$D/sim.events" --json "$D/sim.json" $SIM --secs 5 >"$D/sim.out" 2>"$D/sim.err" &
SP=$!
sleep 3
kill -STOP "$HP"; sleep 0.15; kill -CONT "$HP"
wait "$SP"; wait "$HP"
capture_stop
verdict B-frozen-reader
grep -E "^(sequencing|loss counters|session|book)" "$D/handler.out" | sed 's/^/   /'
