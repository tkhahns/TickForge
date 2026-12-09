#!/usr/bin/env bash
# Tick capture end to end: feed -> handler -> SPSC queue -> mmap column store
# -> Parquet -> DuckDB / pandas analysis.
#
#   tools/run_ticks.sh [outdir]             default outdir: results/ticks
#
# Two captures:
#   bbo   trades and best-bid/offer changes at the full 10M msg/s for 10 s.
#         This is the mode to run at speed: about a quarter of messages make a row.
#   all   one row per order message at 2M msg/s for 5 s, for order-level work.
#
# Environment: RATE_BBO=10000000 SECS_BBO=10 RATE_ALL=2000000 SECS_ALL=5
#              WORK=/var/tmp/tf-ticks (raw column files; must be a local filesystem that supports mmap)
#              KEEP_PARQUET=0 (1 copies the Parquet files into outdir as well as the reports)
#              EXTRA="" (extra handler arguments, e.g. "--spin 0")
set -u
cd "$(dirname "$0")/.."
OUT="${1:-results/ticks}"
PYTHON="${PYTHON:-python3}"
WORK="${WORK:-/var/tmp/tf-ticks}"
RATE_BBO="${RATE_BBO:-10000000}"; SECS_BBO="${SECS_BBO:-10}"; RATE_ALL="${RATE_ALL:-2000000}"; SECS_ALL="${SECS_ALL:-5}"
CPU_SIM="${CPU_SIM:-6}"; CPU_READER="${CPU_READER:-2}"; CPU_PROC="${CPU_PROC:-4}"; CPU_WRITER="${CPU_WRITER:-8}"
mkdir -p "$OUT" "$WORK"
HND="--cpu-reader $CPU_READER --cpu-proc $CPU_PROC --cpu-writer $CPU_WRITER --quiet ${EXTRA:-}"
rc=0

capture() {  # mode rate secs
  local mode=$1 rate=$2 secs=$3
  echo "== $mode: capture at $rate msg/s for $secs s"
  rm -rf "$WORK/$mode" "$WORK/$mode.parquet"
  tools/run_pair.sh "$HND --ticks $WORK/$mode --tick-mode $mode" "--rate $rate --secs $secs --cpu $CPU_SIM --quiet" "$OUT/$mode-run" \
    | grep -E "^(messages applied|sequencing|loss counters|book|tick store|cost per message|RESULT)" | tee "$OUT/$mode-handler.txt" | sed 's/^/   /'
  echo "== $mode: export to Parquet"
  "$PYTHON" tools/export_parquet.py "$WORK/$mode" "$WORK/$mode.parquet" | tee "$OUT/$mode-export.txt" | sed 's/^/   /' || rc=1
  echo "== $mode: analysis"
  "$PYTHON" tools/analyze_ticks.py "$WORK/$mode.parquet" --md "$OUT/$mode-analysis.md" >"$OUT/$mode-analysis.txt" || rc=1
  grep -A4 "Consistency checks" "$OUT/$mode-analysis.txt" | sed 's/^/   /'
  [ "${KEEP_PARQUET:-0}" = "1" ] && cp "$WORK/$mode.parquet" "$OUT/ticks-$mode.parquet"
}

capture bbo "$RATE_BBO" "$SECS_BBO"
capture all "$RATE_ALL" "$SECS_ALL"
echo
echo "reports in $OUT; raw columns and Parquet files in $WORK"
exit $rc
