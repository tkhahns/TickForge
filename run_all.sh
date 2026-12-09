#!/usr/bin/env bash
# One command from a cold host to a full set of results.
#
#   tools/bootstrap.sh      once: compiler, tcpdump, strace, Python environment
#   sudo ./run_all.sh       build, self-checks, throughput steps, fault harness,
#                           tick export and analysis, diagnostics
#
# Everything lands under results/ (override with OUT=dir). Root is needed for
# SO_RCVBUFFORCE, tcpdump and attaching strace; without it the diagnostics are
# skipped and the socket buffer is capped by net.core.rmem_max.
#
#   QUICK=1 ./run_all.sh    shorter runs: 5 s throughput steps, 5 fault trials
set -u
cd "$(dirname "$0")"
OUT="${OUT:-results}"
[ -x .venv/bin/python ] && export PYTHON="${PYTHON:-$PWD/.venv/bin/python}"
export PYTHON="${PYTHON:-python3}"
if [ "${QUICK:-0}" = "1" ]; then
  export SECS="${SECS:-5}" TRIALS="${TRIALS:-5}" LOSS_SECS="${LOSS_SECS:-2}" SECS_BBO="${SECS_BBO:-4}"
fi
mkdir -p "$OUT"
fail=0
step() { echo; echo "######## $*"; }

step "build"
make -j"$(nproc)" || exit 1

step "self-checks (make test)"
make test PYTHON="$PYTHON" 2>&1 | tee "$OUT/make-test.txt" | grep -E "passed|PASS|MATCH|FAIL|DIFFER|GATE|ok " || fail=1
grep -qE "FAILED|GATE FAIL|BOOKS DIFFER" "$OUT/make-test.txt" && fail=1

step "throughput steps"
tools/run_throughput.sh "$OUT/throughput" || fail=1

step "fault harness: five scenarios, time to detect and time to recover"
tools/run_faults.sh "$OUT/faults" || fail=1

step "tick store -> Parquet -> analysis"
tools/run_ticks.sh "$OUT/ticks" || fail=1

if [ "$(id -u)" -eq 0 ]; then
  step "diagnostics: tcpdump"
  tools/diag_tcpdump.sh "$OUT/diag/tcpdump" || fail=1
  step "diagnostics: strace"
  tools/diag_strace.sh "$OUT/diag/strace" || fail=1
else
  step "diagnostics skipped: tcpdump and strace need root"
fi

echo
echo "######## summary"
cat "$OUT/throughput/summary.txt" 2>/dev/null | tail -3
tail -3 "$OUT/faults/fault_report.txt" 2>/dev/null
[ "$fail" = 0 ] && echo "run_all: every step completed" || echo "run_all: at least one step failed; see above"
exit $fail
