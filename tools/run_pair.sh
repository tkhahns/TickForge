#!/usr/bin/env bash
# Run feed_handler and feed_sim against each other on one host (loopback multicast).
#
#   tools/run_pair.sh "<handler args>" "<sim args>" [logdir]
#
# Leaves in <logdir>: handler.out, handler.json, handler.events, sim.out, sim.json, sim.events.
# Exits with the handler's status, so `--gate` in the handler args makes this a pass/fail step.
set -u
H_ARGS="$1"; S_ARGS="$2"; LOG="${3:-/tmp/tf/run}"
BUILD="${BUILD:-build}"
mkdir -p "$LOG"
rm -f "$LOG"/handler.* "$LOG"/sim.*

# shellcheck disable=SC2086
"$BUILD/feed_handler" --events "$LOG/handler.events" --json "$LOG/handler.json" $H_ARGS >"$LOG/handler.out" 2>"$LOG/handler.err" &
HP=$!
sleep 1   # the simulator spends longer than this generating its cycle, so the handler is always listening first
# shellcheck disable=SC2086
"$BUILD/feed_sim" --events "$LOG/sim.events" --json "$LOG/sim.json" $S_ARGS >"$LOG/sim.out" 2>"$LOG/sim.err"
wait $HP
RC=$?
tail -1 "$LOG/sim.out"
sed -n '/==== feed handler report/,$p' "$LOG/handler.out"
[ -s "$LOG/handler.err" ] && { echo "--- handler stderr ---"; tail -5 "$LOG/handler.err"; }
exit $RC
