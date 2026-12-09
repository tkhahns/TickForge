#!/usr/bin/env python3
"""Time to detect and time to recover, from the injector's and the handler's event logs.

usage: fault_report.py <dir> [--md OUT.md] [--json OUT.json] [--clock auto|mono|wall]

<dir> holds one sub-directory per scenario run, each with *.events files
(JSON lines written by feed_sim, feed_handler and gateway_test). Runs are
joined one directory at a time, so events from different runs never mix.

  time to detect  = handler logs the fault            - harness injects it
  time to recover = handler is back in sequence,
                    or logged in again                - harness injects it   (so it includes detection)

Which clock: every event carries a wall-clock stamp (ts_ns) and a
CLOCK_MONOTONIC_RAW stamp (mono_ns). On one host the monotonic stamp is the
right one: all processes share it and no time-sync agent can step or slew it.
Across hosts only the wall clock is comparable, and the hosts must be synced
with chrony or PTP. `auto` uses mono_ns when every event in a run has it.
The report also says in how many trials the two clocks disagreed, which means
something moved the wall clock while the trial was running.

How each fault is matched:
  inject_loss / inject_reorder / inject_burst_loss
        -> gap_open with the same sequence number -> the next gap_close
  inject_stall          -> first feed_silent after it    -> first feed_resumed after that
  inject_session_reset  -> first session_reset after it  -> first session_resynced after that
  inject_gw_hang / inject_gw_kill
        -> first gw_down after it                        -> first gw_up after that
"""
import argparse
import bisect
import glob
import json
import math
import os
import sys

SCENARIOS = [  # event, label, counts towards the five-scenario mean
    ("inject_loss", "Packet loss", True),
    ("inject_reorder", "Reordering", True),
    ("inject_stall", "Feed stall", True),
    ("inject_session_reset", "Publisher restart", True),
    ("inject_gw_hang", "Gateway hang", True),
    ("inject_burst_loss", "Burst loss", False),
    ("inject_gw_kill", "Gateway kill", False),
]
DETECT = {"inject_stall": ("feed_silent", "feed_resumed"),
          "inject_session_reset": ("session_reset", "session_resynced"),
          "inject_gw_hang": ("gw_down", "gw_up"),
          "inject_gw_kill": ("gw_down", "gw_up")}
DISAGREE_MS = 5.0  # wall and monotonic deltas further apart than this: the wall clock moved


def load(path):
    out = []
    with open(path) as f:
        for line in f:
            line = line.strip()
            if line.startswith("{"):
                try:
                    out.append(json.loads(line))
                except json.JSONDecodeError:
                    pass
    return out


def first_at_or_after(events, t_list, t):
    i = bisect.bisect_left(t_list, t)
    return events[i] if i < len(events) else None


def join_run(events, rows, clock, moved):
    """Append (ttd_ms, ttr_ms or None) tuples, or None for an undetected fault, to rows[kind].
    Returns the clock field used."""
    have_mono = all("mono_ns" in e for e in events)
    key = "mono_ns" if (clock == "mono" or (clock == "auto" and have_mono)) else "ts_ns"
    if key == "mono_ns" and not have_mono:
        raise SystemExit("--clock mono asked for, but some events have no mono_ns")
    inj = sorted((e for e in events if e["src"] in ("sim", "gwsim")), key=lambda e: e[key])
    det = sorted((e for e in events if e["src"] in ("handler", "gateway")), key=lambda e: e[key])
    by_name = {}
    for e in det:
        by_name.setdefault(e["event"], []).append(e)
    t_of = {k: [e[key] for e in v] for k, v in by_name.items()}
    opens = {}
    for e in by_name.get("gap_open", []):
        opens.setdefault(e["seq"], e)

    def record(kind, e, d, r):
        ttd = (d[key] - e[key]) / 1e6
        ttr = (r[key] - e[key]) / 1e6 if r else None
        rows.setdefault(kind, []).append((ttd, ttr))
        if have_mono:  # did the wall clock move against the monotonic clock during this trial?
            last = r or d
            wall, mono = (last["ts_ns"] - e["ts_ns"]) / 1e6, (last["mono_ns"] - e["mono_ns"]) / 1e6
            if abs(wall - mono) > DISAGREE_MS:
                moved.setdefault(kind, []).append(wall - mono)

    for e in inj:
        kind = e["event"]
        if kind in ("inject_loss", "inject_reorder", "inject_burst_loss"):
            o = opens.get(e["seq"])
            if o is None:
                rows.setdefault(kind, []).append(None)
                continue
            record(kind, e, o, first_at_or_after(by_name.get("gap_close", []), t_of.get("gap_close", []), o[key]))
        elif kind in DETECT:
            d_name, r_name = DETECT[kind]
            d = first_at_or_after(by_name.get(d_name, []), t_of.get(d_name, []), e[key])
            if d is None:
                rows.setdefault(kind, []).append(None)
                continue
            record(kind, e, d, first_at_or_after(by_name.get(r_name, []), t_of.get(r_name, []), d[key]))
    return key


def stats(v):
    if not v:
        return None
    s = sorted(v)
    p95 = s[min(len(s) - 1, max(0, math.ceil(0.95 * len(s)) - 1))]
    return {"n": len(s), "mean": sum(s) / len(s), "p50": s[len(s) // 2], "p95": p95, "max": s[-1], "min": s[0]}


def fmt(x):
    if x is None:
        return "-"
    return f"{x:,.0f}" if x >= 100 else (f"{x:.1f}" if x >= 10 else f"{x:.2f}")


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("dir")
    ap.add_argument("--md")
    ap.add_argument("--json")
    ap.add_argument("--clock", choices=("auto", "mono", "wall"), default="auto")
    a = ap.parse_args()

    rows, moved, keys = {}, {}, set()
    runs = sorted({os.path.dirname(p) for p in glob.glob(os.path.join(a.dir, "**", "*.events"), recursive=True)})
    if not runs:
        sys.exit(f"no *.events files under {a.dir}")
    for run in runs:
        events = []
        for p in glob.glob(os.path.join(run, "*.events")):
            events += load(p)
        if events:
            keys.add(join_run(events, rows, a.clock, moved))
    clock_name = "monotonic (CLOCK_MONOTONIC_RAW, one host)" if keys == {"mono_ns"} else (
        "wall clock" if keys == {"ts_ns"} else "mixed: monotonic where available, wall clock elsewhere")

    params = {}
    pp = os.path.join(a.dir, "params.json")
    if os.path.exists(pp):
        params = json.load(open(pp))

    result = {"params": params, "clock": clock_name, "scenarios": []}
    lines = []
    hdr = f"{'scenario':<20}{'trials':>7}{'missed':>7} |{'detect mean':>12}{'p95':>9}{'worst':>9} |{'recover mean':>13}{'p95':>9}{'worst':>9}   (ms)"
    lines.append(hdr)
    lines.append("-" * len(hdr))
    md = ["| Scenario | Trials | Undetected | Detect mean | Detect p95 | Detect worst | Recover mean | Recover p95 | Recover worst |",
          "| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |"]
    ttd_means, ttr_means, complete = [], [], True
    for kind, label, in_mean in SCENARIOS:
        r = rows.get(kind)
        if r is None:
            if in_mean:
                complete = False
            continue
        ok = [x for x in r if x is not None]
        ttd = stats([x[0] for x in ok])
        ttr = stats([x[1] for x in ok if x[1] is not None])
        missed = len(r) - len(ok)
        unrecovered = sum(1 for x in ok if x[1] is None)
        g = lambda s, k: s[k] if s else None
        lines.append(f"{label:<20}{len(r):>7}{missed:>7} |{fmt(g(ttd, 'mean')):>12}{fmt(g(ttd, 'p95')):>9}{fmt(g(ttd, 'max')):>9} |"
                     f"{fmt(g(ttr, 'mean')):>13}{fmt(g(ttr, 'p95')):>9}{fmt(g(ttr, 'max')):>9}"
                     + ("" if in_mean else "   (not in the mean)") + (f"   {unrecovered} unrecovered" if unrecovered else ""))
        md.append(f"| {label}{'' if in_mean else ' (not in the mean)'} | {len(r)} | {missed} | {fmt(g(ttd, 'mean'))} ms | {fmt(g(ttd, 'p95'))} ms | "
                  f"{fmt(g(ttd, 'max'))} ms | {fmt(g(ttr, 'mean'))} ms | {fmt(g(ttr, 'p95'))} ms | {fmt(g(ttr, 'max'))} ms |")
        result["scenarios"].append({"event": kind, "label": label, "in_mean": in_mean, "trials": len(r), "undetected": missed,
                                    "unrecovered": unrecovered, "detect_ms": ttd, "recover_ms": ttr,
                                    "wall_clock_moved_trials": len(moved.get(kind, []))})
        if in_mean:
            if ttd and ttr:
                ttd_means.append(ttd["mean"])
                ttr_means.append(ttr["mean"])
            else:
                complete = False

    if ttd_means:
        mttd, mttr = sum(ttd_means) / len(ttd_means), sum(ttr_means) / len(ttr_means)
        lines.append("-" * len(hdr))
        label = f"Mean of {len(ttd_means)}"
        lines.append(f"{label:<20}{'':>7}{'':>7} |{fmt(mttd):>12}{'':>9}{'':>9} |{fmt(mttr):>13}")
        lines.append("")
        lines.append(f"MTTD {mttd / 1000:.2f} s   MTTR {mttr / 1000:.2f} s   (mean over {len(ttd_means)} scenario means"
                     + ("" if complete and len(ttd_means) == 5 else "; INCOMPLETE: not all five scenarios present") + ")")
        md.append(f"| **Mean of {len(ttd_means)}** | | | **{fmt(mttd)} ms** | | | **{fmt(mttr)} ms** | | |")
        result["mttd_ms"], result["mttr_ms"], result["scenarios_in_mean"] = mttd, mttr, len(ttd_means)
    lines.append(f"clock: {clock_name}")
    n_moved = sum(len(v) for v in moved.values())
    result["wall_clock_moved_trials"] = n_moved
    if n_moved:
        worst = max((abs(x) for v in moved.values() for x in v))
        lines.append(f"note: the wall clock moved against the monotonic clock in {n_moved} trials (by up to {worst:,.0f} ms): "
                     "a time-sync agent stepped or slewed it." + (" The monotonic join above is unaffected."
                                                                     if keys == {"mono_ns"} else " THE WALL-CLOCK JOIN ABOVE IS AFFECTED."))
    if params:
        lines.append("parameters: " + ", ".join(f"{k}={v}" for k, v in params.items() if not isinstance(v, dict)))

    print("\n".join(lines))
    if a.md:
        with open(a.md, "w") as f:
            f.write("\n".join(md) + "\n")
    if a.json:
        with open(a.json, "w") as f:
            json.dump(result, f, indent=2)
    return 0


if __name__ == "__main__":
    sys.exit(main())
