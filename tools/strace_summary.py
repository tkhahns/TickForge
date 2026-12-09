#!/usr/bin/env python3
"""Summarise `strace -f -T` output for the feed handler's threads.

usage: strace_summary.py <strace.out> [--threads comm.txt]

Answers two questions from the build guide's diagnostics table:
  - how long does each call take?
  - is any other syscall on the hot path?

Input lines look like
  12345 recvmmsg(5, [{msg_hdr=...}, ...], 64, MSG_DONTWAIT, NULL) = 3 <0.000011>
  12345 recvmmsg(5, 0x..., 64, MSG_DONTWAIT, NULL) = -1 EAGAIN (Resource temporarily unavailable) <0.000004>
  12345 epoll_wait(6, [], 1, 1) = 0 <0.001061>
and, when a call is interrupted by another thread's output,
  12345 recvmmsg(5,  <unfinished ...>
  12345 <... recvmmsg resumed>...) = 1 <0.000010>

--threads is a file of "tid name" lines (from /proc/<pid>/task/*/comm) used to label thread ids.
"""
import argparse
import re
import sys
from collections import defaultdict

LINE = re.compile(r"^(?:\[pid\s+)?(\d+)\]?\s+(?:<\.\.\. )?(\w+)(?: resumed>|\().*?\)?\s+= (-?\d+|\?)(?: (E\w+))?.*?<([\d.]+)>\s*$")


def pct(v, p):
    s = sorted(v)
    return s[min(len(s) - 1, int(p / 100 * len(s)))]


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("trace")
    ap.add_argument("--threads")
    a = ap.parse_args()

    names = {}
    if a.threads:
        for line in open(a.threads):
            parts = line.split(None, 1)
            if len(parts) == 2:
                names[parts[0]] = parts[1].strip()

    calls = defaultdict(list)          # (tid, syscall, outcome) -> durations in seconds
    pkts = defaultdict(int)            # tid -> datagrams returned by recvmmsg
    lines = parsed = 0
    for line in open(a.trace, errors="replace"):
        lines += 1
        if "unfinished" in line:
            continue
        m = LINE.match(line)
        if not m:
            continue
        parsed += 1
        tid, name, ret, err, dur = m.group(1), m.group(2), m.group(3), m.group(4), float(m.group(5))
        outcome = err if err else ("empty" if ret == "0" else "ok")
        calls[(tid, name, outcome)].append(dur)
        if name == "recvmmsg" and not err and ret.isdigit():
            pkts[tid] += int(ret)

    print(f"{lines:,} lines, {parsed:,} completed calls")
    print(f"{'thread':<22}{'syscall':<14}{'result':<9}{'calls':>9}{'mean us':>10}{'p50 us':>9}{'p99 us':>9}{'max us':>10}{'total ms':>10}")
    for (tid, name, outcome), v in sorted(calls.items(), key=lambda kv: (kv[0][0], -len(kv[1]))):
        label = f"{tid} {names.get(tid, '')}".strip()
        print(f"{label:<22}{name:<14}{outcome:<9}{len(v):>9,}{sum(v) / len(v) * 1e6:>10.1f}{pct(v, 50) * 1e6:>9.1f}"
              f"{pct(v, 99) * 1e6:>9.1f}{max(v) * 1e6:>10.1f}{sum(v) * 1e3:>10.1f}")
    for tid, n in pkts.items():
        ok = len(calls.get((tid, "recvmmsg", "ok"), []))
        if ok:
            print(f"thread {tid} {names.get(tid, '')}: {n:,} datagrams in {ok:,} successful recvmmsg calls = {n / ok:.1f} per call")
    return 0


if __name__ == "__main__":
    sys.exit(main())
