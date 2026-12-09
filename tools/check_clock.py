#!/usr/bin/env python3
"""Pre-flight check: is anything stepping or slewing this host's clock?

usage: check_clock.py [seconds]      default 10

TickForge measures every interval on CLOCK_MONOTONIC_RAW, which nothing can
adjust. This check watches the two disciplined clocks against it:

  CLOCK_MONOTONIC  should advance at the raw rate to within a few hundred ppm.
                   More than that means a time-sync agent is slewing hard.
  CLOCK_REALTIME   should not jump. A jump means an agent stepped it, and any
                   wall-clock timestamps taken across the jump are wrong.

It also prints the kernel's clock-discipline state (adjtimex): `tick` is
nominally 10000 us, and anything else is a slew of up to 10%.

Found the hard way on WSL 2: WSL slews the guest clock toward the Windows
clock while systemd-timesyncd steps it toward NTP. When the two references
disagree they fight, CLOCK_MONOTONIC runs several percent slow and the wall
clock jumps every poll interval. Stopping one of them fixes it
(`systemctl disable --now systemd-timesyncd` in the guest).

Exit status 0 if the clocks are clean, 1 if not. It cannot tell whether
CLOCK_MONOTONIC_RAW itself is right; for that compare against another machine
or, under WSL, run tools/wsl_clock_check.ps1 on the Windows side.
"""
import ctypes
import ctypes.util
import sys
import time


class Timeval(ctypes.Structure):
    _fields_ = [("tv_sec", ctypes.c_long), ("tv_usec", ctypes.c_long)]


class Timex(ctypes.Structure):
    _fields_ = [("modes", ctypes.c_uint), ("offset", ctypes.c_long), ("freq", ctypes.c_long), ("maxerror", ctypes.c_long),
                ("esterror", ctypes.c_long), ("status", ctypes.c_int), ("constant", ctypes.c_long), ("precision", ctypes.c_long),
                ("tolerance", ctypes.c_long), ("time", Timeval), ("tick", ctypes.c_long), ("ppsfreq", ctypes.c_long),
                ("jitter", ctypes.c_long), ("shift", ctypes.c_int), ("stabil", ctypes.c_long), ("jitcnt", ctypes.c_long),
                ("calcnt", ctypes.c_long), ("errcnt", ctypes.c_long), ("stbcnt", ctypes.c_long), ("tai", ctypes.c_int),
                ("pad", ctypes.c_int * 11)]


def tick_us():
    libc = ctypes.CDLL(ctypes.util.find_library("c"), use_errno=True)
    t = Timex()
    t.modes = 0  # read only
    libc.adjtimex(ctypes.byref(t))
    return t.tick, t.freq / 65536


def main():
    secs = float(sys.argv[1]) if len(sys.argv) > 1 else 10.0
    raw = lambda: time.clock_gettime(time.CLOCK_MONOTONIC_RAW)
    mono = lambda: time.clock_gettime(time.CLOCK_MONOTONIC)
    wall = lambda: time.clock_gettime(time.CLOCK_REALTIME)
    r0, m0, w0 = raw(), mono(), wall()
    last = w0 - r0
    steps, ticks = [], set()
    while raw() - r0 < secs:
        time.sleep(0.05)
        off = wall() - raw()
        if abs(off - last) > 0.005:
            steps.append((off - last) * 1000)
        last = off
        ticks.add(tick_us()[0])
    r, m, w = raw() - r0, mono() - m0, wall() - w0
    ppm = (m / r - 1) * 1e6
    tick, freq = tick_us()
    clean = abs(ppm) < 1000 and not steps and ticks == {10000}
    try:
        src = open("/sys/devices/system/clocksource/clocksource0/current_clocksource").read().strip()
    except OSError:
        src = "?"
    print(f"clocksource {src}; over {r:.1f} s: CLOCK_MONOTONIC ran {ppm:+,.0f} ppm against CLOCK_MONOTONIC_RAW; "
          f"wall clock stepped {len(steps)} time{'s' if len(steps) != 1 else ''}"
          + (f" ({', '.join(f'{s:+.0f} ms' for s in steps[:4])})" if steps else "")
          + f"; adjtimex tick {min(ticks)}..{max(ticks)} us, freq {freq:+.1f} ppm")
    print("clock check: " + ("clean" if clean else
                             "NOT CLEAN: something is slewing or stepping this host's clock. Intervals measured by TickForge "
                             "are unaffected (CLOCK_MONOTONIC_RAW), but wall-clock timestamps are unreliable until it stops."))
    return 0 if clean else 1


if __name__ == "__main__":
    sys.exit(main())
