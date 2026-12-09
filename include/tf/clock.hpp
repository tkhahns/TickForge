// Clocks.
//
//   now_ns()   CLOCK_MONOTONIC_RAW. Every interval in the project is measured
//              on this: pacing, rates, timeouts, TSC calibration, and the
//              fault harness's same-host event joins. It ticks at the hardware
//              rate and nothing disciplines it.
//   wall_ns()  CLOCK_REALTIME. Only for timestamps that must mean something
//              outside this host: ITCH timestamps, kernel receive stamps, and
//              event logs joined across machines.
//   rdtsc()    for the hot path itself.
//
// Why not CLOCK_MONOTONIC: it is the NTP-disciplined clock, and a time-sync
// agent may slew it. That is harmless for a wall clock and ruinous for a
// benchmark. On the WSL 2 host this was developed on, two agents fought over
// the clock and CLOCK_MONOTONIC ran up to 8% slow for seconds at a time, so a
// "20 s run at 10M msg/s" was neither 20 s nor 10M. CLOCK_MONOTONIC_RAW,
// checked against the host's clock, was exact. tools/check_clock.py detects
// the condition.
#pragma once
#include <cstdint>
#include <ctime>
#include <x86intrin.h>

namespace tf {

inline uint64_t now_ns() noexcept {
  timespec ts;
  clock_gettime(CLOCK_MONOTONIC_RAW, &ts);
  return uint64_t(ts.tv_sec) * 1'000'000'000ull + uint64_t(ts.tv_nsec);
}
inline uint64_t wall_ns() noexcept {
  timespec ts;
  clock_gettime(CLOCK_REALTIME, &ts);
  return uint64_t(ts.tv_sec) * 1'000'000'000ull + uint64_t(ts.tv_nsec);
}
constexpr uint64_t kNsPerDay = 86'400ull * 1'000'000'000ull;
// ITCH timestamps are nanoseconds since midnight.
inline uint64_t wall_ns_of_day() noexcept { return wall_ns() % kNsPerDay; }

inline uint64_t rdtsc() noexcept { return __rdtsc(); }

// Converts TSC ticks to nanoseconds. Needs an invariant TSC (constant_tsc and
// nonstop_tsc in /proc/cpuinfo), which every x86 server of the last decade has.
// Calibrated against now_ns(), so it shares that clock's accuracy.
struct TscClock {
  double ns_per_tick = 1.0;
  TscClock() {
    const uint64_t t0 = now_ns(), c0 = rdtsc();
    while (now_ns() - t0 < 50'000'000ull) {}
    const uint64_t t1 = now_ns(), c1 = rdtsc();
    ns_per_tick = double(t1 - t0) / double(c1 - c0);
  }
  uint64_t to_ns(uint64_t ticks) const noexcept { return uint64_t(double(ticks) * ns_per_tick + 0.5); }
  double to_ns_f(uint64_t ticks) const noexcept { return double(ticks) * ns_per_tick; }
};

}  // namespace tf
