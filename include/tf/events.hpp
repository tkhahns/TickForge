// JSON-lines event log shared by the fault injector and the handler.
//
// Every injection and every detection writes one line with two timestamps:
//
//   ts_ns    wall clock (CLOCK_REALTIME). Comparable across machines whose
//            clocks are synced with chrony or PTP.
//   mono_ns  CLOCK_MONOTONIC_RAW. Comparable only between processes on one
//            host, but immune to anything that steps or slews the wall clock.
//
// tools/fault_report.py joins the injector's and the handler's logs to get
// time to detect and time to recover. It uses mono_ns when every event in a
// run has it (one host) and ts_ns otherwise, and it reports when the two
// disagree, which means a time-sync agent moved the wall clock mid-run.
//
// Each line is one write() to an O_APPEND descriptor, so lines from several
// threads or processes never interleave.
#pragma once
#include <cstdint>
#include <cstdio>
#include <fcntl.h>
#include <unistd.h>
#include "clock.hpp"

namespace tf {

class EventLog {
 public:
  EventLog() = default;
  EventLog(const EventLog&) = delete;
  EventLog& operator=(const EventLog&) = delete;
  ~EventLog() { if (fd_ > 2) ::close(fd_); }

  // `path` may be nullptr or "" (disabled) or "-" (stderr).
  bool open(const char* path, const char* src) {
    src_ = src;
    if (!path || !*path) return true;
    if (path[0] == '-' && !path[1]) { fd_ = 2; return true; }
    fd_ = ::open(path, O_WRONLY | O_CREAT | O_APPEND, 0644);
    return fd_ >= 0;
  }
  bool enabled() const noexcept { return fd_ >= 0; }

  void emit(const char* event, uint64_t seq, uint64_t n, const char* note = nullptr) const noexcept {
    if (fd_ < 0) return;
    const uint64_t mono = now_ns(), wall = wall_ns();
    char buf[384];
    int len = std::snprintf(buf, sizeof buf, "{\"src\":\"%s\",\"event\":\"%s\",\"seq\":%llu,\"n\":%llu,\"ts_ns\":%llu,\"mono_ns\":%llu", src_,
                            event, (unsigned long long)seq, (unsigned long long)n, (unsigned long long)wall,
                            (unsigned long long)mono);
    if (len > 0 && size_t(len) < sizeof buf) {
      if (note) len += std::snprintf(buf + len, sizeof buf - size_t(len), ",\"note\":\"%s\"}\n", note);
      else len += std::snprintf(buf + len, sizeof buf - size_t(len), "}\n");
    }
    if (len > 0) {
      const ssize_t w = ::write(fd_, buf, size_t(len) < sizeof buf ? size_t(len) : sizeof buf - 1);
      (void)w;
    }
  }

 private:
  int fd_ = -1;
  const char* src_ = "?";
};

}  // namespace tf
