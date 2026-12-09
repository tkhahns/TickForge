// Log-linear latency histogram in the style of HdrHistogram: values below 128
// are exact, and above that each power of two is split into 64 buckets, so the
// relative error stays under 1.6%. Fixed size, no allocation after construction.
#pragma once
#include <cstdint>
#include <cstdio>
#include <string>
#include <vector>

namespace tf {

class Hist {
 public:
  Hist() : b_(kLinear + (64 - kLinearBits) * kSub, 0) {}

  void add(uint64_t v) noexcept {
    ++b_[index(v)];
    ++n_;
    sum_ += v;
    if (v > max_) max_ = v;
  }
  void merge(const Hist& o) noexcept {
    for (size_t i = 0; i < b_.size(); ++i) b_[i] += o.b_[i];
    n_ += o.n_;
    sum_ += o.sum_;
    if (o.max_ > max_) max_ = o.max_;
  }
  uint64_t count() const noexcept { return n_; }
  uint64_t max() const noexcept { return max_; }
  double mean() const noexcept { return n_ ? double(sum_) / double(n_) : 0.0; }

  // Upper edge of the bucket holding the p-th percentile, so never optimistic.
  uint64_t pct(double p) const noexcept {
    if (!n_) return 0;
    uint64_t rank = uint64_t(p / 100.0 * double(n_));
    if (rank >= n_) rank = n_ - 1;
    uint64_t acc = 0;
    for (size_t i = 0; i < b_.size(); ++i) {
      acc += b_[i];
      if (acc > rank) return upper(i) < max_ ? upper(i) : max_;
    }
    return max_;
  }

  void print(const char* name, const char* unit) const {
    std::printf("  %-36s n=%-10llu mean=%-8.1f p50=%-7llu p90=%-7llu p99=%-7llu p99.9=%-8llu p99.99=%-9llu max=%llu %s\n",
                name, (unsigned long long)n_, mean(), (unsigned long long)pct(50), (unsigned long long)pct(90),
                (unsigned long long)pct(99), (unsigned long long)pct(99.9), (unsigned long long)pct(99.99),
                (unsigned long long)max_, unit);
  }
  std::string json() const {
    char buf[320];
    std::snprintf(buf, sizeof buf,
                  "{\"n\":%llu,\"mean\":%.2f,\"p50\":%llu,\"p90\":%llu,\"p99\":%llu,\"p99_9\":%llu,\"p99_99\":%llu,\"max\":%llu}",
                  (unsigned long long)n_, mean(), (unsigned long long)pct(50), (unsigned long long)pct(90),
                  (unsigned long long)pct(99), (unsigned long long)pct(99.9), (unsigned long long)pct(99.99),
                  (unsigned long long)max_);
    return buf;
  }

 private:
  static constexpr unsigned kLinearBits = 7;        // values < 128 get a bucket each
  static constexpr size_t kLinear = size_t(1) << kLinearBits;
  static constexpr unsigned kSubBits = 6;           // 64 buckets per power of two above that
  static constexpr size_t kSub = size_t(1) << kSubBits;

  static size_t index(uint64_t v) noexcept {
    if (v < kLinear) return size_t(v);
    const unsigned msb = 63u - unsigned(__builtin_clzll(v));
    return kLinear + size_t(msb - kLinearBits) * kSub + size_t((v >> (msb - kSubBits)) & (kSub - 1));
  }
  static uint64_t upper(size_t i) noexcept {
    if (i < kLinear) return i;
    const unsigned msb = unsigned((i - kLinear) / kSub) + kLinearBits;
    const uint64_t sub = (i - kLinear) % kSub;
    return ((kSub + sub + 1) << (msb - kSubBits)) - 1;
  }

  std::vector<uint64_t> b_;
  uint64_t n_ = 0, sum_ = 0, max_ = 0;
};

}  // namespace tf
